"""Validation artifact only: common TP1 immutable first-target experiment.

No approved runtime imports this module. No live buy-contract proof exists in
approved V4; fixture enrollment is deliberately distinguished from genuine
contract enrollment at BUY. It cannot authorize a reservation, attempt, submit,
stage completion or recovery. Existing production and isolated order paths
remain unchanged.
"""
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from hashlib import sha256
import json
from time import monotonic

import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Scope, Lane, ClockSource, EventKind
from trader.compact_core_v4.decision_payload import encode, decode, event_identity
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox, DurableDecisionClaim
from trader.compact_core_v4.holding_ownership import HoldingProof
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway


def dump(v):
    return json.dumps(v,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False)


def digest(v):
    return sha256(dump(v).encode()).hexdigest()


def is_sha(v):
    return type(v) is str and len(v)==64 and all(c in "0123456789abcdef" for c in v)


def text(v):
    return type(v) is str and 0<len(v)<=160 and v==v.strip()


def qty(v):
    return type(v) is int and v>=0


def aware(v):
    return isinstance(v,datetime) and v.tzinfo is not None and v.utcoffset() is not None


def account(scope):
    return sha256(scope.account.encode()).hexdigest()


MODES={"KR_SELECTIVE":("KR",{"FULL","KEEP25","FALLBACK"}),
       "US_FULL":("US",{"FULL"}),"US_SELECTIVE":("US",{"FULL","SELECTIVE75","FALLBACK"})}


def key_for(scope,symbol,cycle):
    if type(scope) is not Scope or not text(cycle):raise ValueError("scope/cycle")
    if scope.market=="KR" and type(symbol) is str and len(symbol)==6 and symbol.isascii() and symbol.isdecimal() and symbol!="122630":
        owner="PB1"
    elif scope.market=="US" and type(symbol) is str and 0<len(symbol)<=16 and symbol==symbol.upper() and all(c.isascii() and (c.isalnum() or c in ".-") for c in symbol) and symbol!="TQQQ":
        owner="US_STANDARD"
    else:raise ValueError("ordinary strategy only")
    # Excludes epoch, date, symbol and contract digest: re-labeling one cannot
    # create a second first target in the same economic cycle.
    return dict(market=scope.market,account=account(scope),owner=owner,cycle=cycle,stage="TP1")


@dataclass(frozen=True)
class FixtureDecision:
    contract_sha: str
    target_qty: int
    decision_price: Decimal
    price_field: str
    classification: str
    reason: str
    classifier_evidence: str
    classifier_digest: str

    def valid(self,holding):
        try:
            evidence=json.loads(self.classifier_evidence)
            return (is_sha(self.contract_sha) and qty(self.target_qty) and self.target_qty<=holding
                and type(self.decision_price) is Decimal and self.decision_price.is_finite() and self.decision_price>0
                and self.price_field in ("bid","last") and self.classification in {"FULL","KEEP25","SELECTIVE75","FALLBACK"}
                and (self.classification!="FULL" or self.target_qty==holding) and text(self.reason)
                and isinstance(evidence,dict) and 0<len(self.classifier_evidence)<=8192
                and dump(evidence)==self.classifier_evidence and digest(evidence)==self.classifier_digest)
        except (ValueError,TypeError,ArithmeticError):return False


@dataclass(frozen=True)
class TargetAudit:
    status: str
    body: str | None=None
    digest: str | None=None
    order_authorized: bool=False


class FixtureRegistry:
    """Explicitly selected, separate fixture metadata and non-economic writes."""
    def __init__(self,gateway,inbox,*,mode):
        if (type(gateway) is not IsolatedReservationGateway or type(inbox) is not IsolatedDurableDecisionInbox
                or gateway.engine is not inbox.engine or mode!="FIXTURE_ONLY_NO_ORDER"):
            raise ValueError("explicit original same isolated engine and fixture mode required")
        self.g,self.inbox,self.engine=gateway,inbox,gateway.engine
        self.metadata=sa.MetaData()
        def columns():
            return [sa.Column(n,sa.String,primary_key=True) for n in ("market","account","owner","cycle","stage")]
        self.enrollments=sa.Table("cc_v4_fixture_tp1_enrollment",self.metadata,*columns(),
            sa.Column("symbol",sa.String,nullable=False),sa.Column("contract_sha",sa.String(64),nullable=False),
            sa.Column("body",sa.Text,nullable=False),sa.Column("digest",sa.String(64),nullable=False))
        self.targets=sa.Table("cc_v4_fixture_tp1_target",self.metadata,*columns(),
            sa.Column("symbol",sa.String,nullable=False),sa.Column("contract_sha",sa.String(64),nullable=False),
            sa.Column("body",sa.Text,nullable=False),sa.Column("digest",sa.String(64),nullable=False))

    def _row(self,c,t,key):
        return c.execute(sa.select(t).where(self.g._where(t,key))).mappings().one_or_none()

    def _lock_inventory(self,c,symbol,scope,key,term):
        writer=self.g._locked(c,self.g.writer,dict(market=key["market"],account=key["account"]),"term")
        if writer is None or writer["epoch"]!=scope.epoch or writer["term"]!=term:return None
        physical=dict(market=key["market"],account=key["account"],symbol=symbol)
        inventory=self.g._locked(c,self.g.custody,physical,"holding")
        if inventory is None or inventory["uncertain"] is not False:return None
        b=self.g.binding
        rows=c.execute(sa.select(b.c.owner,b.c.lifecycle).where(
            self.g._where(b,dict(**physical,epoch=scope.epoch))).limit(2)).all()
        if rows!=[(key["owner"],key["cycle"])]:return None
        return inventory

    def _unresolved(self,c,symbol,key):
        physical=dict(market=key["market"],account=key["account"],symbol=symbol)
        r,rec=self.g.reservations,self.g.receipts
        return (c.execute(sa.select(r.c.attempt_id).where(self.g._where(r,physical),r.c.terminal.is_(False)).limit(1)).first() is not None
            or c.execute(sa.select(rec.c.digest).where(self.g._where(rec,physical),rec.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first() is not None)

    def _enrollment(self,row,key):
        if row is None:return None
        try:
            b=json.loads(row["body"])
            if (dump(b)!=row["body"] or digest(b)!=row["digest"] or b["key"]!=key
                    or b["symbol"]!=row["symbol"] or b["contract_sha"]!=row["contract_sha"]
                    or b["fixture_only"] is not True or b["mode"] not in MODES or MODES[b["mode"]][0]!=key["market"]
                    or not text(b["buy_epoch"]) or not all(is_sha(b[n]) for n in ("contract_sha","legacy_sha","fixture_buy_event_digest"))):
                return None
            return b
        except (ValueError,TypeError,KeyError):return None

    def enroll_prospective_fixture(self,*,scope,symbol,cycle,contract_sha,legacy_sha,fixture_buy_event_digest,mode,term):
        """Empty, unique prospective fixture only; not retrospective enrollment."""
        try:key=key_for(scope,symbol,cycle)
        except ValueError:return "FIXTURE_IDENTITY_UNPROVEN"
        if (mode not in MODES or MODES[mode][0]!=scope.market or type(term) is not int or term<=0
                or not all(is_sha(v) for v in (contract_sha,legacy_sha,fixture_buy_event_digest))):
            return "FIXTURE_CONTRACT_UNPROVEN"
        body=dict(key=key,symbol=symbol,contract_sha=contract_sha,legacy_sha=legacy_sha,fixture_only=True,
                  mode=mode,buy_epoch=scope.epoch,buy_date=scope.trading_date.isoformat(),fixture_buy_event_digest=fixture_buy_event_digest)
        with self.engine.begin() as c:
            inv=self._lock_inventory(c,symbol,scope,key,term)
            if inv is None:return "FIXTURE_CUSTODY_BINDING_UNPROVEN"
            prior=self._row(c,self.enrollments,key)
            if prior is not None:
                return "FIXTURE_ALREADY_ENROLLED" if self._enrollment(prior,key)==body else "FIXTURE_CONTRACT_CONFLICT"
            if inv["holding"]!=0 or inv["orderable"]!=0:return "FIXTURE_EXISTING_HOLDING_NO_ENROLLMENT"
            a=self.g.actions
            if (self._unresolved(c,symbol,key)
                    or c.execute(sa.select(a.c.action_key).where(a.c.market==key["market"],a.c.account_id==key["account"],
                        a.c.strategy_owner==key["owner"],a.c.lifecycle_id==key["cycle"]).limit(1)).first()):
                return "FIXTURE_PRIOR_OR_UNRESOLVED_ACTION"
            c.execute(self.enrollments.insert().values(**key,symbol=symbol,contract_sha=contract_sha,body=dump(body),digest=digest(body)))
        return "FIXTURE_ENROLLED_NO_AUTHORITY"

    def _verified_target(self,c,row,key,enrollment):
        try:
            body=json.loads(row["body"]);en=self._enrollment(enrollment,key)
            if (en is None or dump(body)!=row["body"] or digest(body)!=row["digest"] or body["key"]!=key
                    or body["fixture_only"] is not True or body["symbol"]!=row["symbol"] or body["symbol"]!=en["symbol"]
                    or body["contract_sha"]!=row["contract_sha"] or body["contract_sha"]!=en["contract_sha"]
                    or body["enrollment_digest"]!=enrollment["digest"] or body["mode"]!=en["mode"]
                    or not qty(body["holding"]) or not qty(body["orderable"]) or not 0<=body["orderable"]<=body["holding"] or body["holding"]==0):
                return None
            cls=FixtureDecision(body["contract_sha"],body["target_qty"],Decimal(body["decision_price"]),body["price_field"],
                body["classification"],body["reason"],body["classifier_evidence"],body["classifier_digest"])
            if not cls.valid(body["holding"]) or cls.classification not in MODES[en["mode"]][1]:return None
            e=self.inbox.events
            er=c.execute(sa.select(e).where(e.c.identity==body["event_id"])).mappings().one_or_none()
            if (er is None or er["digest"]!=body["event_digest"] or er["symbol"]!=body["symbol"]
                    or er["state"] not in ("CLAIMED","NO_ORDER","DONE")):return None
            item=decode(er["payload"],er["digest"]);scope=item.event.scope
            if (event_identity(item)!=body["event_id"] or item.lane is not Lane.PB1_PROTECTION or item.event.clock_source is not ClockSource.NATIVE_EXCHANGE
                    or item.event.kind is not EventKind.QUOTE or item.event.symbol!=body["symbol"]
                    or account(scope)!=key["account"] or scope.market!=key["market"] or scope.epoch!=body["decision_epoch"]
                    or scope.trading_date.isoformat()!=body["decision_date"] or item.quote is None
                    or getattr(item.quote,cls.price_field)!=cls.decision_price
                    or item.event.source_at.isoformat()!=body["source_at"] or item.event.observed_at.isoformat()!=body["observed_at"]):
                return None
            return TargetAudit("ORIGINAL_TARGET_AUDIT_ONLY",row["body"],row["digest"])
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return None

    def freeze(self,claim,*,symbol,cycle,holdings,decision,term,snapshot_id,clock,max_quote_age):
        fail=lambda status:TargetAudit(status)
        if type(claim) is not DurableDecisionClaim:return fail("FIXTURE_CLAIM_UNPROVEN")
        try:key=key_for(claim.scope,symbol,cycle)
        except ValueError:return fail("FIXTURE_IDENTITY_UNPROVEN")
        event=claim.item.event
        if (claim.lane is not Lane.PB1_PROTECTION or event.symbol!=symbol or event.kind is not EventKind.QUOTE
                or event.clock_source is not ClockSource.NATIVE_EXCHANGE or claim.item.quote is None
                or type(holdings) is not HoldingProof or holdings.scope!=claim.scope or holdings.account_proven is not True
                or any(s==symbol or s=="*" for s,_ in holdings.blocked)
                or type(decision) is not FixtureDecision or type(term) is not int or term!=claim.term or term<=0
                or not text(snapshot_id) or not callable(clock) or type(max_quote_age) is not timedelta
                or not timedelta(0)<max_quote_age<=timedelta(seconds=30)):
            return fail("FIXTURE_INPUT_UNPROVEN")
        matches=[h for h in holdings.proven if h.symbol==symbol]
        if len(matches)!=1:return fail("FIXTURE_HOLDING_UNPROVEN")
        h=matches[0]
        if (h.owner!=key["owner"] or h.cycle_id!=cycle or not qty(h.quantity) or h.quantity==0
                or not qty(h.orderable) or h.orderable>h.quantity or not decision.valid(h.quantity)
                or getattr(claim.item.quote,decision.price_field)!=decision.decision_price):
            return fail("FIXTURE_HOLDING_OR_DECISION_UNPROVEN")
        start_mono=monotonic();start=clock();deadline=min(event.source_at,event.observed_at)+max_quote_age
        if not aware(start) or not event.observed_at<=start<=deadline:return fail("FIXTURE_QUOTE_STALE")
        cut=start_mono+(deadline-start).total_seconds()
        def fresh():
            t=clock()
            return aware(t) and start<=t<=deadline and monotonic()<=cut
        payload,event_digest=encode(claim.item);lane=self.inbox.key(claim.scope,claim.lane)
        with self.engine.begin() as c:
            # Match native handoff lock order: lane -> current event -> writer/custody.
            owner=self.inbox._lock(c,lane)
            if owner is None or owner["term"]!=term:return fail("FIXTURE_ADVISORY_TERM_STALE")
            e=self.inbox.events
            er=c.execute(sa.select(e).where(e.c.identity==claim.identity,e.c.lane_key==lane)).mappings().one_or_none()
            if (er is None or er["symbol"]!=symbol or er["state"]!="CLAIMED" or er["token"]!=claim.token
                    or er["term"]!=term or er["payload"]!=payload or er["digest"]!=event_digest):
                return fail("FIXTURE_ADVISORY_CLAIM_STALE")
            inv=self._lock_inventory(c,symbol,claim.scope,key,term)
            if inv is None or inv["snapshot_id"]!=snapshot_id or (inv["holding"],inv["orderable"])!=(h.quantity,h.orderable):
                return fail("FIXTURE_CUSTODY_CHANGED")
            enrollment=self._row(c,self.enrollments,key);en=self._enrollment(enrollment,key)
            if (en is None or en["symbol"]!=symbol or en["contract_sha"]!=decision.contract_sha
                    or decision.classification not in MODES[en["mode"]][1]):
                return fail("FIXTURE_ENROLLMENT_UNPROVEN")
            old=self._row(c,self.targets,key)
            if old is not None:
                retained=self._verified_target(c,old,key,enrollment)
                return (TargetAudit("FIRST_TARGET_ALREADY_FROZEN_AUDIT_ONLY",retained.body,retained.digest)
                        if retained is not None else fail("FIXTURE_ORIGINAL_TARGET_CORRUPT"))
            if en["buy_epoch"]!=claim.scope.epoch:return fail("FIXTURE_CROSS_EPOCH_ENROLLMENT_UNPROVEN")
            if self._unresolved(c,symbol,key):return fail("FIXTURE_UNRESOLVED_SELL")
            if not fresh():return fail("FIXTURE_QUOTE_STALE")
            body=dict(key=key,symbol=symbol,contract_sha=decision.contract_sha,enrollment_digest=enrollment["digest"],
                fixture_only=True,mode=en["mode"],decision_epoch=claim.scope.epoch,decision_date=claim.scope.trading_date.isoformat(),
                event_id=claim.identity,event_digest=event_digest,source_at=event.source_at.isoformat(),observed_at=event.observed_at.isoformat(),
                decision_price=str(decision.decision_price),price_field=decision.price_field,holding=h.quantity,orderable=h.orderable,
                snapshot_id=snapshot_id,custody_revision=inv["revision"],target_qty=decision.target_qty,
                classification=decision.classification,reason=decision.reason,classifier_evidence=decision.classifier_evidence,
                classifier_digest=decision.classifier_digest)
            # Explicit prospective historical-source capture only; exact same
            # original target writer/claim/custody and one immutable INSERT.
            capture=getattr(self,"_historical_target_capture",None)
            if capture is not None:
                from copy import deepcopy
                writer=c.execute(sa.select(self.g.writer).where(self.g._where(self.g.writer,dict(market=key["market"],account=key["account"])))).mappings().one()
                binding_row=c.execute(sa.select(self.g.binding).where(self.g._where(self.g.binding,dict(market=key["market"],account=key["account"],
                    epoch=claim.scope.epoch,owner=key["owner"],lifecycle=key["cycle"])))).mappings().one()
                poll=c.execute(sa.select(self.g.balance_poll_state).where(self.g._where(self.g.balance_poll_state,dict(market=key["market"],account=key["account"])))).mappings().one()
                extra=capture(claim=deepcopy(claim),holdings=deepcopy(holdings),decision=deepcopy(decision),inventory=deepcopy(dict(inv)),
                    body=deepcopy(body),writer=deepcopy(dict(writer)),binding_row=deepcopy(dict(binding_row)),poll=deepcopy(dict(poll)),capture_at=start)
                if (type(extra) is not dict or set(extra)!={"historical_source"} or type(extra["historical_source"]) is not dict
                    or set(extra["historical_source"])!={"body","digest"} or type(extra["historical_source"]["body"]) is not str
                    or len(extra["historical_source"]["body"].encode())>262144 or sha256(extra["historical_source"]["body"].encode()).hexdigest()!=extra["historical_source"]["digest"] or not fresh()):
                    raise RuntimeError("FIXTURE_HISTORICAL_TARGET_CAPTURE_UNPROVEN")
                body.update(extra)
            body_json=dump(body);body_digest=digest(body)
            c.execute(self.targets.insert().values(**key,symbol=symbol,contract_sha=decision.contract_sha,body=body_json,digest=body_digest))
            if not fresh():raise RuntimeError("FIXTURE_QUOTE_EXPIRED_BEFORE_COMMIT")
        return TargetAudit("FIRST_TARGET_FROZEN_AUDIT_ONLY",body_json,body_digest)

    def read_audit(self,*,scope,symbol,cycle,contract_sha):
        try:key=key_for(scope,symbol,cycle)
        except ValueError:return TargetAudit("FIXTURE_IDENTITY_UNPROVEN")
        with self.engine.connect() as c:
            en=self._row(c,self.enrollments,key);body=self._enrollment(en,key)
            if body is None or body["symbol"]!=symbol or body["contract_sha"]!=contract_sha:return TargetAudit("FIXTURE_ENROLLMENT_UNPROVEN")
            row=self._row(c,self.targets,key)
            if row is None:return TargetAudit("FIXTURE_NO_TARGET")
            return self._verified_target(c,row,key,en) or TargetAudit("FIXTURE_ORIGINAL_TARGET_CORRUPT")


def remainder_example(*,target,confirmed_stage_fill,open_or_uncertain,known_terminal,holding,orderable,unreflected_local_reserved):
    """Arithmetic only; unreflected local reserves exclude broker-reflected quantities.

    These inputs are synthetic, not authenticated proofs. If reflection is
    unknown the real order gate must deny, not apply this arithmetic.
    """
    if (not all(qty(v) for v in (target,confirmed_stage_fill,holding,orderable,unreflected_local_reserved))
            or confirmed_stage_fill>target or orderable>holding or type(open_or_uncertain) is not bool or type(known_terminal) is not bool):
        return ("INPUT_UNPROVEN",0,False)
    if open_or_uncertain or not known_terminal:return ("WAIT_ORIGINAL_TERMINAL",0,False)
    if target==0:return ("NO_TARGET_NOT_STAGE_COMPLETION",0,False)
    if confirmed_stage_fill==target:return ("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",0,False)
    if holding==0:return ("CUSTODY_ZERO_NOT_SYNTHETIC_TP_FILL",0,False)
    return ("REMAINDER_AUDIT_ONLY",min(target-confirmed_stage_fill,max(0,min(holding,orderable)-unreflected_local_reserved)),False)
