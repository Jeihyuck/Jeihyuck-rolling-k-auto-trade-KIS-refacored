"""Exact isolated TQQQ TP1/TP2 stage identity and original receipt evidence.

Native strategy's first stage aliases use one semantic group; TP2 uses its
own group after confirmed first-stage fill and fresh residual custody.
No new thresholds, no inferred fills, no broker or production access.
"""
from dataclasses import asdict,dataclass
from datetime import date,datetime
from decimal import Decimal
from hashlib import sha256
from types import SimpleNamespace
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementObservation,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from .decision_payload import _dump,_scope,decode,event_identity
from .settlement_inbox import _digest

ACTION="TAKE_PROFIT_TQQQ_INFINITE"
INITIAL_STAGES=frozenset({"TP1","TP1_DEFENSE","TP1_REBOUND","CAPITAL_RECOVERY"})


@dataclass(frozen=True)
class TQQQExitProof:
    scope:object
    identity:SemanticActionIdentity
    native_stage:str
    group:str
    qty:int
    holding:int
    orderable:int
    event_id:str
    event_digest:str
    prior_digest:str|None

    def payload(self):
        i=asdict(self.identity);i["trade_date"]=self.identity.trade_date.isoformat()
        data=dict(scope=_scope(self.scope),identity=i,stage=self.native_stage,group=self.group,qty=self.qty,holding=self.holding,
                  orderable=self.orderable,event_id=self.event_id,event_digest=self.event_digest,prior_digest=self.prior_digest)
        return {"data":data,"digest":sha256(_dump(data).encode()).hexdigest()}


@dataclass(frozen=True)
class FirstExit:
    status:str
    stage:str|None=None
    residual:int=0
    digest:str|None=None
    qty:int=0
    day:date|None=None
    attempt_id:str|None=None
    broker_order_no:str|None=None
    observed_at:datetime|None=None


def _stage_exit(conn,g,*,scope,cycle,outcomes,events,group,prior_digest=None):
    fail=lambda reason:FirstExit(reason)
    account=sha256(scope.account.encode()).hexdigest()
    ident=SemanticActionIdentity("practice",account,"US",scope.epoch,"TQQQ_INFINITE",cycle,ACTION,scope.trading_date,action_instance=group)
    pt,a,r,t,k,o,e,j=g.tqqq_exit_proofs,g.actions,g.reservations,g.attempts,g.ack_bindings,outcomes,events,g.dispatch_journal
    src=pt.join(r,r.c.attempt_id==pt.c.attempt_id).join(a,a.c.action_key==r.c.action_key).join(t,t.c.attempt_id==r.c.attempt_id).outerjoin(k,k.c.attempt_id==r.c.attempt_id).outerjoin(o,o.c.attempt_id==r.c.attempt_id).outerjoin(e,e.c.identity==o.c.identity).outerjoin(j,j.c.attempt_id==r.c.attempt_id)
    x=conn.execute(sa.select(pt,a,r,t,k,o,e,j).select_from(src).where(pt.c.market=="US",pt.c.account==account,pt.c.epoch==scope.epoch,pt.c.cycle==cycle,pt.c.stage_group==group)).mappings().one_or_none()
    if x is None:
        if group!="TP1":return fail("TQQQ_TERMINAL_EXIT_ABSENT")
        # An earlier untracked legacy exit cannot be treated as no exit.
        prior=conn.execute(sa.select(a.c.action_key).where(a.c.market=="US",a.c.account_id==account,a.c.trading_epoch_id==scope.epoch,
            a.c.strategy_owner=="TQQQ_INFINITE",a.c.lifecycle_id==cycle,a.c.action==ACTION).limit(1)).first()
        return fail("TQQQ_FIRST_EXIT_LEGACY_PROOF_REQUIRED" if prior else "TQQQ_FIRST_EXIT_ABSENT")
    try:
        proof=x[pt.c.payload];p=proof["data"];day=x[a.c.trade_date];requested=x[r.c.requested];qty=x[r.c.filled];attempt=x[r.c.attempt_id];client=x[r.c.client_key]
        partial=group=="TP1" and 0<qty<requested and x[t.c.attempt_state]=="CANCELLED_PARTIAL_FILL" and x[a.c.action_state]=="PARTIALLY_SATISFIED"
        full=0<qty==requested and x[t.c.attempt_state]=="FILLED" and x[a.c.action_state]=="SATISFIED"
        old_identity=asdict(SemanticActionIdentity("practice",account,"US",scope.epoch,"TQQQ_INFINITE",cycle,ACTION,day,action_instance=group));old_identity["trade_date"]=day.isoformat()
        if (p["identity"]!=old_identity or p["scope"]!=_scope(type(scope)(scope.market,scope.account,day,scope.epoch))
                or x[r.c.market]!="US" or x[r.c.account]!=account or x[r.c.symbol]!="TQQQ"
                or proof["digest"]!=sha256(_dump(p).encode()).hexdigest() or x[pt.c.proof_digest]!=proof["digest"] or p["group"]!=group or p["stage"] not in ({"TP1","TP1_DEFENSE","TP1_REBOUND"} if group=="TP1" else {group})
                or p["identity"]["lifecycle_id"]!=cycle or p["qty"]!=requested or p["holding"]<requested or p["prior_digest"]!=prior_digest
                or x[a.c.action_key]!=ident.action_key or x[a.c.action_instance]!=group or not (partial or full) or x[a.c.active_attempt_id] is not None
                or x[a.c.target_qty]!=requested or x[a.c.cumulative_filled_qty]!=qty
                or x[r.c.terminal] is not True or x[t.c.authoritative] is not True
                or x[t.c.cumulative_filled_qty]!=qty or x[t.c.client_order_key]!=client or x[k.c.side]!="SELL"
                or x[k.c.market]!="US" or x[k.c.account]!=account or x[k.c.symbol]!="TQQQ" or x[k.c.client_key]!=client or x[k.c.trade_date]!=day
                or x[o.c.identity]!=p["event_id"] or x[o.c.digest]!=p["event_digest"] or x[e.c.state]!="DONE" or x[e.c.digest]!=p["event_digest"]
                or x[j.c.action_key]!=ident.action_key or x[j.c.status] not in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")
                or type(day) is not date or day>scope.trading_date):
            return fail("TQQQ_FIRST_EXIT_UNRESOLVED")
        linked_event=decode(x[e.c.payload],x[e.c.digest])
        if event_identity(linked_event)!=p["event_id"] or linked_event.event.symbol!="TQQQ" or linked_event.event.scope.trading_date!=day:
            return fail("TQQQ_FIRST_EXIT_EVIDENCE_UNPROVEN")
        ns=SimpleNamespace(env="practice",market="US",account_scope=account,trading_epoch_id=scope.epoch,strategy_owner="TQQQ_INFINITE",
            position_cycle_id=cycle,client_order_key=client,side="SELL",broker_trade_date=day,exchange=x[k.c.exchange])
        key=canonical_settlement_key(ns)
        z=conn.execute(sa.select(applications,evidence).select_from(applications.join(evidence,evidence.c.evidence_id==applications.c.last_evidence_id)).where(applications.c.settlement_key==key)).mappings().one_or_none()
        if (z is None or z[applications.c.applied_qty]!=qty or z[applications.c.priced_qty]!=qty or z[applications.c.requested_qty]!=requested
            or z[applications.c.currency]!="USD" or z[applications.c.price_status]!="CONFIRMED" or z[applications.c.settlement_status]!=("PARTIALLY_SETTLED" if partial else "SETTLED")
            or any(z[applications.c[c]]!=v for c,v in vars(ns).items())
            or any(z[evidence.c[c]]!=v for c,v in vars(ns).items())
            or z[evidence.c.evidence_type]!="KIS_ORDER_CUMULATIVE_ACTUAL" or z[evidence.c.confirmed_cumulative_qty]!=qty
            or z[evidence.c.broker_order_no]!=x[k.c.broker_order_no]):return fail("TQQQ_FIRST_EXIT_ECONOMICS_UNPROVEN")
        # Use the exact durable original cumulative receipt text, never infer
        # its decimal price or individual execution time from another field.
        rr=g.receipts;rows=conn.execute(sa.select(rr).where(rr.c.attempt_id==attempt,rr.c.state=="APPLIED",
            rr.c.body["observation"]["cumulative_qty"].as_integer()==qty,
            rr.c.body["observation"]["evidence_digest"].as_string()==z[evidence.c.evidence_digest]).limit(2)).mappings().all()
        if len(rows)!=1:return fail("TQQQ_FIRST_EXIT_RECEIPT_UNPROVEN")
        body=rows[0]["body"];ob=dict(body["observation"]);ob["broker_trade_date"]=date.fromisoformat(ob["broker_trade_date"]);ob["execution_price"]=Decimal(ob["execution_price"])
        obs=SettlementObservation(**ob)
        if (_digest(body)!=rows[0]["digest"] or body["symbol"]!="TQQQ" or body["attempt_id"]!=attempt
                or _evidence_id(obs)!=z[evidence.c.evidence_id] or canonical_settlement_key(obs)!=key
                or obs.broker_order_no!=x[k.c.broker_order_no] or obs.cumulative_qty!=qty):
            return fail("TQQQ_FIRST_EXIT_RECEIPT_UNPROVEN")
        residual=p["holding"]-qty
        digest_parts=[proof["digest"],x[k.c.proof_digest],z[evidence.c.evidence_id],rows[0]["digest"],qty,str(z[applications.c.applied_notional])]
        if partial:
            # Native policy recognizes a positive attributed SELL fill after
            # terminal cancellation; the canceled remainder is not a fill.
            ct,nc=g.cancel_proofs,g.tqqq_cancel_proofs
            c=conn.execute(sa.select(ct,nc).select_from(ct.join(nc,nc.c.attempt_id==ct.c.attempt_id)).where(ct.c.attempt_id==attempt)).mappings().one_or_none()
            if c is None:return fail("TQQQ_FIRST_EXIT_CANCEL_UNPROVEN")
            cb=c[nc.c.body];cp=cb["proof"];cw=cp["custody_witness"]
            if (c[nc.c.digest]!=_digest(cb) or c[ct.c.proof_digest]!=c[nc.c.digest]
                or cb["identity"]!=old_identity or cb["symbol"]!="TQQQ" or cb["attempt_id"]!=attempt
                or cp["authoritative"] is not True or cp["requested"]!=requested or cp["filled"]!=qty
                or cp["cancelled"]!=requested-qty or cp["open_qty"]!=0 or cp["trade_date"]!=day.isoformat()
                or cp["broker_order_no"]!=x[k.c.broker_order_no] or cp["client_key"]!=client or cp["exchange"]!=x[k.c.exchange]
                or c[ct.c.market]!="US" or c[ct.c.account]!=account or c[ct.c.trade_date]!=day or c[ct.c.exchange]!=cp["exchange"]
                or c[ct.c.cancel_order_no]!=cp["cancel_order_no"] or c[ct.c.filled]!=qty or c[ct.c.cancelled]!=requested-qty
                or cw["ack_proof_digest"]!=x[k.c.proof_digest] or cw["writer_term"]!=x[r.c.writer_term]
                or cw["holding"]!=residual or Decimal(cw["notional"])!=z[applications.c.applied_notional]):
                return fail("TQQQ_FIRST_EXIT_CANCEL_UNPROVEN")
            digest_parts.append(c[nc.c.digest])
        digest=sha256(_dump(digest_parts).encode()).hexdigest()
        return FirstExit("TQQQ_FIRST_EXIT_VERIFIED" if group=="TP1" else "TQQQ_TERMINAL_EXIT_VERIFIED",p["stage"],residual,digest,qty,day,attempt,x[k.c.broker_order_no],linked_event.event.observed_at)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return fail("TQQQ_FIRST_EXIT_EVIDENCE_UNPROVEN")


def first_exit(conn,g,*,scope,cycle,outcomes,events):
    return _stage_exit(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events,group="TP1")


def terminal_exit(conn,g,*,scope,cycle,outcomes,events):
    """Prove full exit using exact linked native receipt, never a zero balance alone.

    This is deliberately read-only. Cash and complete broker custody must
    independently establish cycle completion before any restart authorization.
    """
    prior=first_exit(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events)
    if prior.status=="TQQQ_FIRST_EXIT_VERIFIED":
        final=_stage_exit(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events,
            group="TP2",prior_digest=prior.digest)
        if final.status!="TQQQ_TERMINAL_EXIT_VERIFIED" or final.qty!=prior.residual:
            return FirstExit("TQQQ_TERMINAL_EXIT_UNPROVEN")
    else:
        # CAPITAL_RECOVERY is an alternative initial full-exit stage.
        # An unresolved TP1 or unclassified historic action is not evidence
        # that this alternative is safe.
        a=g.actions;account=sha256(scope.account.encode()).hexdigest()
        other=conn.execute(sa.select(a.c.action_key).where(a.c.market=="US",a.c.account_id==account,
            a.c.trading_epoch_id==scope.epoch,a.c.strategy_owner=="TQQQ_INFINITE",a.c.lifecycle_id==cycle,a.c.action==ACTION,
            sa.or_(a.c.action_instance.is_(None),a.c.action_instance!="CAPITAL_RECOVERY")).limit(1)).first()
        if other:return FirstExit("TQQQ_TERMINAL_EXIT_UNPROVEN")
        final=_stage_exit(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events,group="CAPITAL_RECOVERY")
    if final.status!="TQQQ_TERMINAL_EXIT_VERIFIED" or final.residual!=0:
        return FirstExit("TQQQ_TERMINAL_EXIT_UNPROVEN")
    return final


def linked_stage_current(conn,g,*,scope,identity,symbol,attempt_id,custody,outcomes,events):
    if symbol!="TQQQ" or identity.strategy_owner!="TQQQ_INFINITE" or identity.action!=ACTION:return False
    table=g.tqqq_exit_proofs
    row=conn.execute(sa.select(table).where(table.c.attempt_id==attempt_id)).mappings().one_or_none()
    try:
        if row is None:return False
        payload=row["payload"];p=payload["data"];digest=sha256(_dump(p).encode()).hexdigest()
        i=asdict(identity);i["trade_date"]=identity.trade_date.isoformat()
        if (payload["digest"]!=digest or row["proof_digest"]!=digest or p["identity"]!=i or p["scope"]!=_scope(scope)
            or p["group"]!=identity.action_instance or row["stage_group"]!=p["group"] or row["cycle"]!=identity.lifecycle_id
            or (p["holding"],p["orderable"])!=(custody["holding"],custody["orderable"])):return False
        linked=conn.execute(sa.select(outcomes.c.identity,outcomes.c.digest,outcomes.c.qty).select_from(outcomes.join(events,events.c.identity==outcomes.c.identity)).where(
            outcomes.c.attempt_id==attempt_id,outcomes.c.action_key==identity.action_key,
            events.c.state=="DONE",events.c.digest==outcomes.c.digest,events.c.symbol==symbol)).one_or_none()
        if linked is None or tuple(linked)!=(p["event_id"],p["event_digest"],p["qty"]):return False
        if p["group"]=="TP2":
            prior=first_exit(conn,g,scope=scope,cycle=identity.lifecycle_id,outcomes=outcomes,events=events)
            return prior.status=="TQQQ_FIRST_EXIT_VERIFIED" and prior.digest==p["prior_digest"] and prior.residual==p["holding"]
        return p["group"] in ("TP1","CAPITAL_RECOVERY") and p["prior_digest"] is None
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False
