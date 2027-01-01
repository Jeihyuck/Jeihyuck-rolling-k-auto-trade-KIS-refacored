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
    post_tp1_state_digest:str|None=None
    retry_parent:str|None=None
    retry_digest:str|None=None
    partial_parent:str|None=None
    partial_digest:str|None=None

    def payload(self):
        i=asdict(self.identity);i["trade_date"]=self.identity.trade_date.isoformat()
        data=dict(scope=_scope(self.scope),identity=i,stage=self.native_stage,group=self.group,qty=self.qty,holding=self.holding,
                  orderable=self.orderable,event_id=self.event_id,event_digest=self.event_digest,prior_digest=self.prior_digest,
                  post_tp1_state_digest=self.post_tp1_state_digest,retry_parent=self.retry_parent,retry_digest=self.retry_digest)
        if self.partial_parent is not None:data.update(partial_parent=self.partial_parent,partial_digest=self.partial_digest)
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
    post_tp1_state_digest:str|None=None
    stage_target:int|None=None


# Only the existing account-writer-held pre-I/O helper may opt in. The
# immutable root witness lives for one read-only verification invocation,
# not for a quote, reservation, owner term or later arm/dispatch callback.
_WRITER_TP1_READ_TOKEN = object()


class _WriterTP1Read:
    __slots__=("conn","txn","nested","g","scope","cycle","outcomes","events","enabled","root")

    def __init__(self,conn,g,*,scope,cycle,outcomes,events):
        self.conn=conn;self.txn=conn.get_transaction();self.nested=conn.get_nested_transaction()
        self.g=g;self.scope=scope;self.cycle=cycle;self.outcomes=outcomes;self.events=events
        self.enabled=True;self.root=None

    def disable(self):
        self.enabled=False;self.root=None

    def prior(self,conn,g,*,scope,cycle,outcomes,events):
        if (not self.enabled or conn is not self.conn or conn.get_transaction() is not self.txn
                or conn.get_nested_transaction() is not self.nested or not conn.in_transaction()
                or g is not self.g or scope!=self.scope or cycle!=self.cycle
                or outcomes is not self.outcomes or events is not self.events):
            self.disable()
            return first_exit(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events)
        if self.root is None:
            # The first read occurs at the original proof point, after the
            # earlier exact parent checks. Never reuse a failed/older root.
            eligible=[]
            root=first_exit(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events,_root_eligibility=eligible)
            if root.status=="TQQQ_FIRST_EXIT_VERIFIED" and eligible==[True]:
                self.root=root
            else:
                self.disable()
            return root
        return self.root


def _stage_exit(conn,g,*,scope,cycle,outcomes,events,group,prior_digest=None,attempt_id=None,_tp1_read=None,_root_eligibility=None):
    fail=lambda reason:FirstExit(reason)
    account=sha256(scope.account.encode()).hexdigest()
    ident=SemanticActionIdentity("practice",account,"US",scope.epoch,"TQQQ_INFINITE",cycle,ACTION,scope.trading_date,action_instance=group)
    pt,a,r,t,k,o,e,j=g.tqqq_exit_proofs,g.actions,g.reservations,g.attempts,g.ack_bindings,outcomes,events,g.dispatch_journal
    src=pt.join(r,r.c.attempt_id==pt.c.attempt_id).join(a,a.c.action_key==r.c.action_key).join(t,t.c.attempt_id==r.c.attempt_id).outerjoin(k,k.c.attempt_id==r.c.attempt_id).outerjoin(o,o.c.attempt_id==r.c.attempt_id).outerjoin(e,e.c.identity==o.c.identity).outerjoin(j,j.c.attempt_id==r.c.attempt_id)
    x=conn.execute(sa.select(pt,a,r,t,k,o,e,j).select_from(src).where(pt.c.market=="US",pt.c.account==account,pt.c.epoch==scope.epoch,pt.c.cycle==cycle,pt.c.stage_group==group,
        pt.c.attempt_id==attempt_id if attempt_id is not None else sa.true()).order_by(t.c.attempt_no.desc()).limit(1)).mappings().one_or_none()
    if x is None:
        if group!="TP1":return fail("TQQQ_TERMINAL_EXIT_ABSENT")
        # An earlier untracked legacy exit cannot be treated as no exit.
        prior=conn.execute(sa.select(a.c.action_key).where(a.c.market=="US",a.c.account_id==account,a.c.trading_epoch_id==scope.epoch,
            a.c.strategy_owner=="TQQQ_INFINITE",a.c.lifecycle_id==cycle,a.c.action==ACTION).limit(1)).first()
        return fail("TQQQ_FIRST_EXIT_LEGACY_PROOF_REQUIRED" if prior else "TQQQ_FIRST_EXIT_ABSENT")
    try:
        proof=x[pt.c.payload];p=proof["data"];day=date.fromisoformat(p["identity"]["trade_date"]);requested=x[r.c.requested];qty=x[r.c.filled];attempt=x[r.c.attempt_id];client=x[r.c.client_key]
        historical=attempt_id is not None
        partial=group in ("TP1","TP2","CAPITAL_RECOVERY") and 0<qty<requested and x[t.c.attempt_state]=="CANCELLED_PARTIAL_FILL"
        full=0<qty==requested and x[t.c.attempt_state]=="FILLED"
        if _tp1_read is not None and (not historical or not partial or group!="TP2"
                or day!=scope.trading_date or p.get("post_tp1_state_digest") is not None):
            _tp1_read.disable()
        target=x[a.c.target_qty];continued=p.get("partial_parent") is not None
        if (type(target) is not int or target<requested or (not continued and target!=requested)
            or continued and (group not in ("TP2","CAPITAL_RECOVERY") or target==requested)
            or not historical and (x[a.c.active_attempt_id] is not None
                or x[a.c.action_state]!=("PARTIALLY_SATISFIED" if partial else "SATISFIED")
                or x[a.c.cumulative_filled_qty]!=target-requested+qty
                or x[a.c.remaining_target_qty]!=requested-qty)):
            return fail("TQQQ_FIRST_EXIT_UNRESOLVED")
        old_identity=asdict(SemanticActionIdentity("practice",account,"US",scope.epoch,"TQQQ_INFINITE",cycle,ACTION,day,action_instance=group));old_identity["trade_date"]=day.isoformat()
        if (p["identity"]!=old_identity or p["scope"]!=_scope(type(scope)(scope.market,scope.account,day,scope.epoch))
                or x[r.c.market]!="US" or x[r.c.account]!=account or x[r.c.symbol]!="TQQQ"
                or proof["digest"]!=sha256(_dump(p).encode()).hexdigest() or x[pt.c.proof_digest]!=proof["digest"] or p["group"]!=group or p["stage"] not in ({"TP1","TP1_DEFENSE","TP1_REBOUND"} if group=="TP1" else {group})
                or p["identity"]["lifecycle_id"]!=cycle or p["qty"]!=requested or p["holding"]<requested or p["prior_digest"]!=prior_digest
                or group!="TP2" and p.get("post_tp1_state_digest") is not None
                or x[a.c.action_key]!=ident.action_key or x[a.c.action_instance]!=group or not (partial or full)
                or group!="TP1" and (partial or continued) and p["holding"]!=requested
                or x[r.c.terminal] is not True or x[t.c.authoritative] is not True
                or x[t.c.cumulative_filled_qty]!=qty or x[t.c.client_order_key]!=client or x[k.c.side]!="SELL"
                or x[k.c.market]!="US" or x[k.c.account]!=account or x[k.c.symbol]!="TQQQ" or x[k.c.client_key]!=client or x[k.c.trade_date]!=day
                or x[o.c.identity]!=p["event_id"] or x[o.c.digest]!=p["event_digest"] or x[e.c.state]!="DONE" or x[e.c.digest]!=p["event_digest"]
                or x[j.c.action_key]!=ident.action_key or x[j.c.status] not in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")
                or type(day) is not date or day>scope.trading_date):
            return fail("TQQQ_FIRST_EXIT_UNRESOLVED")
        linked_event=decode(x[e.c.payload],x[e.c.digest])
        latest=conn.execute(sa.select(t.c.attempt_id).where(t.c.action_key==ident.action_key).order_by(t.c.attempt_no.desc()).limit(1)).scalar_one_or_none()
        if (event_identity(linked_event)!=p["event_id"] or linked_event.event.symbol!="TQQQ" or linked_event.event.scope.trading_date!=day
            or not historical and (latest!=attempt or x[a.c.trade_date]>day)
            or not verify_exit_retry_lineage(conn,g,scope=scope,cycle=cycle,group=group,data=p,
                attempt_id=attempt,attempt_no=x[t.c.attempt_no],observed_at=linked_event.event.observed_at,outcomes=outcomes,events=events,
                _tp1_read=_tp1_read)):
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
        status="TQQQ_FIRST_EXIT_VERIFIED" if group=="TP1" else "TQQQ_FINAL_PARTIAL_CANCEL_VERIFIED" if partial else "TQQQ_TERMINAL_EXIT_VERIFIED"
        if _root_eligibility is not None:
            # Record eligibility from these exact already-verified row values,
            # not a second query or an assertion supplied by the caller. The
            # optimization is only for a full initial current-day TP1 root.
            _root_eligibility.append(group=="TP1" and full and day==scope.trading_date
                and type(x[t.c.attempt_no]) is int and x[t.c.attempt_no]==1
                and p.get("retry_parent") is None and p.get("retry_digest") is None
                and p.get("partial_parent") is None and p.get("partial_digest") is None)
        return FirstExit(status,p["stage"],residual,digest,qty,day,attempt,x[k.c.broker_order_no],linked_event.event.observed_at,p.get("post_tp1_state_digest"),target)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,RecursionError):return fail("TQQQ_FIRST_EXIT_EVIDENCE_UNPROVEN")


def first_exit(conn,g,*,scope,cycle,outcomes,events,_root_eligibility=None):
    return _stage_exit(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events,group="TP1",_root_eligibility=_root_eligibility)


def verified_post_tp1_holding(conn,g,*,scope,cycle,prior,holding):
    """Bounded current cycle original BUY proof after a verified TP1.

    No synthetic increase to residual quantity: later BUY must have actual
    attributed receipt, cash/position evidence and preserved stage lineage.
    """
    if prior.status!="TQQQ_FIRST_EXIT_VERIFIED" or holding<=prior.residual:return None
    from .tqqq_cycle_settlement import state_digest
    md=g.metadata.tables
    t=md.get("cc_v4_iso_tqqq_cycle_state");r=md.get("cc_v4_iso_buy_cash_reservation");j=md.get("cc_v4_iso_buy_cash_refresh")
    if any(x is None for x in (t,r,j)):return None
    account=sha256(scope.account.encode()).hexdigest()
    key=dict(market="US",account=account,epoch=scope.epoch,cycle=cycle)
    # All exact linked BUY metadata, including optional cash/cancel proof,
    # share the same account/attempt snapshot. Each join targets a PK;
    # never scan historic fills or lock/release cash in this proof reader.
    a,at,k,c=g.actions,g.attempts,g.ack_bindings,g.cancel_proofs
    source=(t.outerjoin(r,r.c.attempt_id==t.c.attempt_id)
        .outerjoin(j,j.c.attempt_id==t.c.attempt_id)
        .outerjoin(k,k.c.attempt_id==t.c.attempt_id)
        .outerjoin(a,a.c.action_key==r.c.action_key)
        .outerjoin(at,at.c.attempt_id==t.c.attempt_id)
        .outerjoin(c,c.c.attempt_id==t.c.attempt_id))
    linked=conn.execute(sa.select(t,r,j,k,a,at,c).select_from(source).where(g._where(t,key))).mappings().one_or_none()
    if linked is None:return None
    def fields(table,pk):
        return None if linked[table.c[pk]] is None else {col.name:linked[col] for col in table.c}
    row=fields(t,"attempt_id")
    try:
        meta=row["state"]["metadata"]
        if (row["state_digest"]!=state_digest(row) or not row["custody_proven"] or row["holding"]!=holding
            or row["state"]["cycle_id"]!=cycle or meta["post_tp1_exit_digest"]!=prior.digest or meta["post_tp1_residual"]!=prior.residual
            or meta["profit_stage"]!=prior.stage+"_FILLED" or meta["tp1_sold_qty"]!=prior.qty
            or meta["broker_qty"]!=holding or date.fromisoformat(row["state"]["last_buy_date"])<prior.day):return None
        aid=row["attempt_id"];res=fields(r,"attempt_id")
        paid=fields(j,"attempt_id");ack=fields(k,"attempt_id")
        if res is None or ack is None:return None
        payload=res["native_tqqq_buy_proof"];p=payload["data"];pmeta=p["cycle_after"]["metadata"];i=p["identity"]
        if (payload["digest"]!=row["reservation_proof_digest"] or payload["digest"]!=sha256(_dump(p).encode()).hexdigest()
            or res["filled_qty"]!=row["filled_qty"] or res["filled_cost_micros"]!=row["filled_cost_micros"]
            or p["holding"]<prior.residual or p["holding"]+row["filled_qty"]!=holding or not p["prior_state_digest"]
            or any(pmeta.get(k)!=meta.get(k) for k in ("post_tp1_exit_digest","post_tp1_residual","profit_stage","tp1_sold_qty"))
            or i["account_id"]!=account or i["trading_epoch_id"]!=scope.epoch or i["lifecycle_id"]!=cycle
            or i["strategy_owner"]!="TQQQ_INFINITE" or i["action"]!="TQQQ_INFINITE_BUY"
            or ack["side"]!="BUY" or ack["symbol"]!="TQQQ" or ack["market"]!="US" or ack["account"]!=account
            or ack["client_key"]!=res["client_key"]):return None
        action=fields(a,"action_key");attempt=fields(at,"attempt_id")
        if (action is None or attempt is None or action["active_attempt_id"] is not None
            or action["cumulative_filled_qty"]!=row["filled_qty"] or attempt["cumulative_filled_qty"]!=row["filled_qty"]
            or attempt["authoritative"] is not True or attempt["action_key"]!=res["action_key"]):return None
        cancel_digest=None
        if row["filled_qty"]==res["qty"]:
            # Risk-reducing SELL may proceed with verified actual custody even
            # while the independent BUY cash release is still pending.
            if action["action_state"]!="SATISFIED" or attempt["attempt_state"]!="FILLED" or not row["fill_complete"]:return None
        else:
            cancel=fields(c,"attempt_id")
            if (not res["terminal"] or paid is None or paid["market"]!="US" or paid["account"]!=account
                or action["action_state"]!="PARTIALLY_SATISFIED" or attempt["attempt_state"]!="CANCELLED_PARTIAL_FILL"
                or cancel is None or cancel["filled"]!=row["filled_qty"] or cancel["cancelled"]!=res["qty"]-row["filled_qty"]):return None
            cancel_digest=cancel["proof_digest"]
        ns=SimpleNamespace(env="practice",market="US",account_scope=account,trading_epoch_id=scope.epoch,strategy_owner="TQQQ_INFINITE",
            position_cycle_id=cycle,client_order_key=res["client_key"],side="BUY",broker_trade_date=ack["trade_date"],exchange=ack["exchange"])
        sk=canonical_settlement_key(ns)
        qty=row["filled_qty"]
        rr=g.receipts
        source=(applications.join(evidence,evidence.c.evidence_id==applications.c.last_evidence_id)
            .join(rr,sa.and_(rr.c.attempt_id==aid,rr.c.state=="APPLIED",
                rr.c.body["observation"]["cumulative_qty"].as_integer()==qty,
                rr.c.body["observation"]["evidence_digest"].as_string()==evidence.c.evidence_digest)))
        # Canonical settlement PK and attempt-scoped receipt; reject even a
        # second matching receipt rather than picking an arbitrary one.
        matches=conn.execute(sa.select(applications,evidence,rr).select_from(source)
            .where(applications.c.settlement_key==sk).limit(2)).mappings().all()
        if len(matches)!=1:return None
        econ=matches[0]
        if (qty<=0 or econ[applications.c.applied_qty]!=qty or econ[applications.c.priced_qty]!=qty
            or econ[applications.c.applied_notional]*1_000_000!=row["filled_cost_micros"] or econ[applications.c.price_status]!="CONFIRMED"
            or econ[evidence.c.evidence_type]!="KIS_ORDER_CUMULATIVE_ACTUAL" or econ[evidence.c.confirmed_cumulative_qty]!=qty
            or econ[evidence.c.broker_order_no]!=ack["broker_order_no"] or any(econ[applications.c[k]]!=v or econ[evidence.c[k]]!=v for k,v in vars(ns).items())):return None
        body=econ[rr.c.body];od=dict(body["observation"]);od["broker_trade_date"]=date.fromisoformat(od["broker_trade_date"]);od["execution_price"]=Decimal(od["execution_price"])
        obs=SettlementObservation(**od)
        if (_digest(body)!=econ[rr.c.digest] or body["attempt_id"]!=aid or body["symbol"]!="TQQQ"
            or _evidence_id(obs)!=econ[evidence.c.evidence_id] or canonical_settlement_key(obs)!=sk):return None
        return sha256(_dump([prior.digest,row["state_digest"],payload["digest"],cancel_digest,econ[rr.c.digest],holding]).encode()).hexdigest()
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return None


def _final_remainder_witness(conn,g,*,scope,cycle,group,outcomes,events,prior_digest=None,attempt_id=None,_tp1_read=None):
    positive=_stage_exit(conn,g,scope=scope,cycle=cycle,group=group,outcomes=outcomes,events=events,
        prior_digest=prior_digest,attempt_id=attempt_id,_tp1_read=_tp1_read)
    if positive.status=="TQQQ_FINAL_PARTIAL_CANCEL_VERIFIED":return positive
    if _tp1_read is not None:_tp1_read.disable()
    zero=zero_stage_cancellation(conn,g,scope=scope,cycle=cycle,group=group,outcomes=outcomes,events=events,attempt_id=attempt_id)
    if (zero.status=="TQQQ_ZERO_STAGE_CANCEL_VERIFIED" and zero.stage_target is not None
        and zero.stage_target>zero.requested and zero.requested==zero.holding and zero.holding>0):
        # qty is already-proved stage fill, not a fictitious fill of the zero attempt.
        return FirstExit("TQQQ_FINAL_PARTIAL_CANCEL_VERIFIED",group,zero.holding,zero.digest,
            zero.stage_target-zero.requested,zero.day,zero.attempt_id,None,zero.observed_at,
            zero.post_tp1_state_digest,zero.stage_target)
    return FirstExit("TQQQ_FINAL_PARTIAL_CANCEL_UNPROVEN")


def partial_final_exit(conn,g,*,scope,cycle,group,outcomes,events):
    """Prove a cancelled full-exit remainder, not a completed cycle.

    Native repository labels any attributed positive fill as *_FILLED,
    while the strategy then suppresses TP2/CAPITAL_RECOVERY. Retain precise
    residual evidence without changing the threshold or issuing an order.
    """
    fail=lambda:FirstExit("TQQQ_FINAL_PARTIAL_CANCEL_UNPROVEN")
    if group not in ("TP2","CAPITAL_RECOVERY"):return fail()
    first=first_exit(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events)
    if group=="TP2":
        if first.status!="TQQQ_FIRST_EXIT_VERIFIED":return fail()
        final=_final_remainder_witness(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events,
            group=group,prior_digest=first.digest)
        if final.status!="TQQQ_FINAL_PARTIAL_CANCEL_VERIFIED":return fail()
        initial=final.stage_target
        if initial==first.residual:
            if final.post_tp1_state_digest is not None:return fail()
        else:
            expanded=verified_post_tp1_holding(conn,g,scope=scope,cycle=cycle,prior=first,holding=initial)
            if expanded is None or expanded!=final.post_tp1_state_digest:return fail()
    else:
        a=g.actions;account=sha256(scope.account.encode()).hexdigest()
        if conn.execute(sa.select(a.c.action_key).where(a.c.market=="US",a.c.account_id==account,
            a.c.trading_epoch_id==scope.epoch,a.c.strategy_owner=="TQQQ_INFINITE",a.c.lifecycle_id==cycle,
            a.c.action==ACTION,sa.or_(a.c.action_instance.is_(None),a.c.action_instance!=group)).limit(1)).first():return fail()
        final=_final_remainder_witness(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events,group=group)
    if final.status!="TQQQ_FINAL_PARTIAL_CANCEL_VERIFIED" or final.residual<=0:return fail()
    return final


def terminal_exit(conn,g,*,scope,cycle,outcomes,events):
    """Prove full exit using exact linked native receipt, never a zero balance alone.

    This is deliberately read-only. Cash and complete broker custody must
    independently establish cycle completion before any restart authorization.
    """
    prior=first_exit(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events)
    if prior.status=="TQQQ_FIRST_EXIT_VERIFIED":
        final=_stage_exit(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events,
            group="TP2",prior_digest=prior.digest)
        if final.status!="TQQQ_TERMINAL_EXIT_VERIFIED":return FirstExit("TQQQ_TERMINAL_EXIT_UNPROVEN")
        if final.stage_target!=prior.residual:
            expanded=verified_post_tp1_holding(conn,g,scope=scope,cycle=cycle,prior=prior,holding=final.stage_target)
            if expanded is None or expanded!=final.post_tp1_state_digest:return FirstExit("TQQQ_TERMINAL_EXIT_UNPROVEN")
        elif final.post_tp1_state_digest is not None:return FirstExit("TQQQ_TERMINAL_EXIT_UNPROVEN")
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


def _linked_stage_current_after_writer(conn,g,*,scope,identity,symbol,attempt_id,custody,outcomes,events,writer,writer_term):
    # Private caller is IsolatedPreIOFence._check, after the original exact
    # account writer AND custody/reservation/active-attempt locks. This
    # wrapper grants no authority and never substitutes for those locks.
    token=None
    if (conn.dialect.name=="postgresql" and conn.in_transaction()
            and writer is not None and writer["market"]==scope.market
            and writer["account"]==identity.account_id and writer["epoch"]==scope.epoch
            and writer["term"]==writer_term):
        token=_WRITER_TP1_READ_TOKEN
    return linked_stage_current(conn,g,scope=scope,identity=identity,symbol=symbol,attempt_id=attempt_id,
        custody=custody,outcomes=outcomes,events=events,_writer_tp1_token=token)


def linked_stage_current(conn,g,*,scope,identity,symbol,attempt_id,custody,outcomes,events,_writer_tp1_token=None):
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
        linked=conn.execute(sa.select(outcomes.c.identity,outcomes.c.digest,outcomes.c.qty,events.c.payload).select_from(outcomes.join(events,events.c.identity==outcomes.c.identity)).where(
            outcomes.c.attempt_id==attempt_id,outcomes.c.action_key==identity.action_key,
            events.c.state=="DONE",events.c.digest==outcomes.c.digest,events.c.symbol==symbol)).one_or_none()
        if linked is None or tuple(linked[:3])!=(p["event_id"],p["event_digest"],p["qty"]):return False
        event=decode(linked[3],p["event_digest"])
        attempt_no=conn.execute(sa.select(g.attempts.c.attempt_no).where(g.attempts.c.attempt_id==attempt_id)).scalar_one_or_none()
        local=None
        if (_writer_tp1_token is _WRITER_TP1_READ_TOKEN and conn.dialect.name=="postgresql" and conn.in_transaction()
                and p["group"]=="TP2" and isinstance(p.get("partial_parent"),str) and p["partial_parent"]
                and p.get("post_tp1_state_digest") is None and p.get("retry_parent") is None
                and p.get("retry_digest") is None and type(attempt_no) is int and 2<=attempt_no<=64):
            local=_WriterTP1Read(conn,g,scope=scope,cycle=identity.lifecycle_id,outcomes=outcomes,events=events)
        if attempt_no is None or not verify_exit_retry_lineage(conn,g,scope=scope,cycle=identity.lifecycle_id,group=p["group"],data=p,
            attempt_id=attempt_id,attempt_no=attempt_no,observed_at=event.event.observed_at,outcomes=outcomes,events=events,
            _tp1_read=local):return False
        if p["group"]=="TP2":
            prior=(local.prior(conn,g,scope=scope,cycle=identity.lifecycle_id,outcomes=outcomes,events=events)
                if local is not None else first_exit(conn,g,scope=scope,cycle=identity.lifecycle_id,outcomes=outcomes,events=events))
            if prior.status!="TQQQ_FIRST_EXIT_VERIFIED" or prior.digest!=p["prior_digest"]:return False
            if p.get("partial_parent") is not None:return True
            if prior.residual==p["holding"]:return p.get("post_tp1_state_digest") is None
            expanded=verified_post_tp1_holding(conn,g,scope=scope,cycle=identity.lifecycle_id,prior=prior,holding=p["holding"])
            return expanded is not None and expanded==p.get("post_tp1_state_digest")
        return p["group"] in ("TP1","CAPITAL_RECOVERY") and p["prior_digest"] is None and p.get("post_tp1_state_digest") is None
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False


@dataclass(frozen=True)
class ZeroStageCancellation:
    status:str
    group:str|None=None
    attempt_id:str|None=None
    digest:str|None=None
    requested:int=0
    holding:int=0
    observed_at:datetime|None=None
    stage_target:int|None=None
    day:date|None=None
    post_tp1_state_digest:str|None=None


def zero_stage_cancellation(conn,g,*,scope,cycle,group,outcomes,events,attempt_id=None):
    """Read exact terminal zero-fill native stage, never infer from silence.

    No retry authority follows from this function. Current claim remains
    retryable only after original broker cancellation + zero economics proof.
    """
    fail=lambda:ZeroStageCancellation("TQQQ_ZERO_STAGE_UNPROVEN")
    if group not in ("TP1","TP2","CAPITAL_RECOVERY"):return fail()
    account=sha256(scope.account.encode()).hexdigest()
    ident=SemanticActionIdentity("practice",account,"US",scope.epoch,"TQQQ_INFINITE",cycle,ACTION,scope.trading_date,action_instance=group)
    pt,a,r,t,k,ct,nc,j,o,e=g.tqqq_exit_proofs,g.actions,g.reservations,g.attempts,g.ack_bindings,g.cancel_proofs,g.tqqq_cancel_proofs,g.dispatch_journal,outcomes,events
    src=pt.join(r,pt.c.attempt_id==r.c.attempt_id).join(a,r.c.action_key==a.c.action_key).join(t,t.c.attempt_id==r.c.attempt_id).join(k,k.c.attempt_id==r.c.attempt_id).join(ct,ct.c.attempt_id==r.c.attempt_id).join(nc,nc.c.attempt_id==r.c.attempt_id).join(j,j.c.attempt_id==r.c.attempt_id).join(o,o.c.attempt_id==r.c.attempt_id).join(e,e.c.identity==o.c.identity)
    x=conn.execute(sa.select(pt,a,r,t,k,ct,nc,j,o,e).select_from(src).where(pt.c.market=="US",pt.c.account==account,
        pt.c.epoch==scope.epoch,pt.c.cycle==cycle,pt.c.stage_group==group,
        pt.c.attempt_id==attempt_id if attempt_id is not None else sa.true()).order_by(t.c.attempt_no.desc()).limit(1)).mappings().one_or_none()
    if x is None:return fail()
    try:
        proof=x[pt.c.payload];p=proof["data"];req=x[r.c.requested];aid=x[r.c.attempt_id];client=x[r.c.client_key]
        day=date.fromisoformat(p["identity"]["trade_date"])
        target=x[a.c.target_qty]
        continued=p.get("partial_parent") is not None
        if (type(target) is not int or target<req or not continued and target!=req
            or continued and (group not in ("TP2","CAPITAL_RECOVERY") or target<=req or p["holding"]!=req)):return fail()
        old=asdict(SemanticActionIdentity("practice",account,"US",scope.epoch,"TQQQ_INFINITE",cycle,ACTION,day,action_instance=group));old["trade_date"]=day.isoformat()
        if (day>scope.trading_date or p["identity"]!=old or p["scope"]!=_scope(type(scope)(scope.market,scope.account,day,scope.epoch))
            or p["group"]!=group or p["stage"] not in ({"TP1","TP1_DEFENSE","TP1_REBOUND"} if group=="TP1" else {group})
            or p["qty"]!=req or p["holding"]<req or p["orderable"]<req
            or proof["digest"]!=sha256(_dump(p).encode()).hexdigest() or proof["digest"]!=x[pt.c.proof_digest]
            or x[a.c.action_key]!=ident.action_key
            or attempt_id is None and (x[a.c.action_state]!=("PARTIALLY_SATISFIED" if continued else "RETRYABLE") or x[a.c.active_attempt_id] is not None
                or x[a.c.cumulative_filled_qty]!=target-req or x[a.c.remaining_target_qty]!=req)
            or x[r.c.market]!="US" or x[r.c.account]!=account or x[r.c.symbol]!="TQQQ" or x[r.c.terminal] is not True or x[r.c.filled]!=0
            or x[t.c.attempt_state]!="CANCELLED_ZERO_FILL" or x[t.c.authoritative] is not True or x[t.c.cumulative_filled_qty]!=0
            or x[t.c.requested_qty]!=req or x[t.c.client_order_key]!=client or x[k.c.side]!="SELL" or x[k.c.symbol]!="TQQQ"
            or x[k.c.market]!="US" or x[k.c.account]!=account or x[k.c.trade_date]!=day or x[k.c.client_key]!=client
            or x[j.c.action_key]!=ident.action_key or x[j.c.status] not in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")
            or x[o.c.identity]!=p["event_id"] or x[o.c.digest]!=p["event_digest"] or x[e.c.state]!="DONE" or x[e.c.digest]!=p["event_digest"]):return fail()
        event=decode(x[e.c.payload],x[e.c.digest])
        latest=conn.execute(sa.select(t.c.attempt_id).where(t.c.action_key==ident.action_key).order_by(t.c.attempt_no.desc()).limit(1)).scalar_one_or_none()
        if (event_identity(event)!=p["event_id"] or event.event.symbol!="TQQQ" or event.event.scope.trading_date!=day or attempt_id is None and latest!=aid or
            not verify_exit_retry_lineage(conn,g,scope=scope,cycle=cycle,group=group,data=p,attempt_id=aid,
                attempt_no=x[t.c.attempt_no],observed_at=event.event.observed_at,outcomes=outcomes,events=events)):return fail()
        cb=x[nc.c.body];cp=cb["proof"];cw=cp["custody_witness"]
        if (x[nc.c.digest]!=_digest(cb) or x[ct.c.proof_digest]!=x[nc.c.digest] or cb["identity"]!=old or cb["symbol"]!="TQQQ" or cb["attempt_id"]!=aid
            or cp["authoritative"] is not True or cp["requested"]!=req or cp["filled"]!=0 or cp["cancelled"]!=req or cp["open_qty"]!=0
            or cp["trade_date"]!=day.isoformat() or cp["broker_order_no"]!=x[k.c.broker_order_no] or cp["client_key"]!=client or cp["exchange"]!=x[k.c.exchange]
            or x[ct.c.market]!="US" or x[ct.c.account]!=account or x[ct.c.trade_date]!=day or x[ct.c.exchange]!=cp["exchange"]
            or x[ct.c.cancel_order_no]!=cp["cancel_order_no"] or x[ct.c.filled]!=0 or x[ct.c.cancelled]!=req
            or cw["ack_proof_digest"]!=x[k.c.proof_digest] or cw["writer_term"]!=x[r.c.writer_term]
            or cw["holding"]!=p["holding"] or Decimal(cw["notional"])!=0):return fail()
        ns=SimpleNamespace(env="practice",market="US",account_scope=account,trading_epoch_id=scope.epoch,strategy_owner="TQQQ_INFINITE",
            position_cycle_id=cycle,client_order_key=client,side="SELL",broker_trade_date=day,exchange=x[k.c.exchange])
        ek=canonical_settlement_key(ns)
        econ=conn.execute(sa.select(applications).where(applications.c.settlement_key==ek)).mappings().one_or_none()
        if econ is not None and (econ["applied_qty"]!=0 or econ["priced_qty"]!=0 or econ["applied_notional"]!=0):return fail()
        if conn.execute(sa.select(g.receipts.c.digest).where(g.receipts.c.attempt_id==aid).limit(1)).first():return fail()
        digest=sha256(_dump([proof["digest"],x[k.c.proof_digest],x[nc.c.digest],req,aid]).encode()).hexdigest()
        return ZeroStageCancellation("TQQQ_ZERO_STAGE_CANCEL_VERIFIED",group,aid,digest,req,p["holding"],event.event.observed_at,target,day,p.get("post_tp1_state_digest"))
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,RecursionError):return fail()


def verify_zero_retry_lineage(conn,g,*,scope,cycle,group,data,attempt_id,attempt_no,observed_at,outcomes,events):
    """Historical attempts must be exactly zero-cancelled, not just expired."""
    previous=data.get("retry_parent");digest=data.get("retry_digest")
    if attempt_no==1:return previous is None and digest is None
    if not isinstance(previous,str) or not previous or not isinstance(digest,str) or previous==attempt_id:return False
    t=g.attempts
    current=conn.execute(sa.select(t.c.action_key).where(t.c.attempt_id==attempt_id)).scalar_one_or_none()
    preceding=conn.execute(sa.select(t.c.attempt_id).where(t.c.action_key==current,t.c.attempt_no==attempt_no-1)).scalar_one_or_none()
    if preceding!=previous:return False
    result=zero_stage_cancellation(conn,g,scope=scope,cycle=cycle,group=group,outcomes=outcomes,events=events,attempt_id=previous)
    return (result.status=="TQQQ_ZERO_STAGE_CANCEL_VERIFIED" and result.digest==digest and result.requested==data["qty"]
        and result.holding==data["holding"] and result.observed_at<observed_at)



def verify_exit_retry_lineage(conn,g,*,scope,cycle,group,data,attempt_id,attempt_no,observed_at,outcomes,events,_tp1_read=None):
    """Exact positive-partial predecessor or legacy zero-cancel chain."""
    previous=data.get("partial_parent");digest=data.get("partial_digest")
    if _tp1_read is not None and (group!="TP2" or data.get("post_tp1_state_digest") is not None
            or data.get("retry_parent") is not None or data.get("retry_digest") is not None
            or previous is None and attempt_no!=1):
        _tp1_read.disable()
    if previous is None and digest is None:
        return verify_zero_retry_lineage(conn,g,scope=scope,cycle=cycle,group=group,data=data,
            attempt_id=attempt_id,attempt_no=attempt_no,observed_at=observed_at,outcomes=outcomes,events=events)
    if (group not in ("TP2","CAPITAL_RECOVERY") or not isinstance(previous,str) or not previous
        or previous==attempt_id or not isinstance(digest,str) or len(digest)!=64
        or data.get("retry_parent") is not None or data.get("retry_digest") is not None
        or type(attempt_no) is not int or not 2<=attempt_no<=64):return False
    t=g.attempts
    key=conn.execute(sa.select(t.c.action_key).where(t.c.attempt_id==attempt_id)).scalar_one_or_none()
    predecessor=conn.execute(sa.select(t.c.attempt_id).where(t.c.action_key==key,t.c.attempt_no==attempt_no-1)).scalar_one_or_none()
    if predecessor!=previous:return False
    parent=_final_remainder_witness(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events,
        group=group,prior_digest=data["prior_digest"],attempt_id=previous,_tp1_read=_tp1_read)
    if (parent.status!="TQQQ_FINAL_PARTIAL_CANCEL_VERIFIED" or parent.digest!=digest
        or parent.residual!=data["qty"] or parent.residual!=data["holding"] or parent.residual!=data["orderable"]
        or parent.observed_at>=observed_at or parent.post_tp1_state_digest!=data.get("post_tp1_state_digest")):return False
    # A later verified BUY can enlarge TP2 only before the first full-exit
    # attempt; the continuation must not silently include new shares.
    if group=="TP2":
        prior=(_tp1_read.prior(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events)
               if _tp1_read is not None else first_exit(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events))
        if prior.status!="TQQQ_FIRST_EXIT_VERIFIED" or prior.digest!=data["prior_digest"]:return False
        if prior.residual==parent.stage_target:return parent.post_tp1_state_digest is None
        expanded=verified_post_tp1_holding(conn,g,scope=scope,cycle=cycle,prior=prior,holding=parent.stage_target)
        return expanded is not None and expanded==parent.post_tp1_state_digest
    return data["prior_digest"] is None and data.get("post_tp1_state_digest") is None


def verified_partial_attempt_base(conn,g,*,identity,attempt_id,scope,outcomes,events):
    """Return exact already-settled stage quantity before this continuation."""
    try:
        p=g.tqqq_exit_proofs
        proof=conn.execute(sa.select(p).where(p.c.attempt_id==attempt_id)).mappings().one_or_none()
        if proof is None:return 0
        payload=proof["payload"];d=payload["data"]
        if d.get("partial_parent") is None:return 0
        ident=asdict(identity);ident["trade_date"]=identity.trade_date.isoformat()
        if (payload["digest"]!=sha256(_dump(d).encode()).hexdigest() or proof["proof_digest"]!=payload["digest"]
            or d["identity"]!=ident or d["scope"]!=_scope(scope) or proof["stage_group"]!=d["group"]
            or proof["cycle"]!=identity.lifecycle_id or d["group"]!=identity.action_instance):return None
        row=conn.execute(sa.select(g.actions).where(g.actions.c.action_key==identity.action_key)).mappings().one_or_none()
        t=conn.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id==attempt_id)).mappings().one_or_none()
        linked=conn.execute(sa.select(outcomes.c.identity,outcomes.c.digest,outcomes.c.qty,events.c.payload).select_from(
            outcomes.join(events,events.c.identity==outcomes.c.identity)).where(outcomes.c.attempt_id==attempt_id,
            outcomes.c.action_key==identity.action_key,events.c.state=="DONE",events.c.digest==outcomes.c.digest,
            events.c.symbol=="TQQQ")).one_or_none()
        if (row is None or t is None or linked is None or tuple(linked[:3])!=(d["event_id"],d["event_digest"],d["qty"])
            or t["requested_qty"]!=d["qty"] or t["action_key"]!=identity.action_key
            or row["filled_qty_before_attempt"]!=row["target_qty"]-d["qty"] or row["filled_qty_before_attempt"]<=0):return None
        event=decode(linked[3],d["event_digest"])
        if not verify_exit_retry_lineage(conn,g,scope=scope,cycle=identity.lifecycle_id,group=d["group"],data=d,
            attempt_id=attempt_id,attempt_no=t["attempt_no"],observed_at=event.event.observed_at,outcomes=outcomes,events=events):
            return None
        return row["filled_qty_before_attempt"]
    except (KeyError,ValueError,TypeError,AttributeError,ArithmeticError):return None
