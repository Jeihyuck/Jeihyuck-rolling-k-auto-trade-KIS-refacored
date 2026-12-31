"""Exact KODEX first-exit stage evidence, computed from bounded primary keys.

Do not update a duplicated strategy status or infer a stage from holdings.
The follow-on native evaluator may use this witness only after rechecking
it under the account writer. No adoption, cancellation or economic repair.
"""
from dataclasses import asdict,dataclass
from datetime import date,datetime
from decimal import Decimal
from hashlib import sha256
from types import SimpleNamespace
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import ExactKRCumulativeSellObservation, SettlementConflict, canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from .decision_events import Scope,Lane
from .durable_decision_inbox import IsolatedDurableDecisionInbox
from .kr_infinite_protection import ACTION,FINAL_ACTION,REASONS
from .kr_ack_evidence import KRSubmitIntent
from .kr_pb1_native_proposal import kr_proof_digest
from .kr_sell_native_amount import verify_kodex_original_sell
from .settlement_inbox import _digest


@dataclass(frozen=True)
class KRInfiniteExitEvidence:
    status:str
    native_reason:str|None=None
    qty:int=0
    amount:Decimal=Decimal(0)
    residual:int=0
    digest:str|None=None
    portfolio_epoch:str|None=None
    day:date|None=None
    attempt_id:str|None=None
    broker_order_no:str|None=None


def _read_kr_infinite_exit(conn,g,*,scope,cycle,outcomes,events,action,prior=None):
    fail=lambda code:KRInfiniteExitEvidence(code)
    if not isinstance(scope,Scope) or scope.market!="KR" or not isinstance(cycle,str) or not cycle:
        return fail("KR_INF_INITIAL_EXIT_SCOPE_UNPROVEN")
    account=sha256(scope.account.encode()).hexdigest()
    ident=SemanticActionIdentity("practice",account,"KR",scope.epoch,"KR_INFINITE",cycle,action,scope.trading_date)
    a,r,t,k,o,e,j=g.actions,g.reservations,g.attempts,g.ack_bindings,outcomes,events,g.dispatch_journal
    src=(a.outerjoin(r,r.c.action_key==a.c.action_key).outerjoin(t,t.c.attempt_id==r.c.attempt_id)
         .outerjoin(k,k.c.attempt_id==r.c.attempt_id).outerjoin(o,o.c.attempt_id==r.c.attempt_id)
         .outerjoin(e,e.c.identity==o.c.identity).outerjoin(j,j.c.attempt_id==r.c.attempt_id))
    rows=conn.execute(sa.select(a,r,t,k,o,e,j).select_from(src).where(a.c.action_key==ident.action_key).limit(2)).mappings().all()
    if not rows:return fail("KR_INF_INITIAL_EXIT_ABSENT")
    if len(rows)!=1:return fail("KR_INF_INITIAL_EXIT_AMBIGUOUS")
    x=rows[0]
    try:
        day=x[a.c.trade_date];qty=x[r.c.requested];attempt=x[r.c.attempt_id];client=x[r.c.client_key]
        if (type(day) is not date or day>scope.trading_date or x[a.c.env]!="practice" or x[a.c.market]!="KR"
                or x[a.c.account_id]!=account or x[a.c.trading_epoch_id]!=scope.epoch or x[a.c.strategy_owner]!="KR_INFINITE"
                or x[a.c.lifecycle_id]!=cycle or x[a.c.action]!=action or x[a.c.action_instance] is not None
                or type(qty) is not int or qty<=0 or x[a.c.action_state]!="SATISFIED"
                or x[a.c.active_attempt_id] is not None or x[a.c.target_qty]!=qty or x[a.c.cumulative_filled_qty]!=qty
                or x[r.c.terminal] is not True or x[r.c.filled]!=qty or x[r.c.market]!="KR" or x[r.c.account]!=account
                or x[r.c.symbol]!="122630" or x[r.c.native_economics_mode]!="KR_EXACT_CUMULATIVE_V1"
                or x[t.c.attempt_state]!="FILLED" or x[t.c.authoritative] is not True or x[t.c.action_key]!=ident.action_key
                or x[t.c.requested_qty]!=qty or x[t.c.cumulative_filled_qty]!=qty or x[t.c.client_order_key]!=client
                or x[k.c.market]!="KR" or x[k.c.account]!=account or x[k.c.symbol]!="122630" or x[k.c.side]!="SELL"
                or x[k.c.trade_date]!=day or x[k.c.client_key]!=client or x[k.c.exchange]!="KRX"
                or not isinstance(x[k.c.native_receipt_digest],str) or len(x[k.c.native_receipt_digest])!=64):
            return fail("KR_INF_INITIAL_EXIT_UNRESOLVED")
        proof=x[o.c.native_kr_proof];intent=x[j.c.kr_native_intent]
        if (not isinstance(proof,dict) or proof.get("kind")!="KR_INFINITE_NATIVE_PROTECTION_V1"
                or proof.get("action_key")!=ident.action_key or proof.get("cycle")!=cycle or proof.get("native_lifecycle")!=cycle
                or proof.get("symbol")!="122630" or proof.get("qty")!=qty
                or proof.get("reason") not in (REASONS if action==ACTION else {"TAKE_PROFIT_TP2"})
                or (action==ACTION and proof.get("prior_exit_digest") is not None)
                or (action==FINAL_ACTION and (prior is None or proof.get("prior_exit_digest")!=prior.digest
                    or proof.get("portfolio_epoch")!=prior.portfolio_epoch or proof.get("holding")!=prior.residual or qty!=prior.residual))
                or type(proof.get("holding")) is not int or proof["holding"]<qty
                or proof.get("event_id")!=x[o.c.identity] or proof.get("event_digest")!=x[o.c.digest]
                or kr_proof_digest(proof)!=x[o.c.native_kr_proof_digest] or x[o.c.client_key]!=client
                or x[e.c.state]!="DONE" or x[e.c.digest]!=x[o.c.digest] or x[e.c.symbol]!="122630"
                or x[e.c.lane_key]!=IsolatedDurableDecisionInbox.key(Scope("KR",scope.account,day,scope.epoch),Lane.INFINITE_PROTECTION)
                or x[j.c.action_key]!=ident.action_key or x[j.c.writer_term]!=x[r.c.writer_term]
                or x[j.c.status] not in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")):
            return fail("KR_INF_INITIAL_EXIT_PROPOSAL_UNPROVEN")
        old_ident=SemanticActionIdentity("practice",account,"KR",scope.epoch,"KR_INFINITE",cycle,action,day)
        if KRSubmitIntent(proof["portfolio_epoch"],"MARKET",datetime.fromisoformat(intent["submitted_at"])).freeze(
                identity=old_ident,symbol="122630",attempt_id=attempt,client_key=client,requested_qty=qty)!=intent:
            return fail("KR_INF_INITIAL_EXIT_PROPOSAL_UNPROVEN")
        ns=SimpleNamespace(env="practice",market="KR",account_scope=account,trading_epoch_id=scope.epoch,
            strategy_owner="KR_INFINITE",position_cycle_id=cycle,client_order_key=client,side="SELL",broker_trade_date=day,exchange="KRX")
        key=canonical_settlement_key(ns);app,ev=applications,evidence
        z=conn.execute(sa.select(app,ev).select_from(app.outerjoin(ev,ev.c.evidence_id==app.c.last_evidence_id))
            .where(app.c.settlement_key==key)).mappings().one_or_none()
        if (z is None or z[app.c.applied_qty]!=qty or z[app.c.priced_qty]!=qty or z[app.c.requested_qty]!=qty
                or z[app.c.currency]!="KRW" or z[app.c.price_status]!="CONFIRMED" or z[app.c.settlement_status]!="SETTLED"
                or any(z[app.c[col]]!=value for col,value in vars(ns).items())
                or any(z[ev.c[col]]!=value for col,value in vars(ns).items())
                or z[ev.c.currency]!="KRW" or z[ev.c.evidence_type]!="KIS_ORDER_CUMULATIVE_ACTUAL"
                or z[ev.c.confirmed_cumulative_qty]!=qty or z[ev.c.broker_order_no]!=x[k.c.broker_order_no]):
            return fail("KR_INF_INITIAL_EXIT_ECONOMICS_UNPROVEN")
        amount=Decimal(int(z[app.c.applied_notional]))
        if amount!=z[app.c.applied_notional]:return fail("KR_INF_INITIAL_EXIT_ECONOMICS_UNPROVEN")
        obs=ExactKRCumulativeSellObservation("practice","KR",account,scope.epoch,"KR_INFINITE",cycle,client,day,
            "KRX",x[k.c.broker_order_no],"SELL",qty,qty,"KIS_ORDER_CUMULATIVE_ACTUAL",z[ev.c.evidence_digest],
            "KRW",execution_price=amount/qty,cumulative_notional=amount)
        i=asdict(old_ident);i["trade_date"]=day.isoformat()
        v=asdict(obs);v["broker_trade_date"]=day.isoformat();v["execution_price"]=str(obs.execution_price);v["cumulative_notional"]=str(int(amount))
        body=dict(identity=i,symbol="122630",attempt_id=attempt,observation=v);receipt_digest=_digest(body)
        rec=g.receipts
        row=conn.execute(sa.select(rec).where(rec.c.digest==receipt_digest,rec.c.attempt_id==attempt,rec.c.state=="APPLIED")).mappings().one_or_none()
        ack={col.name:x[col] for col in k.c}
        if (z[ev.c.evidence_id]!=_evidence_id(obs) or z[ev.c.settlement_key]!=key or row is None
                or row["body"]!=body or not verify_kodex_original_sell(row["native_kr_book_proof"],body=body,ack=ack,intent=intent,obs=obs)):
            return fail("KR_INF_INITIAL_EXIT_RECEIPT_UNPROVEN")
        digest=kr_proof_digest([ident.action_key,x[k.c.native_receipt_digest],x[o.c.native_kr_proof_digest],
            z[ev.c.evidence_id],receipt_digest,qty,str(int(amount))])
        return KRInfiniteExitEvidence("KR_INF_INITIAL_EXIT_VERIFIED" if action==ACTION else "KR_INF_FINAL_EXIT_VERIFIED",proof["reason"],qty,amount,proof["holding"]-qty,digest,proof["portfolio_epoch"],day,attempt,x[k.c.broker_order_no])
    except (KeyError,ValueError,TypeError,ArithmeticError,AttributeError,SettlementConflict):
        return fail("KR_INF_INITIAL_EXIT_EVIDENCE_UNPROVEN")


def read_kr_infinite_first_exit(conn,g,*,scope,cycle,outcomes,events):
    return _read_kr_infinite_exit(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events,action=ACTION)


def read_kr_infinite_terminal_exit(conn,g,*,scope,cycle,outcomes,events):
    """Original exact full KODEX exit, independent cash/custody still required."""
    first=read_kr_infinite_first_exit(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events)
    if first.status!="KR_INF_INITIAL_EXIT_VERIFIED":
        return KRInfiniteExitEvidence("KR_INF_TERMINAL_EXIT_UNPROVEN")
    if first.native_reason=="TAKE_PROFIT_CAPITAL_RECOVERY":
        if first.residual!=0:return KRInfiniteExitEvidence("KR_INF_TERMINAL_EXIT_UNPROVEN")
        return KRInfiniteExitEvidence("KR_INF_TERMINAL_EXIT_VERIFIED",first.native_reason,first.qty,first.amount,0,first.digest,first.portfolio_epoch,first.day,first.attempt_id,first.broker_order_no)
    final=_read_kr_infinite_exit(conn,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events,action=FINAL_ACTION,prior=first)
    if final.status!="KR_INF_FINAL_EXIT_VERIFIED" or final.residual!=0:
        return KRInfiniteExitEvidence("KR_INF_TERMINAL_EXIT_UNPROVEN")
    return KRInfiniteExitEvidence("KR_INF_TERMINAL_EXIT_VERIFIED",final.native_reason,final.qty,final.amount,0,final.digest,final.portfolio_epoch,final.day,final.attempt_id,final.broker_order_no)
