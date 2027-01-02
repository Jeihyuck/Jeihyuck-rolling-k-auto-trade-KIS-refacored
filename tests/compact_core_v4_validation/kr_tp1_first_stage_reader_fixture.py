"""Explicit read-only typed KEEP25 first-prefix verifier on isolated branch.
Uses the same extracted original terminal identity/economic predicates as
default V2 reader. Does not create a native V2 predecessor or stage guard.
Later-stage inventory/custody/active attempt proof is a separate obligation.
"""
from datetime import datetime
from decimal import Decimal
from dataclasses import dataclass
import json
import sqlalchemy as sa
from kr_tp1_keep25_fixture import TypedFirstPrefix,PREFIX_KIND,build_first_prefix
from kr_tp1_selected_cancel_fixture import capture_payload,ATTEMPT,CLIENT,PARENT
from kr_tp1_selective_fake_execution_fixture import need,KIND
from tp1_common_orderless_continuation import StageAttemptTerminalAudit,dump,digest
from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.kr_tp_stage_ledger import (_collect_stage_rows,_exact_terminal_stage_identity,
    _exact_terminal_stage_economics,KRStageLedger,STAGES,RUNNER_STAGES)
from trader.settlement.core import SettlementConflict

@dataclass(frozen=True)
class HistoricalFirstStageAudit:
    status:str
    prefix:TypedFirstPrefix|None=None
    stage_fill:int|None=None
    order_authorized:bool=False
    stage_authorized:bool=False

def read_historical_first_prefix(c,x,cap,*,current_scope):
    """Narrow first-only historical prefix. Same original writer lock caller.
    Any other existing stage/debt/orphan root is rejected until an explicit
    type-aware downstream inventory verifier is implemented. Current scope
    may carry a later date but original first event/receipt is never restamped.
    """
    deny=lambda reason:HistoricalFirstStageAudit(reason)
    try:
        e=x.e;g=x.g;rt=x.rt
        need(c.engine is g.engine and c.in_transaction() and type(current_scope) is Scope
            and current_scope.market=="KR" and current_scope.account==e.scope.account
            and current_scope.epoch==e.scope.epoch and current_scope.trading_date>=e.scope.trading_date)
        w=g._locked(c,g.writer,x.account,"term");h=g._locked(c,g.custody,x.physical,"holding")
        need(w is not None and h is not None and w["epoch"]==current_scope.epoch and w["term"]==1)
        need(not c.execute(sa.select(x.cancel_source).limit(1)).first())
        result=x.econ(c,cap)
        p,item,r,j,obs,ack,ed,root=result
        o,events=rt._sell.outcomes,rt._inbox.events;contract=p["contract_sha"]
        collected=_collect_stage_rows(c,g,scope=current_scope,symbol=e.symbol,cycle=e.identity.lifecycle_id,
            native_lifecycle=p["native_lifecycle"],portfolio_epoch=p["portfolio_epoch"],contract_sha=contract,
            outcomes=o,events=events,stages=STAGES+RUNNER_STAGES)
        if isinstance(collected,KRStageLedger):return deny(collected.status)
        rows,retired,keys=collected
        need(not retired and len(rows)==1)
        row=rows[0];need(keys[row[g.actions.c.action_key]]=="TP1")
        requested,day,account=_exact_terminal_stage_identity(row,g=g,scope=current_scope,symbol=e.symbol,
            cycle=e.identity.lifecycle_id,stage="TP1",outcomes=o,events=events)
        actual=_exact_terminal_stage_economics(row,g=g,scope=current_scope,symbol=e.symbol,cycle=e.identity.lifecycle_id,
            stage="TP1",outcomes=o,events=events,requested=requested,day=day,account=account)
        need(requested==2 and day==e.scope.trading_date and account==e.identity.account_id
            and actual==obs and row[o.c.native_kr_proof]==p and row[o.c.native_kr_proof_digest]==kr_proof_digest(p)
            and row[g.receipts.c.digest]==cap.receipt and row[g.reservations.c.attempt_id]==ATTEMPT
            and row[g.ack_bindings.c.native_receipt_digest]==ack["native_receipt_digest"])
        leg=x.stage_leg(cap,result);need(leg.valid(root) and p['classification']=='KEEP25' and p['prior_stop_delta_sha'] is None);prefix=build_first_prefix(root,leg)
        return HistoricalFirstStageAudit("KR_TYPED_FIRST_TERMINAL_HISTORICAL_AUDIT_ONLY",prefix,2)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,SettlementConflict,sa.exc.SQLAlchemyError):
        return deny("KR_TYPED_FIRST_HISTORICAL_UNPROVEN")
