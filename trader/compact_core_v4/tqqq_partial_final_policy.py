"""Pure re-evaluation of an original partially cancelled full exit.

This is execution continuation, not a new strategy policy. The native
threshold, current price and original residual all must agree. No reservation
or dispatch authority is provided here.
"""
from dataclasses import dataclass,replace
from datetime import timedelta
from .decision_events import Scope
from .tqqq_exit_ledger import FirstExit
from .tqqq_protection import evaluate_tqqq_protection
from trader.us.infinite.models import InfiniteState,PositionSnapshot,Status


@dataclass(frozen=True)
class PartialFinalProposal:
    group:str
    qty:int
    parent_attempt:str
    parent_digest:str


def propose_partial_final(item,*,scope,native,partial,first,now,max_quote_age):
    try:
        if (not isinstance(scope,Scope) or scope.market!="US" or type(partial) is not FirstExit
            or partial.status!="TQQQ_FINAL_PARTIAL_CANCEL_VERIFIED" or partial.stage not in ("TP2","CAPITAL_RECOVERY")
            or type(partial.residual) is not int or partial.residual<=0 or partial.qty<=0
            or not isinstance(partial.digest,str) or len(partial.digest)!=64 or not partial.attempt_id
            or partial.day>scope.trading_date or item.event.observed_at<=partial.observed_at
            or not isinstance(max_quote_age,timedelta) or max_quote_age<=timedelta(0)
            or not timedelta(0)<=now-item.event.observed_at<=max_quote_age
            or not timedelta(0)<=now-item.event.source_at<=max_quote_age
            or not isinstance(native,dict) or native.get("pending_buy") is not False or native.get("pending_sell") is not False
            or native.get("authoritative_position") is not True):
            return None
        state=native["state"];pos=native["position"]
        if (not isinstance(state,InfiniteState) or not isinstance(pos,PositionSnapshot) or not state.cycle_id
            or state.status not in (Status.ACTIVE,Status.EXIT_PENDING)
            or (pos.qty,pos.orderable_qty)!=(partial.residual,partial.residual)):return None
        group=partial.stage
        if group=="TP2":
            if type(first) is not FirstExit or first.status!="TQQQ_FIRST_EXIT_VERIFIED":return None
            baseline=first.stage+"_FILLED"
            reset={"profit_stage":baseline,"pending_profit_stage":None,"tp1_sold_qty":first.qty}
        else:
            if first is not None:return None
            baseline="NONE"
            reset={"profit_stage":baseline,"pending_profit_stage":None}
        old=str(state.metadata.get("profit_stage") or "NONE").upper()
        pending=str(state.metadata.get("pending_profit_stage") or "").upper()
        if old not in ("NONE",baseline,group,group+"_FILLED",group+"_SUBMITTED") or pending not in ("",group+"_SUBMITTED"):
            return None
        candidate=replace(state,status=Status.ACTIVE,metadata={**state.metadata,**reset})
        decision=evaluate_tqqq_protection(item,scope=scope,**(native|{"state":candidate}))
        if decision.native_reason!="TAKE_PROFIT_"+group or decision.advisory_sell_qty!=partial.residual:return None
        return PartialFinalProposal(group,partial.residual,partial.attempt_id,partial.digest)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return None
