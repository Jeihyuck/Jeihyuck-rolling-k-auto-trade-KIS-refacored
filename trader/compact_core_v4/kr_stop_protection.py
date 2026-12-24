"""S06: bind existing practice PB1 soft/hard stop decision to a V4 event.

Do not count each WebSocket price as a strategy tick. Existing authoritative
position metadata and native tick identity preserve confirmation cadence.
No metadata persists here, no actual order permission or strategy modification.
"""
from copy import deepcopy
from dataclasses import dataclass
from decimal import Decimal
from typing import Mapping,Any

from trader.kr.paper_stop36_policy import PaperStop36Decision,evaluate_kr_pb1_paper_stop36
from .decision_events import Lane
from .decision_inputs import BoundDecisionInput
from .holding_ownership import HoldingProof


@dataclass(frozen=True)
class KRStopAdvisory:
    native: PaperStop36Decision
    advisory_sell_qty: int


def evaluate_kr_stop_protection(item:BoundDecisionInput,*,holdings:HoldingProof,position:Mapping[str,Any],
                                native_mark:float,native_price_field:str,native_tick_id:str)->KRStopAdvisory:
    if (not isinstance(item,BoundDecisionInput) or item.lane is not Lane.PB1_PROTECTION or item.quote is None
            or item.event.scope.market!="KR" or not isinstance(holdings,HoldingProof) or not holdings.account_proven
            or holdings.scope!=item.event.scope or not isinstance(position,Mapping)
            or not isinstance(native_tick_id,str) or not native_tick_id.strip()):raise ValueError("native KR stop context unproven")
    symbol=item.event.symbol
    matched=[p for p in holdings.proven if p.symbol==symbol and p.owner=="PB1"]
    if (len(matched)!=1 or position.get("code")!=symbol or position.get("strategy")!="pb1_pullback_close" or position.get("env")!="practice"
            or position.get("position_cycle_id")!=matched[0].cycle_id or position.get("trading_epoch_id")!=holdings.scope.epoch
            or type(position.get("qty")) is not int or position["qty"]!=matched[0].quantity
            or type(position.get("orderable_qty")) is not int or position["orderable_qty"]!=matched[0].orderable):
        raise ValueError("native holding/cycle/quantity mismatch")
    if native_price_field not in ("bid","last"):raise ValueError("native mark field required")
    mark=getattr(item.quote,native_price_field)
    if mark is None or Decimal(str(native_mark))!=mark:raise ValueError("native mark does not match bound quote")
    native=evaluate_kr_pb1_paper_stop36(deepcopy(position),mark=native_mark,env="practice",strategy_owner="pb1_pullback_close",tick_id=native_tick_id)
    # Pure policy can use qty fallback; independent gateway never promotes an
    # advisory signal beyond the positively proved available quantity.
    return KRStopAdvisory(native,min(native.sell_qty,matched[0].orderable) if native.eligible else 0)
