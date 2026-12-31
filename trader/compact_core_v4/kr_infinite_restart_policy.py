"""KODEX native new-cycle reset proposal only; no DB or order authority."""
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
import re
from trader.kr.infinite.config import InfiniteConfig
from trader.kr.infinite.models import State,Status
from trader.kr.infinite.risk_adapter import buy_pause_reason,permits_dedicated_new_cycle
from .decision_events import Scope


@dataclass(frozen=True)
class KRCompletedCycleWitness:
    scope:Scope
    cycle:str
    exit_day:date
    portfolio_epoch:str
    close_digest:str


def propose_kr_restart(*,scope,previous,state_proof,next_cycle,equity,config,
        market_state,regime_quality,holding,orderable,pending_buy,pending_sell,allow_entry):
    """Replicate native runner reset with a distinct proven predecessor.

    Deliberately limited to later sessions; same-day opt-in is not yet supported.
    A typed digest is only a proposal witness. Actual DB proof and exclusive
    consumption must be checked by the writer before reservation or send.
    """
    try:
        if (not isinstance(scope,Scope) or scope.market!="KR" or type(previous) is not State
            or type(state_proof) is not KRCompletedCycleWitness or state_proof.scope!=scope
            or previous.strategy_id!="KR_INFINITE_V1" or previous.symbol!="122630"
            or previous.status is not Status.COMPLETE or previous.cycle_id!=state_proof.cycle
            or not isinstance(state_proof.cycle,str) or not state_proof.cycle
            or not isinstance(state_proof.portfolio_epoch,str) or not state_proof.portfolio_epoch
            or type(state_proof.exit_day) is not date or previous.last_exit_date!=state_proof.exit_day
            or previous.cycle_complete_date!=state_proof.exit_day or state_proof.exit_day>=scope.trading_date
            or not re.fullmatch(r"[0-9a-f]{64}",state_proof.close_digest)
            or next_cycle==previous.cycle_id or not re.fullmatch(r"KRINF-"+scope.trading_date.strftime("%Y%m%d")+r"-[0-9a-f]{8}",next_cycle)
            or not isinstance(config,InfiniteConfig) or config.symbol!="122630"
            or type(holding) is not int or type(orderable) is not int or holding!=0 or orderable!=0
            or pending_buy is not False or pending_sell is not False or allow_entry is not True
            or buy_pause_reason(market_state,regime_quality) is not None
            or not permits_dedicated_new_cycle(market_state,symbol=config.symbol)
            or not isinstance(equity,Decimal) or not equity.is_finite() or equity<=0):
            return None
        allocated=equity*Decimal(str(config.account_exposure_pct))
        unit=allocated/Decimal(config.total_units)
        if not allocated.is_finite() or not unit.is_finite() or unit<=0:return None
        # Native runner carry-forward of last_exit_date is essential: it is
        # not a previous-cycle holding or a new-cycle economic balance.
        return State(cycle_id=next_cycle,cycle_start_date=scope.trading_date,
            allocated_capital_krw=allocated,unit_krw=unit,status=Status.READY,last_exit_date=previous.last_exit_date)
    except (ValueError,TypeError,AttributeError,ArithmeticError):return None
