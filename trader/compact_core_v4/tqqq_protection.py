"""S06: call the existing pure US Infinite strategy from a bound protection event.

No new strategy rule, DB read, broker request, or execution authority. This
adapter yields an advisory SELL quantity only; native BUY is never promoted by
this lane. Fresh quote and holdings, reservation and final gateway checks remain
separate from the decision result.
"""
from copy import deepcopy
from dataclasses import dataclass
from datetime import date
from decimal import Decimal

from trader.us.infinite.config import InfiniteConfig
from trader.us.infinite.models import Action, InfiniteState, PositionSnapshot
from trader.us.infinite.strategy import evaluate

from .decision_events import Lane, Scope
from .decision_inputs import BoundDecisionInput


@dataclass(frozen=True)
class TQQQProtectionResult:
    native_action: Action
    native_reason: str
    native_qty: int
    advisory_sell_qty: int
    two_sided_observed: bool


def evaluate_tqqq_protection(
    item: BoundDecisionInput, *, scope: Scope, config: InfiniteConfig,
    state: InfiniteState | None, position: PositionSnapshot,
    authoritative_position: bool, pending_buy: bool, pending_sell: bool,
    daily_filled_buy_notional: float, overlay: dict | None,
    trading_sessions: frozenset[date] | None, entry_allowed: bool,
    buy_multiplier: float, regime_reserve_permission: bool,
    effective_regime_name: str, native_price_field: str,
) -> TQQQProtectionResult:
    """Exact native input parity, not permission to execute a decision.

    Caller must assemble scope-bound inputs from authoritative native evidence;
    a boolean here is only an offline adapter assertion, not a broker proof.
    The price field explicitly witnesses the native strategy input; no bid/ask
    selection or synthetic quote fallback is invented here.
    """
    if (not isinstance(item, BoundDecisionInput) or item.lane is not Lane.INFINITE_PROTECTION
            or item.event.scope != scope or scope.market != "US" or item.event.symbol != "TQQQ"
            or item.quote is None or not isinstance(config, InfiniteConfig) or config.symbol != "TQQQ"
            or (state is not None and (not isinstance(state, InfiniteState) or state.symbol != "TQQQ"))
            or not isinstance(position, PositionSnapshot) or authoritative_position is not True):
        raise ValueError("TQQQ protection context unproven")
    if native_price_field not in ("last", "bid", "ask"):
        raise ValueError("native price field required")
    price = getattr(item.quote, native_price_field)
    if price is None or Decimal(str(position.price)) != price:
        raise ValueError("native decision price does not match bound observation")
    if any(type(x) is not bool for x in (pending_buy, pending_sell, entry_allowed, regime_reserve_permission)):
        raise ValueError("explicit native safety inputs required")
    result = evaluate(config=config, state=deepcopy(state), position=position,
                      trading_date=scope.trading_date, pending_buy=pending_buy,
                      pending_sell=pending_sell, daily_filled_buy_notional=daily_filled_buy_notional,
                      overlay=deepcopy(overlay), trading_sessions=trading_sessions,
                      entry_allowed=entry_allowed, buy_multiplier=buy_multiplier,
                      regime_reserve_permission=regime_reserve_permission,
                      effective_regime_name=effective_regime_name)
    return TQQQProtectionResult(result.action, result.reason, result.qty,
                               result.qty if result.action is Action.SELL else 0,
                               item.quote.has_two_sided_quote)
