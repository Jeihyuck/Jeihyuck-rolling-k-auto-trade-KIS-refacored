"""S06: isolated US_STANDARD V3 hard-stop advisory, before entry work.

The original evaluate_exit hard-stop comparison (us_exit_engine.py) is
preserved exactly, including its floating-point threshold boundary. The
scope here is deliberately only verified original V3 SWING contracts without
a stop-policy revision. Soft stop confirmations, forward contracts, missing
cost fallback and native recovery are separate. No broker or DB I/O.
"""
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from math import isfinite
from typing import Mapping

from trader.us.entry_exit_contract import (
    US_SWING_V3_CONTRACT_VERSION, verify_us_entry_exit_contract,
    us_entry_exit_contract_integrity_state,
)
from .decision_events import Lane
from .decision_inputs import BoundDecisionInput
from .holding_ownership import HoldingProof


@dataclass(frozen=True)
class USHardStopAdvisory:
    action: str
    sell_qty: int
    pnl_pct: float
    hard_stop: float
    contract_sha: str


def evaluate_us_hard_stop(item: BoundDecisionInput, *, holdings: HoldingProof,
                          position: Mapping, evidence: Mapping, now: datetime,
                          max_quote_age: timedelta, native_price_field: str) -> USHardStopAdvisory:
    if (not isinstance(item, BoundDecisionInput) or item.lane is not Lane.PB1_PROTECTION
            or item.quote is None or item.event.scope.market != "US"
            or not isinstance(holdings, HoldingProof) or not holdings.account_proven
            or holdings.scope != item.event.scope or not isinstance(position, Mapping)
            or not isinstance(evidence, Mapping)):
        raise ValueError("US hard stop context unproven")
    event = item.event
    symbol = event.symbol
    rows = [p for p in holdings.proven if p.symbol == symbol and p.owner == "US_STANDARD"]
    if (len(rows) != 1 or symbol == "TQQQ" or position.get("symbol") != symbol
            or position.get("strategy_owner") != "US_STANDARD"
            or position.get("position_cycle_id") != rows[0].cycle_id
            or position.get("trading_epoch_id") != event.scope.epoch
            or type(position.get("qty")) is not int or position["qty"] != rows[0].quantity
            or type(position.get("orderable_qty")) is not int
            or position["orderable_qty"] != rows[0].orderable
            or not 0 <= rows[0].orderable <= rows[0].quantity
            or not position.get("position_lifecycle_id") or not position.get("portfolio_epoch_id")):
        raise ValueError("US hard stop holding mismatch")
    contract = position.get("entry_exit_contract")
    if (not isinstance(contract, dict) or not verify_us_entry_exit_contract(contract)
            or us_entry_exit_contract_integrity_state(dict(position), position.get("meta")) != "VALID"
            or contract.get("version") != US_SWING_V3_CONTRACT_VERSION
            or contract.get("strategy_owner") != "US_STANDARD"
            or contract.get("management", {}).get("book") != "SWING_BOOK"
            or contract.get("management", {}).get("horizon") != "SWING_CARRY"):
        raise ValueError("original V3 swing contract unverified")
    # A missing in-memory revision is not proof that no approved revision
    # exists. Require an independently checked fixture witness instead.
    if (position.get("_verified_pb1_stop_revision") is not None
            or evidence.get("verified_no_stop_revision") is not True
            or evidence.get("verified_original_snapshot") is not True
            or evidence.get("scope") != event.scope or evidence.get("symbol") != symbol
            or evidence.get("position_cycle_id") != rows[0].cycle_id
            or evidence.get("position_lifecycle_id") != position["position_lifecycle_id"]
            or evidence.get("portfolio_epoch_id") != position["portfolio_epoch_id"]
            or evidence.get("contract_sha") != contract["sha256"]):
        raise ValueError("US hard stop lifecycle/policy evidence unverified")
    if (native_price_field not in ("bid", "last")
            or evidence.get("verified_quote_owner") is not True
            or evidence.get("native_price_field") != native_price_field
            or not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None
            or not isinstance(max_quote_age, timedelta) or max_quote_age <= timedelta(0)
            or not timedelta(0) <= now-event.source_at <= max_quote_age
            or not timedelta(0) <= now-event.observed_at <= max_quote_age):
        raise ValueError("US hard stop quote unverified")
    mark = getattr(item.quote, native_price_field)
    try:
        entry = position["entry_price"]
        threshold = contract["management"]["swing"]["hard_stop"]
        if (type(entry) not in (int, float) or type(threshold) not in (int, float)
                or not isfinite(entry) or entry <= 0 or not isfinite(threshold)
                or not 0 < threshold < 1 or mark is None
                or not mark.is_finite() or mark <= 0
                or Decimal(str(evidence.get("verified_entry_price"))) != Decimal(str(entry))):
            raise ValueError("unverified cost/threshold")
        price = float(mark)
        if not isfinite(price) or price <= 0:
            raise ValueError("invalid native mark")
    except (KeyError, TypeError, ArithmeticError, OverflowError) as exc:
        raise ValueError("US hard stop numeric proof unverified") from exc
    # Exact original evaluate_exit arithmetic and V3 orderable clamp.
    pnl_pct = (price - entry) / entry
    qty = min(rows[0].quantity, rows[0].orderable)
    triggered = qty > 0 and pnl_pct <= -threshold
    return USHardStopAdvisory("hard_stop_full_exit" if triggered else "HOLD",
                              qty if triggered else 0, pnl_pct, threshold, contract["sha256"])
