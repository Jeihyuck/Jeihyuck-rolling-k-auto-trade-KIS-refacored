"""S06: isolated US_STANDARD V3 hard-stop advisory, before entry work.

The original evaluate_exit hard-stop comparison (us_exit_engine.py) is
preserved exactly, including its floating-point threshold boundary. The
scope here is verified original V3 SWING contracts, including an exact
practice-only approved 3/6 revision witness for hard stop only. Revised soft
confirmations, forward contracts, missing cost fallback and recovery are separate. No broker or DB I/O.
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


def _verified_hard_threshold(position, evidence, scope, contract, now, max_age):
    """Verify the native approved revision without changing the buy-time SHA.

    The witness represents a scoped, active, effective native revision query.
    The isolated consumer cannot produce that evidence or connect to a real DB.
    """
    attached = position.get("_verified_pb1_stop_revision")
    witness = evidence.get("approved_stop_revision")
    absent = evidence.get("verified_no_stop_revision")
    if attached is None and witness is None and absent is True:
        return contract["management"]["swing"]["hard_stop"]
    if (absent is not False or not isinstance(attached, dict)
            or attached.get("_db_verified") is not True
            or not isinstance(witness, Mapping)
            or witness.get("verified_scoped_query") is not True
            or witness.get("scope") != scope or witness.get("env") != "practice"
            or witness.get("active") is not True or witness.get("row") != attached
            or position.get("account_id") != scope.account):
        raise ValueError("approved stop revision source unverified")
    effective, observed = witness.get("effective_at"), witness.get("observed_at")
    if (not isinstance(effective, datetime) or effective.tzinfo is None
            or effective.utcoffset() is None or not isinstance(observed, datetime)
            or observed.tzinfo is None or observed.utcoffset() is None
            or not effective <= observed <= now or now-observed > max_age):
        raise ValueError("approved stop revision time unverified")
    # Match native validated_revision identity exactly. Never promote a
    # conflicting account/lifecycle claim from position metadata.
    meta = position.get("meta") or {}
    risk = position.get("risk_state") or {}
    state = risk.get("state") or {} if isinstance(risk, Mapping) else {}
    life = state.get("lifecycle") or {} if isinstance(state, Mapping) else {}
    if not isinstance(meta, Mapping) or not isinstance(life, Mapping):
        raise ValueError("approved stop revision scope unverified")
    for field, expected in (("account_id", scope.account),
            ("strategy_owner", "US_STANDARD"),
            ("trading_epoch_id", scope.epoch),
            ("portfolio_epoch_id", position["portfolio_epoch_id"]),
            ("position_cycle_id", position["position_cycle_id"]),
            ("position_lifecycle_id", position["position_lifecycle_id"])):
        if meta.get(field) not in (None, "", expected):
            raise ValueError("conflicting revision metadata")
        life_field = "lifecycle_id" if field == "position_lifecycle_id" else field
        if life.get(life_field) not in (None, "", expected):
            raise ValueError("conflicting revision lifecycle")
    if any(source.get("broker_account_hash") not in (None, "")
           for source in (position, meta, life)):
        raise ValueError("account alias needs native scope resolver")
    expected_row = dict(symbol=position["symbol"], lifecycle_id=position["position_lifecycle_id"],
                        account_id=scope.account, strategy_owner="US_STANDARD",
                        source_contract_sha256=contract["sha256"],
                        revision_code="PB1_STOP_3_6_V1")
    if any(attached.get(key) != value for key, value in expected_row.items()):
        raise ValueError("approved stop revision identity mismatch")
    try:
        soft, hard = float(attached["soft_stop"]), float(attached["hard_stop"])
    except (KeyError, ValueError, TypeError, OverflowError) as exc:
        raise ValueError("approved stop revision threshold unverified") from exc
    if soft != 0.03 or hard != 0.06:
        raise ValueError("unknown approved stop revision")
    return hard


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
    # Missing in-memory revision is not proof that no approved revision exists.
    if (evidence.get("verified_original_snapshot") is not True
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
        threshold = _verified_hard_threshold(position, evidence, event.scope, contract, now, max_quote_age)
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
