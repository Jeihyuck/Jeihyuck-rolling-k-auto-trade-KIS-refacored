"""Independent V3 confirmed soft-stop advisory; never advance native tick count.

Preserve the native accelerated soft-stop pilot gate, native open-vol guard,
first partial ratio, and persistent threshold/precedence. Only an exact
current-day, already verified risk snapshot may enter this isolated path.
Approved 3/6 practice revision uses only persisted native same-policy counts.
Repeat same-day partial orders and legacy/forward variants remain native.
"""
from dataclasses import dataclass
from datetime import datetime, time
from decimal import Decimal
from math import isfinite
from zoneinfo import ZoneInfo
from typing import Mapping

from .us_hard_stop_protection import evaluate_us_hard_stop


@dataclass(frozen=True)
class USSoftStopAdvisory:
    action: str
    sell_qty: int
    confirmed_ticks: int
    prior_client_key: str | None = None
    prior_filled_qty: int = 0


def evaluate_us_soft_stop(item, *, holdings, position, evidence, now,
                          max_quote_age, native_price_field, risk_witness):
    hard = evaluate_us_hard_stop(item, holdings=holdings, position=position,
        evidence=evidence, now=now, max_quote_age=max_quote_age,
        native_price_field=native_price_field)
    hold = lambda count=0: USSoftStopAdvisory("HOLD", 0, count)
    if hard.sell_qty or position["orderable_qty"] == 0:
        # Hard-stop priority remains with the independent hard-stop path.
        return hold()
    if not isinstance(risk_witness, Mapping):
        raise ValueError("verified native risk snapshot required")
    if risk_witness.get("pilot_enabled") is not True:
        return hold()
    scope = item.event.scope
    if (risk_witness.get("verified_native_risk_row") is not True
            or risk_witness.get("scope") != scope
            or risk_witness.get("symbol") != item.event.symbol
            or risk_witness.get("contract_sha") != hard.contract_sha
            or type(risk_witness.get("open_vol_guard_enabled")) is not bool):
        raise ValueError("soft-stop risk source unverified")
    row = risk_witness.get("row")
    if not isinstance(row, Mapping) or row.get("trade_date") != scope.trading_date.isoformat():
        raise ValueError("soft-stop risk session mismatch")
    state = row.get("state")
    life = state.get("lifecycle") if isinstance(state, Mapping) else None
    if (not isinstance(life, Mapping) or life.get("is_open") is not True
            or life.get("account_id") != scope.account
            or life.get("strategy_owner") != "US_STANDARD"
            or life.get("trading_epoch_id") != scope.epoch
            or life.get("portfolio_epoch_id") != position["portfolio_epoch_id"]
            or life.get("position_cycle_id") != position["position_cycle_id"]
            or life.get("lifecycle_id") != position["position_lifecycle_id"]):
        raise ValueError("soft-stop lifecycle mismatch")
    if position.get("legacy_nine_decision_only_provisional") or position.get("exit_resolution_failed"):
        raise ValueError("native resolver/recovery required")
    cfg = position["entry_exit_contract"]["management"]["swing"]
    revised = position.get("_verified_pb1_stop_revision") is not None
    marker = state.get("soft_stop_policy_revision")
    if revised:
        # Native atomic and legacy writers reset count, first/last breach
        # timestamps and low on policy-code change. The marker is persisted
        # with the count; never infer the revision from a quote or old PnL.
        if (marker != "PB1_STOP_3_6_V1" or row.get("symbol") != item.event.symbol
                or row.get("trading_epoch_id") != scope.epoch):
            raise ValueError("native revised soft-stop count unverified")
        soft = 0.03  # exact native approved revision; hard evaluator verified it
    else:
        if marker not in (None, ""):
            raise ValueError("soft-stop count belongs to another policy")
        soft = cfg["soft_stop"]
    required = cfg["soft_stop_confirm_ticks"]
    persistent = cfg["persistent_soft_stop_ticks"]
    ratio = cfg["soft_stop_sell_ratio"]
    count = row.get("soft_stop_breach_count")
    last_pnl = row.get("last_pnl_pct")
    if (type(soft) not in (int,float) or not isfinite(soft) or not 0 < soft < hard.hard_stop
            or type(ratio) not in (int,float) or not isfinite(ratio) or not 0 < ratio <= 1
            or type(required) is not int or required < 1
            or type(persistent) is not int or persistent < 1
            or type(count) is not int or count < 0
            or type(last_pnl) not in (int,float,Decimal) or not isfinite(last_pnl)):
        raise ValueError("invalid native confirmation or policy")
    if revised:
        def aware(value):
            if isinstance(value,str):
                try:
                    value=datetime.fromisoformat(value)
                except ValueError as exc:
                    raise ValueError("invalid native risk timestamp") from exc
            if not isinstance(value,datetime) or value.tzinfo is None or value.utcoffset() is None:
                raise ValueError("native risk timestamp unverified")
            return value
        effective=evidence["approved_stop_revision"]["effective_at"]
        updated=aware(row.get("updated_at"))
        if not effective <= updated <= now:
            raise ValueError("revised risk row outside approval interval")
        if count:
            first=aware(row.get("first_soft_stop_seen_at"))
            last=aware(row.get("last_soft_stop_seen_at"))
            if (not effective <= first <= last <= updated
                    or first.astimezone(ZoneInfo("America/New_York")).date() != scope.trading_date
                    or last.astimezone(ZoneInfo("America/New_York")).date() != scope.trading_date):
                raise ValueError("revised confirmation precedes policy or session")
        elif row.get("first_soft_stop_seen_at") is not None or row.get("last_soft_stop_seen_at") is not None:
            raise ValueError("native reset timestamps inconsistent")
    # Native PostgreSQL NUMERIC is Decimal. Compare using the native float
    # arithmetic, while excluding bool, NaN/Inf and unsupported types.
    if count < required or float(last_pnl) > -soft or hard.pnl_pct > -soft:
        return hold(count)
    qty = position["orderable_qty"]
    execution = state.get("soft_stop_execution") or {}
    if not isinstance(execution, Mapping):
        raise ValueError("invalid soft-stop execution state")
    if execution:
        if execution.get("position_lifecycle_id") != position["position_lifecycle_id"]:
            raise ValueError("soft-stop execution lifecycle mismatch")
        # Native persistent escalation precedes open-vol guard. A broker
        # confirmed first fill and exact same lifecycle are still required.
        if (execution.get("soft_stop_triggered_today") is True
                and execution.get("soft_stop_partial_done") is True
                and type(execution.get("first_soft_stop_filled_qty")) is int
                and execution["first_soft_stop_filled_qty"] > 0
                and isinstance(execution.get("client_order_key"),str)
                and execution["client_order_key"]
                and count >= max(required+1,persistent)):
            return USSoftStopAdvisory("persistent_soft_stop_full_exit",qty,count,
                 execution["client_order_key"],execution["first_soft_stop_filled_qty"])
        # An already triggered or ambiguous execution is not a new first partial.
        if any(execution.get(k) for k in ("soft_stop_triggered_today","first_soft_stop_at",
                "soft_stop_partial_done","first_soft_stop_filled_qty","client_order_key","order_no")):
            return hold(count)
    local=now.astimezone(ZoneInfo("America/New_York")).time()
    if risk_witness["open_vol_guard_enabled"] and time(9,30) <= local < time(10,0):
        return hold(count)
    return USSoftStopAdvisory("soft_stop_loss",max(1,min(qty,int(qty*ratio))),count)
