# -*- coding: utf-8 -*-
"""US PB1 Exit Engine.

한국장 PB1의 청산 전략을 미국장용으로 이식.

청산 종류:
- hard_stop_loss:      -6% 하드 손절
- soft_stop_loss:      -3% 소프트 손절(확인/부분매도)
- profit_trailing_stop: 수익 경험 후 고점 대비 하락
- profit_protect: 목표 수익 근접 시 이익 보호
- giveback:       수익 반납 비율 초과
- time_stop:      보유 기간 초과
- risk_off:       시장 전체 위험 off

정책:
- 주문 ACK와 fill 분리 (US_ORDER_ACCEPTED_IS_NOT_FILLED=1)
- fill confirm 전까지 포지션 반영 금지
- same-day soft exit 차단 (US_BLOCK_REBUY_AFTER_SELL_SAME_DAY)
"""
from __future__ import annotations

import logging
import os
import time
from datetime import datetime, timezone
from typing import Any

# US Explanation System
from trader.us.pb1.us_explain import (
    build_us_exit_explanation,
    log_us_exit_decision,
    validate_explanations_batch,
)

logger = logging.getLogger(__name__)

# 설정값
EXIT_HARD_STOP_LOSS = "hard_stop_loss"
HARD_STOP_ALIASES = {"hard_stop", "hard_stop_loss", "hard_stop_full_exit", EXIT_HARD_STOP_LOSS}
EXIT_SOFT_STOP_LOSS = "soft_stop_loss"
EXIT_PROFIT_TRAILING_STOP = "profit_trailing_stop"
EXIT_TIME_OR_MOMENTUM_EXIT = "time_or_momentum_exit"

_HARD_STOP_PCT = float(os.getenv("US_HARD_STOP_PCT", "0.06"))       # 8% 하드 손절
_SOFT_STOP_PCT = float(os.getenv("US_SOFT_STOP_LOSS_PCT", "0.03"))  # 5% 소프트 손절
_TRAILING_ACTIVATION_PROFIT_PCT = float(os.getenv("US_TRAILING_ACTIVATION_PROFIT_PCT", "0.03"))
_TRAILING_STOP_PCT = float(os.getenv("US_TRAILING_STOP_PCT", "0.05")) # 수익 경험 후 5% trailing
_PROFIT_PROTECT_PCT = float(os.getenv("US_PROFIT_PROTECT_PCT", "0.15")) # 15% 수익 보호
_GIVEBACK_PCT = float(os.getenv("US_GIVEBACK_PCT", "0.33"))           # 최고 수익 33% 반납
_TIME_STOP_DAYS = int(os.getenv("US_TIME_STOP_DAYS", "20"))           # 20일 보유


def _reload_env() -> dict:
    """환경변수 최신값 로드."""
    return {
        "hard_stop": float(os.getenv("US_HARD_STOP_PCT", "0.06")),
        "soft_stop": float(os.getenv("US_SOFT_STOP_LOSS_PCT", "0.03")),
        "trailing_activation_profit": float(os.getenv("US_TRAILING_ACTIVATION_PROFIT_PCT", "0.03")),
        "trailing_stop": float(os.getenv("US_TRAILING_STOP_PCT", "0.05")),
        "profit_protect": float(os.getenv("US_PROFIT_PROTECT_PCT", "0.15")),
        "giveback": float(os.getenv("US_GIVEBACK_PCT", "0.33")),
        "time_stop_days": int(os.getenv("US_TIME_STOP_DAYS", "20")),
    }


def is_open_vol_guard_window(now: datetime | None) -> bool:
    """Return True during the regular-open whipsaw guard window (09:30-10:00 ET)."""
    if os.getenv("US_OPEN_VOL_GUARD_ENABLED", "1") not in {"1", "true", "True", "yes", "YES"}:
        return False
    from zoneinfo import ZoneInfo
    from datetime import time
    ny = ZoneInfo("America/New_York")
    dt = (now or datetime.now(tz=ny)).astimezone(ny)
    return time(9, 30) <= dt.time() < time(10, 0)


def _soft_stop_confirmed(
    position: dict,
    default_required: int = 2,
    required_override: int | None = None,
) -> tuple[bool, int, int]:
    raw_required = (
        required_override
        if required_override is not None
        else position.get("soft_stop_confirm_ticks")
        or os.getenv("US_SOFT_STOP_CONFIRM_TICKS", str(default_required))
    )
    required = max(1, int(raw_required))
    count = int(position.get("soft_stop_breach_count") or position.get("risk_state", {}).get("soft_stop_breach_count") or 0)
    return count >= required, count, required


def soft_stop_repeat_allowed(position: dict, *, intraday_market_overlay: str = "NORMAL",
                             close_session: bool = False) -> tuple[bool, str]:
    """Allow one general-PB1 soft stop per lifecycle/day; infinite sleeves bypass."""
    owner = str(position.get("owner_strategy") or position.get("strategy_owner") or position.get("sleeve_id") or "").upper()
    if owner == "TQQQ_INFINITE" or str(position.get("symbol") or "").upper() == "TQQQ":
        return True, "TQQQ_INFINITE_OVERLAY_BYPASS"
    if not bool(position.get("soft_stop_triggered_today") or position.get("first_soft_stop_at")):
        return True, "FIRST_SOFT_STOP"
    current = float(position.get("current_price") or position.get("current_price_usd") or 0)
    first = float(position.get("first_soft_stop_price") or 0)
    entry = float(position.get("entry_price") or position.get("avg_cost") or 0)
    # Repeat escalation must use the same immutable buy-time threshold as
    # evaluate_exit(), not the current process default for legacy positions.
    from trader.us.entry_exit_contract import contract_exit_config
    frozen = contract_exit_config(position)
    hard_stop_pct = float(frozen.get("hard_stop", os.getenv("US_HARD_STOP_PCT", "0.06")))
    hard_near = bool(entry > 0 and current <= entry * (1 - hard_stop_pct * 0.9))
    extra_drop = bool(first > 0 and current <= first * 0.98)
    crash = str(intraday_market_overlay).upper() == "INTRADAY_MARKET_CRASH"
    if hard_near or extra_drop or close_session or crash:
        return True, "SOFT_STOP_REPEAT_ALLOWED_BY_RISK_ESCALATION"
    return False, "SOFT_STOP_REPEAT_BLOCKED"


def _parse_soft_stop_state_ts(value: Any) -> datetime | None:
    if value in (None, ""):
        return None
    try:
        parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except Exception:
        return None


def _legacy_soft_stop_broker_order_timestamp(order: dict) -> datetime | None:
    meta = order.get("meta") if isinstance(order.get("meta"), dict) else {}
    if not meta and isinstance(order.get("meta"), str):
        try:
            import json as _json
            parsed = _json.loads(order.get("meta") or "{}")
            meta = parsed if isinstance(parsed, dict) else {}
        except Exception:
            meta = {}

    raw_utc = meta.get("order_timestamp_utc") or order.get("order_timestamp_utc")
    if raw_utc not in (None, ""):
        try:
            parsed = datetime.fromisoformat(str(raw_utc).replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.astimezone(timezone.utc)
        except Exception:
            return None

    raw_order = meta.get("order_timestamp") or order.get("order_timestamp")
    source = str(
        meta.get("order_timestamp_source")
        or meta.get("source_endpoint")
        or ""
    ).upper()
    if raw_order in (None, "") or (
        "KIS" not in source and "INQUIRE_CCNL" not in source
    ):
        return None
    try:
        from zoneinfo import ZoneInfo
        parsed = datetime.fromisoformat(str(raw_order).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=ZoneInfo("Asia/Seoul"))
        return parsed.astimezone(timezone.utc)
    except Exception:
        return None


def _recover_legacy_soft_stop_execution_lifecycle(
    position: dict,
    risk_state: dict,
    soft_exec: dict,
    current_lifecycle: str,
) -> dict:
    """Upgrade PR154-era blank lifecycle state only from broker-order evidence."""
    if not current_lifecycle or str(soft_exec.get("position_lifecycle_id") or "").strip():
        return soft_exec

    state = risk_state.get("state") if isinstance(risk_state.get("state"), dict) else {}
    lifecycle = state.get("lifecycle") if isinstance(state.get("lifecycle"), dict) else {}
    owner = str(
        position.get("owner_strategy")
        or position.get("strategy_owner")
        or position.get("sleeve_id")
        or lifecycle.get("strategy_owner")
        or lifecycle.get("sleeve_id")
        or ""
    ).upper()
    if owner != "US_STANDARD" or lifecycle.get("is_open") is not True:
        return soft_exec
    if str(lifecycle.get("lifecycle_id") or "").strip() != current_lifecycle:
        return soft_exec

    symbol = str(position.get("symbol") or "").upper()
    trade_date = str(risk_state.get("trade_date") or "")[:10]
    order_no = str(soft_exec.get("order_no") or "")
    client_order_key = str(soft_exec.get("client_order_key") or "")
    if not symbol or not trade_date or not (order_no or client_order_key):
        return soft_exec

    try:
        from trader.us.db.repos import load_us_order_for_fill, save_us_position_risk_state
        order = load_us_order_for_fill(
            order_no=order_no or None,
            client_order_key=client_order_key or None,
            symbol=symbol,
            trade_date=trade_date,
        ) or {}
    except Exception as exc:
        logger.warning(
            "[US_EXIT][PERSISTENT_SOFT_STOP][LEGACY_RECOVERY_LOOKUP_WARN] symbol=%s err=%s",
            symbol, exc,
        )
        return soft_exec

    order_meta = order.get("meta") if isinstance(order.get("meta"), dict) else {}
    if not order_meta and isinstance(order.get("meta"), str):
        try:
            import json as _json
            parsed = _json.loads(order.get("meta") or "{}")
            order_meta = parsed if isinstance(parsed, dict) else {}
        except Exception:
            order_meta = {}

    order_owner = str(
        order_meta.get("strategy_owner")
        or order_meta.get("sleeve_id")
        or ""
    ).upper()
    try:
        filled_qty = int(order.get("qty_filled") or 0)
    except (TypeError, ValueError):
        filled_qty = 0
    if (
        str(order.get("side") or "").upper() != "SELL"
        or order_owner != "US_STANDARD"
        or filled_qty <= 0
    ):
        return soft_exec

    broker_ts = _legacy_soft_stop_broker_order_timestamp(order)
    if broker_ts is None:
        return soft_exec

    opened_trade_date = str(lifecycle.get("opened_trade_date") or "")[:10]
    order_trade_date = str(order.get("trade_date") or trade_date)[:10]
    if not opened_trade_date or not order_trade_date or order_trade_date < opened_trade_date:
        return soft_exec
    if order_trade_date == opened_trade_date:
        opened_raw = lifecycle.get("opened_at")
        if opened_raw in (None, ""):
            return soft_exec
        # Same-day recovery requires timezone-bearing lifecycle evidence.
        opened_text = str(opened_raw)
        if isinstance(opened_raw, str) and not (
            opened_text.endswith("Z")
            or "+" in opened_text[10:]
            or "-" in opened_text[10:]
        ):
            return soft_exec
        opened_at = _parse_soft_stop_state_ts(opened_raw)
        if opened_at is None or broker_ts < opened_at:
            return soft_exec

    upgraded = {
        **soft_exec,
        "position_lifecycle_id": current_lifecycle,
        "lifecycle_recovery_source": "BROKER_ORDER_TIMESTAMP",
        "lifecycle_recovery_order_timestamp_utc": broker_ts.isoformat(),
    }
    upgraded_state = dict(state)
    upgraded_state["soft_stop_execution"] = upgraded
    upgraded_risk = dict(risk_state)
    upgraded_risk["state"] = upgraded_state
    try:
        saved = save_us_position_risk_state(
            symbol, trade_date, upgraded_risk, require_durable=True,
        )
    except Exception as exc:
        logger.warning(
            "[US_EXIT][PERSISTENT_SOFT_STOP][LEGACY_RECOVERY_SAVE_WARN] symbol=%s err=%s",
            symbol, exc,
        )
        return soft_exec
    if saved is not True:
        logger.error(
            "[US_EXIT][PERSISTENT_SOFT_STOP][LEGACY_RECOVERY_SAVE_FAILED] symbol=%s action=fail_closed",
            symbol,
        )
        return soft_exec

    logger.info(
        "[US_EXIT][PERSISTENT_SOFT_STOP][LEGACY_RECOVERY_OK] symbol=%s lifecycle_id=%s order_no=%s",
        symbol, current_lifecycle, order_no or "NA",
    )
    risk_state.clear()
    risk_state.update(upgraded_risk)
    return upgraded


def _verified_legacy_forward_soft_stop_partial(
    position: dict, soft_exec: dict,
) -> tuple[bool, str]:
    """Prove a pre-portfolio-epoch V2 partial fill in its forward SELL cycle.

    A legacy original BUY lifecycle differs intentionally from the verified
    prospective SELL cycle. Some historical daily risk rows do not contain
    state.lifecycle, so requiring equality with it makes confirmed partial
    fills forever ineligible for persistent-stop escalation. This narrowly
    scoped bridge proves BOTH identities from the original DB/KIS-backed
    filled order, and does not rewrite the original V2 or stored risk state.

    This is only a decision gate; the router still independently verifies
    current KIS holding/orderability, reserves quantity and fences UNKNOWN.
    """
    if (
        position.get("legacy_nine_decision_only_provisional") is not True
        or os.getenv("KIS_ENV", "").lower() != "practice"
        or os.getenv("WSL_RUN_MARKET", "").upper() != "US"
        or str(position.get("strategy_owner") or "").upper() != "US_STANDARD"
    ):
        return False, "PERSISTENT_SOFT_STOP_LEGACY_BRIDGE_NOT_ELIGIBLE"
    meta = position.get("meta") if isinstance(position.get("meta"), dict) else {}
    provenance = position.get("_legacy_nine_db_original_provenance")
    if not isinstance(provenance, dict):
        return False, "PERSISTENT_SOFT_STOP_ORIGINAL_PROOF_MISSING"
    original_cycle = str(provenance.get("original_cycle") or "")
    if (
        not original_cycle
        or str(position.get("position_lifecycle_id") or meta.get("position_lifecycle_id") or "") != original_cycle
        or not provenance.get("v2_sha")
    ):
        return False, "PERSISTENT_SOFT_STOP_ORIGINAL_CYCLE_MISMATCH"
    if not soft_exec.get("soft_stop_triggered_today") or not soft_exec.get("soft_stop_partial_done"):
        return False, "PERSISTENT_SOFT_STOP_PARTIAL_FILL_UNCONFIRMED"
    try:
        first_qty = int(soft_exec.get("first_soft_stop_filled_qty") or 0)
        orderable = int(position.get("orderable_qty") if position.get("orderable_qty") is not None
                        else position.get("qty") or 0)
    except (TypeError, ValueError, OverflowError):
        return False, "PERSISTENT_SOFT_STOP_LEGACY_QUANTITY_INVALID"
    if first_qty <= 0 or orderable <= 0:
        return False, "PERSISTENT_SOFT_STOP_LEGACY_FILL_OR_ORDERABLE_MISSING"
    order_no = str(soft_exec.get("order_no") or "")
    client_key = str(soft_exec.get("client_order_key") or "")
    forward_cycle = str(soft_exec.get("position_lifecycle_id") or "")
    risk = position.get("risk_state") or {}
    trade_date = str(risk.get("trade_date") or "")[:10]
    # A persisted first partial may belong to the preceding US trade day.
    # Its broker order must be fetched by the original event day, while
    # current account/epoch/net holdings are re-proved AS OF today. Never
    # look up yesterday's order under today's daily risk-state date.
    raw_first_at = str(soft_exec.get("first_soft_stop_at") or "").strip()
    if not (
        raw_first_at.endswith("Z")
        or "+" in raw_first_at[10:]
        or "-" in raw_first_at[10:]
    ):
        return False, "PERSISTENT_SOFT_STOP_FIRST_EVENT_TIME_UNVERIFIED"
    try:
        from zoneinfo import ZoneInfo
        first_seen = datetime.fromisoformat(raw_first_at.replace("Z", "+00:00"))
        first_trade_date = first_seen.astimezone(
            ZoneInfo("America/New_York")
        ).date().isoformat()
    except (TypeError, ValueError, OverflowError):
        return False, "PERSISTENT_SOFT_STOP_FIRST_EVENT_TIME_UNVERIFIED"
    if (
        not (order_no and client_key and forward_cycle and trade_date)
        or first_trade_date > trade_date
    ):
        return False, "PERSISTENT_SOFT_STOP_FORWARD_ORDER_IDENTITY_MISSING"
    # The current-day original is re-proved for every prospective bridge.
    # No ticker-only match, migration of historical rows or synthetic scope.
    try:
        from trader.us.execution.us_legacy_nine_active_sell import (
            build_verified_legacy_stop_obligation_position,
        )
        from trader.us.db.repos import load_us_order_for_fill
        scoped = build_verified_legacy_stop_obligation_position(
            position, trade_date=trade_date,
        )
        if (
            scoped.get("position_cycle_id") != forward_cycle
            or scoped.get("position_lifecycle_id") != forward_cycle
            or scoped.get("trading_epoch_id") != provenance.get("epoch")
            or scoped.get("_legacy_stop_proof_scoped") is not True
        ):
            return False, "PERSISTENT_SOFT_STOP_FORWARD_SCOPE_MISMATCH"
        order = load_us_order_for_fill(
            order_no=order_no, client_order_key=client_key,
            symbol=str(position.get("symbol") or "").upper(),
            trade_date=first_trade_date,
        ) or {}
    except Exception as exc:
        logger.warning(
            "[US_EXIT][LEGACY_PERSISTENT_PROOF_UNAVAILABLE] symbol=%s error_type=%s",
            position.get("symbol"), type(exc).__name__,
        )
        return False, "PERSISTENT_SOFT_STOP_LEGACY_PROOF_UNAVAILABLE"

    order_meta = order.get("meta") if isinstance(order.get("meta"), dict) else {}
    try:
        filled_qty = int(order.get("qty_filled") or 0)
    except (TypeError, ValueError, OverflowError):
        filled_qty = 0
    from trader.us.utils.order_no import normalize_us_order_no
    if (
        str(order.get("side") or "").upper() != "SELL"
        or str(order.get("trade_date") or "")[:10] != first_trade_date
        or str(order.get("status") or "").upper() not in {"FILLED", "RECONCILED", "CANCELLED"}
        or filled_qty < first_qty
        or str(order.get("client_order_key") or "") != client_key
        or normalize_us_order_no(order.get("order_no")) != normalize_us_order_no(order_no)
        or str(order.get("trading_epoch_id") or "") != str(provenance.get("epoch") or "")
        or str(order_meta.get("stop_type") or "") != "soft_stop_loss"
        or str(order_meta.get("strategy_owner") or "").upper() != "US_STANDARD"
        or str(order_meta.get("source_original_runtime_lifecycle_id") or "") != original_cycle
        or str(order_meta.get("position_lifecycle_id") or "") != forward_cycle
        or order_meta.get("forward_management_not_original_buy") is not True
        or str(order_meta.get("source_original_entry_exit_contract_sha256") or "") != str(provenance.get("v2_sha"))
    ):
        return False, "PERSISTENT_SOFT_STOP_LEGACY_FILL_OR_FORWARD_UNVERIFIED"
    logger.info(
        "[US_EXIT][PERSISTENT_SOFT_STOP][VERIFIED_LEGACY_FORWARD_PARTIAL] "
        "symbol=%s first_filled_qty=%d",
        position.get("symbol"), first_qty,
    )
    return True, "PERSISTENT_SOFT_STOP_VERIFIED_LEGACY_FORWARD_PARTIAL"


def _confirmed_soft_stop_partial_fill_for_current_lifecycle(position: dict) -> tuple[bool, str]:
    """Require broker-confirmed first soft-stop fill before persistent escalation.

    PR154-era fills can have an empty soft-stop execution lifecycle id.  Recover
    those only when the persisted fill timestamp is provably inside the current
    still-open lifecycle; never bind an older fill across a re-entry boundary.
    """
    symbol = str(position.get("symbol") or "").upper()
    owner = str(
        position.get("owner_strategy")
        or position.get("strategy_owner")
        or position.get("sleeve_id")
        or ""
    ).upper()
    if symbol == "TQQQ" or owner == "TQQQ_INFINITE":
        return False, "PERSISTENT_SOFT_STOP_OWNER_ISOLATION"
    if owner != "US_STANDARD":
        return False, "PERSISTENT_SOFT_STOP_OWNER_UNVERIFIED"

    risk_state = position.get("risk_state") if isinstance(position.get("risk_state"), dict) else {}
    state = risk_state.get("state") if isinstance(risk_state.get("state"), dict) else {}
    soft_exec = state.get("soft_stop_execution") if isinstance(state.get("soft_stop_execution"), dict) else {}
    lifecycle_state = state.get("lifecycle") if isinstance(state.get("lifecycle"), dict) else {}

    current_lifecycle = next(
        (
            str(value).strip()
            for value in (
                position.get("position_lifecycle_id"),
                (position.get("meta") or {}).get("position_lifecycle_id")
                if isinstance(position.get("meta"), dict) else None,
                lifecycle_state.get("lifecycle_id"),
            )
            if str(value or "").strip()
        ),
        "",
    )
    state_lifecycle = str(lifecycle_state.get("lifecycle_id") or "").strip()
    if not state_lifecycle and position.get("legacy_nine_decision_only_provisional") is True:
        # Today's risk row may start with no first-partial execution state
        # after AM/PM rollover. Only an independently proven earlier native
        # first fill can be reused, and only for the original ongoing cycle.
        historical = position.get("_legacy_prior_soft_stop_execution_candidate")
        candidate = (
            soft_exec
            if bool(soft_exec.get("soft_stop_partial_done"))
            else historical if isinstance(historical, dict) else soft_exec
        )
        # Two independent decision gates may call this function; reverify
        # the original and native first fill on each call. Do not mutate
        # the caller's position or cache an authorization that could become
        # stale after a broker/claim state transition.
        return _verified_legacy_forward_soft_stop_partial(position, candidate)
    if (
        not current_lifecycle
        or not state_lifecycle
        or current_lifecycle != state_lifecycle
        or lifecycle_state.get("is_open") is not True
    ):
        return False, "PERSISTENT_SOFT_STOP_CURRENT_LIFECYCLE_UNVERIFIED"

    if not bool(soft_exec.get("soft_stop_triggered_today")) or not bool(soft_exec.get("soft_stop_partial_done")):
        return False, "PERSISTENT_SOFT_STOP_PARTIAL_FILL_UNCONFIRMED"

    execution_lifecycle = str(soft_exec.get("position_lifecycle_id") or "").strip()
    if execution_lifecycle and current_lifecycle != execution_lifecycle:
        return False, "PERSISTENT_SOFT_STOP_LIFECYCLE_MISMATCH"

    try:
        first_filled_qty = int(soft_exec.get("first_soft_stop_filled_qty") or 0)
    except (TypeError, ValueError):
        first_filled_qty = 0
    if first_filled_qty <= 0:
        return False, "PERSISTENT_SOFT_STOP_PARTIAL_FILL_QTY_MISSING"
    if not str(soft_exec.get("client_order_key") or soft_exec.get("order_no") or "").strip():
        return False, "PERSISTENT_SOFT_STOP_FILL_IDENTITY_MISSING"

    if not execution_lifecycle:
        return False, "PERSISTENT_SOFT_STOP_LEGACY_LIFECYCLE_UNVERIFIED"
    lifecycle_reason = "PERSISTENT_SOFT_STOP_ESCALATION"

    try:
        if "orderable_qty" in position and position.get("orderable_qty") is not None:
            orderable_qty = int(position.get("orderable_qty"))
        else:
            orderable_qty = int(position.get("qty") or position.get("holding_qty") or 0)
    except (TypeError, ValueError):
        orderable_qty = 0
    if orderable_qty <= 0:
        return False, "PERSISTENT_SOFT_STOP_NO_ORDERABLE_QTY"

    return True, lifecycle_reason

def _apply_sell_ratio(qty: int, ratio: float) -> int:
    return max(1, min(qty, int(qty * ratio)))


def _is_hard_stop_exit(exit_type: str) -> bool:
    return str(exit_type or "") in HARD_STOP_ALIASES


def _canonical_exit_reason(exit_type: str) -> tuple[str, str]:
    exit_reason_detail = exit_type
    if exit_type == EXIT_PROFIT_TRAILING_STOP:
        return "trailing_stop", exit_reason_detail
    if _is_hard_stop_exit(exit_type):
        # legacy contract marker: return "hard_stop", exit_reason_detail
        return "hard_stop_full_exit", exit_reason_detail
    if exit_type == "persistent_soft_stop_full_exit":
        return "persistent_soft_stop_full_exit", exit_reason_detail
    return exit_type, exit_reason_detail


def evaluate_exit(
    position: dict,
    current_price: float,
    now: datetime | None = None,
    trail_high_price: float | None = None,
    include_trend_time: bool = True,
) -> dict | None:
    """단일 포지션 청산 조건 평가.

    Args:
        position: {symbol, exchange, qty, entry_price, entry_date, max_price, ...}
        current_price: 현재가 (USD)
        now: 현재 시각

    Returns:
        청산 intent dict 또는 None (청산 불필요)
    """
    cfg = _reload_env()
    contract_integrity_state = "NONE"
    frozen_contract = {}
    is_v3_contract = False
    forward_v3_handoff = None
    try:
        from trader.us.entry_exit_contract import (
            contract_exit_config,
            us_entry_exit_contract_integrity_state,
            extract_us_entry_exit_contract, US_SWING_V3_CONTRACT_VERSION,
        )
        contract_integrity_state = us_entry_exit_contract_integrity_state(position, position.get("meta"))
        frozen_contract = extract_us_entry_exit_contract(position, position.get("meta"))
        is_v3_contract = (
            contract_integrity_state == "VALID"
            and frozen_contract.get("version") == US_SWING_V3_CONTRACT_VERSION
        )
        # The immutable original BUY contract remains V2. A *separate*,
        # actively HMAC-authorized forward management contract may select V3
        # only after original KIS/account/epoch/cycle/stage proof was stored in
        # both position and risk state. Missing authorization keeps V2.
        if not is_v3_contract:
            from trader.us.pb1.us_forward_v3_handoff import (
                verified_forward_v3_management,
            )
            _approved = verified_forward_v3_management(position)
            if _approved:
                frozen_contract, forward_v3_handoff = _approved
                is_v3_contract = True
                logger.warning(
                    "[US_EXIT][V3_FORWARD][ACTIVE] symbol=%s original_v2_preserved=1",
                    position.get("symbol"),
                )
        frozen_cfg = contract_exit_config(position)
        if frozen_cfg:
            cfg = {**cfg, **frozen_cfg}
    except Exception as exc:
        logger.warning("[US_EXIT][ENTRY_CONTRACT][WARN] symbol=%s err=%s", position.get("symbol"), exc)

    position_meta = position.get("meta") if isinstance(position.get("meta"), dict) else {}
    risk_state = position.get("risk_state") if isinstance(position.get("risk_state"), dict) else {}
    risk_state_data = risk_state.get("state") if isinstance(risk_state.get("state"), dict) else {}
    risk_lifecycle = (
        risk_state_data.get("lifecycle")
        if isinstance(risk_state_data.get("lifecycle"), dict) else {}
    )
    position_lifecycle_id = next(
        (
            str(value).strip()
            for value in (
                position.get("position_lifecycle_id"),
                position_meta.get("position_lifecycle_id"),
                risk_lifecycle.get("lifecycle_id"),
            )
            if str(value or "").strip()
        ),
        None,
    )

    def _emit_exit(**kwargs):
        kwargs.setdefault(
            "position_lifecycle_id",
            str(position_lifecycle_id) if position_lifecycle_id else None,
        )
        # Persist the confirmed stop BEFORE _make_exit_intent's pending-SELL
        # suppression. A stale TP fence must not erase a verified stop signal.
        from trader.us.protective_stop_obligation import record_confirmed_stop
        stop_ledger_position = position
        if (position.get("legacy_nine_decision_only_provisional") is True
                and os.getenv("US_PROTECTIVE_STOP_LEDGER_MODE", "SHADOW").upper() != "OFF"
                and os.getenv("KIS_HTTP_BLOCK", "0") != "1"
                and os.getenv("OFFLINE_MODE", "0") != "1"
                and str(kwargs.get("exit_type") or "").lower() in {
                    "soft_stop_loss", "soft_stop",
                    "persistent_soft_stop_full_exit",
                    "hard_stop", "hard_stop_loss", "hard_stop_full_exit",
                }):
            # Original BUY belongs to the current active trading epoch but
            # has NULL old portfolio/cycle columns. Re-prove its DB lineage
            # and derive the prospective SELL lifecycle *only for the stop
            # obligation*, before the pending-SELL gate. A normal SELL still
            # needs independent fresh CURRENT KIS proof in order_router.
            from trader.us.execution.us_legacy_nine_active_sell import (
                build_verified_legacy_stop_obligation_position,
            )
            stop_ledger_position = build_verified_legacy_stop_obligation_position(
                position,
                trade_date=_trade_date_from_key(resolve_us_trade_date_key(now)),
            )
        record_confirmed_stop(
            stop_ledger_position,
            exit_type=str(kwargs.get("exit_type") or ""),
            target_qty=int(kwargs.get("qty") or 0),
            pnl_pct=float(kwargs.get("pnl_pct") or 0.0),
            signal_price=float(kwargs.get("current_price") or 0.0),
            policy=cfg,
            now=now,
        )
        intent = _make_exit_intent(policy_cfg=cfg, **kwargs)
        if (
            intent is not None
            and position.get("legacy_nine_decision_only_provisional") is True
            and str(position.get("strategy_owner") or "").upper() == "US_STANDARD"
        ):
            # Legacy position BUY policy remains V2 and immutable. Stable
            # action *families* replace volatile PnL/tick prose only for NEW
            # claims. Pre-existing dynamic uncertain claims remain fenced
            # separately at the original account/epoch/cycle boundary.
            _legacy_stop_actions = {
                "soft_stop_loss": "US_LEGACY_SOFT_STOP_FIRST_PARTIAL",
                "persistent_soft_stop_full_exit": "US_LEGACY_PERSISTENT_SOFT_STOP_FINAL",
                "hard_stop_loss": "US_LEGACY_HARD_STOP_FINAL",
                "hard_stop_full_exit": "US_LEGACY_HARD_STOP_FINAL",
            }
            _action = _legacy_stop_actions.get(str(kwargs.get("exit_type") or ""))
            if _action:
                intent["semantic_action"] = _action
                intent.setdefault("meta", {})["semantic_action"] = _action
        return intent

    symbol = position.get("symbol", "")
    exchange = position.get("exchange", "NASDAQ")
    qty = int(position.get("qty", 0))

    # entry_price 방어적 fallback (주된 보강은 resolver에서)
    entry_price: float = 0.0
    for field in ("entry_price", "avg_price_usd", "avg_cost", "average_price", "avg_buy_price"):
        v = position.get(field)
        if v is not None:
            try:
                fv = float(v)
                if fv > 0:
                    entry_price = fv
                    break
            except (TypeError, ValueError):
                pass
    # buy_amount_usd / qty 마지막 방어
    if entry_price <= 0:
        buy_amount = position.get("buy_amount_usd")
        if buy_amount is not None and qty > 0:
            try:
                ep = float(buy_amount) / qty
                if ep > 0:
                    entry_price = ep
            except (TypeError, ValueError, ZeroDivisionError):
                pass

    # max_price fallback — None이어도 crash 방지
    _raw_max = position.get("max_price") or position.get("high_watermark")
    if _raw_max:
        try:
            max_price = float(_raw_max)
        except (TypeError, ValueError):
            max_price = max(entry_price, current_price) if entry_price > 0 else current_price
    else:
        max_price = max(entry_price, current_price) if entry_price > 0 else current_price

    # ── qty guard ────────────────────────────────────────────────────────────
    if qty <= 0:
        return None

    # ── orderable_qty clamp ──────────────────────────────────────────────────
    # SELL qty는 orderable_qty를 초과할 수 없다. (한국장 qty_to_close 원칙 이식)
    raw_qty = qty
    if is_v3_contract:
        # v3 is a new, explicitly opted-in policy. A KIS orderable_qty of
        # exactly ZERO means reserved/unavailable shares, NOT a missing
        # snapshot. Never resurrect the holding quantity via truthy "or".
        from decimal import Decimal, InvalidOperation
        _raw_orderable = position.get("orderable_qty")
        if _raw_orderable is None:
            _raw_orderable = position.get("sellable_qty")
        try:
            _verified_orderable = Decimal(str(_raw_orderable))
            if (
                _raw_orderable is None or isinstance(_raw_orderable, bool)
                or not _verified_orderable.is_finite()
                or _verified_orderable != _verified_orderable.to_integral_value()
                or not 0 <= _verified_orderable <= raw_qty
            ):
                raise ValueError("unverified orderable quantity")
            orderable_qty = int(_verified_orderable)
        except (InvalidOperation, TypeError, ValueError, OverflowError):
            logger.error(
                "[US_EXIT][V3][ORDERABLE_UNVERIFIED] symbol=%s action=HOLD_NO_ORDER",
                symbol,
            )
            return None
        if orderable_qty == 0:
            logger.warning(
                "[US_EXIT][V3][ORDERABLE_ZERO] symbol=%s action=HOLD_NO_ORDER",
                symbol,
            )
            return None
        exit_qty = min(raw_qty, orderable_qty)
    else:
        # Exact legacy v2 behavior remains untouched by this v3 safety fix.
        orderable_qty = int(
            position.get("orderable_qty")
            or position.get("sellable_qty")
            or position.get("holding_qty")
            or qty
        )
        exit_qty = min(raw_qty, orderable_qty) if orderable_qty > 0 else raw_qty

    logger.info(
        "[US_EXIT][SELL_QTY] symbol=%s holding_qty=%d orderable_qty=%d exit_qty=%d",
        symbol,
        raw_qty,
        orderable_qty,
        exit_qty,
    )

    if exit_qty <= 0:
        logger.warning(
            "[US_EXIT][SELL_QTY][SKIP] symbol=%s exit_qty=%d orderable_qty=%d",
            symbol, exit_qty, orderable_qty,
        )
        return None

    # exit_qty로 교체
    qty = exit_qty

    # ── current_price guard ──────────────────────────────────────────────────
    if current_price <= 0:
        logger.warning(
            "[US_EXIT][PRICE_MISSING] symbol=%s qty=%s current_price=%s",
            symbol, qty, current_price,
        )
        return None

    # ── entry_price guard: PNL_MISSING fail-closed ────────────────────────────
    if entry_price <= 0:
        logger.error(
            "[US_EXIT][PNL_MISSING] symbol=%s qty=%s current_price=%.4f "
            "entry_price=%s avg_price_usd=%s avg_cost=%s buy_amount_usd=%s pnl_rate=%s source=%s",
            symbol,
            qty,
            current_price,
            position.get("entry_price"),
            position.get("avg_price_usd"),
            position.get("avg_cost"),
            position.get("buy_amount_usd"),
            position.get("pnl_rate"),
            position.get("entry_price_source"),
        )
        fail_closed = os.getenv("US_EXIT_FAIL_CLOSED_ON_PNL_MISSING", "1") not in {
            "0", "false", "False", "NO", "no",
        }
        if fail_closed:
            return _emit_exit(
                symbol=symbol,
                exchange=exchange,
                qty=qty,
                current_price=current_price,
                entry_price=current_price,
                exit_type="pnl_missing_fail_closed",
                reason="PNL_MISSING_ENTRY_PRICE_FAIL_CLOSED",
                unrealized_pnl_usd=0.0,
                pnl_pct=-999.0,
                holding_qty=raw_qty,
                orderable_qty=orderable_qty,
                now=now,
                trail_high_price=current_price,
            )
        return None

    pnl_pct = (current_price - entry_price) / entry_price
    unrealized_pnl_usd = (current_price - entry_price) * qty

    # ── POSITION_INPUT 로그 ──────────────────────────────────────────────────
    logger.info(
        "[US_EXIT][POSITION_INPUT] symbol=%s qty=%s entry_price=%.4f current_price=%.4f source=%s",
        symbol,
        qty,
        entry_price,
        current_price,
        position.get("entry_price_source", "unknown"),
    )

    # ── PnL CHECK 로그 ────────────────────────────────────────────────────────
    logger.info(
        "[US_EXIT][CHECK] symbol=%s qty=%s entry_price=%.4f current_price=%.4f "
        "pnl_pct=%.4f hard_stop=%.4f soft_stop=%.4f trailing_activation=%.4f trailing_stop=%.4f",
        symbol,
        qty,
        entry_price,
        current_price,
        pnl_pct,
        cfg["hard_stop"],
        cfg["soft_stop"],
        cfg["trailing_activation_profit"],
        cfg["trailing_stop"],
    )

    # ── hard stop ─────────────────────────────────────────────────────────────
    from trader.us.pb1.protective_stop_threshold import hard_stop_reached
    if hard_stop_reached(pnl_pct, cfg["hard_stop"]):
        return _emit_exit(
            symbol=symbol, exchange=exchange, qty=qty,
            current_price=current_price, entry_price=entry_price,
            exit_type=EXIT_HARD_STOP_LOSS,
            reason=f"pnl_pct={pnl_pct:.3f} <= -{cfg['hard_stop']}",
            unrealized_pnl_usd=unrealized_pnl_usd,
            pnl_pct=pnl_pct,
            holding_qty=raw_qty,
            orderable_qty=orderable_qty,
            now=now,
            trail_high_price=max_price,
        )

    if contract_integrity_state == "INVALID":
        logger.error(
            "[US_EXIT][ENTRY_CONTRACT_INTEGRITY_FAIL] symbol=%s action=hard_stop_only",
            symbol,
        )
        return None

    # ── persistent soft stop: first partial 이후에도 정책상 soft stop을 하회하면 잔량 청산 ─────────
    if pnl_pct <= -cfg["soft_stop"]:
        confirmed, breach_count, required_ticks = _soft_stop_confirmed(
            position,
            required_override=int(cfg.get("soft_stop_confirm_ticks", 2)),
        )
        persistent_required = max(
            required_ticks + 1,
            int(cfg.get("persistent_soft_stop_ticks", os.getenv("US_PERSISTENT_SOFT_STOP_TICKS", "3")) or 3),
        )
        partial_fill_confirmed, partial_fill_reason = _confirmed_soft_stop_partial_fill_for_current_lifecycle(position)
        if partial_fill_confirmed and breach_count >= persistent_required:
            logger.info(
                "[US_EXIT][PERSISTENT_SOFT_STOP][SIGNAL] symbol=%s reason=%s ticks=%d/%d",
                symbol, partial_fill_reason, breach_count, persistent_required,
            )
            return _emit_exit(
                symbol=symbol, exchange=exchange, qty=qty,
                current_price=current_price, entry_price=entry_price,
                exit_type="persistent_soft_stop_full_exit",
                reason=f"persistent soft stop pnl_pct={pnl_pct:.3f} <= -{cfg['soft_stop']} ticks={breach_count}/{persistent_required}",
                unrealized_pnl_usd=unrealized_pnl_usd,
                pnl_pct=pnl_pct,
                holding_qty=raw_qty,
                orderable_qty=orderable_qty,
                now=now,
                trail_high_price=max_price,
            )

    # ── profit trailing stop: 수익 경험 후에만 활성화 ────────────────────────
    max_unrealized_profit_pct = ((max_price - entry_price) / entry_price) if entry_price > 0 and max_price > 0 else 0.0
    if (
        not is_v3_contract
        and max_price > 0
        and max_unrealized_profit_pct >= cfg["trailing_activation_profit"]
        and current_price <= max_price * (1 - cfg["trailing_stop"])
    ):
        trail_pct = (max_price - current_price) / max_price
        sell_qty = _apply_sell_ratio(qty, float(cfg.get("profit_trailing_sell_ratio", os.getenv("US_PROFIT_TRAILING_SELL_RATIO", "0.5"))))
        return _emit_exit(
            symbol=symbol, exchange=exchange, qty=sell_qty,
            current_price=current_price, entry_price=entry_price,
            exit_type=EXIT_PROFIT_TRAILING_STOP,
            reason=f"max_profit={max_unrealized_profit_pct:.3f} trail_pct={trail_pct:.3f} > {cfg['trailing_stop']}",
            unrealized_pnl_usd=(current_price - entry_price) * sell_qty,
            pnl_pct=pnl_pct,
            holding_qty=raw_qty,
            orderable_qty=orderable_qty,
            now=now,
            trail_high_price=max_price,
        )

    # ── soft stop: 단일 soft-stop 위반 틱 전량매도 금지, 확인 후 부분매도 ──────────────
    if pnl_pct <= -cfg["soft_stop"]:
        confirmed, breach_count, required_ticks = _soft_stop_confirmed(
            position,
            required_override=int(cfg.get("soft_stop_confirm_ticks", 2)),
        )
        if is_open_vol_guard_window(now):
            return _make_hold_intent(
                symbol=symbol,
                exit_type=EXIT_SOFT_STOP_LOSS,
                reason="open_vol_guard_blocks_soft_exit",
                pnl_pct=pnl_pct,
                breach_count=breach_count,
                required_ticks=required_ticks,
                now=now,
            )
        if not confirmed:
            return _make_hold_intent(
                symbol=symbol,
                exit_type=EXIT_SOFT_STOP_LOSS,
                reason="soft_stop_wait_confirm",
                pnl_pct=pnl_pct,
                breach_count=breach_count,
                required_ticks=required_ticks,
                now=now,
            )
        sell_qty = _apply_sell_ratio(qty, float(cfg.get("soft_stop_sell_ratio", os.getenv("US_SOFT_STOP_SELL_RATIO", "0.5"))))
        return _emit_exit(
            symbol=symbol, exchange=exchange, qty=sell_qty,
            current_price=current_price, entry_price=entry_price,
            exit_type=EXIT_SOFT_STOP_LOSS,
            reason=f"pnl_pct={pnl_pct:.3f} <= -{cfg['soft_stop']} confirmed_ticks={breach_count}/{required_ticks}",
            unrealized_pnl_usd=(current_price - entry_price) * sell_qty,
            pnl_pct=pnl_pct,
            holding_qty=raw_qty,
            orderable_qty=orderable_qty,
            now=now,
            trail_high_price=max_price,
        )

    # v3 ONLY: replace legacy discretionary profit trailing/protect/giveback.
    # Hard stop, persistent/confirmed soft stop above remain unchanged.
    if is_v3_contract:
        try:
            from trader.us.pb1.swing_runner_exit_v3 import evaluate_v3_from_position
            from trader.us.entry_exit_contract import US_SWING_V3_CONTRACT_VERSION
            _when = now or datetime.now(timezone.utc)
            _decision = evaluate_v3_from_position(
                position=position, current_price=current_price,
                now=_when, contract=frozen_contract,
            )
        except Exception as exc:
            logger.error(
                "[US_EXIT][V3][DATA_UNVERIFIED] symbol=%s err_type=%s action=HOLD_PROFIT_ONLY",
                symbol, type(exc).__name__,
            )
            _decision = {"action": "HOLD", "reason": "V3_EVALUATION_UNAVAILABLE"}
        if _decision.get("action") == "SELL":
            _stage = str(_decision["stage"])
            _size = min(qty, int(_decision["qty"]))
            if _size > 0:
                _meta = {
                    "semantic_action": _stage,
                    "exit_stage": _stage,
                    "source_entry_contract_sha256": frozen_contract["sha256"],
                    "source_entry_contract_version": US_SWING_V3_CONTRACT_VERSION,
                    "v3_signed_entry_contract": frozen_contract,
                    "v3_policy_name": (frozen_contract.get("management") or {}).get("runner_exit", {}).get("name"),
                    "v3_peak_gain": _decision.get("peak_gain"),
                    "v3_current_gain": _decision.get("current_gain"),
                    "v3_giveback_ratio": _decision.get("giveback"),
                    "v3_atr14": _decision.get("atr14"),
                    "v3_atr_data_quality": _decision.get("atr_data_quality"),
                    "v3_atr_source": _decision.get("atr_source"),
                    "v3_atr_as_of_date": _decision.get("atr_as_of_date"),
                    "v3_atr_adjustment_basis": _decision.get("atr_adjustment_basis"),
                    "v3_high_watermark_observed_at": _decision.get("high_watermark_observed_at"),
                    "v3_trend_verified": _decision.get("trend_verified"),
                    "v3_chandelier_stop": _decision.get("chandelier_stop"),
                    "v3_trend_state": _decision.get("trend_state"),
                    "v3_stage_target_qty": _size,
                    "v3_original_decision_at": _when.isoformat(),
                    # A forward handoff does NOT retrofit the original BUY
                    # contract into V3; the order must disclose its source V2
                    # and carry the distinct signed management authorization.
                    **({
                        "source_entry_contract_sha256": forward_v3_handoff[
                            "original_v2_sha256"],
                        "source_entry_contract_version": "us_entry_exit_contract_v2",
                        "v3_signed_entry_contract": None,
                        "forward_management_contract_sha256": frozen_contract["sha256"],
                        "us_v2_v3_forward_handoff": forward_v3_handoff,
                    } if forward_v3_handoff else {}),
                    "partial_exit_scope": _stage if _stage == "PROFIT_DEFENSE_PARTIAL" else None,
                    "partial_exit_allowed": _stage == "PROFIT_DEFENSE_PARTIAL",
                }
                result = _emit_exit(
                    symbol=symbol, exchange=exchange, qty=_size,
                    current_price=current_price, entry_price=entry_price,
                    exit_type=str(_decision["exit_type"]),
                    reason=str(_decision["reason"]),
                    unrealized_pnl_usd=(current_price-entry_price)*_size,
                    pnl_pct=pnl_pct, holding_qty=raw_qty,
                    orderable_qty=orderable_qty, now=now, trail_high_price=max_price,
                    meta_extra=_meta,
                )
                if result:
                    result["strategy_owner"] = "US_STANDARD"
                    result["exit_policy"] = "US_SWING_TP_GB_ATR_RUNNER_V3"
                    result["semantic_action"] = _stage
                    result["partial_exit_allowed"] = _stage == "PROFIT_DEFENSE_PARTIAL"
                    result["meta"]["strategy_owner"] = "US_STANDARD"
                    return result
        logger.info(
            "[US_EXIT][V3][HOLD] symbol=%s reason=%s",
            symbol, _decision.get("reason"),
        )

    # ── profit protect ────────────────────────────────────────────────────────
    if not is_v3_contract and pnl_pct >= cfg["profit_protect"]:
        # 수익 보호: 고점 대비 X% 빠지면 청산
        protect_trail = 0.03
        if max_price > 0 and current_price < max_price * (1 - protect_trail):
            return _emit_exit(
                symbol=symbol, exchange=exchange, qty=qty,
                current_price=current_price, entry_price=entry_price,
                exit_type="profit_protect",
                reason=f"pnl_pct={pnl_pct:.3f} high but pulling back",
                unrealized_pnl_usd=unrealized_pnl_usd,
                pnl_pct=pnl_pct,
                holding_qty=raw_qty,
                orderable_qty=orderable_qty,
                now=now,
            )

    # ── giveback ──────────────────────────────────────────────────────────────
    if not is_v3_contract and max_price > entry_price:
        max_gain = (max_price - entry_price) / entry_price
        current_gain = pnl_pct
        if max_gain > 0.05:  # 최소 5% 수익 있을 때만 giveback 적용
            giveback_ratio = (max_gain - current_gain) / max_gain
            if giveback_ratio >= cfg["giveback"]:
                return _emit_exit(
                    symbol=symbol, exchange=exchange, qty=qty,
                    current_price=current_price, entry_price=entry_price,
                    exit_type="giveback",
                    reason=f"giveback_ratio={giveback_ratio:.3f} >= {cfg['giveback']}",
                    unrealized_pnl_usd=unrealized_pnl_usd,
                    pnl_pct=pnl_pct,
                    holding_qty=raw_qty,
                    orderable_qty=orderable_qty,
                    now=now,
                    trail_high_price=max_price,
                )

    # ── staged trend/time exits (after all safety/profit exits) ──────────────
    if not include_trend_time:
        return None
    trend = dict(position.get("trend") or {})
    if not trend:
        trend = {k: position.get(k) for k in ("trend_state", "weakness_signals", "final30_absent_streak", "below_ma20_streak", "below_ma50_streak", "trend_trim_done", "trend_trim_pending", "trend_exit_done", "trend_exit_pending", "time_stop_trim_done", "time_stop_trim_pending", "time_stop_exit_done", "time_stop_exit_pending", "holding_trade_days", "current_price", "ma20", "lifecycle_id") if k in position}
    try:
        from trader.us.position_trend_state import choose_trend_time_exit
        choice = choose_trend_time_exit(position, trend, pnl_pct=pnl_pct, orderable_qty=orderable_qty)
    except Exception as exc:
        logger.warning("[US_POSITION][TREND_STATE][EXIT_WARN] symbol=%s err=%s", symbol, exc)
        choice = None
    if choice and is_v3_contract and choice[2] in {"trend_trim", "time_stop_trim"}:
        # A prior signed v3 Giveback (ACK, unknown, partial or DONE) already
        # consumes the one discretionary partial budget. A second legacy
        # trend/time trim would double-sell that same lifecycle. Preserve
        # hard/persistent soft stops and final trend/time exits above/below.
        _budget_state = str(_decision.get("partial_budget_state") or "UNKNOWN").upper()
        if _budget_state != "NOT_TRIGGERED":
            logger.warning(
                "[US_EXIT][V3][TRIM_SUPPRESSED] symbol=%s stage=%s "
                "partial_budget_state=%s action=HOLD_NO_SECOND_PARTIAL",
                symbol, choice[2], _budget_state,
            )
            choice = None
    if choice:
        exit_type, sell_qty, stage = choice
        if stage.startswith("time_stop"):
            logger.info("[US_POSITION][TIME_STOP] symbol=%s holding_trade_days=%s pnl_pct=%.4f trend_state=%s action=%s", symbol, position.get("holding_trade_days") or trend.get("holding_trade_days"), pnl_pct, trend.get("trend_state"), "SELL_50PCT" if exit_type == "time_stop_trim" else "SELL_FULL")
        intent = _emit_exit(
            symbol=symbol, exchange=exchange, qty=sell_qty, current_price=current_price, entry_price=entry_price,
            exit_type=exit_type, reason=f"{stage} trend_state={trend.get('trend_state')} signals={','.join(trend.get('weakness_signals') or [])}",
            unrealized_pnl_usd=(current_price - entry_price) * sell_qty, pnl_pct=pnl_pct,
            holding_qty=raw_qty, orderable_qty=orderable_qty, now=now, trail_high_price=max_price,
            meta_extra={
                "position_lifecycle_id": position.get("position_lifecycle_id") or trend.get("lifecycle_id"),
                "holding_trade_days": position.get("holding_trade_days") or trend.get("holding_trade_days"),
                "trend_state": trend.get("trend_state"),
                "weakness_signals": trend.get("weakness_signals") or [],
                "final30_absent_streak": trend.get("final30_absent_streak"),
                "below_ma20_streak": trend.get("below_ma20_streak"),
                "below_ma50_streak": trend.get("below_ma50_streak"),
                "high_watermark": max_price,
                "high_watermark_source": position.get("high_watermark_source"),
                "trend_stage": stage,
                "small_position_forced_full_exit": bool(orderable_qty == 1 and sell_qty == 1 and exit_type.endswith("trim")),
            },
        )
        if intent:
            try:
                from trader.us.db.repos import mark_us_position_exit_stage
                mark_us_position_exit_stage(intent.get("trade_date"), symbol, stage, intent.get("client_order_key"), "PENDING", position.get("position_lifecycle_id") or trend.get("lifecycle_id"))
            except Exception as exc:
                logger.warning("[US_POSITION][TREND_STATE][STAGE_WARN] symbol=%s stage=%s err=%s", symbol, stage, exc)
        return intent

    return None


def resolve_us_trade_date_key(now: datetime | None = None) -> str:
    from zoneinfo import ZoneInfo
    ny = ZoneInfo("America/New_York")
    dt = (now or datetime.now(tz=ny)).astimezone(ny)
    return dt.strftime("%Y%m%d")


def _trade_date_from_key(trade_date_key: str) -> str:
    return f"{trade_date_key[:4]}-{trade_date_key[4:6]}-{trade_date_key[6:]}"


def should_skip_exit_due_to_pending_sell(symbol: str, trade_date: str) -> tuple[bool, str | None, dict | None]:
    """Return true when a same-symbol SELL is already pending/ACK-like."""
    statuses = {"SUBMITTED", "ACK", "PENDING", "PARTIALLY_FILLED", "RECONCILE_PENDING", "ACK_DB_FAILED"}
    try:
        from trader.us.db.repos import has_pending_order_for_symbol_side, find_recent_sell_ack
        recent_ack = find_recent_sell_ack(symbol=symbol, trade_date=trade_date)
        if recent_ack:
            return True, "recent_sell_ack_exists", recent_ack
        if has_pending_order_for_symbol_side(symbol=symbol, side="SELL", trade_date=trade_date, include_statuses=statuses):
            return True, "pending_sell_order_exists", None
    except Exception as exc:
        logger.warning("[US_EXIT][PENDING_SELL_CHECK_WARN] symbol=%s trade_date=%s err=%s", symbol, trade_date, exc)
    return False, None, None


def _make_exit_intent(
    symbol: str,
    exchange: str,
    qty: int,
    current_price: float,
    entry_price: float,
    exit_type: str,
    reason: str,
    unrealized_pnl_usd: float,
    pnl_pct: float,
    holding_qty: int = 0,
    orderable_qty: int = 0,
    now: datetime | None = None,
    trail_high_price: float | None = None,
    meta_extra: dict | None = None,
    policy_cfg: dict | None = None,
    position_lifecycle_id: str | None = None,
) -> dict | None:
    """Exit order intent 생성."""
    import hashlib
    trade_date_key = resolve_us_trade_date_key(now)
    trade_date = _trade_date_from_key(trade_date_key)
    skip, skip_reason, recent_ack = should_skip_exit_due_to_pending_sell(symbol, trade_date)
    if skip:
        logger.info(
            "[US_EXIT][SKIP_PENDING_SELL] symbol=%s trade_date=%s reason=%s order_no=%s action=RECONCILE_ONLY",
            symbol, trade_date, skip_reason, (recent_ack or {}).get("order_no", ""),
        )
        return None
    leg_no = 2 if exit_type == "persistent_soft_stop_full_exit" else 1
    position_snapshot_qty = int(holding_qty or qty or 0)
    key_raw = f"{symbol}_SELL_{trade_date_key}_{exit_type}_{leg_no}_{qty}_{position_snapshot_qty}"
    client_order_key = hashlib.sha256(key_raw.encode()).hexdigest()[:24]

    is_hard_stop = _is_hard_stop_exit(exit_type)
    if is_hard_stop:
        qty = int(orderable_qty or qty)
    exit_reason, exit_reason_detail = _canonical_exit_reason(exit_type)

    logger.info(
        "[US_EXIT][SIGNAL] symbol=%s exit_type=%s exit_reason=%s exit_reason_detail=%s reason=%s pnl_pct=%.3f",
        symbol, exit_type, exit_reason, exit_reason_detail, reason, pnl_pct,
    )

    _holding = holding_qty or qty
    _orderable = orderable_qty or _holding
    partial_allowed = False if is_hard_stop else (exit_type not in {"persistent_soft_stop_full_exit", "trend_deterioration_exit", "time_stop_exit"})
    trail_high = float(trail_high_price or current_price or 0.0)
    trail_drawdown_pct = ((trail_high - current_price) / trail_high) if trail_high > 0 else 0.0
    cfg = dict(policy_cfg or _reload_env())
    stop_type = _canonical_exit_reason(exit_type)[0]
    threshold = cfg["hard_stop"] if is_hard_stop else cfg["soft_stop"] if exit_type == EXIT_SOFT_STOP_LOSS else cfg["trailing_stop"] if exit_type in {"trailing_stop", EXIT_PROFIT_TRAILING_STOP, "profit_protect"} else cfg.get("giveback", 0.0)
    try:
        from zoneinfo import ZoneInfo
        decision_ts_et = (now or datetime.now(tz=ZoneInfo("America/New_York"))).astimezone(ZoneInfo("America/New_York")).isoformat()
    except Exception:
        decision_ts_et = datetime.utcnow().isoformat() + "Z"
    logger.info(
        "[US_EXIT][DECISION_AUDIT] symbol=%s stop_type=%s entry=%.4f current=%.4f pnl_pct=%.4f trail_high=%.4f trail_dd_pct=%.4f threshold=%.4f",
        symbol, stop_type, entry_price, current_price, pnl_pct, trail_high, trail_drawdown_pct, threshold,
    )

    # Decision price remains the strategy/PnL input.  Broker economics must be
    # derived from the final executable (marketable-limit) price.
    limit_price = round(current_price * 0.998, 4)
    return {
        "symbol": symbol,
        "exchange": exchange,
        "side": "SELL",
        "qty": qty,
        "available_qty": qty,   # risk gate SELL qty <= available_qty 확인용
        "limit_price": limit_price,  # 0.2% 슬리피지 허용
        "notional_usd": round(limit_price * qty, 4),
        "exit_type": exit_type,
        "exit_reason": exit_reason,
        "exit_reason_detail": exit_reason_detail,
        "exit_policy": "US_SWING_DEFAULT",
        "reason": reason,
        "unrealized_pnl_usd": round(unrealized_pnl_usd, 4),
        "unrealized_pnl_pct": round(pnl_pct, 4),
        "client_order_key": client_order_key,
        "strategy": "us_pb1_exit",
        "partial_allowed": partial_allowed,
        "leg_no": leg_no,
        "trade_date": trade_date,
        **({"position_lifecycle_id": position_lifecycle_id} if position_lifecycle_id else {}),
        "meta": {
            "decision_price": current_price,
            "reason": reason,
            "holding_qty": _holding,
            "orderable_qty": _orderable,
            "sellable_qty": _orderable,
            "qty_source": "orderable_qty_clamp" if qty < _holding else "holding_qty",
            "sell_reason": reason,
            "partial_allowed": partial_allowed,
            "leg_no": leg_no,
            "position_snapshot_qty": position_snapshot_qty,
            "stop_type": stop_type,
            "exit_reason": exit_reason,
            "exit_reason_detail": exit_reason_detail,
            "exit_policy": "US_SWING_DEFAULT",
            "entry_price": entry_price,
            "avg_cost": entry_price,
            "broker_avg_price": entry_price,
            "broker_avg_price_source": "exit_position_entry_price",
            "decision_price": current_price,
            "return_rate_at_decision": round(pnl_pct, 6),
            "current_price": current_price,
            "pnl_pct_from_avg_cost": round(pnl_pct, 6),
            "hard_stop_threshold_pct": cfg["hard_stop"],
            "trail_high_price": trail_high,
            "trail_drawdown_pct": round(trail_drawdown_pct, 6),
            "trailing_stop_threshold_pct": cfg["trailing_stop"],
            "soft_stop_threshold_pct": cfg["soft_stop"],
            "trailing_activation_profit_pct": cfg["trailing_activation_profit"],
            "price_source": "provider_current_price",
            "qty": qty,
            "decision_ts_et": decision_ts_et,
            **(meta_extra or {}),
            **({"position_lifecycle_id": position_lifecycle_id} if position_lifecycle_id else {}),
        },
    }


def _make_hold_intent(
    symbol: str,
    exit_type: str,
    reason: str,
    pnl_pct: float,
    breach_count: int,
    required_ticks: int,
    now: datetime | None = None,
) -> dict:
    try:
        from zoneinfo import ZoneInfo
        decision_ts_et = (now or datetime.now(tz=ZoneInfo("America/New_York"))).astimezone(ZoneInfo("America/New_York")).isoformat()
    except Exception:
        decision_ts_et = datetime.utcnow().isoformat() + "Z"
    exit_reason, exit_reason_detail = _canonical_exit_reason(exit_type)
    logger.info(
        "[US_EXIT][HOLD] symbol=%s exit_type=%s exit_reason=%s exit_reason_detail=%s reason=%s pnl_pct=%.4f soft_stop_breach_count=%d required_ticks=%d",
        symbol, exit_type, exit_reason, exit_reason_detail, reason, pnl_pct, breach_count, required_ticks,
    )
    return {
        "symbol": symbol,
        "side": "HOLD",
        "action": "PARTIAL_SOFT_STOP_WAIT",
        "qty": 0,
        "exit_type": exit_type,
        "exit_reason": exit_reason,
        "exit_reason_detail": exit_reason_detail,
        "exit_policy": "US_SWING_DEFAULT",
        "reason": reason,
        "unrealized_pnl_pct": round(pnl_pct, 4),
        "meta": {
            "full_sell": False,
            "soft_stop_breach_count": breach_count,
            "soft_stop_required_ticks": required_ticks,
            "decision_ts_et": decision_ts_et,
        },
    }


def _resolve_position_entry_price(position: dict) -> float:
    for field in ("entry_price", "avg_price_usd", "avg_cost", "average_price", "avg_buy_price"):
        v = position.get(field)
        if v is not None:
            try:
                fv = float(v)
                if fv > 0:
                    return fv
            except (TypeError, ValueError):
                pass
    qty = int(position.get("qty") or position.get("holding_qty") or 0)
    buy_amount = position.get("buy_amount_usd")
    if buy_amount is not None and qty > 0:
        try:
            ep = float(buy_amount) / qty
            if ep > 0:
                return ep
        except (TypeError, ValueError, ZeroDivisionError):
            pass
    return 0.0


def prepare_exit_position_snapshots(
    positions: list[dict],
    provider: Any,
    now: datetime | None = None,
    *,
    on_snapshot_ready=None,
    advance_soft_confirmation: bool = True,
) -> list[dict]:
    from trader.us.symbols import normalize_us_exchange
    from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED

    # Exactly one scoped DB read for approved existing-position revisions.
    # Never change or re-sign original entry/exit contracts.
    from trader.us.stop_policy_revision import attach_approved_revisions
    positions = attach_approved_revisions(positions)
    snapshots: list[dict] = []
    # Quote IO can overlap only when the injected provider explicitly
    # guarantees safe concurrent read calls. Risk/HWM writes and selected SELL
    # arbitration remain sequential; disabled by default and practice only.
    _pool = None
    _quote_futures = {}
    _quote_method = (
        getattr(provider, "get_current_price", None)
        or getattr(provider, "get_current_price_usd", None)
    )
    _isolated_quote_reader = getattr(provider, "get_isolated_exit_quote", None)
    _prefetch_requested = (
        os.getenv("US_EXIT_QUOTE_PREFETCH_ENABLED", "0") == "1"
        and os.getenv("KIS_ENV", "practice").strip().lower() == "practice"
        and (
            bool(getattr(provider, "concurrent_price_reads_safe", False))
            or callable(_isolated_quote_reader)
        )
        and (callable(_quote_method) or callable(_isolated_quote_reader))
        and len(positions or []) > 1
        and (
            not callable(_isolated_quote_reader)
            or type(provider).__module__ != "trader.us.data_provider"
            or os.getenv("US_SHARED_KIS_LIMITER_ENABLED", "0") == "1"
        )
    )
    # One wall-clock budget for the entire quote batch (not one timeout per
    # symbol). Without it, a hung REST quote can stall every protected exit.
    _prefetch_deadline = None
    if _prefetch_requested:
        _budget = max(0.2, min(10.0, float(
            os.getenv("US_EXIT_QUOTE_PREFETCH_DEADLINE_SEC", "5")
        )))
        _tick_context = getattr(provider, "_tick_context", None)
        if _tick_context is not None and callable(
            getattr(_tick_context, "remaining_sec", None)
        ):
            _budget = min(_budget, max(0.0, float(_tick_context.remaining_sec()) - 0.1))
        if _budget <= 0:
            _prefetch_requested = False
        else:
            _prefetch_deadline = time.monotonic() + _budget
    if _prefetch_requested:
        if callable(_isolated_quote_reader):
            # Only the isolated quote implementation receives a shared
            # deadline; it must use its own KIS client/cache and leave the
            # main Tick-bound trading provider untouched.
            _quote_method = lambda sym, exch: _isolated_quote_reader(
                sym, exch, stage_deadline=_prefetch_deadline,
            )
        _workers = min(4, max(1, int(os.getenv("US_EXIT_QUOTE_PREFETCH_WORKERS", "3"))))
        _pool = ThreadPoolExecutor(max_workers=_workers, thread_name_prefix="us-exit-quote")
        try:
            for _idx, _original in enumerate(positions or []):
                _sym = str((_original or {}).get("symbol") or "")
                try:
                    _exch = normalize_us_exchange((_original or {}).get("exchange", "NASDAQ"))
                except ValueError:
                    _exch = "NASDAQ"
                _quote_futures[_idx] = _pool.submit(_quote_method, _sym, _exch)
        except Exception:
            _pool.shutdown(wait=True, cancel_futures=True)
            raise
    # Native streaming: a slow quote for the first holding cannot delay a
    # ready protective SELL for a different holding. Only the existing
    # caller callback may route; all risk writes stay on this same thread.
    _stream_ready = (
        _pool is not None and on_snapshot_ready is not None
        and os.getenv("WSL_RUN_MARKET", "").upper() == "US"
        and os.getenv("US_ORDER_ARMED", "0").lower() in {"1", "true", "yes", "on"}
        and os.getenv("US_EXIT_READY_FIRST_ENABLED", "1") == "1"
    )
    def _position_order():
        if not _stream_ready:
            yield from enumerate(positions)
            return
        remaining = set(range(len(positions)))
        while remaining:
            ready = sorted(i for i in remaining if _quote_futures[i].done())
            if not ready:
                budget = max(0.0, _prefetch_deadline - time.monotonic())
                if budget:
                    wait([_quote_futures[i] for i in remaining], timeout=budget,
                         return_when=FIRST_COMPLETED)
                ready = sorted(i for i in remaining if _quote_futures[i].done())
                if not ready:
                    # Existing timeout path logs/skips each unresolved quote.
                    ready = sorted(remaining)
            for i in ready:
                remaining.remove(i)
                yield i, positions[i]
    _completed_snapshots = []
    # The optional native WS refresh spends at most 0.5s cumulative IPC
    # budget per full pass, not 0.5s per holding. It introduces no REST and
    # preserves the already-obtained policy quote on any unknown proof.
    _native_refresh_reader = getattr(provider,"refresh_native_exit_quote",None)
    _native_refresh_requested = (
        _pool is not None and advance_soft_confirmation
        and callable(_native_refresh_reader)
        and os.getenv("WSL_RUN_MARKET","").upper()=="US"
        and os.getenv("KIS_ENV","").lower()=="practice"
        and os.getenv("US_ORDER_ARMED","0").lower() in {"1","true","yes","on"}
        and os.getenv("US_EXIT_NATIVE_WS_REFRESH_ENABLED","1")=="1"
    )
    _native_refresh_remaining = .5
    try:
        for _position_index, original_pos in _position_order():
            _snapshot_start_mono = time.monotonic()
            _quote_elapsed_ms = 0.0
            _state_elapsed_ms = 0.0
            _risk_elapsed_ms = 0.0
            _hwm_elapsed_ms = 0.0
            price_data = None
            pos = dict(original_pos or {})

            def _observe_snapshot_outcome(outcome: str, reason: str = "") -> None:
                # Pure observation. Failure must not affect the exit/risk path.
                try:
                    logger.info(
                        "[US_EXIT][SNAPSHOT_OUTCOME] symbol=%s owner=%s lifecycle=%s "
                        "outcome=%s reason=%s total_ms=%.2f quote_ms=%.2f state_ms=%.2f risk_ms=%.2f hwm_ms=%.2f",
                        symbol, pos.get("strategy_owner") or pos.get("owner") or "",
                        pos.get("position_lifecycle_id") or "",
                        outcome, reason, (time.monotonic() - _snapshot_start_mono) * 1000.0,
                        _quote_elapsed_ms, _state_elapsed_ms, _risk_elapsed_ms, _hwm_elapsed_ms,
                    )
                except Exception:
                    pass
            symbol = pos.get("symbol", "")
            if pos.get("exit_resolution_failed"):
                logger.error(
                    "[US_EXIT][SYMBOL_ISOLATED][RESOLVER_FAILURE] symbol=%s reason=%s "
                    "action=skip_only_this_symbol",
                    symbol, pos.get("exit_resolution_failure_reason") or "unknown",
                )
                _observe_snapshot_outcome("SKIP", "resolver_failure")
                continue
            raw_exchange = pos.get("exchange", "NASDAQ")
            try:
                exchange = normalize_us_exchange(raw_exchange)
            except ValueError as exc:
                logger.warning(
                    "[US_EXIT][EXCHANGE_NORMALIZE_FAILED] symbol=%s raw_exchange=%s error=%s, defaulting to NASDAQ",
                    symbol, raw_exchange, exc
                )
                exchange = "NASDAQ"
            _quote_started_mono = time.monotonic()
            price_data = None  # isolate each symbol's quote evidence
            _native_coverage_required = False
            _native_coverage_proof = None
            try:
                if hasattr(provider, "get_current_price"):
                    price_data = (
                        _quote_futures[_position_index].result(
                            timeout=max(0.0, _prefetch_deadline - time.monotonic())
                        )
                        if _pool is not None else provider.get_current_price(symbol, exchange)
                    )
                    if isinstance(price_data, dict):
                        quote_quality = str(price_data.get("quality") or "").lower()
                        quote_stale = bool(
                            price_data.get("stale")
                            or price_data.get("suspect")
                            or price_data.get("_stale_date")
                            or quote_quality in {"stale", "suspect", "degraded"}
                        )
                        if quote_stale:
                            logger.warning(
                                "[US_EXIT][QUOTE_STALE_BLOCK] symbol=%s exchange=%s source=%s quality=%s asof=%s action=skip_exit_state_mutation",
                                symbol, exchange, price_data.get("source") or "unknown",
                                quote_quality or "unknown", price_data.get("asof") or price_data.get("_stale_date") or price_data.get("asof_epoch"),
                            )
                            _quote_elapsed_ms = (time.monotonic() - _quote_started_mono) * 1000.0
                            _observe_snapshot_outcome("SKIP", "quote_stale")
                            continue
                        if (_native_refresh_requested
                                and price_data.get("source")=="KIS_WEBSOCKET_COLLECTOR"):
                            _native_coverage_required = True
                            _refresh_start = time.monotonic()
                            _budget = min(.05,_native_refresh_remaining)
                            # Never spend refresh IPC while the original
                            # shared prefetch cohort is still unresolved.
                            # That could displace another holding at its
                            # existing quote deadline. Proof-only read of
                            # the original quote remains available.
                            if any(not f.done() for f in _quote_futures.values()):
                                _budget = 0.0
                            _ctx = getattr(provider,"_tick_context",None)
                            if callable(getattr(_ctx,"remaining_sec",None)):
                                _budget = min(_budget,max(0.0,float(_ctx.remaining_sec())-.1))
                            _original_quote = price_data
                            try:
                                price_data,_native_coverage_proof = _native_refresh_reader(
                                    price_data,symbol,exchange,
                                    monotonic_deadline=_refresh_start+max(0.0,_budget))
                            except Exception:
                                price_data,_native_coverage_proof = _original_quote,None
                            finally:
                                _refresh_elapsed=time.monotonic()-_refresh_start
                                _native_refresh_remaining=max(0.0,_native_refresh_remaining-_refresh_elapsed)
                            logger.info("[US_EXIT][NATIVE_WS_REFRESH] symbol=%s result=%s elapsed_ms=%.2f",
                                symbol, ("REFRESHED" if price_data is not _original_quote
                                         else "ORIGINAL_NATIVE_PROVEN" if _native_coverage_proof
                                         else "RETAIN_EXISTING_FALLBACK"),
                                _refresh_elapsed*1000.0)
                        current_price = float(price_data.get("last") or price_data.get("price") or 0)
                    else:
                        current_price = float(price_data or 0)
                elif hasattr(provider, "get_current_price_usd"):
                    _value = (
                        _quote_futures[_position_index].result(
                            timeout=max(0.0, _prefetch_deadline - time.monotonic())
                        )
                        if _pool is not None else provider.get_current_price_usd(symbol, exchange)
                    )
                    current_price = float(_value or 0)
                else:
                    current_price = float(pos.get("current_price") or pos.get("current_price_usd") or pos.get("last_price") or 0)
            except Exception as exc:
                logger.warning("[US_EXIT][WARN] price fetch failed symbol=%s exchange=%s error=%s", symbol, exchange, exc)
                _quote_elapsed_ms = (time.monotonic() - _quote_started_mono) * 1000.0
                _observe_snapshot_outcome("SKIP", "quote_exception")
                continue
            _quote_elapsed_ms = (time.monotonic() - _quote_started_mono) * 1000.0
            # Preserve the quote actually used for the exit decision. The
            # source timestamp may be absent; never substitute tick-start
            # time as if it were broker quote provenance.
            if isinstance(price_data, dict):
                _quoted = price_data
                pos["resolved_quote_source"] = str(
                    _quoted.get("_quote_source") or _quoted.get("source") or "UNKNOWN"
                )
                pos["resolved_quote_asof"] = (
                    _quoted.get("_quote_asof_epoch")
                    or _quoted.get("asof_epoch")
                    or _quoted.get("asof")
                )
                pos["resolved_quote_received_at"] = datetime.now(timezone.utc).isoformat()
            _quote_fields = price_data if isinstance(price_data, dict) else {}
            pos["exit_quote_evidence"] = {
                "price": current_price,
                "source": str(_quote_fields.get("_quote_source") or _quote_fields.get("source") or "UNVERIFIED"),
                "asof": str(_quote_fields.get("asof") or "") or None,
                "asof_epoch": _quote_fields.get("_quote_asof_epoch") or _quote_fields.get("asof_epoch"),
                "received_at_utc": datetime.now(timezone.utc).isoformat(),
                "quality": str(_quote_fields.get("_quote_quality") or _quote_fields.get("quality") or "UNVERIFIED"),
                # Exact native collector/connection identities, not invented
                # on REST fallback or before the collector exposes proof.
                "collector_generation": _quote_fields.get("collector_generation"),
                "ws_connection_generation": _quote_fields.get("ws_connection_generation"),
            }
            if _native_coverage_required:
                # This is diagnostic/coverage proof only. Receipt-age policy
                # fallback must not become a native-source coverage proof.
                pos["exit_quote_evidence"]["native_clock_required"] = True
                pos["exit_quote_evidence"]["native_clock_proof"] = _native_coverage_proof
            if current_price <= 0:
                logger.debug("[US_EXIT][SKIP] symbol=%s reason=price_nonpositive price=%.4f", symbol, current_price)
                _observe_snapshot_outcome("SKIP", "price_nonpositive")
                continue
            _state_started_mono = time.monotonic()
            committed_risk_state = None
            entry_price_for_state = _resolve_position_entry_price(pos)
            if not advance_soft_confirmation:
                from trader.us.runner.protective_entry_interrupt import preserve_confirmed_soft_state
                preserve_confirmed_soft_state(pos,_trade_date_from_key(resolve_us_trade_date_key(now)))
            if advance_soft_confirmation and entry_price_for_state > 0 and current_price > 0:
                _risk_start_mono = time.monotonic()
                try:
                    from trader.us.db.repos import update_us_soft_stop_risk_state
                    from trader.us.entry_exit_contract import (
                        contract_exit_config,
                        us_entry_exit_contract_integrity_state,
                        explain_us_entry_exit_contract_integrity,
                    )
                    integrity = us_entry_exit_contract_integrity_state(pos, pos.get("meta"))
                    if integrity == "INVALID":
                        logger.error(
                            "[US_RISK_STATE][ENTRY_CONTRACT_INTEGRITY_FAIL] "
                            "symbol=%s reason=%s action=skip_soft_stop_state_mutation",
                            symbol, explain_us_entry_exit_contract_integrity(pos, pos.get("meta")),
                        )
                        raise ValueError("invalid_entry_exit_contract")
                    frozen_risk_cfg = contract_exit_config(pos)
                    pnl_pct_for_state = (current_price - entry_price_for_state) / entry_price_for_state
                    _risk_writer = update_us_soft_stop_risk_state
                    _atomic_hwm_kwargs = {}
                    if (os.getenv("WSL_RUN_MARKET", "").upper() == "US"
                            and os.getenv("KIS_ENV", "").strip().lower() == "practice"
                            and os.getenv("US_ORDER_ARMED", "0").strip().lower() in {"1", "true", "yes", "on"}
                            and os.getenv("US_ATOMIC_SOFT_STOP_ENABLED", "1") == "1"):
                        from trader.us.db.repos import update_us_soft_stop_risk_state_atomic
                        _risk_writer = update_us_soft_stop_risk_state_atomic
                        from trader.us.atomic_hwm_noop import enabled as _atomic_hwm_enabled
                        if now is not None and _atomic_hwm_enabled():
                            _atomic_hwm_kwargs = {"hwm_position": pos,
                                                  "hwm_entry_price": entry_price_for_state}
                    risk_state = _risk_writer(
                        symbol=symbol,
                        trade_date=_trade_date_from_key(resolve_us_trade_date_key(now)),
                        pnl_pct=pnl_pct_for_state,
                        current_price=current_price,
                        now=now or datetime.now(),
                        soft_stop_pct=float(
                            frozen_risk_cfg.get("soft_stop", os.getenv("US_SOFT_STOP_LOSS_PCT", "0.03"))
                        ),
                        **({"policy_revision": "PB1_STOP_3_6_V1"}
                           if pos.get("_verified_pb1_stop_revision") else {}),
                        **_atomic_hwm_kwargs,
                    )
                    from trader.us.db.repos import CommittedUSRiskState
                    if isinstance(risk_state, CommittedUSRiskState):
                        committed_risk_state = risk_state
                    # Keep a previous-day partial-fill *candidate* only in
                    # this snapshot. It receives no execution authority until
                    # the original BUY, forward cycle and native first order
                    # are independently re-proven at the decision gate.
                    _prior_risk = pos.get("risk_state")
                    _prior_risk = _prior_risk if isinstance(_prior_risk, dict) else {}
                    _prior_state = _prior_risk.get("state")
                    _prior_state = _prior_state if isinstance(_prior_state, dict) else {}
                    _prior_soft = _prior_state.get("soft_stop_execution")
                    if (
                        isinstance(_prior_soft, dict)
                        and _prior_soft.get("soft_stop_partial_done") is True
                        and str(_prior_risk.get("trade_date") or "")[:10]
                            < str(risk_state.get("trade_date") or "")[:10]
                        and str(pos.get("strategy_owner") or "").upper() == "US_STANDARD"
                        and str(pos.get("symbol") or "").upper() != "TQQQ"
                    ):
                        pos["_legacy_prior_soft_stop_execution_candidate"] = dict(_prior_soft)
                    pos["risk_state"] = risk_state
                    pos["soft_stop_breach_count"] = int(risk_state.get("soft_stop_breach_count") or 0)
                    soft_exec = ((risk_state.get("state") or {}).get("soft_stop_execution") or {})
                    current_lifecycle = str(
                        pos.get("position_lifecycle_id")
                        or ((risk_state.get("state") or {}).get("lifecycle") or {}).get("lifecycle_id")
                        or ""
                    )
                    if (
                        soft_exec
                        and not str(soft_exec.get("position_lifecycle_id") or "").strip()
                        and current_lifecycle
                    ):
                        # An intervening recovery may write a different
                        # row after the atomic observation; use the old HWM
                        # proof path, not the one-observation no-op result.
                        if committed_risk_state is not None:
                            from trader.us.atomic_hwm_noop import discard_noop
                            discard_noop(committed_risk_state)
                        soft_exec = _recover_legacy_soft_stop_execution_lifecycle(
                            pos, risk_state, dict(soft_exec), current_lifecycle,
                        )
                        pos["risk_state"] = risk_state
                    soft_lifecycle = str(soft_exec.get("position_lifecycle_id") or "")
                    if current_lifecycle and soft_lifecycle == current_lifecycle:
                        pos["soft_stop_triggered_today"] = bool(soft_exec.get("soft_stop_triggered_today"))
                        pos["soft_stop_partial_done"] = bool(soft_exec.get("soft_stop_partial_done"))
                        pos["first_soft_stop_at"] = soft_exec.get("first_soft_stop_at")
                        pos["first_soft_stop_price"] = soft_exec.get("first_soft_stop_price")
                except Exception as exc:
                    logger.warning("[US_RISK_STATE][UPDATE_WARN] symbol=%s err=%s", symbol, exc)
                finally:
                    _risk_elapsed_ms = (time.monotonic() - _risk_start_mono) * 1000.0

            if entry_price_for_state > 0 and current_price > 0:
                _hwm_start_mono = time.monotonic()
                try:
                    from trader.us.position_lifecycle_state import update_us_position_high_watermark
                    lifecycle_id = pos.get("position_lifecycle_id") or ((pos.get("risk_state") or {}).get("state") or {}).get("lifecycle", {}).get("lifecycle_id")
                    if lifecycle_id:
                        high_state = None
                        if committed_risk_state is not None and now is not None:
                            from trader.us.atomic_hwm_noop import take_committed_noop
                            try:
                                high_state = take_committed_noop(
                                    committed=committed_risk_state, position=pos, symbol=symbol,
                                    trade_date=_trade_date_from_key(resolve_us_trade_date_key(now)),
                                    lifecycle_id=str(lifecycle_id), current_price=current_price,
                                    entry_price=entry_price_for_state, now=now,
                                )
                            except Exception as exc:
                                logger.warning("[US_POSITION][ATOMIC_HWM_NOOP_DECLINED] reason=%s", type(exc).__name__)
                        if high_state is None:
                            high_state = update_us_position_high_watermark(
                                symbol=symbol, trade_date=_trade_date_from_key(resolve_us_trade_date_key(now)), lifecycle_id=str(lifecycle_id),
                                current_price=current_price, entry_price=entry_price_for_state, now=now or datetime.now(),
                                position=pos,
                                **({"committed_risk_state": committed_risk_state}
                                   if committed_risk_state is not None else {}),
                            )
                        pos["high_watermark"] = high_state.get("high_watermark")
                        pos["max_price"] = high_state.get("high_watermark")
                        pos["high_watermark_source"] = "us_position_risk_state"
                        # The persisted high value and its evidence timestamp
                        # form one indivisible proof. A newer high without its
                        # timestamp cannot authorize v3 Giveback/R4.
                        pos["high_watermark_at"] = high_state.get("high_watermark_at")
                        pos["high_watermark_lifecycle_id"] = high_state.get("lifecycle_id")
                        pos["position_lifecycle_id"] = high_state.get("lifecycle_id")
                except Exception as exc:
                    logger.warning("[US_POSITION][HIGH_WATERMARK][UPDATE_WARN] symbol=%s err=%s", symbol, exc)
                finally:
                    _hwm_elapsed_ms = (time.monotonic() - _hwm_start_mono) * 1000.0
            if entry_price_for_state > 0:
                pos["resolved_pnl_pct"] = (current_price - entry_price_for_state) / entry_price_for_state
            pos["resolved_current_price"] = current_price
            pos["current_price_usd"] = current_price
            pos["current_price"] = current_price
            pos["resolved_entry_price"] = entry_price_for_state
            pos["resolved_exchange"] = exchange
            if isinstance(original_pos, dict):
                original_pos.update({
                    "risk_state": pos.get("risk_state", original_pos.get("risk_state")),
                    "soft_stop_breach_count": pos.get("soft_stop_breach_count", original_pos.get("soft_stop_breach_count")),
                    "high_watermark": pos.get("high_watermark", original_pos.get("high_watermark")),
                    "max_price": pos.get("max_price", original_pos.get("max_price")),
                    "high_watermark_source": pos.get("high_watermark_source", original_pos.get("high_watermark_source")),
                    "high_watermark_at": pos.get("high_watermark_at", original_pos.get("high_watermark_at")),
                    "high_watermark_lifecycle_id": pos.get("high_watermark_lifecycle_id", original_pos.get("high_watermark_lifecycle_id")),
                    "position_lifecycle_id": pos.get("position_lifecycle_id", original_pos.get("position_lifecycle_id")),
                    "resolved_current_price": current_price,
                    "exit_quote_evidence": pos.get("exit_quote_evidence"),
                    "current_price_usd": current_price,
                    "current_price": current_price,
                    "resolved_quote_source": pos.get("resolved_quote_source"),
                    "resolved_quote_asof": pos.get("resolved_quote_asof"),
                    "resolved_quote_received_at": pos.get("resolved_quote_received_at"),
                })
            _state_elapsed_ms = (time.monotonic() - _state_started_mono) * 1000.0
            _observe_snapshot_outcome("READY")
            # This observation happens after the existing per-symbol quote and
            # risk-state work. It does not perform another evaluation or mutation.
            logger.info(
                "[US_EXIT][SNAPSHOT_READY] symbol=%s elapsed_ms=%.2f observed_at_utc=%s",
                symbol, (time.monotonic() - _snapshot_start_mono) * 1000.0,
                datetime.now(timezone.utc).isoformat(),
            )
            snapshots.append(pos)
            _completed_snapshots.append((_position_index, pos))
            if on_snapshot_ready is not None:
                # Callback exceptions propagate to the caller, which must fail
                # closed: it can no longer assume every snapshot was evaluated.
                # Risk state has already been persisted once for this position.
                on_snapshot_ready(pos)
    finally:
        if _pool is not None:
            # Never block exits on an already timed-out read-only quote.
            # Slow futures must not be used for prices after the shared
            # deadline. A provider must explicitly guarantee isolated,
            # bounded and concurrency-safe I/O before opting in.
            for _future in _quote_futures.values():
                if not _future.done():
                    _future.cancel()
            _pool.shutdown(wait=False, cancel_futures=True)
    # Return historical portfolio order for downstream non-stream arbitration.
    return [pos for _, pos in sorted(_completed_snapshots)]


def _evaluate_exit_intents_from_snapshots(
    snapshots: list[dict],
    *,
    now: datetime | None = None,
    include_trend_time: bool = True,
    on_sell_ready=None,
    on_protection_evaluated=None,
) -> list[dict]:
    intents: list[dict] = []
    sell_explanations: list[dict] = []
    hold_explanations: list[dict] = []
    hold_count = 0
    from trader.us.pb1.us_exit_router import route_exit_by_book_horizon
    for pos in snapshots or []:
        # Public callers may provide already-prepared snapshots and bypass
        # prepare_exit_position_snapshots(). Preserve the same per-symbol
        # original-contract/quantity failure fence at this final decision edge.
        # A corrupt BUY/cycle must never be repaired by generic runtime policy.
        if pos.get("exit_resolution_failed"):
            logger.error(
                "[US_EXIT][SYMBOL_ISOLATED][RESOLVER_FAILURE] symbol=%s "
                "reason=%s action=SKIP_THIS_SYMBOL",
                pos.get("symbol"),
                pos.get("exit_resolution_failure_reason") or "UNKNOWN",
            )
            continue
        # Original V2 BUY-time policy is verified from ACTIVE-epoch DB
        # and restored only for the in-memory exit decision. The router
        # independently checks fresh CURRENT KIS account/holdings/orders
        # before authorizing a SELL; historical KIS days are not reread.
        try:
            from trader.us.execution.us_legacy_nine_active_sell import (
                enrich_legacy_nine_v2_decision_position,
            )
            pos = enrich_legacy_nine_v2_decision_position(
                pos, trade_date=_trade_date_from_key(resolve_us_trade_date_key(now)),
            )
        except Exception:
            pass
        symbol = pos.get("symbol", "")
        current_price = float(pos.get("resolved_current_price") or 0)
        if current_price <= 0:
            continue

        try:
            intent = route_exit_by_book_horizon(
                position=pos, current_price=current_price, now=now,
                include_trend_time=include_trend_time,
            )
        except Exception as exc:
            # A corrupt/missing lifecycle or an individual strategy-evaluator
            # failure is scoped to this symbol. It must not suppress unrelated
            # symbols' already-proven protective SELL signals. Do not substitute
            # a default V2/V3 contract or invent an exit for this position.
            position_meta = pos.get("meta") if isinstance(pos.get("meta"), dict) else {}
            logger.exception(
                "[US_EXIT][SYMBOL_ISOLATED][EVALUATION_ERROR] "
                "symbol=%s cycle=%s contract_sha=%s error_type=%s action=SKIP_THIS_SYMBOL",
                symbol,
                pos.get("position_cycle_id") or position_meta.get("position_cycle_id")
                or pos.get("position_lifecycle_id") or position_meta.get("position_lifecycle_id"),
                pos.get("entry_exit_contract_sha256") or position_meta.get("entry_exit_contract_sha256"),
                type(exc).__name__,
            )
            continue
        if intent is not None and intent.get("exit_type") == "soft_stop_loss":
            allowed, repeat_reason = soft_stop_repeat_allowed(pos, intraday_market_overlay=str(pos.get("intraday_market_overlay") or "NORMAL"), close_session=bool(pos.get("close_session")))
            if not allowed:
                pos["soft_stop_repeat_blocked_count"] = int(pos.get("soft_stop_repeat_blocked_count") or 0) + 1
                logger.info("[US_EXIT][SOFT_STOP_REPEAT_BLOCKED] symbol=%s reason=%s", symbol, repeat_reason)
                intent = None
        elif intent is not None and intent.get("exit_type") == "persistent_soft_stop_full_exit":
            escalation_allowed, escalation_reason = _confirmed_soft_stop_partial_fill_for_current_lifecycle(pos)
            if not escalation_allowed:
                logger.error(
                    "[US_EXIT][PERSISTENT_SOFT_STOP][BLOCKED] symbol=%s reason=%s",
                    symbol, escalation_reason,
                )
                intent = None
            else:
                logger.info(
                    "[US_EXIT][PERSISTENT_SOFT_STOP][ESCALATION_ALLOWED] symbol=%s reason=%s",
                    symbol, escalation_reason,
                )
        
        # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
        # Build exit explanation
        # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
        if intent is not None and intent.get("side") == "SELL":
            # SELL decision
            exit_explanation = build_us_exit_explanation(
                symbol=symbol,
                position=pos,
                exit_intent=intent,
                current_price=current_price,
            )
            sell_explanations.append(exit_explanation)
            
            # Log WHY_SELL
            log_us_exit_decision(symbol, "SELL", exit_explanation)
            
            # Add explanation fields to intent
            intent["exit_style"] = exit_explanation.get("exit_style", "unknown")
            intent["exit_trigger"] = exit_explanation.get("exit_trigger")
            intent["explanation_quality"] = exit_explanation.get("explanation_quality", "FULL")
            try:
                from trader.us.entry_exit_contract import extract_us_entry_exit_contract
                contract = extract_us_entry_exit_contract(pos, pos.get("meta"))
                if contract:
                    provenance = contract.get("entry_provenance") or {}
                    intent["source_entry_contract_sha256"] = contract.get("sha256")
                    intent["source_entry_reason"] = provenance.get("entry_reason")
                    intent["exit_rule_source"] = (
                        "ENTRY_EXIT_CONTRACT_V3" if contract.get("version") == "us_entry_exit_contract_v3"
                        else "ENTRY_EXIT_CONTRACT_V2"
                    )
                    intent.setdefault("meta", {}).update({
                        "source_entry_contract_sha256": contract.get("sha256"),
                        "source_entry_contract_version": contract.get("version"),
                        "source_entry_reason": provenance.get("entry_reason"),
                        "exit_rule_source": (
                            "ENTRY_EXIT_CONTRACT_V3" if contract.get("version") == "us_entry_exit_contract_v3"
                            else "ENTRY_EXIT_CONTRACT_V2"
                        ),
                    })
            except Exception as exc:
                logger.warning("[US_EXIT][ENTRY_CONTRACT][AUDIT_WARN] symbol=%s err=%s", symbol, exc)

            # Link a SELL to the immutable BUY decision belonging to THIS
            # verified position contract, never the latest symbol snapshot.
            # Missing/legacy evidence must never delay a protective SELL.
            try:
                from trader.us.decision_evidence_5w1h import (
                    build_exit_evidence_from_entry, verify_decision_evidence,
                )
                from trader.us.entry_exit_contract import extract_us_entry_exit_contract
                _contract = extract_us_entry_exit_contract(pos, pos.get("meta"))
                _provenance = (_contract.get("entry_provenance") or {}) if isinstance(_contract, dict) else {}
                _entry_evidence = _provenance.get("entry_decision_evidence_5w1h")
                _expected_hash = _provenance.get("entry_decision_evidence_sha256")
                _position_cycle = str(
                    pos.get("position_lifecycle_id")
                    or (pos.get("meta") or {}).get("position_lifecycle_id") or ""
                )
                if (
                    isinstance(_entry_evidence, dict)
                    and verify_decision_evidence(_entry_evidence)
                    and _entry_evidence.get("sha256") == _expected_hash
                    and _position_cycle
                    and _entry_evidence["what"]["position_lifecycle_id"] == _position_cycle
                ):
                    _exit_evidence = build_exit_evidence_from_entry(
                        entry_evidence=_entry_evidence,
                        decision_id="US_STANDARD:SELL:" + str(intent.get("client_order_key") or ""),
                        decision_at=str((intent.get("meta") or {}).get("decision_ts_et") or ""),
                        decision_reason=str(intent.get("exit_reason_detail") or intent.get("exit_reason") or "UNKNOWN"),
                        current_facts={
                            "entry_price": pos.get("entry_price") or pos.get("avg_price"),
                            "current_price": current_price,
                            "return_rate_at_decision": (intent.get("meta") or {}).get("return_rate_at_decision"),
                            "exit_type": intent.get("exit_type"),
                            "exit_trigger": intent.get("exit_trigger"),
                        },
                        changed_since_entry={
                            "pnl_pct": (intent.get("meta") or {}).get("return_rate_at_decision"),
                            "trail_drawdown_pct": (intent.get("meta") or {}).get("trail_drawdown_pct"),
                        },
                        sizing={
                            "qty": intent.get("qty"),
                            "limit_price": intent.get("limit_price"),
                            "holding_qty": (intent.get("meta") or {}).get("holding_qty"),
                            "orderable_qty": (intent.get("meta") or {}).get("orderable_qty"),
                        },
                        market_context={"market_regime": pos.get("market_regime")},
                    )
                    intent.setdefault("meta", {})["exit_decision_evidence_5w1h"] = _exit_evidence
                    intent["exit_decision_id"] = _exit_evidence["what"]["decision_id"]
                    intent["source_entry_decision_sha256"] = _entry_evidence["sha256"]
                    logger.info(
                        "[US_EXIT][DECISION_EVIDENCE_LINKED] symbol=%s lifecycle=%s entry_hash=%s exit_hash=%s",
                        symbol, _position_cycle, _entry_evidence["sha256"], _exit_evidence["sha256"],
                    )
                else:
                    intent.setdefault("meta", {})["exit_decision_evidence_status"] = "UNVERIFIED_ENTRY_LINK"
                    logger.warning(
                        "[US_EXIT][DECISION_EVIDENCE_UNVERIFIED] symbol=%s action=SELL_CONTINUES",
                        symbol,
                    )
            except Exception as exc:
                intent.setdefault("meta", {})["exit_decision_evidence_status"] = "UNAVAILABLE"
                logger.warning(
                    "[US_EXIT][DECISION_EVIDENCE_ERROR] symbol=%s type=%s action=SELL_CONTINUES",
                    symbol, type(exc).__name__,
                )

            # True per-position signal time: called inside the evaluation loop
            # only after the selected intent is fully populated. Observer failure
            # cannot prevent order evaluation or change risk-state mutations.
            if on_sell_ready is not None:
                try:
                    on_sell_ready(intent, time.monotonic())
                except Exception:
                    logger.warning("[US_EXIT][OBSERVATION_FAILED] symbol=%s", symbol)
            intents.append(intent)
        elif intent is not None and intent.get("side") == "HOLD":
            hold_explanation = build_us_exit_explanation(
                symbol=symbol,
                position=pos,
                exit_intent=None,
                current_price=current_price,
            )
            hold_explanations.append(hold_explanation)
            log_us_exit_decision(symbol, "HOLD", hold_explanation)
            hold_count += 1
        else:
            # HOLD decision (NO_EXIT_SIGNAL)
            hold_explanation = build_us_exit_explanation(
                symbol=symbol,
                position=pos,
                exit_intent=None,
                current_price=current_price,
            )
            hold_explanations.append(hold_explanation)
            
            # Log WHY_HOLD
            log_us_exit_decision(symbol, "HOLD", hold_explanation)
            hold_count += 1

        # Coverage is observed only after the actual safety decision,
        # including HOLD. A corrupt/missing frozen contract is not proof.
        # This callback has no execution authority and never changes intents.
        if on_protection_evaluated is not None and not include_trend_time:
            try:
                from trader.us.entry_exit_contract import us_entry_exit_contract_integrity_state
                _coverage_contract = us_entry_exit_contract_integrity_state(pos, pos.get("meta"))
                on_protection_evaluated(
                    pos,
                    ("SELL" if intent is not None and intent.get("side") == "SELL" else "HOLD")
                    if _coverage_contract == "VALID" else "UNKNOWN_INPUT",
                    time.monotonic(),
                )
            except Exception:
                logger.warning("[US_EXIT][COVERAGE_OBSERVATION_FAILED] symbol=%s", symbol)

    exit_intents_count = len(intents)
    logger.info(
        "[US_EXIT][SKIP_SUMMARY] "
        "positions_total=%d evaluated=%d exit_intents=%d hold=%d "
        "skipped_price_fetch_failed=%d skipped_price_nonpositive=%d",
        len(snapshots or []),
        len(snapshots or []),
        exit_intents_count,
        hold_count,
        0,
        0,
    )
    if exit_intents_count == 0:
        logger.info("[US_EXIT][NO_SIGNAL] no exit intents generated positions=%d", len(snapshots or []))
    logger.info("[US_EXIT][INTENTS] count=%d", exit_intents_count)

    # ─────────────────────────────────────────────────────────────────────────
    # Explanation Quality Validation
    # ─────────────────────────────────────────────────────────────────────────
    all_explanations = sell_explanations + hold_explanations
    if all_explanations:
        quality_report = validate_explanations_batch(all_explanations)
        logger.info(
            "[US_EXIT][EXPLANATION_QUALITY] total=%d full=%d partial=%d minimal=%d missing=%d summary=%s warning=%s",
            quality_report["total_count"],
            quality_report["full_count"],
            quality_report["partial_count"],
            quality_report["minimal_count"],
            quality_report["missing_count"],
            quality_report["quality_summary"],
            quality_report["quality_warning"],
        )
        
        if quality_report["quality_warning"]:
            logger.warning(
                "[US_EXIT][EXPLANATION_QUALITY_WARNING] %s",
                quality_report["quality_summary"],
            )
    else:
        logger.warning("[US_EXIT][EXPLANATION_QUALITY] no explanations generated")

    return intents


def generate_exit_intents(
    positions: list[dict],
    provider: Any | None = None,
    now: datetime | None = None,
    *,
    prepared_snapshots: list[dict] | None = None,
    include_trend_time: bool = True,
    on_sell_ready=None,
    on_protection_evaluated=None,
) -> list[dict]:
    """보유 포지션 전체에 대해 청산 조건 평가."""
    if not positions and not prepared_snapshots:
        logger.info("[US_EXIT][NO_SIGNAL] positions=0")
        return []
    logger.info("[US_EXIT][EVAL][START] positions=%d", len(prepared_snapshots or positions or []))
    snapshots = prepared_snapshots if prepared_snapshots is not None else prepare_exit_position_snapshots(positions, provider, now)
    if on_sell_ready is None and on_protection_evaluated is None:
        # Backwards compatible with strategy adapters/tests that provide
        # the pre-telemetry evaluation function contract.
        return _evaluate_exit_intents_from_snapshots(
            snapshots, now=now, include_trend_time=include_trend_time,
        )
    import inspect as _inspect
    _parameters = _inspect.signature(_evaluate_exit_intents_from_snapshots).parameters
    if "on_sell_ready" not in _parameters:
        # A supplied legacy evaluator cannot be instrumented. Do not turn
        # diagnostic compatibility into a failed trading evaluation.
        logger.info("[US_EXIT][OBSERVATION_UNSUPPORTED] evaluator=legacy")
        return _evaluate_exit_intents_from_snapshots(
            snapshots, now=now, include_trend_time=include_trend_time,
        )
    return _evaluate_exit_intents_from_snapshots(
        snapshots, now=now, include_trend_time=include_trend_time,
        on_sell_ready=on_sell_ready,
        **({"on_protection_evaluated": on_protection_evaluated}
           if on_protection_evaluated is not None and "on_protection_evaluated" in _parameters else {}),
    )
