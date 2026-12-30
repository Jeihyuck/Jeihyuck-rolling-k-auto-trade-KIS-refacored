# -*- coding: utf-8 -*-
"""Shared US tick/session status contract."""
from __future__ import annotations

SUCCESS_STATUSES = {
    "OK", "OK_SIGNAL_ONLY", "OK_NO_TRADE", "OK_WITH_WARNINGS", "OK_ORDERS_SENT",
    "DEGRADED_NO_TRADE", "DEGRADED_FILLS_UNAVAILABLE",
    "OK_ENTRY_ORDERS_SENT", "OK_EXIT_ORDERS_SENT", "OK_EXIT_POSITION_CLOSED",
    "OK_RECONCILED", "NO_ENTRY_INTENTS", "NO_ORDERS_RISK_BLOCKED", "PARTIAL_ORDERS_BLOCKED",
}

WARNING_STATUSES = {
    "WARN_RECONCILE_PENDING", "WARN_NO_FILL_YET", "WARN_KIS_TEMPORARY_ERROR",
    "WARN_TICK_TIMEOUT", "WARN_CONSECUTIVE_TICK_TIMEOUT_2",
    "SKIP_PREOPEN_GRACE", "WAITING_MARKET_OPEN", "WAIT_RETRY",
    "WARN_SELL_REJECT_RECONCILE_PENDING", "WARN_DUPLICATE_EXIT_BLOCKED",
    "FAILED_PARTIAL_EXIT_ORDERS_REJECTED", "OK_WITH_ERRORS",
    "OK_ENTRY_DEGRADED_NO_BUY", "OK_EXIT_SENT_ENTRY_DEGRADED", "OK_NO_TRADE_ENTRY_DEGRADED",
    "OK_RECONCILE_ONLY_PENDING",
}

FATAL_STATUSES = {
    "FAILED", "ERROR", "FAILED_CONSECUTIVE_TICK_TIMEOUT", "FAILED_KIS_AUTH", "FAILED_PREP_GUARD", "FAILED_DB",
    "FAILED_BALANCE_CONTRACT", "FAILED_ORDER_ROUTER_EXCEPTION",
    "FAILED_ALL_ENTRY_ORDERS_REJECTED", "FAILED_EXIT_INTENTS_NOT_ROUTED", "FAILED_UNKNOWN",
}

NO_BALANCE_PATTERNS = (
    "잔고내역이 없습니다", "잔고가 없습니다", "매도가능수량", "주문가능수량",
    "no balance", "insufficient position",
)

DUPLICATE_EXIT_BLOCK_REASONS = {
    "US_SAME_DAY_SEMANTIC_SELL_DUPLICATE", "duplicate_sell_client_order_key",
    "same_day_sell_duplicate", "semantic_sell_duplicate", "already_sold_today", "same_day_exit_done",
}


def is_no_balance_sell_reject(message: str) -> bool:
    text = str(message or "").lower()
    return any(pattern.lower() in text for pattern in NO_BALANCE_PATTERNS)


_POLICY_ENTRY_BLOCK_REASONS = {
    "sector_cap_violation_block", "cluster_cap_contract_failed", "risk_off_entry_block",
    "allow_new_buy_false", "final30_empty", "final30_below_absolute_min",
    "final30_underfilled_regime_block", "score_contract_failed", "validation_failed",
    "volume_missing_provider_entry_block",
    "opening_30min_buy_block",
    "session_protection_only_tail",  # explicitly time-bounded, BUY-only
}


def is_policy_entry_block_reason(reason: str | None) -> bool:
    """Explicit, documented BUY-only restriction; never an execution fault."""
    return str(reason or "").strip().lower() in _POLICY_ENTRY_BLOCK_REASONS


_ORDER_PERMISSION_SELL_BLOCK_REASONS = frozenset({
    "us_live_trading_disabled", "live_trading_flag_disabled",
    "disable_live_trading_enabled", "disable_real_trading_enabled",
    "us_order_not_armed", "us_agent_not_enabled",
})


def is_permission_blocked_sell_route(orders: list[dict] | None) -> bool:
    """A denied real-trade SELL intent must not be reported as healthy.

    Broker-boundary blocks are distinct from intentional SIGNAL_ONLY/dry-run
    and from safe duplicate-order fences. Do not infer a failed fill here.
    """
    for order in orders or ():
        if not isinstance(order, dict):
            continue
        if str(order.get("status") or "").upper() not in {"BLOCKED", "REJECT", "ERROR"}:
            continue
        reason = str(order.get("reason") or order.get("error") or "").lower()
        if any(code in reason for code in _ORDER_PERMISSION_SELL_BLOCK_REASONS):
            return True
    return False


def classify_runtime_integrity(tick_result: dict | None) -> str:
    """Separate policy entry blocks from execution, reconciliation, and liveness failures."""
    if not isinstance(tick_result, dict):
        return "INTEGRITY_DEGRADED"
    if (
        tick_result.get("system_invariant_failure")
        or int(tick_result.get("entry_contract_integrity_block_count") or 0) > 0
    ):
        return "INTEGRITY_DEGRADED"
    if (
        tick_result.get("reconcile_entry_block")
        or tick_result.get("reconcile_only_until_clean")
        or tick_result.get("manual_reconcile_required")
        or int(tick_result.get("unresolved_ack_count") or 0) > 0
        or int(tick_result.get("pending_order_count") or 0) > 0
        or tick_result.get("exit_route_reconcile_required")
    ):
        return "RECONCILE_REQUIRED"
    block_reason = str(
        tick_result.get("entry_block_reason")
        or tick_result.get("trade_block_reason")
        or ""
    ).strip().lower()
    # A known entry policy never masks an independent failed protective SELL.
    # Distinguish actual liveness from an intentional BUY denial. An explicit
    # runtime failure takes precedence even if the trade was also policy-blocked.
    if tick_result.get("exit_route_liveness_failure") or tick_result.get("entry_degraded"):
        return "LIVENESS_DEGRADED"
    if not bool(tick_result.get("entry_can_proceed", True)) and block_reason in _POLICY_ENTRY_BLOCK_REASONS:
        return "POLICY_ENTRY_BLOCKED"
    return "OK"


def classify_tick_status(tick_result: dict | str | None) -> str:
    """Return success/warning/fatal for a tick result payload or raw status."""
    if isinstance(tick_result, dict):
        status = str(tick_result.get("status") or "")
        severity = str(tick_result.get("severity") or "").upper()
        if severity in {"RECOVERABLE", "DEGRADED"}:
            return "warning"
        if severity == "FATAL":
            return "fatal"
        if status == "FAILED_ALL_EXIT_ORDERS_BLOCKED":
            duplicate_exit_blocked = bool(tick_result.get("duplicate_exit_blocked"))
            block_reasons = tick_result.get("block_reasons") or {}
            if isinstance(block_reasons, list):
                block_reason_set = {str(r) for r in block_reasons}
            elif isinstance(block_reasons, dict):
                block_reason_set = {str(r) for r in block_reasons.keys()}
            else:
                block_reason_set = {str(block_reasons)} if block_reasons else set()
            recent_ack_symbols = {str(s).upper() for s in (tick_result.get("recent_sell_ack_symbols") or [])}
            qty_zero_symbols = {str(s).upper() for s in (tick_result.get("balance_qty_zero_symbols") or [])}
            orderable_zero_symbols = {str(s).upper() for s in (tick_result.get("orderable_qty_zero_symbols") or [])}
            absent_symbols = {str(s).upper() for s in (tick_result.get("position_absent_symbols") or [])}
            closed_symbols = qty_zero_symbols | orderable_zero_symbols | absent_symbols
            if duplicate_exit_blocked:
                return "warning"
            if block_reason_set and all(
                reason in DUPLICATE_EXIT_BLOCK_REASONS or "duplicate" in reason.lower()
                for reason in block_reason_set
            ):
                return "warning"
            if "pending_sell_order_exists" in block_reason_set:
                return "warning"
            if "duplicate_sell_client_order_key" in block_reason_set:
                return "warning"
            if "no_orderable_qty" in block_reason_set:
                return "warning" if (recent_ack_symbols & closed_symbols) else "fatal"
            return "fatal"

        if status == "FAILED_ALL_EXIT_ORDERS_REJECTED":
            no_balance_symbols = {str(s).upper() for s in (tick_result.get("no_balance_sell_symbols") or [])}
            recent_ack_symbols = {str(s).upper() for s in (tick_result.get("recent_sell_ack_symbols") or [])}
            qty_zero_symbols = {str(s).upper() for s in (tick_result.get("balance_qty_zero_symbols") or [])}
            orderable_zero_symbols = {str(s).upper() for s in (tick_result.get("orderable_qty_zero_symbols") or [])}
            absent_symbols = {str(s).upper() for s in (tick_result.get("position_absent_symbols") or [])}
            closed_symbols = qty_zero_symbols | orderable_zero_symbols | absent_symbols
            reconciliatory_symbols = no_balance_symbols & recent_ack_symbols & closed_symbols
            if no_balance_symbols and no_balance_symbols <= reconciliatory_symbols:
                return "warning"
            if not no_balance_symbols:
                reason = str(tick_result.get("primary_reject_reason") or tick_result.get("reason") or tick_result.get("error") or "")
                if is_no_balance_sell_reject(reason):
                    recent_ack = bool(tick_result.get("recent_sell_ack_exists"))
                    no_balance_count = int(tick_result.get("no_balance_sell_reject_count") or 0)
                    qty_zero = bool(tick_result.get("balance_qty_zero") or tick_result.get("orderable_qty_zero"))
                    if recent_ack and no_balance_count > 0 and qty_zero:
                        return "warning"
    else:
        status = str(tick_result or "")
    if status in SUCCESS_STATUSES:
        return "success"
    if status in WARNING_STATUSES:
        return "warning"
    return "fatal"


def expected_pending_settlement(*, before: dict, after: dict, orders: list[dict],
                                reconcile_entry_block: bool = False,
                                reconcile_only_until_clean: bool = False,
                                manual_reconcile_required: bool = False) -> bool:
    """Only this tick's durable ACK can explain its new pending count.

    Preserve all unknown submits, failed persistence, prior debt and error gates.
    Close still verifies actual terminal broker evidence independently.
    """
    if (reconcile_entry_block or reconcile_only_until_clean or manual_reconcile_required
            or str(before.get("status") or "").upper() != "OK"
            or any(int(before.get(k) or 0) for k in
                   ("pending_count", "open_order_pending_count", "unresolved_count", "unresolved_error_count"))
            or str(after.get("status") or "").upper() != "ACK_PENDING_RECONCILE"):
        return False
    acknowledged = []
    for row in orders:
        status = str(row.get("status") or "").upper()
        if (row.get("requires_reconcile") or status.startswith("ORDER_DISABLED_")
                or status == "US_RECOVERY_SCOPE_UNVERIFIED" or status in {
            "ACK_DB_FAILED", "BROKER_SUBMIT_RESULT_UNKNOWN", "ERROR",
            "ACK_JOURNAL_FAILED_RECONCILE_REQUIRED", "DB_ACK_JOURNAL_FAILED_RECONCILE_REQUIRED",
        }):
            return False
        if status == "ACK":
            intent = row.get("intent") or {}
            ack = row.get("ack") or {}
            key = row.get("client_order_key") or intent.get("client_order_key")
            number = (row.get("broker_order_no") or row.get("order_no")
                      or ack.get("raw_broker_order_no") or ack.get("order_no")
                      or ack.get("ODNO") or ack.get("odno"))
            if not key or not number:
                return False
            acknowledged.append(str(key))
    count = len(acknowledged)
    return bool(count and len(set(acknowledged)) == count
                and int(after.get("pending_count") or 0) == count
                and int(after.get("unresolved_count") or 0) == count
                and int(after.get("unresolved_error_count") or 0) == 0)
