# -*- coding: utf-8 -*-
"""US Order Router.

intent를 risk gate에 통과시키고 DB에 저장한 후
DRY_RUN 또는 KIS 모의주문으로 라우팅한다.

처리 순서:
1. intent normalize
2. save_order_intent()
3. DB 기반 + memory 기반 중복 key 합산
4. risk gate 실행
5. BLOCK → mark_order_intent_blocked, return BLOCKED
6. DRY_RUN=1 → save_dry_run_order, mark_order_intent_sent, return DRY_RUN
7. DRY_RUN=0 → KIS 주문 → save_order_ack, mark_order_intent_sent, return ACK
8. KIS REJECT → save_order_reject, mark_order_intent_rejected, return REJECT
"""
from __future__ import annotations

import hashlib
import logging
import math
import os
import time
import uuid
from dataclasses import dataclass
from typing import Any

from trader.us import config as us_cfg
from trader.us.execution.kis_us_client import KisUSClient as NativeKisUSClient
from trader.us.execution.risk_gate import RiskGateBlocked, assert_order_allowed, assert_tqqq_infinite_order_allowed
from trader.us.runner.status_contract import is_no_balance_sell_reject
from trader.us.execution.submit_latency_trace import OrderRouteLatency
from trader.us.market_state_overlay import FORBIDDEN_HEDGE_SYMBOLS
from trader.us.db.repos import (  # test patch surface
    load_today_order_keys,
    mark_order_intent_blocked,
    mark_order_intent_dry_run,
    save_dry_run_order,
    save_order_intent,
)

logger = logging.getLogger(__name__)
AI_TECH_COMBINED_CLUSTERS = {"AI_SEMI", "AI_SOFTWARE", "DATA_CENTER_POWER", "MEGA_TECH"}


# Order-fence reason classification is telemetry, never permission. Preserve
# exact, allowlisted guard codes so unrelated P10 setup errors are not merged
# with legitimately stale TP prices or the new P04 SUBMITTED-only fence.
_US_PRE_HTTP_CODES = (
    "US_ACCOUNT_SUBMITTED_AUTHORITY_FENCED_BEFORE_HTTP",
    "US_ACCOUNT_RESERVATION_FENCED_BEFORE_HTTP",
    "US_STAGE4_WRITER_FENCED_BEFORE_HTTP",
    "US_TICK_AUTHORITY_EXPIRED_BEFORE_HTTP",
    "US_TP_STAGE_CLAIM_FENCED_AFTER_QUOTE",
    "US_TP_STAGE_CLAIM_FENCED_BEFORE_HTTP",
    "US_TP_DECISION_EXPIRED_BEFORE_HTTP",
    "US_TP_DECISION_TIME_UNVERIFIED",
    "US_TP_DECISION_AGE_CONFIG_INVALID",
    "US_TP_LIVE_QUOTE_SOURCE_UNVERIFIED",
    "US_TP_LIVE_QUOTE_UNVERIFIED",
    "US_TP_LIVE_QUOTE_EXPIRED",
    "US_TP_LIVE_QUOTE_INVALID",
    "US_TP_LIVE_THRESHOLD_LOST",
    "US_PORT_GUARD_REENTRY_UNVERIFIED_BEFORE_HTTP",
    "US_PORT_GUARD_POLICY_OR_STAGE_UNVERIFIED_BEFORE_HTTP",
    "US_LEGACY_NINE_PRE_HTTP_KIS_FENCED",
    "CLAIM_OBSERVATION_FAILED_BEFORE_HTTP",
    "US_ENTRY_TIMING_POLICY_NOT_APPROVED",
    "US_ENTRY_TIMING_PROOF_MISSING",
    "US_ENTRY_TIMING_PROOF_INVALID",
    "US_ENTRY_TIMING_BINDING_INVALID",
    "US_ENTRY_TIMING_SIGNAL_EXPIRED",
    "US_ENTRY_TIMING_PRICE_CAP_VIOLATED",
    "US_ENTRY_TIMING_WS_QUOTE_MISSING",
    "US_ENTRY_TIMING_WS_QUOTE_STALE",
    "US_ENTRY_TIMING_BROKER_PRICE_MOVED",
    "US_ENTRY_TIMING_REBOUND_INVALIDATED",
    "US_KIS_ORDER_ALLOWED=0",
    "trading_region_not_us", "kis_env_not_practice",
    "paper_trading_not_enabled", "us_live_trading_disabled",
    "disable_real_trading_enabled", "dry_run_enabled",
)


_US_STAGE4_HEALTH_CAUSES = frozenset({
    "US_STAGE4_WRITER_PRACTICE_ONLY",
    "US_STAGE4_WRITER_DATABASE_UNAVAILABLE",
    "US_STAGE4_WORKER_PROCESS_DEAD",
    "US_STAGE4_WRITER_NOT_READY",
    "US_STAGE4_WRITER_POLICY_NOT_ARMED",
    "US_STAGE4_WORKER_GENERATION_NOT_CONFIGURED",
    "US_STAGE4_WRITER_GENERATION_MISMATCH",
    "US_STAGE4_WRITER_TIMESTAMP_UNVERIFIED",
    "US_STAGE4_WRITER_STALE",
    "US_STAGE4_RECONCILE_NOT_VERIFIED",
    "US_STAGE4_WORKER_STALE",
})


def safe_stage4_pre_http_failure_cause(exc: BaseException) -> str:
    """Exact code-owned allowlist only; never copy SQL, token or account text."""
    cursor = exc
    for _ in range(4):
        if cursor is None:
            break
        value = str(cursor).strip()
        if value in _US_STAGE4_HEALTH_CAUSES:
            return value
        cursor = getattr(cursor, "__cause__", None)
    return "US_STAGE4_HEALTH_UNCLASSIFIED"


def classify_us_pre_http_failure_code(error: BaseException) -> str:
    """Stable diagnostic code; never expose arbitrary exception text or secrets."""
    raw = str(error)
    verified_guard = next((code for code in _US_PRE_HTTP_CODES if code in raw), None)
    if verified_guard:
        return verified_guard
    # Native KIS client wraps setup failures with fixed, code-owned prefixes.
    # Match only those prefixes, not the potentially sensitive underlying
    # exception message (which may contain URLs, tokens, account IDs).
    # Diagnostics never create a new authorization or release an Attempt.
    known_setup_stages = (
        ("BUY order setup failed before broker HTTP:", "US_PRE_HTTP_BUY_SETUP_FAILED"),
        ("SELL order setup failed before broker HTTP:", "US_PRE_HTTP_SELL_SETUP_FAILED"),
        ("order request setup failed before broker HTTP:", "US_PRE_HTTP_REQUEST_SETUP_FAILED"),
    )
    for prefix, code in known_setup_stages:
        if raw.startswith(prefix):
            return code
    if raw.startswith("POST ") and " failed before broker HTTP:" in raw:
        return "US_PRE_HTTP_TRANSPORT_SETUP_FAILED"
    return "pre_http_setup_failed"


def us_add_contract_requires_lot_policy(intent: dict, original_contract: dict) -> bool:
    """Fail closed when ADD would silently replace an original BUY's strategy.

    A same-contract ADD remains under the current management policy; a new
    strategy or signed agreement needs an independently approved lot policy.
    This is a pure pre-KIS check and never rewrites the original contract.
    """
    from trader.us.entry_exit_contract import extract_us_entry_exit_contract

    meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
    incoming = extract_us_entry_exit_contract(intent, meta)
    parent_sha = str(original_contract.get("sha256") or "")
    if incoming and str(incoming.get("sha256") or "") != parent_sha:
        return True
    incoming_style = str(
        intent.get("entry_style_selected") or meta.get("entry_style_selected") or ""
    ).strip()
    prior_style = str(
        (original_contract.get("entry_provenance") or {}).get("entry_style_selected")
        or (original_contract.get("entry_strategy_detail") or {}).get("selected_style")
        or ""
    ).strip()
    if incoming_style and prior_style and incoming_style != prior_style:
        return True

    # Some producers transmit the engine name/version but not the selected
    # style.  A different explicit strategy/version must not be relabelled
    # under the incumbent frozen BUY, even when no new signed contract exists.
    incoming_strategy = str(
        intent.get("entry_strategy") or meta.get("entry_strategy") or ""
    ).strip()
    prior_strategy = str(original_contract.get("entry_strategy") or "").strip()
    if incoming_strategy and prior_strategy and incoming_strategy != prior_strategy:
        return True
    # Router builds entry_strategy from the frozen parent later in the ADD
    # path. Reject an explicit *execution* strategy conflict before that
    # reassignment, otherwise a different caller's strategy would be silently
    # relabelled under the incumbent BUY. The generic strategy_name is not an
    # execution-engine authority and must not be compared to entry_strategy.
    requested_engine = str(intent.get("strategy") or meta.get("strategy") or "").strip()
    if requested_engine and prior_strategy and requested_engine != prior_strategy:
        return True
    incoming_version = str(
        intent.get("strategy_version") or meta.get("strategy_version") or ""
    ).strip()
    previous_version = str(
        (original_contract.get("entry_strategy_detail") or {}).get("strategy_version")
        or ""
    ).strip()
    if incoming_version and previous_version and incoming_version != previous_version:
        return True
    asserted_parent = str(meta.get("parent_entry_contract_sha256") or "").strip()
    if asserted_parent and asserted_parent != parent_sha:
        return True
    return False


def defensive_micro_first_buy_budget_error(intent: dict, *, qty: int, price: float) -> str | None:
    """Additional pre-ledger/HTTP budget fence for the new TQQQ-only probe.

    Standard router cash checks are still mandatory and can be stricter.
    Never trust the strategy-calculated notional alone after sizing/rounding.
    """
    if not (
        str(intent.get("reason") or "") == "DEFENSIVE_MICRO_FIRST_BUY"
        and str(intent.get("strategy_owner") or "") == "TQQQ_INFINITE"
        and str(intent.get("sleeve_id") or "") == "TQQQ_INFINITE"
        and str(intent.get("symbol") or "").upper() == "TQQQ"
    ):
        return None
    if str(os.getenv("KIS_ENV") or "").lower() != "practice":
        return "TQQQ_DEFENSIVE_MICRO_PRACTICE_ONLY"
    proof = (intent.get("meta") or {}).get("tqqq_defensive_micro_first_buy_evidence")
    if not isinstance(proof, dict):
        return "TQQQ_DEFENSIVE_MICRO_PROOF_MISSING"
    try:
        limit = float(proof["defensive_micro_first_buy_max_usd"])
        cost_buffer = float(proof["defensive_micro_first_buy_cost_buffer_pct"])
        broker_buffer = float(os.getenv("US_BROKER_ORDERABLE_CASH_SAFETY_BUFFER", "1.01"))
        gross = float(qty) * float(price) * max(1.0 + cost_buffer, broker_buffer)
    except (KeyError, TypeError, ValueError):
        return "TQQQ_DEFENSIVE_MICRO_BUDGET_INVALID"
    if not all(math.isfinite(v) for v in (limit, cost_buffer, broker_buffer, gross)):
        return "TQQQ_DEFENSIVE_MICRO_BUDGET_INVALID"
    if not 0 < limit <= 125.0 or not 0 <= cost_buffer <= 0.03 or broker_buffer < 1.0:
        return "TQQQ_DEFENSIVE_MICRO_BUDGET_INVALID"
    if qty < 1 or price <= 0 or gross > min(limit, 125.0) + 1e-9:
        return "TQQQ_DEFENSIVE_MICRO_BUDGET_EXCEEDED"
    return None


def annotate_execution_quantity_provenance(intent: dict, *, strategy_requested_qty: int, final_qty: int, price: float) -> dict:
    """Persist strategy-decision vs executable-attempt sizing without overwriting the original intent."""
    intent = dict(intent)
    meta = dict(intent.get("meta") or {})
    meta.setdefault("strategy_requested_qty", int(strategy_requested_qty))
    meta.setdefault("strategy_requested_notional_usd", float(strategy_requested_qty) * float(price))
    meta["execution_final_qty"] = int(final_qty)
    meta["execution_final_notional_usd"] = float(final_qty) * float(price)
    meta["execution_qty_changed"] = bool(int(final_qty) != int(strategy_requested_qty))
    if meta["execution_qty_changed"]:
        if meta.get("broker_cash_resized"):
            meta["execution_qty_change_reason"] = "BROKER_ORDERABLE_CASH_RESIZE"
        elif meta.get("sell_qty_clamped"):
            meta["execution_qty_change_reason"] = "BROKER_ORDERABLE_QTY_CLAMP"
        else:
            meta["execution_qty_change_reason"] = "ROUTER_EXECUTION_RESIZE"
    else:
        meta["execution_qty_change_reason"] = "UNCHANGED"
    intent["meta"] = meta
    return intent


def resolve_entry_metadata_contract_reason(intent: dict, *, required: bool = False) -> str | None:
    """Validate classification metadata without treating explicit OTHER as missing."""
    from trader.us.entry_exit_contract import validate_us_new_buy_management_contract
    management_conflict = validate_us_new_buy_management_contract(intent)
    if management_conflict:
        return management_conflict
    meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
    candidate_fields = ("theme_cluster", "classification_source", "position_state", "position_action")
    if not required and not any(
        intent.get(key) not in (None, "") or meta.get(key) not in (None, "")
        for key in candidate_fields
    ):
        # Legacy/manual router callers do not carry a Final30 classification
        # contract. PB1 candidates always do and are validated identically in
        # preflight and router.
        return None
    invariant_fields = (
        "source_tags", "sector", "industry", "theme_cluster", "classification_source",
        "trend_score", "score_final", "rank_final30", "market_state", "market_regime",
        "position_state", "position_action",
    )
    if any(
        intent.get(key) is not None
        and meta.get(key) is not None
        and intent.get(key) != meta.get(key)
        for key in invariant_fields
    ):
        return "ENTRY_METADATA_INVARIANT_FAIL"
    required = ("theme_cluster", "position_state", "position_action")
    if any(intent.get(key) in (None, "") and meta.get(key) in (None, "") for key in required):
        return "classification_metadata_missing"
    top_cluster = str(intent.get("theme_cluster") or "").strip().upper()
    meta_cluster = str(meta.get("theme_cluster") or "").strip().upper()
    if top_cluster == "OTHER" and meta_cluster == "OTHER":
        top_source = str(intent.get("classification_source") or "").strip()
        meta_source = str(meta.get("classification_source") or "").strip()
        if not top_source or not meta_source:
            return "classification_metadata_missing"
    return None


def normalize_canonical_risk_snapshot(projected_state: dict, *, allowed_symbols=None, current_position_symbols=None) -> dict:
    """Return the complete, deterministic schema used for preflight/router comparison."""
    now = projected_state.get("now")
    return {
        "available_cash_usd": float(projected_state.get("available_cash_usd") or 0.0),
        "daily_notional_usd": float(projected_state.get("daily_notional_usd") or 0.0),
        "position_count": int(projected_state.get("position_count") or 0),
        "portfolio_equity_usd": float(projected_state.get("portfolio_usd") or 0.0),
        "order_keys": sorted(projected_state.get("order_keys") or []),
        "cluster_exposure": dict(sorted((projected_state.get("cluster_exposure") or {}).items())),
        "cluster_caps_usd": dict(sorted((projected_state.get("cluster_caps_usd") or {}).items())),
        "default_cluster_cap_usd": projected_state.get("default_cluster_cap_usd"),
        "ai_combined_cap_usd": projected_state.get("ai_combined_cap_usd"),
        "now": now.isoformat() if hasattr(now, "isoformat") else str(now or ""),
        "allowed_symbols": sorted(allowed_symbols or []),
        "current_position_symbols": sorted(current_position_symbols or []),
    }


def canonical_risk_snapshot_changed_fields(preflight_state: dict, router_state: dict) -> list[str]:
    """Return every canonical input whose normalized value changed."""
    return sorted(
        key
        for key in set(preflight_state) | set(router_state)
        if preflight_state.get(key) != router_state.get(key)
    )


class _StatusCompat(str):
    def __new__(cls, value: str, *aliases: str):
        obj = str.__new__(cls, value)
        obj.aliases = set(aliases)
        return obj
    def __eq__(self, other):
        return str.__eq__(self, other) or str(other) in self.aliases
    __hash__ = str.__hash__

# in-process 중복 키 (DB fallback 없을 때도 동일 process 내 중복 차단)
_SENT_ORDER_KEYS: set[str] = set()
_BLOCKED_INTENT_KEYS: set[tuple[str, str, str]] = set()
_CASH_EXHAUSTED_TICKS: set[str] = set()
_CASH_UNAVAILABLE_TICKS: set[str] = set()


@dataclass(frozen=True)
class OrderPreflightDecision:
    allowed: bool
    reason: str = ""
    scope: str = "CANDIDATE"
    resized_intent: dict | None = None


class BuyPreflightSession:
    """Stateful but side-effect-free projected-account preflight session."""
    def __init__(self, *, target: int, projected_state: dict, allowed_symbols=None, current_positions=None,
                 available_new_symbol_slots=None, max_new_symbol_buys=None, max_add_to_existing_buys=None):
        self.target = max(0, target)
        self.state = projected_state
        self.allowed_symbols = allowed_symbols
        self.current_positions = current_positions or []
        self.available_new_symbol_slots = available_new_symbol_slots
        self.max_new_symbol_buys = max_new_symbol_buys
        self.max_add_to_existing_buys = max_add_to_existing_buys
        self.accepted: list[dict] = []
        self.accepted_states: dict[str, dict] = {}
        self.rejected: list[dict] = []
        self.attempted = self.new_accepted = self.add_accepted = 0
        self.global_stop_reason = self.system_invariant_failure = ""

    def consider(self, intent: dict) -> OrderPreflightDecision:
        if len(self.accepted) >= self.target or self.global_stop_reason:
            return OrderPreflightDecision(False, "preflight_target_reached", "GLOBAL")
        self.attempted += 1
        action = intent.get("position_action") or (intent.get("meta") or {}).get("position_action")
        is_add = action == "ADD_TO_EXISTING_BUY"
        if is_add and self.max_add_to_existing_buys is not None and self.add_accepted >= self.max_add_to_existing_buys:
            decision = OrderPreflightDecision(False, "max_add_buys_per_tick", "CANDIDATE")
        elif not is_add and (
            (self.available_new_symbol_slots is not None and self.new_accepted >= self.available_new_symbol_slots)
            or (self.max_new_symbol_buys is not None and self.new_accepted >= self.max_new_symbol_buys)
        ):
            decision = OrderPreflightDecision(False, "max_positions_reached_new_symbol", "CANDIDATE")
        else:
            decision = preflight_buy_order(intent, self.state, self.allowed_symbols, self.current_positions)
        if not decision.allowed:
            self.rejected.append({"symbol": intent.get("symbol"), "reason": decision.reason, "scope": decision.scope, "block_stage": "order_preflight"})
            if decision.scope in {"GLOBAL", "SYSTEM"} and decision.reason != "preflight_target_reached":
                self.global_stop_reason = decision.reason
                if decision.scope == "SYSTEM":
                    self.system_invariant_failure = decision.reason
            return decision
        accepted = decision.resized_intent or intent
        identity = str(accepted.get("client_order_key") or accepted.get("order_key") or accepted.get("symbol") or len(self.accepted))
        current_symbols = {str(item.get("symbol") or item.get("code") or "").upper().strip() for item in self.current_positions if isinstance(item, dict)}
        self.accepted_states[identity] = normalize_canonical_risk_snapshot(
            self.state, allowed_symbols=self.allowed_symbols, current_position_symbols=current_symbols,
        )
        self.accepted.append(accepted)
        self.add_accepted += int(is_add)
        self.new_accepted += int(not is_add)
        notional = float(accepted.get("notional_usd") or 0.0)
        self.state["available_cash_usd"] -= notional
        self.state["daily_notional_usd"] += notional
        symbol = str(accepted.get("symbol") or "").upper().strip()
        if not is_add:
            self.state["position_count"] += 1
        key = accepted.get("client_order_key") or accepted.get("order_key")
        if key: self.state.setdefault("order_keys", set()).add(key)
        values = self.state.setdefault("symbol_market_value", {})
        values[symbol] = float(values.get(symbol) or 0) + notional
        cluster = str(accepted.get("theme_cluster") or (accepted.get("meta") or {}).get("theme_cluster") or "UNCLASSIFIED")
        exposures = self.state.setdefault("cluster_exposure", {})
        exposures[cluster] = float(exposures.get(cluster) or 0) + notional
        return decision

    def diagnostics(self) -> dict:
        return {"global_stop_reason": self.global_stop_reason, "system_invariant_failure": self.system_invariant_failure,
                "attempted": self.attempted, "accepted": len(self.accepted), "rejected": len(self.rejected),
                "candidate_pool_exhausted": not self.global_stop_reason and len(self.accepted) < self.target,
                "accepted_states": dict(self.accepted_states)}


_GLOBAL_PREFLIGHT_REASONS = {
    "after_entry_cutoff", "outside_session_window", "prep_contract_not_ok",
    "balance_unavailable", "cash_unavailable", "kis_order_allowed_false",
    "us_agent_not_enabled", "trading_region_not_us", "kis_env_not_practice",
    "strategy_env_not_practice",
}


def _risk_reason(exc: Exception) -> str:
    text = str(exc)
    if "reason=" in text:
        return text.split("reason=", 1)[1].split()[0]
    if "[US_DUPLICATE][BLOCK]" in text:
        return "duplicate_client_order_key"
    return text


def canonical_order_risk_check(intent: dict, projected_state: dict, *, allowed_symbols=None, current_position_symbols=None) -> None:
    """The single side-effect-free risk check shared by preflight and router."""
    if str(intent.get("side") or "BUY").upper() == "BUY":
        metadata_reason = resolve_entry_metadata_contract_reason(intent)
        if metadata_reason:
            raise RiskGateBlocked(f"[US_RISK][BLOCK] symbol={intent.get('symbol')} reason={metadata_reason}")
    symbol = str(intent.get("symbol") or "").upper().strip()
    position_action = intent.get("position_action") or (intent.get("meta") or {}).get("position_action") or ""
    cluster = str(intent.get("theme_cluster") or (intent.get("meta") or {}).get("theme_cluster") or "")
    cluster_caps = projected_state.get("cluster_caps_usd") or {}
    cap = cluster_caps.get(cluster, projected_state.get("default_cluster_cap_usd"))
    if cap is not None:
        current_cluster = float((projected_state.get("cluster_exposure") or {}).get(cluster) or 0.0)
        if current_cluster + float(intent.get("notional_usd") or 0.0) > float(cap):
            raise RiskGateBlocked(f"[US_RISK][BLOCK] symbol={symbol} reason=projected_cluster_cap_exceeded")
    ai_cap = projected_state.get("ai_combined_cap_usd")
    if ai_cap is not None and cluster in AI_TECH_COMBINED_CLUSTERS:
        ai_exposure = sum(float((projected_state.get("cluster_exposure") or {}).get(name) or 0.0) for name in AI_TECH_COMBINED_CLUSTERS)
        if ai_exposure + float(intent.get("notional_usd") or 0.0) > float(ai_cap):
            raise RiskGateBlocked(f"[US_RISK][BLOCK] symbol={symbol} reason=projected_ai_tech_combined_cap_exceeded")
    assert_order_allowed(
        intent,
        current_daily_notional_usd=float(projected_state.get("daily_notional_usd") or 0),
        current_filled_notional=float(projected_state.get("filled_notional_usd") or 0.0),
        current_acknowledged_notional=float(projected_state.get("acknowledged_notional_usd") or 0.0),
        current_pending_notional=float(projected_state.get("pending_notional_usd") or 0.0),
        current_reserved_notional=float(projected_state.get("reserved_notional_usd") or 0.0),
        current_risk_total_notional=float(projected_state.get("risk_total_notional_usd") or projected_state.get("daily_notional_usd") or 0.0),
        current_position_count=int(projected_state.get("position_count") or 0),
        total_portfolio_usd=float(projected_state.get("portfolio_usd") or 0),
        available_cash_usd=float(projected_state.get("available_cash_usd") or 0),
        existing_order_keys=set(projected_state.get("order_keys") or set()),
        now=projected_state.get("now"),
        allowed_symbols=allowed_symbols,
        current_position_symbols=current_position_symbols,
        trade_date=intent.get("trade_date"),
        is_existing_position_buy=position_action == "ADD_TO_EXISTING_BUY" or symbol in set(current_position_symbols or set()),
    )


def preflight_buy_order(intent: dict, projected_state: dict, allowed_symbols=None, current_positions=None) -> OrderPreflightDecision:
    """Run canonical BUY risk checks without persistence or broker submission."""
    if str(intent.get("side") or "BUY").upper() != "BUY":
        return OrderPreflightDecision(True, resized_intent=dict(intent))
    if projected_state.get("available_cash_usd") is None:
        return OrderPreflightDecision(False, "cash_unavailable", "GLOBAL")
    if float(projected_state.get("portfolio_usd") or 0.0) <= 0 and (
        projected_state.get("default_cluster_cap_usd") is not None or projected_state.get("ai_combined_cap_usd") is not None
    ):
        return OrderPreflightDecision(False, "portfolio_equity_unavailable", "SYSTEM")
    metadata_reason = resolve_entry_metadata_contract_reason(intent, required=True)
    if metadata_reason:
        scope = "SYSTEM" if metadata_reason == "ENTRY_METADATA_INVARIANT_FAIL" else "CANDIDATE"
        return OrderPreflightDecision(False, metadata_reason, scope)
    current_symbols = {
        str(item.get("symbol") or item.get("code") or item).upper().strip()
        for item in current_positions or []
    }
    try:
        canonical_order_risk_check(intent, projected_state, allowed_symbols=allowed_symbols, current_position_symbols=current_symbols)
    except RiskGateBlocked as exc:
        reason = _risk_reason(exc)
        if reason == "daily_notional_exceeded" and float(projected_state.get("daily_notional_usd") or 0) >= float(os.getenv("US_MAX_DAILY_NOTIONAL_USD", "500")):
            return OrderPreflightDecision(False, reason, "GLOBAL")
        if reason in {"cash_below_buffer", "us_capital_budget_exceeded"}:
            buffer = float(os.getenv("US_MIN_CASH_BUFFER_USD", "50"))
            if float(projected_state.get("available_cash_usd") or 0) <= buffer:
                return OrderPreflightDecision(False, reason, "GLOBAL")
        return OrderPreflightDecision(False, reason, "GLOBAL" if reason in _GLOBAL_PREFLIGHT_REASONS else "CANDIDATE")
    except Exception as exc:
        logger.exception("[US_ENTRY][PREFLIGHT_SYSTEM_ERROR] symbol=%s", intent.get("symbol"))
        return OrderPreflightDecision(False, f"preflight_system_error:{type(exc).__name__}", "SYSTEM")
    return OrderPreflightDecision(True, resized_intent=dict(intent))


def select_preflight_buy_candidates(
    intents: list[dict],
    *,
    target_accept_count: int,
    projected_state: dict,
    allowed_symbols=None,
    current_positions=None,
    available_new_symbol_slots: int | None = None,
    max_new_symbol_buys: int | None = None,
    max_add_to_existing_buys: int | None = None,
) -> tuple[list[dict], list[dict], dict]:
    """Fill final BUY slots using cumulative, side-effect-free risk checks."""
    session = BuyPreflightSession(target=target_accept_count, projected_state=projected_state,
        allowed_symbols=allowed_symbols, current_positions=current_positions,
        available_new_symbol_slots=available_new_symbol_slots, max_new_symbol_buys=max_new_symbol_buys,
        max_add_to_existing_buys=max_add_to_existing_buys)
    for intent in intents or []:
        if len(session.accepted) >= max(0, target_accept_count) or session.global_stop_reason:
            break
        session.consider(intent)
    diagnostics = session.diagnostics()
    return ([] if diagnostics["system_invariant_failure"] else session.accepted), session.rejected, diagnostics


def _kis_env() -> str:
    return (os.getenv("KIS_ENV") or "practice").strip().lower() or "practice"


def _tp_decision_fresh_for_native_http(
    intent: dict, *, now_utc=None, max_age_sec: float = 90.0,
) -> tuple[bool, str]:
    """Do not POST a queued old TP based on a prior Tick's executable price.

    An expired decision is a *pre-HTTP abort*, not KIS terminal evidence.
    Only actual US_PC_* stage intents are gated. Stop, re-evaluate price/TP
    threshold and broker orderable shares at a later fresh Tick; never cancel
    or replace a KIS OPEN/unknown order on the strength of a timestamp alone.
    """
    from datetime import datetime as _dt, timezone as _tz
    side = str(intent.get("side") or "").upper()
    meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
    stage = str(meta.get("profit_capture_stage") or "").lower()
    key = str(intent.get("client_order_key") or intent.get("order_key") or "")
    if side != "SELL" or stage not in {"tp1", "tp2", "tp3"} or not key.startswith("US_PC_"):
        return True, "NOT_NATIVE_PROFIT_CAPTURE_TP"
    raw = str(meta.get("last_profit_capture_at") or "")
    try:
        decision_at = _dt.fromisoformat(raw.replace("Z", "+00:00"))
        check_at = now_utc or _dt.now(_tz.utc)
        if decision_at.tzinfo is None or check_at.tzinfo is None:
            return False, "US_TP_DECISION_TIME_UNVERIFIED"
        limit = float(max_age_sec)
        if not 5.0 <= limit <= 90.0:
            return False, "US_TP_DECISION_AGE_CONFIG_INVALID"
        age = (check_at - decision_at).total_seconds()
        if not (0 <= age <= limit):
            return False, "US_TP_DECISION_EXPIRED_BEFORE_HTTP"
    except (ValueError, TypeError, OverflowError):
        return False, "US_TP_DECISION_TIME_UNVERIFIED"
    return True, "US_TP_DECISION_FRESH"


_TP_QUOTE_CHECK_PHASES = frozenset({
    "FIRST_READ", "CREATED_AUTHORITY", "AFTER_SUBMIT", "LATE_READ_BEFORE",
    "LATE_READ_RETURNED", "AFTER_LATE_AUTHORITY", "AFTER_SINGLE_REFRESH", "WIRE",
})


def _native_practice_tp_scope(client, *, account_env: str) -> bool:
    """Identify the same native practice boundary independent of quote budget."""
    return (
        os.getenv("KIS_ENV") == "practice"
        and account_env == "practice"
        and isinstance(client, NativeKisUSClient)
        and getattr(client, "_env", None) == "practice"
    )


def _practice_tp_live_grace(client, *, account_env: str) -> bool:
    """Temporary native KIS practice grace; set the flag to 0 to restore 5s."""
    return (
        os.getenv("US_PRACTICE_TP_LIVE_QUOTE_GRACE", "1") == "1"
        and _native_practice_tp_scope(client, account_env=account_env)
    )


def _tp_live_quote_threshold_proven(
    intent: dict, quote: dict, *, now_epoch: float, diagnostic_phase: str | None = None,
    practice_live_grace: bool = False,
    practice_quote_evidence: bool = False,
) -> tuple[bool, str]:
    """Fail closed unless a recent KIS quote still satisfies the frozen TP threshold."""
    from decimal import Decimal, InvalidOperation
    meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
    if not isinstance(quote, dict) or quote.get("_quote_quality") not in {"FRESH", "FRESH_CACHE"}:
        return False, "US_TP_LIVE_QUOTE_UNVERIFIED"
    if quote.get("_quote_source") not in {"KIS_LIVE", "KIS_CACHE"}:
        return False, "US_TP_LIVE_QUOTE_SOURCE_UNVERIFIED"
    try:
        age = now_epoch - float(quote["_quote_asof_epoch"])
        max_age = 8 if (
            practice_live_grace is True and quote["_quote_source"] == "KIS_LIVE"
            and quote["_quote_quality"] == "FRESH"
        ) else 5
        if not (0 <= age <= max_age):
            if diagnostic_phase in _TP_QUOTE_CHECK_PHASES:
                try:
                    clock_class = (
                        "NONFINITE" if not math.isfinite(age)
                        else "QUOTE_AHEAD_OF_CLOCK" if age < 0 else "OLDER_THAN_BUDGET"
                    )
                    attempt_id = intent.get("submit_attempt_id")
                    attempt_ref = (
                        hashlib.sha256(("us-tp-expiry:" + attempt_id).encode()).hexdigest()[:24]
                        if isinstance(attempt_id, str) and 0 < len(attempt_id) <= 128
                        else "UNAVAILABLE"
                    )
                    if practice_live_grace is True or practice_quote_evidence is True:
                        logger.info(
                            "[US_TP_QUOTE_EXPIRY] phase=%s clock_class=%s attempt_ref=%s "
                            "quote_age_ms=%s budget_ms=%s quote_source=%s",
                            diagnostic_phase, clock_class, attempt_ref,
                            age * 1000 if math.isfinite(age) and abs(age) <= 86400 else None,
                            max_age * 1000, quote["_quote_source"],
                        )
                    else:
                        logger.info(
                            "[US_TP_QUOTE_EXPIRY] phase=%s clock_class=%s attempt_ref=%s",
                            diagnostic_phase, clock_class, attempt_ref,
                        )
                except Exception:
                    pass  # Diagnostics cannot affect the pre-HTTP decision.
            return False, "US_TP_LIVE_QUOTE_EXPIRED"
        output = quote["output"]
        if not isinstance(output, dict):
            return False, "US_TP_LIVE_QUOTE_INVALID"
        last = Decimal(str(output["last"]))
        avg = Decimal(str(meta["broker_avg_price"]))
        threshold = Decimal(str(meta["tp_threshold_fraction"]))
        limit = Decimal(str(intent["limit_price"]))
        if not all(v.is_finite() for v in (last, avg, threshold, limit)):
            return False, "US_TP_LIVE_QUOTE_INVALID"
        if min(last, avg, limit) <= 0 or not (Decimal("0") < threshold < Decimal("1")):
            return False, "US_TP_LIVE_QUOTE_INVALID"
        if (last / avg - 1) < threshold or (limit / avg - 1) < threshold:
            return False, "US_TP_LIVE_THRESHOLD_LOST"
    except (KeyError, TypeError, ValueError, InvalidOperation, ZeroDivisionError, OverflowError):
        return False, "US_TP_LIVE_QUOTE_INVALID"
    return True, "US_TP_LIVE_THRESHOLD_CONFIRMED"


def _observe_late_tp_step(intent, stage, operation):
    from trader.us.execution.late_span_buffer import observe
    return observe(
        intent.get("submit_attempt_id"), stage, operation,
        env=os.getenv("KIS_ENV"), enabled=os.getenv("US_TP_LATE_SPANS") == "1",
    )


def _refresh_expired_submitted_tp_quote_once(
    intent: dict, prior_quote: dict, *, symbol: str, exchange: str,
    quote_reader, verify_current_authority, practice_live_grace: bool = False,
    practice_quote_evidence: bool = False,
) -> dict:
    """Bounded *read-only* late TP repricing after a slow SUBMITTED DB transition.

    The first quote was verified before SUBMITTED. If it expired solely from
    subsequent durable work, request at most ONE more KIS GET, then prove the
    unchanged TP threshold and all post-read broker/Stage4/claim authorities
    afresh. Fail closed on source, price, reader, or authority uncertainty.
    Neither a stale price nor an expired claim can ever authorize KIS POST.
    """
    from trader.us.execution.kis_us_client import KisUSPreSubmitError
    ok, reason = _tp_live_quote_threshold_proven(
        intent, prior_quote, now_epoch=time.time(), diagnostic_phase="LATE_READ_BEFORE",
        practice_live_grace=practice_live_grace,
        practice_quote_evidence=practice_quote_evidence,
    )
    if ok:
        return prior_quote
    if reason != "US_TP_LIVE_QUOTE_EXPIRED":
        raise KisUSPreSubmitError(reason)
    if not callable(quote_reader) or not callable(verify_current_authority):
        raise KisUSPreSubmitError("US_TP_LIVE_QUOTE_UNVERIFIED")
    try:
        refreshed = _observe_late_tp_step(
            intent, "QUOTE_GET", lambda: quote_reader(symbol, exchange),
        )
    except Exception as exc:
        raise KisUSPreSubmitError("US_TP_LIVE_QUOTE_UNVERIFIED") from exc
    fresh_ok, fresh_reason = _tp_live_quote_threshold_proven(
        intent, refreshed, now_epoch=time.time(), diagnostic_phase="LATE_READ_RETURNED",
        practice_live_grace=practice_live_grace,
        practice_quote_evidence=practice_quote_evidence,
    )
    if not fresh_ok:
        raise KisUSPreSubmitError(fresh_reason)
    # GET can consume account-wide limiter time, so previous Stage4 and
    # SUBMITTED claim checks are no longer authoritative. The caller MUST
    # revalidate *all* required permissions after the successful quote GET.
    _observe_late_tp_step(intent, "AUTH_RECHECK", verify_current_authority)
    final_ok, final_reason = _tp_live_quote_threshold_proven(
        intent, refreshed, now_epoch=time.time(), diagnostic_phase="AFTER_LATE_AUTHORITY",
        practice_live_grace=practice_live_grace,
        practice_quote_evidence=practice_quote_evidence,
    )
    if not final_ok:
        raise KisUSPreSubmitError(final_reason)
    return refreshed


def _read_tp_created_refresh_quote(client, symbol, exchange):
    """Use the existing single refresh; refuse cache older than the TP fence."""
    if isinstance(client, NativeKisUSClient):
        return client.get_us_price(
            symbol, exchange, max_quote_age_sec=5.0, max_fetch_attempts=1,
        )
    return client.get_us_price(symbol, exchange)


def _verify_tp_quote_before_submit_with_one_refresh(
    original_quote: dict, *, verify_created_authority, read_new_quote,
) -> tuple[dict, bool]:
    """One bounded GET if authoritative CREATED checks themselves age a quote.

    The first verification rechecks Stage4, reservation, exact TP stage and
    Tick permissions as normal. Only the *exact* expired-quote reason may
    trigger one GET and a complete re-run of those same CREATED checks.
    Never upgrade unrelated authority errors or silently retry broker POST.
    """
    from trader.us.execution.kis_us_client import KisUSPreSubmitError
    if not callable(verify_created_authority):
        raise KisUSPreSubmitError("US_TP_STAGE_CLAIM_FENCED_AFTER_QUOTE")
    try:
        verify_created_authority(original_quote)
        return original_quote, False
    except KisUSPreSubmitError as exc:
        if str(exc) != "US_TP_LIVE_QUOTE_EXPIRED":
            raise
    if not callable(read_new_quote):
        raise KisUSPreSubmitError("US_TP_LIVE_QUOTE_UNVERIFIED")
    try:
        refreshed = read_new_quote()
    except Exception as exc:
        raise KisUSPreSubmitError("US_TP_LIVE_QUOTE_UNVERIFIED") from exc
    # Any KIS-source/staleness/TP threshold regression is checked again by
    # exactly the same complete CREATED authority gate; no retry loop.
    verify_created_authority(refreshed)
    return refreshed, True


def _assert_tp_post_quote_submit_authority(
    intent: dict, quote: dict, *, account_env: str, context: Any,
    account_authority: Any, attempt_id: str, client_order_key: str,
    strategy_owner: str, symbol: str, side: str, qty: int,
    max_decision_age_sec: float,
    worker_health_reader: Any = None,
    practice_live_grace: bool = False,
    practice_quote_evidence: bool = False,
) -> None:
    """Recheck TP authorization *after* potentially slow quote GET.

    The native KIS callback runs after its own rate-limit wait and immediately
    before requests.post. No additional KIS GET or durable state transition is
    permitted after these checks. All failures are proven PRE-HTTP aborts.
    """
    from trader.us.execution.kis_us_client import KisUSPreSubmitError

    def _check_stage4() -> None:
        if os.getenv("US_RECONCILE_WORKER_MODE", "LEGACY") != "WORKER":
            return
        try:
            reader = worker_health_reader
            if reader is None:
                from trader.us.execution.authoritative_reconcile_worker import read_worker_health
                reader = read_worker_health
            proof = reader(env=account_env)
            if (proof.get("reconcile_status") not in {"OK", "WARN"}
                    or proof.get("replay_status") not in {
                        "OK", "RECOVERED", "NO_ACTIVE_CLAIMS",
                        "WARN", "PARTIAL", "UNRESOLVED",
                    }):
                raise RuntimeError("US_STAGE4_RECONCILE_NOT_VERIFIED")
        except Exception as exc:
            logger.warning(
                "[US_STAGE4][PRE_HTTP_FENCE] phase=CREATED_TP "
                "symbol=%s reason_code=%s action=NO_KIS_POST",
                symbol, safe_stage4_pre_http_failure_cause(exc),
            )
            raise KisUSPreSubmitError(
                "US_STAGE4_WRITER_FENCED_BEFORE_HTTP"
            ) from exc

    # The earlier authorizations occurred before the TP quote GET and may
    # have expired during a slow KIS response.
    _check_stage4()
    if os.getenv("US_ACCOUNT_RESERVATION_MODE", "OFF") == "ENFORCE":
        try:
            if account_authority is None:
                raise RuntimeError("RESERVATION_AUTHORITY_MISSING")
            account_authority.assert_reserved_submit_authority(
                attempt_id=attempt_id, client_order_key=client_order_key,
                strategy_owner=strategy_owner, symbol=symbol,
                side=side, qty=qty,
            )
        except Exception as exc:
            raise KisUSPreSubmitError(
                "US_ACCOUNT_RESERVATION_FENCED_BEFORE_HTTP"
            ) from exc
        # Even the reservation DB read can consume the remaining 30s READY
        # window. Recheck after that read, not just before it.
        _check_stage4()
    if context is not None and not context.broker_submit_allowed():
        raise KisUSPreSubmitError("US_TICK_AUTHORITY_EXPIRED_BEFORE_HTTP")
    # The KIS quote GET may overlap a late correction to a previous TP fill.
    # Re-read the exact stage and claim *after* that I/O, not merely before
    # it. A superseded fill makes the claim UNCERTAIN and fences this POST.
    meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
    if side == "SELL" and meta.get("tp_pending_deferred_to_claim") is True:
        try:
            from trader.us.db.repos import verify_us_tp_claim_stage_at_http_boundary
            from trader.us.profit_capture import tp_stage_lifecycle_from_order_proof
            cycle = tp_stage_lifecycle_from_order_proof(
                str(intent.get("position_lifecycle_id") or meta.get("position_lifecycle_id") or ""),
                meta, client_order_key=client_order_key,
            )
            if not verify_us_tp_claim_stage_at_http_boundary(
                trade_date=str(intent.get("trade_date") or ""), symbol=symbol,
                stage=str(meta.get("profit_capture_stage") or ""),
                position_lifecycle_id=cycle, client_order_key=client_order_key,
                attempt_id=attempt_id, action_key=str(meta.get("execution_action_key") or ""),
            ):
                raise RuntimeError("TP_STAGE_OR_CLAIM_CHANGED_DURING_QUOTE")
        except Exception as exc:
            raise KisUSPreSubmitError("US_TP_STAGE_CLAIM_FENCED_AFTER_QUOTE") from exc
        _check_stage4()
        if context is not None and not context.broker_submit_allowed():
            raise KisUSPreSubmitError("US_TICK_AUTHORITY_EXPIRED_BEFORE_HTTP")
    decision_ok, decision_reason = _tp_decision_fresh_for_native_http(
        intent, max_age_sec=max_decision_age_sec,
    )
    if not decision_ok:
        raise KisUSPreSubmitError(decision_reason)
    # The original quote must remain inside its source-specific budget at HTTP;
    # no re-query here, because that could stale the Stage4 authorization.
    quote_ok, quote_reason = _tp_live_quote_threshold_proven(
        intent, quote, now_epoch=time.time(), diagnostic_phase="CREATED_AUTHORITY",
        practice_live_grace=practice_live_grace,
        practice_quote_evidence=practice_quote_evidence,
    )
    if not quote_ok:
        raise KisUSPreSubmitError(quote_reason)


def _assert_native_standard_buy_protection_boundary(
    *, native_kis: bool, context: Any, side: str, strategy_owner: str,
) -> None:
    """Required scheduled coverage must still hold at native BUY HTTP.

    A successful earlier BUY evaluation is not a fresh proof after DB/lease/
    rate-limit wait. Only the existing scheduled coverage provider can grant
    this additional fence; absence/error/expiry blocks, never invents new
    authority. SELL, direct/offline calls and independent TQQQ policy are
    untouched.
    """
    if (not native_kis or side != "BUY" or strategy_owner != "US_STANDARD"
            or context is None
            or getattr(context, "require_protection_coverage", False) is not True):
        return
    from trader.us.execution.kis_us_client import KisUSPreSubmitError
    try:
        reader = getattr(context, "protection_buy_allowed", None)
        if callable(reader) and reader() is True:
            return
    except Exception as exc:
        raise KisUSPreSubmitError("US_PROTECTION_COVERAGE_FENCED_BEFORE_HTTP") from exc
    raise KisUSPreSubmitError("US_PROTECTION_COVERAGE_FENCED_BEFORE_HTTP")


def _is_cash_insufficient_reject(msg: str) -> bool:
    text = str(msg or "").lower()
    return any(token in text for token in ("주문가능금액 부족", "주문가능금액부족", "insufficient cash", "ord psbl", "cash insufficient"))


def _semantic_action_identity(intent: dict, *, account_env: str):
    from datetime import date
    import hashlib
    from trader.account_state import get_account_key
    from trader.execution_state import SemanticActionIdentity
    from trader.us.db.repos import _active_us_epoch

    meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
    lifecycle_id = (
        intent.get("position_lifecycle_id")
        or meta.get("position_lifecycle_id")
        or intent.get("position_cycle_id")
        or meta.get("position_cycle_id")
    )
    side = str(intent.get("side") or "").upper()
    owner = str(
        intent.get("strategy_owner") or meta.get("strategy_owner") or ""
    ).strip().upper()
    position_action = str(
        intent.get("position_action") or meta.get("position_action") or ""
    ).strip().upper()
    if not lifecycle_id and side == "BUY":
        if owner == "US_STANDARD" and position_action == "NEW_POSITION_BUY":
            symbol = str(intent.get("symbol") or "").strip().upper()
            if not symbol:
                raise ValueError("US_STANDARD new-position BUY requires a symbol")
            lifecycle_id = f"ENTRY:{owner}:{symbol}"
        elif owner == "US_STANDARD" and position_action == "ADD_TO_EXISTING_BUY":
            raise ValueError("US_STANDARD add BUY requires its parent position lifecycle")
        else:
            lifecycle_id = f"ENTRY:{intent.get('client_order_key') or intent.get('order_key') or ''}"
    if not lifecycle_id:
        raise ValueError("semantic action requires a position lifecycle identity")
    epoch_id = meta.get("trading_epoch_id") or intent.get("trading_epoch_id") or _active_us_epoch(required=True)
    if not epoch_id:
        raise RuntimeError("semantic action requires an active trading epoch")
    action = (
        meta.get("semantic_action")
        or intent.get("semantic_action")
        or meta.get("profit_capture_stage")
        or intent.get("profit_capture_stage")
        or intent.get("stage")
        or intent.get("reason")
        or meta.get("reason")
        or ("ENTRY" if side == "BUY" else "")
    )
    # PR243 2026-10-19 production replay: US_STANDARD's executable
    # GIVEBACK / TRAILING_STOP family was stable across ticks but the human
    # explanation contained live percentages. Using that prose as action
    # created 48 unrelated claims for only two position lifecycles, while
    # client_order_key remained stable. Preserve the numeric reason for
    # diagnostics; key the claim on the *stable* strategy family instead.
    # Explicit semantic actions / staged TP / TQQQ_INFINITE always win.
    if side == "SELL" and owner == "US_STANDARD" and not (
        meta.get("semantic_action") or intent.get("semantic_action")
        or meta.get("profit_capture_stage") or intent.get("profit_capture_stage")
        or intent.get("stage")
    ):
        stable_family = str(
            intent.get("exit_family") or meta.get("exit_family") or ""
        ).strip().upper()
        if stable_family in {"GIVEBACK", "TRAILING_STOP"}:
            action = stable_family
    if not action:
        raise ValueError("semantic action stage is required")
    try:
        trade_date = date.fromisoformat(str(intent.get("trade_date") or ""))
    except ValueError:
        trade_date = None
    account_hash = hashlib.sha256(get_account_key(env=account_env).encode("utf-8")).hexdigest()
    return SemanticActionIdentity(
        env=account_env,
        account_id=account_hash,
        market="US",
        trading_epoch_id=str(epoch_id),
        strategy_owner=owner,
        lifecycle_id=str(lifecycle_id),
        action=str(action),
        trade_date=trade_date,
        action_instance=_semantic_action_instance(intent, meta, str(action), trade_date),
    )


def _cash_tick_key(trade_date: str | None, intent: dict | None = None) -> str:
    meta = (intent or {}).get("meta") if isinstance(intent, dict) else {}
    meta = meta if isinstance(meta, dict) else {}
    session = str((intent or {}).get("session") or meta.get("session") or os.getenv("PB1_SESSION") or os.getenv("WSL_RUN_SESSION") or "unknown")
    run_id = str((intent or {}).get("run_id") or meta.get("run_id") or os.getenv("US_RUN_ID") or os.getenv("GITHUB_RUN_ID") or "local")
    tick = str((intent or {}).get("tick_id") or (intent or {}).get("tick_seq") or meta.get("tick_id") or meta.get("tick_seq") or os.getenv("US_TICK_ID") or os.getenv("US_TICK_SEQ") or "unknown")
    return "|".join([str(trade_date or "unknown"), session, run_id, tick])


def _client_method(kis_client: Any, name: str) -> Any | None:
    import inspect
    try:
        inspect.getattr_static(kis_client, name)
    except AttributeError:
        return None
    method = getattr(kis_client, name, None)
    return method if callable(method) else None


def _parse_orderable_cash_output(output: dict, *, symbol: str = "", account_env: str = "") -> float | None:
    keys = (
        "ord_psbl_frcr_amt", "frcr_ord_psbl_amt1", "frcr_ord_psbl_amt",
        "ord_psbl_cash", "ovrs_ord_psbl_amt", "orderable_cash", "cash",
        "psbl_amt", "buy_ord_psbl_amt", "max_buy_amt",
    )
    if not isinstance(output, dict):
        logger.warning("[US_ORDER][BROKER_CASH_PARSE_WARN] env=%s symbol=%s reason=output_not_dict", account_env, symbol)
        return None
    for key in keys:
        val = output.get(key)
        if val not in (None, ""):
            try:
                return float(str(val).replace(",", ""))
            except (TypeError, ValueError):
                logger.warning("[US_ORDER][BROKER_CASH_PARSE_WARN] env=%s symbol=%s key=%s value=%s reason=not_numeric", account_env, symbol, key, val)
                return None
    logger.warning("[US_ORDER][BROKER_CASH_PARSE_WARN] env=%s symbol=%s keys=%s reason=orderable_cash_key_missing", account_env, symbol, sorted(output.keys()))
    return None


def _has_broker_orderable_cash_method(kis_client: Any) -> bool:
    return _client_method(kis_client, "get_orderable_cash") is not None or _client_method(kis_client, "get_us_orderable_cash") is not None


def _get_broker_orderable_cash(kis_client: Any, symbol: str, exchange: str, price: float, account_env: str = "", context: Any | None = None) -> float | None:
    cache_key = (str(symbol).upper(), str(exchange).upper(), round(float(price), 6), "BUY")
    if context is not None:
        context.count("psamount_logical_calls")
        if cache_key in context.psamount_cache:
            context.count("psamount_cache_hits")
            return context.psamount_cache[cache_key]
    started = time.monotonic()
    method = _client_method(kis_client, "get_orderable_cash")
    if method is not None:
        try:
            if context is not None:
                context.count("psamount_http_calls")
            value = float(method(symbol=symbol, exchange=exchange, price=price) or 0.0)
            if context is not None:
                context.psamount_cache[cache_key] = value
                context.metrics["psamount_ms"] = float(context.metrics.get("psamount_ms", 0.0)) + (time.monotonic() - started) * 1000.0
            return value
        except (TypeError, ValueError) as exc:
            logger.warning("[US_ORDER][BROKER_CASH_PARSE_WARN] env=%s symbol=%s reason=data_provider_value_invalid err=%s", account_env, symbol, exc)
            return None
    method = _client_method(kis_client, "get_us_orderable_cash")
    if method is not None:
        if context is not None:
            context.count("psamount_http_calls")
        raw = method(symbol=symbol, exchange=exchange, price=price)
        output = raw.get("output", raw) if isinstance(raw, dict) else {}
        value = _parse_orderable_cash_output(output, symbol=symbol, account_env=account_env)
        if context is not None:
            context.psamount_cache[cache_key] = value
            context.metrics["psamount_ms"] = float(context.metrics.get("psamount_ms", 0.0)) + (time.monotonic() - started) * 1000.0
        return value
    logger.warning("[US_ORDER][BROKER_CASH_PARSE_WARN] env=%s symbol=%s reason=orderable_cash_method_missing", account_env, symbol)
    return None


def _get_broker_position(kis_client: Any, symbol: str, context: Any | None = None) -> dict | None:
    # The first SELL in a tick performs the required fresh broker balance read.
    # Remaining SELLs reuse that same immutable pre-routing snapshot, avoiding
    # N symbols x NASD/NYSE/AMEX sequential balance sweeps while preserving the
    # fresh pre-submit broker-truth contract.
    bal = getattr(context, "sell_balance_snapshot", None) if context is not None else None
    if not isinstance(bal, dict):
        method = _client_method(kis_client, "get_balance")
        if method is not None:
            bal = method(force_refresh=True)
        else:
            raw_method = _client_method(kis_client, "get_us_balance")
            if raw_method is None:
                return None
            from trader.us.data_provider import normalize_us_balance
            bal = normalize_us_balance(raw_method(force_refresh=True))
        if context is not None and isinstance(bal, dict):
            context.sell_balance_snapshot = bal
            if hasattr(context, "count"):
                context.count("sell_balance_fresh_snapshots")
    for pos in bal.get("positions", []) if isinstance(bal, dict) else []:
        if str(pos.get("symbol") or "").upper().strip() == str(symbol or "").upper().strip():
            return pos
    return {}


def _capture_native_buy_baseline(intent: dict, kis_client: Any, context: Any) -> None:
    """Capture an authoritative holding quantity before persisting the BUY."""
    meta = intent["meta"]
    if (
        intent.get("strategy_owner") == "TQQQ_INFINITE"
        and intent.get("pre_order_balance_source") == "kis_balance_authoritative"
        and intent.get("pre_order_balance_asof")
    ):
        # Infinite supplies a fresh cycle-specific broker baseline.
        holding = intent["pre_order_holding_qty"]
    else:
        snapshot = getattr(context, "balance_snapshot", None) or {}
        symbol = str(intent["symbol"]).upper()
        if not (
            snapshot.get("authoritative_positions") is True
            and snapshot.get("balance_fetch_status") == "OK"
            and snapshot.get("balance_parse_status") == "OK"
            and snapshot.get("preserve_previous_positions") is False
            and symbol not in (getattr(context, "invalidated_symbols", None) or ())
        ):
            from trader.us.data_provider import normalize_us_balance

            raw = kis_client.get_us_balance(force_refresh=True)
            if not isinstance(raw, dict) or raw.get("balance_authoritative") is not True:
                raise ValueError("BUY_BROKER_BALANCE_UNVERIFIED")
            snapshot = normalize_us_balance(raw)
            if (
                snapshot.get("balance_authoritative") is not True
                or snapshot.get("balance_parse_status") != "OK"
            ):
                raise ValueError("BUY_BROKER_BALANCE_UNVERIFIED")
        positions = snapshot["positions"]
        holding = sum(int(row["qty"]) for row in positions if row["symbol"].upper() == symbol)
    if isinstance(holding, bool) or int(holding) != holding or holding < 0:
        raise ValueError("BUY_BROKER_HOLDING_QTY_INVALID")
    intent["pre_order_position_qty"] = int(holding)
    intent["pre_order_holding_qty"] = int(holding)
    intent["pre_order_position_source"] = "kis_balance_authoritative"
    meta.update(
        pre_order_position_qty=int(holding),
        pre_order_holding_qty=int(holding),
        pre_order_position_source="kis_balance_authoritative",
        was_new_position_before_order=holding == 0,
    )


def _normalize_exchange_code(exchange: str) -> str:
    ex = str(exchange or "").upper().strip()
    aliases = {
        "NAS": "NASDAQ",
        "NASD": "NASDAQ",
        "NASDAQ": "NASDAQ",
        "NYS": "NYSE",
        "NYSE": "NYSE",
        "AMS": "AMEX",
        "AMEX": "AMEX",
        "ASE": "AMEX",
    }
    return aliases.get(ex, ex)


def _lookup_nested_exchange(obj: Any) -> str:
    if not isinstance(obj, dict):
        return ""
    for key in ("exchange", "exch", "market", "ovrs_excg_cd", "tr_mket_name"):
        val = _normalize_exchange_code(obj.get(key))
        if val:
            return val
    return ""


def enrich_sell_exchange(intent: dict, kis_client: Any = None, context: Any = None) -> str:
    """Fill SELL exchange before risk gate so exit intents are not blocked."""
    symbol = str(intent.get("symbol") or "").upper().strip()
    candidates = [
        intent.get("exchange"),
        (getattr(context, "exchange_by_symbol", {}) or {}).get(symbol),
        _lookup_nested_exchange((getattr(context, "positions_by_symbol", {}) or {}).get(symbol, {})),
        _lookup_nested_exchange(intent.get("current_holding")),
        _lookup_nested_exchange(intent.get("kis_balance_position")),
        _lookup_nested_exchange(intent.get("locked_watchlist_row")),
    ]
    # Earlier candidate wins exactly as before; evaluate expensive fallbacks
    # only when all supplied/local sources are empty. The router's later,
    # separately required fresh broker holding/orderable guard is unchanged.
    for ex in candidates:
        ex = _normalize_exchange_code(ex)
        if ex:
            intent["exchange"] = ex
            return ex
    # A tick context is authoritative and deliberately prevents N balance calls
    # for N sell intents. Legacy one-off callers retain the broker fallback.
    if kis_client is not None and context is None:
        try:
            ex = _normalize_exchange_code(
                _lookup_nested_exchange(_get_broker_position(kis_client, symbol) or {})
            )
            if ex:
                intent["exchange"] = ex
                return ex
        except Exception as exc:
            logger.warning("[US_EXIT_INTENT][EXCHANGE_LOOKUP_WARN] symbol=%s err=%s", symbol, exc)
    try:
        from trader.us.symbols import resolve_order_exchange
        ex = _normalize_exchange_code(resolve_order_exchange(symbol))
        if ex:
            intent["exchange"] = ex
            return ex
    except Exception:
        pass
    logger.error("[US_EXIT_INTENT][EXCHANGE_MISSING_FATAL] symbol=%s", symbol)
    return ""


def resolve_dry_run_for_us_order() -> bool:
    """US order DRY_RUN 여부를 resolve하고 runtime guard 검증.
    
    Rules:
    - KIS_ENV=practice + DRY_RUN=0: ALLOWED (practice 주문)
    - KIS_ENV!=practice + DRY_RUN=0: FORBIDDEN (즉시 RuntimeError)
    - DRY_RUN=1: dry-run mode
    
    Returns:
        True: DRY_RUN mode
        False: Real order mode (practice orders are allowed)
        
    Raises:
        RuntimeError: KIS_ENV!=practice에서 DRY_RUN=0 시도 시
    """
    from trader.utils.env import env_bool
    
    kis_env = str(os.getenv("KIS_ENV", "")).strip().lower()
    dry_run_raw = os.getenv("DRY_RUN", "1").strip()
    
    dry_run = env_bool("DRY_RUN", default=True)
    
    logger.info(
        "[US_ORDER][DRY_RUN_RESOLVE] kis_env=%s raw=%s resolved=%d",
        kis_env, dry_run_raw, int(dry_run)
    )
    
    # Runtime safety: KIS_ENV != practice에서 DRY_RUN=0은 허용하지 않음
    if kis_env not in ("practice", "vps") and not dry_run:
        msg = (
            f"[US_ORDER][DRY_RUN_RESOLVE][FORBIDDEN] "
            f"DRY_RUN=0 is only allowed when KIS_ENV=practice, got KIS_ENV={kis_env}"
        )
        logger.error(msg)
        raise RuntimeError(msg)
    
    return dry_run



def _pending_sell_qty_for_symbol(symbol: str, trade_date: str | None) -> int:
    """Best-effort pending SELL quantity for available_to_sell sizing."""
    statuses = {"ACK", "SUBMITTED", "PENDING", "PARTIALLY_FILLED", "RECONCILE_PENDING", "ACK_DB_FAILED"}
    try:
        from trader.us.db.repos import load_us_daily_orders_for_report
        total = 0
        for row in load_us_daily_orders_for_report(trade_date or "") or []:
            if str(row.get("symbol") or "").upper().strip() != str(symbol or "").upper().strip():
                continue
            if str(row.get("side") or "").upper() != "SELL":
                continue
            if str(row.get("status") or "").upper() not in statuses:
                continue
            total += int(row.get("qty") or row.get("order_qty") or row.get("quantity") or 0)
        return max(0, total)
    except Exception as exc:
        logger.warning("[US_ORDER][PENDING_SELL_QTY][WARN] symbol=%s trade_date=%s err=%s", symbol, trade_date, exc)
        return 0


_SEMANTIC_SELL_FAMILIES = frozenset({"DEFENSE_RISK_OFF_TRIM", "DEFENSE_CRASH_TRIM",
    "CLUSTER_EXPOSURE_TRIM", "PROFIT_CAPTURE", "TREND_EXIT", "TQQQ_INFINITE_TP"})
_TRADE_DATE_REPEATABLE_SELL_ACTIONS = frozenset({
    "DEFENSE_RISK_OFF_TRIM", "DEFENSE_CRASH_TRIM",
})


def _semantic_sell_identity_stage(intent: dict, meta: dict, reason: str) -> tuple[str, str]:
    family = next((item for item in _SEMANTIC_SELL_FAMILIES if item in reason), reason)
    stage = str(
        meta.get("profit_capture_stage")
        or intent.get("profit_capture_stage")
        or meta.get("semantic_action")
        or intent.get("semantic_action")
        or ""
    ).strip().upper()
    if not stage:
        import re
        match = re.search(r"(?:^|_)(TP[1-3])(?:_|$)", reason)
        if match:
            stage = match.group(1)
    return family, stage


def _semantic_action_instance(
    intent: dict, meta: dict, action: str, trade_date: date | None,
) -> str | None:
    side = str(intent.get("side") or "").upper()
    owner = str(
        intent.get("strategy_owner") or meta.get("strategy_owner") or ""
    ).strip().upper()
    if side == "SELL" and owner == "US_STANDARD" and action.strip().upper() in {
        "PROFIT_DEFENSE_PARTIAL", "RUNNER_FINAL",
    }:
        import re
        from trader.us.entry_exit_contract import (
            US_SWING_V3_CONTRACT_VERSION, verify_us_entry_exit_contract,
        )
        # For legacy V2 positions, do not pretend the original BUY was V3.
        # A separately signed *forward-only management* authorization has
        # its own semantic action instance and source V2 SHA.
        _forward_auth = meta.get("us_v2_v3_forward_handoff")
        if _forward_auth is not None:
            from trader.us.pb1.us_forward_v3_handoff import (
                verify_forward_v3_order_authorization,
            )
            if not verify_forward_v3_order_authorization(intent, _forward_auth):
                raise ValueError("US_V3_FORWARD_SEMANTIC_AUTHORIZATION_UNVERIFIED")
            _forward_contract = _forward_auth["forward_v3_contract"]
            return "V2_FORWARD_V3:" + str(_forward_contract["sha256"])
        sha = str(meta.get("source_entry_contract_sha256") or "")
        signed = meta.get("v3_signed_entry_contract")
        if (str(meta.get("source_entry_contract_version") or "")
                != US_SWING_V3_CONTRACT_VERSION
                or not isinstance(signed, dict)
                or signed.get("version") != US_SWING_V3_CONTRACT_VERSION
                or signed.get("sha256") != sha
                or not verify_us_entry_exit_contract(signed)
                or not re.fullmatch(r"[a-f0-9]{64}", sha)):
            raise ValueError("US_V3_SEMANTIC_CONTRACT_UNVERIFIED")
        # Neither price, trade date nor quantity may create a second
        # discretionary partial/final economic action for this lifecycle.
        return sha
    if (
        side == "SELL" and owner == "US_STANDARD"
        and action.strip().upper().startswith("US_PORTFOLIO_GIVEBACK_STAGE_")
    ):
        # Unlike a once-only discretionary trim, two independently signed
        # episodes must have distinct native economic action identities.
        # PnL prose, tick timestamp, transient requested_qty never enter key.
        guard_key = str(meta.get("portfolio_guard_action_key") or "")
        episode = str(meta.get("portfolio_guard_episode_id") or "")
        policy_digest = str(meta.get("portfolio_guard_policy_digest") or "")
        cycle = str(intent.get("position_cycle_id") or meta.get("position_cycle_id") or "")
        if (
            not guard_key.startswith("US_PPG_")
            or guard_key != str(intent.get("client_order_key") or "")
            or not episode or not cycle
            or len(policy_digest) != 64
        ):
            raise ValueError("US_PORT_GUARD_NATIVE_ACTION_IDENTITY_MISSING")
        return "PORT_GUARD_ACTION:" + guard_key
    if (
        side == "SELL" and owner == "US_STANDARD"
        and action.strip().upper() == "US_LEGACY_SOFT_STOP_FIRST_PARTIAL"
    ):
        # A V2 soft-stop first trim is repeatable on a NEW trade date only.
        # Within one session changing PnL text, requested qty or tick count
        # must never create extra first-trim economic actions.
        if trade_date is None:
            raise ValueError("legacy daily soft stop requires verified trade date")
        return trade_date.isoformat()
    if side == "BUY" and owner == "TQQQ_INFINITE":
        if trade_date is None:
            raise ValueError("TQQQ Infinite BUY action requires a valid trade date")
        return trade_date.isoformat()
    position_action = str(
        intent.get("position_action") or meta.get("position_action") or ""
    ).strip().upper()
    if side == "BUY" and owner == "US_STANDARD" and (
        position_action == "NEW_POSITION_BUY"
        or action.strip().upper() == "US_STANDARD_NEW_POSITION_BUY"
    ):
        if trade_date is None:
            raise ValueError("US_STANDARD new-position BUY requires a valid trade date")
        # New claim target can differ from an authoritatively aborted earlier
        # decision. The router validates this token against immutable DB
        # evidence BEFORE acquiring the scoped claim; never trust raw meta.
        retry_key = str(meta.get("us_buy_retry_resolved_key") or "")
        return (
            f"{trade_date.isoformat()}:UNSENT_REEVAL:{retry_key}"
            if retry_key else trade_date.isoformat()
        )
    if side != "SELL":
        return None
    # Preserve the existing US_STANDARD trailing partial-sell philosophy:
    # after an ACTUAL fill reduces the held quantity, the next partial trim
    # must be a distinct economic tranche. The pre-order position quantity
    # is invariant while an earlier submission remains unresolved or fails
    # before HTTP, unlike fluctuating price/ratio explanation strings.
    if owner == "US_STANDARD" and action.strip().upper() == "TRAILING_STOP":
        try:
            held = int(intent.get("holding_qty") or
                       meta.get("pre_order_holding_qty") or 0)
            requested = int(intent.get("qty") or 0)
        except (TypeError, ValueError, OverflowError):
            held, requested = 0, 0
        if held > 0 and 0 < requested < held:
            return f"PRE_HOLDING_QTY:{held}"
    labels = {
        str(value or "").strip().upper()
        for value in (
            intent.get("reason"), meta.get("reason"),
            intent.get("exit_family"), meta.get("exit_family"), action,
        )
    }
    if not labels.intersection(_TRADE_DATE_REPEATABLE_SELL_ACTIONS):
        return None
    if trade_date is None:
        raise ValueError("repeatable defense action requires a valid trade date")
    return trade_date.isoformat()


def same_day_semantic_sell_exists(intent: dict) -> bool:
    """Fence an economic SELL attempt independently of client-order-key retries."""
    if os.getenv("US_ALLOW_REPEAT_SEMANTIC_SELL", "0") == "1" or str(intent.get("side") or "").upper() != "SELL":
        return False
    meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
    reason = str(intent.get("reason") or meta.get("reason") or "").upper()
    family, stage = _semantic_sell_identity_stage(intent, meta, reason)
    if family not in _SEMANTIC_SELL_FAMILIES:
        return False
    wanted = (str(intent.get("symbol") or "").upper(), "SELL",
              str(intent.get("strategy_owner") or meta.get("strategy_owner") or meta.get("book") or "").upper(),
              family, stage,
              str(intent.get("position_lifecycle_id") or meta.get("position_lifecycle_id") or meta.get("cycle_id") or ""))
    from trader.us.db.repos import load_us_daily_orders_for_report
    try:
        rows = load_us_daily_orders_for_report(str(intent.get("trade_date") or ""))
    except Exception:
        logger.exception("[US_ORDER][SEMANTIC_FENCE][LEDGER_UNAVAILABLE] symbol=%s", wanted[0])
        raise
    if rows is None:
        raise RuntimeError("semantic SELL ledger lookup returned no result")
    for row in rows:
        row_meta = row.get("meta") if isinstance(row.get("meta"), dict) else {}
        row_reason = str(row.get("reason") or row_meta.get("reason") or "").upper()
        row_family, row_stage = _semantic_sell_identity_stage(row, row_meta, row_reason)
        row_status = str(row.get("status") or "").upper()
        if row_status in {"REJECTED", "REJECTED_EXPLICIT"}:
            continue
        if (
            row_status in {"CANCELLED", "CANCELED", "CANCELLED_ZERO_FILL"}
            and row_meta.get("cancel_authoritative") is True
            and int(row.get("qty_filled") or row_meta.get("cumulative_filled_qty") or 0) == 0
        ):
            continue
        actual = (str(row.get("symbol") or "").upper(), str(row.get("side") or "").upper(),
                  str(row.get("strategy_owner") or row_meta.get("strategy_owner") or row_meta.get("book") or "").upper(),
                  row_family, row_stage,
                  str(row.get("position_lifecycle_id") or row_meta.get("position_lifecycle_id") or row_meta.get("cycle_id") or ""))
        if actual == wanted:
            return True
    return False

def _tp_unsubmitted_attempt_may_release_stage(
    intent: dict, trade_date: str, broker_position: dict | None = None,
) -> bool:
    """Only release this TP attempt if *all* durable submit sources prove absence.

    Failure to read orders/journal/claims is unknown, not proof of zero.
    Other open SELLs on the same symbol retain their own stage fence.
    """
    symbol = str(intent.get("symbol") or "").upper().strip()
    key = str(intent.get("client_order_key") or "").strip()
    if not symbol or not key or not trade_date or not isinstance(broker_position, dict):
        return False
    # An open broker SELL can reduce orderable below holdings even if the
    # local order row is stale. Never clear its TP stage on that evidence.
    holding = int(broker_position.get("qty") or broker_position.get("holding_qty") or 0)
    orderable = broker_position.get("orderable_qty")
    if orderable is None or holding > int(orderable):
        return False
    try:
        from trader.us.db.repos import (
            load_pending_ack_orders_result, load_active_execution_claim_attempts,
        )
        from trader.us.execution.order_journal import load_order_events
        pending = load_pending_ack_orders_result(trade_date)
        if pending.get("status") != "OK":
            return False
        for row in pending.get("orders") or []:
            if str(row.get("symbol") or "").upper() != symbol or str(row.get("side") or "").upper() != "SELL":
                continue
            # Do not clear the stage when any other broker-open SELL is present.
            if str(row.get("client_order_key") or "") != key:
                return False
            # Same key already active also means this cannot be a new pre-submit attempt.
            return False
        for row in load_active_execution_claim_attempts():
            if str(row.get("trade_date") or "")[:10] != str(trade_date):
                continue
            if str(row.get("client_order_key") or "") == key:
                return False
        events = load_order_events(trade_date)
        from trader.us.execution.order_journal import (
            proven_unsent_attempts, broker_submission_possible_for_client_key,
        )
        related = [
            event for event in events
            if str(event.get("client_order_key") or "") == key
        ]
        # Absence from a query is NOT durable evidence that an HTTP attempt
        # never occurred. Authorize release only when this exact attempt has
        # a persisted BEFORE_BOUNDARY/PRE_IO abort and no contradictory
        # actual ACK/unknown/possible HTTP event. No time-based inference.
        attempt_id = str(intent.get("submit_attempt_id") or "").strip()
        if not related or not attempt_id:
            return False
        if broker_submission_possible_for_client_key(related, key):
            return False
        proven = proven_unsent_attempts(related)
        return (key, attempt_id) in proven and all(
            (key, str(event.get("submit_attempt_id") or "")) in proven
            for event in related
        )
    except Exception as exc:
        logger.error("[US_PROFIT_CAPTURE][TP_FENCE][UNKNOWN] symbol=%s key=%s err=%s",
                     symbol, key, exc)
        return False


def _validate_take_profit_with_fresh_broker_position(
    intent: dict, broker_position: dict | None, *, now: Any | None = None,
) -> dict:
    """Revalidate a TAKE_PROFIT SELL against one fresh KIS balance snapshot."""
    from datetime import datetime, timezone
    from trader.us.profit_capture import authoritative_broker_avg, as_decimal, calc_return_rate

    meta = dict(intent.get("meta") or {})
    symbol = str(intent.get("symbol") or "").upper().strip()
    reason = str(intent.get("reason") or meta.get("reason") or "")
    if not reason.startswith("TAKE_PROFIT"):
        return {"ok": True, "reason": "not_take_profit"}
    if not broker_position:
        return {"ok": False, "reason": "fresh_broker_position_unavailable"}

    now_value = now if isinstance(now, datetime) else datetime.now(timezone.utc)
    if now_value.tzinfo is None:
        now_value = now_value.replace(tzinfo=timezone.utc)
    now_utc = now_value.astimezone(timezone.utc)
    broker_avg_raw = next(
        (broker_position.get(key) for key in (
            "broker_avg_price", "avg_price_usd", "avg_price", "avg_cost", "entry_price", "pchs_avg_pric"
        ) if broker_position.get(key) not in (None, "", 0, "0")),
        None,
    )
    fresh_qty = int(broker_position.get("qty") or broker_position.get("holding_qty") or 0)
    fresh_orderable = broker_position.get("orderable_qty")
    if fresh_orderable is None:
        fresh_orderable = broker_position.get("sellable_qty")
    if fresh_orderable is None:
        fresh_orderable = fresh_qty
    fresh_position = {
        **meta,
        **broker_position,
        "symbol": symbol,
        "qty": fresh_qty,
        "orderable_qty": int(fresh_orderable or 0),
        "position_lifecycle_id": (
            intent.get("position_lifecycle_id") or meta.get("position_lifecycle_id")
        ),
        "broker_avg_price": broker_avg_raw,
        "broker_avg_price_source": str(broker_position.get("broker_avg_price_source") or "kis_pchs_avg_pric"),
        "broker_avg_price_currency": "USD",
        "broker_avg_price_asof": now_utc.isoformat(),
        "balance_source": "kis_balance_authoritative",
        "authoritative_positions": True,
    }
    try:
        broker_avg, provenance = authoritative_broker_avg(fresh_position, now=now_utc)
        executable = as_decimal(intent.get("limit_price"), name="executable_price")
        threshold = as_decimal(meta.get("tp_threshold_fraction"), name="tp_threshold")
        actual_return = calc_return_rate(executable, broker_avg)
    except ValueError as exc:
        return {"ok": False, "reason": str(exc)}
    if actual_return <= 0:
        return {"ok": False, "reason": "non_positive_return", "return_rate": float(actual_return)}
    if actual_return < threshold:
        return {"ok": False, "reason": "threshold_not_met_after_refresh", "return_rate": float(actual_return)}

    # A TP stage is not a generic SELL clamp. Check the SAME frozen rounding and
    # runner floor as intent creation, now against the actual broker holdings.
    # Never resize a stale TP automatically: defer to a fresh stage evaluation.
    from trader.us.market_state_overlay import resolve_profit_capture_stage_quantity
    # Older valid TP callers encode the stage in the reason, not a separate
    # profit_capture_stage field. Preserve that existing contract.
    stage = str(meta.get("profit_capture_stage") or reason.rsplit("_", 1)[-1]).lower()
    if stage not in {"tp1", "tp2", "tp3"}:
        return {"ok": False, "reason": "take_profit_stage_missing"}
    try:
        stage_fraction = float(meta.get("profit_capture_sell_fraction") or
            os.getenv(f"US_{stage.upper()}_SELL_PCT", "0.20" if stage == "tp3" else "0.25"))
        runner_floor = float(meta.get("profit_capture_runner_min_remain_pct") or
            os.getenv("US_RUNNER_MIN_REMAIN_PCT", "0.40"))
        target = int(meta.get("profit_capture_stage_target_qty") or 0)
        filled = int(meta.get("profit_capture_stage_filled_qty") or 0)
        requested = int(intent.get("qty") or intent.get("quantity") or 0)
        max_stage_qty = resolve_profit_capture_stage_quantity(
            holding_qty=fresh_qty, sell_fraction=stage_fraction,
            runner_min_remain_pct=runner_floor,
            stage_target_qty=target, stage_filled_qty=filled,
        )
        if requested <= 0 or requested > max_stage_qty or requested > int(fresh_orderable or 0):
            return {"ok": False, "reason": "fresh_tp_stage_quantity_or_runner_limit",
                    "holding_qty": fresh_qty, "orderable_qty": int(fresh_orderable or 0),
                    "stage_max_qty": max_stage_qty, "requested_qty": requested}
    except (ValueError, TypeError, OverflowError) as exc:
        return {"ok": False, "reason": f"invalid_tp_stage_quantity_contract:{exc}"}

    meta.update(provenance)
    meta.update({
        "broker_avg_price": float(broker_avg),
        "return_rate_at_submit": float(actual_return),
        "take_profit_guard_source": "fresh_kis_balance",
        "take_profit_guard_refreshed": True,
    })
    intent["meta"] = meta
    intent["broker_avg_price"] = float(broker_avg)
    intent["broker_avg_price_source"] = provenance.get("broker_avg_price_source")
    intent["broker_avg_price_asof"] = provenance.get("broker_avg_price_asof")
    return {
        "ok": True,
        "reason": "ok",
        "broker_avg_price": float(broker_avg),
        "return_rate": float(actual_return),
        "provenance": provenance,
    }


def route_order(
    intent: dict,
    *,
    current_daily_notional_usd: float = 0.0,
    current_filled_notional_usd: float = 0.0,
    current_acknowledged_notional_usd: float = 0.0,
    current_pending_notional_usd: float = 0.0,
    current_reserved_notional_usd: float = 0.0,
    current_risk_total_notional_usd: float = 0.0,
    current_position_count: int = 0,
    total_portfolio_usd: float = 1000.0,
    available_cash_usd: float = 1000.0,
    kis_client: Any | None = None,
    signal_only: bool = False,
    kis_order_allowed: bool = True,
    allowed_symbols: "set[str] | None" = None,
    current_position_symbols: "set[str] | None" = None,
    context: Any | None = None,
    now: Any | None = None,
    projected_cluster_exposure: dict | None = None,
    cluster_caps_usd: dict | None = None,
    default_cluster_cap_usd: float | None = None,
    ai_combined_cap_usd: float | None = None,
    projected_order_keys: set[str] | None = None,
) -> dict:
    """Order intent를 라우팅한다.

    Args:
        kis_order_allowed: If False, return ORDER_DISABLED status
        allowed_symbols: BUY 허용 심볼 집합 (locked watchlist)
        current_position_symbols: SELL universe (현재 보유 포지션 심볼 집합)

    Returns:
        {"status": "DRY_RUN"|"ACK"|"BLOCKED"|"REJECT"|"SIGNAL_ONLY"|"ORDER_DISABLED", ...}
    """
    _route_latency = OrderRouteLatency()
    # This check deliberately precedes identity normalization, persistence and
    # every KIS call: malformed legacy intents cannot bypass symbol ownership.
    from trader.us.strategy_ownership import is_valid_tqqq_intent, owner_for_symbol, TQQQ_OWNER, TQQQ_SYMBOL
    # A future dedicated owner must install its own explicit router/contract,
    # fill attribution and SELL adapter. Never quietly adopt that owner into
    # US_STANDARD through the legacy non-TQQQ symbol fallback.
    raw_meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
    explicit_owner = str(intent.get("strategy_owner") or raw_meta.get("strategy_owner") or "").upper()
    registered_owner = owner_for_symbol(intent.get("symbol"))
    if explicit_owner and explicit_owner != registered_owner:
        logger.error("[US_ORDER][OWNER_NOT_REGISTERED] symbol=%s owner=%s", intent.get("symbol"), explicit_owner)
        return {"status": "BLOCKED", "reason": "US_OWNER_ADAPTER_NOT_REGISTERED",
                "broker_submit": False, "intent": intent}
    if owner_for_symbol(intent.get("symbol")) == TQQQ_OWNER and not is_valid_tqqq_intent(intent):
        logger.error(
            "[TQQQ_INF][OWNERSHIP_REJECT] symbol=TQQQ strategy_owner=%s sleeve_id=%s",
            intent.get("strategy_owner"), intent.get("sleeve_id"),
        )
        return {"status": "BLOCKED", "reason": "tqqq_ownership_rejected",
                "broker_submit": False, "intent": intent}

    # A verified Stage4->legacy handoff is SELL-only even if a later
    # crash-rebound overlay or TQQQ dedicated sleeve re-enables an entry.
    # This guard runs BEFORE DB/order-intent creation and KIS HTTP for every
    # canonical BUY. It does not bypass any SELL claims or broker fences.
    if (
        os.getenv("US_STAGE4_EXIT_ONLY_ACTIVE", "0") == "1"
        and str(intent.get("side") or "").upper() == "BUY"
    ):
        logger.warning(
            "[US_ORDER][STAGE4_EXIT_ONLY][BUY_BLOCKED] symbol=%s owner=%s",
            str(intent.get("symbol") or "").upper(),
            intent.get("strategy_owner"),
        )
        return {
            "status": "ORDER_DISABLED_STAGE4_EXIT_ONLY",
            "reason": "stage4_verified_writer_stop_sell_only",
            "broker_submit": False,
            "retry_order": False,
            "intent": intent,
        }

    from trader.us.db.repos import (
        save_order_intent, save_dry_run_order, save_order_ack, save_order_reject,
        mark_order_intent_sent, mark_order_intent_blocked, mark_order_intent_rejected,
        mark_order_intent_dry_run,
        load_today_order_keys, _ensure_us_entry_policy_contract, load_us_positions_by_symbols,
    )
    from trader.utils.env import env_bool

    from trader.us.execution.order_identity import InvalidOrderIdentity, normalize_and_validate_order_identity
    try:
        intent = normalize_and_validate_order_identity(intent, context)
    except InvalidOrderIdentity as exc:
        logger.critical("[US_ORDER][INVALID_ORDER_IDENTITY] error=%s", exc)
        return {"status": "INVALID_ORDER_IDENTITY", "reason": str(exc), "broker_submit": False, "intent": intent}
    # Persist an explicit attribution envelope for every routed intent. Legacy
    # callers are standard-owned; dedicated symbols were already validated.
    intent = dict(intent)
    intent.setdefault("strategy_owner", "US_STANDARD")
    intent.setdefault("strategy_name", str(intent.get("strategy") or "US_STANDARD"))
    intent.setdefault("strategy_version", str((intent.get("meta") or {}).get("strategy_version") or "LEGACY"))
    intent.setdefault("sleeve_id", intent["strategy_owner"])
    meta = dict(intent.get("meta") or {})
    for attribution_field in ("strategy_owner", "strategy_name", "strategy_version", "sleeve_id"):
        meta[attribution_field] = intent[attribution_field]
    intent["meta"] = meta
    symbol = intent.get("symbol", "")
    side = str(intent.get("side", "BUY")).upper()
    # A retry token is not authorization. Re-read every prior attempt and the
    # same-day broker order ledger at the canonical router boundary. This
    # protects direct callers and catches changed evidence since signal eval.
    if side == "BUY" and (
        meta.get("us_buy_retry_decision_id")
        or meta.get("us_buy_retry_resolved_key")
    ):
        retry_id = str(meta.get("us_buy_retry_decision_id") or "")
        expected_key = str(meta.get("us_buy_retry_resolved_key") or "")
        owner = str(intent.get("strategy_owner") or "").upper()
        if (
            owner != "US_STANDARD"
            or str(intent.get("position_action") or "").upper() != "NEW_POSITION_BUY"
            or str(intent.get("symbol") or "").upper() == "TQQQ"
            or str(os.getenv("KIS_ENV") or "").lower() != "practice"
            or os.getenv("US_ENTRY_OPPORTUNITY_MODE", "SHADOW").upper() != "ENFORCE"
            or os.getenv("US_ENTRY_OPPORTUNITY_LIVE_CLOCK", "0") != "1"
            or not retry_id or not expected_key
            or str(intent.get("client_order_key") or "") != expected_key
        ):
            return {"status": "BLOCKED", "reason": "US_BUY_RETRY_SCOPE_UNVERIFIED",
                    "broker_submit": False, "intent": intent}
        from hashlib import sha256 as _retry_sha
        from trader.us.db.repos import resolve_us_standard_new_buy_key
        td = str(intent.get("trade_date") or "")
        raw = f"{str(symbol).upper()}_{td.replace('-', '')}_BUY"
        original_key = _retry_sha(raw.encode()).hexdigest()[:24]
        retry_check = resolve_us_standard_new_buy_key(
            symbol=str(symbol), trade_date=td,
            base_key=original_key, decision_id=retry_id,
        )
        if (
            not retry_check.get("allowed")
            or retry_check.get("reason") != "ALL_PRIOR_ATTEMPTS_PROVEN_UNSENT"
            or retry_check.get("key") != expected_key
        ):
            logger.error(
                "[US_ORDER][SAFE_RETRY_REVALIDATION_BLOCK] symbol=%s reason=%s",
                symbol, retry_check.get("reason"),
            )
            return {"status": "BLOCKED", "reason": "US_BUY_RETRY_EVIDENCE_CHANGED",
                    "broker_submit": False, "intent": intent}
    symbol_upper = str(symbol or "").upper().strip()
    position_action = (
        intent.get("position_action")
        or (intent.get("meta") or {}).get("position_action")
        or ""
    )
    current_position_symbols_upper = {str(s).upper().strip() for s in current_position_symbols or set()}
    is_existing_position_buy = (
        side == "BUY"
        and (
            position_action == "ADD_TO_EXISTING_BUY"
            or (current_position_symbols is not None and symbol_upper in current_position_symbols_upper)
        )
    )

    if side == "BUY" and str(intent.get("strategy_owner") or "US_STANDARD").upper() != TQQQ_OWNER:
        # An ADD must inherit the already-filled lifecycle's immutable contract.
        # Rebuilding from today's ENV would silently change the exit rules of the
        # whole position after averaging in.
        if is_existing_position_buy:
            try:
                from trader.us.entry_exit_contract import extract_us_entry_exit_contract
                as_of = str(intent.get("trade_date") or "").strip() or None
                existing_map = load_us_positions_by_symbols([symbol_upper], as_of=as_of)
                existing_position = existing_map.get(symbol_upper) or existing_map.get(symbol) or {}
                parent_contract = extract_us_entry_exit_contract(
                    existing_position,
                    existing_position.get("meta") if isinstance(existing_position, dict) else None,
                )
            except Exception as exc:
                logger.error("[US_ORDER][ADD_PARENT_CONTRACT][ERROR] symbol=%s err=%s", symbol_upper, exc)
                parent_contract = {}
                existing_position = {}
            if not parent_contract:
                logger.error(
                    "[US_ORDER][ADD_PARENT_CONTRACT][BLOCK] symbol=%s reason=US_ADD_PARENT_CONTRACT_MISSING",
                    symbol_upper,
                )
                return {
                    "status": "BLOCKED", "reason": "US_ADD_PARENT_CONTRACT_MISSING",
                    "broker_submit": False, "intent": intent,
                }
            # Different entry strategies and signed exit contracts cannot
            # share the existing cycle without a proven lot allocator.  Do
            # not silently replace the requested signal with the incumbent
            # contract and then pretend that the ADD belongs to that BUY.
            if us_add_contract_requires_lot_policy(intent, parent_contract):
                logger.error(
                    "[US_ORDER][ADD_PARENT_CONTRACT][BLOCK] symbol=%s reason=US_ADD_DIFFERENT_CONTRACT_OR_STRATEGY",
                    symbol_upper,
                )
                return {
                    "status": "BLOCKED",
                    "reason": "US_ADD_DIFFERENT_CONTRACT_OR_STRATEGY_REQUIRES_LOT_POLICY",
                    "broker_submit": False, "intent": intent,
                }
            management = parent_contract.get("management") or {}
            meta["entry_exit_contract"] = parent_contract
            meta["entry_exit_contract_sha256"] = parent_contract.get("sha256")
            meta["entry_exit_contract_version"] = parent_contract.get("version")
            meta["parent_entry_contract_sha256"] = parent_contract.get("sha256")
            meta["position_lifecycle_id"] = (
                existing_position.get("position_lifecycle_id")
                or (existing_position.get("meta") or {}).get("position_lifecycle_id")
            )
            meta["add_reason"] = (
                intent.get("entry_reason")
                or ((intent.get("reasons") or [None])[0] if isinstance(intent.get("reasons"), list) else None)
                or "ADD_TO_EXISTING_BUY"
            )
            for field in ("book", "horizon", "exit_policy", "partial_exit_allowed", "min_hold_minutes"):
                if management.get(field) is not None:
                    meta[field] = management[field]
                    intent[field] = management[field]
            intent["entry_strategy"] = parent_contract.get("entry_strategy") or intent.get("entry_strategy")
            meta["entry_strategy"] = intent.get("entry_strategy")
            logger.info(
                "[US_ORDER][ADD_PARENT_CONTRACT] symbol=%s lifecycle=%s parent_sha=%s",
                symbol_upper, meta.get("position_lifecycle_id"), parent_contract.get("sha256"),
            )

        policy_contract = _ensure_us_entry_policy_contract(meta, intent)
        meta.update(policy_contract)
        intent.update({
            field: policy_contract[field]
            for field in ("book", "horizon", "exit_policy", "entry_strategy", "entry_signal_type", "partial_exit_allowed")
            if policy_contract.get(field) is not None
        })
        intent["meta"] = meta

    try:
        if same_day_semantic_sell_exists(intent):
            logger.warning("[US_ORDER][SEMANTIC_FENCE] symbol=%s reason=US_SAME_DAY_SEMANTIC_SELL_DUPLICATE", symbol)
            return {"status": "BLOCKED", "reason": "US_SAME_DAY_SEMANTIC_SELL_DUPLICATE",
                    "broker_submit": False, "intent": intent}
    except Exception as exc:
        logger.critical("[US_ORDER][SEMANTIC_FENCE][FAIL_CLOSED] symbol=%s err=%s", symbol, exc)
        from trader.us.execution.tp_retry_boundary import record_router_abort
        record_router_abort(intent, checkpoint="semantic_lookup_failed")
        return {
            "status": "ORDER_DISABLED_DURABLE_LEDGER_UNAVAILABLE",
            "reason": "semantic_sell_duplicate_lookup_failed",
            "execution_integrity_error": str(exc),
            "broker_submit": False,
            "retry_order": False,
            "intent": intent,
        }
    is_tqqq_infinite = (
        symbol_upper == TQQQ_SYMBOL
        and intent.get("strategy_owner") == TQQQ_OWNER
        and intent.get("sleeve_id") == TQQQ_OWNER
    )
    logger.info(
        "[US_ORDER][POSITION_ACTION] symbol=%s side=%s position_action=%s is_existing_position_buy=%d",
        symbol_upper, side, position_action, int(is_existing_position_buy),
    )
    qty = int(intent.get("qty", 0))
    price = float(intent.get("limit_price", 0.0))
    strategy_requested_qty = int(qty)
    strategy_requested_notional_usd = float(intent.get("notional_usd") or (qty * price if price > 0 else 0.0))
    intent.setdefault("meta", {})
    if isinstance(intent.get("meta"), dict):
        intent["meta"].setdefault("strategy_requested_qty", strategy_requested_qty)
        intent["meta"].setdefault("strategy_requested_notional_usd", strategy_requested_notional_usd)
    from trader.us.execution.order_economics import normalize_order_intent_economics
    old_notional = intent.get("notional_usd")
    expected_notional = qty * price if price > 0 else float(old_notional or 0)
    normalization_provenance = (intent.get("meta") or {}).get("economics_normalizations") or []
    if price > 0 and old_notional is not None and abs(float(old_notional) - expected_notional) > 0.01 and not normalization_provenance:
        logger.error("[US_ORDER][ECONOMICS_INVARIANT_FAIL] qty=%s price=%s notional=%s expected=%s action=fail_closed",
                     qty, price, old_notional, expected_notional)
        return {"status": "BLOCKED", "reason": "order_economics_invariant_mismatch", "broker_submit": False, "intent": intent}
    normalize_order_intent_economics(intent, executable_price=price, reason="pre_risk_gate")
    if old_notional is None or abs(float(old_notional or 0) - float(intent["notional_usd"])) > 0.01:
        logger.warning(
            "[US_ORDER][ECONOMICS_NORMALIZED] old_qty=%s new_qty=%s old_notional=%s new_notional=%s reason=pre_risk_gate",
            qty, intent["qty"], old_notional, intent["notional_usd"],
        )
    qty = int(intent["qty"])
    if side == "BUY" and is_tqqq_infinite:
        budget_error = defensive_micro_first_buy_budget_error(intent, qty=qty, price=price)
        if budget_error:
            logger.error("[US_ORDER][TQQQ_DEFENSIVE_MICRO][BLOCK] reason=%s qty=%s price=%s",
                         budget_error, qty, price)
            return {"status": "BLOCKED", "reason": budget_error,
                    "broker_submit": False, "intent": intent}
    exchange = intent.get("exchange") or ("NASDAQ" if side == "BUY" else "")
    if side == "SELL":
        exchange = enrich_sell_exchange(intent, kis_client, context)
        if not exchange:
            return {"status": "EXCHANGE_MISSING_FATAL", "reason": "sell_exchange_unresolved",
                    "broker_submit": False, "retry_order": False, "requires_reconcile": False, "intent": intent}
    if context is not None and (symbol_upper, side) in context.blocked_symbol_sides:
        return {"status": "ORDER_FENCED_BEFORE_BROKER_SUBMIT", "reason": "unresolved_prior_order",
                "broker_submit": False, "retry_order": False, "requires_reconcile": True, "intent": intent}
    order_key = intent.get("client_order_key") or intent.get("order_key", "")
    if side == "BUY":
        _route_latency.bind_buy(context, order_key=order_key, symbol=symbol_upper)
    trade_date = intent.get("trade_date")
    if not str(trade_date or "").strip():
        return {"status": "INVALID_ORDER_IDENTITY", "reason": "trade_date_required_before_broker_submit",
                "broker_submit": False, "retry_order": False, "requires_reconcile": False, "intent": intent}

    def _persist_with_trade_date(func, payload):
        return func(payload, trade_date=trade_date)

    logger.info(
        "[US_ORDER][INTENT] symbol=%s side=%s qty=%s notional_usd=%.2f key=%s",
        symbol, side, qty, float(intent.get("notional_usd", 0)), order_key,
    )

    meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
    intent["submit_attempt_id"] = str(intent.get("submit_attempt_id") or uuid.uuid4())
    meta["submit_attempt_id"] = intent["submit_attempt_id"]
    intent["meta"] = meta
    hard_block_reasons = {
        "FORBIDDEN_HEDGE_OR_INVERSE_ETF",
        "DEFENSE_CRASH_ENTRY_BLOCK",
        "DEFENSE_RISK_OFF_AI_TECH_BLOCK",
        "PREP_CONTRACT_TRADE_BLOCK",
        "MARKET_STATE_ENTRY_BLOCK",
        "BLOCKED_CLUSTER_EXPOSURE",
    }
    blocked_reason = str(intent.get("blocked_reason") or meta.get("blocked_reason") or "")
    if side == "BUY" and symbol_upper in FORBIDDEN_HEDGE_SYMBOLS:
        blocked_reason = "FORBIDDEN_HEDGE_OR_INVERSE_ETF"
    if side == "BUY" and (blocked_reason in hard_block_reasons or qty <= 0 or float(intent.get("notional_usd") or 0) <= 0):
        if not blocked_reason:
            blocked_reason = "invalid_buy_qty_or_notional"
        logger.warning("[US_ORDER][BUY_BLOCKED] symbol=%s reason=%s", symbol_upper, blocked_reason)
        return {"status": "BLOCKED", "reason": blocked_reason, "symbol": symbol, "side": side, "qty": qty, "intent": intent}

    # KIS order disabled
    if not kis_order_allowed:
        logger.info(
            "[US_ORDER][DISABLED] symbol=%s side=%s qty=%s reason=kis_order_allowed_false",
            symbol, side, qty,
        )
        return {
            "status": "ORDER_DISABLED",
            "reason": "kis_order_allowed_false",
            "symbol": symbol,
            "side": side,
            "qty": qty,
            "intent": intent,
        }

    # Signal-only mode: 신호만 생성, KIS 주문 차단
    if signal_only:
        logger.info(
            "[US_ORDER][SIGNAL_ONLY] symbol=%s side=%s qty=%s reason=KIS_ORDER_DISABLED_SIGNAL_ONLY",
            symbol, side, qty,
        )
        return {
            "status": "SIGNAL_ONLY",
            "reason": "KIS_ORDER_DISABLED_SIGNAL_ONLY",
            "symbol": symbol,
            "side": side,
            "qty": qty,
            "intent": intent,
        }

    # The nine original October 2026 V2 holdings pre-date the canonical
    # portfolio_epoch schema. Their archived BUY cannot be retroactively
    # scoped. A broker-proven, forward-only SELL management identity is
    # permitted only with exact KIS original fills, current balance/order
    # proof, TP-stage state and one account/epoch, BEFORE saving the intent.
    # No owner (including TQQQ Infinite) or normal BUY gets this exception.
    _legacy_nine_auto_sell_proof = None

    # Production US_STANDARD writes must have ORIGINAL account + owner-specific
    # Portfolio Epoch + position-cycle provenance before even saving an Intent.
    # Other owners (notably TQQQ Infinite) retain their dedicated route/contract.
    # WSL US is mandatory; offline injected harnesses never gain KIS authority.
    if (
        os.getenv("WSL_RUN_MARKET", "").strip().upper() == "US"
        and kis_order_allowed
        and str(intent.get("strategy_owner") or "").upper() == "US_STANDARD"
    ):
        try:
            from trader.account_state import get_account_key
            from trader.us.db.repos import _active_us_epoch, _get_engine_or_none
            from trader.us.execution.recovery_identity import (
                bind_original_us_order_scope, bind_existing_standard_order_buy_source,
            )
            _identity_engine = _get_engine_or_none()
            if _identity_engine is None:
                raise RuntimeError("US_SCOPE_DATABASE_UNAVAILABLE")
            _env = _kis_env()
            with _identity_engine.connect() as _identity_conn:
                _epoch = _active_us_epoch(_identity_conn, required=True)
                _raw_account_key = get_account_key(env=_env)
                _legacy_nine_applicable = (
                    side == "SELL"
                    and _env == "practice"
                    and os.getenv("DRY_RUN","1").strip().lower()
                        in {"0","false","no","off"}
                    and (
                        not (intent.get("portfolio_epoch_id") or meta.get("portfolio_epoch_id"))
                        or not (intent.get("position_cycle_id") or meta.get("position_cycle_id"))
                        or meta.get("forward_management_not_original_buy") is True
                        or meta.get("legacy_nine_decision_only_provisional") is True
                    )
                )
                if _legacy_nine_applicable:
                    # The regular router initializes the native KIS client
                    # much later (after risk gates). Legacy verification is
                    # intentionally pre-intent, so initialize it here once.
                    if kis_client is None:
                        from trader.us.execution.kis_us_client import KisUSClient
                        kis_client = KisUSClient(env=_env)
                    from trader.us.execution.us_legacy_nine_active_sell import (
                        prove_and_bind_legacy_nine_sell,
                    )
                    _verified, _legacy_reason, _legacy_proof = (
                        prove_and_bind_legacy_nine_sell(
                            intent, conn=_identity_conn,
                            kis_client=kis_client, trade_date=str(trade_date),
                            env=_env, raw_account=_raw_account_key,
                            active_epoch=str(_epoch or ""),
                        )
                    )
                    if _verified:
                        _legacy_nine_auto_sell_proof = _legacy_proof
                        logger.info(
                            "[US_LEGACY_NINE][AUTO_SELL][AUTHORIZED] symbol=%s "
                            "source=ACTIVE_EPOCH_DB_ORIGINAL_AND_FRESH_KIS_CURRENT scope=FORWARD_ONLY_V2 "
                            "automated_sell_authorized=true", symbol_upper,
                        )
                    elif _legacy_reason != "NOT_AN_UNSCOPED_LEGACY_POSITION":
                        # Do NOT silently fall back to the normal router if a
                        # legacy account/owner/fill/balance/original order proof
                        # failed. That would rebind an old BUY to a new epoch.
                        raise RuntimeError(
                            "US_LEGACY_AUTO_SELL_UNVERIFIED:" + _legacy_reason
                        )
                _bound_original_scope = bind_original_us_order_scope(
                    intent, conn=_identity_conn, env=_env,
                    account_key=_raw_account_key,
                    trading_epoch_id=str(_epoch or ""),
                )
                if (
                    (side == "SELL" and _legacy_nine_auto_sell_proof is None)
                    or (side == "BUY" and is_existing_position_buy)
                ):
                    bind_existing_standard_order_buy_source(
                        intent, conn=_identity_conn, scope=_bound_original_scope,
                        raw_account=_raw_account_key,
                    )
            meta = intent["meta"]
            if meta.get("legacy_nine_tp_pending_deferred") is True:
                # Durable TP stage still belongs to the archived original
                # V2 holding lifecycle. Never create PENDING before complete
                # KIS proof: a failed historical GET would otherwise strand
                # the position and stop subsequent automatic TPs.
                _source = str(meta.get("source_original_runtime_lifecycle_id") or "")
                _stage = str(meta.get("profit_capture_stage") or "").lower()
                if (
                    _legacy_nine_auto_sell_proof is None
                    or intent.get("automated_sell_authorized") is not True
                    or _source != _legacy_nine_auto_sell_proof["source_cycle"]
                    or _stage not in {"tp1", "tp2", "tp3"}
                    or not str(order_key or "").startswith("US_PC_")
                    or f"_{symbol_upper}_{_source}_" not in str(order_key or "")
                ):
                    raise RuntimeError("US_LEGACY_TP_DEFERRED_WITHOUT_KIS_PROOF")
                from trader.us.db.repos import (
                    load_us_profit_capture_state, mark_us_profit_capture_stage,
                )
                _prior = load_us_profit_capture_state(
                    str(trade_date), [symbol_upper], {symbol_upper: _source},
                ).get(symbol_upper) or {}
                if _prior.get(f"{_stage}_done") or _prior.get(f"{_stage}_pending"):
                    raise RuntimeError("US_LEGACY_TP_STAGE_ALREADY_PENDING_OR_COMPLETE")
                mark_us_profit_capture_stage(
                    str(trade_date), symbol_upper, _stage,
                    position_lifecycle_id=_source, order_key=str(order_key),
                    qty=qty, notional_usd=qty * price, status="PENDING",
                )
                _saved = load_us_profit_capture_state(
                    str(trade_date), [symbol_upper], {symbol_upper: _source},
                ).get(symbol_upper) or {}
                if (
                    _saved.get(f"{_stage}_pending") is not True
                    or _saved.get(f"{_stage}_order_key") != str(order_key)
                ):
                    raise RuntimeError("US_LEGACY_TP_PENDING_NOT_DURABLE")
        except Exception as exc:
            logger.error(
                "[US_ORDER][ORIGINAL_RECOVERY_SCOPE_FENCED] symbol=%s "
                "side=%s type=%s broker_submit=0", symbol, side, type(exc).__name__,
            )
            from trader.us.execution.tp_retry_boundary import record_router_abort
            record_router_abort(intent, checkpoint="original_scope_rejected")
            return {
                "status": "US_RECOVERY_SCOPE_UNVERIFIED",
                "reason": str(exc), "broker_submit": False,
                "retry_order": False, "intent": intent,
            }

    # 1. SELL duplicate precheck before saving intent: never grow blocked duplicate intents.
    # Canonical preflight has already loaded the daily set. Re-read this exact
    # candidate from authoritative DB data; unrelated keys cannot affect either
    # standard or TQQQ's membership-only duplicate check. Do not trust a stale
    # projected snapshot for the current key. Direct callers without a supplied
    # projected set retain the complete-list compatibility path.
    _key_lookup_started = time.monotonic()
    _key_projection = bool(order_key and projected_order_keys is not None)
    try:
        if _key_projection:
            db_keys = load_today_order_keys(
                trade_date=trade_date, client_order_key=order_key,
            )
        else:
            db_keys = load_today_order_keys(trade_date=trade_date)
    except TypeError:
        # Compatibility for older repository adapters/test doubles.
        _key_projection = False
        try:
            db_keys = load_today_order_keys(trade_date=trade_date)
        except TypeError:
            db_keys = load_today_order_keys()
    except Exception:
        db_keys = set()
    _key_lookup_ms = (time.monotonic() - _key_lookup_started) * 1000.0
    logger.info(
        "[US_ORDER][DUPLICATE_KEY_LOOKUP] symbol=%s side=%s projection=%s "
        "rows=%d elapsed_ms=%.2f",
        symbol_upper, side, "candidate" if _key_projection else "full",
        len(db_keys), _key_lookup_ms,
    )
    existing_keys = _SENT_ORDER_KEYS | db_keys | set(projected_order_keys or set())
    if side == "SELL" and order_key and order_key in existing_keys:
        logger.info(
            "[US_ORDER][DEDUP_PRECHECK] symbol=%s side=SELL key=%s action=skip_before_save_intent",
            symbol, order_key,
        )
        return {
            "status": "WARN_DUPLICATE_EXIT_BLOCKED",
            "reason": "duplicate_sell_client_order_key",
            "symbol": symbol,
            "side": side,
            "duplicate_blocked": True,
            "intent": intent,
        }

    # 2. intent DB 저장
    # The initial qty is durable now, but risk/orderable-cash checks below may
    # safely reduce the eventual executable qty before any broker boundary.
    originally_persisted_buy_qty = qty if side == "BUY" else None
    _route_latency.mark("intent_persist_started")
    if not _persist_with_trade_date(save_order_intent, intent):
        return {"status": "INVALID_ORDER_IDENTITY", "reason": "intent_persistence_rejected", "broker_submit": False, "intent": intent}
    _route_latency.mark("intent_persist_completed")

    # 3. 중복 key: DB + in-memory 합산

    # 3. Risk Gate
    gate_intent = {**intent, "exchange": exchange, "client_order_key": order_key, "position_action": position_action}
    gate_state = {
        "daily_notional_usd": current_daily_notional_usd,
        "filled_notional_usd": current_filled_notional_usd,
        "acknowledged_notional_usd": current_acknowledged_notional_usd,
        "pending_notional_usd": current_pending_notional_usd,
        "reserved_notional_usd": current_reserved_notional_usd,
        "risk_total_notional_usd": current_risk_total_notional_usd or current_daily_notional_usd,
        "position_count": current_position_count,
        "portfolio_usd": total_portfolio_usd,
        "available_cash_usd": available_cash_usd,
        "order_keys": existing_keys,
        "now": now,
        "cluster_exposure": projected_cluster_exposure or {},
        "cluster_caps_usd": cluster_caps_usd or {},
        "default_cluster_cap_usd": default_cluster_cap_usd,
        "ai_combined_cap_usd": ai_combined_cap_usd,
    }
    gate_snapshot = normalize_canonical_risk_snapshot(
        gate_state,
        allowed_symbols=allowed_symbols,
        current_position_symbols=current_position_symbols,
    )
    _route_latency.mark("risk_gate_started")
    try:
        if is_tqqq_infinite:
            assert_tqqq_infinite_order_allowed(
                gate_intent, available_cash_usd=available_cash_usd,
                existing_order_keys=existing_keys, now=now,
            )
        else:
            canonical_order_risk_check(
                gate_intent,
                gate_state,
                allowed_symbols=allowed_symbols,
                current_position_symbols=current_position_symbols,
            )
    except RiskGateBlocked as exc:
        logger.warning("[US_ORDER][BLOCKED] %s", exc)
        logger.warning(
            "[US_ENTRY_BLOCKED] symbol=%s reason=%s current_filled_notional=%.4f current_acknowledged_notional=%.4f current_pending_notional=%.4f current_reserved_notional=%.4f current_risk_total_notional=%.4f new_notional=%.4f",
            symbol,
            _risk_reason(exc),
            float(gate_state.get("filled_notional_usd") or 0.0),
            float(gate_state.get("acknowledged_notional_usd") or 0.0),
            float(gate_state.get("pending_notional_usd") or 0.0),
            float(gate_state.get("reserved_notional_usd") or 0.0),
            float(gate_state.get("risk_total_notional_usd") or 0.0),
            float(intent.get("notional_usd") or 0.0),
        )
        
        # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
        # A안: notional_exceeds_order_limit이면 qty 축소 후 1회 재시도
        # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
        exc_str = str(exc)
        if "notional_exceeds_order_limit" in exc_str:
            logger.warning(
                "[US_ORDER][RESIZE_RETRY] attempting qty resize symbol=%s old_qty=%d",
                symbol, qty,
            )
            
            # US_MAX_ORDER_USD 기준으로 새 qty 계산
            order_cap_usd = float(os.getenv("US_MAX_ORDER_USD", "2500"))
            new_qty = int(order_cap_usd // price) if price > 0 else 0
            
            if new_qty > 0 and new_qty < qty:
                # 축소된 qty로 재시도
                resized_intent = {**intent}
                resized_intent["qty"] = new_qty
                resized_intent["notional_usd"] = new_qty * price
                
                logger.info(
                    "[US_ORDER][RESIZE_RETRY] symbol=%s old_qty=%d new_qty=%d cap=%.2f",
                    symbol, qty, new_qty, order_cap_usd,
                )
                
                # risk gate 재시도
                resized_gate_intent = {**resized_intent, "client_order_key": order_key, "position_action": position_action}
                try:
                    canonical_order_risk_check(
                        resized_gate_intent,
                        gate_state,
                        allowed_symbols=allowed_symbols,
                        current_position_symbols=current_position_symbols,
                    )
                    
                    # 재시도 성공: 축소된 intent로 계속 진행
                    logger.info(
                        "[US_ORDER][RESIZE_RETRY][SUCCESS] symbol=%s new_qty=%d new_notional=%.2f",
                        symbol, new_qty, new_qty * price,
                    )
                    intent = resized_intent  # 원래 intent를 축소된 것으로 교체
                    qty = new_qty  # 로컬 변수도 업데이트
                    
                except RiskGateBlocked as exc2:
                    # 재시도도 실패
                    logger.warning(
                        "[US_ORDER][RESIZE_RETRY][BLOCKED] symbol=%s new_qty=%d reason=%s",
                        symbol, new_qty, exc2,
                    )
                    if order_key:
                        mark_order_intent_blocked(order_key, reason=f"resize_retry_blocked: {exc2}")
                    return {"status": "BLOCKED", "reason": f"resize_retry_blocked: {exc2}", "intent": resized_intent, "canonical_risk_state": gate_snapshot}
            else:
                # 축소해도 qty가 0 이하거나 원래 qty와 같음
                logger.warning(
                    "[US_ORDER][RESIZE_RETRY][SKIP] symbol=%s new_qty=%d old_qty=%d price=%.2f cap=%.2f",
                    symbol, new_qty, qty, price, order_cap_usd,
                )
                if order_key:
                    mark_order_intent_blocked(order_key, reason=str(exc))
                return {"status": "BLOCKED", "reason": str(exc), "intent": intent, "canonical_risk_state": gate_snapshot}
        else:
            # notional_exceeds_order_limit가 아닌 다른 block reason
            reason_text = str(exc)
            reason_code = reason_text.split("reason=", 1)[1].split()[0] if "reason=" in reason_text else reason_text
            if side == "SELL" and reason_code == "pending_sell_order_exists":
                try:
                    from trader.us.db.repos import find_recent_sell_ack, load_us_positions_by_symbols
                    recent_ack = find_recent_sell_ack(symbol=symbol, trade_date=trade_date)
                    positions = load_us_positions_by_symbols([symbol]) if symbol else {}
                    pos = positions.get(symbol, {}) if isinstance(positions, dict) else {}
                    qty_now = int(pos.get("qty") or pos.get("holding_qty") or pos.get("orderable_qty") or 0) if pos else 0
                    if recent_ack and qty_now <= 0:
                        logger.warning(
                            "[US_ORDER][SELL_PENDING][RECENT_ACK_CLOSED] symbol=%s order_no=%s reason=%s",
                            symbol, recent_ack.get("order_no"), reason_code,
                        )
                        return {
                            "status": "OK_EXIT_POSITION_CLOSED",
                            "reason": "pending_sell_order_after_recent_ack_position_closed",
                            "symbol": symbol,
                            "side": side,
                            "requires_reconcile": False,
                            "reconciled": True,
                            "intent": intent,
                            "recent_sell_ack": recent_ack,
                        }
                except Exception as pending_exc:
                    logger.warning("[US_ORDER][SELL_PENDING][RECENT_ACK_WARN] symbol=%s err=%s", symbol, pending_exc)
            dedup_key = (str(symbol).upper(), str(side).upper(), reason_code)
            duplicate_blocked = dedup_key in _BLOCKED_INTENT_KEYS or (side == "SELL" and ("duplicate" in reason_code or "pending_order_exists" in reason_code or "pending_sell_order_exists" in reason_code))
            if duplicate_blocked:
                logger.info(
                    "[US_ORDER][DEDUP] symbol=%s side=%s action=skip_duplicate_blocked_intent reason=%s",
                    symbol, side, reason_code,
                )
            else:
                _BLOCKED_INTENT_KEYS.add(dedup_key)
                if order_key:
                    mark_order_intent_blocked(order_key, reason=reason_text)
            blocked_status = "WARN_DUPLICATE_EXIT_BLOCKED" if (side == "SELL" and duplicate_blocked) else "BLOCKED"
            return {"status": blocked_status, "reason": reason_text, "duplicate_blocked": duplicate_blocked, "intent": intent, "canonical_risk_state": gate_snapshot}

    _route_latency.mark("risk_gate_passed")
    # This point is reachable only after the actual risk gate (including a
    # successful resize retry). Capture its result before all durable events.
    intent.setdefault("meta", {}).update({
        "risk_gate_result": "ALLOW", "risk_gate_reason": (
            "tqqq_infinite_risk_check_passed" if is_tqqq_infinite
            else "canonical_order_risk_check_passed"),
    })
    # Normalize audit evidence before any journal/DB persistence.  SELL policies
    # must not lose their cost basis merely because they use different reason names.
    intent.setdefault("meta", {})
    if isinstance(intent.get("meta"), dict):
        audit_meta = intent["meta"]
        for key in (
            "reason", "exit_family", "broker_avg_price", "broker_avg_price_source", "entry_price",
            "decision_price", "executable_price", "return_rate_at_decision", "pnl_pct",
            "expected_realized_pnl", "pre_order_position_qty", "pre_order_holding_qty",
            "pre_order_orderable_qty", "position_lifecycle_id", "market_state",
            "absorbed_exit_reasons", "same_day_exit_cooldown_applied",
            "rank_final30", "score_final", "trend_score", "theme_cluster", "sector", "industry",
            "market_regime", "rotation_regime", "capital_scale", "effective_capital_scale",
            "entry_style", "selected_reason", "risk_gate_result", "risk_gate_reason",
            "blocked_peer_count", "candidate_pool_rank", "watchlist_source", "price_source",
        ):
            if audit_meta.get(key) is None and intent.get(key) is not None:
                audit_meta[key] = intent.get(key)
        if side == "SELL":
            holding = audit_meta.get("pre_order_holding_qty", audit_meta.get("pre_order_position_qty"))
            if holding not in (None, ""):
                holding = int(float(holding))
                audit_meta["pre_order_holding_qty"] = holding
                audit_meta["pre_order_position_qty"] = holding
                audit_meta["requested_sell_qty"] = int(qty)
                audit_meta["expected_post_order_qty"] = holding - int(qty)
                audit_meta["post_order_expected_qty"] = holding - int(qty)

    # 4. DRY_RUN resolve with runtime guard
    dry_run_resolved = resolve_dry_run_for_us_order()
    
    if dry_run_resolved:
        logger.info("[US_ORDER][DRY_RUN] symbol=%s side=%s qty=%s", symbol, side, qty)
        dry_intent = {**intent, "client_order_key": order_key}
        _persist_with_trade_date(save_dry_run_order, dry_intent)
        if order_key:
            # Mark as DRY_RUN instead of SENT to distinguish from real orders
            mark_order_intent_dry_run(order_key)
            _SENT_ORDER_KEYS.add(order_key)
        return {
            "status": "DRY_RUN",
            "symbol": symbol,
            "side": side,
            "qty": qty,
            "intent": intent,
        }

    # Capture BUY pre-order position qty before KIS ACK so balance reconciliation
    # can verify a same-symbol position delta instead of treating existing holdings
    # as proof of fill.
    from trader.us.execution.kis_us_client import KisUSClient

    if kis_client is None:
        kis_client = KisUSClient(env=_kis_env())
    _native_kis = isinstance(kis_client, NativeKisUSClient)
    if side == "BUY" and not _native_kis:
        intent.setdefault("meta", {})
        if isinstance(intent.get("meta"), dict):
            meta = intent["meta"]
            if "pre_order_position_qty" not in meta:
                try:
                    from trader.us.db.repos import load_us_positions_by_symbols

                    db_positions = load_us_positions_by_symbols([symbol], as_of=trade_date) if symbol else {}
                    db_pos = db_positions.get(symbol, {})
                    if db_pos:
                        pre_qty = int(db_pos.get("qty") or db_pos.get("holding_qty") or 0)
                        pre_source = db_pos.get("balance_source") or db_pos.get("entry_price_source") or "us_positions"
                    else:
                        # Only a successful DB lookup proving the symbol is absent may mark
                        # the order as a new-position BUY with pre_order_position_qty=0.
                        pre_qty = 0
                        pre_source = "db_position_absent"
                    meta["pre_order_position_qty"] = pre_qty
                    meta["pre_order_position_source"] = pre_source
                    meta["was_new_position_before_order"] = pre_qty == 0
                except Exception as db_exc:
                    # Lookup failure is not proof of no existing position. Do not write
                    # pre_order_position_qty/was_new_position_before_order, otherwise
                    # BUY balance reconcile could convert existing holdings into a false fill.
                    meta["pre_order_position_source"] = "lookup_failed"
                    logger.warning(
                        "[US_ORDER][BUY_PRE_POSITION][WARN] symbol=%s error=%s",
                        symbol,
                        db_exc,
                    )

    # 5. Paper order via KIS
    if context is not None and hasattr(kis_client, "bind_tick_context"):
        kis_client.bind_tick_context(context)

    account_env = _kis_env()
    logger.info("[US_ORDER][BROKER_ENV] env=%s symbol=%s side=%s", account_env, symbol, side)
    if side == "SELL" and str(intent.get("exit_type") or "") in {
        "swing_giveback_partial_v3", "swing_runner_final_v3",
    } and account_env != "practice":
        logger.error(
            "[US_ORDER][V3][BLOCK] symbol=%s reason=V3_PRACTICE_ONLY",
            symbol_upper,
        )
        return {"status": "ORDER_DISABLED_V3_PRACTICE_ONLY",
                "broker_submit": False, "intent": intent}


    if side == "BUY":
        tick_key = _cash_tick_key(trade_date, intent)
        if tick_key in _CASH_EXHAUSTED_TICKS:
            if order_key:
                mark_order_intent_blocked(order_key, reason="broker_orderable_cash_insufficient")
            return {"status": "BLOCKED", "reason": "broker_orderable_cash_insufficient", "cash_exhausted": True, "symbol": symbol, "side": side, "qty": qty, "intent": intent}
        if tick_key in _CASH_UNAVAILABLE_TICKS:
            if order_key:
                mark_order_intent_blocked(order_key, reason="broker_orderable_cash_unavailable")
            return {"status": "BLOCKED", "reason": "broker_orderable_cash_unavailable", "cash_exhausted": False, "symbol": symbol, "side": side, "qty": qty, "intent": intent}
        safety_buffer = float(os.getenv("US_BROKER_ORDERABLE_CASH_SAFETY_BUFFER", "1.01") or 1.01)
        broker_cash = _get_broker_orderable_cash(kis_client, symbol, exchange, price, account_env=account_env, context=context)
        required_cash = float(qty) * float(price) * safety_buffer
        if broker_cash is None:
            logger.warning("[US_ORDER][BROKER_CASH_CHECK][SKIP] env=%s symbol=%s reason=broker_orderable_cash_unavailable", account_env, symbol)
            if _has_broker_orderable_cash_method(kis_client):
                _CASH_UNAVAILABLE_TICKS.add(tick_key)
                if order_key:
                    mark_order_intent_blocked(order_key, reason="broker_orderable_cash_unavailable")
                logger.error("[US_ORDER][BUY_BLOCKED] env=%s symbol=%s reason=broker_orderable_cash_unavailable cash_exhausted=0", account_env, symbol)
                return {"status": "BLOCKED", "reason": "broker_orderable_cash_unavailable", "cash_exhausted": False, "symbol": symbol, "side": side, "qty": qty, "intent": intent}
        else:
            logger.info("[US_ORDER][BROKER_CASH_CHECK] env=%s symbol=%s qty=%s price=%.4f broker_orderable_cash=%.2f required_cash=%.2f", account_env, symbol, qty, price, broker_cash, required_cash)
        if broker_cash is not None and broker_cash < required_cash:
            resized_qty = int(broker_cash // (float(price) * safety_buffer)) if price > 0 else 0
            if resized_qty >= 1:
                logger.warning("[US_ORDER][BROKER_CASH_RESIZE] env=%s symbol=%s old_qty=%s new_qty=%s broker_orderable_cash=%.2f", account_env, symbol, qty, resized_qty, broker_cash)
                qty = resized_qty
                intent = {**intent, "qty": qty, "notional_usd": qty * price}
                intent.setdefault("meta", {})
                if isinstance(intent.get("meta"), dict):
                    intent["meta"].update({"broker_orderable_cash_usd": broker_cash, "broker_cash_resized": True, "account_env": account_env})
            else:
                _CASH_EXHAUSTED_TICKS.add(tick_key)
                if order_key:
                    mark_order_intent_blocked(order_key, reason="broker_orderable_cash_insufficient")
                logger.error("[US_ORDER][BUY_BLOCKED] env=%s symbol=%s reason=broker_orderable_cash_insufficient broker_orderable_cash=%.2f required_cash=%.2f cash_exhausted=1", account_env, symbol, broker_cash, required_cash)
                return {"status": "BLOCKED", "reason": "broker_orderable_cash_insufficient", "cash_exhausted": True, "broker_orderable_cash": broker_cash, "required_cash": required_cash, "symbol": symbol, "side": side, "qty": qty, "intent": intent}

    # SELL 직전 broker balance hard guard: DB/cache가 아닌 KIS 최신 잔고 기준
    if side == "SELL":
        broker_pos = _get_broker_position(kis_client, symbol, context=context)
        broker_holding_qty = int(broker_pos.get("qty") or broker_pos.get("holding_qty") or 0) if broker_pos else 0
        broker_orderable_qty = int(broker_pos.get("orderable_qty") or 0) if broker_pos else 0
        # TQQQ_INFINITE is a separately owned sleeve. Its TP rules must never
        # be validated using the frozen US_STANDARD staged-profit contract.
        if (
            not is_tqqq_infinite
            and str(intent.get("reason") or (intent.get("meta") or {}).get("reason") or "").startswith("TAKE_PROFIT")
        ):
            tp_guard = _validate_take_profit_with_fresh_broker_position(intent, broker_pos, now=now)
            if not tp_guard.get("ok"):
                guard_reason = str(tp_guard.get("reason") or "take_profit_guard_failed")
                if order_key:
                    mark_order_intent_blocked(order_key, reason=f"take_profit_pre_submit_guard_failed:{guard_reason}")
                logger.warning(
                    "[US_PROFIT_CAPTURE][PRE_SUBMIT_GUARD] symbol=%s decision=BLOCK reason=%s source=fresh_kis_balance",
                    symbol_upper, guard_reason,
                )
                return {
                    "status": "BLOCKED",
                    "reason": "take_profit_pre_submit_guard_failed",
                    "guard_reason": guard_reason,
                    "broker_submit": False,
                    "pre_submit_tp_block": True,
                    "safe_to_release_tp_pending": _tp_unsubmitted_attempt_may_release_stage(
                        intent, trade_date, broker_pos
                    ),
                    "intent": intent,
                    "broker_position": broker_pos,
                }
            logger.info(
                "[US_PROFIT_CAPTURE][PRE_SUBMIT_GUARD] symbol=%s decision=ALLOW source=fresh_kis_balance avg=%s return_rate=%s",
                symbol_upper, tp_guard.get("broker_avg_price"), tp_guard.get("return_rate"),
            )
        if broker_pos is None:
            logger.warning("[US_ORDER][BROKER_QTY_CHECK][SKIP] env=%s symbol=%s reason=broker_balance_method_missing", account_env, symbol)
            if is_tqqq_infinite:
                return {"status": "BLOCKED", "reason": "tqqq_orderable_qty_missing",
                        "broker_submit": False, "intent": intent}
        else:
            logger.info("[US_ORDER][BROKER_QTY_CHECK] env=%s symbol=%s exchange=%s holding_qty=%s orderable_qty=%s currency=%s account_env=%s", account_env, symbol, exchange, broker_holding_qty, broker_orderable_qty, broker_pos.get("currency", "USD") if broker_pos else "USD", account_env)
        if broker_pos is not None and broker_orderable_qty <= 0:
            try:
                from trader.us.db.repos import find_recent_sell_ack
                recent_ack = find_recent_sell_ack(symbol=symbol, trade_date=trade_date)
            except Exception:
                recent_ack = None
            if recent_ack:
                return {"status": "OK_EXIT_POSITION_CLOSED", "reason": "broker_orderable_qty_zero_after_recent_sell_ack", "symbol": symbol, "side": side, "requires_reconcile": False, "reconciled": True, "intent": intent, "recent_sell_ack": recent_ack}
            if order_key:
                mark_order_intent_blocked(order_key, reason="tqqq_no_orderable_qty" if is_tqqq_infinite else "broker_orderable_qty_zero")
            return {"status": "BLOCKED", "reason": "tqqq_no_orderable_qty" if is_tqqq_infinite else "broker_orderable_qty_zero", "symbol": symbol, "side": side, "qty": qty, "intent": intent, "broker_position": broker_pos}
        if broker_pos and broker_orderable_qty < qty:
            qty = broker_orderable_qty
            intent = {**intent, "qty": qty, "notional_usd": qty * price}
        if broker_pos is None and int(intent.get("orderable_qty") or 0) > 0:
            logger.warning("[US_ORDER][BROKER_QTY_CHECK][INTENT_FALLBACK] env=%s symbol=%s reason=broker_balance_unavailable", account_env, symbol)
        from trader.us.execution.us_sell_qty_guard import resolve_sell_qty

        # intent 또는 us_positions에서 holding_qty/orderable_qty 확보
        _pos_for_guard = {
            "holding_qty": (
                broker_holding_qty if broker_pos is not None
                else intent.get("holding_qty")
                or intent.get("available_qty")
                or (intent.get("meta") or {}).get("holding_qty")
            ),
            "orderable_qty": (
                broker_orderable_qty if broker_pos is not None
                else intent.get("orderable_qty")
                or (intent.get("meta") or {}).get("orderable_qty")
            ),
            "sellable_qty": (
                broker_orderable_qty if broker_pos is not None
                else intent.get("sellable_qty")
                or (intent.get("meta") or {}).get("sellable_qty")
            ),
            "position_source": "kis_broker_balance" if broker_pos is not None else "intent_or_db_fallback",
        }
        # DB fallback: intent에 orderable_qty가 없으면 us_positions 조회
        if not _pos_for_guard["orderable_qty"] and symbol:
            try:
                from trader.us.db.repos import load_us_positions_by_symbols
                _db_positions = load_us_positions_by_symbols([symbol])
                _db_pos = _db_positions.get(symbol, {})
                if _db_pos:
                    _pos_for_guard["holding_qty"] = _pos_for_guard["holding_qty"] or _db_pos.get("holding_qty") or _db_pos.get("qty")
                    _pos_for_guard["orderable_qty"] = _db_pos.get("orderable_qty") or _db_pos.get("qty")
                    _pos_for_guard["sellable_qty"] = _db_pos.get("sellable_qty") or _pos_for_guard["orderable_qty"]
                    _pos_for_guard["avg_cost"] = _db_pos.get("avg_cost") or _db_pos.get("entry_price") or _db_pos.get("avg_price")
                    _pos_for_guard["position_source"] = _db_pos.get("entry_price_source") or _db_pos.get("balance_source") or "us_positions"
            except Exception as _db_exc:
                logger.warning("[US_ORDER][BALANCE_MATCH][WARN] db fallback failed: %s", _db_exc)

        sell_qty, guard_meta = resolve_sell_qty(intent, _pos_for_guard)
        if not broker_pos and sell_qty <= 0 and int(intent.get("orderable_qty") or 0) > 0:
            sell_qty = min(qty, int(intent.get("orderable_qty") or qty))
            guard_meta = {**guard_meta, "holding_qty": intent.get("available_qty") or guard_meta.get("holding_qty"), "orderable_qty": intent.get("orderable_qty") or guard_meta.get("orderable_qty"), "sell_qty": sell_qty, "reason": "broker_check_unavailable_intent_fallback"}
        # For fresh KIS SELL balance, orderable_qty already reflects broker
        # reservations. In particular TP stages must not subtract them twice.
        _is_tp_sell = (
            not is_tqqq_infinite
            and str(intent.get("reason") or (intent.get("meta") or {}).get("reason") or "").startswith("TAKE_PROFIT")
        )
        pending_sell_qty = (
            _pending_sell_qty_for_symbol(symbol, trade_date)
            if broker_pos is not None and not _is_tp_sell else 0
        )
        available_to_sell = max(
            0, int(guard_meta.get("orderable_qty") or guard_meta.get("holding_qty") or sell_qty or 0)
            - pending_sell_qty,
        )
        if pending_sell_qty > 0 and available_to_sell < sell_qty:
            logger.warning(
                "[US_ORDER][SELL_AVAILABLE_TO_SELL_CLAMP] symbol=%s sell_qty=%d pending_sell_qty=%d available_to_sell=%d",
                symbol, sell_qty, pending_sell_qty, available_to_sell,
            )
            sell_qty = available_to_sell
            intent = {**intent, "qty": sell_qty, "notional_usd": sell_qty * price}
            intent.setdefault("meta", {})
            if isinstance(intent.get("meta"), dict):
                intent["meta"].update({"pending_sell_qty": pending_sell_qty, "available_to_sell": available_to_sell})

        logger.info(
            "[US_ORDER][BALANCE_MATCH] symbol=%s intent_qty=%s holding_qty=%s"
            " orderable_qty=%s sell_qty=%s",
            symbol,
            qty,
            guard_meta.get("holding_qty"),
            guard_meta.get("orderable_qty"),
            sell_qty,
        )

        if sell_qty <= 0:
            try:
                from trader.us.db.repos import find_recent_sell_ack
                recent_ack = find_recent_sell_ack(symbol=symbol, trade_date=trade_date)
            except Exception as ack_exc:
                logger.warning("[US_ORDER][SELL_NO_ORDERABLE][RECENT_ACK_WARN] symbol=%s err=%s", symbol, ack_exc)
                recent_ack = None
            if recent_ack:
                logger.warning(
                    "[US_ORDER][SELL_NO_ORDERABLE][RECENT_ACK_CLOSED] symbol=%s order_no=%s reason=no_orderable_qty",
                    symbol, recent_ack.get("order_no"),
                )
                return {
                    "status": "OK_EXIT_POSITION_CLOSED",
                    "reason": "no_orderable_qty_after_recent_sell_ack",
                    "symbol": symbol,
                    "side": side,
                    "requires_reconcile": False,
                    "reconciled": True,
                    "intent": intent,
                    "recent_sell_ack": recent_ack,
                }
            logger.error(
                "[US_ORDER][SELL_BLOCKED] symbol=%s reason=no_orderable_qty"
                " holding_qty=%s orderable_qty=%s",
                symbol,
                guard_meta.get("holding_qty"),
                guard_meta.get("orderable_qty"),
            )
            if order_key:
                mark_order_intent_blocked(order_key, reason="no_orderable_qty")
            return {
                "status": "BLOCKED",
                "reason": "no_orderable_qty",
                "symbol": symbol,
                "side": side,
                "qty": qty,
                "intent": intent,
            }

        if sell_qty < qty:
            logger.warning(
                "[US_ORDER][SELL_QTY_CLAMP] symbol=%s old_qty=%d new_qty=%d"
                " holding_qty=%s orderable_qty=%s",
                symbol,
                qty,
                sell_qty,
                guard_meta.get("holding_qty"),
                guard_meta.get("orderable_qty"),
            )
            qty = sell_qty
            intent = {**intent, "qty": sell_qty, "notional_usd": sell_qty * price}
            intent.setdefault("meta", {})
            if isinstance(intent.get("meta"), dict):
                intent["meta"]["sell_qty_clamped"] = True

    if side == "SELL" and broker_pos is not None:
        # The broker snapshot immediately before submit is authoritative.
        # Never infer pre-order holding from available_qty: for partial exits
        # available_qty is the requested leg size, not the account holding.
        intent.setdefault("meta", {})
        intent["pre_order_holding_qty"] = int(broker_holding_qty)
        intent["pre_order_position_qty"] = int(broker_holding_qty)
        intent["pre_order_orderable_qty"] = int(broker_orderable_qty)
        if isinstance(intent.get("meta"), dict):
            intent["meta"].update({
                "pre_order_holding_qty": int(broker_holding_qty),
                "pre_order_position_qty": int(broker_holding_qty),
                "pre_order_orderable_qty": int(broker_orderable_qty),
                "requested_sell_qty": int(qty),
                "expected_post_order_qty": max(0, int(broker_holding_qty) - int(qty)),
                "post_order_expected_qty": max(0, int(broker_holding_qty) - int(qty)),
                "pre_order_position_source": "kis_broker_balance_pre_submit",
            })

    if side == "SELL":
        intent.setdefault("meta", {})
        if isinstance(intent.get("meta"), dict):
            meta = intent["meta"]
            cost_basis = (
                intent.get("avg_cost")
                or intent.get("entry_price")
                or intent.get("avg_price")
                or meta.get("entry_price")
                or meta.get("avg_cost")
                or meta.get("avg_price")
                or (_pos_for_guard.get("avg_cost") if "_pos_for_guard" in locals() else None)
            )
            try:
                cost_basis_float = float(cost_basis) if cost_basis not in (None, "") else 0.0
            except (TypeError, ValueError):
                cost_basis_float = 0.0
            if cost_basis_float > 0:
                meta.setdefault("cost_basis_price_usd", cost_basis_float)
                meta.setdefault("cost_basis_source", "pre_sell_position_snapshot")
                meta.setdefault("pre_sell_avg_cost", cost_basis_float)
                pre_sell_qty = (
                    intent.get("holding_qty")
                    or intent.get("available_qty")
                    or meta.get("holding_qty")
                    or (_pos_for_guard.get("holding_qty") if "_pos_for_guard" in locals() else None)
                )
                if pre_sell_qty not in (None, ""):
                    meta.setdefault("pre_sell_qty", pre_sell_qty)
                meta.setdefault(
                    "pre_sell_position_source",
                    (_pos_for_guard.get("position_source") if "_pos_for_guard" in locals() else None) or "pre_sell_position_snapshot",
                )

    # Persist strategy-decision -> executable-attempt economics before the durable broker boundary.
    intent = annotate_execution_quantity_provenance(
        intent, strategy_requested_qty=strategy_requested_qty, final_qty=qty, price=price
    )

    # NEW/ADD US BUY (and dedicated TQQQ BUY) can be resized by the canonical
    # risk cap or fresh KIS cash. Without pre-I/O finalization the original
    # us_order_intents.qty disagrees with actual us_orders.qty_requested and
    # exact native fill evidence, creating an orphan position the next day.
    # Never rewrite a POST-possible attempt or the signed V2/V3 contract.
    if side == "BUY" and qty != originally_persisted_buy_qty:
        from trader.us.db.repos import finalize_us_buy_intent_pre_submit
        if not finalize_us_buy_intent_pre_submit(intent, trade_date=str(trade_date)):
            logger.critical(
                "[US_BUY][RESIZED_INTENT_FINALIZE_FAILED] symbol=%s initial_qty=%s final_qty=%s broker_submit=0",
                symbol_upper, originally_persisted_buy_qty, qty,
            )
            return {
                "status": "ORDER_DISABLED_BUY_INTENT_FINALIZATION",
                "reason": "resized_original_buy_intent_unverified",
                "broker_submit": False, "retry_order": False, "intent": intent,
            }

    # Last possible fence and durable write occur immediately before the API.
    if context is not None and not context.broker_submit_allowed():
        from trader.us.execution.order_journal import append_order_event
        append_order_event("ORDER_FENCED", intent, context=context, broker_status="ORDER_FENCED_BEFORE_BROKER_SUBMIT")
        return {"status": "ORDER_FENCED_BEFORE_BROKER_SUBMIT", "reason": "stale_cancelled_or_superseded_tick",
                "broker_submit": False, "retry_order": False, "requires_reconcile": False, "intent": intent}
    lifecycle_meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
    if (
        side == "BUY"
        and str(intent.get("strategy_owner") or "").strip().upper() == "US_STANDARD"
        and str(intent.get("position_action") or lifecycle_meta.get("position_action") or "").strip().upper()
        == "ADD_TO_EXISTING_BUY"
        and not (
            intent.get("position_lifecycle_id")
            or lifecycle_meta.get("position_lifecycle_id")
            or intent.get("position_cycle_id")
            or lifecycle_meta.get("position_cycle_id")
        )
    ):
        logger.error(
            "[US_ORDER][LIFECYCLE_INTEGRITY][BLOCK] symbol=%s side=BUY "
            "reason=add_parent_lifecycle_identity_missing",
            symbol_upper,
        )
        return {
            "status": "POLICY_LIFECYCLE_INTEGRITY_MISSING",
            "reason": "add_parent_lifecycle_identity_missing",
            "broker_submit": False,
            "intent": intent,
        }
    if side == "SELL" and not (
        intent.get("position_lifecycle_id")
        or lifecycle_meta.get("position_lifecycle_id")
        or intent.get("position_cycle_id")
        or lifecycle_meta.get("position_cycle_id")
    ):
        logger.error(
            "[US_ORDER][LIFECYCLE_INTEGRITY][BLOCK] symbol=%s side=SELL "
            "reason=position_lifecycle_identity_missing",
            symbol_upper,
        )
        return {
            "status": "POLICY_LIFECYCLE_INTEGRITY_MISSING",
            "reason": "position_lifecycle_identity_missing",
            "broker_submit": False,
            "intent": intent,
        }
    # Fail at the router boundary, BEFORE durable STARTED or claim creation,
    # when the *native* KIS client would refuse the order. Do not weaken or
    # auto-clear DISABLE_REAL_TRADING; also protect direct tick/router callers
    # that did not run the session permission precheck.
    if _native_kis:
        try:
            us_cfg.assert_us_paper_order_allowed()
        except RuntimeError as _permission_exc:
            logger.error(
                "[US_ORDER][KIS_NATIVE_PERMISSION_PRECHECK][BLOCK] "
                "symbol=%s side=%s reason=%s broker_submit=0",
                symbol_upper, side, _permission_exc,
            )
            return {
                "status": "ORDER_DISABLED_NATIVE_KIS_PERMISSION",
                "reason": str(_permission_exc),
                "broker_submit": False,
                "requires_reconcile": False,
                "retry_order": False,
                "intent": intent,
            }

    if side == "BUY" and _native_kis:
        try:
            if not all((order_key, symbol_upper, exchange, intent.get("strategy_owner"),
                        intent.get("strategy_name"), intent.get("submit_attempt_id"))):
                raise ValueError("BUY_INTENT_IDENTITY_INCOMPLETE")
            _capture_native_buy_baseline(intent, kis_client, context)
            intent.update(
                client_order_key=order_key, symbol=symbol, side=side, exchange=exchange,
                order_price=float(f"{price:.2f}"), position_action=position_action,
            )
        except Exception as exc:
            logger.error("[US_ORDER][BUY_PERSISTENCE_CONTRACT][BLOCK] symbol=%s error_type=%s",
                         symbol_upper, type(exc).__name__)
            return {"status": "ORDER_DISABLED_BUY_PERSISTENCE_CONTRACT",
                    "reason": "buy_pre_submit_evidence_unverified", "broker_submit": False,
                    "retry_order": False, "intent": intent}

    try:
        claim_identity = _semantic_action_identity(intent, account_env=account_env)
        if side == "BUY" and _native_kis:
            for field, value in (
                ("broker_account_hash", claim_identity.account_id),
                ("trading_epoch_id", claim_identity.trading_epoch_id),
            ):
                if any(row.get(field) not in (None, "", value) for row in (intent, lifecycle_meta)):
                    raise RuntimeError("BUY_INTENT_SCOPE_MISMATCH")
                intent[field] = value
                lifecycle_meta[field] = value
        _us_claim_scope = None
        _defer_new_buy_scope_check = False
        _defer_existing_sell_scope_check = False
        if (
            os.getenv("WSL_RUN_MARKET", "").strip().upper() == "US"
            and str(intent.get("strategy_owner") or "").upper() == "US_STANDARD"
        ):
            from trader.us.execution.recovery_identity import (
                USRecoveryScope, assert_preexisting_us_claim_scope,
                assert_no_conflicting_us_legacy_stop_claim,
            )
            from trader.us.db.repos import _get_engine_or_none
            _us_claim_scope = USRecoveryScope(
                env=account_env,
                account_id=str(intent.get("broker_account_hash") or ""),
                trading_epoch_id=str(intent.get("trading_epoch_id") or ""),
                portfolio_epoch_id=str(intent.get("portfolio_epoch_id") or ""),
                position_cycle_id=str(intent.get("position_cycle_id") or ""),
                strategy_owner="US_STANDARD",
            )
            if not all(_us_claim_scope.as_dict().values()):
                raise RuntimeError("US_CLAIM_ORIGINAL_SCOPE_UNVERIFIED")
            from trader.us.execution.account_authority import practice_standard_new_buy_fastpath
            # New native practice BUY has no prior position source to bind.
            # Move its exact prior-claim scope check, NOT its identity/claim
            # authority, into the existing atomic outbox transaction below.
            # Hold the row lock until claim + reservation + outbox commit.
            _defer_new_buy_scope_check = (
                _native_kis and not is_existing_position_buy
                and os.getenv("US_ATOMIC_CLAIM_OUTBOX_ENABLED", "0") == "1"
                and practice_standard_new_buy_fastpath(
                    environment=account_env, side=side,
                    strategy_owner=str(intent.get("strategy_owner") or "").upper(),
                    position_action=position_action,
                )
            )
            # A canonical native practice SELL already acquires the same
            # execution claim lock inside the atomic outbox transaction.
            # Re-run all source/SST/scope validators there, keeping the
            # lock until claim/reservation/outbox commit. Legacy recovery
            # has separate restrictions and remains on its original path.
            _defer_existing_sell_scope_check = (
                _native_kis and side == "SELL" and account_env == "practice"
                and _legacy_nine_auto_sell_proof is None
                and (intent.get("meta") or {}).get("us_legacy_forward_management_version")
                    != "US_LEGACY_NINE_V2_SELL_V1"
                and os.getenv("US_ATOMIC_CLAIM_OUTBOX_ENABLED", "0") == "1"
                and os.getenv("US_PRACTICE_STANDARD_SELL_ATOMIC_PRECLAIM_SCOPE", "1") == "1"
            )
            _preclaim_engine = _get_engine_or_none()
            if _preclaim_engine is None:
                raise RuntimeError("US_CLAIM_SCOPE_DB_UNAVAILABLE")
            _defer_existing_sell_scope_check = (
                _defer_existing_sell_scope_check
                and getattr(getattr(_preclaim_engine, "dialect", None), "name", None) == "postgresql"
            )

            def _verify_preclaim_source_and_scope(_preclaim_conn):
                if (
                    (side == "SELL" and _legacy_nine_auto_sell_proof is None)
                    or (side == "BUY" and is_existing_position_buy)
                ):
                    # Same receipt and immutable source immediately before
                    # the claim boundary, not just a caller-supplied cycle.
                    from trader.us.execution.recovery_identity import (
                        bind_existing_standard_order_buy_source,
                    )
                    bind_existing_standard_order_buy_source(
                        intent, conn=_preclaim_conn, scope=_us_claim_scope,
                        raw_account=_raw_account_key,
                    )
                # A prior unknown one-share legacy stop under a fluctuating
                # PnL action key is not a new order entitlement. This checks
                # the same native-verified account/epoch/cycle *before* the
                # new semantic claim can be created.
                _legacy_stop_meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
                if (
                    side == "SELL" and account_env == "practice"
                    and _legacy_stop_meta.get("us_legacy_forward_management_version")
                        == "US_LEGACY_NINE_V2_SELL_V1"
                    and str(intent.get("exit_type") or "") in {
                        "soft_stop_loss", "persistent_soft_stop_full_exit",
                        "hard_stop_loss", "hard_stop_full_exit",
                    }
                ):
                    assert_no_conflicting_us_legacy_stop_claim(
                        _preclaim_conn, scope=_us_claim_scope,
                        prospective_action_key=claim_identity.action_key,
                    )
                assert_preexisting_us_claim_scope(
                    _preclaim_conn, action_key=claim_identity.action_key,
                    scope=_us_claim_scope,
                )
            if not (_defer_new_buy_scope_check or _defer_existing_sell_scope_check):
                with _preclaim_engine.begin() as _preclaim_conn:
                    _verify_preclaim_source_and_scope(_preclaim_conn)
        from trader.us.db.repos import claim_execution_action, record_execution_action_observation
        # Stage A: persist the Claim and an immutable PRE-SUBMIT DB outbox
        # marker atomically.  The existing fsync journal below still proves
        # progression toward the HTTP boundary; this marker alone NEVER
        # proves KIS submission, ACK, or fill.  Default OFF until cutover.
        _atomic_claim_outbox = (
            os.getenv("US_ATOMIC_CLAIM_OUTBOX_ENABLED", "0") == "1"
            and account_env == "practice" and _native_kis
        )
        # The native TP post-quote gate receives this even when account-wide
        # reservations are OFF. Never leave the boundary's authority unbound.
        _account_authority = None
        _account_lease = None
        if (
            os.getenv("US_ACCOUNT_RESERVATION_MODE", "OFF") == "ENFORCE"
            and not _atomic_claim_outbox
        ):
            raise RuntimeError("US_RESERVATION_REQUIRES_ATOMIC_CLAIM_OUTBOX_PRACTICE_NATIVE")
        if _atomic_claim_outbox:
            from datetime import datetime as _utc_datetime, timezone as _utc_timezone
            from uuid import uuid4 as _outbox_uuid4
            from trader.us.db.repos import _get_engine_or_none, append_us_order_event
            _outbox_engine = _get_engine_or_none()
            if _outbox_engine is None:
                raise RuntimeError("US_ATOMIC_CLAIM_OUTBOX_DB_UNAVAILABLE")
            _outbox_attempt = str(intent["submit_attempt_id"])
            _account_reservation_required = (
                os.getenv("US_ACCOUNT_RESERVATION_MODE", "OFF") == "ENFORCE"
            )
            _account_authority = None
            _account_lease = None
            if _account_reservation_required:
                from trader.us.db.repos import _us_execution_claim_scope
                from trader.us.execution.account_authority import AccountExecutionAuthority
                _mode=os.getenv("US_RECONCILE_WORKER_MODE", "LEGACY")
                _scoped_worker = None
                _use_worker_scope = (
                    _mode == "WORKER" and account_env == "practice"
                    and str(os.getenv("WSL_RUN_MARKET") or "").strip().upper() == "US"
                    and os.getenv("KIS_ENV") == "practice"
                    and os.getenv("US_STAGE4_PROCESS_PROOF_REQUIRED") == "1"
                    and getattr(getattr(_outbox_engine, "dialect", None), "name", None) == "postgresql"
                    and os.getenv("US_STAGE4_PRECLAIM_SCOPE_FROM_WORKER", "1") == "1"
                )
                if _use_worker_scope:
                    # Reuse only the current unique epoch/account selected
                    # in this SAME fresh Stage4 read, for this immediate
                    # claim/lease construction. Every later worker/claim/
                    # reservation gate remains fresh and independent.
                    from trader.us.execution.authoritative_reconcile_worker import read_worker_health
                    _scoped_worker = read_worker_health(env=account_env, include_scope=True)
                    _account_scope = _scoped_worker.get("reservation_scope")
                    if (not isinstance(_account_scope, dict)
                            or _account_scope.get("env") != claim_identity.env
                            or _account_scope.get("account_id") != claim_identity.account_id
                            or _account_scope.get("trading_epoch_id") != claim_identity.trading_epoch_id
                            or _account_scope.get("market") != "US"):
                        raise RuntimeError("US_PRECLAIM_SCOPED_WRITER_IDENTITY_MISMATCH")
                else:
                    _account_scope = _us_execution_claim_scope()
                if _mode=="RESERVATION_ONLY":
                    from trader.us.execution.reservation_reconcile_worker import (
                        assert_fresh_reservation_worker,
                    )
                    assert_fresh_reservation_worker(
                        trade_date=str(trade_date),
                        session_run_id=str(
                            intent.get("session_run_id")
                            or getattr(context, "session_run_id", "") or ""
                        ),
                        env=_account_scope["env"],
                        account_fingerprint=_account_scope["account_id"],
                        trading_epoch_id=_account_scope["trading_epoch_id"],
                    )
                elif _mode=="WORKER":
                    # Never trust a stale writer, an earlier execution epoch or
                    # the wrong broker account at the actual submit boundary.
                    from trader.us.execution.authoritative_reconcile_worker import read_worker_health
                    _worker=(
                        _scoped_worker if _scoped_worker is not None
                        else read_worker_health(env=_account_scope["env"])
                    )
                    if (_worker.get("reconcile_status") not in {"OK","WARN"}
                            or _worker.get("replay_status") not in {
                                "OK","RECOVERED","NO_ACTIVE_CLAIMS",
                        "WARN","PARTIAL","UNRESOLVED",
                            }):
                        raise RuntimeError("US_STAGE4_RECONCILE_NOT_VERIFIED")
                else:
                    raise RuntimeError("US_RESERVATION_WORKER_MODE_NOT_ACTIVE")
                _account_authority = AccountExecutionAuthority(
                    _outbox_engine,
                    env=_account_scope["env"],
                    account_fingerprint=_account_scope["account_id"],
                    trading_epoch_id=_account_scope["trading_epoch_id"],
                )
                _account_lease = _account_authority.acquire_lease(
                    holder_id="route:" + _outbox_attempt, ttl_seconds=30,
                )
            try:
                with _outbox_engine.begin() as _outbox_conn:
                    if _defer_new_buy_scope_check or _defer_existing_sell_scope_check:
                        # Exact same original proof and locked scope checks,
                        # now immediately before claim in the same transaction.
                        # No cached source, no dropped legacy guard, no lock
                        # spanning a broker call.
                        if _preclaim_engine is not _outbox_engine:
                            raise RuntimeError("US_CLAIM_SCOPE_DB_CHANGED")
                        _verify_preclaim_source_and_scope(_outbox_conn)
                    claim = claim_execution_action(
                        claim_identity,
                        attempt_id=_outbox_attempt,
                        requested_qty=qty,
                        fresh_validation=True,
                        client_order_key=str(order_key or ""),
                        _conn=_outbox_conn,
                    )
                    if claim.acquired:
                        if _us_claim_scope is not None:
                            from trader.us.execution.recovery_identity import persist_us_claim_scope
                            persist_us_claim_scope(
                                _outbox_conn, action_key=claim.action_key,
                                scope=_us_claim_scope,
                            )
                        if _account_reservation_required:
                            _account_authority.reserve(
                                lease=_account_lease,
                                action_key=_outbox_attempt,
                                strategy_owner=str(
                                    intent.get("strategy_owner")
                                    or lifecycle_meta.get("strategy_owner") or ""
                                ).strip().upper(),
                                symbol=symbol_upper,
                                side=side,
                                qty=qty,
                                price_usd=(
                                    float(price)
                                    * float(os.getenv("US_BROKER_ORDERABLE_CASH_SAFETY_BUFFER", "1.01"))
                                    if side == "BUY" else float(price)
                                ),
                                broker_cash_usd=broker_cash if side == "BUY" else None,
                                broker_available_shares=broker_orderable_qty if side == "SELL" else None,
                                position_action=str(
                                    intent.get("position_action")
                                    or lifecycle_meta.get("position_action") or ""
                                ),
                                _conn=_outbox_conn,
                            )
                        _outbox_event = {
                            "event_id": str(_outbox_uuid4()),
                            "trade_date": str(trade_date),
                            "event_type": "BROKER_CLAIM_PREPARED",
                            "event_timestamp": _utc_datetime.now(_utc_timezone.utc).isoformat(),
                            "session": str(intent.get("session") or getattr(context, "session", "") or ""),
                            "session_run_id": str(intent.get("session_run_id") or getattr(context, "session_run_id", "") or ""),
                            "tick_id": str(intent.get("tick_id") or getattr(context, "tick_id", "") or ""),
                            "client_order_key": str(order_key or ""),
                            "submit_attempt_id": _outbox_attempt,
                            "symbol": symbol_upper,
                            "side": side,
                            "requested_qty": int(qty),
                            "raw_broker_order_no": None,
                            "canonical_broker_order_no": None,
                            "position_lifecycle_id": str(intent.get("position_lifecycle_id") or lifecycle_meta.get("position_lifecycle_id") or ""),
                            "profit_capture_stage": str(lifecycle_meta.get("profit_capture_stage") or ""),
                            "cumulative_filled_qty": 0,
                            "payload": {
                                "execution_action_key": claim.action_key,
                                "strategy_owner": str(intent.get("strategy_owner") or lifecycle_meta.get("strategy_owner") or ""),
                                "submission_status": "NOT_YET_AT_HTTP_BOUNDARY",
                                **({"buy_intent": dict(intent)} if side == "BUY" else {}),
                            },
                            "idempotency_key": "us-claim-prepared:" + _outbox_attempt,
                        }
                        if append_us_order_event(_outbox_event, _conn=_outbox_conn) is not True:
                            raise RuntimeError("US_ATOMIC_CLAIM_OUTBOX_WRITE_FAILED")
            finally:
                if _account_lease is not None:
                    _account_authority.release_lease(lease=_account_lease)
        else:
            claim = claim_execution_action(
                claim_identity,
                attempt_id=intent["submit_attempt_id"],
                requested_qty=qty,
                fresh_validation=True,
                client_order_key=str(order_key or ""),
            )
        if _us_claim_scope is not None and claim.acquired and not _atomic_claim_outbox:
            # Independent transaction is still entirely before native KIS HTTP.
            # Any failure leaves the Claim fenced for audit, never a submit.
            from trader.us.execution.recovery_identity import persist_us_claim_scope
            with _preclaim_engine.begin() as _claim_scope_conn:
                persist_us_claim_scope(
                    _claim_scope_conn, action_key=claim.action_key,
                    scope=_us_claim_scope,
                )
        if not claim.acquired:
            claim_remainder_audit = None
            if str(claim.reason or "") == "remaining_target_qty_mismatch":
                try:
                    from trader.us.db.repos import inspect_us_execution_claim_remainder
                    from trader.us.runner.claim_route_health import classify_claim_remainder_conflict
                    claim_proof = inspect_us_execution_claim_remainder(
                        action_key=claim.action_key, trade_date=str(trade_date),
                        env=account_env,
                    )
                    claim_remainder_audit = classify_claim_remainder_conflict(
                        qty, claim_proof,
                    )
                except Exception as claim_probe_exc:
                    claim_remainder_audit = {
                        "reason": "CLAIM_DB_PROOF_UNVERIFIED",
                        "safe_to_auto_retry": False,
                        "action": "RECONCILE_KIS_AND_CLAIM_READ_ONLY",
                    }
                    logger.warning(
                        "[US_ORDER][EXECUTION_CLAIM][AUDIT_UNVERIFIED] type=%s",
                        type(claim_probe_exc).__name__,
                    )
                logger.warning(
                    "[US_ORDER][EXECUTION_CLAIM][REMAINDER_AUDIT] symbol=%s "
                    "reason=%s attempted=%s remaining=%s auto_retry=0",
                    symbol_upper, claim_remainder_audit.get("reason"),
                    qty, claim_remainder_audit.get("persisted_remaining_qty"),
                )
            logger.error(
                "[US_ORDER][EXECUTION_CLAIM][BLOCK] action_key=%s reason=%s",
                claim.action_key, claim.reason,
            )
            return {
                "status": "ORDER_FENCED_UNRESOLVED_ACTION",
                "reason": claim.reason,
                "execution_action_key": claim.action_key,
                "claim_remainder_audit": claim_remainder_audit,
                "broker_submit": False,
                "retry_order": False,
                "requires_reconcile": True,
                "intent": intent,
            }
        _route_latency.mark("claim_prepared")
        intent.setdefault("meta", {})["execution_action_key"] = claim.action_key
        if (
            side == "SELL"
            and str(intent.get("strategy_owner") or "").upper() == "US_STANDARD"
            and (intent.get("meta") or {}).get("tp_pending_deferred_to_claim") is True
        ):
            # No PENDING reservation existed before this point: any failure
            # before Claim acquisition leaves only an intent, never a stranded
            # TP stage. A durable Claim plus an exact scoped stage are required
            # before any broker-send event or HTTP access.
            try:
                from trader.us.db.repos import reserve_us_profit_capture_stage_after_claim
                from trader.us.profit_capture import tp_stage_lifecycle_from_order_proof
                _claim_tp_meta = intent.get("meta") or {}
                _claim_tp_stage = str(_claim_tp_meta.get("profit_capture_stage") or "").lower()
                _claim_tp_cycle = tp_stage_lifecycle_from_order_proof(
                    str(intent.get("position_lifecycle_id") or _claim_tp_meta.get("position_lifecycle_id") or ""),
                    _claim_tp_meta, client_order_key=str(order_key or ""),
                )
                _claim_tp_reserved = reserve_us_profit_capture_stage_after_claim(
                    trade_date=str(trade_date), symbol=symbol_upper,
                    stage=_claim_tp_stage, position_lifecycle_id=_claim_tp_cycle,
                    client_order_key=str(order_key or ""),
                    attempt_id=str(intent.get("submit_attempt_id") or ""),
                    action_key=claim.action_key,
                    qty=int(qty), notional_usd=float(qty * price),
                    limit_price_usd=float(price),
                    intent_meta=dict(intent.get("meta") or {}),
                )
            except Exception as _tp_reserve_exc:
                _claim_tp_reserved = False
                logger.error(
                    "[US_PROFIT_CAPTURE][CLAIM_STAGE_RESERVE_FAILED] symbol=%s "
                    "type=%s action=ABORT_BEFORE_HTTP",
                    symbol_upper, type(_tp_reserve_exc).__name__,
                )
            if not _claim_tp_reserved:
                # No TP is released here: the exact same attempt is finalized
                # pre-HTTP, and the next eligible tick may rebuild a decision.
                # A failed abort event or Claim release is UNKNOWN and fenced.
                _tp_abort_ok = False
                _tp_claim_released = False
                try:
                    from trader.us.execution.order_journal import append_order_event
                    append_order_event(
                        "BROKER_SUBMIT_ABORTED_PRE_IO", intent, context=context,
                        broker_status="TP_CLAIM_STAGE_RESERVATION_FAILED",
                        require_db=_native_kis,
                    )
                    _tp_abort_ok = True
                except Exception:
                    logger.exception("[US_PROFIT_CAPTURE][CLAIM_RESERVE_ABORT_JOURNAL_UNAVAILABLE]")
                try:
                    from trader.us.db.repos import release_execution_action_before_submit
                    release_execution_action_before_submit(
                        claim_identity, attempt_id=intent["submit_attempt_id"],
                    )
                    _tp_claim_released = True
                except Exception:
                    logger.exception("[US_PROFIT_CAPTURE][CLAIM_RESERVE_RELEASE_FAILED]")
                if order_key:
                    mark_order_intent_blocked(order_key, reason="tp_stage_claim_reservation_failed_before_http")
                return {
                    "status": "ORDER_DISABLED_TP_STAGE_RESERVATION_FAILED",
                    "broker_submit": False, "retry_order": False,
                    "requires_reconcile": not (_tp_abort_ok and _tp_claim_released),
                    "intent": intent,
                }
            intent.setdefault("meta", {})["tp_claim_stage_reserved"] = True
            logger.info(
                "[US_PROFIT_CAPTURE][CLAIM_STAGE_RESERVED] symbol=%s stage=%s "
                "key=%s action=ALLOW_PRE_HTTP_GUARDS",
                symbol_upper, _claim_tp_stage, str(order_key or ""),
            )
    except Exception as exc:
        logger.critical("[US_ORDER][EXECUTION_CLAIM][UNAVAILABLE] broker_submit=blocked err=%s", exc)
        return {
            "status": "ORDER_DISABLED_DURABLE_LEDGER_UNAVAILABLE",
            "reason": "execution_claim_unavailable",
            "execution_integrity_error": str(exc),
            "broker_submit": False,
            "retry_order": False,
            "intent": intent,
        }

    _native_tp_preio_conflict_code = None
    def _record_claim_observation(
        state: str, filled_qty: int | None, *, authoritative: bool,
    ) -> str | None:
        nonlocal _native_tp_preio_conflict_code
        _native_tp_created_boundary = False
        try:
            _native_tp_created_boundary = (
                state == "SUBMITTED" and _native_kis and account_env == "practice"
                and side == "SELL"
                and str(intent.get("strategy_owner") or lifecycle_meta.get("strategy_owner") or "").upper()=="US_STANDARD"
                and (intent.get("meta") or {}).get("tp_pending_deferred_to_claim") is True
            )
            record_execution_action_observation(
                claim_identity, attempt_id=intent["submit_attempt_id"],
                state=state, cumulative_filled_qty=filled_qty,
                authoritative=authoritative,
                **({"_native_us_tp_pre_io":{"client_order_key":str(order_key or ""),
                                           "requested_qty":int(qty)}} if _native_tp_created_boundary else {}),
            )
            return None
        except Exception as exc:
            if (_native_tp_created_boundary and str(exc) in {
                "US_TP_NATIVE_SUBMIT_ACTION_FENCED",
                "US_TP_NATIVE_SUBMIT_ATTEMPT_FENCED",
                "US_TP_NATIVE_SUBMIT_HISTORY_UNVERIFIED",
                "US_TP_NATIVE_SUBMIT_PRIOR_HISTORY_FENCED",
            }):
                # Current callback has not issued HTTP. That does NOT prove
                # the contradictory previous/foreign Attempt never reached KIS.
                _native_tp_preio_conflict_code = str(exc)
            logger.exception(
                "[US_ORDER][EXECUTION_CLAIM][OBSERVATION_FAILED] action_key=%s state=%s",
                claim.action_key, state,
            )
            return f"{type(exc).__name__}: {exc}"

    from trader.us.execution.order_journal import append_order_event
    _native_tp_claimed = bool(
        _native_kis and side == "SELL"
        and (intent.get("meta") or {}).get("tp_claim_stage_reserved") is True
    )
    _require_native_submit_journal = bool(
        _native_kis and (side == "BUY" or _native_tp_claimed)
    )
    try:
        append_order_event("BROKER_SUBMIT_STARTED", intent, context=context,
                           require_db=_require_native_submit_journal)
    except Exception as exc:
        # No native KIS order call is reachable when STARTED journaling fails.
        # Still, a TP stage may already have been reserved after Claim.
        # Persist an exact pre-I/O abort before attempting the Claim release;
        # if either proof fails, leave that stage PENDING for AM/Close audit.
        _journal_abort_saved = False
        _claim_released = False
        _tp_released = False
        try:
            append_order_event(
                "BROKER_SUBMIT_ABORTED_PRE_IO", intent, context=context,
                broker_status="DURABLE_STARTED_JOURNAL_FAILED_BEFORE_HTTP",
                require_db=_require_native_submit_journal,
            )
            _journal_abort_saved = True
        except Exception:
            logger.exception(
                "[US_ORDER][STARTED_JOURNAL_ABORT_PROOF_FAILED] action_key=%s",
                claim.action_key,
            )
        try:
            from trader.us.db.repos import release_execution_action_before_submit
            release_execution_action_before_submit(
                claim_identity, attempt_id=intent["submit_attempt_id"],
            )
            _claim_released = True
        except Exception:
            logger.exception("[US_ORDER][EXECUTION_CLAIM][PRE_SUBMIT_RELEASE_FAILED] action_key=%s", claim.action_key)
        if (_journal_abort_saved and _claim_released and side == "SELL"
                and (intent.get("meta") or {}).get("tp_claim_stage_reserved") is True):
            try:
                from trader.us.db.repos import release_us_profit_capture_pre_http_abort
                from trader.us.profit_capture import tp_stage_lifecycle_from_order_proof
                _tp_cycle = tp_stage_lifecycle_from_order_proof(
                    str(intent.get("position_lifecycle_id") or ""),
                    intent.get("meta"), client_order_key=str(order_key or ""),
                )
                _tp_released = release_us_profit_capture_pre_http_abort(
                    trade_date=str(trade_date), symbol=symbol_upper,
                    stage=str((intent.get("meta") or {}).get("profit_capture_stage") or ""),
                    position_lifecycle_id=_tp_cycle,
                    client_order_key=str(order_key or ""),
                )
            except Exception:
                logger.exception("[US_PROFIT_CAPTURE][STARTED_JOURNAL_TP_RELEASE_FAILED]")
        _tp_needs_proof = (
            side == "SELL"
            and (intent.get("meta") or {}).get("tp_claim_stage_reserved") is True
            and not _tp_released
        )
        logger.critical(
            "[US_ORDER][JOURNAL_FAILED] broker_submit=blocked error_type=%s "
            "abort_saved=%d claim_released=%d tp_released=%d",
            type(exc).__name__, int(_journal_abort_saved),
            int(_claim_released), int(_tp_released),
        )
        return {
            "status": "ORDER_DISABLED_DURABLE_LEDGER_UNAVAILABLE",
            "reason": "durable_journal_write_failed", "broker_submit": False,
            "retry_order": False,
            "requires_reconcile": (
                not _journal_abort_saved or not _claim_released or _tp_needs_proof
            ),
            "tp_stage_released_pre_io": _tp_released,
            "intent": intent,
        }
    if context is not None and not context.broker_submit_allowed():
        abort_journal_error = None
        try:
            append_order_event(
                "BROKER_SUBMIT_ABORTED_BEFORE_BOUNDARY",
                intent,
                context=context,
                broker_status="US_TICK_AUTHORITY_EXPIRED_BEFORE_HTTP",
                require_db=_require_native_submit_journal,
            )
        except Exception as exc:
            abort_journal_error = exc
            logger.critical("[US_ORDER][SUBMIT_ABORT_JOURNAL_FAILED] broker_submit=blocked error=%s", exc)
        release_error = None
        try:
            from trader.us.db.repos import release_execution_action_before_submit
            release_execution_action_before_submit(
                claim_identity, attempt_id=intent["submit_attempt_id"],
            )
        except Exception as exc:
            release_error = exc
            logger.exception(
                "[US_ORDER][EXECUTION_CLAIM][PRE_BOUNDARY_RELEASE_FAILED] action_key=%s",
                claim.action_key,
            )
        # A matching claimed TP stage is released only after the *actual*
        # before-boundary abort is durable and the Claim has been released.
        # If proof is missing, the original stage remains fenced.
        _tp_boundary_released = False
        if (side == "SELL" and not abort_journal_error and release_error is None
                and (intent.get("meta") or {}).get("tp_claim_stage_reserved") is True):
            try:
                from trader.us.db.repos import release_us_profit_capture_pre_http_abort
                from trader.us.profit_capture import tp_stage_lifecycle_from_order_proof
                _tp_cycle = tp_stage_lifecycle_from_order_proof(
                    str(intent.get("position_lifecycle_id") or ""),
                    intent.get("meta"), client_order_key=str(order_key or ""),
                )
                _tp_boundary_released = release_us_profit_capture_pre_http_abort(
                    trade_date=str(trade_date), symbol=symbol_upper,
                    stage=str((intent.get("meta") or {}).get("profit_capture_stage") or ""),
                    position_lifecycle_id=_tp_cycle,
                    client_order_key=str(order_key or ""),
                )
                if not _tp_boundary_released:
                    release_error = RuntimeError("TP_BEFORE_BOUNDARY_RELEASE_UNVERIFIED")
            except Exception as exc:
                release_error = exc
                logger.exception("[US_PROFIT_CAPTURE][PRE_BOUNDARY_RELEASE_FAILED]")
        # A release alone is not a terminal intent: the exact DB abort proof,
        # released claim, and lack of broker evidence must agree.
        if (side == "BUY" and _native_kis and not abort_journal_error
                and release_error is None
                and str(intent.get("strategy_owner") or "").upper() == "US_STANDARD"
                and str(intent.get("position_action") or "").upper() == "NEW_POSITION_BUY"
                and isinstance((intent.get("meta") or {}).get("us_entry_opportunity_v1"), dict)):
            from trader.us.db.repos import close_proven_unsent_us_buy_intent
            if not close_proven_unsent_us_buy_intent(
                client_order_key=str(order_key or ""),
                attempt_id=str(intent["submit_attempt_id"]),
                trade_date=str(trade_date),
                failure_code="US_TICK_AUTHORITY_EXPIRED_BEFORE_HTTP",
            ):
                release_error = RuntimeError("US_PRE_IO_INTENT_CLOSE_UNVERIFIED")
        integrity_errors = [
            type(error).__name__ for error in (abort_journal_error, release_error)
            if error is not None
        ]
        return {
            "status": (
                "ORDER_FENCED_BEFORE_BROKER_SUBMIT"
                if release_error is None
                else "ORDER_DISABLED_EXECUTION_CLAIM_RELEASE_FAILED"
            ),
            "reason": "tick_authority_expired_before_broker_submit",
            "execution_integrity_error": "; ".join(integrity_errors) or None,
            "execution_action_key": claim.action_key,
            "broker_submit": False,
            "retry_order": release_error is None,
            "requires_reconcile": release_error is not None,
            "tp_stage_released_pre_io": _tp_boundary_released,
            "intent": intent,
        }
    _route_latency.mark("submit_ready")
    logger.info("[US_ORDER][SUBMIT] symbol=%s side=%s qty=%s price=%.4f", symbol, side, qty, price)
    logger.info(
        "[US_ORDER_SUBMIT_ATTEMPT] symbol=%s side=%s qty=%s limit_price=%.4f notional=%.4f",
        symbol,
        side,
        qty,
        price,
        float(intent.get("notional_usd") or (float(qty) * float(price) if price else 0.0)),
    )

    # ── KIS 주문 호출 (KIS ACK) ───────────────────────────────────────────
    # 중요: KIS ACK과 DB ACK을 반드시 분리한다.
    # KIS 주문 성공 후 DB 저장 실패는 REJECT가 아니라 ACK_DB_FAILED이다.
    order_no: str | None = None
    resp: Any = None
    _http_boundary_mono: float | None = None
    from trader.us.execution.kis_us_client import KisUSPreSubmitError

    def _mark_broker_submit_boundary() -> None:
        nonlocal _http_boundary_mono
        _route_latency.mark("pre_http_callback_started")
        # The first Stage4 check occurs before claim reservation. It is not
        # sufficient: rate limiting, journal I/O and account leases may take
        # time before the *actual* KIS POST boundary. Recheck broker evidence
        # here, while a pre-HTTP failure is still provably safe to release.
        if os.getenv("US_RECONCILE_WORKER_MODE", "LEGACY") == "WORKER":
            try:
                from trader.us.execution.authoritative_reconcile_worker import read_worker_health
                _latest_worker = read_worker_health(env=account_env)
                if (_latest_worker.get("reconcile_status") not in {"OK", "WARN"}
                        or _latest_worker.get("replay_status") not in {
                            "OK", "RECOVERED", "NO_ACTIVE_CLAIMS",
                            "WARN", "PARTIAL", "UNRESOLVED",
                        }):
                    raise RuntimeError("US_STAGE4_RECONCILE_NOT_VERIFIED")
            except Exception as _stage4_exc:
                raise KisUSPreSubmitError(
                    "US_STAGE4_WRITER_FENCED_BEFORE_HTTP"
                ) from _stage4_exc
        if os.getenv("US_ACCOUNT_RESERVATION_MODE", "OFF") == "ENFORCE":
            # The planned hold may have been revoked by a different process
            # after atomic creation. Re-check the exact account/owner/Attempt
            # against durable state *just before* native KIS HTTP starts.
            try:
                _account_authority.assert_reserved_submit_authority(
                    attempt_id=str(intent["submit_attempt_id"]),
                    client_order_key=str(order_key or ""),
                    strategy_owner=str(
                        intent.get("strategy_owner")
                        or lifecycle_meta.get("strategy_owner") or ""
                    ).strip().upper(),
                    symbol=symbol_upper, side=side, qty=qty,
                )
            except Exception as _reservation_exc:
                raise KisUSPreSubmitError(
                    "US_ACCOUNT_RESERVATION_FENCED_BEFORE_HTTP"
                ) from _reservation_exc
        if (side == "SELL"
                and (intent.get("meta") or {}).get("tp_pending_deferred_to_claim") is True):
            try:
                from trader.us.db.repos import verify_us_tp_claim_stage_at_http_boundary
                from trader.us.profit_capture import tp_stage_lifecycle_from_order_proof
                _boundary_meta = intent.get("meta") or {}
                _boundary_cycle = tp_stage_lifecycle_from_order_proof(
                    str(intent.get("position_lifecycle_id") or ""),
                    _boundary_meta, client_order_key=str(order_key or ""),
                )
                if not verify_us_tp_claim_stage_at_http_boundary(
                    trade_date=str(trade_date), symbol=symbol_upper,
                    stage=str(_boundary_meta.get("profit_capture_stage") or ""),
                    position_lifecycle_id=_boundary_cycle,
                    client_order_key=str(order_key or ""),
                    attempt_id=str(intent.get("submit_attempt_id") or ""),
                    action_key=claim.action_key,
                ):
                    raise RuntimeError("TP_STAGE_OR_CLAIM_STALE_BEFORE_HTTP")
            except Exception as _boundary_stage_exc:
                raise KisUSPreSubmitError(
                    "US_TP_STAGE_CLAIM_FENCED_BEFORE_HTTP"
                ) from _boundary_stage_exc
        # The tick may be cancelled while KIS's own rate limiter waits or
        # while a reservation/health query runs. Do not submit after its
        # absolute deadline or after durable session authority has changed.
        if context is not None and not context.broker_submit_allowed():
            raise KisUSPreSubmitError("US_TICK_AUTHORITY_EXPIRED_BEFORE_HTTP")
        # Price-aware BUY gate has a SECOND check at the native KIS HTTP
        # boundary. Never use old 10:00 confirmation after 10:05, and never
        # submit above the signed maximum entry price. Only one bounded
        # collector IPC read; NO KIS HTTP round-trip and NO impact on SELL.
        if (
            side == "BUY"
            and symbol_upper != "TQQQ"
            and str(intent.get("position_action") or "") == "NEW_POSITION_BUY"
            and str(intent.get("strategy_owner") or "US_STANDARD").upper() == "US_STANDARD"
            and os.getenv("US_ENTRY_OPPORTUNITY_MODE", "SHADOW").upper() == "ENFORCE"
            and str(
                intent.get("entry_style_selected") or intent.get("entry_style")
                or (intent.get("meta") or {}).get("entry_style_selected") or ""
            ).upper() not in {"ENTRY_VCP", "VCP", "ENTRY_VCP_CONFIRMED"}
        ):
            from trader.us.entry_timing.opportunity import (
                effective_mode, pre_submit_timing_check,
            )
            if effective_mode() != "ENFORCE":
                raise KisUSPreSubmitError("US_ENTRY_TIMING_POLICY_NOT_APPROVED")
            _timing_quote = None
            if os.getenv("US_WS_COLLECTOR_ENABLED", "0") == "1":
                try:
                    from trader.marketdata.us_ws_collector import get_quote
                    _timing_quote = get_quote(
                        symbol_upper, exchange, env=account_env,
                        max_age_sec=5, timeout_sec=0.12,
                    )
                except (OSError, ValueError, RuntimeError) as _quote_exc:
                    logger.warning(
                        "[US_ORDER][TIMING_WS_UNAVAILABLE] symbol=%s error_type=%s",
                        symbol_upper, type(_quote_exc).__name__,
                    )
            _timing_pass, _timing_reason = pre_submit_timing_check(
                intent, now_epoch=time.time(), fresh_ws_quote=_timing_quote,
            )
            if not _timing_pass:
                logger.warning(
                    "[US_ORDER][TIMING_PRE_HTTP_BLOCK] symbol=%s reason=%s broker_submit=0",
                    symbol_upper, _timing_reason,
                )
                raise KisUSPreSubmitError("US_ENTRY_" + _timing_reason)
            logger.info(
                "[US_ORDER][TIMING_PRE_HTTP_PASS] symbol=%s order_limit=%s",
                symbol_upper, intent.get("limit_price"),
            )
        # The portfolio giveback SELL must not be undone by an immediate
        # momentum/pullback/BREAKOUT BUY. Treat the signed episode as a shared
        # US_STANDARD buying-power reduction, NOT a replacement for individual
        # strategy eligibility. The guard is checked at native POST, so earlier
        # decision/claim latency cannot bypass a newly triggered episode.
        if (
            side == "BUY"
            and str(
                intent.get("strategy_owner")
                or (
                    intent.get("meta", {}).get("strategy_owner")
                    if isinstance(intent.get("meta"), dict) else ""
                )
                or ""
            ).upper() == "US_STANDARD"
            and (
                os.getenv("US_PORTFOLIO_GUARD_ACTIVE", "0") == "1"
                or os.getenv("US_PORTFOLIO_GUARD_REENTRY_GUARD_ENABLED", "0") == "1"
            )
        ):
            try:
                from datetime import datetime as _guard_dt, timezone as _guard_tz
                from decimal import Decimal as _GuardDecimal
                from trader.us.portfolio_profit_guard_store import (
                    assert_portfolio_guard_reentry_budget,
                )
                assert_portfolio_guard_reentry_budget(
                    intent,
                    order_notional_usd=(_GuardDecimal(str(price)) * qty),
                    now=_guard_dt.now(_guard_tz.utc),
                )
            except Exception as _reentry_exc:
                logger.error(
                    "[US_PORT_GUARD][BUY_REENTRY_FENCED] symbol=%s reason_type=%s",
                    symbol_upper, type(_reentry_exc).__name__,
                )
                raise KisUSPreSubmitError(
                    "US_PORT_GUARD_REENTRY_UNVERIFIED_BEFORE_HTTP"
                ) from _reentry_exc

        # A portfolio-level SELL has its own authorization contract, separate
        # from every original BUY V2/V3 and the discretionary TP path.
        # Re-prove this EXACT policy/action/native quote at the real KIS
        # pre-HTTP callback (after rate-limiter / Stage4 / claim latency).
        if side == "SELL" and str(intent.get("exit_type") or "") == "portfolio_profit_guard":
            try:
                from datetime import datetime as _dt_now, timezone as _tz_now
                from decimal import Decimal as _Decimal
                from trader.us.portfolio_profit_guard_store import (
                    assert_portfolio_guard_native_pre_http,
                )
                assert_portfolio_guard_native_pre_http(
                    intent, now=_dt_now.now(_tz_now.utc),
                    actual_qty=qty, actual_limit_price=_Decimal(str(price)),
                    kis_client=kis_client,
                )
            except Exception as _guard_exc:
                logger.error(
                    "[US_PORT_GUARD][NATIVE_POST_FENCED] symbol=%s reason_type=%s",
                    symbol_upper, type(_guard_exc).__name__,
                )
                raise KisUSPreSubmitError(
                    "US_PORT_GUARD_POLICY_OR_STAGE_UNVERIFIED_BEFORE_HTTP"
                ) from _guard_exc
        # Verify Stage4 before the potentially slow final TP quote GET; the
        # SUBMITTED transition now occurs only after CREATED-only gates pass.
        # A slow DB write can push that evidence past the strict 30-second
        # validity window. Re-check AFTER the write and BEFORE native HTTP.
        # A failed final check is still pre-I/O: journal an abort and release
        # the attempt through the existing proven-unsent path, never retry
        # an ambiguous broker submission.
        if os.getenv("US_RECONCILE_WORKER_MODE", "LEGACY") == "WORKER":
            try:
                from trader.us.execution.authoritative_reconcile_worker import read_worker_health
                _stage4_final = read_worker_health(env=account_env)
                if (_stage4_final.get("reconcile_status") not in {"OK", "WARN"}
                        or _stage4_final.get("replay_status") not in {
                            "OK", "RECOVERED", "NO_ACTIVE_CLAIMS",
                            "WARN", "PARTIAL", "UNRESOLVED",
                        }):
                    raise RuntimeError("US_STAGE4_RECONCILE_NOT_VERIFIED")
            except Exception as _final_stage4_exc:
                logger.warning(
                    "[US_ORDER][STAGE4][FINAL_PRE_HTTP_FENCED] "
                    "symbol=%s side=%s attempt=%s type=%s reason_code=%s",
                    symbol_upper, side, intent["submit_attempt_id"],
                    type(_final_stage4_exc).__name__,
                    safe_stage4_pre_http_failure_cause(_final_stage4_exc),
                )
                raise KisUSPreSubmitError(
                    "US_STAGE4_WRITER_FENCED_BEFORE_HTTP"
                ) from _final_stage4_exc
        if _legacy_nine_auto_sell_proof is not None:
            # AFTER claim/outbox persistence and worker authority, BEFORE
            # the native KIS HTTP and final TP quote/claim fence.
            from trader.us.execution.us_legacy_nine_active_sell import (
                recheck_legacy_nine_sell_before_http,
            )
            _legacy_ok, _legacy_why = recheck_legacy_nine_sell_before_http(
                intent, kis_client=kis_client,
                proof=_legacy_nine_auto_sell_proof, qty=qty,
            )
            if not _legacy_ok:
                raise KisUSPreSubmitError(
                    "US_LEGACY_NINE_PRE_HTTP_KIS_FENCED:" + _legacy_why
                )
        # Price and stage were evaluated earlier in the Tick. If Stage4,
        # database or rate-limit delays made that TP decision obsolete,
        # abort strictly BEFORE KIS HTTP. The proven-unsent journal/claim
        # release path must complete before a later Tick can re-evaluate.
        _tp_quote = None  # Native TP live quote; revalidate after durable SUBMITTED I/O.
        if (
            side == "SELL"
            and str(order_key or "").startswith("US_PC_")
            and str(lifecycle_meta.get("profit_capture_stage") or "").lower()
                in {"tp1", "tp2", "tp3"}
        ):
            _tp_practice_live_grace = _practice_tp_live_grace(kis_client, account_env=account_env)
            _tp_practice_quote_evidence = _native_practice_tp_scope(kis_client, account_env=account_env)
            try:
                _tp_max_age = float(os.getenv(
                    "US_TP_PRE_HTTP_MAX_DECISION_AGE_SEC", "90"
                ))
                if not (5.0 <= _tp_max_age <= 90.0):
                    raise ValueError("max age outside safe bound")
            except (TypeError, ValueError, OverflowError):
                raise KisUSPreSubmitError("US_TP_DECISION_AGE_CONFIG_INVALID") from None
            _tp_is_fresh, _tp_reason = _tp_decision_fresh_for_native_http(
                intent, max_age_sec=_tp_max_age,
            )
            if not _tp_is_fresh:
                logger.warning(
                    "[US_PROFIT_CAPTURE][PRE_HTTP_DECISION_STALE] "
                    "symbol=%s stage=%s reason=%s action=ABORT_NO_POST",
                    symbol_upper, lifecycle_meta.get("profit_capture_stage") or "UNKNOWN",
                    _tp_reason,
                )
                raise KisUSPreSubmitError(_tp_reason)
            # A recent decision timestamp is not current executable-price proof.
            # GET-only KIS quote; no POST if the quote is missing, stale or below TP.
            try:
                _tp_quote = _observe_late_tp_step(
                    intent, "INITIAL_QUOTE_GET",
                    lambda: kis_client.get_us_price(symbol_upper, exchange),
                )
                _tp_quote_ok, _tp_quote_reason = _tp_live_quote_threshold_proven(
                    intent, _tp_quote, now_epoch=time.time(), diagnostic_phase="FIRST_READ",
                    practice_live_grace=_tp_practice_live_grace,
                    practice_quote_evidence=_tp_practice_quote_evidence,
                )
            except Exception as _tp_quote_exc:
                logger.warning(
                    "[US_PROFIT_CAPTURE][PRE_HTTP_QUOTE_UNVERIFIED] symbol=%s error=%s",
                    symbol_upper, type(_tp_quote_exc).__name__,
                )
                raise KisUSPreSubmitError("US_TP_LIVE_QUOTE_UNVERIFIED") from _tp_quote_exc
            if not _tp_quote_ok:
                raise KisUSPreSubmitError(_tp_quote_reason)
            # A slow CREATED-state Stage4/claim check can itself age the
            # original verified GET past its source-specific quote fence.
            # Permit ONE additional read-only GET across the entire
            # pre-/post-SUBMITTED sequence, never an unbounded retry.
            def _verify_created_tp_quote(candidate):
                return _assert_tp_post_quote_submit_authority(
                    intent, candidate, account_env=account_env, context=context,
                    account_authority=_account_authority,
                    attempt_id=str(intent["submit_attempt_id"]),
                    client_order_key=str(order_key or ""),
                    strategy_owner=str(
                        intent.get("strategy_owner")
                        or lifecycle_meta.get("strategy_owner") or ""
                    ).strip().upper(),
                    symbol=symbol_upper, side=side, qty=qty,
                    max_decision_age_sec=_tp_max_age,
                    practice_live_grace=_tp_practice_live_grace,
                    practice_quote_evidence=_tp_practice_quote_evidence,
                )
            _tp_quote, _tp_requote_used = (
                _verify_tp_quote_before_submit_with_one_refresh(
                    _tp_quote,
                    verify_created_authority=lambda candidate: _observe_late_tp_step(
                        intent, "CREATED_AUTHORITY",
                        lambda: _verify_created_tp_quote(candidate),
                    ),
                    read_new_quote=lambda: _observe_late_tp_step(
                        intent, "CREATED_REFRESH_GET",
                        lambda: _read_tp_created_refresh_quote(kis_client, symbol_upper, exchange),
                    ),
                )
            )
        # The exact reservation and TP claims must still be CREATED above.
        # Transition the SAME Attempt only after slow quote GET and final
        # CREATED-only checks, immediately before native KIS POST.
        observation_error = _record_claim_observation(
            "SUBMITTED", None, authoritative=False,
        )
        if observation_error:
            raise KisUSPreSubmitError(
                f"CLAIM_OBSERVATION_FAILED_BEFORE_HTTP: {observation_error}"
            )
        _route_latency.mark("claim_submitted")
        # A durable state transition itself may be slow. Do not call a
        # CREATED-only guard after this point, and never generally accept both
        # states. Verify strictly SUBMITTED and the same reserved Attempt.
        if os.getenv("US_ACCOUNT_RESERVATION_MODE", "OFF") == "ENFORCE":
            try:
                _account_authority.assert_submitted_http_authority(
                    attempt_id=str(intent["submit_attempt_id"]),
                    client_order_key=str(order_key or ""),
                    strategy_owner=str(
                        intent.get("strategy_owner")
                        or lifecycle_meta.get("strategy_owner") or ""
                    ).strip().upper(),
                    symbol=symbol_upper, side=side, qty=qty,
                )
            except Exception as _reservation_exc:
                raise KisUSPreSubmitError(
                    "US_ACCOUNT_SUBMITTED_AUTHORITY_FENCED_BEFORE_HTTP"
                ) from _reservation_exc
        if os.getenv("US_RECONCILE_WORKER_MODE", "LEGACY") == "WORKER":
            try:
                from trader.us.execution.authoritative_reconcile_worker import read_worker_health
                _stage4_after_transition = read_worker_health(env=account_env)
                if (_stage4_after_transition.get("reconcile_status") not in {"OK", "WARN"}
                        or _stage4_after_transition.get("replay_status") not in {
                            "OK", "RECOVERED", "NO_ACTIVE_CLAIMS",
                            "WARN", "PARTIAL", "UNRESOLVED",
                        }):
                    raise RuntimeError("US_STAGE4_RECONCILE_NOT_VERIFIED")
            except Exception as _stage4_post_transition_exc:
                logger.warning(
                    "[US_STAGE4][PRE_HTTP_FENCE] phase=SUBMITTED symbol=%s "
                    "reason_code=%s action=NO_KIS_POST",
                    symbol_upper,
                    safe_stage4_pre_http_failure_cause(
                        _stage4_post_transition_exc,
                    ),
                )
                raise KisUSPreSubmitError(
                    "US_STAGE4_WRITER_FENCED_BEFORE_HTTP"
                ) from _stage4_post_transition_exc
        if context is not None and not context.broker_submit_allowed():
            raise KisUSPreSubmitError("US_TICK_AUTHORITY_EXPIRED_BEFORE_HTTP")
        if _tp_quote is not None:
            # Never use a quote that became stale during the Claim and
            # reservation persistence; no additional KIS GET is permitted.
            _tp_fresh, _tp_fresh_reason = _tp_decision_fresh_for_native_http(
                intent, max_age_sec=_tp_max_age,
            )
            if not _tp_fresh:
                raise KisUSPreSubmitError(_tp_fresh_reason)
            _tp_quote_valid, _tp_quote_reason = _tp_live_quote_threshold_proven(
                intent, _tp_quote, now_epoch=time.time(), diagnostic_phase="AFTER_SUBMIT",
                practice_live_grace=_tp_practice_live_grace,
                practice_quote_evidence=_tp_practice_quote_evidence,
            )
            if not _tp_quote_valid and _tp_quote_reason != "US_TP_LIVE_QUOTE_EXPIRED":
                raise KisUSPreSubmitError(_tp_quote_reason)
            # An expired KIS GET is not accepted. First validate the TP
            # SUBMITTED claim below; only then allow one bounded fresh GET.
            _tp_meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
            if _tp_meta.get("tp_pending_deferred_to_claim") is True:
                try:
                    from trader.us.db.repos import verify_us_tp_claim_stage_at_http_boundary
                    from trader.us.profit_capture import tp_stage_lifecycle_from_order_proof
                    _tp_cycle = tp_stage_lifecycle_from_order_proof(
                        str(intent.get("position_lifecycle_id") or ""),
                        _tp_meta, client_order_key=str(order_key or ""),
                    )
                    if not verify_us_tp_claim_stage_at_http_boundary(
                        trade_date=str(trade_date), symbol=symbol_upper,
                        stage=str(_tp_meta.get("profit_capture_stage") or ""),
                        position_lifecycle_id=_tp_cycle,
                        client_order_key=str(order_key or ""),
                        attempt_id=str(intent["submit_attempt_id"]),
                        action_key=claim.action_key,
                    ):
                        raise RuntimeError("TP_STAGE_OR_CLAIM_CHANGED_AFTER_SUBMITTED")
                except Exception as _tp_after_state_exc:
                    raise KisUSPreSubmitError(
                        "US_TP_STAGE_CLAIM_FENCED_BEFORE_HTTP"
                    ) from _tp_after_state_exc

            def _recheck_all_after_late_tp_get():
                # A quote GET may wait behind urgent SELL traffic in the
                # account limiter. Never reuse stale SUBMITTED/Stage4/TP proof.
                refreshed_decision_ok, refreshed_decision_reason = (
                    _tp_decision_fresh_for_native_http(
                        intent, max_age_sec=_tp_max_age,
                    )
                )
                if not refreshed_decision_ok:
                    raise KisUSPreSubmitError(refreshed_decision_reason)
                if os.getenv("US_ACCOUNT_RESERVATION_MODE", "OFF") == "ENFORCE":
                    try:
                        _account_authority.assert_submitted_http_authority(
                            attempt_id=str(intent["submit_attempt_id"]),
                            client_order_key=str(order_key or ""),
                            strategy_owner=str(
                                intent.get("strategy_owner")
                                or lifecycle_meta.get("strategy_owner") or ""
                            ).strip().upper(),
                            symbol=symbol_upper, side=side, qty=qty,
                        )
                    except Exception as exc:
                        raise KisUSPreSubmitError(
                            "US_ACCOUNT_SUBMITTED_AUTHORITY_FENCED_BEFORE_HTTP"
                        ) from exc
                if os.getenv("US_RECONCILE_WORKER_MODE", "LEGACY") == "WORKER":
                    try:
                        from trader.us.execution.authoritative_reconcile_worker import read_worker_health
                        health = read_worker_health(env=account_env)
                        if (health.get("reconcile_status") not in {"OK", "WARN"}
                                or health.get("replay_status") not in {
                                    "OK", "RECOVERED", "NO_ACTIVE_CLAIMS",
                                    "WARN", "PARTIAL", "UNRESOLVED",
                                }):
                            raise RuntimeError("STAGE4_CHANGED_DURING_TP_QUOTE_REFRESH")
                    except Exception as exc:
                        logger.warning(
                            "[US_STAGE4][PRE_HTTP_FENCE] phase=TP_REQUOTE "
                            "symbol=%s reason_code=%s action=NO_KIS_POST",
                            symbol_upper, safe_stage4_pre_http_failure_cause(exc),
                        )
                        raise KisUSPreSubmitError(
                            "US_STAGE4_WRITER_FENCED_BEFORE_HTTP"
                        ) from exc
                if _tp_meta.get("tp_pending_deferred_to_claim") is True:
                    try:
                        from trader.us.db.repos import verify_us_tp_claim_stage_at_http_boundary
                        from trader.us.profit_capture import tp_stage_lifecycle_from_order_proof
                        cycle = tp_stage_lifecycle_from_order_proof(
                            str(intent.get("position_lifecycle_id") or ""),
                            _tp_meta, client_order_key=str(order_key or ""),
                        )
                        if not verify_us_tp_claim_stage_at_http_boundary(
                            trade_date=str(trade_date), symbol=symbol_upper,
                            stage=str(_tp_meta.get("profit_capture_stage") or ""),
                            position_lifecycle_id=cycle,
                            client_order_key=str(order_key or ""),
                            attempt_id=str(intent["submit_attempt_id"]),
                            action_key=claim.action_key,
                        ):
                            raise RuntimeError("TP_CLAIM_CHANGED_DURING_QUOTE_REFRESH")
                    except Exception as exc:
                        raise KisUSPreSubmitError(
                            "US_TP_STAGE_CLAIM_FENCED_BEFORE_HTTP"
                        ) from exc
                if context is not None and not context.broker_submit_allowed():
                    raise KisUSPreSubmitError("US_TICK_AUTHORITY_EXPIRED_BEFORE_HTTP")

            # If the single extra KIS GET was already used before
            # SUBMITTED, expiry here remains an accurately classified
            # quote expiry rather than a false source failure.
            if _tp_requote_used:
                one_shot_ok, one_shot_reason = _tp_live_quote_threshold_proven(
                    intent, _tp_quote, now_epoch=time.time(), diagnostic_phase="AFTER_SINGLE_REFRESH",
                    practice_live_grace=_tp_practice_live_grace,
                    practice_quote_evidence=_tp_practice_quote_evidence,
                )
                if not one_shot_ok:
                    raise KisUSPreSubmitError(one_shot_reason)
            else:
                _tp_quote = _refresh_expired_submitted_tp_quote_once(
                    intent, _tp_quote, symbol=symbol_upper, exchange=exchange,
                    # The ordinary client cache may retain KIS prices for
                    # 20s, while TP permits KIS_CACHE only up to 5s. A late
                    # refresh must use the same bounded native read as the
                    # CREATED refresh or it simply returns the expired quote.
                    quote_reader=lambda sym, venue: _read_tp_created_refresh_quote(
                        kis_client, sym, venue,
                    ),
                    verify_current_authority=_recheck_all_after_late_tp_get,
                    practice_live_grace=_tp_practice_live_grace,
                    practice_quote_evidence=_tp_practice_quote_evidence,
                )
        if context is not None and not context.broker_submit_allowed():
            raise KisUSPreSubmitError("US_TICK_AUTHORITY_EXPIRED_BEFORE_HTTP")
        # Final read-only gate as close to the native request callback exit
        # as possible. Metrics/logging must not silently age a refreshed
        # quote beyond its source-specific freshness budget.
        if _tp_quote is not None:
            _last_decision_ok, _last_decision_reason = (
                _tp_decision_fresh_for_native_http(
                    intent, max_age_sec=_tp_max_age,
                )
            )
            if not _last_decision_ok:
                raise KisUSPreSubmitError(_last_decision_reason)
            _last_quote_ok, _last_quote_reason = _tp_live_quote_threshold_proven(
                intent, _tp_quote, now_epoch=time.time(), diagnostic_phase="WIRE",
                practice_live_grace=_tp_practice_live_grace,
                practice_quote_evidence=_tp_practice_quote_evidence,
            )
            if not _last_quote_ok:
                raise KisUSPreSubmitError(_last_quote_reason)
        # This is the successful *callback* boundary, not a broker ACK/fill.
        # The previous label was emitted before the final TP wire check and
        # could be reported for a provably unsent order. Keep telemetry off
        # the critical price-age path, and publish only after the call.
        if context is not None and not context.broker_submit_allowed():
            raise KisUSPreSubmitError("US_TICK_AUTHORITY_EXPIRED_BEFORE_HTTP")
        _assert_native_standard_buy_protection_boundary(
            native_kis=_native_kis, context=context, side=side,
            strategy_owner=str(
                intent.get("strategy_owner") or lifecycle_meta.get("strategy_owner") or ""
            ).strip().upper(),
        )
        _route_latency.boundary_source = (
            "NATIVE_KIS_PRE_HTTP_CALLBACK" if _native_kis and callable(set_submit_boundary)
            else "ADAPTER_CALLBACK_ONLY"
        )
        _http_boundary_mono = _route_latency.mark("broker_boundary")

    def _publish_existing_boundary_metrics():
        # Monotonic readiness is deliberately process-local (not persisted).
        _selected_ready = getattr(context, "_sell_selected_ready_by_symbol", None)
        _sell_ready = (
            _selected_ready.get(symbol_upper)
            if side == "SELL" and isinstance(_selected_ready, dict)
            else None
        )
        # Distinguish symbol-first candidate wait from selected-intent wait.
        # The first candidate's time must NEVER be used as selected truth.
        _first_by_symbol = getattr(context, "_sell_signal_ready_by_symbol", None)
        _first_ready = (
            _first_by_symbol.get(symbol_upper)
            if side == "SELL" and isinstance(_first_by_symbol, dict)
            else None
        )
        _metrics = getattr(context, "metrics", None)
        # Includes synchronous journal/DB work, recovery and all risk checks
        # from run_trade_tick() start to the actual native HTTP boundary.
        # It is independent of selected signal/candidate timing.
        _tick_origin = (
            _metrics.get("tick_start_monotonic")
            if isinstance(_metrics, dict) else None
        )
        if (side == "SELL" and isinstance(_tick_origin, (int, float))
                and _tick_origin <= _http_boundary_mono):
            _tick_ms = (_http_boundary_mono - _tick_origin) * 1000.0
            logger.info(
                "[US_EXIT][TICK_TO_BROKER_BOUNDARY] "
                "symbol=%s attempt=%s origin=tick_start boundary=native_http_begin delay_ms=%.2f",
                symbol_upper, intent["submit_attempt_id"], _tick_ms,
            )
            if isinstance(_metrics, dict):
                _metrics["sell_tick_to_broker_boundary_ms"] = _tick_ms
                _tick_samples = _metrics.setdefault(
                    "sell_tick_to_broker_boundary_by_attempt_ms", {},
                )
                if isinstance(_tick_samples, dict) and (
                    len(_tick_samples) < 128
                    or str(intent["submit_attempt_id"]) in _tick_samples
                ):
                    _tick_samples[str(intent["submit_attempt_id"])] = _tick_ms
                else:
                    _metrics["sell_tick_to_broker_boundary_dropped_count"] = (
                        int(_metrics.get("sell_tick_to_broker_boundary_dropped_count", 0)) + 1
                    )
        if side == "SELL" and isinstance(_first_ready, (int, float)):
            _first_wait_ms = max(
                0.0, (_http_boundary_mono - _first_ready) * 1000.0
            )
            logger.info(
                "[US_EXIT][FIRST_CANDIDATE_TO_BROKER_BOUNDARY] "
                "symbol=%s attempt=%s source=first_observed_candidate delay_ms=%.2f",
                symbol_upper, intent["submit_attempt_id"], _first_wait_ms,
            )
            if isinstance(_metrics, dict):
                _first_samples = _metrics.setdefault(
                    "sell_first_candidate_to_broker_by_attempt_ms", {},
                )
                if isinstance(_first_samples, dict) and (
                    len(_first_samples) < 128
                    or str(intent["submit_attempt_id"]) in _first_samples
                ):
                    _first_samples[str(intent["submit_attempt_id"])] = _first_wait_ms
                else:
                    _metrics["sell_first_candidate_dropped_count"] = (
                        int(_metrics.get("sell_first_candidate_dropped_count", 0)) + 1
                    )
        # Never attach a different SELL candidate's timestamp as if it
        # belonged to this selected order. Unknown means missing, not zero.
        if side == "SELL" and isinstance(_sell_ready, (int, float)):
            _delay_ms = max(0.0, (_http_boundary_mono - _sell_ready) * 1000)
            _trace_ids = getattr(context, "_sell_selected_trace_id_by_symbol", None)
            _signal_id = _trace_ids.get(symbol_upper) if isinstance(_trace_ids, dict) else None
            logger.info(
                "[US_EXIT][SIGNAL_TO_BROKER_BOUNDARY] symbol=%s attempt=%s "
                "signal_id=%s source=selected_intent_exact delay_ms=%.2f "
                "owner=%s exit_type=%s order_key=%s",
                symbol_upper, intent["submit_attempt_id"], _signal_id or "UNOBSERVED",
                _delay_ms,
                str(intent.get("strategy_owner") or lifecycle_meta.get("strategy_owner") or "UNKNOWN"),
                str(intent.get("exit_type") or lifecycle_meta.get("exit_type") or "UNKNOWN"),
                str(order_key or "UNKNOWN"),
            )
            _metrics = getattr(context, "metrics", None)
            if isinstance(_metrics, dict):
                _metrics["sell_signal_to_broker_boundary_ms"] = _delay_ms
                _samples = _metrics.setdefault(
                    "sell_signal_to_broker_boundary_by_attempt_ms", {},
                )
                # Bound telemetry independently of the durable order journal.
                # Every attempt still has a structured log even after overflow.
                if isinstance(_samples, dict) and (
                    len(_samples) < 128
                    or str(intent["submit_attempt_id"]) in _samples
                ):
                    _samples[str(intent["submit_attempt_id"])] = _delay_ms
                else:
                    _metrics["sell_signal_to_broker_boundary_dropped_count"] = (
                        int(_metrics.get("sell_signal_to_broker_boundary_dropped_count", 0)) + 1
                    )

    set_submit_boundary = getattr(kis_client, "set_before_order_http", None)
    clear_submit_boundary = getattr(kis_client, "clear_before_order_http", None)
    try:
        if callable(set_submit_boundary):
            set_submit_boundary(_mark_broker_submit_boundary)
        else:
            _mark_broker_submit_boundary()
        if side == "BUY":
            resp = kis_client.place_us_buy_order(symbol, exchange, qty, price)
        else:
            resp = kis_client.place_us_sell_order(symbol, exchange, qty, price)
        _broker_returned_mono = _route_latency.mark("broker_call_returned")
        if _http_boundary_mono is not None:
            # Native KIS call duration, NOT ACK/fill proof; process-local only.
            _elapsed_http_ms = (_broker_returned_mono - _http_boundary_mono) * 1000.0
            try:
                _publish_existing_boundary_metrics()
            except Exception:
                logger.warning("[US_ORDER][BOUNDARY_TELEMETRY_UNAVAILABLE]")
            _timing_metrics = getattr(context, "metrics", None)
            if isinstance(_timing_metrics, dict):
                _timing_calls = _timing_metrics.setdefault("broker_http_by_attempt_ms", {})
                if isinstance(_timing_calls, dict) and (
                    len(_timing_calls) < 128 or str(intent["submit_attempt_id"]) in _timing_calls
                ):
                    _timing_calls[str(intent["submit_attempt_id"])] = _elapsed_http_ms
                else:
                    _timing_metrics["broker_http_telemetry_dropped_count"] = (
                        int(_timing_metrics.get("broker_http_telemetry_dropped_count", 0)) + 1
                    )
            logger.info(
                "[US_ORDER][BROKER_CALL_RETURNED] symbol=%s side=%s attempt=%s elapsed_ms=%.2f",
                symbol_upper, side, intent["submit_attempt_id"],
                _elapsed_http_ms,
            )
        _route_latency.emit(symbol=symbol_upper, side=side, attempt_id=intent["submit_attempt_id"],
                            outcome="CALL_RETURNED")
    except Exception as exc:
        _broker_exception_mono = _route_latency.mark("broker_call_exception")
        if _http_boundary_mono is not None:
            try:
                _publish_existing_boundary_metrics()
            except Exception:
                logger.warning("[US_ORDER][BOUNDARY_TELEMETRY_UNAVAILABLE]")
            logger.warning(
                "[US_ORDER][BROKER_CALL_EXCEPTION] symbol=%s side=%s attempt=%s elapsed_ms=%.2f type=%s",
                symbol_upper, side, intent["submit_attempt_id"],
                (_broker_exception_mono - _http_boundary_mono) * 1000.0,
                type(exc).__name__,
            )
        _route_latency.emit(symbol=symbol_upper, side=side, attempt_id=intent["submit_attempt_id"],
                            outcome="CALL_EXCEPTION" if _http_boundary_mono is not None else "NO_BOUNDARY_OBSERVED")
        if isinstance(exc, KisUSPreSubmitError):
            # Exception text may contain credentials/URLs: log only allowlisted
            # guard codes and exception classes, while preserving journal detail.
            failure_code = (_native_tp_preio_conflict_code
                            or classify_us_pre_http_failure_code(exc))
            logger.error(
                "[US_ORDER][PRE_IO_FAILURE] symbol=%s side=%s attempt=%s "
                "code=%s error_type=%s cause_type=%s broker_submit=0",
                symbol_upper, side, intent["submit_attempt_id"], failure_code,
                type(exc).__name__, type(exc.__cause__).__name__,
            )
            # Report a bounded allowlist of nested authority reasons. The
            # outer guard remains the stable failure code for repair policy.
            _authority_reason = "UNKNOWN"
            _known_authority_causes = {
                "US_STAGE4_WRITER_NOT_READY", "US_STAGE4_WRITER_STALE",
                "US_STAGE4_WRITER_GENERATION_MISMATCH", "US_STAGE4_WRITER_TIMESTAMP_UNVERIFIED",
                "US_STAGE4_WORKER_PROCESS_DEAD", "US_STAGE4_WRITER_DATABASE_UNAVAILABLE",
                "US_STAGE4_RECONCILE_NOT_VERIFIED", "US_STAGE4_WRITER_POLICY_NOT_ARMED",
                "US_STAGE4_WORKER_GENERATION_NOT_CONFIGURED",
                "US_RESERVED_SUBMIT_AUTHORITY_STALE", "US_SUBMIT_AUTHORITY_IDENTITY_MISSING",
                "RESERVATION_AUTHORITY_MISSING",
            }
            if exc.__cause__ is not None and str(exc.__cause__) in _known_authority_causes:
                _authority_reason = str(exc.__cause__)
            logger.info("[US_ORDER][PRE_IO_AUTHORITY_DETAIL] symbol=%s side=%s code=%s cause=%s",
                        symbol_upper, side, failure_code, _authority_reason)
            integrity_error = str(exc)
            abort_journal_ok = False
            try:
                append_order_event(
                    # Conflict-specific marker deliberately is not the
                    # ordinary proven-unsent release certificate. Recovery
                    # must resolve all old/foreign evidence before retry.
                    ("BROKER_SUBMIT_PRE_IO_AUTHORITY_CONFLICT" if _native_tp_preio_conflict_code
                     else "BROKER_SUBMIT_ABORTED_PRE_IO"), intent, context=context,
                    broker_status=failure_code,
                    raw_response={"error_code": failure_code, "stage": "BEFORE_HTTP",
                                  "current_http_sent":False,
                                  "claim_release_authorized":not bool(_native_tp_preio_conflict_code),
                                  "authority_reason": _authority_reason,
                                  "source_exception_type": type(exc).__name__,
                                  "source_cause_type": (
                                      type(exc.__cause__).__name__
                                      if exc.__cause__ is not None else "NONE"
                                  )},
                    require_db=_require_native_submit_journal,
                )
                abort_journal_ok = True
            except Exception as journal_exc:
                integrity_error = f"{integrity_error}; abort journal failed: {journal_exc}"
                logger.exception("[US_ORDER][PRE_IO_ABORT_JOURNAL_FAILED] action_key=%s", claim.action_key)
            requires_reconcile = not abort_journal_ok or bool(_native_tp_preio_conflict_code)
            if _native_tp_preio_conflict_code:
                logger.warning("[US_ORDER][EXECUTION_CLAIM][NATIVE_TP_PRE_IO_CONFLICT] "
                    "code=%s action=PRESERVE_CLAIM_RECONCILE_ONLY",
                    _native_tp_preio_conflict_code)
            else:
                try:
                    from trader.us.db.repos import release_execution_action_before_submit
                    release_execution_action_before_submit(
                        claim_identity, attempt_id=intent["submit_attempt_id"],
                    )
                except Exception as release_exc:
                    requires_reconcile = True
                    integrity_error = f"{integrity_error}; claim release failed: {release_exc}"
                    logger.exception(
                        "[US_ORDER][EXECUTION_CLAIM][PRE_IO_RELEASE_FAILED] action_key=%s",
                        claim.action_key,
                    )
            terminal_pre_io_intent = False
            if (side == "BUY" and _native_kis and not requires_reconcile
                    and str(intent.get("strategy_owner") or "").upper() == "US_STANDARD"
                    and str(intent.get("position_action") or "").upper() == "NEW_POSITION_BUY"
                    and isinstance((intent.get("meta") or {}).get("us_entry_opportunity_v1"), dict)):
                from trader.us.db.repos import close_proven_unsent_us_buy_intent
                closed = close_proven_unsent_us_buy_intent(
                    client_order_key=str(order_key or ""),
                    attempt_id=str(intent["submit_attempt_id"]),
                    trade_date=str(trade_date),
                    failure_code=(
                        failure_code if failure_code != "pre_http_setup_failed"
                        else "PRE_HTTP_SETUP_FAILED"
                    ),
                )
                if not closed:
                    requires_reconcile = True
                    logger.error(
                        "[US_ORDER][PRE_IO_INTENT_CLOSE_UNVERIFIED] symbol=%s attempt=%s "
                        "code=%s action=FENCE_WITHOUT_RESUBMIT",
                        symbol_upper, intent["submit_attempt_id"], failure_code,
                    )
                else:
                    terminal_pre_io_intent = True
                    logger.info(
                        "[US_ORDER][PRE_IO_INTENT_TERMINAL] symbol=%s attempt=%s code=%s",
                        symbol_upper, intent["submit_attempt_id"], failure_code,
                    )
            # An intent-created TP PENDING must not strand a protective SELL
            # when KIS HTTP was provably never reached. Never clear PENDING
            # when Claim release/journal proof failed or the order is unknown.
            tp_stage = str((intent.get("meta") or {}).get("profit_capture_stage") or "").lower()
            _tp_pre_io_stage_released = False
            if (not requires_reconcile and side == "SELL"
                    and tp_stage in {"tp1", "tp2", "tp3"}):
                try:
                    from trader.us.db.repos import release_us_profit_capture_pre_http_abort
                    from trader.us.profit_capture import tp_stage_lifecycle_from_order_proof
                    _tp_ledger_cycle = tp_stage_lifecycle_from_order_proof(
                        str(intent.get("position_lifecycle_id")
                            or (intent.get("meta") or {}).get("position_lifecycle_id") or ""),
                        intent.get("meta"),
                        client_order_key=str(order_key or ""),
                    )
                    # The stage and its original durable intent must leave
                    # PENDING together, under one PG transaction. A failed or
                    # unknown proof fences this attempt without creating POST.
                    restored = release_us_profit_capture_pre_http_abort(
                        trade_date=str(trade_date or ""),
                        symbol=symbol_upper, stage=tp_stage,
                        position_lifecycle_id=_tp_ledger_cycle,
                        client_order_key=str(order_key or ""),
                        close_intent=True,
                        failure_code=(
                            failure_code if failure_code != "pre_http_setup_failed"
                            else "PRE_HTTP_SETUP_FAILED"
                        ),
                    )
                    if not restored:
                        requires_reconcile = True
                        logger.error(
                            "[US_PROFIT_CAPTURE][ATOMIC_PRE_IO_RELEASE_UNVERIFIED] "
                            "symbol=%s stage=%s action=RECONCILE_ONLY",
                            symbol_upper, tp_stage,
                        )
                    else:
                        _tp_pre_io_stage_released = True
                        # The original intent is terminal. Never advertise a
                        # blind retry of its old decision, even though KIS POST
                        # was proven absent. Only a fresh strategy evaluation
                        # may create a new stage attempt and price/clock proof.
                        terminal_pre_io_intent = True
                        logger.warning(
                            "[US_PROFIT_CAPTURE][PRE_IO_ABORT_RELEASED] symbol=%s "
                            "stage=%s intent=BLOCKED action=REEVALUATE_NEXT_TICK",
                            symbol_upper, tp_stage,
                        )
                except Exception as tp_abort_exc:
                    requires_reconcile = True
                    logger.error(
                        "[US_PROFIT_CAPTURE][PRE_IO_ABORT_RELEASE_FAILED] symbol=%s "
                        "stage=%s type=%s action=RECONCILE_ONLY",
                        symbol_upper, tp_stage, type(tp_abort_exc).__name__,
                    )
            return {
                "status": (
                    "ORDER_DISABLED_CLAIM_OBSERVATION_FAILED"
                    if "CLAIM_OBSERVATION_FAILED_BEFORE_HTTP" in str(exc)
                    else "BROKER_SUBMIT_PRE_IO_FAILED"
                ),
                "reason": (
                    "submitted_state_persistence_failed_before_broker_io"
                    if "CLAIM_OBSERVATION_FAILED_BEFORE_HTTP" in str(exc)
                    else "broker_request_not_sent"
                ),
                "execution_integrity_error": integrity_error,
                "execution_action_key": claim.action_key,
                "broker_submit": False,
                "retry_order": not requires_reconcile and not terminal_pre_io_intent,
                "fresh_signal_required": terminal_pre_io_intent,
                "requires_reconcile": requires_reconcile,
                "tp_stage_released_pre_io": _tp_pre_io_stage_released,
                "intent": intent,
            }
        # KIS API 자체 실패 → REJECT (SELL no-balance after ACK is reconciliatory, not fatal)
        msg = str(exc)
        if side == "SELL" and (is_no_balance_sell_reject(msg) or "잔고내역" in msg):
            try:
                from trader.us.db.repos import load_us_position_risk_state, save_us_position_risk_state
                st = load_us_position_risk_state(symbol, trade_date or "")
                st.update({"stale_broker_mismatch": True, "broker_position_mismatch": True, "sell_blocked_for_day": True, "reason": "broker_position_mismatch"})
                save_us_position_risk_state(symbol, trade_date or "", st)
            except Exception as stale_exc:
                logger.warning("[US_ORDER][BROKER_POSITION_MISMATCH][WARN] symbol=%s err=%s", symbol, stale_exc)
            try:
                from trader.us.db.repos import find_recent_sell_ack, load_us_positions_by_symbols
                recent_ack = find_recent_sell_ack(symbol=symbol, trade_date=trade_date)
                positions = load_us_positions_by_symbols([symbol]) if symbol else {}
                pos = positions.get(symbol, {}) if isinstance(positions, dict) else {}
                qty_now = int(pos.get("qty") or pos.get("holding_qty") or pos.get("orderable_qty") or 0) if pos else 0
                if recent_ack and qty_now <= 0:
                    logger.warning("[US_ORDER][SELL_NO_BALANCE][CLOSED] symbol=%s reason=%s", symbol, msg)
                    return {"status": "OK_EXIT_POSITION_CLOSED", "reason": "no_balance_after_recent_sell_ack", "symbol": symbol, "side": side, "requires_reconcile": False, "reconciled": True, "intent": intent}
                if recent_ack:
                    logger.warning("[US_ORDER][SELL_NO_BALANCE][RECONCILE_PENDING] symbol=%s reason=%s", symbol, msg)
                    return {"status": "WARN_SELL_REJECT_RECONCILE_PENDING", "reason": msg, "symbol": symbol, "side": side, "requires_reconcile": True, "intent": intent}
            except Exception as nb_exc:
                logger.warning("[US_ORDER][SELL_NO_BALANCE][WARN] reconcile probe failed: %s", nb_exc)
        deterministic = is_no_balance_sell_reject(msg) or _is_cash_insufficient_reject(msg) or any(token in msg.lower() for token in ("invalid quantity", "invalid price", "업무 거절", "주문 불가"))
        if not deterministic:
            append_order_event("BROKER_SUBMIT_RESULT_UNKNOWN", intent, context=context, broker_status="AMBIGUOUS_ACK", raw_response={"error": msg})
            observation_error = _record_claim_observation("UNRESOLVED", None, authoritative=False)
            return {"status": "BROKER_SUBMIT_RESULT_UNKNOWN", "reason": msg, "kis_ack": False,
                    "broker_submit": True, "retry_order": False, "requires_reconcile": True,
                    "submit_attempt_id": intent["submit_attempt_id"],
                    "execution_integrity_error": observation_error, "intent": intent}
        if side == "BUY" and _is_cash_insufficient_reject(msg):
            _CASH_EXHAUSTED_TICKS.add(_cash_tick_key(trade_date, intent))
            logger.error("[US_ORDER][CASH_EXHAUSTED] env=%s symbol=%s reason=broker_orderable_cash_insufficient cash_exhausted=1", account_env, symbol)
        logger.error("[US_ORDER][REJECT] env=%s symbol=%s side=%s error=%s", account_env, symbol, side, exc)
        reject_result = {
            "client_order_key": order_key,
            "symbol": symbol,
            "exchange": exchange,
            "side": side,
            "qty": qty,
            "reason": msg,
        }
        _persist_with_trade_date(save_order_reject, reject_result)
        append_order_event("ORDER_REJECTED", intent, context=context, broker_status="REJECTED", raw_response={"reason": msg})
        observation_error = _record_claim_observation("REJECTED_EXPLICIT", 0, authoritative=True)
        if order_key:
            mark_order_intent_rejected(order_key, reason=msg)
        if observation_error:
            return {
                "status": "REJECT_CLAIM_OBSERVATION_FAILED_RECONCILE_REQUIRED",
                "reason": msg,
                "execution_integrity_error": observation_error,
                "kis_ack": False,
                "broker_submit": True,
                "retry_order": False,
                "requires_reconcile": True,
                "intent": intent,
            }
        return {
            "status": "REJECT",
            "reason": msg,
            "kis_ack": False,
            "ack_db_saved": False,
            "requires_reconcile": False,
            "cash_exhausted": bool(side == "BUY" and _is_cash_insufficient_reject(msg)),
            "intent": intent,
        }
    finally:
        if callable(clear_submit_boundary):
            try:
                clear_submit_boundary()
            except Exception:
                logger.exception(
                    "[US_ORDER][SUBMIT_BOUNDARY_CLEAR_FAILED] action_key=%s",
                    claim.action_key,
                )

    # A broker response means submission occurred. Parsing/audit failures are
    # unresolved ACK states and must never enter broker rejection handling.
    try:
        from trader.us.execution.kis_us_response_parser import extract_order_no
        order_no = extract_order_no(resp)
    except Exception as exc:
        logger.error("[US_ORDER][ACK_PARSE_FAILED] symbol=%s err=%s", symbol, exc)
        append_order_event("BROKER_SUBMIT_RESULT_UNKNOWN", intent, context=context, broker_status="AMBIGUOUS_ACK", raw_response=resp)
        observation_error = _record_claim_observation("UNRESOLVED", None, authoritative=False)
        return {"status": "BROKER_SUBMIT_RESULT_UNKNOWN", "kis_ack": True, "broker_submit": True,
                "retry_order": False, "requires_reconcile": True, "raw_response": resp,
                "execution_integrity_error": observation_error, "intent": intent}
    if not order_no:
        append_order_event("BROKER_SUBMIT_RESULT_UNKNOWN", intent, context=context, broker_status="AMBIGUOUS_ACK", raw_response=resp)
        observation_error = _record_claim_observation("UNRESOLVED", None, authoritative=False)
        return {"status": "BROKER_SUBMIT_RESULT_UNKNOWN", "kis_ack": True, "broker_submit": True,
                "retry_order": False, "requires_reconcile": True, "raw_response": resp,
                "execution_integrity_error": observation_error, "intent": intent}
    _route_latency.mark("broker_ack_observed")
    try:
        append_order_event("BROKER_ACK_RECEIVED", intent, context=context, broker_order_no=order_no,
                           broker_status="ACK", raw_response=resp,
                           require_db=side == "BUY" and _native_kis)
    except Exception as exc:
        logger.critical("[US_ORDER][ACK_JOURNAL_FAILED] symbol=%s order_no=%s err=%s", symbol, order_no, exc)
        return {"status": "ACK_JOURNAL_FAILED_RECONCILE_REQUIRED", "kis_ack": True,
                "broker_submit": True, "retry_order": False, "requires_reconcile": True,
                "order_no": order_no, "intent": intent}
    observation_error = _record_claim_observation("ACKED", None, authoritative=False)
    logger.info("[US_ORDER][KIS_ACK] symbol=%s side=%s order_no=%s", symbol, side, order_no)
    if context is not None:
        context.invalidate_after_order(symbol)
    logger.info("[US_ORDER_ACK] symbol=%s side=%s qty=%s order_no=%s", symbol, side, qty, order_no)


    # ── DB ACK 저장 (KIS 성공 이후 별도 try) ─────────────────────────────
    # KIS 주문이 성공했으므로 어떤 경우에도 REJECT로 기록하면 안 된다.
    from trader.us.utils.order_no import normalize_us_order_no
    ack_meta = {**(intent.get("meta") if isinstance(intent.get("meta"), dict) else {}), "raw_response": resp,
                "order_no_raw": str(order_no), "order_no_norm": normalize_us_order_no(order_no)}
    if side.upper() == "SELL":
        pre_qty = (
            ack_meta.get("pre_order_position_qty")
            or ack_meta.get("pre_sell_qty")
            or ack_meta.get("position_snapshot_qty")
            or ack_meta.get("holding_qty")
            or intent.get("holding_qty")
            or intent.get("available_qty")
        )
        if pre_qty not in (None, ""):
            try:
                ack_meta["pre_order_position_qty"] = int(float(pre_qty))
                ack_meta["pre_order_position_source"] = "pre_sell_position_snapshot"
            except (TypeError, ValueError):
                logger.warning("[US_ORDER][ACK_META][PRE_QTY_INVALID] symbol=%s pre_qty=%s", symbol, pre_qty)
    ack_result = {
        "client_order_key": order_key,
        "symbol": symbol,
        "exchange": exchange,
        "side": side,
        "qty_requested": qty,
        "qty_filled": 0,
        "avg_price_usd": price or None,
        "order_no": order_no,
        "status": "ACK",
        "dry_run": False,
        "committed_notional_usd": float(qty) * float(price),
        "env": account_env,
        "meta": ack_meta,
    }

    ack_db_saved = False
    try:
        ack_db_saved = bool(_persist_with_trade_date(save_order_ack, ack_result))
        if ack_db_saved:
            _route_latency.mark("ack_db_saved")
        _route_latency.emit(symbol=symbol_upper, side=side, attempt_id=intent["submit_attempt_id"],
                            outcome="ACK_DB_SAVED" if ack_db_saved else "ACK_DB_NOT_SAVED")
        if ack_db_saved and observation_error:
            return {
                "status": "ACK_CLAIM_OBSERVATION_FAILED_RECONCILE_REQUIRED",
                "symbol": symbol,
                "side": side,
                "qty": qty,
                "order_no": order_no,
                "response": resp,
                "intent": intent,
                "kis_ack": True,
                "ack_db_saved": True,
                "broker_submit": True,
                "retry_order": False,
                "requires_reconcile": True,
                "execution_integrity_error": observation_error,
            }
        if ack_db_saved:
            logger.info("[US_ORDER][ACK_DB_SAVE][OK] symbol=%s order_no=%s", symbol, order_no)
    except Exception:
        logger.exception(
            "[US_ORDER][ACK_DB_SAVE][FAILED] symbol=%s side=%s order_no=%s",
            symbol, side, ack_result.get("order_no"),
        )
        ack_db_saved = False

    if ack_db_saved:
        try:
            append_order_event("DB_ACK_PERSISTED", intent, context=context, broker_order_no=order_no or "", broker_status="ACK")
            _route_latency.mark("ack_journal_saved")
            _route_latency.emit(symbol=symbol_upper, side=side, attempt_id=intent["submit_attempt_id"],
                                outcome="ACK_JOURNAL_SAVED")
        except Exception as exc:
            logger.critical("[US_ORDER][DB_ACK_JOURNAL_FAILED] order_no=%s err=%s", order_no, exc)
            return {"status": "DB_ACK_JOURNAL_FAILED_RECONCILE_REQUIRED", "symbol": symbol,
                    "side": side, "order_no": order_no, "kis_ack": True, "ack_db_saved": True,
                    "broker_submit": True, "retry_order": False, "requires_reconcile": True, "intent": intent}

    if not ack_db_saved:
        logger.error(
            "[US_ORDER][ACK_DB_SAVE][FAILED_RETURN] symbol=%s side=%s order_no=%s",
            symbol, side, ack_result.get("order_no"),
        )
        return {
            "status": "ACK_DB_FAILED",
            "reason": "ack_db_save_failed",
            "symbol": symbol,
            "side": side,
            "ack": ack_result,
            "committed_notional_usd": ack_result.get("committed_notional_usd"),
            "requires_reconcile": True,
            "intent": intent,
            "kis_ack": True,
            "broker_submit": True,
            "ack_db_saved": False,
            "retry_order": False,
        }

    # ── intent 상태 업데이트 ───────────────────────────────────────────────
    try:
        if order_key:
            mark_order_intent_sent(order_key)
            _SENT_ORDER_KEYS.add(order_key)
    except Exception as mark_exc:
        logger.error(
            "[US_ORDER][INTENT_MARK_SENT_FAILED] symbol=%s order_no=%s error=%s",
            symbol, order_no, mark_exc,
        )

    # ── 최종 반환 ──────────────────────────────────────────────────────────
    if ack_db_saved:
        logger.info("[US_ORDER][ACK] symbol=%s order_no=%s", symbol, order_no)
        return {
            "status": "ACK",
            "symbol": symbol,
            "side": side,
            "qty": qty,
            "order_no": order_no,
            "response": resp,
            "intent": intent,
            "kis_ack": True,
            "ack_db_saved": True,
            "requires_reconcile": False,
        }
    else:
        logger.error(
            "[US_ORDER][RECONCILE_REQUIRED] symbol=%s order_no=%s "
            "reason=ack_db_failed_after_kis_success",
            symbol, order_no,
        )
        return {
            "status": _StatusCompat("ACK_DB_FAILED_RECONCILE_REQUIRED", "ACK_DB_FAILED"),
            "symbol": symbol,
            "side": side,
            "qty": qty,
            "order_no": order_no,
            "response": resp,
            "intent": intent,
            "kis_ack": True,
            "ack_db_saved": False,
            "broker_submit": True,
            "retry_order": False,
            "requires_reconcile": True,
        }


def clear_sent_order_keys() -> None:
    """테스트 cleanup 용. in-memory주문 스토어도 함께 초기화."""
    _SENT_ORDER_KEYS.clear()
    try:
        from trader.us.db.repos import reset_memory_stores
        reset_memory_stores()
    except Exception:
        pass
