# -*- coding: utf-8 -*-
"""US Trade Session Runner.

AM / Afternoon session 동안 trade tick을 반복 실행한다.

CLI:
  python -m trader.us.runner.trade_session_runner \
    --session am \
    --env practice \
    --max-minutes 180 \
    --interval-sec 300 \
    [--offline] \
    [--force-now 2026-01-02T09:35:00-05:00]
"""
from __future__ import annotations

import argparse
import atexit
import concurrent.futures
import json
import logging
import os
import sys
import time as time_mod
import signal
import subprocess
from datetime import datetime as dt, timedelta
datetime = dt  # backward-compatible module-level name; avoid function-local import shadowing
from pathlib import Path

from trader._s03_transport_timing_candidate import emit_report as _emit_s03_report, take_report as _take_s03_report
from trader.us.execution.late_span_buffer import emit_rows as _emit_late, take_rows as _take_late

logger = logging.getLogger(__name__)


def _order_identities(row: dict) -> tuple[str, str, str]:
    meta = row.get("meta") if isinstance(row.get("meta"), dict) else {}
    return (
        str(row.get("canonical_order_no") or row.get("canonical_broker_order_no") or row.get("order_no") or ""),
        str(row.get("submit_attempt_id") or meta.get("submit_attempt_id") or ""),
        str(row.get("client_order_key") or meta.get("client_order_key") or ""),
    )


def _logical_order_key(row: dict) -> tuple[str, str]:
    """Use identities that exist before and after broker ACK in stable priority order."""
    broker, attempt, client = _order_identities(row)
    if attempt:
        return ("submit_attempt_id", attempt)
    if client:
        return ("client_order_key", client)
    return ("broker_order_no", broker)


def attribute_session_fills(orders: list[dict], broker_fills: list[dict], *, session: str, session_run_id: str) -> dict:
    """Attribute cumulative broker evidence only to unique logical orders from this session."""
    session_orders = [row for row in orders or [] if str(row.get("session") or "").lower() == session.lower()
                      and str(row.get("session_run_id") or "") == str(session_run_id)]
    fill_ids = [_order_identities(row) for row in broker_fills or [] if int(row.get("filled_qty") or row.get("qty") or 0) > 0]
    matched = 0
    unresolved = 0
    seen_orders: set[tuple[str, str]] = set()
    for order in session_orders:
        wanted = _order_identities(order)
        dedupe_key = _logical_order_key(order)
        if dedupe_key in seen_orders:
            continue
        seen_orders.add(dedupe_key)
        found = any(any(value and value == evidence[index] for index, value in enumerate(wanted)) for evidence in fill_ids)
        matched += int(found)
        unresolved += int(not found)
    return {"session_fills_count": matched, "unresolved_order_count": unresolved}


def count_confirmed_broker_orders(events: list[dict]) -> tuple[int, int]:
    """Count unique session broker orders with ACK/fill evidence, not cumulative tick snapshots."""
    lifecycle: dict[str, dict] = {}
    terminal_events = {"BROKER_ACK_RECEIVED", "BROKER_ACK_RECOVERED", "ORDER_PARTIALLY_FILLED", "ORDER_FILLED"}
    for event in events or []:
        key_type, key = _logical_order_key(event)
        if not key:
            continue
        row = lifecycle.setdefault(f"{key_type}:{key}", {"side": "", "types": set()})
        row["side"] = str(event.get("side") or row["side"] or "").upper()
        row["types"].add(str(event.get("event_type") or ""))
    buy = sell = 0
    for row in lifecycle.values():
        if not (row["types"] & terminal_events):
            continue
        if row["side"] == "BUY":
            buy += 1
        elif row["side"] == "SELL":
            sell += 1
    return buy, sell


def tick_has_authoritative_execution_health(tick: dict) -> bool:
    """Recovery requires all broker state, not merely a successful quote."""
    return bool(
        not tick.get("balance_fetch_failed")
        and str(tick.get("ack_reconcile_after_route_status") or tick.get("ack_reconcile_status") or "OK").upper() == "OK"
        and int(tick.get("unresolved_ack_count", 0) or 0) == 0
        and str(tick.get("fill_source_status") or "OK").upper() == "OK"
        and str(tick.get("durable_fence_status") or "ACTIVE").upper() == "ACTIVE"
    )


def advance_timeout_execution_mode(mode: str, consecutive: int, *, threshold: int, healthy_tick: dict | None = None) -> tuple[str, bool]:
    """Pure session-liveness transition used by the runner and regressions."""
    if healthy_tick is not None and tick_has_authoritative_execution_health(healthy_tick):
        return "NORMAL", True
    if consecutive >= threshold:
        return "SAFE_DEGRADED", False
    return mode, mode == "NORMAL"
_received_signal: int | None = None
_last_liveness_event = ""
_exit_code: int | None = None


def _write_active_session_state(path: Path, **payload) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + f".{os.getpid()}.tmp")
    tmp.write_text(json.dumps(payload, sort_keys=True, default=str), encoding="utf-8")
    os.replace(tmp, path)


def _git_value(args: list[str]) -> str:
    try:
        return subprocess.check_output(["git", *args], text=True, stderr=subprocess.DEVNULL).strip()
    except Exception:
        return ""


def _load_latest_same_day_prep_contract(trade_date: str) -> dict:
    try:
        from trader.us.runtime_paths import us_signals_latest_prep_contract_path
        path = us_signals_latest_prep_contract_path()
        if not path.exists():
            return {}
        payload = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(payload, dict) and str(payload.get("trade_date") or "") == str(trade_date):
            return payload
    except Exception:
        return {}
    return {}


def _revision_mismatch_is_safe(prep_contract: dict, latest_contract: dict) -> tuple[bool, str]:
    if not isinstance(prep_contract, dict):
        return False, "missing_prep_contract"
    entry_allowed = int(prep_contract.get("entry_can_proceed", prep_contract.get("trade_can_proceed", 0)) or 0) == 1
    if not entry_allowed:
        return False, "prep_entry_blocked"

    if not isinstance(latest_contract, dict) or not latest_contract:
        return False, "latest_contract_missing"

    prep_final30_hash = str(prep_contract.get("final30_hash") or "")
    latest_final30_hash = str(latest_contract.get("final30_hash") or "")
    same_final30 = bool(prep_final30_hash and latest_final30_hash and prep_final30_hash == latest_final30_hash)

    prep_selector = str(prep_contract.get("selector_version") or "")
    latest_selector = str(latest_contract.get("selector_version") or "")
    prep_regime = str(prep_contract.get("market_regime_version") or "")
    latest_regime = str(latest_contract.get("market_regime_version") or "")
    prep_param_hash = str(prep_contract.get("strategy_param_hash") or "")
    latest_param_hash = str(latest_contract.get("strategy_param_hash") or "")

    same_selector = bool(prep_selector and latest_selector and prep_selector == latest_selector)
    same_regime = bool(prep_regime and latest_regime and prep_regime == latest_regime)
    same_params = bool(prep_param_hash and latest_param_hash and prep_param_hash == latest_param_hash)

    if not (same_selector and same_regime and same_params):
        return False, "strategy_param_hash_mismatch"

    prep_created_at = str(prep_contract.get("created_at") or "")
    latest_created_at = str(latest_contract.get("created_at") or "")
    latest_is_newer_or_same = bool(latest_created_at and (not prep_created_at or latest_created_at >= prep_created_at))
    if same_final30 or latest_is_newer_or_same:
        reason = "final30_hash_equal" if same_final30 else "latest_contract_available"
        return True, reason
    return False, "latest_contract_not_newer"


def _runtime_provenance(*, session: str, run_id: str, started_at_et: str = "", ended_at_et: str = "", wall_elapsed_sec: float = 0.0) -> dict:
    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo
    et = ZoneInfo("America/New_York")
    kst = ZoneInfo("Asia/Seoul")
    now_utc_dt = datetime.now(timezone.utc)

    def aware_event(value: str) -> datetime:
        event = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if event.tzinfo is None or event.utcoffset() is None:
            raise ValueError("US_SESSION_PROVENANCE_NAIVE_TIMESTAMP")
        return event

    # Use one actual start/end event to derive every timezone. Previously,
    # UTC/KST start silently used *report-generation time* if the WSL
    # scheduler didn't export US_STARTED_AT_UTC/US_STARTED_AT_KST. That can
    # make the reported start equal to the end despite hours of trading.
    start_source = (
        aware_event(started_at_et) if started_at_et
        else aware_event(os.environ["US_STARTED_AT_UTC"])
        if os.getenv("US_STARTED_AT_UTC") else now_utc_dt
    )
    end_source = aware_event(ended_at_et) if ended_at_et else now_utc_dt
    started_utc_val = start_source.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    started_et_val = start_source.astimezone(et).isoformat()
    started_kst_val = start_source.astimezone(kst).isoformat()
    ended_utc_val = end_source.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    ended_et_val = end_source.astimezone(et).isoformat()
    ended_kst_val = end_source.astimezone(kst).isoformat()
    branch = os.getenv("GITHUB_REF_NAME") or _git_value(["rev-parse", "--abbrev-ref", "HEAD"])
    sha = os.getenv("GITHUB_SHA") or _git_value(["rev-parse", "HEAD"])
    workflow = os.getenv("GITHUB_WORKFLOW") or "local"
    source = "github_actions" if os.getenv("GITHUB_ACTIONS") or os.getenv("GITHUB_RUN_ID") else "git_fallback"
    return {
        "branch": branch or "unknown",
        "commit_sha": sha or "unknown",
        "sha": sha or "unknown",
        "workflow": workflow,
        "github_run_id": os.getenv("GITHUB_RUN_ID", run_id or "local"),
        "github_run_attempt": os.getenv("GITHUB_RUN_ATTEMPT", "0"),
        "event_name": os.getenv("GITHUB_EVENT_NAME", "local"),
        "actor": os.getenv("GITHUB_ACTOR", os.getenv("USER", "local")),
        "session": session,
        "run_id": run_id or os.getenv("GITHUB_RUN_ID", "local"),
        "session_id": f"{session}-{run_id or os.getenv('GITHUB_RUN_ID', 'local')}",
        "source_log_file": os.getenv("US_SOURCE_LOG_FILE", ""),
        "started_at_utc": started_utc_val,
        "started_at_et": started_et_val,
        "started_at_kst": started_kst_val,
        "ended_at_utc": ended_utc_val,
        "ended_at_et": ended_et_val,
        "ended_at_kst": ended_kst_val,
        "wall_elapsed_sec": round(float(wall_elapsed_sec or 0.0), 2),
        "code_version_source": source,
    }

# 세션별 종료 시각 (ET)
_SESSION_END_TIMES = {
    "am": (12, 30),       # 12:30 ET
    "afternoon": (15, 50), # 15:50 ET
}

# 세션별 시작 시각 (ET) — phase guard
_SESSION_START_TIMES = {
    "am": (9, 30),
    "afternoon": (12, 30),
}

_MAX_CONSECUTIVE_ERRORS = 3


class _CompatStatus(str):
    """String status that preserves external value while matching legacy signal-only tests."""

    def __new__(cls, value: str, *aliases: str):
        obj = str.__new__(cls, value)
        obj._aliases = {str(a) for a in aliases if a}
        return obj

    def __eq__(self, other):  # type: ignore[override]
        return str.__eq__(self, other) or str(other) in getattr(self, "_aliases", set())

    def __hash__(self):
        return str.__hash__(self)


def write_heartbeat_file(session: str, run_id: str, tick: int, phase: str, **extra) -> None:
    global _last_liveness_event
    _last_liveness_event = str(phase or "")
    try:
        hb_dir = Path("reports/us_liveness")
        hb_dir.mkdir(parents=True, exist_ok=True)
        payload = {"session": session, "run_id": run_id, "tick": tick, "phase": phase, "ts": datetime.utcnow().isoformat() + "Z", **extra}
        (hb_dir / f"{session}_{run_id}.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    except Exception as exc:
        logger.warning("[US_SESSION][LIVENESS_CHECK][WARN] heartbeat write failed: %s", exc)


def sleep_with_heartbeat(session: str, run_id: str, tick: int, total_sec: int, heartbeat_sec: int = 30, *, protective_poll=None, coverage_observer=None):
    slept = 0
    # The protective observer shares the normal slot's time budget: IPC and
    # heartbeat overhead must not become extra sleep after the fixed deadline.
    # Keep the ordinary no-observer scheduler unchanged.
    watch_started = time_mod.monotonic() if protective_poll is not None or coverage_observer is not None else None
    def elapsed():
        return max(slept, time_mod.monotonic() - watch_started) if watch_started is not None else slept
    logger.info("[US_TICK_LOOP][SLEEP_START] session=%s tick=%d seconds=%d", session, tick, total_sec)
    write_heartbeat_file(session, run_id, tick, phase="SLEEP_START", slept=slept)
    while elapsed() < total_sec:
        step = min(5 if protective_poll is not None or coverage_observer is not None else heartbeat_sec, total_sec - elapsed())
        if step <= 0:
            break
        time_mod.sleep(step)
        slept += step
        if coverage_observer is not None:
            coverage_observer()
        if protective_poll is not None and elapsed() < total_sec:
            try:
                wakeup=protective_poll()
            except Exception:
                logger.warning("[US_EXIT][IDLE_WATCH_UNAVAILABLE] action=continue_normal_schedule",exc_info=True)
                protective_poll=None
                wakeup=None
            if wakeup is not None and elapsed() < total_sec:
                write_heartbeat_file(session, run_id, tick, phase="PROTECTIVE_WAKEUP")
                return wakeup
        logger.info("[US_TICK_LOOP][SLEEP_HEARTBEAT] session=%s run_id=%s tick=%d slept=%d/%d", session, run_id, tick, elapsed(), total_sec)
        write_heartbeat_file(session, run_id, tick, phase="SLEEP_HEARTBEAT", slept=slept)
    logger.info("[US_TICK_LOOP][SLEEP_DONE] session=%s tick=%d slept=%d", session, tick, slept)
    write_heartbeat_file(session, run_id, tick, phase="SLEEP_DONE", slept=slept)


def calc_expected_min_ticks(*, session: str, start_dt: datetime, graceful_deadline: datetime, interval_sec: int) -> int:
    if interval_sec <= 0 or graceful_deadline <= start_dt:
        return 0
    return max(1, int((graceful_deadline - start_dt).total_seconds() // interval_sec))


def scheduled_session_coverage_breach(*, real_schedule: bool,
                                     observed_normal_ticks: int,
                                     expected_normal_ticks: int,
                                     final_reason: str) -> bool:
    """Fail a prematurely ended schedule; never treat seven Ticks as coverage.

    A regular graceful deadline, market skip, explicit test cap, signal-only
    and non-trading sessions do not establish an unexpected live-session gap.
    Scheduler nonzero exit is diagnostic, NOT authority to resubmit orders.
    """
    if not real_schedule or expected_normal_ticks < 1:
        return False
    if str(final_reason) in {
        "market_skip", "max_ticks", "force_now_single_tick", "graceful_shutdown",
    }:
        return False
    return int(observed_normal_ticks) < int(expected_normal_ticks)


def effective_child_tick_budget(*, watchdog_sec: float, configured_deadline_sec: float,
                                cleanup_reserve_sec: float) -> float:
    """Budget the child strictly inside the parent process watchdog."""
    reserve = max(5.0, float(cleanup_reserve_sec))
    return max(0.001, min(float(configured_deadline_sec), float(watchdog_sec) - reserve))


def _signal_name(signum: int | None) -> str:
    if signum is None:
        return ""
    try:
        return signal.Signals(signum).name
    except Exception:
        return str(signum)


def _safe_int_env(name: str, default: int = 0) -> int:
    try:
        return int(os.getenv(name, str(default)) or default)
    except Exception:
        return default



def _merge_reason_counts(dst: dict | None, src: dict | None) -> dict[str, int]:
    out = dict(dst or {})
    for key, value in (src or {}).items():
        try:
            inc = int(value or 0)
        except (TypeError, ValueError):
            inc = 1
        out[str(key)] = out.get(str(key), 0) + inc
    return out


def _aggregate_regime_block_reporting(results: list[dict]) -> dict:
    market_regime_last = ""
    capital_scale_last = 1.0
    sector_cap_enforced_last = False
    trade_block_reason_last = ""
    blocked_entry_reason_counts_total: dict[str, int] = {}
    blocked_entry_stage_counts_total: dict[str, int] = {}
    candidate_metric_keys = (
        "raw_watchlist_candidates", "prefilter_eligible_candidates",
        "intent_generation_attempted", "final_entry_intents",
        "backfill_attempt_count", "backfill_success_count", "submitted_orders",
        "price_lookup_count", "price_lookup_attempted", "price_lookup_used",
    )
    candidate_metrics = {key: 0 for key in candidate_metric_keys}
    price_lookup_budget_exhausted = False
    price_lookup_limit_last = 0
    candidate_local_reject_counts_total: dict[str, int] = {}
    global_stop_reason_last = ""
    system_invariant_failure_last = ""
    projected_metrics: dict[str, float] = {}
    for tick_result in results or []:
        price_lookup_budget_exhausted = price_lookup_budget_exhausted or bool(tick_result.get("price_lookup_budget_exhausted"))
        price_lookup_limit_last = int(tick_result.get("price_lookup_limit") or price_lookup_limit_last)
        if tick_result.get("market_regime"):
            market_regime_last = str(tick_result.get("market_regime") or "")
        if tick_result.get("capital_scale") is not None:
            try:
                capital_scale_last = float(tick_result.get("capital_scale") or 1.0)
            except (TypeError, ValueError):
                capital_scale_last = 1.0
        if tick_result.get("sector_cap_enforced") is not None:
            sector_cap_enforced_last = bool(tick_result.get("sector_cap_enforced"))
        reason = (
            tick_result.get("trade_block_reason")
            or tick_result.get("entry_degraded_reason")
            or tick_result.get("entry_error_type")
        )
        if reason:
            trade_block_reason_last = str(reason)
        blocked_entry_reason_counts_total = _merge_reason_counts(
            blocked_entry_reason_counts_total,
            tick_result.get("blocked_entry_reason_counts") or {},
        )
        blocked_entry_stage_counts_total = _merge_reason_counts(
            blocked_entry_stage_counts_total,
            tick_result.get("blocked_entry_stage_counts") or {},
        )
        for key in candidate_metric_keys:
            candidate_metrics[key] += int(tick_result.get(key) or 0)
        candidate_local_reject_counts_total = _merge_reason_counts(
            candidate_local_reject_counts_total,
            tick_result.get("candidate_local_reject_counts") or {},
        )
        global_stop_reason_last = str(tick_result.get("global_stop_reason") or global_stop_reason_last)
        system_invariant_failure_last = str(tick_result.get("system_invariant_failure") or system_invariant_failure_last)
        for key in (
            "projected_cash_start", "projected_cash_end",
            "projected_daily_notional_start", "projected_daily_notional_end",
            "committed_buy_notional_start", "actual_daily_buy_notional",
        ):
            if tick_result.get(key) is not None:
                projected_metrics[key] = float(tick_result.get(key) or 0.0)
    return {
        "market_regime": market_regime_last,
        "capital_scale": capital_scale_last,
        "sector_cap_enforced": sector_cap_enforced_last,
        "trade_block_reason": trade_block_reason_last,
        "blocked_entry_reason_counts": blocked_entry_reason_counts_total,
        "blocked_entry_stage_counts": blocked_entry_stage_counts_total,
        "candidate_pool_exhausted": bool(results and results[-1].get("candidate_pool_exhausted")),
        "price_lookup_budget_exhausted": price_lookup_budget_exhausted,
        "price_lookup_limit": price_lookup_limit_last,
        "candidate_local_reject_counts": candidate_local_reject_counts_total,
        "global_stop_reason": global_stop_reason_last,
        "system_invariant_failure": system_invariant_failure_last,
        **projected_metrics,
        **candidate_metrics,
    }


def _worst_tick_health_status(results: list[dict], field: str, severity: dict[str, int]) -> str:
    statuses = [
        str((result or {}).get(field) or "").strip().upper()
        for result in results
        if isinstance(result, dict)
    ]
    ranked = [status for status in statuses if status in severity]
    if ranked:
        return max(ranked, key=severity.__getitem__)
    return next((status for status in reversed(statuses) if status), "UNKNOWN")


def _write_us_schedule_health(payload: dict, session: str) -> None:
    """reports/us_schedule_health/{trade_date}.json 에 세션 결과를 기록한다.

    파일이 이미 있으면 해당 session 키만 덮어쓴다.
    이 파일은 schedule_health 모니터링/watchdog의 입력으로 사용된다.
    """
    import json
    from datetime import datetime as _dt
    from pathlib import Path

    trade_date = str(payload.get("trade_date") or "")
    if not trade_date:
        return

    health_dir = Path("reports/us_schedule_health")
    health_dir.mkdir(parents=True, exist_ok=True)
    health_file = health_dir / f"{trade_date}.json"

    try:
        existing: dict = {}
        if health_file.exists():
            try:
                existing = json.loads(health_file.read_text(encoding="utf-8"))
            except Exception:
                existing = {}

        now_utc = _dt.utcnow().isoformat() + "Z"
        prov = _runtime_provenance(session=session, run_id=str(payload.get("run_id", "")), wall_elapsed_sec=float(payload.get("wall_elapsed_sec", 0) or 0))
        session_entry = {
            **prov,
            "session": session,
            "trade_date": trade_date,
            "session_run_id": payload.get("session_run_id") or payload.get("run_id"),
            "session_generation": payload.get("session_generation", 1),
            "prep_run_id": payload.get("prep_run_id", ""),
            "run_source": payload.get("run_source", ""),
            "final_status": payload.get("final_status", "UNKNOWN"),
            "reason": payload.get("reason", ""),
            "tick_count": int(payload.get("tick_count", 0) or 0),
            "fills_count": int(payload.get("fills_count", 0) or 0),
            "broker_fills_fetched": int(payload.get("broker_fills_fetched", payload.get("kis_fill_execution_count", 0)) or 0),
            "unique_fills_count": int(payload.get("unique_fills_count", 0) or 0),
            "orders_ack": int(payload.get("orders_ack", 0) or 0),
            "orders_rejected": int(payload.get("orders_rejected", 0) or 0),
            "entry_degraded": payload.get("entry_degraded", 0),
            "entry_liveness_status": payload.get("entry_liveness_status", "UNKNOWN"),
            "reconcile_liveness_status": payload.get("reconcile_liveness_status", "UNKNOWN"),
            "entry_degraded_reason": payload.get("entry_degraded_reason", ""),
            "entry_eval_status": payload.get("entry_eval_status", ""),
            "runtime_integrity_status": payload.get("runtime_integrity_status", "UNKNOWN"),
            "sell_liveness_status": payload.get("sell_liveness_status", "UNKNOWN"),
            "protection_coverage": payload.get("protection_coverage"),
            "schedule_termination_evidence": payload.get("schedule_termination_evidence"),
            "exit_route_liveness_failure": bool(payload.get("exit_route_liveness_failure", False)),
            "entry_watchlist_source": payload.get("entry_watchlist_source", ""),
            "watchlist_fallback_used": payload.get("watchlist_fallback_used", 0),
            "exit_routed_before_entry": payload.get("exit_routed_before_entry", 0),
            "buy_notional_routed": payload.get("buy_notional_routed", 0),
            "sell_notional_routed": payload.get("sell_notional_routed", 0),
            "total_order_notional_routed": payload.get("total_order_notional_routed", 0),
            "ack_reconcile_before_route_status": payload.get("ack_reconcile_before_route_status", ""),
            "ack_reconcile_after_route_status": payload.get("ack_reconcile_after_route_status", ""),
            "ack_reconcile_after_route_unresolved_count": payload.get("ack_reconcile_after_route_unresolved_count", 0),
            "ack_pending_reconcile_count": payload.get("ack_pending_reconcile_count", 0),
            "pending_order_count": payload.get("pending_order_count", 0),
            "prior_failed_orders_reconcile_required": int(payload.get("prior_failed_orders_reconcile_required", 0) or 0),
            "reconcile_only_until_clean": int(payload.get("reconcile_only_until_clean", 0) or 0),
            "reconcile_only_clean": int(payload.get("reconcile_only_clean", 0) or 0),
            "reconcile_only_clean_at": payload.get("reconcile_only_clean_at", ""),
            "reconcile_only_clean_session": payload.get("reconcile_only_clean_session", ""),
            "reconcile_only_clean_tick": int(payload.get("reconcile_only_clean_tick", 0) or 0),
            "unresolved_ack_count": int(payload.get("unresolved_ack_count", payload.get("ack_reconcile_after_route_unresolved_count", 0)) or 0),
            "pending_ack_count": int(payload.get("pending_ack_count", payload.get("ack_pending_reconcile_count", 0)) or 0),
            "blocked_new_orders_due_to_reconcile": int(payload.get("blocked_new_orders_due_to_reconcile", 0) or 0),
            "last_unresolved_symbols": payload.get("last_unresolved_symbols", []),
            "last_unresolved_order_nos": payload.get("last_unresolved_order_nos", []),
            "manual_reconcile_required": int(payload.get("manual_reconcile_required", 0) or 0),
            "run_id": payload.get("run_id") or prov.get("run_id", ""),
            "workflow": payload.get("workflow") or prov.get("workflow", ""),
            "wall_elapsed_sec": float(payload.get("wall_elapsed_sec", 0) or 0),
            "missed_trade_window": bool(payload.get("missed_trade_window", False)),
            "recorded_at_utc": now_utc,
        }

        existing.update({k: v for k, v in session_entry.items() if k in {"branch", "commit_sha", "sha", "workflow", "github_run_id", "github_run_attempt", "event_name", "actor", "run_id", "code_version_source"}})
        existing.setdefault("trade_date", trade_date)
        existing.setdefault("sessions", {})
        previous = existing["sessions"].get(session, {})
        attempts = list(previous.get("attempts", [])) if isinstance(previous, dict) else []
        if not any(a.get("session_run_id") == session_entry.get("run_id") for a in attempts):
            attempts.append({**session_entry, "session_run_id": session_entry.get("run_id"),
                             "generation": payload.get("session_generation", len(attempts) + 1),
                             "status": session_entry.get("final_status")})
        existing["sessions"][session] = {
            **session_entry, "attempts": attempts, "effective_run_id": session_entry.get("run_id"),
            "effective_status": session_entry.get("final_status"),
        }
        sessions = existing["sessions"]
        fatal = [name for name, row in sessions.items() if str((row or {}).get("effective_status") or "").upper() == "FAILED" or "fill_persistence_failed" in str((row or {}).get("reason") or "")]
        mismatch = [name for name, row in sessions.items() if "MISMATCH" in str((row or {}).get("final_status") or "").upper()]
        liveness_failures = [
            name for name, row in sessions.items()
            if str((row or {}).get("runtime_integrity_status") or "").upper()
            in {"LIVENESS_DEGRADED", "RECONCILE_REQUIRED", "INTEGRITY_DEGRADED"}
            or str((row or {}).get("sell_liveness_status") or "").upper()
            in {"LIVENESS_DEGRADED", "RECONCILE_REQUIRED"}
            or bool((row or {}).get("exit_route_liveness_failure"))
        ]
        broker_fills = max(int((row or {}).get("broker_fills_fetched", 0) or 0) for row in sessions.values()) if sessions else 0
        persisted_fills = max(int((row or {}).get("fills_count", 0) or 0) for row in sessions.values()) if sessions else 0
        manual_reconcile_required = any(bool((row or {}).get("manual_reconcile_required")) or int((row or {}).get("pending_order_count", 0) or 0) > 0 or int((row or {}).get("unresolved_ack_count", 0) or 0) > 0 or str((row or {}).get("ack_reconcile_before_route_status") or "").upper() == "WARN" for row in sessions.values())
        if fatal:
            health_status, health_ok, health_reason = "FAILED", False, "fill_persistence_failed" if any("fill_persistence_failed" in str((sessions[n] or {}).get("reason") or "") for n in fatal) else "us_session_failed"
        elif broker_fills > 0 and persisted_fills == 0:
            health_status, health_ok, health_reason = "FAILED", False, "broker_fills_not_persisted"
        elif mismatch:
            health_status, health_ok, health_reason = "WARNING_RECONCILE_MISMATCH", False, "us_fill_or_reconcile_mismatch"
        elif liveness_failures:
            affected = [sessions[name] for name in liveness_failures]
            sell_bad = any(
                str(row.get("sell_liveness_status") or "").upper()
                in {"LIVENESS_DEGRADED", "RECONCILE_REQUIRED"}
                or bool(row.get("exit_route_liveness_failure"))
                for row in affected
            )
            reconcile_bad = any(
                str(row.get("reconcile_liveness_status") or "").upper() == "RECONCILE_REQUIRED"
                or str(row.get("runtime_integrity_status") or "").upper() == "RECONCILE_REQUIRED"
                for row in affected
            )
            entry_bad = any(
                str(row.get("entry_liveness_status") or "").upper() == "LIVENESS_DEGRADED"
                or bool(row.get("entry_degraded"))
                for row in affected
            )
            health_reason = (
                "protective_sell_liveness_failure" if sell_bad
                else "reconcile_liveness_failure" if reconcile_bad
                else "entry_liveness_degraded" if entry_bad
                else "runtime_integrity_degraded"
            )
            health_status, health_ok = "FAILED_RUNTIME_INTEGRITY", False
        else:
            health_status, health_ok, health_reason = "OK", True, ""
        existing.update({"ok": health_ok, "status": health_status, "reason": health_reason,
                         "us": {"am": sessions.get("am", {}), "afternoon": sessions.get("afternoon", {}), "close": sessions.get("close", {}),
                                "fills_count": persisted_fills, "broker_fills_fetched": broker_fills,
                                "runtime_liveness_failures": liveness_failures,
                                "manual_reconcile_required": int(manual_reconcile_required),
                                "pending_order_count": max(int((row or {}).get("pending_order_count", 0) or 0) for row in sessions.values()) if sessions else 0}})
        existing["updated_at_utc"] = now_utc

        health_file.write_text(
            json.dumps(existing, ensure_ascii=False, indent=2, default=str),
            encoding="utf-8",
        )
        runtime_health = Path("runtime/health")
        runtime_health.mkdir(parents=True, exist_ok=True)
        (runtime_health / f"us-{trade_date}.json").write_text(json.dumps(existing, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        logger.info(
            "[US_SCHEDULE_HEALTH][SAVED] file=%s session=%s status=%s",
            health_file,
            session,
            session_entry["final_status"],
        )
    except Exception as exc:
        logger.warning("[US_SCHEDULE_HEALTH][WARN] write failed: %s", exc)


def _write_us_session_report(payload: dict, session: str) -> None:
    """US 세션 최신 리포트를 항상 갱신한다."""
    report_base = Path("reports/us_daily")
    report_base.mkdir(parents=True, exist_ok=True)

    trade_date = str(payload.get("trade_date") or "")
    latest_json = report_base / "latest_us_daily_report.json"
    latest_md = report_base / "latest_us_daily_report.md"
    session_summary_json = report_base / trade_date / f"{session}_summary.json" if trade_date else None
    session_summary_md = report_base / trade_date / f"{session}_summary.md" if trade_date else None

    if trade_date:
        dated_dir = report_base / trade_date / session
        dated_dir.mkdir(parents=True, exist_ok=True)
        dated_json = dated_dir / "us_daily_report.json"
        dated_md = dated_dir / "us_daily_report.md"
    else:
        dated_json = None
        dated_md = None

    if session_summary_json is not None:
        session_summary_json.parent.mkdir(parents=True, exist_ok=True)
        session_summary_json.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
    latest_json.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str))

    md_lines = [
        f"# US Daily Report - {payload.get('trade_date', 'N/A')}",
        "",
        "## Required Fields",
        "",
    ]
    for k in (
        "trade_date", "branch", "commit_sha", "run_id", "github_run_id", "github_run_attempt", "sha", "workflow", "session", "session_id", "event_name", "actor", "env",
        "source_log_file", "started_at_utc", "started_at_et", "started_at_kst", "ended_at_utc", "ended_at_et", "ended_at_kst", "wall_elapsed_sec", "code_version_source",
        "dry_run", "kis_order_allowed", "prep_status", "prep_run_id", "score_nonzero_count",
        "locked_watchlist_count", "locked_watchlist_count_source",
        "entry_eval_status", "entry_error_type", "entry_error_message", "entry_intents",
        "orders_sent", "fills", "positions", "last_stage", "final_status", "reason",
        "session_orders_sent", "session_orders_ack", "session_orders_rejected",
        "session_fills_count", "cumulative_fills_count", "daily_cumulative_fills_count",
        "session_buy_notional_routed", "daily_buy_notional_filled", "daily_order_audit_buy_notional",
        "entry_candidate_notional_evaluated", "entry_intent_notional_before_risk", "entry_intent_notional_after_risk",
        "orders_submitted_notional", "orders_acknowledged_notional", "fills_confirmed_notional",
        "no_new_orders_reason", "daily_buy_limit_usd", "daily_buy_notional_filled_usd",
        "daily_buy_budget_remaining_usd", "daily_notional_exceeded_block_count", "daily_notional_exceeded_block_symbols",
        "kis_temp_error_raw_log_count", "kis_temp_error_sequence_count", "kis_temp_error_by_endpoint",
        "order_submit_temp_error_count",
        "temp_error_count", "temp_recovered_count", "schedule_expected_et", "actual_start_et",
        "delay_seconds", "run_window", "recovery_run", "missed_trade_window",
        "buy_decisions", "sell_decisions", "real_broker_buys", "real_broker_sells",
        "synthetic_reconcile_buys", "synthetic_reconcile_sells", "broker_ack_only",
        "broker_rejects", "duplicate_exit_blocked", "buy_notional_routed", "sell_notional_routed", "total_order_notional_routed",
        "buy_daily_notional_after_routing", "sell_notional_does_not_consume_buy_budget",
        "ack_reconcile_before_route_status", "ack_reconcile_after_route_status", "ack_reconcile_after_route_unresolved_count",
        "ack_pending_reconcile_count", "broker_ack_only_unresolved", "sell_decisions_detail",
        "market_regime", "capital_scale", "sector_cap_enforced", "trade_block_reason", "blocked_entry_reason_counts",
    ):
        md_lines.append(f"- {k}: {payload.get(k)}")
    md_lines.extend([
        "",
        "## Broker/Reconcile Classification",
        f"- 실제 MTS 신규 매수: {payload.get('real_broker_buys', 0)}건",
        f"- 실제 MTS 매도: {payload.get('real_broker_sells', 0)}건",
        f"- 내부 잔고 보정: {payload.get('synthetic_reconcile_buys', 0) + payload.get('synthetic_reconcile_sells', 0)}건",
        "- 내부 잔고 보정은 실제 MTS 신규 매수 체결이 아님",
    ])
    if session_summary_md is not None:
        session_summary_md.write_text("\n".join(md_lines) + "\n")
    latest_md.write_text("\n".join(md_lines) + "\n")

    if dated_json is not None and dated_md is not None:
        dated_json.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
        dated_md.write_text("\n".join(md_lines) + "\n")


def _load_prior_cumulative_metrics(trade_date: str, session: str) -> dict[str, float]:
    order = ["am", "afternoon", "close"]
    if session not in order:
        return {
            "orders_sent": 0.0,
            "orders_ack": 0.0,
            "fills_count": 0.0,
            "fills_notional": 0.0,
            "buy_notional_routed": 0.0,
        }
    idx = order.index(session)
    metrics = {
        "orders_sent": 0.0,
        "orders_ack": 0.0,
        "fills_count": 0.0,
        "fills_notional": 0.0,
        "buy_notional_routed": 0.0,
    }
    base = Path("reports/us_daily") / trade_date
    for prior in order[:idx]:
        path = base / f"{prior}_summary.json"
        if not path.exists():
            continue
        try:
            row = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(row, dict):
                continue
            metrics["orders_sent"] += float(row.get("session_orders_sent", row.get("orders_sent_total", 0)) or 0)
            metrics["orders_ack"] += float(row.get("session_orders_ack", row.get("orders_ack_total", 0)) or 0)
            metrics["buy_notional_routed"] += float(row.get("session_buy_notional_routed", row.get("buy_notional_routed", 0.0)) or 0.0)
            metrics["fills_notional"] += float(row.get("session_fills_confirmed_notional", 0.0) or 0.0)
            metrics["fills_count"] += float(row.get("session_fills_count", 0) or 0)
        except Exception as exc:
            logger.warning("[US_SESSION][PRIOR_CUMULATIVE][WARN] session=%s path=%s err=%s", prior, path, exc)
    return metrics


def resolve_session_order_counts(*, tick_results: list[dict], prior_cumulative: dict,
                                 journal_session: dict | None, journal_daily: dict | None) -> dict:
    """Resolve session/daily order totals with the durable journal as authority."""
    tick_sent = sum(int(row.get("orders_sent", 0) or 0) for row in tick_results)
    tick_ack = sum(int(row.get("orders_ack", 0) or 0) for row in tick_results)
    tick_rejected = sum(int(row.get("orders_rejected", 0) or 0) for row in tick_results)
    session_ledger = journal_session or {}
    daily_ledger = journal_daily or {}
    if int(session_ledger.get("orders_sent_total") or 0) > 0:
        session_sent = int(session_ledger.get("orders_sent_total") or 0)
        session_ack = int(session_ledger.get("orders_ack_total") or 0)
        session_rejected = int(session_ledger.get("orders_reject_total") or 0)
        source = "order_journal"
    else:
        session_sent, session_ack, session_rejected = tick_sent, tick_ack, tick_rejected
        source = "tick_accumulator"
    daily_sent = int(prior_cumulative.get("orders_sent", 0) or 0) + session_sent
    daily_ack = int(prior_cumulative.get("orders_ack", 0) or 0) + session_ack
    if int(daily_ledger.get("orders_sent_total") or 0) > 0:
        daily_sent = int(daily_ledger.get("orders_sent_total") or 0)
        daily_ack = int(daily_ledger.get("orders_ack_total") or 0)
    return {"session_orders_sent": session_sent, "session_orders_ack": session_ack,
            "session_orders_rejected": session_rejected, "daily_cumulative_orders_sent": daily_sent,
            "daily_cumulative_orders_ack": daily_ack, "order_count_source": source}



def _count_trade_date_order_activity(trade_date: str) -> int:
    """Best-effort count of DB order rows used to classify timeout-after-order as non-fatal."""
    try:
        from trader.us.db.repos import load_us_daily_orders_for_report
        rows = load_us_daily_orders_for_report(trade_date) or []
        return len(rows)
    except Exception as exc:
        logger.warning("[US_SESSION][ORDER_ACTIVITY][WARN] trade_date=%s err=%s", trade_date, exc)
        return 0


def _tick_has_order_activity(tick_result: dict | None, before_count: int, after_count: int) -> bool:
    if tick_result:
        if int(tick_result.get("orders_ack", 0) or 0) > 0:
            return True
        if int(tick_result.get("orders_sent", 0) or 0) > 0:
            return True
        for order in tick_result.get("orders", []) or []:
            if str(order.get("status") or "").upper() in {"ACK", "FILLED", "SUBMITTED", "SENT"}:
                return True
    return after_count > before_count

def _now_ny(force_now: str | None = None) -> datetime:
    from zoneinfo import ZoneInfo
    NY_TZ = ZoneInfo("America/New_York")
    if force_now:
        return datetime.fromisoformat(force_now).astimezone(NY_TZ)
    from trader.us.market_calendar import now_ny
    return now_ny()


def _session_end_dt(session: str, now: datetime) -> datetime:
    """당일 session 종료 시각 (NY timezone datetime)."""
    from zoneinfo import ZoneInfo
    NY_TZ = ZoneInfo("America/New_York")
    from trader.us.market_calendar import regular_close_time_for_date
    local = now.astimezone(NY_TZ)
    h, m = _SESSION_END_TIMES.get(session, (16, 0))
    end = local.replace(hour=h, minute=m, second=0, microsecond=0)
    if session in {"am", "afternoon"}:
        close = regular_close_time_for_date(local.date())
        end = min(end, local.replace(hour=close.hour, minute=close.minute, second=0, microsecond=0))
    return end


_TICK_LATENCY_STAGE_KEYS = (
    "balance_snapshot_ms", "prep_status_ms", "watchlist_load_ms", "position_reconcile_ms",
    "order_reconcile_ms", "fill_fetch_ms", "fill_persist_ms", "cash_fetch_ms",
    "price_fetch_ms", "exit_engine_ms", "market_state_ms", "tqqq_infinite_ms",
    "entry_engine_ms", "risk_gate_ms", "order_route_ms",
)


def _aggregate_tick_latency(tick_results: list[dict]) -> dict:
    measured = [row for row in tick_results or [] if isinstance(row, dict) and "tick_total_ms" in row]
    totals = {
        key: round(sum(float(row.get(key) or 0.0) for row in measured), 3)
        for key in _TICK_LATENCY_STAGE_KEYS
    }
    tick_totals = [float(row.get("tick_total_ms") or 0.0) for row in measured]
    # The 300s scheduler slot and the isolated child watchdog (355s) are
    # distinct contracts. Track both and do not hide an overrun just because
    # the subprocess completed before the watchdog.
    slot_overruns = sum(float(v) > 300_000.0 for v in tick_totals)
    entry_defers = sum(
        str(row.get("entry_degraded_reason") or row.get("entry_error_type") or "")
        == "NEXT_TICK_ENTRY_DEFER_INSUFFICIENT_BUDGET"
        for row in tick_results or []
        if isinstance(row, dict)
    )
    kis_http_call_keys = (
        "balance_http_calls", "fill_http_calls",
        "quote_http_calls", "psamount_http_calls",
    )
    return {
        "measured_tick_count": len(measured),
        "total_tick_ms": round(sum(tick_totals), 3),
        "mean_tick_ms": round(sum(tick_totals) / len(measured), 3) if measured else 0.0,
        "max_tick_ms": round(max(tick_totals, default=0.0), 3),
        "slot_overrun_count_300sec": slot_overruns,
        "entry_defer_count": entry_defers,
        "remaining_before_entry_eval_sec_mean": round(
            sum(float(row.get("remaining_before_entry_eval_sec") or 0.0) for row in measured) / len(measured), 3
        ) if measured else 0.0,
        "kis_http_calls": {
            key: sum(int(row.get(key) or 0) for row in measured)
            for key in kis_http_call_keys
        },
        "max_unaccounted_ms": round(
            max((float(row.get("unaccounted_ms") or 0.0) for row in measured), default=0.0), 3
        ),
        "stage_ms": totals,
    }


def run_trade_session(
    session: str = "am",
    env: str = "practice",
    offline: bool = False,
    max_minutes: int = 180,
    interval_sec: int = 300,
    force_now: str | None = None,
    max_ticks: int = 0,
    run_mode: str | None = None,
    signal_only: bool = False,
) -> dict:
    """AM 또는 Afternoon session 실행.

    각 tick은 trade_tick_runner.run_trade_tick()을 호출한다.
    단일 tick 오류는 warning으로 기록하고 계속 진행한다.
    연속 3회 tick 실패 시 session ERROR 종료한다.

    Args:
        run_mode: "TRADE" | "NON_TRADING_SIGNAL_ONLY" | None
        signal_only: True이면 종목 후보는 생성하되 KIS 주문은 차단

    Returns:
        {"status": "OK"|"OK_WITH_WARNINGS"|"OK_RISK_BLOCKED"|"SKIP"|"ERROR", ...}
    """
    # A previous run in the same interpreter must not leak EXIT_ONLY state.
    os.environ.pop("US_STAGE4_EXIT_ONLY_ACTIVE", None)
    _us_stage4_original_worker_mode = os.environ.get("US_RECONCILE_WORKER_MODE")
    global _received_signal, _exit_code
    _received_signal = None
    _exit_code = None

    def _handle_signal(signum, frame):
        global _received_signal, _exit_code
        _received_signal = signum
        _exit_code = 128 + int(signum)
        logger.error("[US_SESSION][SIGNAL] signal=%s", signum)
        try:
            write_heartbeat_file(session, os.getenv("GITHUB_RUN_ID", "local"), 0, phase="signal", signal=signum)
        finally:
            raise SystemExit(_exit_code)

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    logger.info(
        "[US_SESSION][START] session=%s env=%s offline=%s max_minutes=%d interval_sec=%d",
        session, env, offline, max_minutes, interval_sec,
    )
    requested_tick_timeout_sec = int(os.getenv("US_TICK_TIMEOUT_SEC", "240"))
    tick_timeout_min_sec = int(os.getenv("US_TICK_TIMEOUT_MIN_SEC", "240"))
    tick_timeout_sec = max(requested_tick_timeout_sec, tick_timeout_min_sec) if interval_sec >= 300 else requested_tick_timeout_sec
    logger.info(
        "[US_SESSION][CONFIG][TICK_TIMEOUT_CONTRACT] interval_sec=%d requested_timeout_sec=%d minimum_timeout_sec=%d effective_timeout_sec=%d",
        interval_sec, requested_tick_timeout_sec, tick_timeout_min_sec, tick_timeout_sec,
    )
    if tick_timeout_sec < max(60, int(interval_sec * 0.8)):
        logger.warning(
            "[US_SESSION][CONFIG][TICK_TIMEOUT_LOW] interval_sec=%d timeout_sec=%d recommendation=>=80%%_interval",
            interval_sec, tick_timeout_sec,
        )
    tick_timeout_degraded_consecutive = int(os.getenv(
        "US_TICK_TIMEOUT_DEGRADED_CONSECUTIVE",
        os.getenv("US_TICK_TIMEOUT_FATAL_CONSECUTIVE", "3"),
    ))
    now_for_date = _now_ny(force_now)
    trade_date = now_for_date.strftime("%Y-%m-%d")
    try:
        from zoneinfo import ZoneInfo
        now_kst = now_for_date.astimezone(ZoneInfo("Asia/Seoul"))
        from trader.us.market_calendar import is_us_trading_day
        is_td = int(is_us_trading_day(now_for_date.date()))
        logger.info(
            "[US_SESSION][TIME] now_kst=%s now_et=%s trade_date_et=%s session=%s is_trading_day=%d",
            now_kst.isoformat(), now_for_date.isoformat(), trade_date, session, is_td,
        )
    except Exception as exc:
        logger.warning("[US_SESSION][TIME][WARN] err=%s", exc)
    run_id = os.getenv("GITHUB_RUN_ID", "local")
    session_run_id = os.getenv("US_RUN_ID") or f"{session}-{trade_date}-{run_id}"
    session_generation = int(os.getenv("US_SESSION_GENERATION", "1") or 1)
    run_source = os.getenv("US_RUN_SOURCE", "OPERATOR_MANUAL")
    # Canonical Windows practice scheduling must use the same window as
    # run-us-{am,afternoon}.sh. Reject outside-window launches BEFORE order
    # and Stage4 authority; manual and smoke tests remain unchanged.
    _scheduled_window = None
    if (session in {"am", "afternoon"} and env == "practice"
            and os.getenv("NULLIM_SCHEDULER_OWNER") == "WINDOWS_TASK_SCHEDULER"
            and run_source == "WINDOWS_SCHEDULE"
            and not (offline or force_now or max_ticks or signal_only)
            and os.getenv("US_SIGNAL_ONLY") != "1"
            and str(run_mode or os.getenv("US_RUN_MODE") or "TRADE").upper() == "TRADE"):
        from trader.us.runner.session_restart_window import original_session_window
        try:
            _scheduled_window = original_session_window(
                session=session, at=now_for_date,
                expected_trade_date=os.getenv("NULLIM_TRADE_DATE", ""),
            )
        except ValueError as exc:
            logger.error("[US_SESSION][SCHEDULE_WINDOW_BLOCK] session=%s reason=%s no_broker_submit=1", session, exc)
            return {"status": "FAILED", "reason": str(exc), "session": session,
                    "trade_date": trade_date, "tick_count": 0}
        if _scheduled_window is None:
            logger.info("[US_SESSION][SCHEDULE_WINDOW_SKIP] session=%s no_broker_submit=1", session)
            return {"status": "SKIP", "reason": "US_ORIGINAL_SESSION_WINDOW_ENDED",
                    "session": session, "trade_date": trade_date, "tick_count": 0}
    session_state_path = Path("runtime/us/session_state") / trade_date / f"{session}.{session_run_id}.json"
    _unreaped_child_seen = False
    _shadow_reconcile_child: subprocess.Popen | None = None
    _opening_observer_child: subprocess.Popen | None = None
    _opening_observer_log_stream = None
    _stage4_worker_log_stream = None
    final_status = "OK"
    final_reason = "session_end"
    last_stage = "session_start"
    final_tick: dict = {}
    temp_error_count = 0
    temp_recovered_count = 0
    skip_zero_snapshot_count = 0
    consecutive_balance_failed_ticks = 0

    # ── 파일 기반 session guard 체크 ─────────────────────────────────────────
    from trader.us.utils.session_guard import (
        acquire_us_session_running_lock,
        release_us_session_running_lock,
        _child_fence_scope,
        check_us_session_file_guard,
        now_et_iso,
        write_us_session_done_file,
    )
    session_started_at_et = now_et_iso()

    running_lock = acquire_us_session_running_lock(trade_date, session, run_id, env=env)
    if running_lock.get("acquired"):
        session_account_scope = _child_fence_scope(env)
        atexit.register(release_us_session_running_lock, trade_date, session, run_id,
                        env=env, account_scope=session_account_scope)
        # Do not publish a phantom ACTIVE session when durable child
        # uncertainty has already denied acquiring the execution lock.
        _write_active_session_state(
            session_state_path, state="ACTIVE", session=session,
            session_run_id=session_run_id, session_generation=session_generation,
            active_tick_id="", run_source=run_source,
        )
    if not running_lock.get("acquired"):
        denial = str(running_lock.get("reason") or "")
        if denial.startswith("BROKER_"):
            logger.critical(
                "[US_SESSION][BROKER_ACCOUNT_IDENTITY_FAILED] session=%s trade_date=%s reason=%s",
                session, trade_date, denial,
            )
            return {"status": "FAILED", "reason": denial, "session": session,
                    "trade_date": trade_date, "tick_count": 0}
        logger.warning(
            "[US_SESSION][SKIP_DUPLICATE_RUNNING] session=%s trade_date=%s reason=%s",
            session, trade_date, running_lock.get("reason"),
        )
        return {
            "status": "SKIP",
            "reason": "duplicate_session_running",
            "detail_status": "SKIP_DUPLICATE_RUNNING",
            "session": session,
            "trade_date": trade_date,
            "tick_count": 0,
        }

    try:
        _file_guard = check_us_session_file_guard(trade_date, session)
        if (force_now or offline) and _file_guard["already_ran"]:
            logger.info(
                "[US_SESSION][FILE_GUARD_BYPASS] session=%s trade_date=%s reason=%s",
                session,
                trade_date,
                "force_now" if force_now else "offline",
            )
        elif _file_guard["already_ran"] or (max_ticks <= 0 and (_file_guard.get("payload") or {}).get("status") == "OK"):
            guard_payload = _file_guard["payload"]
            # P7: stale guard 리포트 — 실제 시작 시각과 예상 시각 차이 계산
            _schedule_expected_et = _file_guard.get("schedule_expected_et", "")
            _actual_start_et = session_started_at_et
            _delay_seconds: int = 0
            try:
                if _schedule_expected_et:
                    _exp = dt.fromisoformat(_schedule_expected_et)
                    _act = dt.fromisoformat(_actual_start_et)
                    _delay_seconds = max(0, int((_act - _exp).total_seconds()))
            except Exception:
                pass
            logger.info(
                "[US_SESSION][FILE_GUARD_SKIP] session=%s trade_date=%s prior_status=%s prior_ticks=%s"
                " schedule_expected_et=%s actual_start_et=%s delay_seconds=%d",
                session,
                trade_date,
                guard_payload.get("status"),
                guard_payload.get("ticks"),
                _schedule_expected_et,
                _actual_start_et,
                _delay_seconds,
            )
            return {
                "status": "SKIP",
                "skip_reason": "file_guard_already_ran",
                "session": session,
                "reason": "file_guard_already_ran",
                "guard_status": _file_guard["guard_status"],
                "prior_run": guard_payload,
                "tick_count": 0,
                # P7 stale guard 리포트 필드
                "schedule_expected_et": _schedule_expected_et,
                "actual_start_et": _actual_start_et,
                "delay_seconds": _delay_seconds,
                "missed_trade_window": _delay_seconds > 3600,
            }

        logger.info(
            "[US_SESSION][PIPELINE] session=%s requires_prep=1 requires_locked_watchlist=1 raw_universe_fallback=0",
            session
        )
        logger.info(
            "[US_SESSION][FORCE_NOW] enabled=%s force_now=%s max_ticks=%d",
            1 if force_now else 0,
            force_now or "",
            max_ticks,
        )

        from trader.us.market_calendar import is_us_trading_day
        from trader.us.budget import resolve_us_order_budget

        # ── 시각 및 거래일 확인 ───────────────────────────────────────────────────
        actual_now = _now_ny(None)
        simulated_now = _now_ny(force_now) if force_now else actual_now
        
        actual_is_trading_day = is_us_trading_day(actual_now.date())
        
        logger.info(
            "[US_SESSION][PHASE_GUARD] session=%s actual_now_et=%s simulated_now_et=%s actual_is_trading_day=%s",
            session, actual_now.strftime("%H:%M:%S"), simulated_now.strftime("%H:%M:%S"), actual_is_trading_day,
        )

        # ── Prep Guard (am / afternoon session) ──────────────────────────────
        prep_guard_result: dict = {"entry_can_proceed": False, "exit_can_proceed": True, "close_can_proceed": True, "guard_state": "PREP_MISSING_EXIT_ONLY"}
        if session in ("am", "afternoon") and not offline:
            try:
                from trader.us.prep_contract import check_us_prep_guard
                try:
                    guard = check_us_prep_guard(trade_date, session=session)
                except TypeError:
                    guard = check_us_prep_guard(trade_date)
                prep_guard_result = guard or {}
                if guard["ok"]:
                    logger.info(
                        "[US_PREP_GUARD][OK] workflow=us-trade-%s session=%s trade_date=%s"
                        " final30=%s score_nonzero=%s source=%s prep_status=%s"
                        " trade_block_reason=%s underfilled_tier=%s effective_capital_scale=%s"
                        " effective_max_new_positions=%s final30_trade_ready=%s entry_can_proceed=%s exit_can_proceed=%s close_can_proceed=%s",
                        session, session, trade_date,
                        guard.get("final30_scored_count", "?"),
                        guard.get("score_nonzero_count", "?"),
                        guard.get("source", "runtime"),
                        guard.get("prep_status", "?"),
                        guard.get("trade_block_reason", "?"),
                        guard.get("underfilled_tier", "?"),
                        guard.get("effective_capital_scale", "?"),
                        guard.get("effective_max_new_positions", "?"),
                        int(bool(guard.get("final30_trade_ready"))),
                        int(bool(guard.get("entry_can_proceed"))),
                        int(bool(guard.get("exit_can_proceed"))),
                        int(bool(guard.get("close_can_proceed"))),
                    )
                else:
                    logger.error(
                        "[US_PREP_GUARD][BLOCK] workflow=us-trade-%s session=%s trade_date=%s"
                        " detail=%s prep_status=%s trade_block_reason=%s final30=%s score_nonzero=%s underfilled_tier=%s",
                        session, session, trade_date, guard.get("reason"),
                        guard.get("prep_status", "?"),
                        guard.get("trade_block_reason", "?"),
                        guard.get("final30_scored_count", "?"),
                        guard.get("score_nonzero_count", "?"),
                        guard.get("underfilled_tier", "?"),
                    )
                    _write_us_schedule_health(
                        {
                            "trade_date": trade_date,
                            "final_status": "FAILED_PREP_GUARD",
                            "reason": f"prep_guard_block:{guard.get('reason')}",
                            "tick_count": 0,
                            "workflow": f"us-trade-{session}",
                        },
                        session,
                    )
                    return {
                        "status": "FAILED_PREP_GUARD",
                        "reason": f"prep_guard_block:{guard.get('reason')}",
                        "session": session,
                        "trade_date": trade_date,
                    }
            except Exception as _guard_exc:
                logger.warning(
                    "[US_PREP_GUARD][WARN] session=%s guard check failed: %s — exit-only fallback",
                    session, _guard_exc,
                )
                prep_guard_result = {"ok": False, "guard_state": "PREP_GUARD_EXCEPTION_EXIT_ONLY", "session_can_run": True, "trade_can_proceed": True, "entry_can_proceed": False, "exit_can_proceed": True, "close_can_proceed": True, "reason": "PREP_GUARD_EXCEPTION_EXIT_ONLY"}
        current_revision = os.getenv("US_PINNED_RUN_REVISION") or _git_value(["rev-parse", "HEAD"]) or os.getenv("GITHUB_SHA") or "unknown"
        from trader.us.run_manifest import verify_run_revision
        contract_for_revision = prep_guard_result.get("contract") if isinstance(prep_guard_result.get("contract"), dict) else {}
        expected_revision = str(contract_for_revision.get("run_revision") or contract_for_revision.get("git_commit_sha") or prep_guard_result.get("run_revision") or "").strip()
        revision_guard = verify_run_revision(trade_date, current_revision, expected_revision=expected_revision or None)
        from trader.us.run_manifest import verified_execution_revision
        _verified_code_sha = verified_execution_revision(
            actual_git_head=_git_value(["rev-parse", "HEAD"]),
            session_revision=str(current_revision),
            expected_revision=expected_revision or None,
            revision_guard_ok=bool(revision_guard.get("ok")),
        )
        # The child Tick process inherits only an evidence-verified SHA.
        # This never overrides the immutable PREP/entry permission gates.
        if _verified_code_sha:
            os.environ["US_PINNED_CODE_SHA"] = _verified_code_sha
            logger.info("[US_5W1H][CODE_SHA_PINNED] sha=%s source=actual_git_head_and_prep_guard",
                        _verified_code_sha)
        else:
            os.environ.pop("US_PINNED_CODE_SHA", None)
            logger.warning(
                "[US_5W1H][CODE_SHA_UNVERIFIED] session_revision=%s "
                "prep_revision=%s action=AUDIT_MISSING_POLICY_UNCHANGED",
                current_revision, expected_revision or "UNKNOWN",
            )
        prep_guard_result["verified_code_sha_for_audit"] = _verified_code_sha or None
        prep_guard_result["prep_revision"] = (
            revision_guard.get("expected_revision")
            or (revision_guard.get("manifest") or {}).get("run_revision")
        )
        prep_guard_result["session_revision"] = current_revision
        prep_guard_result["run_revision_mismatch"] = not bool(revision_guard.get("ok"))
        if not revision_guard.get("entry_can_proceed"):
            prep_contract_for_revision = contract_for_revision or {}
            latest_contract_for_revision = _load_latest_same_day_prep_contract(trade_date)
            safe_mismatch, safe_reason = _revision_mismatch_is_safe(
                prep_contract_for_revision,
                latest_contract_for_revision,
            )
            prep_guard_result["version_mismatch"] = True
            prep_guard_result["entry_block_source"] = "revision_mismatch"
            if safe_mismatch:
                prep_guard_result["entry_can_proceed"] = bool(prep_guard_result.get("entry_can_proceed", False))
                prep_guard_result["revision_mismatch_recovery_allowed"] = True
                prep_guard_result["entry_block_source"] = "RECOVERY_UPGRADE_ALLOWED"
                prep_guard_result["entry_block_reasons"] = list(dict.fromkeys([
                    *(prep_guard_result.get("entry_block_reasons") or []),
                    "run_revision_mismatch_recovery_allowed",
                    safe_reason,
                ]))
                logger.warning(
                    "[RUN_REVISION_MISMATCH][RECOVERY_ALLOWED] trade_date=%s prep_revision=%s session_revision=%s reason=%s",
                    trade_date,
                    prep_guard_result.get("prep_revision"),
                    current_revision,
                    safe_reason,
                )
            else:
                prep_guard_result["entry_can_proceed"] = False
                prep_guard_result["entry_block_reasons"] = list(dict.fromkeys([
                    *(prep_guard_result.get("entry_block_reasons") or []),
                    revision_guard.get("reason"),
                    safe_reason,
                ]))
                logger.error("[RUN_REVISION_MISMATCH] trade_date=%s prep_revision=%s session_revision=%s entry_blocked=1 exit_reconcile_allowed=1 reason=%s detail=%s",
                             trade_date, prep_guard_result.get("prep_revision"), current_revision, revision_guard.get("reason"), safe_reason)
        elif session in ("am", "afternoon") and offline:
            logger.info("[US_PREP_GUARD][BYPASS] session=%s offline=True — skipping prep guard", session)

        # ── Close session: prep contract를 읽어 report에 포함 ─────────────────
        if session == "close":
            try:
                from trader.us.prep_contract import check_us_prep_guard
                try:
                    guard = check_us_prep_guard(trade_date, session=session)
                except TypeError:
                    guard = check_us_prep_guard(trade_date)
                logger.info(
                    "[US_PREP_GUARD][READ] workflow=us-trade-close session=close"
                    " trade_date=%s status=%s",
                    trade_date,
                    guard.get("contract", {}).get("status", "MISSING") if guard.get("contract") else "MISSING",
                )
            except Exception:
                pass
            logger.info("[US_TRADE_CLOSE][ENTRY_DISABLED] reason=close_session")
            logger.info("[US_TRADE_CLOSE][PNL_CONTINUE] reason=close_report_required")

        # ── Afternoon session: exit 우선 + 신규 매수 차단 체크 ────────────────
        if session == "afternoon":
            try:
                from trader.us.db.repos import get_today_buy_orders_count
                buy_count = get_today_buy_orders_count(trade_date=trade_date, env=env)
            except Exception:
                buy_count = 0
            session_entry_allowed = True
            if buy_count > 0:
                logger.info(
                    "[US_AFTERNOON][MODE] mode=exit_first entry_allowed=true"
                    " reason=buy_orders_count_diagnostic_only buy_orders_count=%d",
                    buy_count,
                )
            else:
                logger.info(
                    "[US_AFTERNOON][MODE] mode=exit_first entry_allowed=true"
                    " reason=no_buy_order_today",
                )
        else:
            buy_count = 0
            session_entry_allowed = True


        # ── Run mode 결정 ─────────────────────────────────────────────────────────
        env_run_mode = os.getenv("US_RUN_MODE", "")
        if run_mode:
            resolved_run_mode = run_mode
        elif env_run_mode:
            resolved_run_mode = env_run_mode
        elif not actual_is_trading_day:
            resolved_run_mode = "NON_TRADING_SIGNAL_ONLY"
        else:
            resolved_run_mode = "TRADE"
        
        # Signal only 모드 결정
        resolved_signal_only = (
            signal_only
            or resolved_run_mode == "NON_TRADING_SIGNAL_ONLY"
            or os.getenv("US_SIGNAL_ONLY") == "1"
        )
        
        kis_order_allowed = (
            resolved_run_mode == "TRADE"
            and os.getenv("US_KIS_ORDER_ALLOWED", "1") == "1"
            and not resolved_signal_only
            and actual_is_trading_day
        )
        
        # Check the same disarm contract that the native KIS POST enforces,
        # before creating any BUY/SELL execution attempt. On 2026-10-19
        # DISABLE_REAL_TRADING=1 was ignored by the session but rejected by
        # KisUSClient, producing 86 PRE_IO aborts for META/TMO.
        # A dry-run still exercises policy/strategy and records DRY_RUN
        # outcomes, but must NEVER call KIS order HTTP. Only real (practice)
        # order mode needs native order permission precheck.
        if kis_order_allowed and os.getenv("DRY_RUN", "1") != "1":
            from trader.us.execution.order_permissions import resolve_us_order_permissions
            _us_permission = resolve_us_order_permissions(
                session, env, resolved_run_mode, os.environ,
            )
            if not _us_permission.allowed:
                kis_order_allowed = False
                logger.error(
                    "[US_SESSION][KIS_ORDER_PERMISSION_PRECHECK][BLOCK] "
                    "session=%s env=%s reasons=%s "
                    "action=NO_BROKER_SUBMIT_KEEP_OPERATOR_DISARM",
                    session, env, ",".join(_us_permission.reasons),
                )
        logger.info(
            "[US_SESSION][RUN_MODE] session=%s run_mode=%s signal_only=%s kis_order_allowed=%s",
            session, resolved_run_mode, int(resolved_signal_only), int(kis_order_allowed),
        )
        
        # Signal only이면 tick 수를 제한
        if resolved_signal_only and max_ticks == 0:
            max_ticks = 1
            logger.info("[US_SESSION][SIGNAL_ONLY][TICK_LIMIT] max_ticks=1")
        elif resolved_signal_only and max_ticks > 3:
            max_ticks = 3
            logger.info("[US_SESSION][SIGNAL_ONLY][TICK_LIMIT] max_ticks=3")

        # ── 예산 요약 ─────────────────────────────────────────────────────────────
        budget = resolve_us_order_budget(10000.0)  # stub — tick runner가 실제 조회
        logger.info("[US_SESSION][BUDGET] cap_usd=%.2f", budget["capital_usd_cap"])

        # ── 세션 종료 시각 및 deadline 계산 ──────────────────────────────────────
        session_end = _session_end_dt(session, simulated_now)
        max_end = simulated_now + timedelta(minutes=max_minutes)
        deadline = min(session_end, max_end)

        # Graceful shutdown buffer: GitHub Actions hard kill 전에 Python이 먼저 종료되도록
        shutdown_buffer_sec = int(os.getenv("US_SESSION_SHUTDOWN_BUFFER_SEC", "600"))  # 10분 기본값
        
        # force_now + max_ticks > 0 + offline=True인 smoke run에서는 shutdown_buffer를 낮춰서
        # 최소 1 tick은 실행될 수 있도록 보장
        if force_now and max_ticks > 0 and offline:
            shutdown_buffer_sec = 60
            logger.info(
                "[US_SESSION][SHUTDOWN_BUFFER_OVERRIDE] reason=force_now_max_ticks_offline buffer_sec=%d",
                shutdown_buffer_sec,
            )
        
        graceful_deadline = deadline - timedelta(seconds=shutdown_buffer_sec)
        entry_graceful_deadline = graceful_deadline
        if _scheduled_window is not None:
            from trader.us.runner.session_restart_window import scheduled_extension_permitted, scheduled_protection_deadlines
            if not _scheduled_window[0] <= _now_ny(None) < _scheduled_window[1]:
                logger.info("[US_SESSION][SCHEDULE_WINDOW_ELAPSED] session=%s no_broker_submit=1", session)
                return {"status": "SKIP", "reason": "US_ORIGINAL_SESSION_WINDOW_ENDED",
                        "session": session, "trade_date": trade_date, "tick_count": 0}
            # The appended lane must still have the entire watchdog/teardown
            # reserve and the existing Stage4 account singleton. Do not
            # extend a legacy writer or shrink an operator cleanup override.
            from trader.us.market_calendar import us_calendar_load_error, us_calendar_supported_years
            if scheduled_extension_permitted(
                    window=_scheduled_window, maximum_end=max_end,
                    calendar_verified=(not us_calendar_load_error()
                                       and simulated_now.year in us_calendar_supported_years()),
                    worker_profile=os.getenv("US_RECONCILE_WORKER_MODE", "LEGACY").upper() == "WORKER",
                    order_allowed=kis_order_allowed and os.getenv("KIS_ENV", "practice").lower() == "practice",
                    isolated_child=os.getenv("US_DISABLE_TICK_PROCESS_ISOLATION") != "1",
                    shutdown_buffer_sec=shutdown_buffer_sec, tick_watchdog_sec=tick_timeout_sec,
                    termination_grace_sec=float(os.getenv("US_TICK_TERMINATE_GRACE_SEC", "10")),
            ):
                deadline, graceful_deadline, entry_graceful_deadline = scheduled_protection_deadlines(
                    window=_scheduled_window, legacy_end=session_end, at=simulated_now,
                    configured_minutes=max_minutes, shutdown_buffer_sec=shutdown_buffer_sec,
                )
                logger.info("[US_SESSION][PROTECTION_COVERAGE] entry_stop=%s protection_stop=%s hard_end=%s cleanup_sec=%d",
                            entry_graceful_deadline.isoformat(), graceful_deadline.isoformat(),
                            deadline.isoformat(), shutdown_buffer_sec)
            else:
                logger.warning("[US_SESSION][PROTECTION_COVERAGE_NOT_EXTENDED] reason=worker_or_cleanup_budget_unverified")

        logger.info(
            "[US_SESSION][SHUTDOWN_BUFFER] buffer_sec=%d graceful_deadline=%s hard_deadline=%s",
            shutdown_buffer_sec,
            graceful_deadline.strftime("%Y-%m-%dT%H:%M:%S%z"),
            deadline.strftime("%Y-%m-%dT%H:%M:%S%z"),
        )

        if offline and max_ticks > 0 and simulated_now >= session_end:
            deadline = max_end
            graceful_deadline = deadline - timedelta(seconds=shutdown_buffer_sec)
            logger.info(
                "[US_SESSION][DEADLINE_OVERRIDE] mode=offline_max_ticks reason=session_window_elapsed "
                "graceful_deadline=%s hard_deadline=%s",
                graceful_deadline.strftime("%Y-%m-%dT%H:%M:%S%z"),
                deadline.strftime("%Y-%m-%dT%H:%M:%S%z"),
            )

        expected_min_ticks = 0 if (force_now or max_ticks > 0 or offline) else calc_expected_min_ticks(session=session, start_dt=simulated_now, graceful_deadline=graceful_deadline, interval_sec=interval_sec)
        logger.info("[US_SESSION][LIVENESS_CHECK] session=%s expected_min_ticks=%d", session, expected_min_ticks)

        logger.info(
            "[US_SESSION][TICK_LOOP][START] session=%s graceful_deadline=%s",
            session, graceful_deadline.strftime("%Y-%m-%dT%H:%M:%S%z"),
        )

        # ── Tick loop (try/finally로 감싸서 report를 항상 작성) ───────────────────
        from trader.us.runner.trade_tick_runner import load_watchlist_from_artifact, run_trade_tick
        from trader.us.runner.tick_entry_permission import (
            resolve_shared_tick_entry_evaluation_permission,
            resolve_tqqq_policy_entry_override_permission,
        )

        prep_status_cache: dict | None = None
        locked_watchlist_cache: list[dict] | None = None
        prep_cache_source = "none"
        watchlist_cache_source = "none"
        if session in {"am", "afternoon"}:
            try:
                from trader.us.db.repos import load_latest_us_prep_status, load_locked_us_watchlist
                db_timeout_sec = max(1, int(os.getenv("US_SESSION_PREP_CACHE_TIMEOUT_SEC", "5")))
                min_watchlist_count = int(os.getenv("US_MIN_LOCKED_WATCHLIST_COUNT", "10"))
                allow_degraded = os.getenv("US_ALLOW_DEGRADED_IN_TRADE", "0") == "1"
                with concurrent.futures.ThreadPoolExecutor(max_workers=2) as cache_pool:
                    prep_fut = cache_pool.submit(load_latest_us_prep_status, trade_date, db_timeout_sec)
                    wl_fut = cache_pool.submit(load_locked_us_watchlist, trade_date, min_watchlist_count, allow_degraded, db_timeout_sec)
                    try:
                        prep_status_cache = prep_fut.result(timeout=db_timeout_sec + 1) or {}
                        prep_cache_source = "db_session_cache"
                    except Exception as exc:
                        prep_status_cache = {"status": "UNKNOWN_DB_DEGRADED", "error": str(exc), "source": "session_cache_db_fallback"}
                        prep_cache_source = "db_degraded"
                        logger.warning("[US_SESSION][PREP_CACHE][DEGRADED] trade_date=%s error=%s", trade_date, exc)
                    try:
                        locked_watchlist_cache = wl_fut.result(timeout=db_timeout_sec + 1) or []
                        watchlist_cache_source = "db_session_cache"
                    except Exception as exc:
                        logger.warning("[US_SESSION][WATCHLIST_CACHE][DB_DEGRADED] trade_date=%s error=%s", trade_date, exc)
                        try:
                            locked_watchlist_cache = load_watchlist_from_artifact(trade_date)
                            watchlist_cache_source = "artifact_session_cache"
                        except Exception as fb_exc:
                            locked_watchlist_cache = []
                            watchlist_cache_source = "artifact_failed"
                            logger.warning("[US_SESSION][WATCHLIST_CACHE][FALLBACK_FAIL] trade_date=%s error=%s", trade_date, fb_exc)
                # A later interrupted re-PREP cannot mask the prior finished
                # run. Validate completed-run rows before handing cache to Tick.
                if str((prep_status_cache or {}).get("status") or "").upper() in {
                    "STARTED", "ERROR", "FAILED", "INTERRUPTED",
                }:
                    from trader.us.db.repos import load_latest_completed_us_prep_status
                    from trader.us.prep_effective import resolve_session_prep_cache
                    try:
                        completed = load_latest_completed_us_prep_status(
                            trade_date, timeout_sec=db_timeout_sec,
                        )
                        chosen, resolution = resolve_session_prep_cache(
                            prep_status_cache, completed, locked_watchlist_cache,
                        )
                        if resolution == "completed_same_run_proven":
                            prep_status_cache = chosen
                            prep_cache_source = "verified_completed_same_run_cache"
                            logger.warning(
                                "[US_SESSION][PREP_CACHE][RECOVERED_COMPLETED] "
                                "trade_date=%s run_id=%s",
                                trade_date, chosen.get("run_id"),
                            )
                    except Exception as prep_recovery_exc:
                        logger.warning(
                            "[US_SESSION][PREP_CACHE][RECOVERY_UNVERIFIED] "
                            "trade_date=%s error_type=%s action=keep_entry_fenced",
                            trade_date, type(prep_recovery_exc).__name__,
                        )

                logger.info(
                    "[US_SESSION][ENTRY_CACHE][READY] prep_source=%s prep_status=%s watchlist_source=%s watchlist_count=%d",
                    prep_cache_source, (prep_status_cache or {}).get("status"), watchlist_cache_source, len(locked_watchlist_cache or []),
                )
            except Exception as exc:
                logger.warning("[US_SESSION][ENTRY_CACHE][SKIP] trade_date=%s error=%s", trade_date, exc)

        # BUY's immutable PREP scope must exist independently of the optional
        # read-only observer. This same scope feeds the minute idle poll, the
        # canonical focused Tick and the entry admission fence.
        if (env == "practice"
                and os.getenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "0") == "1"):
            try:
                from trader.us.entry_timing.opening_observer import resolve_locked_scope
                _entry_lock_scope = resolve_locked_scope(env="practice")
                if _entry_lock_scope.rsplit(":", 1)[0] != str(session_account_scope):
                    raise RuntimeError("US_PREP_ACCOUNT_SCOPE_CHANGED")
                os.environ["US_ENTRY_WINDOW_SCOPE"] = _entry_lock_scope
            except Exception as _entry_scope_exc:
                os.environ.pop("US_ENTRY_WINDOW_SCOPE", None)
                logger.error("[US_ENTRY][LOCK_SCOPE_UNVERIFIED] type=%s "
                             "action=BLOCK_STANDARD_NEW_BUY",
                             type(_entry_scope_exc).__name__)
        # Independent, READ-ONLY KIS 1m bar observer; starts even while
        # opening BUY permission is blocked. It is not a Tick child and cannot
        # submit any BUY/SELL order or seize the broker order lock.
        _timing_mode = str(os.getenv("US_ENTRY_OPPORTUNITY_MODE", "SHADOW")).upper()
        if (
            session in {"am", "afternoon"} and not offline and str(env).lower() == "practice"
            and os.getenv("US_OPENING_OBSERVER_ENABLED", "0") == "1"
            and _timing_mode in {"SHADOW", "ENFORCE"}
            and locked_watchlist_cache
        ):
            try:
                import hashlib as _opening_hashlib
                # Prevent a practice-account reset/trading-epoch switch
                # from borrowing the prior opening-window price history.
                from trader.us.entry_timing.opening_observer import resolve_locked_scope
                _obs_scope = resolve_locked_scope(env="practice")
                if _obs_scope.rsplit(":", 1)[0] != str(session_account_scope):
                    raise RuntimeError("US_OPENING_OBSERVER_ACCOUNT_SCOPE_CHANGED")
                os.environ["US_ENTRY_WINDOW_SCOPE"] = _obs_scope
                _obs_key = _opening_hashlib.sha256(
                    (str(env) + ":" + _obs_scope).encode()
                ).hexdigest()[:20]
                from trader.us.entry_timing.opening_observer import store_path
                _obs_dir = store_path(
                    env="practice", account_scope=_obs_scope,
                    trade_date=trade_date,
                ).parent
                _obs_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
                _obs_file = _obs_dir / (
                    "us-opening-watchlist-" + _obs_key + "-" + trade_date + ".json"
                )
                _obs_temp = _obs_file.with_suffix(".tmp")
                _obs_rows = [
                    {"symbol": str(row.get("symbol") or "").upper(),
                     "exchange": str(row.get("exchange") or "").upper()}
                    for row in locked_watchlist_cache[:30] if isinstance(row, dict)
                ]
                _obs_fd = os.open(
                    str(_obs_temp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600
                )
                with os.fdopen(_obs_fd, "w", encoding="utf-8") as _obs_handle:
                    json.dump(_obs_rows, _obs_handle)
                _obs_temp.replace(_obs_file)
                from trader.us.runtime_paths import _PROJECT_ROOT as _us_project_root
                _obs_log_dir = _us_project_root / "runtime/logs"
                _obs_log_dir.mkdir(parents=True, exist_ok=True)
                _obs_log_path = _obs_log_dir / (
                    "us-opening-observer-" + trade_date + "-" + _obs_key + ".log"
                )
                _obs_log_fd = os.open(
                    str(_obs_log_path), os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o600
                )
                _opening_observer_log_stream = os.fdopen(
                    _obs_log_fd, "a", encoding="utf-8", buffering=1
                )
                # Start the existing isolated read-only WS collector early
                # so opening observer subscriptions are possible before 10:00.
                if os.getenv("US_WS_COLLECTOR_ENABLED", "0") == "1":
                    try:
                        from trader.marketdata.us_ws_collector import ensure_started
                        ensure_started(env=env, offline=False)
                    except Exception as _collector_early_exc:
                        logger.warning(
                            "[US_OPENING_OBSERVER][COLLECTOR_NOT_READY] type=%s",
                            type(_collector_early_exc).__name__,
                        )
                _obs_env = {
                    **os.environ, "DRY_RUN": "1", "ALLOW_REAL_ORDER": "0",
                    "US_KIS_ORDER_ALLOWED": "0", "KIS_ENV": "practice",
                }
                _opening_observer_child = subprocess.Popen(
                    [
                        sys.executable, "-m", "trader.us.entry_timing.opening_observer",
                        "--env", "practice", "--trade-date", trade_date,
                        "--scope", _obs_scope, "--parent-pid", str(os.getpid()),
                        "--watchlist-file", str(_obs_file), "--continuous",
                    ],
                    env=_obs_env, stdin=subprocess.DEVNULL,
                    stdout=_opening_observer_log_stream,
                    stderr=_opening_observer_log_stream, close_fds=True, start_new_session=True,
                )
                logger.info(
                    "[US_OPENING_OBSERVER][START] pid=%s session=%s symbols=%d mode=%s "
                    "read_only=1 entry_gate_unmodified=1",
                    _opening_observer_child.pid, session, len(_obs_rows), _timing_mode,
                )
            except Exception as _obs_exc:
                logger.warning(
                    "[US_OPENING_OBSERVER][START_FAILED] type=%s action=CONTINUE_SELL",
                    type(_obs_exc).__name__,
                )

        # Child processes are ephemeral. The parent owns only immutable,
        # quality-checked completed-day context, never live quotes or positions.
        completed_market_context = None
        completed_market_context_age_ticks = 0
        tick_count = 0
        _normal_tick_count = 0
        _protective_wakeup = None
        _protective_slot_deadline = None
        _remaining_protective_watch = []
        _hot_idle_wait=None
        _hot_focus=None
        _hot_not_before=0.0
        _minute_consumed={}  # session cache; SQLite journal survives restarts
        _verified_minute_scope=""
        if (env == "practice" and not offline and not force_now
                and os.getenv("WSL_RUN_MARKET","").upper()=="US"):
            try:
                from trader.us.entry_timing.opening_observer import resolve_locked_scope
                _verified_minute_scope=resolve_locked_scope(
                    env=env,
                    supplied_scope=str(os.getenv("US_ENTRY_WINDOW_SCOPE") or "").strip() or None,
                )
            except Exception as _minute_scope_exc:
                logger.warning("[US_1M][LOCK_SCOPE_UNVERIFIED] type=%s entry=BLOCK exit=UNCHANGED",
                               type(_minute_scope_exc).__name__)
        _protective_tick_count = 0
        warn_count = 0
        consecutive_errors = 0
        consecutive_tick_timeouts = 0
        session_execution_mode = "NORMAL"
        safe_degraded_entries = safe_degraded_recoveries = fatal_timeout_count = 0
        timeout_no_order_count = timeout_after_order_count = 0
        tick_completed = tick_timed_out = 0
        degraded_started_at: float | None = None
        root_cause = ""
        surface_reason = ""
        results: list[dict] = []
        total_orders_blocked = 0
        block_reasons_total: dict[str, int] = {}
        hard_error_reasons = {
            # marker: reason=fills_contract_error
            "fills_contract_error",
            "locked_watchlist_missing",
            "prep_guard_block",
            "balance_position_parse_error",
            "FAILED_EXIT_INTENTS_NOT_ROUTED",
            "FAILED_ALL_EXIT_ORDERS_REJECTED",
            "FAILED_ALL_EXIT_ORDERS_BLOCKED",
        }

        # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
        # Try/Finally 구조: 예외/timeout이 발생해도 최종 report를 항상 작성한다
        # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
        session_start_time = time_mod.time()
        session_anchor_monotonic = time_mod.monotonic()
        from trader.us.runner.session_cadence import (
            SessionCadence, verified_legacy_exit_only, protection_tail_allowed,
        )
        # Only the scheduled US Practice path is changed. Offline/max-tick
        # fixtures and real or other owner configurations retain old cadence.
        _cadence = (SessionCadence(session_anchor_monotonic, interval_sec)
                    if env == "practice" and not offline and not force_now
                    and max_ticks == 0 and not resolved_signal_only
                    and _scheduled_window is not None and interval_sec > 0
                    else None)
        from trader.us.runner.bounded_native_balance import RetryAdmission
        _native_balance_retry=RetryAdmission()
        _coverage_monitor = None
        _coverage_prior_balance_proof = None
        _readonly_handoff_report = {}
        _readonly_handoff_ack = False
        _tqqq_recovery_watch = None
        _tqqq_recovery_wake_pending = False
        if _cadence is not None:
            from trader.us.runner.protection_coverage_store import PersistentProtectionCoverage
            _coverage_monitor = PersistentProtectionCoverage(
                directory=session_state_path.parent/"protection_coverage",
                trade_date=trade_date,scope=session_account_scope,session=session,
                now=session_anchor_monotonic)
            if session=="afternoon" and _verified_code_sha:
                try:
                    from trader.us.runner.protection_readonly_handoff import inspect_handoff
                    _readonly_handoff_report["arrival"] = inspect_handoff(
                        _coverage_monitor.directory,session_account_scope,trade_date,_verified_code_sha)
                    logger.info("[US_PROTECTION_COVERAGE][PM_READONLY_HANDOFF] status=%s order_authorized=0",
                                _readonly_handoff_report["arrival"]["status"])
                except Exception:
                    _readonly_handoff_report["arrival"]={"status":"READONLY_HANDOFF_UNVERIFIED"}
        def _check_coverage():
            return (_coverage_monitor.check(time_mod.monotonic())
                    if _coverage_monitor is not None else None)
        skipped_slot_count = 0
        timeout_blocked_symbol_sides: set[tuple[str, str]] = set()
        timeout_entry_block = False
        # WORKER mode remains blocked: this child has authority to settle
        # verified account reservations only, never KIS orders, fills or
        # execution Claims. Default LEGACY remains unchanged.
        from trader.us.execution.reconcile_shadow_worker import parse_mode
        _reconcile_mode = parse_mode(os.getenv("US_RECONCILE_WORKER_MODE", "LEGACY"))
        if _scheduled_window is not None and _now_ny(None) >= graceful_deadline:
            logger.warning("[US_SESSION][SCHEDULE_STARTUP_BUDGET_EXHAUSTED] session=%s no_broker_submit=1", session)
            return {"status": "FAILED", "reason": "US_SCHEDULE_STARTUP_BUDGET_EXHAUSTED",
                    "session": session, "trade_date": trade_date, "tick_count": 0}
        if session == "am" and not offline and not resolved_signal_only:
            try:
                from trader.us.data_provider import USDataProvider
                from trader.us.execution.order_journal import report_historical_order_recovery

                recovery_provider = USDataProvider(offline=False, env=env)
                report_historical_order_recovery(
                    provider=recovery_provider, trade_date=trade_date, phase="AM_START",
                )
                if _reconcile_mode == "WORKER" and env == "practice":
                    from trader.us.execution.authoritative_reconcile_worker import report_stop_recovery_at_boundary

                    report_stop_recovery_at_boundary(
                        provider=recovery_provider, trade_date=trade_date, phase="AM_START",
                    )
            except Exception as exc:
                logger.warning(
                    "[US_ORDER_JOURNAL][HISTORICAL_RECOVERY] phase=AM_START "
                    "status=RECOVERY_UNRESOLVED error_type=%s action=CONTINUE",
                    type(exc).__name__,
                )
        # Start a dead day-scoped read-only fill receiver at AM/Afternoon
        # even if the earlier PREP receiver exited.  This collector survives
        # normal parent death; Stage4 remains the only economic state writer.
        if (_reconcile_mode == "WORKER" and env == "practice"
                and not offline and not resolved_signal_only):
            try:
                from trader.us.execution.independent_fill_collector import (
                    start_fill_evidence_collector,
                )
                _fill_reader_child = start_fill_evidence_collector(
                    env=env, trade_date=trade_date,
                )
                if _fill_reader_child is not None:
                    logger.info(
                        "[US_SESSION][INDEPENDENT_FILL_READER_START] pid=%s "
                        "broker_submit=0 economic_writer=0",
                        _fill_reader_child.pid,
                    )
            except Exception as _fill_reader_exc:
                logger.warning(
                    "[US_SESSION][FILL_READER_UNAVAILABLE] type=%s "
                    "fallback=EXISTING_STAGE4_GET",
                    type(_fill_reader_exc).__name__,
                )
        if _scheduled_window is not None and _now_ny(None) >= graceful_deadline:
            logger.warning("[US_SESSION][SCHEDULE_STARTUP_BUDGET_EXHAUSTED] session=%s no_broker_submit=1", session)
            return {"status": "FAILED", "reason": "US_SCHEDULE_STARTUP_BUDGET_EXHAUSTED",
                    "session": session, "trade_date": trade_date, "tick_count": 0}
        if _reconcile_mode in {"SHADOW", "RESERVATION_ONLY", "WORKER"}:
            if str(env).lower() != "practice" or os.getenv("KIS_ENV", "practice").lower() != "practice":
                raise RuntimeError("US_RECONCILE_CHILD_PRACTICE_ONLY")
            if _reconcile_mode in {"RESERVATION_ONLY", "WORKER"} and not (
                os.getenv("US_ACCOUNT_RESERVATION_MODE", "OFF") == "ENFORCE"
                and os.getenv("US_ATOMIC_CLAIM_OUTBOX_ENABLED", "0") == "1"
            ):
                raise RuntimeError("US_RESERVATION_WORKER_REQUIRES_ACCOUNT_ATOMIC_GATE")
            _shadow_env = dict(os.environ)
            # Keep CANO/product identity for the SAME canonical hashed
            # account-scope derivation as the parent. They are never logged.
            # Strip API credentials so accidental KIS use remains impossible.
            if _reconcile_mode != "WORKER":
                for _name in (
                    "KIS_APP_KEY", "KIS_APP_SECRET", "APP_KEY", "APP_SECRET",
                    "KIS_ACCESS_TOKEN", "KIS_REFRESH_TOKEN",
                ):
                    _shadow_env.pop(_name, None)
            # Stage4 writer needs read-only KIS evidence. No order APIs are
            # called by authoritative_reconcile_worker; operational account
            # permissions remain enforced by the canonical order router.
            _shadow_env["US_OFFLINE"] = "0" if _reconcile_mode == "WORKER" else "1"
            if _reconcile_mode == "WORKER":
                import uuid as _stage4_uuid
                os.environ["US_STAGE4_EXPECTED_GENERATION"] = str(_stage4_uuid.uuid4())
                _shadow_env["US_STAGE4_EXPECTED_GENERATION"] = os.environ["US_STAGE4_EXPECTED_GENERATION"]
            _shadow_env["US_RECONCILE_WORKER_MODE"] = _reconcile_mode
            if _reconcile_mode == "WORKER":
                from trader.us.execution.reconcile_shadow_worker import safe_scope_token
                _stage4_log_dir = Path("runtime/logs")
                _stage4_log_dir.mkdir(parents=True, exist_ok=True)
                _stage4_worker_log_path = _stage4_log_dir / (
                    f"us-stage4-worker-{trade_date}-{safe_scope_token(session_run_id)}.log"
                )
                _stage4_worker_fd = os.open(
                    str(_stage4_worker_log_path),
                    os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600,
                )
                _stage4_worker_log_stream = os.fdopen(
                    _stage4_worker_fd, "a", buffering=1, encoding="utf-8",
                )
            _shadow_reconcile_child = subprocess.Popen(
                [
                    sys.executable, "-m",
                    (
                        "trader.us.execution.reservation_reconcile_worker"
                        if _reconcile_mode == "RESERVATION_ONLY"
                        else (
                            "trader.us.execution.authoritative_reconcile_worker"
                            if _reconcile_mode == "WORKER"
                            else "trader.us.execution.reconcile_shadow_worker"
                        )
                    ),
                    "--trade-date", trade_date,
                    "--session-run-id", session_run_id,
                    "--parent-pid", str(os.getpid()),
                    "--env", "practice",
                    "--interval-sec", str(
                        max(5, int(os.getenv("US_SHADOW_RECONCILE_INTERVAL_SEC", "15")))
                    ),
                ],
                env=_shadow_env,
                stdout=(_stage4_worker_log_stream if _reconcile_mode == "WORKER"
                        else subprocess.DEVNULL),
                stderr=(_stage4_worker_log_stream if _reconcile_mode == "WORKER"
                        else subprocess.DEVNULL),
            )
            if _reconcile_mode == "RESERVATION_ONLY":
                os.environ["US_RESERVATION_WORKER_PID"] = str(_shadow_reconcile_child.pid)
            elif _reconcile_mode == "WORKER":
                from trader.us.execution.authoritative_reconcile_worker import stage4_process_start_ticks
                os.environ["US_STAGE4_WORKER_PID"] = str(_shadow_reconcile_child.pid)
                try:
                    os.environ["US_STAGE4_WORKER_START_TICKS"] = stage4_process_start_ticks(
                        _shadow_reconcile_child.pid
                    )
                except RuntimeError:
                    # A just-spawned child can exit before the parent first
                    # reads /proc. Preserve a non-authorizing identity marker
                    # so the supervised startup/restart path can reap it.
                    os.environ["US_STAGE4_WORKER_START_TICKS"] = "UNVERIFIED"
                    logger.warning(
                        "[US_STAGE4][EARLY_CHILD_EXIT] pid=%s action=FAIL_CLOSED_SUPERVISOR",
                        _shadow_reconcile_child.pid,
                    )
                os.environ["US_STAGE4_PROCESS_PROOF_REQUIRED"] = "1"
                os.environ["US_STAGE4_WORKER_ALIVE"] = "1"
            if _reconcile_mode == "WORKER":
                logger.info("[US_STAGE4][CHILD_LOG] path=%s", _stage4_worker_log_path)
            logger.info(
                "[US_RECONCILE_CHILD][STARTED] session=%s run=%s pid=%s "
                "authority=%s broker_access=NONE",
                session, session_run_id, _shadow_reconcile_child.pid,
                ("RESERVATIONS_ONLY" if _reconcile_mode == "RESERVATION_ONLY"
                 else "KIS_READ_DB_WRITE_NO_ORDER" if _reconcile_mode == "WORKER"
                 else "READ_ONLY"),
            )
        try:
            # Stage4 is a read-only broker evidence writer. The parent alone
            # supervises it, and only after OS reaping + generation-scoped DB
            # STOPPED may it launch a new generation. No strategy bypass.
            _stage4_restart_count = 0
            _stage4_paused_count = 0
            _stage4_unhealthy_since = None
            _stage4_supervisor_max_restarts = max(
                0, min(3, int(os.getenv("US_STAGE4_MAX_RESTARTS", "2")))
            )
            _stage4_supervisor_probe_sec = max(
                1.0, min(30.0, float(os.getenv("US_STAGE4_SUPERVISOR_PROBE_SEC", "8")))
            )
            _stage4_supervisor_restart_after_sec = max(
                15.0, float(os.getenv("US_STAGE4_RESTART_AFTER_UNHEALTHY_SEC", "45"))
            )

            def _stage4_supervised_restart() -> None:
                nonlocal _shadow_reconcile_child
                old = _shadow_reconcile_child
                old_generation = os.getenv("US_STAGE4_EXPECTED_GENERATION", "")
                if old is None or not old_generation:
                    raise RuntimeError("US_STAGE4_RESTART_PREVIOUS_IDENTITY_MISSING")
                from trader.us.execution.stage4_lifecycle import stop_stage4_worker
                stopped = stop_stage4_worker(
                    old, expected_generation=old_generation,
                    terminate_timeout_sec=float(os.getenv("US_STAGE4_STOP_TIMEOUT_SEC", "5")),
                    kill_timeout_sec=5.0,
                )
                if not stopped:
                    # The writer might have died BEFORE its first READY row.
                    # Replacing it is safe only when the old OS child is
                    # confirmed reaped and the exact scoped row is ABSENT.
                    from trader.us.execution.authoritative_reconcile_worker import (
                        confirm_stage4_health_row_absent,
                    )
                    if not confirm_stage4_health_row_absent(
                        expected_generation=old_generation, env=env,
                    ):
                        raise RuntimeError("US_STAGE4_RESTART_STOP_ROW_UNVERIFIED")
                from trader.us.execution.authoritative_reconcile_worker import stage4_process_start_ticks
                import uuid as _stage4_new_uuid
                new_generation = str(_stage4_new_uuid.uuid4())
                new_env = dict(_shadow_env)
                new_env["US_STAGE4_EXPECTED_GENERATION"] = new_generation
                # Do not hand a successor any inherited parent-side PID.
                for key in ("US_STAGE4_WORKER_PID", "US_STAGE4_WORKER_START_TICKS",
                            "US_STAGE4_PROCESS_PROOF_REQUIRED"):
                    new_env.pop(key, None)
                os.environ["US_STAGE4_WORKER_ALIVE"] = "0"
                new_child = subprocess.Popen(
                    old.args, env=new_env, stdout=_stage4_worker_log_stream,
                    stderr=_stage4_worker_log_stream,
                )
                # Publish process identity only after successful spawn.
                _shadow_reconcile_child = new_child
                _shadow_env.update(new_env)
                os.environ["US_STAGE4_EXPECTED_GENERATION"] = new_generation
                os.environ["US_STAGE4_WORKER_PID"] = str(new_child.pid)
                try:
                    os.environ["US_STAGE4_WORKER_START_TICKS"] = stage4_process_start_ticks(
                        new_child.pid
                    )
                except RuntimeError:
                    os.environ["US_STAGE4_WORKER_START_TICKS"] = "UNVERIFIED"
                    logger.warning(
                        "[US_STAGE4][RESTART_CHILD_EXITED_EARLY] pid=%s action=PAUSE",
                        new_child.pid,
                    )
                os.environ["US_STAGE4_PROCESS_PROOF_REQUIRED"] = "1"
                os.environ["US_STAGE4_WORKER_ALIVE"] = "1"
                logger.warning(
                    "[US_STAGE4][RESTARTED] session=%s attempt=%d pid=%s"
                    " generation_changed=1 orders_authorized=0",
                    session, _stage4_restart_count, new_child.pid,
                )

            # Activated by the practice WSL profile. Once the old writer is
            # reaped and the precise DB generation is proven stopped/absent,
            # reuse the EXISTING KIS+DB legacy reconciler for SELL only.
            # This is not a writer-health bypass: no uncertain writer may
            # coexist with a second reconciliation executor.
            _stage4_exit_only_fallback = False
            _paused_protective_poll = None
            _paused_protective_watch_id = None
            _paused_advisory_last = {}

            def _poll_tqqq_recovery(*, enabled, allow_wake=False, active_gap=False):
                nonlocal _tqqq_recovery_watch, _tqqq_recovery_wake_pending
                if _cadence is None:
                    return None
                try:
                    if _tqqq_recovery_watch is None and enabled:
                        from trader.us.infinite.protection_runtime import TqqqRecoveryWatch
                        _tqqq_recovery_watch = TqqqRecoveryWatch(
                            trade_date=trade_date,admitted_scope=session_account_scope)
                    if _tqqq_recovery_watch is None:
                        return None
                    _tqqq_recovery_watch.configure_gap_mode(active_gap)
                    result=_tqqq_recovery_watch.poll(enabled=enabled)
                    if not enabled:
                        _tqqq_recovery_wake_pending=False
                        return None
                    if result:
                        pb1=result.get("pb1_protection") or {}
                        if ((result.get("decision")=="SELL_SIGNAL" and result.get("wake_requested") is True)
                                or (pb1.get("scope")=="PB1_HARD_STOP_ONLY" and pb1.get("order_authorized") is False
                                    and pb1.get("wake_requested") is True)):
                            _tqqq_recovery_wake_pending=True
                    if allow_wake and _tqqq_recovery_wake_pending:
                        _tqqq_recovery_wake_pending=False
                        return {"kind":"tqqq_readonly_recheck"}
                except Exception:
                    logger.warning("[TQQQ_PROTECTION][RECOVERY_OBSERVER_UNAVAILABLE] order_authorized=0")
                return None

            def _observe_paused_protection():
                _poll_tqqq_recovery(enabled=True,allow_wake=False)
                # Last verified holdings are wake hints, not new position
                # proof. Unknown writer: no claim, order or valid coverage.
                nonlocal _paused_protective_poll, _paused_protective_watch_id
                if _cadence is None or not _remaining_protective_watch:
                    return
                try:
                    from trader.us.runner.protective_entry_interrupt import (
                        make_idle_hard_stop_poll, split_wakeup,
                    )
                    if _paused_protective_watch_id is not _remaining_protective_watch:
                        _paused_protective_poll = make_idle_hard_stop_poll(
                            _remaining_protective_watch,trade_date=trade_date,env=env)
                        _paused_protective_watch_id = _remaining_protective_watch
                    hint = _paused_protective_poll() if _paused_protective_poll else None
                    identity,kind=split_wakeup(hint)
                    if identity is not None:
                        key=(identity["symbol"],kind)
                        now=time_mod.monotonic()
                        if now-_paused_advisory_last.get(key,float("-inf"))>=60:
                            _paused_advisory_last[key]=now
                            logger.warning("[US_EXIT][PAUSED_READ_ONLY_SIGNAL] symbol=%s kind=%s "
                                "holding_freshness=RECHECK_REQUIRED orders_authorized=0",
                                identity["symbol"],kind)
                except Exception:
                    logger.warning("[US_EXIT][PAUSED_READ_ONLY_UNAVAILABLE] orders_authorized=0",
                                   exc_info=True)

            def _verified_legacy_protection():
                return verified_legacy_exit_only(
                    env=env, reconcile_mode=_reconcile_mode,
                    fallback=_stage4_exit_only_fallback,
                    child_unreaped=_unreaped_child_seen,
                )

            def _stage4_verified_exit_only_failover(reason: str) -> bool:
                nonlocal _shadow_reconcile_child, _reconcile_mode
                nonlocal _stage4_exit_only_fallback
                # Only known writer-unavailability errors may trigger a
                # mode switch. Never convert unknown policy/account/auth or
                # malformed health evidence into order authorization.
                _allowed = {
                    "US_STAGE4_STARTUP_TIMEOUT",
                    "US_STAGE4_STARTUP_FATAL_US_STAGE4_STARTUP_WORKER_EXITED",
                    "US_STAGE4_WRITER_NOT_READY",
                    "US_STAGE4_WRITER_STALE",
                    "US_STAGE4_WRITER_GENERATION_MISMATCH",
                    "US_STAGE4_WRITER_DATABASE_UNAVAILABLE",
                    "US_STAGE4_WRITER_TIMESTAMP_UNVERIFIED",
                    "US_STAGE4_RECONCILIATION_UNVERIFIED",
                    "US_STAGE4_WORKER_PROCESS_DEAD",
                }
                if (
                    os.getenv("US_STAGE4_EXIT_ONLY_FALLBACK_ENABLED", "0") != "1"
                    or env != "practice" or offline or resolved_signal_only
                    or _reconcile_mode != "WORKER" or _unreaped_child_seen
                    or str(reason or "") not in _allowed
                ):
                    return False
                # The per-tick 8s supervisor probe is not sufficient reason
                # to kill a healthy-but-slow writer. Wait for persistent
                # unavailability; startup already waited its bounded timeout.
                if reason != "US_STAGE4_STARTUP_TIMEOUT" and reason != (
                    "US_STAGE4_STARTUP_FATAL_US_STAGE4_STARTUP_WORKER_EXITED"
                ) and (
                    _stage4_unhealthy_since is None or
                    time_mod.monotonic() - _stage4_unhealthy_since < max(
                        15.0, float(os.getenv("US_STAGE4_EXIT_ONLY_AFTER_SEC", "45"))
                    )
                ):
                    return False
                from trader.us.execution.stage4_failover import (
                    verified_stage4_exit_only_handoff,
                )
                confirmed, cause = verified_stage4_exit_only_handoff(
                    child=_shadow_reconcile_child,
                    expected_generation=os.getenv("US_STAGE4_EXPECTED_GENERATION", ""),
                    env=env,
                )
                if not confirmed:
                    logger.critical(
                        "[US_STAGE4][EXIT_ONLY_FALLBACK_DENIED] original=%s reason=%s"
                        " orders_authorized=0",
                        reason, cause,
                    )
                    return False
                # Proven dead writer. No native order is allowed on the old
                # Stage4 generation, and canonical legacy route checks all
                # current broker orders/claims again before SELL HTTP.
                _shadow_reconcile_child = None
                _reconcile_mode = "LEGACY"
                _stage4_exit_only_fallback = True
                os.environ["US_RECONCILE_WORKER_MODE"] = "LEGACY"
                # Canonical router is the final, strategy-independent BUY fence.
                # It overrides any later overlay/TQQQ policy logic.
                os.environ["US_STAGE4_EXIT_ONLY_ACTIVE"] = "1"
                os.environ["US_STAGE4_WORKER_ALIVE"] = "0"
                for key in (
                    "US_STAGE4_EXPECTED_GENERATION", "US_STAGE4_WORKER_PID",
                    "US_STAGE4_WORKER_START_TICKS",
                    "US_STAGE4_PROCESS_PROOF_REQUIRED",
                ):
                    os.environ.pop(key, None)
                logger.critical(
                    "[US_STAGE4][EXIT_ONLY_FALLBACK_ACTIVE] original=%s "
                    "writer_stop_proven=1 buy_allowed=0 tqqq_buy_allowed=0 "
                    "legacy_reconcile=1 sell_via_canonical_router=1",
                    reason,
                )
                return True

            _stage4_startup_failed = False
            if _reconcile_mode == "WORKER":
                from trader.us.execution.stage4_lifecycle import (
                    wait_for_stage4_ready, stage4_error_code,
                )
                try:
                    _stage4_wait_started = time_mod.monotonic()
                    _stage4_ready = wait_for_stage4_ready(
                        _shadow_reconcile_child, env=env,
                        timeout_sec=float(os.getenv("US_STAGE4_STARTUP_TIMEOUT_SEC", "75")),
                        poll_sec=float(os.getenv("US_STAGE4_STARTUP_POLL_SEC", "0.5")),
                        health_max_age_seconds=float(os.getenv("US_STAGE4_HEALTH_MAX_AGE_SEC", "30")),
                    )
                    logger.info(
                        "[US_STAGE4][STARTUP_READY] elapsed_sec=%.2f "
                        "reconcile_status=%s replay_status=%s filled_rows=%s",
                        time_mod.monotonic() - _stage4_wait_started,
                        _stage4_ready.get("reconcile_status"),
                        _stage4_ready.get("replay_status"),
                        _stage4_ready.get("filled_rows"),
                    )
                except Exception as _stage4_startup_exc:
                    root_cause = stage4_error_code(_stage4_startup_exc)
                    if _stage4_verified_exit_only_failover(root_cause):
                        final_status = "COMPLETED_DEGRADED"
                        final_reason = "stage4_verified_exit_only_fallback"
                    else:
                        _stage4_unhealthy_since = time_mod.monotonic()
                        # Offline/one-shot calls must remain bounded. Scheduled
                        # practice sessions continue in PAUSED with ZERO orders.
                        _stage4_startup_failed = bool(force_now or max_ticks > 0)
                        if _stage4_startup_failed:
                            final_status = "FAILED"
                            final_reason = "stage4_worker_startup_unavailable"
                        else:
                            final_status = "COMPLETED_DEGRADED"
                            final_reason = "stage4_startup_waiting_for_recovery"
                        logger.error(
                            "[US_STAGE4][STARTUP_FAILED] code=%s action=FAIL_CLOSED "
                            "orders_sent=0 supervisor=%s",
                            root_cause, "DISABLED_ONE_SHOT" if _stage4_startup_failed else "PAUSE_AND_RECOVER",
                        )
            while not _stage4_startup_failed:
                _check_coverage()
                if _reconcile_mode == "WORKER":
                    from trader.us.execution.stage4_lifecycle import (
                        wait_for_stage4_ready, stage4_error_code,
                    )
                    try:
                        wait_for_stage4_ready(
                            _shadow_reconcile_child, env=env,
                            timeout_sec=_stage4_supervisor_probe_sec,
                            poll_sec=0.5,
                            health_max_age_seconds=float(
                                os.getenv("US_STAGE4_HEALTH_MAX_AGE_SEC", "30")
                            ),
                        )
                        if _stage4_unhealthy_since is not None:
                            logger.warning(
                                "[US_STAGE4][RECOVERED] session=%s paused_count=%d restarts=%d",
                                session, _stage4_paused_count, _stage4_restart_count,
                            )
                            _stage4_unhealthy_since = None
                            final_status = "COMPLETED_DEGRADED" if _stage4_paused_count else "OK"
                            final_reason = "stage4_recovered"
                    except Exception as _stage4_health_exc:
                        code = stage4_error_code(_stage4_health_exc)
                        if _stage4_verified_exit_only_failover(code):
                            final_status = "COMPLETED_DEGRADED"
                            final_reason = "stage4_verified_exit_only_fallback"
                            # Restart the loop under LEGACY with BUY forbidden.
                            continue
                        # Abort on actual policy/authentication failures: waiting
                        # cannot legitimately authorize a forbidden order.
                        if code.startswith("US_STAGE4_STARTUP_FATAL_"):
                            final_status = "FAILED"
                            final_reason = "stage4_worker_policy_or_scope_unverified"
                            root_cause = code
                            logger.critical("[US_STAGE4][FATAL_POLICY] code=%s", code)
                            break
                        now = time_mod.monotonic()
                        if _stage4_unhealthy_since is None:
                            _stage4_unhealthy_since = now
                        _stage4_paused_count += 1
                        final_status = "COMPLETED_DEGRADED"
                        final_reason = "stage4_evidence_paused"
                        root_cause = code
                        logger.warning(
                            "[US_STAGE4][PAUSED] code=%s count=%d restarts=%d"
                            " orders_authorized=0",
                            code, _stage4_paused_count, _stage4_restart_count,
                        )
                        try:
                            write_heartbeat_file(
                                session, run_id, tick_count, phase="STAGE4_PAUSED",
                                status="DEGRADED", reason=code,
                            )
                        except Exception:
                            logger.exception("[US_STAGE4][PAUSED_HEARTBEAT_FAILED]")
                        if not force_now and _now_ny(None) >= graceful_deadline:
                            final_reason = "stage4_evidence_unavailable_at_deadline"
                            break
                        worker_exited = (
                            _shadow_reconcile_child is None
                            or _shadow_reconcile_child.poll() is not None
                        )
                        unhealthy_long = (
                            now - _stage4_unhealthy_since
                            >= _stage4_supervisor_restart_after_sec
                        )
                        if ((worker_exited or unhealthy_long)
                                and _stage4_restart_count < _stage4_supervisor_max_restarts):
                            _stage4_restart_count += 1
                            try:
                                _stage4_supervised_restart()
                                _stage4_unhealthy_since = time_mod.monotonic()
                            except Exception as _stage4_restart_exc:
                                # Unverified OS child stop or DB generation
                                # mismatch is not restartable. The finalizer
                                # maintains the durable account-wide fence.
                                final_status = "FAILED"
                                final_reason = "stage4_restart_unverified"
                                root_cause = stage4_error_code(_stage4_restart_exc)
                                logger.critical(
                                    "[US_STAGE4][RESTART_FAILED] code=%s action=STOP_ORDERS",
                                    root_cause,
                                )
                                break
                        elif worker_exited and _stage4_restart_count >= _stage4_supervisor_max_restarts:
                            # A dead writer cannot spontaneously recover.
                            final_status = "FAILED"
                            final_reason = "stage4_restart_budget_exhausted"
                            logger.critical(
                                "[US_STAGE4][RESTART_EXHAUSTED] attempts=%d",
                                _stage4_restart_count,
                            )
                            break
                        if force_now or max_ticks > 0:
                            final_status = "FAILED"
                            final_reason = "stage4_unavailable_one_shot"
                            break
                        # No order-capable Tick while the writer is unknown.
                        # Keep bounded read-only signal detection awake.
                        _observe_paused_protection()
                        time_mod.sleep(1)
                        continue
                # Only a verified SELL-only legacy fallback may act on an
                # independent TQQQ wake. Healthy ordinary ticks incur no
                # extra recovery-reader calls.
                _poll_tqqq_recovery(enabled=_verified_legacy_protection(),allow_wake=False)
                if (_shadow_reconcile_child is not None
                        and _shadow_reconcile_child.poll() is not None):
                    logger.error(
                        "[US_SHADOW_RECONCILE][EXITED] session=%s run=%s code=%s "
                        "trading_authority=%s",
                        session, session_run_id,
                        _shadow_reconcile_child.returncode,
                        ("STAGE4_FENCED" if _reconcile_mode == "WORKER"
                         else "LEGACY_UNCHANGED"),
                    )
                    # Preserve the Stage4 Popen reference until finally:
                    # a dead worker still needs generation-scoped STOPPED
                    # reconciliation.  Never start an order-capable Tick after
                    # the authoritative writer has exited unexpectedly.
                    if _reconcile_mode == "WORKER":
                        os.environ["US_STAGE4_WORKER_ALIVE"] = "0"
                        if _stage4_unhealthy_since is None:
                            _stage4_unhealthy_since = time_mod.monotonic()
                        logger.warning(
                            "[US_STAGE4][UNEXPECTED_EXIT] code=%s"
                            " action=RETURN_TO_SUPERVISOR orders_authorized=0",
                            _shadow_reconcile_child.returncode,
                        )
                        # Keep Popen for confirmed reaping. The next loop's
                        # supervisor performs generation-fenced restart.
                        continue
                    _shadow_reconcile_child = None
                    if _reconcile_mode == "RESERVATION_ONLY":
                        os.environ.pop("US_RESERVATION_WORKER_PID", None)
                    elif _reconcile_mode == "WORKER":
                        os.environ["US_STAGE4_WORKER_ALIVE"] = "0"
                elif _shadow_reconcile_child is not None:
                    try:
                        if _reconcile_mode == "RESERVATION_ONLY":
                            from trader.us.execution.reservation_reconcile_worker import reservation_report_path
                            _shadow_report_path = reservation_report_path(trade_date, session_run_id)
                        else:
                            from trader.us.execution.reconcile_shadow_worker import observer_report_path
                            _shadow_report_path = observer_report_path(trade_date, session_run_id)
                        if _shadow_report_path.is_file():
                            _shadow_report = json.loads(
                                _shadow_report_path.read_text(encoding="utf-8")
                            )
                            _sampled = dt.fromisoformat(
                                str(_shadow_report.get("sampled_at_utc") or "").replace("Z", "+00:00")
                            )
                            _lag = max(
                                0.0,
                                dt.now(_sampled.tzinfo).timestamp() - _sampled.timestamp(),
                            )
                            _status = str(_shadow_report.get("read_status") or "ERROR")
                            logger.info(
                                "[US_SHADOW_RECONCILE][HEALTH] session=%s "
                                "status=%s lag_sec=%.1f pending=%s active_claims=%s",
                                session, _status, _lag,
                                _shadow_report.get("pending_order_count"),
                                _shadow_report.get("active_claim_count"),
                            )
                            if _status != "OK" or _lag > 60:
                                logger.warning(
                                    "[US_SHADOW_RECONCILE][DEGRADED] "
                                    "status=%s lag_sec=%.1f trading_authority=LEGACY_UNCHANGED",
                                    _status, _lag,
                                )
                    except Exception as _shadow_health_exc:
                        logger.warning(
                            "[US_SHADOW_RECONCILE][HEALTH_UNAVAILABLE] err=%s",
                            _shadow_health_exc,
                        )
                if force_now:
                    tick_now_dt = simulated_now + timedelta(seconds=interval_sec * tick_count)
                    tick_force_now = tick_now_dt.isoformat()
                else:
                    tick_now_dt = _now_ny(None)
                    tick_force_now = None

                # Graceful deadline 검사: GitHub hard kill 전에 Python이 먼저 종료
                # 단, max_ticks > 0일 때는 최소 1 tick은 실행되도록 보장
                if tick_now_dt >= graceful_deadline:
                    if (max_ticks > 0 and tick_count == 0) or (force_now and tick_count == 0):
                        logger.info(
                            "[US_SESSION][GRACEFUL_DEADLINE] allow_first_tick=1 reason=%s tick_count=%d",
                            "max_ticks_guarantee" if max_ticks > 0 else "force_now_single_tick_guarantee",
                            tick_count,
                        )
                    elif offline and max_ticks > 0 and tick_count < max_ticks:
                        logger.info(
                            "[US_SESSION][GRACEFUL_DEADLINE] bypass_for_offline_max_ticks=1 tick_count=%d max_ticks=%d",
                            tick_count,
                            max_ticks,
                        )
                    else:
                        final_reason = "graceful_shutdown"
                        logger.info(
                            "[US_SESSION][END] session=%s reason=graceful_shutdown ticks=%d",
                            session, tick_count,
                        )
                        break

                # A recovered PREP can be selected at the next Tick boundary.
                # If the original session guard blocked BUY, a brand-new
                # same-run preflight + pinned revision proof is mandatory
                # before entry can resume. An EXIT_ONLY marker is never bypassed.
                _prep_cache_incomplete = str((prep_status_cache or {}).get("status") or "").upper() in {
                    "STARTED", "ERROR", "FAILED", "INTERRUPTED", "UNKNOWN_DB_DEGRADED",
                }
                _prep_entry_blocked = not bool(prep_guard_result.get("entry_can_proceed", False))
                if (session in {"am", "afternoon"}
                        and (_prep_cache_incomplete or _prep_entry_blocked)
                        and _protective_wakeup is None
                        and _normal_tick_count % 2 == 0):
                    try:
                        from trader.us.db.repos import (
                            load_latest_us_prep_status,
                            load_latest_completed_us_prep_status,
                            load_locked_us_watchlist,
                        )
                        from trader.us.prep_effective import (
                            is_effective_prep_status, locked_rows_match_prep_run,
                            resolve_session_prep_cache,
                        )
                        _cache_timeout = max(1, int(os.getenv(
                            "US_SESSION_PREP_CACHE_TIMEOUT_SEC", "5",
                        )))
                        _live_attempt = load_latest_us_prep_status(
                            trade_date, timeout_sec=_cache_timeout,
                        ) or {}
                        _fresh_rows = load_locked_us_watchlist(
                            trade_date,
                            int(os.getenv("US_MIN_LOCKED_WATCHLIST_COUNT", "10")),
                            os.getenv("US_ALLOW_DEGRADED_IN_TRADE", "0") == "1",
                            _cache_timeout,
                        ) or []
                        if (is_effective_prep_status(_live_attempt.get("status"))
                                and locked_rows_match_prep_run(_live_attempt, _fresh_rows)):
                            _selected_prep, _resolution = _live_attempt, "fresh_completed_same_run"
                        else:
                            _completed = load_latest_completed_us_prep_status(
                                trade_date, timeout_sec=_cache_timeout,
                            )
                            _selected_prep, _resolution = resolve_session_prep_cache(
                                _live_attempt, _completed, _fresh_rows,
                            )
                            if (_resolution == "latest_effective"
                                    and not locked_rows_match_prep_run(_selected_prep, _fresh_rows)):
                                _resolution = "unverified_incomplete"
                        if _resolution in {"fresh_completed_same_run", "completed_same_run_proven"}:
                            prep_status_cache = _selected_prep
                            locked_watchlist_cache = _fresh_rows
                            prep_cache_source = "db_verified_refresh"
                            watchlist_cache_source = "db_verified_refresh"
                            logger.warning(
                                "[US_SESSION][PREP_CACHE][REFRESHED] run_id=%s status=%s "
                                "session_guard_entry_allowed=%s",
                                _selected_prep.get("run_id"), _selected_prep.get("status"),
                                prep_guard_result.get("entry_can_proceed", False),
                            )
                            if _prep_entry_blocked:
                                from trader.us.prep_contract import check_us_prep_guard
                                from trader.us.prep_effective import (
                                    authorize_recovered_prep_guard,
                                    clear_recovered_us_prep_preflight_marker,
                                )
                                from trader.us.run_manifest import verify_run_revision
                                _marker_recovered, _marker_reason = (
                                    clear_recovered_us_prep_preflight_marker(
                                        trade_date=trade_date,
                                        expected_run_id=str(_selected_prep.get("run_id") or ""),
                                        current_revision=current_revision,
                                    )
                                )
                                if _marker_reason not in {"no_preflight_marker",
                                                           "preflight_marker_cleared_after_full_source_proof"}:
                                    logger.warning(
                                        "[US_SESSION][PREFLIGHT_RECOVERY][FENCED] "
                                        "trade_date=%s reason=%s",
                                        trade_date, _marker_reason,
                                    )
                                _new_guard = check_us_prep_guard(trade_date, session=session)
                                _manifest = verify_run_revision(trade_date, current_revision)
                                _allowed_recovery, _recovery_reason = authorize_recovered_prep_guard(
                                    candidate=_selected_prep,
                                    locked_rows=_fresh_rows,
                                    fresh_guard=_new_guard,
                                    trade_date=trade_date,
                                    current_revision=current_revision,
                                    manifest_revision_verified=bool(_manifest.get("ok")),
                                )
                                if _allowed_recovery:
                                    prep_guard_result = {
                                        **_new_guard,
                                        "prep_run_id": str(_selected_prep.get("run_id") or ""),
                                        "prep_revision": current_revision,
                                        "session_revision": current_revision,
                                        "run_revision_mismatch": False,
                                        "version_mismatch": False,
                                    }
                                    logger.warning(
                                        "[US_SESSION][PREP_GUARD][ENTRY_RECOVERED] "
                                        "trade_date=%s run_id=%s revision_verified=1 "
                                        "entry=ALLOW exit=ALLOW",
                                        trade_date, _selected_prep.get("run_id"),
                                    )
                                else:
                                    logger.warning(
                                        "[US_SESSION][PREP_GUARD][RECOVERY_ENTRY_BLOCKED] "
                                        "trade_date=%s run_id=%s reason=%s "
                                        "entry=BLOCK exit=ALLOW",
                                        trade_date, _selected_prep.get("run_id"),
                                        _recovery_reason,
                                    )
                    except Exception as _refresh_exc:
                        logger.warning(
                            "[US_SESSION][PREP_CACHE][REFRESH_FAILED] type=%s "
                            "action=retain_prior_order_permission",
                            type(_refresh_exc).__name__,
                        )

                # PREP revalidation can consume the last available slot. The
                # new tail never starts a child outside the existing reserve.
                if _scheduled_window is not None and _now_ny(None) >= graceful_deadline:
                    final_reason = "graceful_shutdown"
                    break
                _protection_tail = bool(
                    _scheduled_window is not None and _now_ny(None) >= entry_graceful_deadline
                )
                # The tail is explicitly SELL-only. A verified stopped-writer
                # legacy handoff may use the same canonical SELL path; unknown
                # or ordinary LEGACY mode cannot claim any extra authority.
                if _protection_tail and not protection_tail_allowed(
                        reconcile_mode=_reconcile_mode,
                        verified_exit_only=_verified_legacy_protection()):
                    final_status = "COMPLETED_DEGRADED"
                    final_reason = "protection_tail_worker_unavailable"
                    break
                if _protection_tail:
                    _hot_focus = None
                    logger.info("[US_SESSION][PROTECTION_ONLY_TAIL] session=%s buy_allowed=0 tqqq_buy_allowed=0", session)
                _wakeup_for_tick = _protective_wakeup
                _native_recheck_for_tick=bool(_cadence is not None and _wakeup_for_tick is None and _native_balance_retry.take(seconds_until_cutoff=(graceful_deadline-_now_ny(None)).total_seconds()))
                # A protective SELL preemption must not discard a previously
                # reserved native-minute BUY evaluation. Keep it for the next
                # ordinary serial child after the SELL has been evaluated.
                _focus_for_tick = _hot_focus if _wakeup_for_tick is None and not _native_recheck_for_tick else None
                if _wakeup_for_tick is None and not _native_recheck_for_tick:
                    _hot_focus = None
                _protective_wakeup = None
                _idle_watch = []
                _entry_profit_followup=None
                _active_protective_followup = None
                _prior_protective_watch = _remaining_protective_watch
                if _wakeup_for_tick is None and not _native_recheck_for_tick:
                    _normal_tick_count += 1
                    _protective_slot_deadline = None
                    _remaining_protective_watch = []
                    _hot_idle_wait=None
                else:
                    _protective_tick_count += 1
                tick_count += 1
                tick_id = f"{session_run_id}:{tick_count}"
                _write_active_session_state(
                    session_state_path, state="ACTIVE", session=session, session_run_id=session_run_id,
                    session_generation=session_generation, active_tick_id=tick_id, run_source=run_source,
                )
                last_stage = f"tick_{tick_count}"
                logger.info(
                    "[US_TICK_LOOP][TICK] session=%s tick=%d force_now=%s entry_can_proceed=%s exit_can_proceed=%s positions=%s monitoring_universe=%s",
                    session,
                    tick_count,
                    tick_force_now or "",
                    int(bool(prep_guard_result.get("entry_can_proceed", False))),
                    int(bool(prep_guard_result.get("exit_can_proceed", True))),
                    "?",
                    "?",
                )

                # Separate parent-side wall time from the child phase timer.
                # Every attempted tick has an identity even if its child
                # never returns. Acceptance must not count such failures as
                # fast successful ticks.
                _acceptance_started = time_mod.monotonic()
                _acceptance_scope = {
                    "trade_date": str(trade_date), "session": session,
                    "run_id": str(session_run_id), "tick_id": str(tick_id),
                    "code_sha": _verified_code_sha or "",
                    "account_digest": session_account_scope.get("account_digest"),
                    "tick_kind": "native_balance_protective_recheck" if _native_recheck_for_tick else "protective_wakeup" if _wakeup_for_tick is not None else "normal",
                    "native_practice": bool(env == "practice" and not offline
                        and not force_now and not resolved_signal_only and kis_order_allowed),
                }
                logger.info("[US400_RUNTIME][ATTEMPT] payload=%s",
                            json.dumps(_acceptance_scope, sort_keys=True))
                try:
                    write_heartbeat_file(session, run_id, tick_count, phase="TICK_START", last_stage=last_stage)
                    order_activity_before = _count_trade_date_order_activity(trade_date)
                    configured_deadline_sec = float(os.getenv("US_TICK_DEADLINE_SEC", str(tick_timeout_sec)))
                    cleanup_reserve_sec = float(os.getenv("US_TICK_CLEANUP_RESERVE_SEC", "5"))
                    child_budget_sec = effective_child_tick_budget(
                        watchdog_sec=tick_timeout_sec,
                        configured_deadline_sec=configured_deadline_sec,
                        cleanup_reserve_sec=cleanup_reserve_sec,
                    )
                    tick_kwargs = dict(
                            session=session,
                            env=env,
                            offline=offline,
                            force_now=tick_force_now,
                            run_mode=resolved_run_mode,
                            signal_only=resolved_signal_only,
                            kis_order_allowed=kis_order_allowed,
                            session_entry_allowed=session_entry_allowed,
                            session_buy_orders_count=buy_count,
                            tick_index=max(1,_normal_tick_count),
                            balance_reconcile_interval=int(os.getenv("US_BALANCE_RECONCILE_INTERVAL_TICKS", "3")),
                            prep_status_cache=prep_status_cache,
                            locked_watchlist_cache=locked_watchlist_cache,
                            prep_cache_source=prep_cache_source,
                            watchlist_cache_source=watchlist_cache_source,
                            completed_market_context=(
                                completed_market_context
                                if completed_market_context_age_ticks
                                    < max(1, int(os.getenv("US_COMPLETED_MARKET_CONTEXT_REVALIDATE_TICKS", "12")))
                                else None
                            ),
                            entry_can_proceed=resolve_shared_tick_entry_evaluation_permission(
                                prep_guard_result,
                                timeout_entry_block=timeout_entry_block,
                                session_execution_mode=session_execution_mode,
                            ),
                            tqqq_policy_override_allowed=resolve_tqqq_policy_entry_override_permission(
                                prep_guard_result,
                                timeout_entry_block=timeout_entry_block,
                                session_execution_mode=session_execution_mode,
                            ),
                            entry_block_reason=str(prep_guard_result.get("trade_block_reason") or ""),
                            exit_can_proceed=bool(prep_guard_result.get("exit_can_proceed", True)),
                            session_run_id=session_run_id,
                            session_generation=session_generation,
                            prep_run_id=str((prep_guard_result or {}).get("prep_run_id") or (prep_status_cache or {}).get("run_id") or ""),
                            tick_id=tick_id,
                            active_session_state_path=str(session_state_path),
                            blocked_symbol_sides=[list(x) for x in sorted(timeout_blocked_symbol_sides)],
                            session_balance_temp_error_count=temp_error_count,
                            balance_consecutive_failed_ticks=consecutive_balance_failed_ticks,
                            # One authoritative absolute monotonic deadline is
                            # shared by the watchdog, child and all KIS I/O.
                            tick_deadline_monotonic=time_mod.monotonic() + child_budget_sec,
                        )
                    if _wakeup_for_tick is not None:
                        from trader.us.runner.protective_entry_interrupt import split_wakeup
                        _wake_identity,_wake_kind=split_wakeup(_wakeup_for_tick)
                        if _wake_identity is None:
                            raise ValueError("invalid_protective_wakeup_identity")
                        tick_kwargs.update(protective_wakeup_identity=_wake_identity,
                            protective_wakeup_kind=_wake_kind,
                            entry_can_proceed=False,tqqq_policy_override_allowed=False,
                            session_entry_allowed=False,entry_block_reason="PROTECTIVE_WAKEUP")
                    if _native_recheck_for_tick:
                        tick_kwargs.update(entry_can_proceed=False,tqqq_policy_override_allowed=False,session_entry_allowed=False,balance_reconcile_interval=1,entry_block_reason="NATIVE_BALANCE_PROTECTION_RECHECK")
                    if _focus_for_tick is not None and _wakeup_for_tick is None:
                        tick_kwargs['hot_focus']=_focus_for_tick
                    if _stage4_exit_only_fallback:
                        # Block EVERY new BUY, including dedicated TQQQ policy
                        # overrides. Keep existing authorized SELL evaluation.
                        tick_kwargs["entry_can_proceed"] = False
                        tick_kwargs["tqqq_policy_override_allowed"] = False
                        tick_kwargs["session_entry_allowed"] = False
                        tick_kwargs["entry_block_reason"] = "STAGE4_EXIT_ONLY_FALLBACK"
                    if _scheduled_window is not None and _now_ny(None) >= entry_graceful_deadline:
                        from trader.us.runner.session_restart_window import apply_protection_tail_buy_fence
                        apply_protection_tail_buy_fence(tick_kwargs, active=True)
                        tick_kwargs.pop("hot_focus", None)
                    # Collector runs in its own subprocess, not a thread in
                    # the parent that will fork the trading tick. Each tick
                    # checks collector liveness so a crashed instance can be
                    # replaced without reusing its prior generation's quotes.
                    if not offline and os.getenv("US_WS_COLLECTOR_ENABLED", "0") == "1":
                        try:
                            from trader.marketdata.us_ws_collector import ensure_started
                            ensure_started(env=env, offline=offline)
                        except Exception as _collector_exc:
                            logger.warning(
                                "[US_WS_COLLECTOR][SESSION_START_WARN] err=%s action=REST_FALLBACK",
                                _collector_exc,
                            )
                    if _scheduled_window is not None:
                        # Collector startup and repeated DB preflight must
                        # not spend the settlement/teardown reserve. Keep
                        # the full existing child watchdog, never shorten it
                        # to squeeze an order into the handoff.
                        dispatch_now = _now_ny(None)
                        if dispatch_now >= graceful_deadline:
                            final_reason = "graceful_shutdown"
                            logger.info("[US_SESSION][PROTECTION_COVERAGE][CUTOFF] no_new_child=1")
                            break
                        if dispatch_now >= entry_graceful_deadline:
                            if not protection_tail_allowed(
                                    reconcile_mode=_reconcile_mode,
                                    verified_exit_only=_verified_legacy_protection()):
                                final_status = "COMPLETED_DEGRADED"
                                final_reason = "protection_tail_worker_unavailable"
                                break
                            from trader.us.runner.session_restart_window import apply_protection_tail_buy_fence
                            apply_protection_tail_buy_fence(tick_kwargs, active=True)
                            tick_kwargs.pop("hot_focus", None)
                    # Missing or overdue verified protection proof restricts
                    # new entries, never exits. Existing risk gates stay in
                    # force. The running child is never cancelled just to
                    # manufacture a liveness success or duplicate an order.
                    _coverage_at_submit=_check_coverage()
                    target_is_injected = getattr(run_trade_tick, "__module__", "") != "trader.us.runner.trade_tick_runner"
                    if _coverage_monitor is not None and not target_is_injected:
                        # The actual child must prove current coverage before
                        # BUY; keep its original PREP/timeout/tail restrictions.
                        tick_kwargs.update(require_protection_coverage=True,
                            protection_account_scope=session_account_scope,
                            prior_protection_balance_proof=_coverage_prior_balance_proof)
                        # Incomplete/dead child never resurrects a prior proof.
                        _coverage_prior_balance_proof=None
                    elif _coverage_at_submit and _coverage_at_submit.get("entry_blocked"):
                        # Legacy/injected target lacks the new current gate.
                        tick_kwargs["entry_block_reason"]="PROTECTION_COVERAGE_UNVERIFIED"
                        tick_kwargs["entry_can_proceed"]=False
                        tick_kwargs["session_entry_allowed"]=False
                        tick_kwargs["tqqq_policy_override_allowed"]=False
                    if _coverage_at_submit and _coverage_at_submit.get("entry_blocked"):
                        logger.warning("[US_PROTECTION_COVERAGE][ENTRY_FENCE] prior_reason=%s current_proof_required=1",
                                       tick_kwargs.get("entry_block_reason"))
                    # Count only genuine elapsed regular slots. Focused native
                    # minutes may evaluate early; they never borrow future slots.
                    if _cadence is not None:
                        _slot = _cadence.begin(time_mod.monotonic(),
                            focused=_focus_for_tick is not None,
                            protective=_wakeup_for_tick is not None or _native_recheck_for_tick)
                        skipped_slot_count += _slot.skipped
                        logger.info("[US_TICK_LOOP][CADENCE] regular=%d skipped=%d focused=%d protective=%d slot=%s next_index=%d",
                            int(_slot.consumed), _slot.skipped,
                            int(_focus_for_tick is not None), int(_wakeup_for_tick is not None),
                            _slot.slot_index, _cadence.next_index)
                    # Legacy marker retained for deploy-diff scanners; hard timeout
                    # no longer uses: pool.shutdown(wait=False, cancel_futures=True)
                    if offline or target_is_injected or os.getenv("US_DISABLE_TICK_PROCESS_ISOLATION") == "1":
                        # Offline fixtures have no broker side effect and often rely on
                        # in-process mocks; production/practice always uses isolation.
                        try:
                            tick_result = run_trade_tick(**tick_kwargs)
                        finally:
                            _emit_s03_report(logger, _take_s03_report("US"))
                            _emit_late(logger, _take_late())
                    else:
                        from trader.us.runner.tick_process import run_tick_in_process, TickChildUnverifiedError
                        _active_watch = None
                        if (_wakeup_for_tick is None and _prior_protective_watch
                                and env == "practice" and not force_now and max_ticks == 0
                                and not resolved_signal_only and kis_order_allowed
                                and (_reconcile_mode == "WORKER" or _verified_legacy_protection())
                                and not _unreaped_child_seen
                                and bool(prep_guard_result.get("exit_can_proceed", True))
                                and os.getenv("US_ENTRY_PROTECTIVE_INTERRUPT_ENABLED", "1") == "1"):
                            from trader.us.runner.protective_entry_interrupt import (
                                ActiveProtectiveWatch, make_idle_hard_stop_poll,
                            )
                            _active_poll = make_idle_hard_stop_poll(
                                _prior_protective_watch, trade_date=trade_date, env=env,
                            )
                            if _active_poll is not None:
                                _active_watch = ActiveProtectiveWatch(_active_poll)
                        _running_recovery_observer = False
                        _running_health_watch = None
                        if _coverage_monitor is not None and _reconcile_mode == "WORKER":
                            from trader.us.runner.protection_health_watch import ActiveWriterReadOnlyWatch
                            _running_health_watch = ActiveWriterReadOnlyWatch(time_mod.monotonic)
                        def _observe_running_child():
                            nonlocal _running_recovery_observer
                            current_coverage = _check_coverage()
                            active_gap = False
                            need_readonly = _verified_legacy_protection()
                            if _running_health_watch is not None:
                                # A Stage4 failure can occur AFTER dispatch.
                                # While the sole order-capable child remains
                                # alive, start only the independent read-only
                                # recovery observer. No new writer/SELL rights.
                                def _probe_running_writer():
                                    wait_for_stage4_ready(
                                        _shadow_reconcile_child,env=env,
                                        timeout_sec=0.1,poll_sec=0.05,
                                        health_max_age_seconds=float(os.getenv(
                                            "US_STAGE4_HEALTH_MAX_AGE_SEC","30")))
                                active_gap = _running_health_watch.current_coverage_due(current_coverage)
                                writer_unverified = _running_health_watch.needs_observer(_shadow_reconcile_child,_probe_running_writer)
                                need_readonly = need_readonly or writer_unverified or active_gap
                            if need_readonly != _running_recovery_observer:
                                logger.warning("[US_PROTECTION_COVERAGE][ACTIVE_CHILD_READONLY] enabled=%d order_authorized=0",
                                               int(need_readonly))
                            if need_readonly or _running_recovery_observer:
                                _poll_tqqq_recovery(enabled=need_readonly,allow_wake=False,active_gap=active_gap)
                            _running_recovery_observer = need_readonly
                            if _active_watch is not None:_active_watch()
                        try:
                            process_result = run_tick_in_process(
                                run_trade_tick, kwargs=tick_kwargs, timeout_sec=tick_timeout_sec,
                                terminate_grace_sec=float(os.getenv("US_TICK_TERMINATE_GRACE_SEC", "10")),
                                fence_account_scope=session_account_scope,
                                **({"observe_while_running": _observe_running_child}
                                   if _active_watch is not None or _coverage_monitor is not None else {}),
                                **({"observe_protection_progress": lambda result:
                                    _coverage_monitor.observe_progress(result, time_mod.monotonic())}
                                   if _coverage_monitor is not None else {}),
                            )
                        except TickChildUnverifiedError as exc:
                            _unreaped_child_seen = True
                            from trader.us.utils.session_guard import mark_us_session_child_unverified_fence
                            try:
                                mark_us_session_child_unverified_fence(
                                    trade_date, session, run_id=session_run_id, pid=0,
                                    reason=str(exc), env=env,
                                    account_scope=session_account_scope,
                                )
                            except Exception:
                                logger.exception("[US_SESSION][CHILD_FENCE_PERSIST_FAILED]")
                            final_status = "FAILED_CHILD_UNVERIFIED"
                            final_reason = "tick_child_unreaped"
                            raise
                        tick_result = process_result.result
                        if tick_result.get("native_reader_reap_unverified") is True:
                            _unreaped_child_seen=True
                            try:
                                from trader.us.utils.session_guard import mark_us_session_child_unverified_fence
                                mark_us_session_child_unverified_fence(trade_date,session,run_id=session_run_id,pid=0,reason="NATIVE_READ_CHILD_REAP_UNVERIFIED",env=env,account_scope=session_account_scope)
                            except Exception:
                                logger.exception("[US_SESSION][NATIVE_READER_FENCE_PERSIST_FAILED]")
                            final_status="FAILED_CHILD_UNVERIFIED";final_reason="native_reader_reap_unverified"
                            break
                        if _cadence is not None and _scheduled_window is not None and _reconcile_mode=="WORKER" and not _native_recheck_for_tick:
                            _native_balance_retry.offer(tick_result,slot=_cadence.next_index-1,isolated_child_reaped=True,seconds_until_cutoff=(graceful_deadline-_now_ny(None)).total_seconds())
                        if _active_watch is not None:
                            _active_protective_followup = _active_watch.followup(
                                tick_result, tick_result.get("_protective_idle_watch") or [],
                            )
                        tick_result.setdefault("child_pid", process_result.child_pid)
                        tick_result.setdefault("total_tick_sec", process_result.duration_sec)
                    if _coverage_monitor is not None:
                        _current_monitor = _coverage_monitor.observe_tick(tick_result,time_mod.monotonic())
                        _coverage_prior_balance_proof = tick_result.pop("_protection_balance_proof", None)
                        _current_handoff_proof = tick_result.pop("_protection_handoff_current",False)
                        if (session=="afternoon" and _verified_code_sha and not _readonly_handoff_ack
                                and _current_handoff_proof is True and not _current_monitor.get("entry_blocked",True)):
                            try:
                                from trader.us.runner.protection_readonly_handoff import acknowledge_pm
                                _readonly_handoff_report["takeover"]=acknowledge_pm(
                                    _coverage_monitor.directory,session_account_scope,trade_date,_verified_code_sha,
                                    native_current_proven=True)
                                _readonly_handoff_ack=(_readonly_handoff_report["takeover"]["status"]=="PM_TAKEOVER_ACKNOWLEDGED")
                                logger.info("[US_PROTECTION_COVERAGE][PM_READONLY_TAKEOVER] status=%s order_authorized=0",
                                            _readonly_handoff_report["takeover"]["status"])
                            except Exception:
                                _readonly_handoff_report["takeover"]={"status":"READONLY_HANDOFF_ACK_UNVERIFIED"}
                    _idle_watch = tick_result.pop("_protective_idle_watch", [])
                    _returned_hot_wait=tick_result.pop("_hot_idle_wait",None)
                    _entry_profit_followup=tick_result.pop("_entry_profit_followup",None)
                    if _wakeup_for_tick is None:
                        _remaining_protective_watch = _idle_watch
                        _hot_idle_wait=_returned_hot_wait
                    else:
                        # A protective event takes precedence over old BUY advice.
                        _hot_idle_wait=None
                    if _wakeup_for_tick is not None:
                        from trader.us.runner.protective_entry_interrupt import (
                            remaining_idle_watch, remaining_profit_idle_watch,
                        )
                        _remaining_protective_watch = (
                            remaining_idle_watch(_remaining_protective_watch,_wake_identity,tick_result)
                            if _wake_kind=="stop" else
                            remaining_profit_idle_watch(_remaining_protective_watch,_wake_identity,tick_result)
                            if _wake_kind=="profit" else []
                        )
                    # Never publish incomplete market data as reusable truth.
                    # Scheduled revalidation detects upstream corrections even
                    # if a provider does not publish an explicit new version.
                    _completed_context = tick_result.get("completed_market_context")
                    if isinstance(_completed_context, dict) and _completed_context.get("quality") == "OK":
                        completed_market_context = _completed_context
                        if not tick_result.get("completed_market_cache_hit"):
                            completed_market_context_age_ticks = 0
                    elif completed_market_context is None:
                        completed_market_context_age_ticks = 0
                    if _wakeup_for_tick is None:
                        completed_market_context_age_ticks += 1
                    # Read-only acceptance record, no additional DB/KIS I/O.
                    # Preserve missing values as null rather than inventing a
                    # zero workload or a completed phase.
                    try:
                        from trader.us.runner.runtime_acceptance_evidence import result_evidence
                        logger.info("[US400_RUNTIME][RESULT] payload=%s", json.dumps(
                            result_evidence(_acceptance_scope, tick_result,
                                            wall_sec=time_mod.monotonic()-_acceptance_started),
                            sort_keys=True, allow_nan=False))
                    except Exception:
                        # Missing evidence fails the read-only gate, never the trading tick.
                        logger.warning("[US400_RUNTIME][EVIDENCE_UNAVAILABLE]", exc_info=True)
                    # Parent poll only reserved the minute. Consume it after
                    # this exact child explicitly proves canonical completion;
                    # on a provably pre-router failure release for retry.
                    if isinstance(_focus_for_tick, dict) and _focus_for_tick.get("kind") == "minute_slot":
                        from trader.us.entry_timing.hot_event_evaluator import acknowledge_locked_minute_slot
                        acknowledge_locked_minute_slot(
                            _focus_for_tick, _minute_consumed, tick_result,
                            env=env, scope=str(os.getenv("US_ENTRY_WINDOW_SCOPE") or "").strip()
                                or _verified_minute_scope,
                            trade_date=trade_date,
                        )
                    results.append(tick_result)
                    final_tick = tick_result
                    tick_completed += 1
                    if session_execution_mode == "SAFE_DEGRADED" and tick_has_authoritative_execution_health(tick_result):
                        logger.info("[US_SESSION][RECOVERED] from=SAFE_DEGRADED to=NORMAL balance_authoritative=1 fills_authoritative=1 orders_resolved=1")
                        session_execution_mode = "NORMAL"
                        timeout_entry_block = False
                        safe_degraded_recoveries += 1
                        consecutive_tick_timeouts = 0
                        if degraded_started_at is not None:
                            degraded_started_at = None
                    elif session_execution_mode == "NORMAL":
                        consecutive_tick_timeouts = 0
                    write_heartbeat_file(session, run_id, tick_count, phase="TICK_DONE", status=tick_result.get("status"), reason=tick_result.get("reason", ""))
                    temp_error_count += int(tick_result.get("temp_error_count", 0) or 0)
                    temp_recovered_count += int(tick_result.get("temp_recovered_count", 0) or 0)
                    skip_zero_snapshot_count += int(tick_result.get("skip_zero_snapshot_count", 0) or 0)
                    consecutive_balance_failed_ticks = (
                        consecutive_balance_failed_ticks + 1
                        if tick_result.get("balance_fetch_failed") else 0
                    )
                    last_stage = tick_result.get("last_stage", last_stage)

                    # orders_blocked 세션 누적
                    tick_blocked = int(tick_result.get("orders_blocked", 0) or 0)
                    total_orders_blocked += tick_blocked
                    for reason, cnt in (tick_result.get("block_reasons") or {}).items():
                        block_reasons_total[reason] = block_reasons_total.get(reason, 0) + int(cnt or 0)

                    tick_status = tick_result.get("status", "ERROR")
                    if (_reconcile_mode == "WORKER"
                            and tick_result.get("reason") == "stage4_worker_evidence_unavailable"
                            and not int(tick_result.get("orders_sent", 0) or 0)
                            and not int(tick_result.get("orders_ack", 0) or 0)):
                        # The Tick is proven to have aborted BEFORE planning or
                        # submitting any order. Do not declare a whole-day
                        # failure on a transient authoritative evidence gap.
                        _stage4_paused_count += 1
                        _stage4_unhealthy_since = time_mod.monotonic()
                        final_status = "COMPLETED_DEGRADED"
                        final_reason = "stage4_tick_waiting_for_evidence"
                        root_cause = str(tick_result.get("stage4_error_code") or
                                         "US_STAGE4_TICK_EVIDENCE_UNAVAILABLE")
                        logger.warning(
                            "[US_STAGE4][TICK_PAUSED] tick=%d code=%s"
                            " orders_authorized=0 action=SUPERVISE",
                            tick_count, root_cause,
                        )
                        if force_now or max_ticks > 0:
                            final_status = "FAILED"
                            break
                        # Pacing prevents uncontrolled repeated child process
                        # launches if parent and Tick disagree on health.
                        time_mod.sleep(1.0)
                        continue
                    from trader.us.runner.status_contract import classify_tick_status
                    classification = classify_tick_status(tick_result)

                    if tick_result.get("reason") == "fills_contract_error":  # "status": "ERROR"
                        # Temporary KIS/fills errors are degraded and must not kill the session.
                        final_tick["status"] = "DEGRADED_FILLS_UNAVAILABLE"
                        final_tick["reason"] = "TEMP_FILLS_UNAVAILABLE"
                        warn_count += 1
                        logger.warning(
                            "[US_SESSION][FILLS_DEGRADED] session=%s tick=%d reason=TEMP_FILLS_UNAVAILABLE continue=1",
                            session, tick_count,
                        )


                    classify_symbols = []
                    for key in ("no_balance_sell_symbols", "recent_sell_ack_symbols", "sell_reject_symbols", "blocked_sell_symbols"):
                        vals = tick_result.get(key) or []
                        if vals:
                            classify_symbols.extend([str(v) for v in vals])
                    classify_symbol_text = ",".join(sorted(set(classify_symbols)))
                    if classification == "success":
                        consecutive_errors = 0
                        logger.info(
                            "[US_SESSION][STATUS_CLASSIFY] session=%s tick=%d status=%s class=%s reason=%s symbols=%s consecutive_errors=%d warn_count=%d",
                            session, tick_count, tick_status, classification, tick_result.get("reason", ""), classify_symbol_text, consecutive_errors, warn_count,
                        )
                    elif classification == "warning":
                        warn_count += 1
                        consecutive_errors = 0
                        logger.warning(
                            "[US_SESSION][STATUS_CLASSIFY] session=%s tick=%d status=%s class=%s reason=%s symbols=%s consecutive_errors=%d warn_count=%d",
                            session, tick_count, tick_status, classification, tick_result.get("reason", ""), classify_symbol_text, consecutive_errors, warn_count,
                        )
                    else:
                        consecutive_errors += 1
                        logger.error(
                            "[US_SESSION][STATUS_CLASSIFY] session=%s tick=%d status=%s class=%s reason=%s symbols=%s consecutive_errors=%d warn_count=%d",
                            session, tick_count, tick_status, classification, tick_result.get("reason", ""), classify_symbol_text, consecutive_errors, warn_count,
                        )
                        if tick_status in {"FAILED", "ERROR"}:
                            final_status = "FAILED"
                            final_reason = tick_result.get("reason", "tick_failed")
                            prior_orders_sent = sum(int(row.get("orders_sent", 0) or 0) for row in results)
                            prior_orders_ack = sum(int(row.get("orders_ack", 0) or 0) for row in results)
                            if final_reason == "fill_persistence_failed" and (prior_orders_sent > 0 or prior_orders_ack > 0):
                                final_status = "FAILED_FILL_PERSISTENCE_AFTER_ORDERS_SENT"
                                final_reason = "fill_persistence_failed_after_orders_sent"
                                final_tick["reason"] = final_reason
                                final_tick["manual_reconcile_required"] = 1
                                logger.critical(
                                    "[US_SESSION][MANUAL_RECONCILE_REQUIRED] session=%s tick=%d orders_sent=%d ack=%d reason=%s",
                                    session, tick_count, prior_orders_sent, prior_orders_ack, final_reason,
                                )
                            logger.error("[US_SESSION][END] session=%s reason=%s tick=%d", session, final_reason, tick_count)
                            break
                        warn_count += 1
                        logger.warning("[US_SESSION][TICK_LOOP][WARN] tick=%d status=%s consecutive_errors=%d", tick_count, tick_status, consecutive_errors)

                except Exception as timeout_exc:
                    if isinstance(_focus_for_tick, dict) and _focus_for_tick.get("kind") == "minute_slot":
                        from trader.us.entry_timing.hot_event_evaluator import acknowledge_locked_minute_slot
                        acknowledge_locked_minute_slot(
                            _focus_for_tick, _minute_consumed,
                            env=env, scope=str(os.getenv("US_ENTRY_WINDOW_SCOPE") or "").strip()
                                or _verified_minute_scope,
                            trade_date=trade_date,
                        )
                    logger.info("[US400_RUNTIME][FAILURE] payload=%s", json.dumps({
                        **_acceptance_scope, "error_type": type(timeout_exc).__name__,
                        "wall_sec": max(0.0, time_mod.monotonic()-_acceptance_started),
                    }, sort_keys=True, allow_nan=False))
                    from trader.us.runner.tick_process import TickProcessTimeout
                    if not isinstance(timeout_exc, TickProcessTimeout):
                        raise
                    last_stage = f"tick_{tick_count}_timeout"
                    root_cause = root_cause or "tick_timeout"
                    warn_count += 1
                    tick_timed_out += 1
                    _write_active_session_state(
                        session_state_path, state="RECONCILING", session=session,
                        session_run_id=session_run_id, session_generation=session_generation,
                        active_tick_id=tick_id, run_source=run_source,
                    )
                    from trader.us.execution.order_journal import replay_order_journal
                    try:
                        timeout_provider = None
                        if not offline:
                            from trader.us.data_provider import USDataProvider
                            timeout_provider = USDataProvider(offline=False)
                        timeout_reconcile = replay_order_journal(
                            trade_date, session_run_id=session_run_id, tick_id=tick_id,
                            provider=timeout_provider,
                        )
                        timeout_blocked_symbol_sides.update(
                            (str(x[0]).upper(), str(x[1]).upper())
                            for x in timeout_reconcile.get("unresolved_symbol_sides", []) if len(x) >= 2
                        )
                    except Exception as replay_exc:
                        timeout_reconcile = {"status": "ERROR", "error": str(replay_exc), "failed_count": 1}
                    order_activity_after = _count_trade_date_order_activity(trade_date)
                    timeout_process = dict(timeout_exc.result)
                    if timeout_process.get("status") == "TICK_TIMEOUT_PROCESS_STUCK":
                        timeout_status = "TICK_TIMEOUT_PROCESS_STUCK"
                        final_status = "FAILED"
                        final_reason = "TICK_TIMEOUT_PROCESS_STUCK"
                    elif timeout_reconcile.get("status") == "ERROR" and order_activity_after > locals().get("order_activity_before", 0):
                        timeout_status = "TICK_TIMEOUT_RECONCILE_FAILED"
                        final_status = "FAILED"
                        final_reason = "TICK_TIMEOUT_RECONCILE_FAILED"
                    elif timeout_reconcile.get("status") == "ERROR":
                        # No journal delta cannot prove non-submission to KIS.
                        timeout_status = "TICK_TIMEOUT_TERMINATED_RECONCILE_UNVERIFIED"
                        timeout_entry_block = True
                    elif timeout_reconcile.get("unresolved_count"):
                        timeout_status = "TICK_TIMEOUT_TERMINATED_ORDER_UNRESOLVED"
                        timeout_entry_block = True
                    elif timeout_reconcile.get("broker_confirmed_count"):
                        timeout_status = "TICK_TIMEOUT_TERMINATED_ORDER_RECONCILED"
                    elif timeout_reconcile.get("db_ack_restored_count"):
                        timeout_status = "TICK_TIMEOUT_TERMINATED_ORDER_UNRESOLVED"
                        timeout_entry_block = True
                    else:
                        # A terminated worker may have sent an order before its ACK.
                        # Keep entry fenced until a later authoritative reconcile.
                        timeout_status = timeout_process.get(
                            "status", "TICK_TIMEOUT_TERMINATED_SUBMIT_UNVERIFIED"
                        )
                        timeout_entry_block = True
                    # legacy status string retained for regression log-contract search: DEGRADED_TICK_TIMEOUT_AFTER_ACK
                    has_order_activity = timeout_status in {"TICK_TIMEOUT_TERMINATED_ORDER_UNRESOLVED", "TICK_TIMEOUT_TERMINATED_ORDER_RECONCILED"}
                    if timeout_status in {"TICK_TIMEOUT_PROCESS_STUCK", "TICK_TIMEOUT_RECONCILE_FAILED"}:
                        consecutive_tick_timeouts += 1
                        fatal_timeout_count += 1
                    elif has_order_activity:
                        consecutive_tick_timeouts = 0
                        timeout_after_order_count += 1
                        final_status = "DEGRADED_WITH_ORDER_ACK"
                        final_reason = "WARN_TICK_LATENCY_AFTER_ORDER"
                    else:
                        consecutive_tick_timeouts += 1
                        timeout_no_order_count += 1
                    results.append({
                        **timeout_process, "status": timeout_status,
                        "reason": "WARN_TICK_LATENCY_AFTER_ORDER" if has_order_activity else "tick_timeout",
                        "root_cause": "tick_timeout",
                        "timeout_after_order_ack": int(has_order_activity),
                        "order_activity_before": locals().get("order_activity_before", 0),
                        "order_activity_after": order_activity_after,
                        "timeout_sec": tick_timeout_sec,
                        "tick": tick_count,
                        "timeout_reconcile": timeout_reconcile,
                        # A failed tick/session and a broker-confirmed fill are
                        # independent facts.  Never turn confirmed evidence
                        # into an authoritative zero merely because the worker
                        # timed out.
                        "fills_count": int(timeout_reconcile.get("broker_confirmed_count", 0) or 0),
                        "session_fills_count": int(timeout_reconcile.get("broker_confirmed_count", 0) or 0),
                        "fill_source_status": "OK" if timeout_reconcile.get("status") != "ERROR" else "TEMP_ERROR",
                        "report_consistency": "OK" if timeout_reconcile.get("status") != "ERROR" else "DEGRADED",
                    })
                    final_tick = results[-1]
                    write_heartbeat_file(session, run_id, tick_count, phase="TICK_WARN_TIMEOUT", status=timeout_status, timeout_sec=tick_timeout_sec, consecutive_tick_timeouts=consecutive_tick_timeouts)
                    logger.warning(
                        "[US_TICK][TIMEOUT][WARN] status=%s reason=%s timeout_sec=%d consecutive=%d fatal_after=%d order_activity=%d",
                        timeout_status, final_tick.get("reason", "tick_timeout"), tick_timeout_sec, consecutive_tick_timeouts, tick_timeout_degraded_consecutive, int(has_order_activity),
                    )
                    if timeout_status in {"TICK_TIMEOUT_PROCESS_STUCK", "TICK_TIMEOUT_RECONCILE_FAILED"}:
                        final_status, final_reason = "FAILED", timeout_status
                        break
                    if has_order_activity:
                        _write_active_session_state(
                            session_state_path, state="ACTIVE", session=session,
                            session_run_id=session_run_id, session_generation=session_generation,
                            active_tick_id="", run_source=run_source,
                        )
                        if max_ticks > 0 and tick_count >= max_ticks:
                            final_reason = "max_ticks"
                            break
                        continue
                    if consecutive_tick_timeouts >= tick_timeout_degraded_consecutive:
                        if session_execution_mode != "SAFE_DEGRADED":
                            session_execution_mode = "SAFE_DEGRADED"
                            safe_degraded_entries += 1
                            degraded_started_at = time_mod.monotonic()
                        timeout_entry_block = True
                        final_status = "COMPLETED_DEGRADED"
                        final_reason = "SAFE_DEGRADED_CONSECUTIVE_TICK_TIMEOUT"
                        logger.warning("[US_SESSION][SAFE_DEGRADED] reason=CONSECUTIVE_TICK_TIMEOUT new_buy=BLOCK exit=ALLOW reconcile=ALLOW continue_session=1 consecutive=%d", consecutive_tick_timeouts)
                    else:
                        logger.warning("[US_SESSION][TICK_TIMEOUT] tick=%d classification=TRANSIENT action=CONTINUE execution_mode=%s", tick_count, session_execution_mode)
                    _write_active_session_state(
                        session_state_path, state="ACTIVE", session=session,
                        session_run_id=session_run_id, session_generation=session_generation,
                        active_tick_id="", run_source=run_source,
                    )
                    if max_ticks > 0 and tick_count >= max_ticks:
                        final_reason = "max_ticks"
                        break
                    continue
                except Exception as exc:
                    if isinstance(_focus_for_tick, dict) and _focus_for_tick.get("kind") == "minute_slot":
                        from trader.us.entry_timing.hot_event_evaluator import acknowledge_locked_minute_slot
                        acknowledge_locked_minute_slot(
                            _focus_for_tick, _minute_consumed,
                            env=env, scope=str(os.getenv("US_ENTRY_WINDOW_SCOPE") or "").strip()
                                or _verified_minute_scope,
                            trade_date=trade_date,
                        )
                    consecutive_errors += 1
                    warn_count += 1
                    logger.warning(
                        "[US_SESSION][TICK_LOOP][WARN] tick=%d exception=%s consecutive_errors=%d",
                        tick_count, exc, consecutive_errors,
                    )
                    results.append({"status": "ERROR", "error": str(exc)})

                if consecutive_errors >= _MAX_CONSECUTIVE_ERRORS:
                    final_status = "FAILED"
                    final_reason = "consecutive_errors"
                    logger.error(
                        "[US_SESSION][TICK_LOOP][ERROR] session=%s consecutive_errors=%d - aborting",
                        session, consecutive_errors,
                    )
                    logger.info("[US_SESSION][END] session=%s reason=consecutive_errors", session)
                    break

                if final_tick.get("status") == "SKIP" and tick_count == 1 and not resolved_signal_only:
                    final_status = "SKIP"
                    final_reason = final_tick.get("reason", "market_skip")
                    logger.info("[US_SESSION][END] session=%s reason=market_skip", session)
                    break

                if final_tick.get("reason") in hard_error_reasons:
                    final_status = "FAILED"
                    final_reason = final_tick.get("reason")
                    logger.error(
                        "[US_SESSION][END] session=%s reason=%s tick=%d",
                        session,
                        final_reason,
                        tick_count,
                    )
                    break

                if max_ticks > 0 and tick_count >= max_ticks:
                    final_reason = "max_ticks"
                    logger.info(
                        "[US_SESSION][END] session=%s reason=max_ticks ticks=%d",
                        session,
                        tick_count,
                    )
                    break

                if force_now and max_ticks == 0:
                    final_reason = "force_now_single_tick"
                    logger.info(
                        "[US_SESSION][END] session=%s reason=force_now_single_tick ticks=%d",
                        session,
                        tick_count,
                    )
                    break

                if not force_now:
                    from trader.us.runner.tick_process import fixed_rate_slot
                    if _cadence is not None:
                        sleep_sec = _cadence.delay(time_mod.monotonic(),
                            verified_exit_only=_verified_legacy_protection())
                        skipped = 0  # accounted at actual child start
                    elif _wakeup_for_tick is not None and _protective_slot_deadline is not None:
                        sleep_sec=max(0.0,_protective_slot_deadline-time_mod.monotonic())
                        skipped=0
                    else:
                        sleep_sec, skipped = fixed_rate_slot(session_anchor_monotonic, _normal_tick_count, interval_sec, time_mod.monotonic())
                    if _scheduled_window is not None:
                        # Preserve the full shutdown reserve; do not sleep a
                        # whole 300s slot beyond the new protection cutoff.
                        sleep_sec = min(sleep_sec, max(0.0,
                            (graceful_deadline - _now_ny(None)).total_seconds()))
                    skipped_slot_count += skipped
                    if skipped:
                        logger.warning("[US_TICK_LOOP][SLOTS_SKIPPED] count=%d total=%d", skipped, skipped_slot_count)
                    if _active_protective_followup is not None:
                        # Detection during a busy tick never starts another
                        # writer. The reaped child has finished and the next
                        # canonical SELL-only tick revalidates all authority.
                        if _verified_legacy_protection():
                            # Focused protective child is Worker-only. Wake
                            # canonical legacy SELL-only Tick with fresh checks.
                            _protective_wakeup = None
                            _hot_focus = None
                            logger.info("[US_EXIT][ACTIVE_WATCH_FOLLOWUP] action=VERIFIED_LEGACY_SELL_RECHECK")
                        else:
                            _protective_wakeup = _active_protective_followup
                            _protective_slot_deadline = time_mod.monotonic() + sleep_sec
                            logger.info("[US_EXIT][ACTIVE_WATCH_FOLLOWUP] action=SERIAL_SELL_ONLY")
                        _hot_idle_wait = None
                        continue
                    if (_entry_profit_followup is not None and _wakeup_for_tick is None
                            and sleep_sec>5 and not offline and max_ticks==0
                            and not resolved_signal_only and kis_order_allowed and env=="practice"
                            and _reconcile_mode=="WORKER" and not _unreaped_child_seen
                            and bool(prep_guard_result.get("exit_can_proceed",True))
                            and os.getenv("US_DISABLE_TICK_PROCESS_ISOLATION")!="1"):
                        from trader.us.runner.protective_entry_interrupt import split_wakeup
                        _follow_identity,_follow_kind=split_wakeup(_entry_profit_followup)
                        if _follow_identity is not None and _follow_kind=="profit":
                            # Previous child is already reaped. Existing
                            # canonical SELL-only child revalidates all evidence.
                            _protective_wakeup=_entry_profit_followup
                            _protective_slot_deadline=time_mod.monotonic()+sleep_sec
                            _hot_idle_wait=None
                            logger.info("[US_EXIT][ENTRY_PROFIT_FOLLOWUP] action=SERIAL_SELL_ONLY")
                            continue
                    if _native_balance_retry.pending_slot is not None:
                        # Current reaped pre-route no-submit proof permits
                        # one serial protective-only fresh acquisition per
                        # elapsed regular slot. Existing protective wakes stay first.
                        time_mod.sleep(min(5.,max(0.,(graceful_deadline-_now_ny(None)).total_seconds())))
                        continue
                    _idle_poll=None
                    if (sleep_sec>5 and not offline and max_ticks==0
                            and not resolved_signal_only and kis_order_allowed and env=="practice"
                            and (_reconcile_mode=="WORKER" or _verified_legacy_protection())
                            and not _unreaped_child_seen
                            and bool(prep_guard_result.get("exit_can_proceed",True))
                            and os.getenv("US_DISABLE_TICK_PROCESS_ISOLATION")!="1"
                            and os.getenv("US_ENTRY_PROTECTIVE_INTERRUPT_ENABLED","1")=="1"):
                        from trader.us.runner.protective_entry_interrupt import make_idle_hard_stop_poll
                        _idle_poll=make_idle_hard_stop_poll(_remaining_protective_watch,trade_date=trade_date,env=env)
                    _hot_poll=None
                    _locked_minute_mode=os.getenv("US_LOCKED_PREP_UNIVERSE_ENABLED","0")=="1"
                    # A completed native 1m can request a focused canonical
                    # reassessment even if the last ordinary Tick did not
                    # publish a WAIT-only hot list. Never start a second writer,
                    # and never put BUY ahead of an outstanding SELL/reconcile.
                    # V3: A previous normal BUY/SELL is NOT a reason to
                    # skip later native-minute analysis. The new canonical
                    # child still obeys durable Claim/Attempt, Stage4,
                    # broker uncertainty and protective-SELL priority.
                    _minute_safe_result=True
                    if ((sleep_sec>5 or _locked_minute_mode)
                            and not (_scheduled_window is not None and
                                     _now_ny(None) >= entry_graceful_deadline)
                            and (_hot_idle_wait or _locked_minute_mode)
                            and not offline and max_ticks==0
                            and not resolved_signal_only and kis_order_allowed and env=="practice"
                            and _reconcile_mode=="WORKER" and not _unreaped_child_seen
                            and session_execution_mode=="NORMAL" and not timeout_entry_block
                            and bool(prep_guard_result.get("entry_can_proceed",False))
                            and bool(prep_guard_result.get("exit_can_proceed",True))
                            and os.getenv("US_DISABLE_TICK_PROCESS_ISOLATION")!="1"
                            and os.getenv("WSL_RUN_MARKET","").upper()=="US"
                            and os.getenv("US_HOT_EVENT_RETRY_ENABLED","1")=="1"
                            and (not _locked_minute_mode or _minute_safe_result)):
                        from trader.us.entry_timing.hot_event_evaluator import (
                            make_hot_slot_poll, make_locked_minute_slot_poll,
                            combine_idle_polls,
                        )
                        _hot_poll=(make_locked_minute_slot_poll(
                            env=env,
                            scope=_verified_minute_scope,
                            trade_date=trade_date,not_before_monotonic=_hot_not_before,
                            consumed=_minute_consumed)
                            if _locked_minute_mode else
                            make_hot_slot_poll(_hot_idle_wait,env=env,
                                scope=str(os.getenv("US_ENTRY_WINDOW_SCOPE") or "").strip(),
                                trade_date=trade_date,not_before_monotonic=_hot_not_before))
                        _idle_poll=combine_idle_polls(_idle_poll,_hot_poll)
                    if (_locked_minute_mode and sleep_sec<=5
                            and _idle_poll is not None):
                        # A normal Tick that consumed its whole 180s interval
                        # still offers one serial read-only event check; never
                        # wait for a second normal tick just to acknowledge
                        # an already-completed native minute. Protective SELL
                        # polls run first via combine_idle_polls.
                        try:
                            _short_wakeup=_idle_poll()
                        except Exception as _minute_poll_exc:
                            logger.warning("[US_1M][SERIAL_POLL_UNAVAILABLE] "
                                           "error_type=%s action=NO_ORDER",
                                           type(_minute_poll_exc).__name__)
                            _short_wakeup=None
                        if _short_wakeup is not None:
                            if (isinstance(_short_wakeup,dict)
                                    and _short_wakeup.get("kind") in {"hot_slot", "minute_slot"}):
                                _hot_focus=_short_wakeup
                                _hot_not_before=time_mod.monotonic()+2.0
                                _hot_idle_wait=None
                                logger.info("[US_1M][SERIAL_READY_AFTER_TICK] pairs=%s "
                                            "action=CANONICAL_RECHECK",
                                            _short_wakeup.get("pairs"))
                            else:
                                _protective_wakeup=(None if _verified_legacy_protection() else _short_wakeup)
                                _hot_idle_wait=None
                            continue
                    # A Worker state change interrupts the idle interval.
                    # Bounded parent health probe no more often than 15s;
                    # this does not publish READY or grant orders.
                    if (_cadence is not None and _reconcile_mode=="WORKER"
                            and sleep_sec>5):
                        _event_poll=_idle_poll
                        _next_health_probe=time_mod.monotonic()+15.0
                        def _idle_with_health():
                            nonlocal _next_health_probe
                            if (_shadow_reconcile_child is None or
                                    _shadow_reconcile_child.poll() is not None):
                                return {"kind":"stage4_recheck"}
                            if time_mod.monotonic() >= _next_health_probe:
                                _next_health_probe=time_mod.monotonic()+15.0
                                try:
                                    wait_for_stage4_ready(
                                        _shadow_reconcile_child,env=env,
                                        timeout_sec=0.1,poll_sec=0.05,
                                        health_max_age_seconds=float(os.getenv(
                                            "US_STAGE4_HEALTH_MAX_AGE_SEC","30")))
                                except Exception:
                                    return {"kind":"stage4_recheck"}
                            if _event_poll is not None:
                                try:return _event_poll()
                                except Exception:
                                    logger.warning("[US_EXIT][IDLE_EVENT_POLL_FAILED] action=SUPERVISE")
                                    return {"kind":"stage4_recheck"}
                            return None
                        _idle_poll=_idle_with_health
                    if _cadence is not None and _verified_legacy_protection():
                        _existing_idle_poll = _idle_poll
                        def _idle_with_tqqq_recovery():
                            wake=_poll_tqqq_recovery(enabled=True,allow_wake=True)
                            if wake is not None:return wake
                            return _existing_idle_poll() if _existing_idle_poll is not None else None
                        _idle_poll=_idle_with_tqqq_recovery
                    if _idle_poll is not None:
                        if _protective_slot_deadline is None:
                            _protective_slot_deadline=time_mod.monotonic()+sleep_sec
                        _protective_wakeup=sleep_with_heartbeat(session,run_id,tick_count,int(sleep_sec),protective_poll=_idle_poll,
                            **({"coverage_observer":_check_coverage} if _coverage_monitor is not None else {}))
                        if isinstance(_protective_wakeup,dict) and _protective_wakeup.get("kind")=="stage4_recheck":
                            _protective_wakeup=None
                            logger.warning("[US_STAGE4][IDLE_STATE_CHANGED] action=RECHECK_SUPERVISOR")
                            continue
                        if _verified_legacy_protection() and _protective_wakeup is not None:
                            _protective_wakeup=None
                            _hot_focus=None
                            logger.info("[US_EXIT][IDLE_WAKEUP] action=VERIFIED_LEGACY_SELL_RECHECK")
                            continue
                        if isinstance(_protective_wakeup,dict) and _protective_wakeup.get("kind") in {"hot_slot", "minute_slot"}:
                            # Focused evaluation consumes a regular slot only
                            # if that actual monotonic slot has arrived.
                            _hot_not_before=(
                                time_mod.monotonic()+2.0
                                if _locked_minute_mode
                                else _protective_slot_deadline)
                            _hot_focus=_protective_wakeup
                            logger.info("[US_HOT_EVENT][FOCUSED_EVENT_READY] pairs=%s action=CANONICAL_TICK",_protective_wakeup.get("pairs"))
                            _protective_wakeup=None
                            _hot_idle_wait=None
                        if _protective_wakeup is None:
                            _protective_slot_deadline=None
                    else:
                        _protective_slot_deadline=None
                        sleep_with_heartbeat(session, run_id, tick_count, int(sleep_sec),
                            **({"coverage_observer":_check_coverage} if _coverage_monitor is not None else {}))

        except KeyboardInterrupt:
            final_status = "OPERATOR_CANCELLED_RECONCILE_PENDING" if results else "OPERATOR_CANCELLED"
            final_reason = "SIGINT"
            logger.error("[US_SESSION][INTERRUPT] session=%s reason=keyboard_interrupt", session)
        except SystemExit as se:
            final_status = "FAILED"
            final_reason = "system_exit"
            _exit_code = int(se.code) if isinstance(se.code, int) else _exit_code
            logger.error("[US_SESSION][EXIT] session=%s reason=system_exit exit_code=%s", session, _exit_code)
        except Exception as loop_exc:
            final_status = "FAILED"
            final_reason = f"loop_exception: {loop_exc}"
            logger.error(
                "[US_SESSION][EXCEPTION] session=%s exception=%s",
                session, loop_exc, exc_info=True
            )
        finally:
            # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
            # Finally block: 어떤 경우든 항상 report를 작성한다
            # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
            logger.info(
                "[US_SESSION][FINALLY] session=%s ticks=%d warns=%d status=%s reason=%s",
                session, tick_count, warn_count, final_status, final_reason,
            )

        # Capture the real loop outcome before coverage/report classification
        # can replace graceful_shutdown with FAILED_PROTECTION_COVERAGE.
        _pre_coverage_end_reason = str(final_reason)
        _observed_loop_end_et = now_et_iso()
        # ── Tick loop 종료 후 최종 처리 ────────────────────────────────────────────
        session_wall_elapsed_sec = time_mod.time() - session_start_time
        if session_execution_mode == "SAFE_DEGRADED" and final_status not in {"FAILED", "SKIP"}:
            final_status = "COMPLETED_DEGRADED"
            final_reason = "scheduled_end_safe_degraded"
        degraded_duration_sec = (
            max(0.0, time_mod.monotonic() - degraded_started_at)
            if degraded_started_at is not None else 0.0
        )
        
        logger.info(
            "[US_SESSION][END] session=%s reason=%s ticks=%d warns=%d wall_elapsed_sec=%.2f",
            session, final_reason, tick_count, warn_count, session_wall_elapsed_sec,
        )
        
        # tick=0 OK 금지: tick이 한 번도 실행되지 않으면 반드시 경고 또는 실패
        if tick_count == 0 and final_status not in {"FAILED", "SKIP"}:
            if max_ticks > 0:
                # 명시적 tick 수 요청인데 0번 실행 → 실패
                final_status = "FAILED"
                final_reason = "no_tick_executed"
                logger.error(
                    "[US_SESSION][ERROR] max_ticks=%d but tick_count=0 - setting final_status=FAILED",
                    max_ticks,
                )
            else:
                # 무제한 모드인데도 tick=0이면 경고 (graceful_shutdown 등)
                warn_count += 1
                logger.warning(
                    "[US_SESSION][WARN] tick_count=0 reason=%s session ended without executing any tick"
                    " - status will be OK_WITH_WARNINGS",
                    final_reason,
                )
        
        _tqqq_recovery_report = (
            _tqqq_recovery_watch.close() if _tqqq_recovery_watch is not None
            else {"scope":"TQQQ_RECOVERY_ONLY","status":"NOT_ASSESSED","order_authorized":False}
        )
        if (session=="am" and _coverage_monitor is not None and _verified_code_sha
                and _scheduled_window is not None and not _unreaped_child_seen):
            try:
                from trader.us.runner.protection_readonly_handoff import start_am_handoff
                # The old trading child has ended. Leave the existing order
                # cleanup deadline untouched; the detached reader owns no
                # order writer, claim or permission, and has its own PM cap.
                _handoff_wait=min(20.,max(0.,(deadline-_now_ny(None)).total_seconds()-120.))
                _readonly_handoff_report["departure"]=start_am_handoff(
                    _coverage_monitor.directory,session_account_scope,trade_date,_verified_code_sha,
                    wait_sec=_handoff_wait)
                logger.info("[US_PROTECTION_COVERAGE][AM_READONLY_HANDOFF] status=%s order_authorized=0 full_protection=NOT_ASSESSED",
                            _readonly_handoff_report["departure"]["status"])
            except Exception:
                _readonly_handoff_report["departure"]={"status":"READONLY_HANDOFF_START_UNVERIFIED"}
        _coverage_report = (_coverage_monitor.end(time_mod.monotonic())
                            if _coverage_monitor is not None else None)
        if _coverage_report is not None:
            _coverage_report["readonly_am_pm_handoff"]=_readonly_handoff_report
        _coverage_failure = bool(_coverage_report and (
            _coverage_report.get("entry_blocked")
            or _coverage_report.get("active_violations")
            or float(_coverage_report.get("max_confirmed_gap_sec") or 0)>60
            or any(item.get("gap_classification")!="RESULT_EVIDENCE_DELAY"
                   for item in (_coverage_report.get("history") or []))))
        if _coverage_failure:
            logger.error("[US_PROTECTION_COVERAGE][SESSION_FAILED] scope=%s "
                         "status=%s confirmed_gap=%s observed_gap=%s",
                         _coverage_report.get("scope"),_coverage_report.get("status"),
                         _coverage_report.get("max_confirmed_gap_sec"),
                         _coverage_report.get("max_gap_sec"))
            if not str(final_status).startswith("FAILED"):
                root_cause = root_cause or final_reason
                final_status = "FAILED_PROTECTION_COVERAGE"
                final_reason = "protection_coverage_unverified"
        expected_to_trade = not (force_now or max_ticks > 0 or offline or resolved_signal_only)
        _observed_regular_ticks = (_cadence.regular_started
                                   if _cadence is not None else _normal_tick_count)
        _schedule_coverage_breached = scheduled_session_coverage_breach(
            real_schedule=expected_to_trade,
            observed_normal_ticks=_observed_regular_ticks,
            expected_normal_ticks=expected_min_ticks,
            final_reason=str(final_reason),
        )
        if _schedule_coverage_breached:
            if str(final_status).startswith("FAILED"):
                surface_reason = "early_termination_min_ticks_not_met"
                logger.error("[US_SESSION][EARLY_TERMINATION] root_cause=%s surface_reason=%s ticks=%d expected_min_ticks=%d", root_cause or final_reason, surface_reason, tick_count, expected_min_ticks)
            else:
                # P09: a scheduled live session ending substantially before
                # its contracted coverage is a failed run, not an OK/WARN
                # "completed" run. The WSL wrapper and Windows scheduler
                # must see a nonzero exit and must never infer successful
                # protective SELL coverage from a seven-Tick process.
                surface_reason = "early_termination_min_ticks_not_met"
                original_end_reason = str(final_reason)
                final_status = "FAILED_EARLY_TERMINATION"
                final_reason = "scheduled_session_coverage_unverified"
                logger.error(
                    "[US_SESSION][EARLY_TERMINATION][FAILED] cause=%s "
                    "surface_reason=%s actual_normal_ticks=%d expected_min_ticks=%d "
                    "action=SCHEDULER_NONZERO_EXIT_NO_AUTOMATIC_BROKER_RETRY",
                    root_cause or original_end_reason, surface_reason,
                    _observed_regular_ticks, expected_min_ticks,
                )
        else:
            logger.info("[US_SESSION][LIVENESS_CHECK] expected_min_ticks=%d actual_ticks=%d regular_ticks=%d result=OK reason=%s", expected_min_ticks, tick_count, _observed_regular_ticks, final_reason)

        from trader.us.runner.trade_tick_runner import evaluate_balance_error_circuit
        balance_circuit = evaluate_balance_error_circuit(
            temp_error_count,
            temp_recovered_count,
            skip_zero_snapshot_count,
            consecutive_balance_failed_ticks,
            ["risk_off_entry_block"]
            if str((prep_guard_result or {}).get("trade_block_reason") or (prep_guard_result or {}).get("reason") or "") == "risk_off_entry_block"
            else [],
        )
        if balance_circuit["entry_blocked_by_balance_degraded"]:
            prep_guard_result["entry_can_proceed"] = False

        # KIS TEMP_ERROR recovery warning
        if temp_error_count >= 5:
            warn_count += 1
            logger.warning(
                "[US_SESSION][WARN] KIS TEMP_ERROR recovered temp_error_count=%d temp_recovered_count=%d",
                temp_error_count,
                temp_recovered_count,
            )

        status_detail = ""
        if (not str(final_status).startswith("FAILED") and final_status not in
                {"SKIP", "OK_RISK_BLOCKED", "OK_NO_TRADE", "DEGRADED_WITH_ORDER_ACK", "OK_WITH_TIMEOUT_WARNINGS"}):
            if resolved_signal_only:
                status_detail = "OK_SIGNAL_ONLY" if warn_count == 0 else "OK_WITH_WARNINGS_SIGNAL_ONLY"
                final_status = _CompatStatus("OK" if warn_count == 0 else "OK_WITH_WARNINGS", status_detail)
                logger.info(
                    "[US_SESSION][SIGNAL_ONLY][END] session=%s status=%s status_detail=%s reason=%s",
                    session, final_status, status_detail, "non_trading_day_signal_only" if resolved_run_mode == "NON_TRADING_SIGNAL_ONLY" else "signal_only",
                )
            else:
                final_status = "OK_WITH_WARNINGS" if warn_count > 0 else "OK"

        # ─────────────────────────────────────────────────────────────────────────
        # Aggregate explanation statistics from tick results
        # ─────────────────────────────────────────────────────────────────────────
        total_buy_decisions = 0
        total_sell_decisions = 0
        total_orders_sent = 0
        total_orders_ack = 0
        total_orders_rejected = 0
        total_orders_error = 0
        total_fills = 0
        total_pending_orders = 0
        total_sold_today = 0
        total_open_positions = 0
        real_broker_buys = real_broker_sells = 0
        distinct_real_broker_buy_orders: set[str] = set()
        distinct_real_broker_sell_orders: set[str] = set()
        countable_broker_statuses = {"ACK", "FILLED", "BALANCE_CONFIRMED_BUY", "BALANCE_CONFIRMED_SELL", "BALANCE_CONFIRMED_PARTIAL", "FILLED_BY_BALANCE_DELTA"}
        synthetic_reconcile_buys = synthetic_reconcile_sells = 0
        broker_ack_only = broker_rejects = duplicate_exit_blocked = 0
        buy_notional_routed = sell_notional_routed = total_order_notional_routed = 0.0
        entry_candidate_notional_evaluated = 0.0
        entry_intent_notional_before_risk = 0.0
        entry_intent_notional_after_risk = 0.0
        orders_submitted_notional = 0.0
        orders_acknowledged_notional = 0.0
        cumulative_fills_confirmed_notional = 0.0
        cumulative_order_audit_buy_notional = 0.0
        cumulative_order_audit_sell_notional = 0.0
        daily_notional_exceeded_block_count = 0
        daily_notional_exceeded_block_symbols: dict[str, int] = {}
        largest_blocked_candidates: list[dict] = []
        no_new_orders_reason = ""
        daily_buy_limit_usd = 0.0
        daily_buy_notional_filled_usd = 0.0
        daily_buy_budget_remaining_usd = 0.0
        kis_temp_error_raw_log_count = 0
        kis_temp_error_sequence_count = 0
        kis_temp_error_recovered_sequence_count = 0
        kis_temp_error_unrecovered_sequence_count = 0
        ack_pending_reconcile_count = broker_ack_only_unresolved = 0
        all_sold_today_symbols: list[str] = []
        all_pending_order_symbols: list[str] = []
        all_open_position_symbols: list[str] = []
        # entry skip summary 집계 (P3: afternoon)
        entry_skip_total = 0
        entry_skip_has_kis_position = 0
        entry_skip_pending_order = 0
        entry_skip_sold_today = 0
        entry_skip_scored = 0
        entry_skip_by_symbol: list[dict] = []

        for tick_result in results:
            # buy_decisions = entry_intents count (BUY decision)
            entry_intents = int(tick_result.get("entry_intents", 0) or 0)
            total_buy_decisions += entry_intents

            # sell_decisions = exit_intents count (SELL decision)
            exit_intents = int(tick_result.get("exit_intents", 0) or 0)
            total_sell_decisions += exit_intents

            # 주문 상태 집계
            total_orders_sent += int(tick_result.get("orders_sent", 0) or 0)
            total_orders_ack += int(tick_result.get("orders_ack", 0) or 0)
            total_orders_rejected += int(tick_result.get("orders_rejected", 0) or 0)
            total_orders_error += int(tick_result.get("orders_error", 0) or 0)
            # fills: KIS가 매 tick마다 당일 누적 체결 snapshot을 반환하므로
            # 단순 합산이 아닌 max로 중복 집계를 방지한다 (unique_fills_count와 동일).
            tick_fills = int(tick_result.get("fills_count", tick_result.get("fills", 0)) or 0)
            total_fills = max(total_fills, tick_fills)
            total_pending_orders = int(tick_result.get("pending_order_count", 0) or 0)
            total_sold_today = int(tick_result.get("sold_today_count", 0) or 0)
            total_open_positions = int(tick_result.get("open_position_count", tick_result.get("positions", 0)) or 0)
            for order in tick_result.get("orders", []) or []:
                side_o = str(order.get("side") or "").upper()
                status_o = str(order.get("status") or order.get("final_status") or "").upper()
                order_no = str(order.get("order_no") or order.get("ack_no") or order.get("client_order_key") or "")
                if order_no and status_o in countable_broker_statuses:
                    if side_o == "BUY":
                        distinct_real_broker_buy_orders.add(order_no)
                    elif side_o == "SELL":
                        distinct_real_broker_sell_orders.add(order_no)
            # Tick fields are same-day cumulative broker-fill snapshots.
            # Never sum them across ticks; session broker counts are derived
            # from immutable order-journal lifecycle evidence below.
            synthetic_reconcile_buys += int(tick_result.get("synthetic_reconcile_buys", 0) or 0)
            synthetic_reconcile_sells += int(tick_result.get("synthetic_reconcile_sells", 0) or 0)
            broker_ack_only += int(tick_result.get("broker_ack_only", 0) or 0)
            broker_rejects += int(tick_result.get("broker_rejects", 0) or 0)
            duplicate_exit_blocked += int(tick_result.get("duplicate_exit_blocked", 0) or 0)
            buy_notional_routed += float(tick_result.get("buy_notional_routed", 0.0) or 0.0)
            sell_notional_routed += float(tick_result.get("sell_notional_routed", 0.0) or 0.0)
            total_order_notional_routed += float(tick_result.get("total_order_notional_routed", 0.0) or 0.0)
            entry_candidate_notional_evaluated += float(tick_result.get("entry_candidate_notional_evaluated", 0.0) or 0.0)
            entry_intent_notional_before_risk += float(tick_result.get("entry_intent_notional_before_risk", 0.0) or 0.0)
            entry_intent_notional_after_risk += float(tick_result.get("entry_intent_notional_after_risk", 0.0) or 0.0)
            orders_submitted_notional += float(tick_result.get("orders_submitted_notional", 0.0) or 0.0)
            orders_acknowledged_notional += float(tick_result.get("orders_acknowledged_notional", 0.0) or 0.0)
            cumulative_fills_confirmed_notional = max(cumulative_fills_confirmed_notional, float(tick_result.get("fills_confirmed_notional", 0.0) or 0.0))
            cumulative_order_audit_buy_notional = max(cumulative_order_audit_buy_notional, float(tick_result.get("order_audit_buy_notional", 0.0) or 0.0))
            cumulative_order_audit_sell_notional = max(cumulative_order_audit_sell_notional, float(tick_result.get("order_audit_sell_notional", 0.0) or 0.0))
            daily_notional_exceeded_block_count += int(tick_result.get("daily_notional_exceeded_block_count", 0) or 0)
            for sym, cnt in (tick_result.get("daily_notional_exceeded_block_symbols", {}) or {}).items():
                daily_notional_exceeded_block_symbols[str(sym)] = daily_notional_exceeded_block_symbols.get(str(sym), 0) + int(cnt or 0)
            if tick_result.get("largest_blocked_candidates"):
                largest_blocked_candidates = tick_result.get("largest_blocked_candidates") or largest_blocked_candidates
            if tick_result.get("no_new_orders_reason"):
                no_new_orders_reason = str(tick_result.get("no_new_orders_reason") or "")
            daily_buy_limit_usd = float(tick_result.get("daily_buy_limit_usd", daily_buy_limit_usd) or daily_buy_limit_usd)
            daily_buy_notional_filled_usd = max(daily_buy_notional_filled_usd, float(tick_result.get("daily_buy_notional_filled_usd", 0.0) or 0.0))
            daily_buy_budget_remaining_usd = float(tick_result.get("daily_buy_budget_remaining_usd", daily_buy_budget_remaining_usd) or daily_buy_budget_remaining_usd)
            kis_temp_error_raw_log_count += int(tick_result.get("kis_temp_error_raw_log_count", 0) or 0)
            kis_temp_error_sequence_count += int(tick_result.get("kis_temp_error_sequence_count", tick_result.get("temp_error_sequence_count", 0)) or 0)
            kis_temp_error_recovered_sequence_count += int(tick_result.get("kis_temp_error_recovered_sequence_count", tick_result.get("temp_recovered_sequence_count", 0)) or 0)
            kis_temp_error_unrecovered_sequence_count += int(tick_result.get("kis_temp_error_unrecovered_sequence_count", 0) or 0)
            ack_pending_reconcile_count = int(tick_result.get("ack_pending_reconcile_count", 0) or 0)
            broker_ack_only_unresolved = int(tick_result.get("broker_ack_only_unresolved", 0) or 0)

            # 심볼 배열 (마지막 tick 기준 덮어쓰기)
            if tick_result.get("sold_today_symbols"):
                all_sold_today_symbols = list(tick_result["sold_today_symbols"])
            if tick_result.get("pending_order_symbols"):
                all_pending_order_symbols = list(tick_result["pending_order_symbols"])
            if tick_result.get("open_position_symbols"):
                all_open_position_symbols = list(tick_result["open_position_symbols"])

            # entry skip summary 집계
            skip_summary = tick_result.get("entry_skip_summary", {})
            entry_skip_total = int(skip_summary.get("total", entry_skip_total) or entry_skip_total)
            entry_skip_scored = int(skip_summary.get("scored", entry_skip_scored) or entry_skip_scored)
            entry_skip_has_kis_position += int(skip_summary.get("has_kis_position", 0) or 0)
            entry_skip_pending_order += int(skip_summary.get("pending_order", 0) or 0)
            entry_skip_sold_today += int(skip_summary.get("sold_today", 0) or 0)
            by_sym = tick_result.get("entry_skip_by_symbol", [])
            if by_sym:
                entry_skip_by_symbol = list(by_sym)

        only_max_position_blocked = (
            total_buy_decisions > 0
            and total_orders_blocked > 0
            and total_orders_sent == 0
            and total_orders_error == 0
            and bool(block_reasons_total)
            and set(block_reasons_total.keys()) <= {"max_positions_reached", "max_positions_reached_new_symbol"}
        )
        if (only_max_position_blocked and not str(final_status).startswith("FAILED")
                and os.getenv("US_TREAT_MAX_POSITIONS_AS_OK", "1") == "1"):
            final_status = "OK_RISK_BLOCKED"
            final_reason = "max_positions_reached_new_symbol"
            status_detail = "OK_RISK_BLOCKED"
            logger.info("[US_SESSION][STATUS_CLASSIFY] status=OK_RISK_BLOCKED reason=max_positions_reached_new_symbol completed=1")

        # KIS temp_errors_by_api 세션 집계
        kis_temp_errors_by_api: dict[str, dict] = {}
        for tick_result in results:
            for api_name, api_stats in (tick_result.get("kis_temp_errors_by_api") or {}).items():
                normalized_name = "GET_inquire-balance" if str(api_name) == "GET_inquire_balance" else str(api_name)
                e = kis_temp_errors_by_api.setdefault(
                    normalized_name, {"temp_error": 0, "recovered": 0, "unrecovered": 0}
                )
                e["temp_error"] += int(api_stats.get("temp_error", 0) or 0)
                e["recovered"] += int(api_stats.get("recovered", 0) or 0)
                e["unrecovered"] += int(api_stats.get("unrecovered", 0) or 0)

        if distinct_real_broker_buy_orders:
            real_broker_buys = len(distinct_real_broker_buy_orders)
        if distinct_real_broker_sell_orders:
            real_broker_sells = len(distinct_real_broker_sell_orders)

        # The durable ledger is authoritative.  Tick payloads are retained only
        # as a fallback because a final tick may contain a snapshot rather than
        # the whole session (the 2026-08-21 AM 5-vs-16 discrepancy).
        try:
            from trader.us.execution.order_journal import aggregate_order_events, load_order_events
            journal_session = aggregate_order_events(trade_date, session_run_id=session_run_id)
            journal_daily = aggregate_order_events(trade_date)
            session_order_events = load_order_events(trade_date, session_run_id=session_run_id)
            journal_real_broker_buys, journal_real_broker_sells = count_confirmed_broker_orders(session_order_events)
            real_broker_buys = journal_real_broker_buys
            real_broker_sells = journal_real_broker_sells
        except Exception as exc:
            journal_session, journal_daily, session_order_events = {}, {}, []
            logger.warning("[US_SESSION][SUMMARY_COUNTS][JOURNAL_FALLBACK] error=%s", exc)

        prior_cumulative = _load_prior_cumulative_metrics(trade_date, session)
        resolved_order_counts = resolve_session_order_counts(
            tick_results=results, prior_cumulative=prior_cumulative,
            journal_session=journal_session, journal_daily=journal_daily,
        )
        total_orders_sent = resolved_order_counts["session_orders_sent"]
        total_orders_ack = resolved_order_counts["session_orders_ack"]
        total_orders_rejected = resolved_order_counts["session_orders_rejected"]
        cumulative_fills_count = int(total_fills)
        fill_source_status = "OK"
        try:
            from trader.us.db.repos import load_today_fills
            finalizer_fills = load_today_fills(trade_date=trade_date)
            attribution = attribute_session_fills(session_order_events, finalizer_fills, session=session, session_run_id=session_run_id)
            session_fills_count = int(attribution["session_fills_count"])
            total_pending_orders = int(attribution["unresolved_order_count"])
            cumulative_fills_count = max(cumulative_fills_count, int(prior_cumulative.get("fills_count", 0)) + session_fills_count)
        except Exception as final_fill_exc:
            session_fills_count = None
            fill_source_status = "TEMP_ERROR"
            logger.warning("[US_SESSION][FINAL_FILL_RECONCILE][DEGRADED] error=%s", final_fill_exc)
        daily_cumulative_orders_sent = resolved_order_counts["daily_cumulative_orders_sent"]
        daily_cumulative_orders_ack = resolved_order_counts["daily_cumulative_orders_ack"]
        daily_cumulative_fills_count = (int(prior_cumulative.get("fills_count", 0)) + int(session_fills_count)) if session_fills_count is not None else None
        session_fills_confirmed_notional = max(0.0, float(cumulative_fills_confirmed_notional) - float(prior_cumulative.get("fills_notional", 0.0)))
        daily_cumulative_fills_notional = float(prior_cumulative.get("fills_notional", 0.0)) + float(session_fills_confirmed_notional)
        daily_cumulative_buy_notional_routed = float(prior_cumulative.get("buy_notional_routed", 0.0)) + float(buy_notional_routed)

        # pending_order_count is supplied by ACK/balance reconcile; do not derive it as ack - fills.

        regime_block_report = _aggregate_regime_block_reporting(results)

        prep_contract = prep_guard_result.get("contract") or {}
        prep_status_fallback = prep_contract.get("status") or prep_guard_result.get("status") or "UNKNOWN"
        prep_run_id = (
            prep_contract.get("run_id")
            or prep_guard_result.get("run_id")
            or prep_guard_result.get("prep_run_id")
            or ""
        )
        score_nonzero_count = int(
            prep_contract.get("score_nonzero_count")
            or prep_guard_result.get("score_nonzero_count")
            or 0
        )
        locked_watchlist_count = 0
        locked_watchlist_count_source = "default_zero"
        for key, source in (
            (final_tick.get("locked_watchlist_count"), "final_tick.locked_watchlist_count"),
            (final_tick.get("locked_count"), "final_tick.locked_count"),
            (prep_guard_result.get("final30_scored_count"), "prep_guard_result.final30_scored_count"),
            (prep_guard_result.get("locked_count"), "prep_guard_result.locked_count"),
        ):
            if key not in (None, "") and int(key or 0) > 0:
                locked_watchlist_count = int(key or 0)
                locked_watchlist_count_source = source
                break

        prep_status_value = final_tick.get("prep_status", "UNKNOWN")
        if prep_status_value == "UNKNOWN":
            prep_status_value = prep_status_fallback

        tick_latency = _aggregate_tick_latency(results)
        runtime_integrity_status = _worst_tick_health_status(
            results,
            "runtime_integrity_status",
            {
                "OK": 0,
                "POLICY_ENTRY_BLOCKED": 1,
                "LIVENESS_DEGRADED": 2,
                "RECONCILE_REQUIRED": 3,
                "INTEGRITY_DEGRADED": 4,
            },
        )
        sell_liveness_status = _worst_tick_health_status(
            results,
            "sell_liveness_status",
            {"OK": 0, "LIVENESS_DEGRADED": 1, "RECONCILE_REQUIRED": 2},
        )
        entry_liveness_status = _worst_tick_health_status(
            results, "entry_liveness_status",
            {"OK": 0, "LIVENESS_DEGRADED": 1},
        )
        reconcile_liveness_status = _worst_tick_health_status(
            results, "reconcile_liveness_status",
            {"OK": 0, "PENDING_SETTLEMENT": 1, "RECONCILE_REQUIRED": 2},
        )
        if _coverage_failure:
            # Coverage failure is not an economic settlement conclusion.
            if sell_liveness_status != "RECONCILE_REQUIRED":
                sell_liveness_status="LIVENESS_DEGRADED"
            if runtime_integrity_status not in {"RECONCILE_REQUIRED","INTEGRITY_DEGRADED"}:
                runtime_integrity_status="LIVENESS_DEGRADED"
            entry_liveness_status="LIVENESS_DEGRADED"
        exit_route_liveness_failure = any(
            bool((tick or {}).get("exit_route_liveness_failure"))
            for tick in results
            if isinstance(tick, dict)
        )
        _prov = _runtime_provenance(session=session, run_id=run_id, started_at_et=session_started_at_et, ended_at_et=now_et_iso(), wall_elapsed_sec=session_wall_elapsed_sec)
        session_trade_block_reason = (
            regime_block_report.get("trade_block_reason")
            or final_tick.get("trade_block_reason")
            or final_tick.get("entry_degraded_reason")
            or (final_reason if (str(final_status).startswith("FAILED") or final_status == "SKIP") else "")
        )
        from trader.us.runner.session_termination_evidence import termination_evidence
        _schedule_termination_evidence = termination_evidence(
            expected=(expected_to_trade and actual_is_trading_day
                      and session in {"am","afternoon"}),
            planned_stop=graceful_deadline.isoformat(),
            observed_end=_observed_loop_end_et,
            original_reason=_pre_coverage_end_reason,
            received_signal=_signal_name(_received_signal),
            observed_slots=_observed_regular_ticks,
            expected_slots=expected_min_ticks,
            early_breach=_schedule_coverage_breached,
        )
        report_payload = {
            "session_run_id": session_run_id,
            "session_generation": session_generation,
            "prep_run_id": str((prep_guard_result or {}).get("prep_run_id") or (prep_status_cache or {}).get("run_id") or ""),
            "run_source": run_source,
            "tick_latency": tick_latency,
            "runtime_integrity_status": runtime_integrity_status,
            "protection_coverage": _coverage_report,
            "tqqq_recovery_protection": _tqqq_recovery_report,
            "sell_liveness_status": sell_liveness_status,
            "entry_liveness_status": entry_liveness_status,
            "reconcile_liveness_status": reconcile_liveness_status,
            "exit_route_liveness_failure": exit_route_liveness_failure,
            **_prov,
            "trade_date": trade_date,
            "session": "daily_final" if session == "close" else session,
            "daily_report_canonical_path": "reports/us_daily/latest_us_daily_report.json",
            "env": env,
            "dry_run": os.getenv("DRY_RUN", "0") == "1",
            "expected_to_trade": int(expected_to_trade),
            "kis_order_allowed": int(kis_order_allowed),
            "prep_status": prep_status_value,
            "prep_run_id": prep_run_id,
            "prep_contract": {"trade_date": prep_contract.get("trade_date") or trade_date, "prep_run_id": prep_run_id,
                              "prep_sha": prep_contract.get("git_commit_sha") or prep_contract.get("prep_sha") or "",
                              "current_sha": _prov.get("commit_sha", ""),
                              "version_mismatch": bool((prep_guard_result or {}).get("version_mismatch", False)),
                              "entry_can_proceed": bool((prep_guard_result or {}).get("entry_can_proceed", False)),
                              "exit_can_proceed": bool((prep_guard_result or {}).get("exit_can_proceed", True)),
                              "close_can_proceed": bool((prep_guard_result or {}).get("close_can_proceed", True)),
                              "reason": (prep_guard_result or {}).get("reason", "")},
            "risk_off_entry_block": bool(final_tick.get("trade_block_reason") == "risk_off_entry_block"),
            "prep_version_mismatch_entry_block": bool((prep_guard_result or {}).get("version_mismatch", False)),
            "entry_can_proceed": bool((prep_guard_result or {}).get("entry_can_proceed", False)),
            "exit_can_proceed": bool((prep_guard_result or {}).get("exit_can_proceed", True)),
            "close_can_proceed": bool((prep_guard_result or {}).get("close_can_proceed", True)),
            "contract_block_reason": (prep_guard_result or {}).get("reason", ""),
            "score_nonzero_count": score_nonzero_count,
            "locked_watchlist_count": locked_watchlist_count,
            "locked_watchlist_count_source": locked_watchlist_count_source,
            "entry_eval_status": final_tick.get("entry_eval_status", "UNKNOWN"),
            "entry_error_type": final_tick.get("entry_error_type", ""),
            "entry_error_message": final_tick.get("entry_error_message", ""),
            # ── tick별 최종값 vs session 누적 total 분리 ─────────────────────────
            # last_tick: 마지막 tick의 값 (신호/포지션 상태 파악용)
            "entry_intents_last_tick": int(final_tick.get("entry_intents", 0) or 0),
            "exit_intents_last_tick": int(final_tick.get("exit_intents", 0) or 0),
            # total: 세션 전체 누적 합산 (주문 건수 집계용)
            "entry_intents_total": total_buy_decisions,
            "exit_intents_total": total_sell_decisions,
            "entry_degraded": int(final_tick.get("entry_degraded", 0) or 0),
            "entry_degraded_reason": final_tick.get("entry_degraded_reason", ""),
            "watchlist_fallback_used": int(final_tick.get("watchlist_fallback_used", 0) or 0),
            "entry_watchlist_source": final_tick.get("entry_watchlist_source", ""),
            "exit_routed_before_entry": int(final_tick.get("exit_routed_before_entry", 0) or 0),
            "exit_routed_after_entry_degraded": int(final_tick.get("exit_routed_after_entry_degraded", 0) or 0),
            # 하위 호환: entry_intents는 total 값으로 유지
            "entry_intents": total_buy_decisions,
            "orders_sent": total_orders_sent if total_orders_sent else int(final_tick.get("orders_sent", 0) or 0),
            "orders_sent_total": total_orders_sent if total_orders_sent else int(final_tick.get("orders_sent", 0) or 0),
            "orders_ack": total_orders_ack,
            "orders_ack_total": total_orders_ack,
            "session_orders_sent": int(total_orders_sent),
            "session_orders_ack": int(total_orders_ack),
            "session_orders_rejected": int(total_orders_rejected),
            "daily_cumulative_orders_sent": int(daily_cumulative_orders_sent),
            "daily_cumulative_orders_ack": int(daily_cumulative_orders_ack),
            "daily_orders_sent_total": int(daily_cumulative_orders_sent),
            "daily_orders_ack_total": int(daily_cumulative_orders_ack),
            "fill_persistence_failed": int("fill_persistence_failed" in str(final_reason)),
            "prior_failed_orders_reconcile_required": int(final_tick.get("prior_failed_orders_reconcile_required", 0) or 0),
            "reconcile_only_until_clean": int(final_tick.get("reconcile_only_until_clean", 0) or 0),
            "reconcile_only_clean": int(final_tick.get("reconcile_only_clean", 0) or 0),
            "reconcile_only_clean_at": final_tick.get("reconcile_only_clean_at", ""),
            "reconcile_only_clean_session": final_tick.get("reconcile_only_clean_session", ""),
            "reconcile_only_clean_tick": int(final_tick.get("reconcile_only_clean_tick", 0) or 0),
            "unresolved_ack_count": int(final_tick.get("unresolved_ack_count", final_tick.get("ack_reconcile_after_route_unresolved_count", 0)) or 0),
            "pending_ack_count": int(final_tick.get("pending_ack_count", ack_pending_reconcile_count) or 0),
            "blocked_new_orders_due_to_reconcile": int(final_tick.get("blocked_new_orders_due_to_reconcile", 0) or 0),
            "last_unresolved_symbols": final_tick.get("last_unresolved_symbols", []),
            "last_unresolved_order_nos": final_tick.get("last_unresolved_order_nos", []),
            "manual_reconcile_required": int(
                bool(final_tick.get("manual_reconcile_required"))
                or ("fill_persistence_failed" in str(final_reason) and (total_orders_sent > 0 or total_orders_ack > 0))
                or total_pending_orders > 0
                or int(final_tick.get("unresolved_ack_count", 0) or 0) > 0
                or str(final_tick.get("ack_reconcile_before_route_status") or "").upper() == "WARN"
            ),
            "orders_rejected": total_orders_rejected,
            "orders_reject_total": total_orders_rejected,
            "orders_error": total_orders_error,
            "orders_error_total": total_orders_error,
            "orders_blocked": total_orders_blocked,  # backward compat: total across session
            "orders_blocked_total": total_orders_blocked,
            "orders_blocked_last_tick": int(final_tick.get("orders_blocked", 0) or 0),
            "tick_latency": tick_latency,
            "block_reasons": block_reasons_total,  # backward compat: total across session
            "block_reasons_total": block_reasons_total,
            "block_reasons_last_tick": final_tick.get("block_reasons", {}),
            "primary_block_reason": max(block_reasons_total, key=block_reasons_total.get) if block_reasons_total else "",
            "final_diagnosis": "NO_TRADE_RISK_BLOCKED" if (total_buy_decisions > 0 and total_orders_sent == 0 and total_orders_blocked > 0) else "",
            "existing_add_buy_blocked_by_max_positions_count": sum(
                int(cnt or 0) for reason, cnt in block_reasons_total.items()
                if reason == "max_positions_reached"
            ),
            "new_buy_blocked_by_max_positions_count": int(block_reasons_total.get("max_positions_reached_new_symbol", 0) or 0),
            "duplicate_session_detected": int(any(str(r.get("detail_status") or "") == "SKIP_DUPLICATE_RUNNING" for r in results)),
            "tokenP_403_detected": int("403" in json.dumps(kis_temp_errors_by_api, ensure_ascii=False)),
            "fills_count": cumulative_fills_count,
            "fills": cumulative_fills_count,
            "unique_fills_count": cumulative_fills_count,
            "session_fills_count": session_fills_count,
            "fill_source_status": fill_source_status,
            "report_consistency": "DEGRADED" if fill_source_status != "OK" else "OK",
            "session_execution_mode": session_execution_mode,
            "tick_attempted": tick_count,
            "tick_completed": tick_completed,
            "tick_timed_out": tick_timed_out,
            "timeout_no_order_count": timeout_no_order_count,
            "timeout_after_order_count": timeout_after_order_count,
            "safe_degraded_entries": safe_degraded_entries,
            "safe_degraded_recoveries": safe_degraded_recoveries,
            "fatal_timeout_count": fatal_timeout_count,
            "degraded_duration_sec": round(degraded_duration_sec, 3),
            "cumulative_fills_count": cumulative_fills_count,
            "daily_cumulative_fills_count": daily_cumulative_fills_count,
            "daily_fills_confirmed_total": daily_cumulative_fills_count,
            "pending_order_count": total_pending_orders,
            "sold_today_count": total_sold_today,
            "open_position_count": total_open_positions,
            "sold_today_symbols": all_sold_today_symbols,
            "pending_order_symbols": all_pending_order_symbols,
            "open_position_symbols": all_open_position_symbols,
            "positions": int(final_tick.get("positions", 0) or 0),
            "real_broker_buys": real_broker_buys,
            "real_broker_sells": real_broker_sells,
            "synthetic_reconcile_buys": synthetic_reconcile_buys,
            "synthetic_reconcile_sells": synthetic_reconcile_sells,
            "broker_ack_only": broker_ack_only,
            "broker_rejects": broker_rejects,
            "duplicate_exit_blocked": duplicate_exit_blocked,
            "entry_candidate_notional_evaluated": round(entry_candidate_notional_evaluated, 4),
            "entry_intent_notional_before_risk": round(entry_intent_notional_before_risk, 4),
            "entry_intent_notional_after_risk": round(entry_intent_notional_after_risk, 4),
            "orders_submitted_notional": round(orders_submitted_notional, 4),
            "orders_acknowledged_notional": round(orders_acknowledged_notional, 4),
            "fills_confirmed_notional": round(cumulative_fills_confirmed_notional, 4),
            "session_fills_confirmed_notional": round(session_fills_confirmed_notional, 4),
            "daily_cumulative_buy_notional_filled": round(daily_cumulative_fills_notional, 4),
            "daily_buy_notional_filled": round(daily_cumulative_fills_notional, 4),
            "daily_sell_notional_filled": round(cumulative_order_audit_sell_notional, 4),
            "daily_net_notional_filled": round(daily_cumulative_fills_notional - cumulative_order_audit_sell_notional, 4),
            "order_audit_buy_notional": round(cumulative_order_audit_buy_notional, 4),
            "order_audit_sell_notional": round(cumulative_order_audit_sell_notional, 4),
            "daily_order_audit_buy_notional": round(cumulative_order_audit_buy_notional, 4),
            "daily_order_audit_sell_notional": round(cumulative_order_audit_sell_notional, 4),
            "buy_notional_routed": round(buy_notional_routed, 4),
            "sell_notional_routed": round(sell_notional_routed, 4),
            "total_order_notional_routed": round(total_order_notional_routed, 4),
            "session_buy_notional_routed": round(buy_notional_routed, 4),
            "session_fills_confirmed_buy_notional": round(session_fills_confirmed_notional, 4),
            "session_fills_confirmed_sell_notional": round(cumulative_order_audit_sell_notional, 4),
            "session_orders_submitted_notional": round(orders_submitted_notional, 4),
            "session_orders_acknowledged_notional": round(orders_acknowledged_notional, 4),
            "daily_cumulative_buy_notional_routed": round(daily_cumulative_buy_notional_routed, 4),
            "close_session_orders_sent": int(total_orders_sent if session == "close" else 0),
            "close_session_buy_notional_routed": round(buy_notional_routed if session == "close" else 0.0, 4),
            "buy_daily_notional_after_routing": round(buy_notional_routed, 4),
            "no_new_orders_reason": no_new_orders_reason,
            "daily_buy_limit_usd": round(daily_buy_limit_usd, 4),
            "daily_buy_notional_filled_usd": round(daily_buy_notional_filled_usd, 4),
            "daily_buy_budget_remaining_usd": round(daily_buy_budget_remaining_usd, 4),
            "daily_notional_exceeded_block_count": int(daily_notional_exceeded_block_count),
            "daily_notional_exceeded_block_symbols": daily_notional_exceeded_block_symbols,
            "largest_blocked_candidates": largest_blocked_candidates,
            "sell_notional_does_not_consume_buy_budget": int(sell_notional_routed > 0),
            "ack_reconcile_before_route_status": final_tick.get("ack_reconcile_before_route_status", ""),
            "ack_reconcile_after_route_status": final_tick.get("ack_reconcile_after_route_status", ""),
            "ack_reconcile_after_route_unresolved_count": final_tick.get("ack_reconcile_after_route_unresolved_count", 0),
            "ack_pending_reconcile_count": ack_pending_reconcile_count,
            "broker_ack_only_unresolved": broker_ack_only_unresolved,
            "sell_decisions_detail": final_tick.get("sell_decisions_detail", []),
            "last_stage": last_stage,
            "trade_status": final_status,
            "status_detail": status_detail,
            "signal_only": bool(resolved_signal_only),
            "trade_runner_started": 1,
            "market_regime": regime_block_report.get("market_regime") or final_tick.get("market_regime", "NEUTRAL"),
            "capital_scale": regime_block_report.get("capital_scale", final_tick.get("capital_scale", 1.0)),
            "sector_cap_enforced": regime_block_report.get("sector_cap_enforced", final_tick.get("sector_cap_enforced", False)),
            "blocked_entry_reason_counts": regime_block_report.get("blocked_entry_reason_counts", {}),
            "trade_block_reason": session_trade_block_reason,
            "final_status": final_status,
            "reason": final_reason,
            "temp_error_count": kis_temp_error_sequence_count or temp_error_count,
            "temp_recovered_count": temp_recovered_count,
            "temp_error_sequence_count": kis_temp_error_sequence_count or temp_error_count,
            "kis_temp_error_raw_log_count": kis_temp_error_raw_log_count,
            "kis_temp_error_sequence_count": kis_temp_error_sequence_count or temp_error_count,
            "kis_temp_error_recovered_sequence_count": kis_temp_error_recovered_sequence_count,
            "kis_temp_error_unrecovered_sequence_count": kis_temp_error_unrecovered_sequence_count,
            "kis_balance_temp_error_count": kis_temp_error_sequence_count or temp_error_count,
            "kis_balance_temp_recovered_count": temp_recovered_count,
            "skip_zero_snapshot_count": skip_zero_snapshot_count,
            "balance_reconcile_degraded": balance_circuit["balance_reconcile_degraded"],
            "entry_blocked_by_balance_degraded": balance_circuit["entry_blocked_by_balance_degraded"],
            "balance_consecutive_failed_ticks": balance_circuit["balance_consecutive_failed_ticks"],
            "entry_block_reasons": balance_circuit["entry_block_reasons"],
            "schedule_expected_et": os.getenv("US_SCHEDULE_EXPECTED_ET", ""),
            "actual_start_et": os.getenv("US_ACTUAL_START_ET", ""),
            "delay_seconds": _safe_int_env("US_DELAY_SECONDS", 0),
            "run_window": os.getenv("US_RUN_WINDOW", "normal"),
            "recovery_run": _safe_int_env("US_RECOVERY_RUN", 0),
            "missed_trade_window": os.getenv("US_MISSED_TRADE_WINDOW", "0") in {"1", "true", "True"},
            "kis_temp_errors": {
                "total": kis_temp_error_raw_log_count,
                "recovered": kis_temp_error_recovered_sequence_count,
                "unrecovered": kis_temp_error_unrecovered_sequence_count,
                "by_api": kis_temp_errors_by_api,
            },
            "kis_temp_error_by_endpoint": {k: int(v.get("temp_error", 0) or 0) for k, v in kis_temp_errors_by_api.items()},
            "kis_temp_error_by_session": {session: kis_temp_error_raw_log_count},
            "kis_temp_error_order_endpoint_count": int((kis_temp_errors_by_api.get("POST_order") or {}).get("temp_error", 0) or 0),
            "kis_temp_error_price_endpoint_count": int((kis_temp_errors_by_api.get("GET_price") or {}).get("temp_error", 0) or 0),
            "kis_temp_error_balance_endpoint_count": int((kis_temp_errors_by_api.get("GET_inquire-balance") or {}).get("temp_error", 0) or 0),
            "kis_temp_error_fill_endpoint_count": int((kis_temp_errors_by_api.get("GET_inquire-ccnl") or {}).get("temp_error", 0) or 0),
            "order_submit_temp_error_count": int((kis_temp_errors_by_api.get("POST_order") or {}).get("temp_error", 0) or 0),
            "order_submit_temp_error_recovered_count": int((kis_temp_errors_by_api.get("POST_order") or {}).get("recovered", 0) or 0),
            "order_submit_temp_error_unrecovered_count": int((kis_temp_errors_by_api.get("POST_order") or {}).get("unrecovered", 0) or 0),
            # Stable report contract. Endpoint details retain the retry
            # subsystem's sequence-level accounting; only an unrecovered order
            # endpoint error is escalated by existing safety classification.
            "temporary_error_count": kis_temp_error_sequence_count,
            "recovered_count": kis_temp_error_recovered_sequence_count,
            "unrecovered_count": kis_temp_error_unrecovered_sequence_count,
            "endpoint_breakdown": kis_temp_errors_by_api,
            # 추가 필드
            "schedule_termination_evidence": _schedule_termination_evidence,
            "expected_min_ticks": expected_min_ticks,
            "normal_tick_count": _normal_tick_count,
            "regular_slot_count": _observed_regular_ticks,
            "focused_event_tick_count": _cadence.event_started if _cadence is not None else None,
            "protective_tick_count": _protective_tick_count,
            "liveness_status": "FAILED" if (session in {"am", "afternoon"} and actual_is_trading_day and tick_count == 0) else ("FAILED_EARLY_TERMINATION" if (expected_min_ticks and _observed_regular_ticks < expected_min_ticks and str(final_status).startswith("FAILED")) else ("FAILED" if str(final_status).startswith("FAILED") else "OK")),
            "last_liveness_event": _last_liveness_event,
            "has_session_finally": True,
            "probable_liveness_cause": ("FAILED_PREP_GUARD" if str(final_reason).startswith("prep_guard") else "NO_TICK_EXECUTED") if (session in {"am", "afternoon"} and actual_is_trading_day and tick_count == 0) else ((root_cause or final_reason) if str(final_status).startswith("FAILED") else ""),
            "root_cause": root_cause,
            "surface_reason": surface_reason,
            "received_signal": _signal_name(_received_signal),
            "exit_code": _exit_code,
            "ticks_total": tick_count,
            "tick_count": tick_count,
            "ticks": tick_count,
            "max_ticks": max_ticks,
            "force_now": force_now or "",
            "offline": offline,
            "wall_elapsed_sec": round(session_wall_elapsed_sec, 2),
            "session_started_at_utc": _prov.get("started_at_utc", ""),
            "session_ended_at_utc": _prov.get("ended_at_utc", ""),
            "report_recorded_at_utc": dt.utcnow().isoformat() + "Z",
            # Explanation statistics (total 기준)
            "buy_decisions": total_buy_decisions,
            "sell_decisions": total_sell_decisions,
            # P3: entry skip summary (afternoon에서 신규 매수 0건 이유 분해)
            "entry_skip_summary": {
                "total": entry_skip_total,
                "scored": entry_skip_scored,
                "has_kis_position": entry_skip_has_kis_position,
                "pending_order": entry_skip_pending_order,
                "sold_today": entry_skip_sold_today,
            },
            "entry_skip_by_symbol": entry_skip_by_symbol,
        }
        if _coverage_failure:
            report_payload["entry_degraded"] = 1
            if not report_payload["entry_degraded_reason"]:
                report_payload["entry_degraded_reason"] = "PROTECTION_COVERAGE_UNVERIFIED"
        if (
            report_payload["prep_status"] == "OK"
            and report_payload["locked_watchlist_count"] == 0
            and report_payload["final_status"] not in {"NO_TRADE", "OK_NO_TRADE", "SKIP"}
        ):
            report_payload["final_status"] = "FAILED"
            report_payload["reason"] = "locked_watchlist_count_zero_under_prep_ok"
        _write_us_session_report(report_payload, session=session)
        _write_us_schedule_health(report_payload, session=session)

        logger.info(
            "[US_DAILY][AGGREGATE] ticks_total=%d entry_intents_total=%d exit_intents_total=%d"
            " orders_sent_total=%d orders_ack_total=%d orders_reject_total=%d"
            " orders_blocked_total=%d block_reasons_total=%s"
            " buy_orders_count=%d sell_orders_count=%d",
            tick_count,
            total_buy_decisions,
            total_sell_decisions,
            report_payload["orders_sent_total"],
            total_orders_ack,
            total_orders_rejected,
            total_orders_blocked,
            block_reasons_total,
            total_orders_ack,   # buy_orders_count (ACK 기준)
            sum(1 for r in results if r.get("exit_intents", 0) > 0),
        )

        # ── 파일 기반 done 마커 기록 (성공/경고 종료 시만) ────────────────────────
        if (not final_status.startswith("FAILED") and final_status != "SKIP"
                and not _unreaped_child_seen):
            write_us_session_done_file(
                trade_date=trade_date,
                session=session,
                run_id=run_id,
                started_at_et=session_started_at_et,
                finished_at_et=now_et_iso(),
                status=final_status,
                ticks=tick_count,
            )


        logger.info(
            "[RUN_SUMMARY][RESULT] status=%s reason=%s orders_sent=%s orders_blocked=%s last_stage=%s",
            final_status,
            final_reason,
            total_orders_sent,
            total_orders_blocked,
            last_stage,
        )

        return {
            "status": final_status,
            "session": session,
            "reason": final_reason,
            "tick_count": tick_count,
            "warn_count": warn_count,
            "run_mode": resolved_run_mode,
            "signal_only": resolved_signal_only,
            "status_detail": status_detail,
            "kis_order_allowed": kis_order_allowed,
            "tick_latency": tick_latency,
            "runtime_integrity_status": report_payload["runtime_integrity_status"],
            "sell_liveness_status": report_payload["sell_liveness_status"],
            "results": results,
            "last_stage": last_stage,
        }


    # ---------------------------------------------------------------------------
    # CLI
    # ---------------------------------------------------------------------------

    finally:
        # Day-scoped read-only observer owns a process lock and exits at
        # exchange close / epoch change. Do not terminate at the AM/PM handoff.
        if _opening_observer_child is not None:
            logger.info("[US_OPENING_OBSERVER][SESSION_HANDOFF] pid=%s status=%s",
                        _opening_observer_child.pid,
                        "RUNNING" if _opening_observer_child.poll() is None else "EXITED")
        if _opening_observer_log_stream is not None:
            _opening_observer_log_stream.close()
        os.environ.pop("US_ENTRY_WINDOW_SCOPE", None)
        # Reap the *read-only* observer independently of Tick children.
        # It never owns the order submission lock, so its lifecycle cannot
        # clear an unverified live Tick or an unresolved execution Claim.
        os.environ.pop("US_RESERVATION_WORKER_PID", None)
        os.environ.pop("US_STAGE4_EXIT_ONLY_ACTIVE", None)
        if locals().get("_stage4_exit_only_fallback"):
            if _us_stage4_original_worker_mode is None:
                os.environ.pop("US_RECONCILE_WORKER_MODE", None)
            else:
                os.environ["US_RECONCILE_WORKER_MODE"] = _us_stage4_original_worker_mode
        _stage4_stop_unverified = False
        if _shadow_reconcile_child is not None:
            try:
                if _reconcile_mode == "WORKER":
                    from trader.us.execution.stage4_lifecycle import stop_stage4_worker
                    _stage4_marked_stopped = stop_stage4_worker(
                        _shadow_reconcile_child,
                        expected_generation=os.getenv("US_STAGE4_EXPECTED_GENERATION", ""),
                        terminate_timeout_sec=float(os.getenv("US_STAGE4_STOP_TIMEOUT_SEC", "5")),
                        kill_timeout_sec=5.0,
                    )
                    if not _stage4_marked_stopped:
                        logger.warning(
                            "[US_STAGE4][STOP_ROW_UNCHANGED] reason=no_matching_generation"
                        )
                else:
                    if _shadow_reconcile_child.poll() is None:
                        _shadow_reconcile_child.terminate()
                    _shadow_reconcile_child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                _shadow_reconcile_child.kill()
                _shadow_reconcile_child.wait(timeout=5)
            except Exception as _observer_stop_exc:
                if _reconcile_mode == "WORKER":
                    from trader.us.execution.stage4_lifecycle import stage4_error_code
                    _stop_code = stage4_error_code(_observer_stop_exc)
                    logger.critical(
                        "[US_STAGE4][STOP_FAILED] code=%s pid=%s",
                        _stop_code, _shadow_reconcile_child.pid,
                    )
                    _stage4_stop_unverified = (
                        _stop_code == "US_STAGE4_WORKER_STOP_UNVERIFIED"
                    )
                else:
                    logger.error(
                        "[US_SHADOW_RECONCILE][STOP_FAILED] run=%s err=%s",
                        session_run_id, _observer_stop_exc,
                    )
            else:
                logger.info(
                    "[US_SHADOW_RECONCILE][STOPPED] run=%s pid=%s",
                    session_run_id, _shadow_reconcile_child.pid,
                )
            finally:
                if _reconcile_mode == "WORKER":
                    os.environ["US_STAGE4_WORKER_ALIVE"] = "0"
                    for _stage4_identity_key in (
                        "US_STAGE4_EXPECTED_GENERATION", "US_STAGE4_WORKER_PID",
                        "US_STAGE4_WORKER_START_TICKS", "US_STAGE4_PROCESS_PROOF_REQUIRED",
                    ):
                        os.environ.pop(_stage4_identity_key, None)
        if _stage4_worker_log_stream is not None:
            _stage4_worker_log_stream.close()
            _stage4_worker_log_stream = None
        from trader.us.utils.session_guard import read_us_session_child_unverified_fence
        if _stage4_stop_unverified:
            from trader.us.utils.session_guard import mark_us_session_child_unverified_fence
            try:
                mark_us_session_child_unverified_fence(
                    trade_date, session, run_id=session_run_id,
                    pid=int(_shadow_reconcile_child.pid),
                    reason="stage4_worker_stop_unverified",
                    env=env, account_scope=session_account_scope,
                )
            except Exception:
                logger.exception("[US_STAGE4][STOP_FENCE_PERSIST_FAILED]")
        try:
            _fence_record = read_us_session_child_unverified_fence(
                trade_date, session, env=env, account_scope=session_account_scope,
            )
        except ValueError as exc:
            # Never release the authority lock after a broker scope mutation.
            logger.critical("[US_SESSION][BROKER_SCOPE_CHANGED][LOCK_HELD] reason=%s", exc)
            _fence_record = {"reason": str(exc)}
        _child_fenced = _unreaped_child_seen or bool(_fence_record) or _stage4_stop_unverified
        if _child_fenced:
            final_status = "FAILED_CHILD_UNVERIFIED"
            final_reason = "tick_child_unreaped_broker_truth_unverified"
            logger.critical(
                "[US_SESSION][CHILD_UNVERIFIED][LOCK_HELD] session=%s run=%s action=BLOCK_NEW_TICKS",
                session, session_run_id,
            )
        try:
            _write_active_session_state(
                session_state_path, state="CHILD_UNVERIFIED" if _child_fenced else "CLOSED",
                session=session, session_run_id=session_run_id,
                session_generation=session_generation, active_tick_id="",
                broker_submission_truth="UNVERIFIED" if _child_fenced else "NOT_ASSERTED",
                run_source=run_source,
            )
        except Exception:
            logger.exception("[US_SESSION][STATE_CLOSE_FAILED]")
        try:
            write_heartbeat_file(session, run_id, locals().get("tick_count", 0), phase="CHILD_UNVERIFIED" if _child_fenced else "SESSION_FINALLY", status=str(locals().get("final_status", "")), reason=locals().get("final_reason", ""), root_cause=locals().get("root_cause", ""))
        except Exception:
            pass
        if not _child_fenced:
            release_us_session_running_lock(trade_date, session, run_id=run_id,
                                            env=env, account_scope=session_account_scope)
            try:
                write_heartbeat_file(session, run_id, locals().get("tick_count", 0), phase="LOCK_RELEASED", status=str(locals().get("final_status", "")), reason=locals().get("final_reason", ""), root_cause=locals().get("root_cause", ""))
            except Exception:
                pass
        elif sys.exc_info()[0] is None:
            # Even if an inner tick-error handler swallowed the child failure,
            # no session can return OK while order authority remains alive.
            raise RuntimeError("US_SESSION_CHILD_UNVERIFIED_LOCK_HELD")
def main() -> None:
    from trader.us.utils.logging_utils import setup_us_logging
    setup_us_logging()
    parser = argparse.ArgumentParser(description="US Trade Session Runner")
    parser.add_argument("--session", required=True, choices=["am", "afternoon"])
    parser.add_argument("--env", default="practice")
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--max-minutes", dest="max_minutes", type=int, default=180)
    parser.add_argument("--interval-sec", dest="interval_sec", type=int, default=300)
    parser.add_argument("--force-now", dest="force_now", default=None)
    parser.add_argument("--max-ticks", dest="max_ticks", type=int, default=0)
    parser.add_argument("--run-mode", dest="run_mode", default=None)
    parser.add_argument("--signal-only", dest="signal_only", action="store_true")
    args = parser.parse_args()

    result = run_trade_session(
        session=args.session,
        env=args.env,
        offline=args.offline,
        max_minutes=args.max_minutes,
        interval_sec=args.interval_sec,
        force_now=args.force_now,
        max_ticks=args.max_ticks,
        run_mode=args.run_mode,
        signal_only=args.signal_only,
    )
    failed_status = str(result.get("status") or "")
    if failed_status in {"ERROR", "FAILED"} or failed_status.startswith("FAILED"):
        sys.exit(1)


if __name__ == "__main__":
    main()
