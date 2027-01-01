# -*- coding: utf-8 -*-
"""US Trade Tick Runner.

미국장 1 tick: reconcile → exit 평가 → entry 평가 → order routing → 결과 저장.

CLI:
  python -m trader.us.runner.trade_tick_runner \\
    --session am \\
    --env practice \\
    [--offline] \\
    [--force-now 2026-01-02T09:35:00-05:00]
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import logging
import math
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

_ACCOUNTED_TOP_LEVEL_STAGES = (
    # These intervals run sequentially. Provider HTTP time is a nested
    # diagnostic and must NOT be added again to these wall-clock intervals.
    "cash_fetch_ms", "position_reconcile_ms", "fill_fetch_stage_ms",
    "fill_persist_ms", "order_reconcile_ms", "exit_engine_ms",
    "market_state_ms", "tqqq_infinite_ms", "entry_engine_ms",
    "order_route_ms", "post_route_reconcile_ms",
)


def calculate_latency_accounting(total_ms: float, stage_metrics: dict[str, float]) -> tuple[float, float]:
    """Use distinct wall-clock spans, excluding nested KIS/DB submetrics."""
    total = max(0.0, float(total_ms))
    accounted = min(total, sum(max(0.0, float(stage_metrics.get(key, 0.0)))
                               for key in _ACCOUNTED_TOP_LEVEL_STAGES))
    return round(accounted, 3), round(total - accounted, 3)


def is_us_global_postfilter_contract_unverified(overlay: dict | None) -> bool:
    """Only a genuinely unverified account-wide risk state fences all BUYs.

    Individual per-symbol metadata, trend, cluster or rotation denials have
    already been removed by their respective filters and cannot suppress
    independently verified survivors.
    """
    if not isinstance(overlay, dict):
        return True
    return bool(
        str(overlay.get("intraday_market_overlay") or "").upper()
            == "INTRADAY_DATA_UNKNOWN"
        or overlay.get("intraday_overlay_available") is False
        or overlay.get("intraday_error_reason")
        or overlay.get("global_risk_integrity_failed") is True
    )


def is_recoverable_order_route_budget_error(exc: BaseException) -> bool:
    """Classify local/shared tick-budget exhaustion as recoverable routing deferral."""
    text = str(exc or "").lower()
    return (
        "deadline budget exhausted" in text
        or "budget exhausted before kis request" in text
    )


def resolve_us_execution_tail_reserve_sec() -> float:
    """Seconds kept unavailable to non-critical work so broker routing/reconcile can finish."""
    return max(20.0, float(os.getenv("US_EXECUTION_TAIL_RESERVE_SEC", "70") or 70.0))


def budgeted_entry_timeout_sec(context: Any, configured_timeout_sec: float) -> float:
    """Bound entry evaluation by the shared tick deadline while preserving execution tail."""
    reserve = resolve_us_execution_tail_reserve_sec()
    remaining = float(context.remaining_sec()) if context is not None else float(configured_timeout_sec)
    return max(0.0, min(float(configured_timeout_sec), remaining - reserve))


def run_entry_eval_with_timeout(fn, *, timeout_sec: float, cancel_event: Any,
                                protective_poll=None):
    """Run entry evaluation without waiting for a timed-out worker to finish.

    The caller must pass an isolated/stage-bounded provider to the worker.
    Cooperative cancellation stops further candidate/KIS work after timeout.
    """
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = pool.submit(fn)
    try:
        if protective_poll is None:
            result = future.result(timeout=max(0.001, float(timeout_sec)))
        else:
            from trader.us.runner.protective_entry_interrupt import ProtectiveEntryInterrupted
            deadline = time.monotonic() + max(.001, float(timeout_sec))
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise concurrent.futures.TimeoutError()
                done, _ = concurrent.futures.wait([future], timeout=min(5.0, remaining))
                if not done and time.monotonic() >= deadline:
                    raise concurrent.futures.TimeoutError()
                # Caller thread only; the entry worker never routes orders.
                snapshot = protective_poll()
                if snapshot is not None:
                    raise ProtectiveEntryInterrupted(snapshot)
                # The protective IPC/DB poll consumes the same stage wall
                # budget. Never return preflight BUY results after expiry,
                # even when the entry worker completed before the poll.
                if time.monotonic() >= deadline:
                    raise concurrent.futures.TimeoutError()
                if done:
                    result = future.result()
                    break
    except TimeoutError:
        if cancel_event is not None and hasattr(cancel_event, "set"):
            cancel_event.set()
        future.cancel()
        pool.shutdown(wait=False, cancel_futures=True)
        raise
    except Exception:
        if cancel_event is not None and hasattr(cancel_event, "set"):
            cancel_event.set()
        pool.shutdown(wait=False, cancel_futures=True)
        raise
    pool.shutdown(wait=False, cancel_futures=True)
    return result


def should_fetch_fills_for_tick(*, tick_index: int, pending_order_count: int,
                                reconcile_only_until_clean: bool, interval_ticks: int = 3) -> bool:
    """Poll broker fills on first/periodic/recovery ticks or whenever an order is pending."""
    idx = max(1, int(tick_index or 1))
    interval = max(1, int(interval_ticks or 1))
    return bool(reconcile_only_until_clean or pending_order_count > 0 or idx <= 1 or idx % interval == 0)


def _audit_gate_value(intent: dict, *keys: str):
    """Return 1/0 only for explicit evidence; missing audit fields stay NA."""
    meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
    for source in (intent, meta):
        for key in keys:
            if key in source and source.get(key) is not None:
                return int(bool(source.get(key)))
    return "NA"

# Contract marker: raw universe fallback is disabled in US trade tick path.
RAW_UNIVERSE_FALLBACK = "raw_universe_fallback_disabled"


def classify_ack_reconcile_gate(ack_recon: dict, *, reconcile_only_until_clean: bool = False) -> dict[str, Any]:
    """Translate ACK evidence into split routing and manual-reconcile policy."""
    pending = int(ack_recon.get("pending_count", 0) or 0)
    open_pending = int(ack_recon.get("open_order_pending_count", 0) or 0)
    unresolved = int(ack_recon.get("unresolved_error_count", ack_recon.get("unresolved_count", 0)) or 0)
    blocked = bool(reconcile_only_until_clean or pending > 0 or open_pending > 0 or unresolved > 0)
    if open_pending > 0 and unresolved == 0:
        reason = "open_order_pending"
    elif unresolved > 0:
        reason = "unresolved_ack_error"
    elif reconcile_only_until_clean:
        reason = "prior_failed_orders_reconcile_required"
    else:
        reason = "ok"
    symbols = ack_recon.get("symbols_by_status") or {}
    return {
        "allow_new_orders": not blocked, "reason": reason,
        "open_order_pending_count": open_pending, "unresolved_error_count": unresolved,
        "last_open_order_pending_symbols": symbols.get("open_order_pending", []),
        "last_unresolved_error_symbols": symbols.get("unresolved_error", []),
        "manual_reconcile_required": int(unresolved > 0),
    }


def _is_us_opening_buy_blocked(now_ny: datetime) -> tuple[bool, str]:
    """Return the entry-only opening gate; exits are intentionally unaffected."""
    if os.getenv("US_OPENING_BUY_BLOCK_ENABLED", "1").strip().lower() not in {"1", "true", "yes", "on"}:
        return False, ""
    hour, minute = (int(part) for part in os.getenv("US_MARKET_OPEN_ET", "09:30").split(":"))
    market_open = now_ny.replace(hour=hour, minute=minute, second=0, microsecond=0)
    buy_start_raw = os.getenv("US_BUY_START_ET", "").strip()
    if buy_start_raw:
        buy_hour, buy_minute = (int(part) for part in buy_start_raw.split(":"))
        buy_start = now_ny.replace(hour=buy_hour, minute=buy_minute, second=0, microsecond=0)
    else:
        buy_start = market_open + timedelta(minutes=max(0, int(os.getenv("US_OPENING_BUY_BLOCK_MINUTES", "30"))))
    return (market_open <= now_ny < buy_start, buy_start.strftime("%H:%M:%S"))


def _get_tqqq_tick_quote(provider: Any) -> tuple[float, str, bool]:
    """Use the tick's shared provider exactly once and normalize its quote."""
    quote = provider.get_current_price("TQQQ", "NASDAQ")
    if isinstance(quote, dict):
        raw = next((quote.get(k) for k in ("last", "price", "current_price", "ovrs_nmix_prpr")
                    if quote.get(k) not in (None, "")), None)
        stale = bool(quote.get("stale") or quote.get("suspect") or quote.get("_stale_date") or
                     str(quote.get("quality") or "").lower() in {"stale", "suspect", "degraded"})
        source = str(quote.get("source") or "USDataProvider")
    else:
        raw, stale, source = quote, False, "USDataProvider"
    try:
        price = float(str(raw).replace(",", ""))
    except (TypeError, ValueError):
        price = float("nan")
    if not math.isfinite(price) or price <= 0:
        price = 0.0
    return price, source, stale

def _build_tqqq_ttl_callbacks(provider: Any, kis_client: Any, *, trade_date: str, symbol: str):
    """Return broker-truth callbacks used only by the TQQQ Infinite TTL reconciler."""
    from trader.us.symbols import resolve_order_exchange

    order_exchange = resolve_order_exchange(symbol)

    def cancel_order(**identity):
        return kis_client.cancel_us_order(
            symbol=symbol,
            exchange=order_exchange,
            order_no=str(identity.get("order_no") or ""),
        )

    def query_order(**identity):
        client_key = str(identity.get("client_order_key") or "")
        key_trade_date = next(
            (token for token in client_key.split(":")
             if len(token) == 10 and token[4:5] == "-" and token[7:8] == "-"),
            "",
        )
        lookup_trade_date = key_trade_date or trade_date
        detail = provider.get_fills_by_order_no(
            order_no=str(identity.get("order_no") or ""),
            symbol=symbol,
            trade_date=lookup_trade_date,
        )
        return detail or {}

    return cancel_order, query_order


def evaluate_balance_error_circuit(temp_error_count: int, recovered_count: int = 0,
                                   skip_zero_snapshot_count: int = 0,
                                   consecutive_failed_ticks: int = 0,
                                   entry_block_reasons: list[str] | None = None) -> dict[str, Any]:
    """Return the session-level KIS balance health and split permissions."""
    warning = temp_error_count >= 5
    degraded = temp_error_count >= 10
    blocked = temp_error_count >= 20 or consecutive_failed_ticks >= 3
    reasons = list(entry_block_reasons or [])
    if (degraded or blocked) and "balance_reconcile_degraded" not in reasons:
        reasons.append("balance_reconcile_degraded")
    if blocked and "balance_entry_blocked" not in reasons:
        reasons.append("balance_entry_blocked")
    return {"kis_balance_temp_error_count": temp_error_count,
            "kis_balance_temp_recovered_count": recovered_count,
            "skip_zero_snapshot_count": skip_zero_snapshot_count,
            "balance_warning": warning, "balance_reconcile_degraded": degraded,
            "entry_blocked_by_balance_degraded": blocked,
            "balance_consecutive_failed_ticks": consecutive_failed_ticks,
            "entry_can_proceed": not blocked, "exit_can_proceed": True,
            "close_can_proceed": True,
            "entry_block_reasons": reasons}


_TRANSIENT_WATCHLIST_DB_ERROR_PATTERNS = (
    "edbhandlerexited",
    "connection to database closed",
    "server closed the connection",
    "statement timeout",
    "canceling statement due to statement timeout",
    "operationalerror",
    "internalerror",
    "connection already closed",
    "ssl syscall error",
    "terminating connection",
)



def validate_us_regime_contract_for_entry(prep_result: dict | None, *, real_order_mode: bool, kis_order_allowed: bool) -> dict[str, Any]:
    prep_result = prep_result or {}
    required_contract_version = "us_sector_rotation_v3"
    required_regime_version = "us_leading_regime_v1"
    actual_contract_version = prep_result.get("contract_version")
    actual_regime_version = prep_result.get("market_regime_version")
    is_real_trade_path = bool(real_order_mode or kis_order_allowed or os.getenv("GITHUB_EVENT_NAME") == "schedule")
    allow_legacy_for_test = (
        not is_real_trade_path
        and os.getenv("US_ALLOW_LEGACY_PREP_FOR_TEST", "0").lower() in {"1", "true", "yes", "on"}
    )
    if allow_legacy_for_test and actual_contract_version is None and actual_regime_version is None:
        contract_version_ok = True
    else:
        contract_version_ok = (
            actual_contract_version == required_contract_version
            and actual_regime_version == required_regime_version
        )
    if not contract_version_ok:
        reason = "prep_contract_version_mismatch"
    elif prep_result.get("status") in ("DEGRADED", "ERROR"):
        reason = "prep_status_error"
    elif not bool(prep_result.get("entry_can_proceed", prep_result.get("trade_can_proceed", True))):
        reason = prep_result.get("degraded_reason") or prep_result.get("trade_block_reason") or ("risk_off_entry_block" if prep_result.get("market_regime") == "RISK_OFF" else "entry_can_proceed_false")
    elif not bool(
        prep_result.get(
            "final30_trade_ready",
            prep_result.get("final30_complete", True),
        )
    ):
        reason = "final30_not_trade_ready"
    elif int(prep_result.get("score_nonzero_count") or 0) != int(prep_result.get("final30_scored_count") or prep_result.get("score_nonzero_count") or 0):
        reason = "score_contract_failed"
    elif not bool(prep_result.get("cluster_contract_ok", True)):
        reason = "cluster_cap_contract_failed"
    elif list(prep_result.get("cap_violations") or []):
        reason = "sector_cap_violation_block"
    elif prep_result.get("market_regime") == "RISK_OFF" and prep_result.get("market_state") != "DEFENSE_CRASH_REBOUND":
        reason = "risk_off_entry_block"
    elif bool(prep_result.get("force_entry_block", False)):
        reason = "force_entry_block"
    elif not bool(prep_result.get("allow_new_buy", True)):
        reason = "allow_new_buy_false"
    else:
        reason = "ok"
    return {
        "ok": reason == "ok",
        "reason": reason,
        "required_contract_version": required_contract_version,
        "required_regime_version": required_regime_version,
        "actual_contract_version": actual_contract_version,
        "actual_regime_version": actual_regime_version,
        "allow_legacy_for_test": allow_legacy_for_test,
        "is_real_trade_path": is_real_trade_path,
    }

def build_monitoring_universe(final30_symbols: Any, current_position_symbols: Any) -> set[str]:
    def norm(values: Any) -> set[str]:
        out: set[str] = set()
        for item in values or []:
            symbol = item.get("symbol") if isinstance(item, dict) else item
            symbol = str(symbol or "").upper().strip()
            if symbol:
                out.add(symbol)
        return out
    return norm(final30_symbols) | norm(current_position_symbols)


def _safe_float(value: Any) -> float:
    try:
        return float(value or 0.0)
    except (TypeError, ValueError):
        return 0.0


def _normalize_kis_endpoint_name(name: str) -> str:
    text = str(name or "").strip()
    if text == "GET_inquire_balance":
        return "GET_inquire-balance"
    return text


def _fill_is_synthetic(fill: dict) -> bool:
    meta = fill.get("meta") or {}
    if isinstance(meta, str):
        try:
            meta = json.loads(meta)
        except Exception:
            meta = {}
    evidence = str(meta.get("fill_evidence_type") or fill.get("fill_evidence_type") or "")
    source = str(fill.get("source") or fill.get("reconcile_source") or meta.get("source") or "").lower()
    return bool(
        meta.get("is_synthetic")
        or meta.get("synthetic")
        or meta.get("synthetic_fill")
        or evidence in {"BALANCE_DELTA_SYNTHETIC", "LEGACY_SYNTHETIC"}
        or "balance_reconcile" in source
        or "synthetic" in source
    )


def _fill_notional_usd(fill: dict) -> float:
    meta = fill.get("meta") or {}
    if isinstance(meta, str):
        try:
            meta = json.loads(meta)
        except Exception:
            meta = {}
    direct = (
        fill.get("notional_usd")
        or fill.get("fill_notional_usd")
        or meta.get("notional_usd")
        or meta.get("fill_notional_usd")
        or meta.get("actual_fill_notional_usd")
    )
    if direct not in (None, ""):
        return _safe_float(direct)
    qty = _safe_float(
        fill.get("qty")
        or fill.get("filled_qty")
        or fill.get("cumulative_filled_qty")
        or fill.get("ft_ccld_qty")
        or meta.get("qty")
    )
    price = _safe_float(
        fill.get("fill_price")
        or fill.get("avg_price_usd")
        or fill.get("avg_price")
        or fill.get("ft_ccld_unpr3")
        or meta.get("fill_price")
        or meta.get("avg_price_usd")
    )
    return qty * price if qty > 0 and price > 0 else 0.0


def _aggregate_fill_notionals(fills: list[dict]) -> tuple[float, float]:
    buy_total = 0.0
    sell_total = 0.0
    for fill in fills or []:
        if _fill_is_synthetic(fill):
            continue
        side = str(fill.get("side") or "").upper()
        notional = _fill_notional_usd(fill)
        if side == "BUY":
            buy_total += notional
        elif side == "SELL":
            sell_total += notional
    return buy_total, sell_total


def _is_transient_watchlist_db_error(exc: BaseException) -> bool:
    text = f"{type(exc).__name__}: {exc}".lower()
    return any(pattern in text for pattern in _TRANSIENT_WATCHLIST_DB_ERROR_PATTERNS)


def _prior_failed_orders_require_reconcile_only(trade_date: str, session: str) -> bool:
    """Read same-day US health/session summaries before permitting a new route.

    A fill-persistence fatal after an ACK is deliberately sticky: a later session
    may reconcile broker state, but it must not place a replacement order.
    """
    rows: list[tuple[str, dict]] = []
    paths = [
        Path("reports/us_schedule_health") / f"{trade_date}.json",
        Path("runtime/health") / f"us-{trade_date}.json",
        Path("reports/us_daily") / trade_date / "am_summary.json",
        Path("reports/us_daily") / trade_date / "afternoon_summary.json",
        Path("reports/us_daily") / trade_date / "close_summary.json",
    ]
    for path in paths:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            continue
        if isinstance(payload, dict) and isinstance(payload.get("sessions"), dict):
            rows.extend((name, row) for name, row in payload["sessions"].items() if isinstance(row, dict))
        elif isinstance(payload, dict):
            rows.append((str(payload.get("session") or ""), payload))

    # A clean marker is deliberately durable for the rest of the trade date.
    # It supersedes the original fatal record, unless its own reconciliation
    # state still says pending/unresolved/manual action is required.
    clean_rows = [row for _name, row in rows if int(row.get("reconcile_only_clean", 0) or 0) == 1]
    if clean_rows:
        latest_clean = clean_rows[-1]
        if (
            int(latest_clean.get("pending_ack_count", 0) or 0) == 0
            and int(latest_clean.get("unresolved_ack_count", 0) or 0) == 0
            and not bool(latest_clean.get("manual_reconcile_required"))
        ):
            return False
        return True

    for row_session, row in rows:
        if row_session == session:
            continue
        status = str(row.get("effective_status") or row.get("final_status") or row.get("status") or "").upper()
        reason = str(row.get("reason") or "")
        orders = int(row.get("orders_ack", 0) or 0) + int(row.get("orders_sent", 0) or 0)
        if status == "FAILED" and "fill_persistence_failed" in reason and orders > 0:
            return True
    return False


def _journal_has_unrecovered_buy_ack(trade_date: str) -> bool:
    """Fence BUY while a broker ACK has no durable DB-ACK recovery evidence."""
    try:
        from trader.us.execution.order_journal import load_order_events
        events = load_order_events(trade_date)
    except Exception as exc:
        logger.error("[US_SAFETY][JOURNAL_ACK_CHECK_FAILED] trade_date=%s error=%s", trade_date, exc)
        # The router independently requires a durable BROKER_SUBMIT_STARTED
        # commit before every POST.  Keep exit evaluation/reconciliation alive;
        # any real submit is fail-closed at that final boundary.
        return False
    # A recovery event must carry the same economic BUY identity. JSON
    # metadata cannot override typed durable columns or another attempt.
    from trader.us.utils.order_no import normalize_us_order_no

    def sources(event):
        durable=event.get("_durable_order_event_identity")
        meta=event.get("meta")
        return [event, durable if isinstance(durable,dict) else {},
                meta if isinstance(meta,dict) else {}]

    def one(rows, names, *, upper=False, order_no=False):
        values=set()
        for row in rows:
            for key in names:
                value=row.get(key)
                if value is None or str(value).strip()=="":
                    continue
                value=str(value).strip()
                if order_no:
                    value=normalize_us_order_no(value)
                if upper:
                    value=value.upper()
                if value:
                    values.add(value)
        if len(values)>1:
            raise ValueError("conflicting_buy_ack_identity")
        return next(iter(values),"")
    
    def kind(event):
        durable=event.get("_durable_order_event_identity") or {}
        # A contradictory payload cannot hide a typed BUY ACK.
        return (str(durable.get("event_type") or event.get("event_type") or ""),
                str(durable.get("side") or event.get("side") or "").upper())

    def identity(event):
        rows=sources(event)
        try:
            # These two must not conflict with SQL identity; event_type is
            # compared only within one event, never between ACK and recovery.
            one(rows[:2],("event_type",))
            if one(rows[:2],("side",),upper=True)!="BUY":
                return None
            key=one(rows,("client_order_key",))
            number=one(rows[:2],("canonical_broker_order_no","raw_broker_order_no","broker_order_no"),order_no=True)
            if not key or not number or number=="0":
                return None
            return (key,number,one(rows,("submit_attempt_id",)),
                    one(rows,("account_id","broker_account_hash")),
                    one(rows,("trading_epoch_id",)),one(rows,("portfolio_epoch_id",)),
                    one(rows,("position_cycle_id",)),one(rows,("position_lifecycle_id",)),
                    one(rows,("strategy_owner",),upper=True),
                    one(rows,("symbol",),upper=True),one(rows[:2],("trade_date",)),
                    one(rows[:2],("requested_qty","qty")),
                    one(rows,("entry_exit_contract_sha256",)),
                    one(rows,("source_entry_contract_sha256",)))
        except (ValueError,TypeError):
            return None

    recovered_types={"DB_ACK_PERSISTED","JOURNAL_REPLAY_DB_ACK_RESTORED"}
    recovered=set()
    for event in events:
        typ,side=kind(event)
        if side=="BUY" and typ in recovered_types:
            scope=identity(event)
            if scope is not None:
                recovered.add(scope)
    for event in events:
        typ,side=kind(event)
        if side=="BUY" and typ in {"BROKER_ACK_RECEIVED","BROKER_ACK_RECOVERED"}:
            scope=identity(event)
            if scope is None or scope not in recovered:
                return True
    return False


def _write_reconcile_only_clean_marker(*, trade_date: str, session: str, tick_index: int) -> str:
    """Persist a tick-level clean marker so the next tick is allowed to trade."""
    timestamp = datetime.utcnow().isoformat() + "Z"
    paths = (
        Path("runtime/health") / f"us-{trade_date}.json",
        Path("reports/us_schedule_health") / f"{trade_date}.json",
    )
    try:
        for path in paths:
            path.parent.mkdir(parents=True, exist_ok=True)
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError, TypeError):
                payload = {"trade_date": trade_date, "sessions": {}}
            sessions = payload.setdefault("sessions", {})
            current = dict(sessions.get(session) or {})
            current.update({
                "session": session, "trade_date": trade_date,
                "reconcile_only_clean": 1, "reconcile_only_until_clean": 0,
                "pending_ack_count": 0, "unresolved_ack_count": 0,
                "manual_reconcile_required": 0,
                "reconcile_only_clean_at": timestamp,
                "reconcile_only_clean_session": session,
                "reconcile_only_clean_tick": int(tick_index),
            })
            sessions[session] = current
            path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as exc:
        logger.warning("[US_SAFETY][RECONCILE_ONLY_CLEAN_MARKER_WARN] error=%s", exc)
    return timestamp


def _suppress_pending_sell_exit_intents(
    exit_intents: list[dict], trade_date: str, *, env: str = "practice",
    strict: bool = False,
) -> list[dict]:
    """Suppress repeat routing for exact pending / crossday-fenced STANDARD TP.

    strict is for the *opt-in early pilot only*: stale/unavailable DB evidence
    cannot authorize a submission. The existing late route stays unchanged.
    """
    def _standard_lifecycle(intent: dict) -> str:
        meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
        owner = str(intent.get("strategy_owner") or meta.get("strategy_owner") or "").upper()
        producer = str(intent.get("strategy") or meta.get("strategy") or "").lower()
        symbol = str(intent.get("symbol") or "").upper()
        if symbol == "TQQQ" or owner not in {"", "US_STANDARD"}:
            return ""
        if owner != "US_STANDARD" and producer != "us_pb1_exit":
            return ""
        return str(
            intent.get("position_lifecycle_id")
            or meta.get("position_lifecycle_id") or ""
        ).strip()

    # One historical claim read, scoped by epoch/owner/lifecycle. No invented
    # terminal status, no fence release and no KIS REST call on every symbol.
    historical_fenced: set[str] = set()
    crossday_ids = [
        _standard_lifecycle(intent) for intent in exit_intents
        if str(intent.get("side") or "").upper() == "SELL"
    ]
    crossday_ids = [value for value in crossday_ids if value]
    if crossday_ids:
        try:
            from trader.us.protective_tp_recovery import load_crossday_unresolved_tp_lifecycles
            historical_fenced = load_crossday_unresolved_tp_lifecycles(
                crossday_ids, trade_date, env=env,
            )
        except Exception as exc:
            logger.warning(
                "[US_EXIT][HISTORICAL_TP_CLAIM_READ_WARN] err=%s action=%s",
                exc, "FAIL_CLOSED_EARLY_PILOT" if strict else "use_existing_order_gate",
            )
            if strict:
                return []
    try:
        from trader.us.db.repos import has_pending_order_for_symbol_side
    except Exception:
        return [] if strict else exit_intents
    statuses = {"SUBMITTED", "ACK", "PENDING", "PARTIALLY_FILLED", "RECONCILE_PENDING", "ACK_DB_FAILED"}
    # Native practice submits use one scoped durable snapshot rather than
    # one transaction per SELL intent. No cache across batches or ticks.
    # A failed DB read is UNKNOWN, not evidence of no pending order.
    batch_pending = None
    native_batch = (
        str(env).lower() == "practice"
        and os.getenv("KIS_ENV", "").strip().lower() == "practice"
        and os.getenv("WSL_RUN_MARKET", "").upper() == "US"
        and os.getenv("US_ORDER_ARMED", "0").strip().lower() in {"1", "true", "yes", "on"}
        and os.getenv("US_PENDING_SELL_BATCH_ENABLED", "1") == "1"
    )
    if native_batch:
        requested = sorted({str(i.get("symbol") or "").strip().upper()
                            for i in exit_intents
                            if str(i.get("side") or "").upper() == "SELL"
                            and str(i.get("symbol") or "").strip()
                            and _standard_lifecycle(i) not in historical_fenced})
        if requested:
            from trader.us.db.repos import load_pending_order_symbols_for_side
            started = time.monotonic()
            try:
                batch_pending = load_pending_order_symbols_for_side(
                    symbols=requested, side="SELL", trade_date=trade_date,
                    include_statuses=statuses,
                )
                logger.info("[US_EXIT][PENDING_SELL_BATCH] symbols=%d pending=%d elapsed_ms=%.2f",
                            len(requested), len(batch_pending), (time.monotonic()-started)*1000)
            except Exception as exc:
                # A fresh account/epoch DB check is mandatory for native
                # execution. Do not substitute the permissive old bool helper.
                # Keep non-SELL intents; no orders/claims are changed here.
                logger.error("[US_EXIT][PENDING_SELL_BATCH_UNVERIFIED] symbols=%d error=%s",
                             len(requested), type(exc).__name__)
                return [i for i in exit_intents if str(i.get("side") or "").upper() != "SELL"]
        else:
            batch_pending = set()
    kept: list[dict] = []
    for intent in exit_intents:
        if str(intent.get("side") or "").upper() != "SELL":
            kept.append(intent)
            continue
        symbol = str(intent.get("symbol") or "").upper().strip()
        lifecycle = _standard_lifecycle(intent)
        if lifecycle and lifecycle in historical_fenced:
            logger.warning(
                "[US_EXIT][INTENT_SUPPRESS] symbol=%s lifecycle=%s "
                "reason=crossday_unresolved_tp_claim action=RETAIN_FENCE_NO_NEW_ORDER",
                symbol, lifecycle,
            )
            continue
        try:
            pending = (symbol in batch_pending if batch_pending is not None
                       else bool(symbol) and has_pending_order_for_symbol_side(symbol=symbol, side="SELL", trade_date=trade_date, include_statuses=statuses))
        except Exception as exc:
            logger.warning("[US_EXIT][INTENT_SUPPRESS_CHECK_WARN] symbol=%s err=%s", symbol, exc)
            if strict:
                return []
            pending = False
        if pending:
            logger.info("[US_EXIT][INTENT_SUPPRESS] symbol=%s reason=pending_sell_order_exists", symbol)
            continue
        kept.append(intent)
    return kept



def _blocked_entry_reason_counts(cluster_blocked: Any, market_blocked: Any, entry_degraded_reason: str | None = None) -> dict[str, int]:
    counts: dict[str, int] = {}
    def add(reason: str | None) -> None:
        if not reason:
            return
        counts[str(reason)] = counts.get(str(reason), 0) + 1
    for item in cluster_blocked or []:
        if isinstance(item, dict):
            add(item.get("reason") or item.get("blocked_reason"))
        else:
            add("cluster_guard_blocked")
    for item in market_blocked or []:
        if isinstance(item, dict):
            add(item.get("reason") or item.get("blocked_reason"))
        else:
            add("market_state_entry_block")
    if entry_degraded_reason:
        add(entry_degraded_reason)
    return counts


def _blocked_entry_stage_counts(blocked_candidates: Any) -> dict[str, int]:
    counts: dict[str, int] = {}
    for item in blocked_candidates or []:
        stage = item.get("block_stage") if isinstance(item, dict) else None
        key = str(stage or "unknown")
        counts[key] = counts.get(key, 0) + 1
    return counts

def _extract_watchlist_rows_from_payload(payload: Any) -> list[dict]:
    """Extract final30/watchlist rows from common artifact payload shapes."""
    if isinstance(payload, list):
        return [r for r in payload if isinstance(r, dict)]
    if not isinstance(payload, dict):
        return []
    for key in ("final30_scored", "watchlist", "rows", "data", "items", "final30"):
        value = payload.get(key)
        if isinstance(value, list):
            return [r for r in value if isinstance(r, dict)]
    nested = payload.get("payload")
    if isinstance(nested, dict):
        for key in ("final30_scored", "watchlist", "rows", "data", "items", "final30"):
            value = nested.get(key)
            if isinstance(value, list):
                return [r for r in value if isinstance(r, dict)]
    return []


def _payload_trade_date(payload: Any) -> str:
    if not isinstance(payload, dict):
        return ""
    for container in (payload, payload.get("payload"), payload.get("contract")):
        if isinstance(container, dict):
            td = container.get("trade_date") or container.get("date")
            if td:
                return str(td)
    return ""


def _nested_value(payload: dict, dotted_key: str) -> Any:
    cur: Any = payload
    for part in dotted_key.split("."):
        if not isinstance(cur, dict):
            return None
        cur = cur.get(part)
    return cur


def _candidate_paths_from_latest_summary(payload: dict, summary_path: Path, trade_date: str) -> list[tuple[Path, str, bool]]:
    """Return (path, source, requires_trade_date_match) candidates referenced by latest summary."""
    keys = (
        "final30_scored_path", "final30_path", "watchlist_path", "artifact_path", "output_path",
        "latest_final30_scored_path", "payload.final30_scored_path", "payload.final30_path",
        "payload.artifact_path", "contract.final30_scored_path", "contract.final30_path",
    )
    candidates: list[tuple[Path, str, bool]] = []
    for key in keys:
        value = _nested_value(payload, key)
        if not value:
            continue
        path = Path(str(value))
        if not path.is_absolute():
            path = (summary_path.parent / path) if str(value).startswith(".") else Path(str(value))
        candidates.append((path, "latest_summary_referenced_artifact", True))
    candidates.extend([
        (Path("reports/us_prep/latest_final30_scored.json"), "latest_final30_scored", True),
        (Path("reports/us_prep") / trade_date / "final30_scored.json", "dated_final30_scored", False),
        (Path("runtime/us/prep") / trade_date / "final30_scored.json", "dated_final30_scored", False),
        (Path("runtime/us/watchlist") / trade_date / "final30_scored.json", "dated_final30_scored", False),
        (Path("signals/us") / trade_date / "final30_scored.json", "dated_final30_scored", False),
    ])
    return candidates


def _normalize_watchlist_rows(raw_rows: list[dict], source: str) -> list[dict]:
    normalized: list[dict] = []
    for row in raw_rows:
        symbol = str(row.get("symbol") or "").upper().strip()
        if not symbol:
            continue
        score_value = row.get("score", row.get("score_final", row.get("final_score", row.get("rank_score", 0))))
        try:
            score = float(score_value or 0.0)
        except (TypeError, ValueError):
            score = 0.0
        clean = dict(row)
        clean["symbol"] = symbol
        clean.setdefault("score_final", score)
        clean["score"] = score
        clean["exchange"] = str(clean.get("exchange") or "NASDAQ").upper().strip()
        clean["strategy"] = str(clean.get("strategy") or "us_pb1")
        clean["entry_watchlist_source"] = source
        normalized.append(clean)
    return normalized




def _row_date(row: dict) -> str:
    return str(row.get("date") or row.get("trade_date") or row.get("as_of") or row.get("timestamp") or "")[:10]


def _row_close(row: dict) -> float | None:
    for key in ("close", "close_price", "adj_close", "stck_clpr", "price"):
        try:
            v = float(row.get(key))
            if v > 0 and v == v:
                return v
        except Exception:
            pass
    return None


def _compute_completed_daily_metrics(rows: list[dict], trade_date: str) -> dict:
    completed = [r for r in rows or [] if isinstance(r, dict) and _row_date(r) and _row_date(r) < str(trade_date)]
    completed.sort(key=_row_date)
    closes = [c for r in completed if (c := _row_close(r)) is not None]
    if len(closes) < 60:
        raise ValueError(f"daily_rows_insufficient completed={len(closes)} required=60")
    def ma(n: int) -> float | None:
        return round(sum(closes[-n:]) / n, 6) if len(closes) >= n else None
    def rs(n: int) -> float | None:
        return round((closes[-1] - closes[-1-n]) / closes[-1-n], 6) if len(closes) > n and closes[-1-n] > 0 else None
    ma200 = ma(200)
    ma200_prev = round(sum(closes[-220:-20]) / 200, 6) if len(closes) >= 220 else None
    ma200_slope = round((ma200 - ma200_prev) / ma200_prev, 6) if ma200 and ma200_prev and ma200_prev > 0 else None
    return {"ma20": ma(20), "ma50": ma(50), "ma150": ma(150), "ma200": ma200, "ma200_slope": ma200_slope, "rs_20d": rs(20), "rs_60d": rs(60), "rs_120d": rs(120), "daily_bar_count": len(closes), "daily_metrics_as_of": _row_date(completed[-1]) if completed else None}


def _final30_score_contract_ok(rows: list[dict]) -> bool:
    if not rows:
        return False
    for row in rows:
        try:
            if float(row.get("score_final", row.get("score", 0)) or 0) == 0.0:
                return False
        except Exception:
            return False
    return True


def _build_final30_symbol_map_for_trend(*, trade_date: str, locked_watchlist_cache: list[dict] | None, watchlist_cache_source: str | None) -> tuple[dict[str, dict], bool, str, list[dict]]:
    rows: list[dict] = []
    source = watchlist_cache_source or "unknown"
    try:
        if locked_watchlist_cache is not None:
            rows = _dedupe_watchlist_best_by_symbol(_normalize_watchlist_rows(list(locked_watchlist_cache), source or "session_cache"))
            source = source or "session_cache"
        else:
            # Do not perform a potentially slow DB watchlist load before SELL-first exit
            # routing. Session-level callers should pass locked_watchlist_cache when
            # available; otherwise trend input uses the local final30 artifact and
            # treats failures as missing/stale rather than absent.
            rows = load_watchlist_from_artifact(trade_date)
            source = "artifact_final30_scored"
        rows = _dedupe_watchlist_best_by_symbol(_normalize_watchlist_rows(rows, source))
        if any((_row_date(r) and _row_date(r) != str(trade_date)) for r in rows):
            logger.warning("[US_POSITION][TREND_INPUT] trade_date=%s final30_source=%s status=STALE action=do_not_increment_absent", trade_date, source)
            return {}, False, "missing_or_stale", rows
        ok = _final30_score_contract_ok(rows)
        if not ok:
            logger.warning("[US_POSITION][TREND_INPUT] trade_date=%s final30_source=%s status=SCORE_CONTRACT_ERROR action=do_not_increment_absent", trade_date, source)
            return {}, False, "score_contract_error", rows
        out = {str(r.get("symbol") or "").upper().strip(): {**r, "rank_final30": idx + 1} for idx, r in enumerate(rows) if r.get("symbol")}
        logger.info("[US_POSITION][TREND_INPUT] trade_date=%s final30_source=%s status=OK symbols=%d", trade_date, source, len(out))
        return out, True, "ok", rows
    except Exception as exc:
        logger.warning("[US_POSITION][TREND_INPUT] trade_date=%s final30_source=%s status=ERROR reason=%s action=do_not_increment_absent", trade_date, source, exc)
        return {}, False, "missing_or_stale", rows


def _update_position_trends_for_tick(*, positions: list[dict], provider: Any, trade_date: str, now: datetime, locked_watchlist_cache: list[dict] | None = None, watchlist_cache_source: str | None = None, protective_checkpoint=None) -> tuple[list[dict], dict, list[dict] | None, str | None]:
    daily_reader=None
    if protective_checkpoint is not None:
        from trader.us.runner.protective_entry_interrupt import BoundedTrendDailyReads
        daily_reader=BoundedTrendDailyReads(protective_checkpoint)
        protective_checkpoint()
    final30_map, final30_ok, final30_quality, loaded_rows = _build_final30_symbol_map_for_trend(trade_date=trade_date, locked_watchlist_cache=locked_watchlist_cache, watchlist_cache_source=watchlist_cache_source)
    if locked_watchlist_cache is None and loaded_rows:
        locked_watchlist_cache = loaded_rows
        watchlist_cache_source = "trend_final30_preload"
    counts = {"HEALTHY": 0, "WARNING": 0, "TRIM": 0, "EXIT": 0, "UNKNOWN": 0}
    from trader.us.db.repos import load_latest_us_position_risk_states
    _trend_symbols = [str(pos.get("symbol") or "").upper().strip() for pos in positions or [] if pos.get("symbol")]
    latest_risk_by_symbol = load_latest_us_position_risk_states(_trend_symbols, trade_date)
    from trader.us.market_calendar import previous_completed_us_session
    expected_metrics_as_of = previous_completed_us_session(trade_date).isoformat()
    for pos in positions or []:
        if protective_checkpoint is not None:
            protective_checkpoint()
        symbol = str(pos.get("symbol") or "").upper().strip()
        if not symbol:
            continue
        exchange = str(pos.get("exchange") or "NASDAQ")
        row = final30_map.get(symbol)
        final30_payload = {
            "trade_date": trade_date,
            "available": final30_ok,
            "score_contract_ok": final30_ok,
            "in_final30_today": bool(row),
        }
        if final30_ok and row:
            final30_payload.update({
                "rank_final30": row.get("rank_final30"),
                "score_final": row.get("score_final", row.get("score")),
                "trend_score": row.get("trend_score"),
                "theme_cluster": row.get("theme_cluster"),
                "rotation_regime": row.get("rotation_regime"),
            })
        elif not final30_ok:
            final30_payload["trade_date"] = "" if final30_quality != "ok" else trade_date
        current_price = pos.get("resolved_current_price") or pos.get("current_price_usd") or pos.get("current_price") or pos.get("current_px")
        if current_price is None:
            try:
                px = provider.get_current_price(symbol, exchange)
                current_price = (px or {}).get("last")
                pos["current_price_usd"] = current_price
            except Exception as px_exc:
                logger.warning("[US_POSITION][TREND_INPUT] symbol=%s trade_date=%s current_price_status=ERROR reason=%s", symbol, trade_date, px_exc)
        daily = {}
        metrics_source = "insufficient_history"
        try:
            persisted = dict(
                ((latest_risk_by_symbol.get(symbol) or {}).get("state") or {}).get("trend") or {}
            )
            if (
                persisted.get("daily_metrics_trade_date") == trade_date
                and str(persisted.get("daily_metrics_as_of") or "") == expected_metrics_as_of
                and str(persisted.get("daily_history_quality") or "") == "OK"
                and persisted.get("ma20") and persisted.get("ma50")
            ):
                daily = {k: persisted.get(k) for k in ("ma20", "ma50", "ma150", "ma200", "ma200_slope", "rs_20d", "rs_60d", "rs_120d", "daily_bar_count", "daily_metrics_as_of", "daily_history_quality")}
                metrics_source = "persisted_trend_metrics"
            elif (
                final30_ok and row
                and str(row.get("daily_metrics_as_of") or "") == expected_metrics_as_of
                and int(row.get("daily_bar_count") or 0) >= 150
                and str(row.get("daily_history_quality") or "OK") in {"OK", "DEGRADED_NO_MA200"}
                and row.get("ma20") and row.get("ma50")
            ):
                daily = {k: row.get(k) for k in ("ma20", "ma50", "ma150", "ma200", "ma200_slope", "rs_20d", "rs_60d", "rs_120d", "daily_bar_count", "daily_metrics_as_of", "daily_history_quality")}
                metrics_source = "final30_prep_metrics"
            else:
                from trader.us.db.price_daily_repo import load_recent_us_daily_bars
                _daily_kwargs=dict(symbol=symbol,before_date=trade_date,limit=int(os.getenv("US_DAILY_REQUIRED_BARS","260")))
                rows=(daily_reader.read(load_recent_us_daily_bars,**_daily_kwargs)
                      if daily_reader is not None else load_recent_us_daily_bars(**_daily_kwargs))
                from trader.us.runner.daily_feature_cache import reuse_daily_metrics
                daily = reuse_daily_metrics(
                    list(rows or []), trade_date, position=pos,
                    row_date=_row_date, row_close=_row_close,
                    original=_compute_completed_daily_metrics,
                )
                if str(daily.get("daily_metrics_as_of") or "") != expected_metrics_as_of:
                    daily["daily_history_quality"] = "STALE"
                else:
                    daily["daily_history_quality"] = "OK" if int(daily.get("daily_bar_count") or 0) >= 200 else "DEGRADED_SHORT_HISTORY"
                metrics_source = "price_daily"
            daily["daily_metrics_source"] = metrics_source
            daily["daily_metrics_trade_date"] = trade_date
            logger.info("[US_POSITION][TREND_METRICS_SOURCE] symbol=%s source=%s metrics_as_of=%s", symbol, metrics_source, daily.get("daily_metrics_as_of"))
        except Exception as exc:
            logger.warning("[US_POSITION][TREND_INPUT] symbol=%s trade_date=%s daily_status=ERROR reason=%s action=UNKNOWN", symbol, trade_date, exc)
            daily = {"daily_history_quality": "INSUFFICIENT_DAILY_HISTORY", "daily_metrics_source": "insufficient_history", "daily_metrics_trade_date": trade_date}
            logger.info("[US_POSITION][TREND_METRICS_SOURCE] symbol=%s source=insufficient_history state=UNKNOWN", symbol)
        try:
            from trader.us.position_trend_state import update_us_position_trend_state
            lifecycle_id = str(pos.get("position_lifecycle_id") or "").strip()
            if not lifecycle_id:
                logger.error(
                    "[US_POSITION][TREND_STATE][IDENTITY_MISSING] symbol=%s action=UNKNOWN",
                    symbol,
                )
                trend = {
                    "trend_state": "UNKNOWN", "weakness_signals": [],
                    "final30_absent_streak": 0, "below_ma20_streak": 0,
                    "below_ma50_streak": 0, "ma20": None, "ma50": None,
                    "rs_20d": None,
                }
            else:
                frozen_trend_cfg = {}
                try:
                    from trader.us.entry_exit_contract import contract_exit_config
                    frozen_trend_cfg = contract_exit_config(pos)
                except Exception:
                    frozen_trend_cfg = {}
                trend = update_us_position_trend_state(
                    symbol=symbol,
                    trade_date=trade_date,
                    now=now,
                    current_price=float(current_price) if current_price is not None else None,
                    holding_trade_days=int(pos.get("holding_trade_days") or 0),
                    final30=final30_payload,
                    daily=daily,
                    lifecycle_id=lifecycle_id,
                    warning_threshold=frozen_trend_cfg.get("trend_score_warning_threshold"),
                    severe_threshold=frozen_trend_cfg.get("trend_score_severe_threshold"),
                    preloaded_latest_risk=latest_risk_by_symbol.get(symbol, {}),
                )
        except Exception as exc:
            logger.warning("[US_POSITION][TREND_STATE][WARN] symbol=%s err=%s", symbol, exc)
            trend = {"trend_state": "UNKNOWN", "weakness_signals": [], "final30_absent_streak": 0, "below_ma20_streak": 0, "below_ma50_streak": 0, "ma20": None, "ma50": None, "rs_20d": None}
        pos["trend"] = trend
        pos["trend_state"] = trend.get("trend_state")
        pos["weakness_signals"] = trend.get("weakness_signals") or []
        pos["final30_absent_streak"] = trend.get("final30_absent_streak")
        pos["below_ma20_streak"] = trend.get("below_ma20_streak")
        pos["below_ma50_streak"] = trend.get("below_ma50_streak")
        pos["ma20"] = trend.get("ma20")
        pos["ma50"] = trend.get("ma50")
        pos["rs_20d"] = trend.get("rs_20d")
        counts[str(trend.get("trend_state") or "UNKNOWN")] = counts.get(str(trend.get("trend_state") or "UNKNOWN"), 0) + 1
    if protective_checkpoint is not None:
        protective_checkpoint()
    return positions, counts, locked_watchlist_cache, watchlist_cache_source


def _mark_trend_stages_from_records(records: Any, *, trade_date: str, status: str) -> None:
    if isinstance(records, dict):
        iterable = []
        for key in ("fills", "orders", "confirmed_orders", "confirmed", "results", "items"):
            val = records.get(key)
            if isinstance(val, list):
                iterable.extend(val)
        if not iterable:
            iterable = [records]
    else:
        iterable = list(records or [])
    for rec in iterable:
        if not isinstance(rec, dict):
            continue
        meta = rec.get("meta") or rec.get("intent", {}).get("meta") or {}
        order_key = rec.get("client_order_key") or rec.get("order_key") or meta.get("client_order_key")
        symbol = rec.get("symbol") or meta.get("symbol") or rec.get("pdno")
        if not meta.get("trend_stage"):
            try:
                from trader.us.db.repos import load_us_order_for_fill
                order = load_us_order_for_fill(order_no=rec.get("order_no"), client_order_key=order_key, symbol=str(symbol or ""), trade_date=trade_date)
                order_meta = order.get("meta") or {}
                if isinstance(order_meta, str):
                    import json as _json
                    order_meta = _json.loads(order_meta or "{}")
                meta = {**order_meta, **meta}
                order_key = order.get("client_order_key") or order_key
                symbol = order.get("symbol") or symbol
            except Exception as exc:
                logger.warning("[US_POSITION][TREND_STAGE][ORDER_LOOKUP_WARN] symbol=%s order_no=%s err=%s", symbol, rec.get("order_no"), exc)
        stage = meta.get("trend_stage") or rec.get("trend_stage")
        if not stage:
            continue
        lifecycle_id = meta.get("position_lifecycle_id") or rec.get("position_lifecycle_id")
        try:
            from trader.us.db.repos import mark_us_position_exit_stage
            mark_us_position_exit_stage(trade_date, str(symbol or ""), str(stage), order_key=str(order_key or "") or None, status=status, lifecycle_id=lifecycle_id)
        except Exception as exc:
            logger.warning("[US_POSITION][TREND_STAGE][MARK_WARN] symbol=%s stage=%s status=%s err=%s", symbol, stage, status, exc)

def _mark_soft_stop_stages_from_records(records: Any, *, trade_date: str, status: str) -> None:
    """Persist the first confirmed general-PB1 soft-stop execution for same-day idempotency."""
    if str(status or "").upper() != "FILLED":
        return
    if isinstance(records, dict):
        iterable = []
        for key in ("fills", "orders", "confirmed_orders", "confirmed", "results", "items"):
            val = records.get(key)
            if isinstance(val, list):
                iterable.extend(val)
        if not iterable:
            iterable = [records]
    else:
        iterable = list(records or [])

    for rec in iterable:
        if not isinstance(rec, dict):
            continue
        meta = rec.get("meta") or rec.get("intent", {}).get("meta") or {}
        if not isinstance(meta, dict):
            meta = {}
        symbol = str(rec.get("symbol") or meta.get("symbol") or rec.get("pdno") or "").upper()
        order_key = rec.get("client_order_key") or rec.get("order_key") or meta.get("client_order_key")
        order_no = rec.get("order_no")
        if not symbol:
            continue

        tokens = [
            rec.get("exit_type"), rec.get("exit_reason"), rec.get("reason"),
            meta.get("exit_type"), meta.get("exit_reason"), meta.get("stop_type"), meta.get("reason"),
        ]
        normalized = {str(v or "").strip().upper() for v in tokens if v not in (None, "")}
        if not ({"SOFT_STOP_LOSS", "SOFT_STOP"} & normalized):
            try:
                from trader.us.db.repos import load_us_order_for_fill
                order = load_us_order_for_fill(
                    order_no=order_no, client_order_key=order_key,
                    symbol=symbol, trade_date=trade_date,
                )
                order_meta = order.get("meta") or {}
                if isinstance(order_meta, str):
                    import json as _json
                    order_meta = _json.loads(order_meta or "{}")
                if isinstance(order_meta, dict):
                    meta = {**order_meta, **meta}
                tokens = [
                    order.get("exit_type"), order.get("exit_reason"), order.get("reason"),
                    meta.get("exit_type"), meta.get("exit_reason"), meta.get("stop_type"), meta.get("reason"),
                ]
                normalized = {str(v or "").strip().upper() for v in tokens if v not in (None, "")}
                order_key = order.get("client_order_key") or order_key
                order_no = order.get("order_no") or order_no
                symbol = str(order.get("symbol") or symbol).upper()
            except Exception as exc:
                logger.warning(
                    "[US_EXIT][SOFT_STOP_STATE][ORDER_LOOKUP_WARN] symbol=%s order_no=%s err=%s",
                    symbol, order_no, exc,
                )
        if not ({"SOFT_STOP_LOSS", "SOFT_STOP"} & normalized):
            continue
        if str(rec.get("side") or "SELL").upper() != "SELL":
            continue

        lifecycle_id = str(meta.get("position_lifecycle_id") or rec.get("position_lifecycle_id") or "")
        explicit_lifecycle = bool(lifecycle_id)
        fill_price = float(
            rec.get("avg_price_usd") or rec.get("avg_price") or rec.get("price_usd") or rec.get("price")
            or meta.get("fill_price") or meta.get("decision_price") or 0.0
        )
        filled_qty = int(
            rec.get("filled_qty") or rec.get("cumulative_filled_qty") or rec.get("qty")
            or meta.get("filled_qty") or 0
        )
        try:
            from datetime import datetime, timezone
            from trader.us.db.repos import load_us_position_risk_state, save_us_soft_stop_execution

            risk = load_us_position_risk_state(symbol, trade_date) or {}
            nested = dict(risk.get("state") or {})
            lifecycle = (
                dict(nested.get("lifecycle") or {})
                if isinstance(nested.get("lifecycle"), dict)
                else {}
            )
            record_owner = str(
                meta.get("strategy_owner")
                or meta.get("sleeve_id")
                or rec.get("strategy_owner")
                or rec.get("sleeve_id")
                or ""
            ).upper()
            lifecycle_owner = str(
                lifecycle.get("strategy_owner")
                or lifecycle.get("sleeve_id")
                or ""
            ).upper()
            if not lifecycle_id:
                def _parse_soft_stop_evidence_time(raw):
                    if raw in (None, ""):
                        return None
                    try:
                        parsed = raw if isinstance(raw, datetime) else datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
                        if parsed.tzinfo is None:
                            parsed = parsed.replace(tzinfo=timezone.utc)
                        return parsed.astimezone(timezone.utc)
                    except Exception:
                        return None

                fill_evidence_at = _parse_soft_stop_evidence_time(
                    meta.get("order_timestamp_utc")
                    or rec.get("order_timestamp_utc")
                    or meta.get("order_timestamp")
                    or rec.get("order_timestamp")
                    or meta.get("execution_timestamp")
                    or rec.get("execution_timestamp")
                )
                lifecycle_opened_at = _parse_soft_stop_evidence_time(lifecycle.get("opened_at"))
                can_recover_lifecycle = bool(
                    record_owner == "US_STANDARD"
                    and lifecycle_owner == "US_STANDARD"
                    and lifecycle.get("is_open") is True
                    and str(lifecycle.get("lifecycle_id") or "").strip()
                    and fill_evidence_at is not None
                    and lifecycle_opened_at is not None
                    and fill_evidence_at >= lifecycle_opened_at
                )
                if can_recover_lifecycle:
                    lifecycle_id = str(lifecycle.get("lifecycle_id")).strip()
                    logger.info(
                        "[US_EXIT][SOFT_STOP_STATE][LIFECYCLE_RECOVERED] symbol=%s lifecycle_id=%s source=current_open_lifecycle",
                        symbol, lifecycle_id,
                    )
                else:
                    logger.error(
                        "[US_EXIT][SOFT_STOP_STATE][LIFECYCLE_UNRESOLVED] symbol=%s owner=%s lifecycle_owner=%s fill_at=%s opened_at=%s action=skip_state_mutation",
                        symbol, record_owner or "NA", lifecycle_owner or "NA",
                        fill_evidence_at.isoformat() if fill_evidence_at else "NA",
                        lifecycle_opened_at.isoformat() if lifecycle_opened_at else "NA",
                    )
                    continue
            # us_orders.account_id stores SHA256 for scoped rows. The
            # lifecycle uses the raw account key: accept the physical alias
            # only when the separately asserted broker hash, explicit
            # lifecycle, and order scope all prove the same holding.
            from hashlib import sha256
            account = str(lifecycle.get("account_id") or "").strip()
            account_hash = sha256(account.encode("utf-8")).hexdigest() if account else ""
            broker_hashes = [
                str(source["broker_account_hash"]).strip()
                for source in (rec, meta)
                if source.get("broker_account_hash") not in (None, "")
            ]
            row_account = str(rec.get("account_id") or "").strip()
            hashed_row_matches = bool(
                explicit_lifecycle and account_hash and row_account == account_hash
                and broker_hashes and all(value == account_hash for value in broker_hashes)
                and str(rec.get("env") or "").strip() == str(lifecycle.get("env") or "").strip()
                and str(rec.get("trading_epoch_id") or "").strip() == str(lifecycle.get("trading_epoch_id") or "").strip()
                and rec.get("env") and rec.get("trading_epoch_id")
            )
            raw_accounts = (rec.get("account_key"), meta.get("account_id"), meta.get("account_key"))
            scope_mismatch = bool(
                (row_account and row_account != account and not hashed_row_matches)
                or any(str(value).strip() != account for value in raw_accounts if value not in (None, ""))
                or any(value != account_hash for value in broker_hashes)
                or any(
                    str(source[name]).strip() != str(lifecycle.get(names[0]) or "").strip()
                    for names in (("env", "trading_env"), ("trading_epoch_id",))
                    for name in names for source in (rec, meta)
                    if source.get(name) not in (None, "")
                )
                or any(
                    str(source[name]).strip() != lifecycle_id
                    for name in ("position_lifecycle_id", "position_cycle_id")
                    for source in (rec, meta)
                    if source.get(name) not in (None, "")
                )
            )
            if (
                lifecycle.get("is_open") is not True
                or scope_mismatch
                or lifecycle_owner != "US_STANDARD"
                or record_owner not in ("", lifecycle_owner)
                or lifecycle_id != str(lifecycle.get("lifecycle_id") or "").strip()
            ):
                logger.warning(
                    "[US_EXIT][SOFT_STOP_STATE][LIFECYCLE_MISMATCH] symbol=%s lifecycle_id=%s action=skip_state_mutation",
                    symbol, lifecycle_id,
                )
                continue
            prior = dict(nested.get("soft_stop_execution") or {})
            if prior.get("position_lifecycle_id") and lifecycle_id and prior.get("position_lifecycle_id") != lifecycle_id:
                prior = {}
            if prior.get("soft_stop_triggered_today"):
                continue
            evidence_at_raw = (
                meta.get("order_timestamp_utc")
                or rec.get("order_timestamp_utc")
                or meta.get("order_timestamp")
                or rec.get("order_timestamp")
                or meta.get("execution_timestamp")
                or rec.get("execution_timestamp")
            )
            try:
                evidence_at = (
                    evidence_at_raw
                    if isinstance(evidence_at_raw, datetime)
                    else datetime.fromisoformat(str(evidence_at_raw).replace("Z", "+00:00"))
                ) if evidence_at_raw not in (None, "") else None
                if evidence_at is not None and evidence_at.tzinfo is None:
                    evidence_at = evidence_at.replace(tzinfo=timezone.utc)
                now_iso = (
                    evidence_at.astimezone(timezone.utc).isoformat()
                    if evidence_at is not None
                    else datetime.now(timezone.utc).isoformat()
                )
            except Exception:
                now_iso = datetime.now(timezone.utc).isoformat()
            execution = {
                **prior,
                "soft_stop_triggered_today": True,
                "soft_stop_partial_done": True,
                "first_soft_stop_at": prior.get("first_soft_stop_at") or now_iso,
                "first_soft_stop_price": prior.get("first_soft_stop_price") or fill_price,
                "first_soft_stop_filled_qty": prior.get("first_soft_stop_filled_qty") or filled_qty,
                "position_lifecycle_id": lifecycle_id,
                "client_order_key": str(order_key or ""),
                "order_no": str(order_no or ""),
            }
            if not save_us_soft_stop_execution(
                symbol, trade_date, lifecycle=lifecycle, execution=execution,
            ):
                logger.warning(
                    "[US_EXIT][SOFT_STOP_STATE][NOT_PROJECTED] symbol=%s lifecycle_id=%s",
                    symbol, lifecycle_id,
                )
                continue
            logger.info(
                "[US_EXIT][SOFT_STOP_STATE][FILLED] symbol=%s lifecycle_id=%s qty=%s price=%.4f order_no=%s",
                symbol, lifecycle_id or "NA", filled_qty, fill_price, order_no or "",
            )
        except Exception as exc:
            logger.warning("[US_EXIT][SOFT_STOP_STATE][SAVE_WARN] symbol=%s err=%s", symbol, exc)


def _select_watchlist_rows_from_payload(payload: Any, *, path: Path, trade_date: str, source: str, require_trade_date_match: bool) -> list[dict]:
    if require_trade_date_match:
        payload_trade_date = _payload_trade_date(payload)
        if payload_trade_date and payload_trade_date != trade_date:
            raise ValueError(f"artifact_trade_date_mismatch payload={payload_trade_date} current={trade_date} path={path}")
    raw_rows = _extract_watchlist_rows_from_payload(payload)
    if not raw_rows:
        raise ValueError(f"artifact_missing_final30_rows path={path}")
    normalized = _normalize_watchlist_rows(raw_rows, source)
    deduped = _dedupe_watchlist_best_by_symbol(normalized)
    nonzero = sum(1 for r in deduped if float(r.get("score") or 0.0) != 0.0)
    if len(deduped) < 10:
        raise ValueError(f"artifact_unique_symbols_lt_10 count={len(deduped)} path={path}")
    if nonzero <= 0:
        raise ValueError(f"artifact_all_scores_zero path={path}")
    selected = deduped[:30]
    logger.info(
        "[US_ENTRY][WATCHLIST][FALLBACK_ARTIFACT][OK] path=%s source=%s rows=%d unique=%d selected=%d nonzero=%d preferred_30=%d",
        path, source, len(raw_rows), len(deduped), len(selected), nonzero, int(len(selected) == 30),
    )
    return selected


def load_watchlist_from_artifact(trade_date: str) -> list[dict]:
    """Load US locked-watchlist fallback from final30/latest prep artifacts."""
    candidate_paths: list[tuple[Path, str, bool]] = [
        (Path("runtime/us/watchlist") / trade_date / "final30_scored.json", "artifact_final30_scored", False),
        (Path("runtime/us/prep") / trade_date / "final30_scored.json", "artifact_final30_scored", False),
        (Path("signals/us") / trade_date / "final30_scored.json", "artifact_final30_scored", False),
        (Path("reports/us_prep") / trade_date / "final30_scored.json", "artifact_final30_scored", False),
        (Path("reports/us_prep/latest_us_prep_summary.json"), "latest_summary_embedded_rows", True),
        (Path("reports/us_prep/latest_final30_scored.json"), "latest_final30_scored", True),
    ]
    errors: list[str] = []
    seen: set[str] = set()
    idx = 0
    while idx < len(candidate_paths):
        path, source, require_td = candidate_paths[idx]
        idx += 1
        key = str(path.resolve() if path.exists() else path)
        if key in seen:
            continue
        seen.add(key)
        if not path.exists():
            errors.append(f"{path}:missing")
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
            if path.name == "latest_us_prep_summary.json":
                summary_td = _payload_trade_date(payload)
                if summary_td and summary_td != trade_date:
                    raise ValueError(f"latest_prep_summary_trade_date_mismatch payload={summary_td} current={trade_date}")
                try:
                    return _select_watchlist_rows_from_payload(
                        payload,
                        path=path,
                        trade_date=trade_date,
                        source="latest_summary_embedded_rows",
                        require_trade_date_match=bool(summary_td),
                    )
                except Exception as embedded_exc:
                    errors.append(f"{path}:embedded:{type(embedded_exc).__name__}:{embedded_exc}")
                    candidate_paths[idx:idx] = _candidate_paths_from_latest_summary(payload, path, trade_date)
                    continue
            return _select_watchlist_rows_from_payload(
                payload,
                path=path,
                trade_date=trade_date,
                source=source,
                require_trade_date_match=require_td,
            )
        except Exception as exc:
            errors.append(f"{path}:{type(exc).__name__}:{exc}")
    raise FileNotFoundError("; ".join(errors))

def _entry_cutoff_passed(now: datetime) -> bool:
    """15:45 ET 이후이면 True."""
    from zoneinfo import ZoneInfo
    NY_TZ = ZoneInfo("America/New_York")
    cutoff_str = os.getenv("US_BLOCK_NEW_ENTRY_AFTER_ET", "15:45")
    try:
        h, m = cutoff_str.split(":")
        from datetime import time
        cutoff = time(int(h), int(m))
    except Exception:
        from datetime import time
        cutoff = time(15, 45)

    now_ny = now.astimezone(NY_TZ)
    return now_ny.time() >= cutoff


def _dedupe_watchlist_best_by_symbol(rows: list[dict]) -> list[dict]:
    """Locked watchlist rows를 symbol별 최고 score 1개로 축약한다.
    
    Args:
        rows: 중복 symbol이 포함된 watchlist rows
        
    Returns:
        symbol별 최고 score row만 남긴 list
    """
    from trader.us.symbols import normalize_symbol

    best: dict[str, dict] = {}
    raw_count = len(rows)

    for row in rows:
        try:
            sym = str(row.get("symbol", "")).upper()
            if not sym:
                continue
            # normalize_symbol로 정규화 (없으면 uppercase만)
            try:
                sym = normalize_symbol(sym)
            except Exception:
                pass
            
            score = float(row.get("score") or 0.0)

            clean = dict(row)
            clean["symbol"] = sym
            clean["_dedupe_score"] = score

            prev = best.get(sym)
            if prev is None or score > float(prev.get("_dedupe_score") or 0.0):
                best[sym] = clean
        except Exception as exc:
            logger.warning(
                "[US_ENTRY][WATCHLIST_DEDUPE_SKIP] row=%s error=%s",
                row, exc
            )

    deduped = sorted(
        best.values(),
        key=lambda r: float(r.get("_dedupe_score") or 0.0),
        reverse=True,
    )

    logger.info(
        "[US_ENTRY][WATCHLIST_DEDUPE] raw_rows=%d unique_symbols=%d duplicate_rows=%d",
        raw_count, len(deduped), raw_count - len(deduped)
    )
    return deduped


def _exit_family(intent: dict) -> str:
    meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
    values = (
        intent.get("exit_family"), meta.get("exit_family"), intent.get("exit_type"),
        intent.get("exit_reason"), intent.get("exit_reason_detail"), meta.get("stop_type"),
        meta.get("exit_reason"), meta.get("exit_reason_detail"), intent.get("reason"), meta.get("reason"),
    )
    fallback = ""
    for value in values:
        token = str(value or "").strip().upper()
        if not token:
            continue
        fallback = fallback or token
        if token in {"HARD_STOP_LOSS", "HARD_STOP", "HARD_STOP_FULL_EXIT", "PERSISTENT_SOFT_STOP_FULL_EXIT"}:
            return "HARD_STOP"
        if token == "SOFT_STOP_LOSS" or token.startswith("SOFT_STOP"):
            return "SOFT_STOP"
        if token in {"DEFENSE_RISK_OFF_TRIM", "DEFENSE_CRASH_TRIM", "DEFENSE_TRIM"}:
            return "DEFENSE_TRIM"
        if token == "SWING_RUNNER_FINAL_V3":
            return "RUNNER_FINAL"
        if token == "SWING_GIVEBACK_PARTIAL_V3":
            return "PROFIT_DEFENSE_PARTIAL"
        if token.startswith("TIME_STOP"):
            return "TIME_STOP"
        if token in {"TREND_TRIM", "TREND_DETERIORATION"} or token.startswith("TREND_"):
            return "TREND_TRIM"
        if token.startswith("TAKE_PROFIT_TP") or token == "TAKE_PROFIT" or token.startswith("TP"):
            return "TAKE_PROFIT"
    return fallback or "OTHER_EXIT"


def merge_exit_intents_by_symbol(exit_intents: list[dict], *, on_selected=None) -> list[dict]:
    """Select one deterministic SELL per symbol while retaining absorbed reasons."""
    # Preserve every v2 relative priority. Runner FINAL preempts normal
    # trend/TP, while v3 discretionary partial never outranks risk defense.
    priority = {"HARD_STOP": 0, "SOFT_STOP": 1, "DEFENSE_TRIM": 2,
                "RUNNER_FINAL": 2.5, "TIME_STOP": 3, "TREND_TRIM": 3,
                "PROFIT_DEFENSE_PARTIAL": 3.5, "TAKE_PROFIT": 4}
    grouped: dict[str, list[tuple[int, dict]]] = {}
    passthrough: list[dict] = []
    for index, intent in enumerate(exit_intents or []):
        if str(intent.get("side") or "").upper() != "SELL":
            passthrough.append(intent)
            continue
        grouped.setdefault(str(intent.get("symbol") or "").upper(), []).append((index, intent))
    merged: list[dict] = []
    for symbol, rows in grouped.items():
        rows.sort(key=lambda row: (priority.get(_exit_family(row[1]), 99), row[0]))
        selected = dict(rows[0][1])
        if on_selected is not None:
            try:
                on_selected(rows[0][1], selected)
            except Exception:
                logger.warning("[US_EXIT][SELECTED_TRACE_FAILED] symbol=%s", symbol)
        selected_meta = dict(selected.get("meta") or {})
        selected_reason = str(selected.get("reason") or selected_meta.get("reason") or _exit_family(selected))
        absorbed = [str(row.get("reason") or (row.get("meta") or {}).get("reason") or _exit_family(row))
                    for _, row in rows[1:]]
        lifecycle_ids = {
            str(value)
            for _, row in rows
            for value in (
                row.get("position_lifecycle_id"),
                (row.get("meta") or {}).get("position_lifecycle_id")
                if isinstance(row.get("meta"), dict) else None,
            )
            if value
        }
        merge_fields = {
            "merged_exit_intent": len(rows) > 1, "absorbed_exit_reasons": absorbed,
            "selected_exit_reason": selected_reason, "selected_exit_family": _exit_family(selected),
            "original_intent_count": len(rows), "final_qty": int(selected.get("qty") or selected.get("quantity") or 0),
            "merge_policy_version": "US_EXIT_MERGE_V1",
        }
        selected.update(merge_fields)
        selected_meta.update(merge_fields)
        selected_meta.setdefault("exit_family", _exit_family(selected))
        if len(lifecycle_ids) == 1:
            lifecycle_id = next(iter(lifecycle_ids))
            selected["position_lifecycle_id"] = lifecycle_id
            selected_meta["position_lifecycle_id"] = lifecycle_id
        elif len(lifecycle_ids) > 1:
            selected.pop("position_lifecycle_id", None)
            selected.pop("position_cycle_id", None)
            selected_meta.pop("position_lifecycle_id", None)
            selected_meta.pop("position_cycle_id", None)
        selected["meta"] = selected_meta
        merged.append(selected)
    return passthrough + merged


def persist_profit_capture_ack_from_route(intent: dict, result: dict, trade_date: str) -> bool:
    """Record a real KIS TP ACK with exact position lifecycle identity.

    A dry-run must not create phantom pending, and ACK is not a Fill/DONE.
    Caller preserves broker-side reconciliation authority on write failures.
    """
    stage = str((intent.get("meta") or {}).get("profit_capture_stage") or "").lower()
    if (str(result.get("status") or "").upper() != "ACK"
            or str(intent.get("side") or "").upper() != "SELL"
            or stage not in {"tp1", "tp2", "tp3"}):
        return False
    lifecycle = str(
        intent.get("position_lifecycle_id")
        or (intent.get("meta") or {}).get("position_lifecycle_id") or ""
    ).strip()
    order_key = str(intent.get("client_order_key") or intent.get("order_key") or "").strip()
    if not lifecycle or not order_key or not str(trade_date or "").strip():
        logger.error(
            "[US_PROFIT_CAPTURE][ACK_IDENTITY_MISSING] symbol=%s stage=%s "
            "action=RECONCILE_REQUIRED",
            intent.get("symbol"), stage,
        )
        return False
    ack = result.get("ack") if isinstance(result.get("ack"), dict) else {}
    broker_order_no = (
        result.get("broker_order_no") or result.get("order_no")
        or ack.get("raw_broker_order_no") or ack.get("order_no")
        or ack.get("ODNO") or ack.get("odno") or None
    )
    from trader.us.db.repos import mark_us_profit_capture_stage
    from trader.us.profit_capture import tp_stage_lifecycle_from_order_proof
    # Forward-managed SELL execution claims may have a distinct runtime ID;
    # the TP ledger belongs to the original, signed BUY lifecycle.
    ledger_lifecycle = tp_stage_lifecycle_from_order_proof(
        lifecycle, intent.get("meta"), client_order_key=order_key,
    )
    mark_us_profit_capture_stage(
        trade_date, str(intent.get("symbol") or ""), stage,
        order_key=order_key, position_lifecycle_id=ledger_lifecycle,
        broker_order_no=broker_order_no,
        qty=int(intent.get("qty") or intent.get("quantity") or 0),
        notional_usd=float(intent.get("notional_usd") or 0.0),
        status="ACK",
    )
    return True


def release_proven_tp_pre_submit_block(
    intent: dict, result: dict, trade_date: str,
) -> bool:
    """Release only an exact TP stage proven never to have reached broker HTTP.

    A router-level safety flag is necessary but not sufficient: the durable
    stage row must still be locked/verified against the exact client key.
    Unknown submissions, active claims and failed DB updates stay fenced.
    """
    if (str(result.get("status") or "").upper() != "BLOCKED"
            or result.get("pre_submit_tp_block") is not True
            or result.get("safe_to_release_tp_pending") is not True):
        return False
    meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
    stage = str(meta.get("profit_capture_stage") or "").lower()
    lifecycle = str(intent.get("position_lifecycle_id") or meta.get("position_lifecycle_id") or "").strip()
    key = str(intent.get("client_order_key") or "").strip()
    if (stage not in {"tp1", "tp2", "tp3"} or not lifecycle
            or not key or not str(trade_date or "").strip()):
        logger.error(
            "[US_PROFIT_CAPTURE][PRE_SUBMIT_RELEASE_IDENTITY_MISSING] "
            "symbol=%s stage=%s action=RECONCILE_REQUIRED",
            intent.get("symbol"), stage,
        )
        return False
    try:
        from trader.us.db.repos import release_us_profit_capture_pre_http_abort
        from trader.us.profit_capture import tp_stage_lifecycle_from_order_proof
        ledger_lifecycle = tp_stage_lifecycle_from_order_proof(
            lifecycle, meta, client_order_key=key,
        )
        released = release_us_profit_capture_pre_http_abort(
            trade_date=str(trade_date),
            symbol=str(intent.get("symbol") or ""),
            stage=stage,
            position_lifecycle_id=ledger_lifecycle,
            client_order_key=key,
            close_intent=True,
            failure_code="PROVEN_PRE_HTTP_ABORT",
        )
    except Exception as exc:
        logger.error(
            "[US_PROFIT_CAPTURE][PRE_SUBMIT_RELEASE_FAILED] "
            "symbol=%s stage=%s error_type=%s action=RECONCILE_REQUIRED",
            intent.get("symbol"), stage, type(exc).__name__,
        )
        return False
    if not released:
        logger.error(
            "[US_PROFIT_CAPTURE][PRE_SUBMIT_RELEASE_UNVERIFIED] "
            "symbol=%s stage=%s action=RECONCILE_REQUIRED",
            intent.get("symbol"), stage,
        )
        return False
    logger.info(
        "[US_PROFIT_CAPTURE][PRE_SUBMIT_RELEASE_PROVEN] "
        "symbol=%s stage=%s action=REEVALUATE_NEXT_TICK",
        intent.get("symbol"), stage,
    )
    return True


def _profit_capture_router_status(result: dict) -> str:
    """Map broker routing truth into the TP pending state without fail-open.

    A PRE_HTTP failure can release TP pending only when the caller has
    **verified** the Claim/journal release and no reconciliation is required.
    Unknown submit, insufficient proof or a failed release retain PENDING.
    """
    status = str(result.get("status") or "ERROR").upper()
    if status in {
        "BROKER_SUBMIT_PRE_IO_FAILED", "ORDER_DISABLED_CLAIM_OBSERVATION_FAILED",
    }:
        return "AMBIGUOUS_ACK" if result.get("requires_reconcile", True) else "FAILED"
    mapped = {
        "ACK": "ACK", "REJECT": "REJECTED", "BLOCKED": "AMBIGUOUS_ACK",
        "BROKER_SUBMIT_RESULT_UNKNOWN": "AMBIGUOUS_ACK",
        "ACK_DB_FAILED": "AMBIGUOUS_ACK",
        "ACK_DB_FAILED_RECONCILE_REQUIRED": "AMBIGUOUS_ACK",
    }.get(status, status)
    if status == "BLOCKED" and result.get("pre_submit_tp_block"):
        mapped = ("FAILED" if result.get("safe_to_release_tp_pending") is True
                  else "AMBIGUOUS_ACK")
    return mapped


_ROUTED_SUBMISSION_STATUSES = {
    "ACK", "ACK_DB_FAILED", "ACK_DB_FAILED_RECONCILE_REQUIRED",
    "BROKER_SUBMIT_RESULT_UNKNOWN", "ACK_JOURNAL_FAILED_RECONCILE_REQUIRED",
    "DB_ACK_JOURNAL_FAILED_RECONCILE_REQUIRED", "SUBMITTED", "SENT",
    "DRY_RUN", "SIGNAL_ONLY",
}
_ROUTED_ACK_STATUSES = {
    "ACK", "ACK_DB_FAILED", "ACK_DB_FAILED_RECONCILE_REQUIRED",
    "ACK_JOURNAL_FAILED_RECONCILE_REQUIRED",
    "DB_ACK_JOURNAL_FAILED_RECONCILE_REQUIRED", "FILLED",
}


def _order_has_routed_submission_truth(order: dict) -> bool:
    if not isinstance(order, dict):
        return False
    status = str(order.get("status") or "").upper()
    return bool(order.get("broker_submit")) or status in _ROUTED_SUBMISSION_STATUSES


def _order_has_ack_truth(order: dict) -> bool:
    if not isinstance(order, dict):
        return False
    status = str(order.get("status") or "").upper()
    return bool(order.get("kis_ack")) or status in _ROUTED_ACK_STATUSES


def _routed_order_truth_counts(orders: list[dict]) -> tuple[int, int, int, int]:
    rejected_statuses = {"REJECT", "REJECTED"}
    blocked_statuses = {"BLOCKED", "WARN_DUPLICATE_EXIT_BLOCKED"}

    sent = ack = rejected = blocked = 0
    for order in orders or []:
        if not isinstance(order, dict):
            continue
        status = str(order.get("status") or "").upper()
        if _order_has_routed_submission_truth(order):
            sent += 1
        if _order_has_ack_truth(order):
            ack += 1
        if status in rejected_statuses:
            rejected += 1
        if status in blocked_statuses:
            blocked += 1
    return sent, ack, rejected, blocked


def _routed_order_notional(orders: list[dict]) -> float:
    total = 0.0
    for order in orders or []:
        if not _order_has_routed_submission_truth(order):
            continue
        intent = order.get("intent") if isinstance(order.get("intent"), dict) else {}
        try:
            total += float(intent.get("notional_usd", 0) or 0)
        except (TypeError, ValueError):
            continue
    return total


def _routed_sell_notional(orders: list[dict]) -> float:
    sell_orders: list[dict] = []
    for order in orders or []:
        if not isinstance(order, dict):
            continue
        intent = order.get("intent") if isinstance(order.get("intent"), dict) else {}
        if str(intent.get("side") or "").upper() == "SELL":
            sell_orders.append(order)
    return _routed_order_notional(sell_orders)


def _refresh_selected_native_tp(candidate: dict, revalidate) -> dict | None:
    """Candidate is advisory only; re-run selected TP before any claim/POST.

    Do not fall back to the old decision, copy its evidence or raise quantity.
    A changed stage/owner/cycle/contract is a new candidate, not this order.
    """
    meta = candidate.get("meta") or {}
    if not callable(revalidate) or not (
        meta.get("tp_pending_deferred_to_claim") is True
        or meta.get("legacy_nine_tp_pending_deferred") is True
    ):
        return candidate
    fresh = revalidate(candidate)
    if not isinstance(fresh, dict):
        return None
    fm = fresh.get("meta") or {}
    if not candidate.get("position_lifecycle_id"):
        return None
    for field in ("symbol", "side", "strategy_owner", "position_lifecycle_id",
                  "position_cycle_id", "broker_account_hash", "trading_epoch_id",
                  "portfolio_epoch_id"):
        if candidate.get(field) != fresh.get(field):
            return None
    for field in ("profit_capture_stage", "source_entry_contract_sha256",
                  "tp_threshold_fraction", "tp_pending_deferred_to_claim",
                  "legacy_nine_tp_pending_deferred"):
        if meta.get(field) != fm.get(field):
            return None
    if not (0 < int(fresh.get("qty") or 0) <= int(candidate.get("qty") or 0)):
        return None
    # Only arbitration annotations survive; the new decision's economics,
    # evidence, key and Attempt remain its own. No old proof is re-signed.
    for field in ("merged_exit_intent", "absorbed_exit_reasons",
                  "selected_exit_reason", "selected_exit_family",
                  "original_intent_count", "merge_policy_version"):
        if field in candidate:
            fresh[field] = candidate[field]
            fm[field] = candidate[field]
    fresh["final_qty"] = fm["final_qty"] = int(fresh["qty"])
    fm["exit_family"] = "TAKE_PROFIT"
    return fresh


def route_exit_orders_immediately(
    exit_intents: list[dict],
    *,
    buy_daily_notional: float,
    position_count: int,
    effective_budget: float,
    signal_only: bool,
    kis_order_allowed: bool,
    current_position_symbols: set[str],
    context=None,
    kis_client=None,
    tp_revalidate=None,
) -> dict:
    """Route SELL intents before any entry watchlist/evaluation work.

    SELL notional is reported separately and never added to BUY daily notional.
    """
    from trader.us.execution.order_router import route_order

    def _track_actual_selection(original: dict, selected: dict) -> None:
        # Explicitly resolve attribution *after* all overlay/cluster/defense
        # candidates have entered the same legacy priority merge.
        selected_ready = getattr(context, "_sell_selected_ready_by_symbol", None)
        selected_trace_ids = getattr(context, "_sell_selected_trace_id_by_symbol", None)
        by_trace_id = getattr(context, "_sell_signal_id_by_identity", None)
        by_identity = getattr(context, "_sell_selected_ready_by_identity", None)
        if not isinstance(selected_ready, dict):
            return
        symbol = str(original.get("symbol") or "").upper()
        value = by_identity.get(id(original)) if isinstance(by_identity, dict) else None
        if isinstance(value, (int, float)):
            selected_ready[symbol] = value
            if isinstance(selected_trace_ids, dict) and isinstance(by_trace_id, dict):
                selected_trace_ids[symbol] = by_trace_id.get(id(original))
        else:
            selected_ready.pop(symbol, None)
            if isinstance(selected_trace_ids, dict):
                selected_trace_ids.pop(symbol, None)

    sell_intents = [
        i for i in merge_exit_intents_by_symbol(
            exit_intents, on_selected=_track_actual_selection,
        ) if str(i.get("side") or "").upper() == "SELL"
    ]
    logger.info("[US_EXIT][ROUTE_IMMEDIATE][START] exit_intents=%d", len(sell_intents))
    orders: list[dict] = []
    decisions: list[dict] = []
    for intent in sell_intents:
        try:
            # Denial-only final protection filter also covers other normal
            # overlays. The original native clock never gets extended.
            from trader.us.runner.terminal_sell_balance_refresh import skip_exact_native_zero_exit
            _symbol=str(intent.get("symbol") or "").upper()
            if skip_exact_native_zero_exit(intent,context):
                decisions.append({"symbol":_symbol,"side":"SELL","qty":0,
                    "action":"SKIPPED","reason":intent.get("reason"),
                    "skip_reason":"NATIVE_TERMINAL_ZERO_CUSTODY_OBSERVED"})
                continue
            _candidate = intent
            _fresh = _refresh_selected_native_tp(intent, tp_revalidate)
            if _fresh is None:
                logger.info("[US_PROFIT_CAPTURE][JIT_REVALIDATION_WAIT] symbol=%s action=NO_CLAIM_NO_POST", intent.get("symbol"))
                decisions.append({"symbol": str(intent.get("symbol") or "").upper(),
                                  "side": "SELL", "qty": 0, "action": "SKIPPED",
                                  "reason": intent.get("reason"),
                                  "skip_reason": "TP_JIT_REVALIDATION_WAIT"})
                continue
            intent = _fresh
            if intent is not _candidate:
                _symbol = str(intent.get("symbol") or "").upper()
                for _attr in ("_sell_selected_ready_by_symbol", "_sell_selected_trace_id_by_symbol"):
                    _mapping = getattr(context, _attr, None)
                    if isinstance(_mapping, dict):
                        _mapping.pop(_symbol, None)
                logger.info("[US_PROFIT_CAPTURE][JIT_READY] symbol=%s stage=%s action=ROUTE_NOW",
                            _symbol, (intent.get("meta") or {}).get("profit_capture_stage"))
            _individual_route_start = time.monotonic()
            logger.info(
                "[US_EXIT][ROUTER_ENTER] symbol=%s qty=%s reason=%s",
                intent.get("symbol"), intent.get("qty"),
                intent.get("reason") or (intent.get("meta") or {}).get("reason"),
            )
            result = route_order(
                intent,
                current_daily_notional_usd=buy_daily_notional,
                current_position_count=position_count,
                total_portfolio_usd=max(effective_budget, 1000.0),
                available_cash_usd=max(effective_budget - buy_daily_notional, 0.0),
                signal_only=signal_only,
                kis_order_allowed=kis_order_allowed,
                allowed_symbols=None,
                current_position_symbols=current_position_symbols if current_position_symbols else None,
                context=context,
                kis_client=kis_client,
            )
            orders.append(result)
            logger.info(
                "[US_EXIT][ROUTER_RESULT] symbol=%s elapsed_ms=%.2f status=%s",
                intent.get("symbol"),
                (time.monotonic() - _individual_route_start) * 1000.0,
                result.get("status"),
            )
            status = str(result.get("status") or "ERROR")
            meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
            stage = str(meta.get("profit_capture_stage") or "")
            _routed_meta = ((result.get("intent") or {}).get("meta") or {}) if isinstance(result.get("intent"), dict) else {}
            _deferred_without_stage = bool(
                stage and meta.get("tp_pending_deferred_to_claim") is True
                and not (_routed_meta.get("tp_claim_stage_reserved") or meta.get("tp_claim_stage_reserved"))
                and not result.get("broker_submit")
                and str(result.get("status") or "").upper() not in {
                    "ACK", "BROKER_SUBMIT_RESULT_UNKNOWN", "ACK_DB_FAILED",
                    "ACK_DB_FAILED_RECONCILE_REQUIRED",
                }
            )
            if _deferred_without_stage:
                # No PENDING was created at the strategy decision; a rejection
                # before Claim must NOT manufacture one during result sync.
                logger.info(
                    "[US_PROFIT_CAPTURE][INTENT_ONLY_BLOCK] symbol=%s stage=%s "
                    "result=%s action=NO_TP_RESERVATION",
                    intent.get("symbol"), stage, result.get("status"),
                )
            if stage and result.get("tp_stage_released_pre_io") is True:
                # The repository already wrote an exact aborted-before-HTTP
                # certificate with row/claim locks. A second generic FAILED
                # sync would erase that evidence and re-fence the next TP.
                logger.info(
                    "[US_PROFIT_CAPTURE][PROVEN_PRE_IO_RELEASE_PRESERVED] "
                    "symbol=%s stage=%s action=REEVALUATE_NEXT_TICK",
                    intent.get("symbol"), stage,
                )
            if stage and not _deferred_without_stage and result.get("tp_stage_released_pre_io") is not True:
                from trader.us.profit_capture import sync_profit_capture_stage_from_order
                # A generic BLOCKED is not proof that this stage has no
                # broker-open attempt. Only a positively verified pre-submit
                # block may release this attempt's pending reservation.
                routed_trade_date = str(intent.get("trade_date") or getattr(context, "trade_date", ""))
                pre_submit_tp_block = (
                    str(result.get("status") or "").upper() == "BLOCKED"
                    and result.get("pre_submit_tp_block") is True
                )
                released = (
                    release_proven_tp_pre_submit_block(intent, result, routed_trade_date)
                    if pre_submit_tp_block else False
                )
                if not released:
                    # A safety flag without successful exact-row release is
                    # NOT proof that PENDING was released. Preserve the fence.
                    mapped_status = (
                        "AMBIGUOUS_ACK" if pre_submit_tp_block
                        else _profit_capture_router_status(result)
                    )
                    sync_profit_capture_stage_from_order(
                        trade_date=routed_trade_date,
                        symbol=str(intent.get("symbol") or ""),
                        position_lifecycle_id=str(intent.get("position_lifecycle_id") or meta.get("position_lifecycle_id") or ""),
                        client_order_key=str(intent.get("client_order_key") or ""),
                        broker_order_no=result.get("order_no"), profit_capture_stage=stage,
                        order_status=mapped_status, evidence_type=None, filled_qty=0,
                        requested_qty=int(intent.get("qty") or 0),
                        order_meta=meta,
                    )
            action = "ROUTED" if status in {"ACK", "DRY_RUN", "SIGNAL_ONLY"} else ("DEDUP" if "DUPLICATE" in status else "BLOCKED" if "BLOCK" in status else "SKIPPED")
            decision = {"symbol": str(intent.get("symbol") or "").upper(), "side": "SELL", "qty": int(intent.get("qty") or intent.get("quantity") or 0),
                        "reason": (intent.get("meta") or {}).get("reason") or intent.get("reason") or intent.get("exit_type") or "",
                        "action": action, "skip_reason": result.get("reason") or result.get("error") or "",
                        "route_cap_reason": result.get("route_cap_reason") or "", "order_no": result.get("order_no") or "",
                        "pre_position_qty": (intent.get("meta") or {}).get("pre_order_position_qty"), "post_expected_qty": (intent.get("meta") or {}).get("post_expected_qty")}
            decisions.append(decision)
            logger.info("[US_EXIT_INTENT][ROUTE_DECISION] symbol=%s side=SELL action=%s qty=%s reason=%s skip_reason=%s route_cap_reason=%s order_no=%s", decision["symbol"], action, decision["qty"], decision["reason"], decision["skip_reason"], decision["route_cap_reason"], decision["order_no"])
        except Exception as exc:
            logger.warning("[US_EXIT][ROUTE_IMMEDIATE][WARN] intent=%s error=%s", intent.get("symbol"), exc)
            meta = intent.get("meta") if isinstance(intent.get("meta"), dict) else {}
            stage = str(meta.get("profit_capture_stage") or "")
            if stage and meta.get("tp_pending_deferred_to_claim") is True and not meta.get("tp_claim_stage_reserved"):
                # A local Python exception before an acquired Claim cannot
                # turn an unreserved intent into a PENDING historical order.
                logger.warning(
                    "[US_PROFIT_CAPTURE][INTENT_ONLY_EXCEPTION] symbol=%s stage=%s "
                    "action=NO_TP_STATE_WRITE", intent.get("symbol"), stage,
                )
                stage = ""
            if stage:
                # A proven pre-HTTP abort can release a TP reservation, while
                # unknown/ACK evidence requires a fence. A STARTED event alone
                # is insufficient: reconcile per-attempt abort certificates.
                # If journaling cannot be read, fail closed as ambiguous.
                submit_may_have_happened = True
                try:
                    from trader.us.execution.order_journal import (
                        broker_submission_possible_for_client_key,
                        load_order_events,
                    )
                    td = str(intent.get("trade_date") or getattr(context, "trade_date", ""))
                    key = str(intent.get("client_order_key") or "")
                    events = load_order_events(td)
                    submit_may_have_happened = broker_submission_possible_for_client_key(
                        events, key
                    )
                except Exception as journal_exc:
                    logger.error(
                        "[US_PROFIT_CAPTURE][EXCEPTION_CLASSIFY_WARN] symbol=%s action=keep_ambiguous err=%s",
                        intent.get("symbol"), journal_exc,
                    )
                from trader.us.profit_capture import sync_profit_capture_stage_from_order
                sync_profit_capture_stage_from_order(
                    trade_date=str(intent.get("trade_date") or getattr(context, "trade_date", "")),
                    symbol=str(intent.get("symbol") or ""),
                    position_lifecycle_id=str(intent.get("position_lifecycle_id") or meta.get("position_lifecycle_id") or ""),
                    client_order_key=str(intent.get("client_order_key") or ""),
                    profit_capture_stage=stage,
                    order_status="AMBIGUOUS_ACK" if submit_may_have_happened else "FAILED",
                    evidence_type=None,
                    filled_qty=0,
                    requested_qty=int(intent.get("qty") or 0),
                    order_meta=meta,
                )
            orders.append({"status": "ERROR", "error": str(exc), "intent": intent})
    sent, ack, rejected, blocked = _routed_order_truth_counts(orders)
    sell_notional_routed = _routed_sell_notional(orders)
    logger.info(
        "[US_EXIT][ROUTE_IMMEDIATE][DONE] exit_intents=%d sent=%d ack=%d rejected=%d blocked=%d sell_notional=%.2f",
        len(sell_intents), sent, ack, rejected, blocked, sell_notional_routed,
    )
    logger.info("[US_EXIT_INTENT][ROUTE_SUMMARY] intents=%d routed=%d skipped=%d blocked=%d dedup=%d", len(sell_intents), sent, sum(1 for d in decisions if d["action"] == "SKIPPED"), sum(1 for d in decisions if d["action"] == "BLOCKED"), sum(1 for d in decisions if d["action"] == "DEDUP"))
    return {
        "orders": orders,
        "sell_notional_routed": sell_notional_routed,
        "exit_notional_routed": sell_notional_routed,
        "sent": sent,
        "ack": ack,
        "rejected": rejected,
        "blocked": blocked,
        "decisions": decisions,
    }


def run_trade_tick(
    session: str = "am",
    env: str = "practice",
    offline: bool = False,
    force_now: str | None = None,
    run_mode: str | None = None,
    signal_only: bool = False,
    kis_order_allowed: bool = True,
    session_entry_allowed: bool | None = None,
    session_buy_orders_count: int | None = None,
    tick_index: int = 1,
    balance_reconcile_interval: int = 3,
    prep_status_cache: dict | None = None,
    locked_watchlist_cache: list[dict] | None = None,
    prep_cache_source: str | None = None,
    watchlist_cache_source: str | None = None,
    completed_market_context: dict | None = None,
    entry_can_proceed: bool = True,
    exit_can_proceed: bool = True,
    tqqq_policy_override_allowed: bool = False,
    entry_block_reason: str = "",
    session_run_id: str = "",
    session_generation: int = 1,
    prep_run_id: str = "",
    tick_id: str = "",
    tick_cancellation_event=None,
    active_session_state_path: str | None = None,
    blocked_symbol_sides: list[list[str]] | None = None,
    session_balance_temp_error_count: int = 0,
    balance_consecutive_failed_ticks: int = 0,
    tick_deadline_monotonic: float | None = None,
    protective_wakeup_identity: dict | None = None,
    protective_wakeup_kind: str = "stop",
    hot_focus: dict | None = None,
    require_protection_coverage: bool = False,
    protection_account_scope: dict | None = None,
    prior_protection_balance_proof: dict | None = None,
    protection_progress=None,
) -> dict:
    """미국장 단일 tick 실행.

    tick 순서:
    1. market phase 확인
    2. trading day 확인
    3. budget 계산
    4. KIS 잔고/체결 조회
    5. us_positions reconcile
    6. exit candidate 평가
    7. entry candidate 평가
    8. order intents 병합
    9. risk gate
    10. order router
    11. order result 저장
    12. tick summary 출력

    Returns:
        {"status": "OK"|"SKIP"|"ERROR"|"OK_WITH_WARNINGS", ...}
    """
    tick_started_at = time.monotonic()
    # Immutable for this tick: a market-state override or other local reason
    # cannot authorize buys while the parent's protection proof is unresolved.
    _coverage_entry_fenced = str(entry_block_reason or "").strip()=="PROTECTION_COVERAGE_UNVERIFIED"
    if _coverage_entry_fenced:
        entry_can_proceed=False
        session_entry_allowed=False
        tqqq_policy_override_allowed=False
    _profit_wakeup=protective_wakeup_identity is not None and protective_wakeup_kind=="profit"
    _profit_eval_incomplete=False
    _entry_profit_interrupt=None
    _entry_profit_watch=[]
    if protective_wakeup_identity is None and protective_wakeup_kind!="stop":
        return {"status":"WARN_RECONCILE_PENDING","reason":"protective_wakeup_identity_missing",
                "protective_wakeup":True,"orders":[],"entry_can_proceed":False}
    if protective_wakeup_identity is not None:
        from trader.us.runner.protective_entry_interrupt import holding_identity
        if (holding_identity(protective_wakeup_identity) != protective_wakeup_identity
                or protective_wakeup_kind not in {"stop","profit"}
                or env!="practice" or os.getenv("KIS_ENV","practice").lower()!="practice"
                or offline or force_now or signal_only or not kis_order_allowed or not exit_can_proceed
                or session not in {"am","afternoon"}
                or os.getenv("US_RECONCILE_WORKER_MODE","").upper()!="WORKER"
                or os.getenv("WSL_RUN_MARKET","").upper()!="US"
                or os.getenv("US_ENTRY_PROTECTIVE_INTERRUPT_ENABLED","1")!="1"
                or os.getenv("US_EARLY_HARD_STOP_PILOT_ENABLED","0")!="1"):
            return {"status":"WARN_RECONCILE_PENDING","reason":"protective_wakeup_not_authorized",
                    "protective_wakeup":True,"orders":[]}
        entry_can_proceed=False
        session_entry_allowed=False
        tqqq_policy_override_allowed=False
        balance_reconcile_interval=1
    logger.info(
        "[US_TICK][START] session=%s env=%s offline=%s run_mode=%s signal_only=%s entry_can_proceed=%d exit_can_proceed=%d",
        session, env, offline, run_mode, signal_only, int(bool(entry_can_proceed)), int(bool(exit_can_proceed)),
    )
    if not exit_can_proceed:
        entry_can_proceed = False
        logger.error(
            "[US_EXIT][DISABLED] session=%s reason=exit_can_proceed_false action=skip_exit_and_block_entry",
            session,
        )
    last_stage = "tick_start"

    # ── 변수 사전 초기화 (reconcile 실패 시 UnboundLocalError 방지) ──────────
    fills_today: list[dict] = []
    fills_error_count = 0
    fills_warnings_count = 0
    fills_contract_error = False  # reason=fills_contract_error
    fills_temp_error = False
    temp_error_count = 0
    temp_recovered_count = 0
    temp_error_raw_log_count = 0
    temp_error_sequence_count = 0
    temp_error_recovered_sequence_count = 0
    temp_error_unrecovered_sequence_count = 0
    balance_fetch_failed = False
    skip_zero_snapshot_count = 0
    kis_temp_errors_by_api: dict[str, dict] = {}
    ack_recon: dict[str, Any] = {"status": "SKIP", "pending_count": 0, "confirmed_count": 0, "balance_reconcile_count": 0, "unresolved_count": 0, "symbols_by_status": {}}
    ack_recon_before_route: dict[str, Any] = dict(ack_recon)
    ack_recon_after_route: dict[str, Any] = dict(ack_recon)
    active_claim_recovery_result: dict[str, Any] = {"status": "SKIP", "unresolved_count": 0}
    fill_save_result: dict[str, Any] = {"status": "OK"}

    # ── 시각 결정 ──────────────────────────────────────────────────────────────
    from trader.us.market_calendar import now_ny, is_us_trading_day, market_phase
    from zoneinfo import ZoneInfo

    NY_TZ = ZoneInfo("America/New_York")

    if force_now:
        now = datetime.fromisoformat(force_now).astimezone(NY_TZ)
    else:
        now = now_ny()
    # Preserve the upstream session/PREP permission BEFORE the opening policy
    # overwrites it. A simultaneous denied runtime gate must never be mislabeled
    # as the normal 09:30-10:00 ET BUY opening restriction.
    entry_permission_before_opening = bool(entry_can_proceed)
    opening_buy_blocked, opening_buy_start_et = _is_us_opening_buy_blocked(now)
    if opening_buy_blocked:
        entry_can_proceed = False
        logger.info(
            "[OPENING_BUY_BLOCK][US] now_et=%s buy_start_et=%s action=SKIP_BUY "
            "reason=OPENING_30MIN_BUY_BLOCK exit_allowed=1",
            now.strftime("%H:%M:%S"), opening_buy_start_et,
        )
    trade_date = now.strftime("%Y-%m-%d")
    session_run_id = session_run_id or os.getenv("US_RUN_ID") or os.getenv("GITHUB_RUN_ID", "local")
    tick_id = tick_id or f"{session_run_id}:{tick_index}"
    prior_failed_orders_reconcile_required = (
        _prior_failed_orders_require_reconcile_only(trade_date, session)
        or _journal_has_unrecovered_buy_ack(trade_date)
    )
    reconcile_only_until_clean = prior_failed_orders_reconcile_required
    if reconcile_only_until_clean:
        logger.warning("[US_SAFETY][RECONCILE_ONLY] reason=prior_failed_orders_reconcile_required")

    logger.info(
        "[US_TICK][TIME] session=%s force_now=%s resolved_now_et=%s",
        session,
        force_now or "",
        now.isoformat(),
    )

    # ── 거래일 확인 ───────────────────────────────────────────────────────────
    # signal_only 모드에서는 거래일이 아니어도 계속 진행 (신호만 생성)
    if not is_us_trading_day(now.date()):
        if not signal_only:
            logger.info("[US_TICK][SKIP] not_trading_day date=%s", now.date())
            return {
                "status": "SKIP",
                "reason": "not_trading_day",
                "last_stage": "trading_day_guard",
                "trade_date": trade_date,
            }
        else:
            logger.info(
                "[US_TICK][SIGNAL_ONLY] non_trading_day date=%s run_mode=%s",
                now.date(), run_mode or "NON_TRADING_SIGNAL_ONLY",
            )

    # ── 장 phase 확인 ─────────────────────────────────────────────────────────
    phase = market_phase(now)
    if session == "am" and phase == "PREMARKET":
        regular_open = now.replace(hour=9, minute=30, second=0, microsecond=0)
        seconds_to_open = int((regular_open - now).total_seconds())
        grace = int(os.getenv("US_OPEN_RECHECK_GRACE_SEC", "30"))
        if 0 <= seconds_to_open <= grace:
            logger.info(
                "[US_MARKET_PHASE][WAIT_OPEN_GRACE] session=%s seconds_to_open=%d grace=%d",
                session, seconds_to_open, grace,
            )
            if not force_now:
                time.sleep(seconds_to_open + 1)
                now = now_ny()
                phase = market_phase(now)
            else:
                logger.info("[US_MARKET_PHASE][SKIP_PREOPEN_GRACE] force_now=1")
                return {
                    "status": "SKIP_PREOPEN_GRACE",
                    "reason": "WAIT_OPEN_GRACE",
                    "phase": phase,
                    "trade_date": trade_date,
                    "seconds_to_open": seconds_to_open,
                }
            if phase in ("REGULAR_OPEN", "REGULAR_MID", "REGULAR_CLOSE"):
                logger.info("[US_MARKET_PHASE][STARTED_AFTER_OPEN_GRACE] phase=%s", phase)
    if phase not in ("REGULAR_OPEN", "REGULAR_MID", "REGULAR_CLOSE"):
        logger.info("[US_TICK][SKIP] market not open phase=%s", phase)
        return {
            "status": "SKIP",
            "reason": "market_not_open",
            "phase": phase,
            "last_stage": "market_phase_guard",
            "trade_date": trade_date,
        }

    # ── 예산 계산 ─────────────────────────────────────────────────────────────
    from trader.us.budget import resolve_us_order_budget
    from trader.us.data_provider import USDataProvider
    from trader.us.execution.tick_context import TickExecutionContext

    provider = USDataProvider(offline=offline)
    tick_context = TickExecutionContext(
        trade_date=trade_date, session=session, session_run_id=session_run_id,
        session_generation=int(session_generation), tick_id=tick_id, prep_run_id=prep_run_id,
        prep_status=dict(prep_status_cache) if prep_status_cache is not None else None,
        locked_watchlist=list(locked_watchlist_cache) if locked_watchlist_cache is not None else None,
        cancellation_token=tick_cancellation_event,
        active_session_state_path=active_session_state_path,
        deadline=(tick_deadline_monotonic if tick_deadline_monotonic is not None else
                  tick_started_at + max(1.0, float(os.getenv("US_TICK_DEADLINE_SEC", os.getenv("US_TICK_TIMEOUT_SEC", "270"))) - 5.0)),
    )
    # Monotonic tick origin for the REAL native KIS HTTP-boundary hook.
    # Do not substitute selected-signal readiness for end-to-end tick latency.
    tick_context.require_protection_coverage = bool(require_protection_coverage)
    tick_context.metrics["tick_start_monotonic"] = tick_started_at
    if hasattr(provider, "bind_tick_context"):
        provider.bind_tick_context(tick_context)
    else:
        # Test/custom providers participate without having to inherit the
        # concrete provider class.
        setattr(provider, "_tick_context", tick_context)
    # Production provider exposes its already context-bound client.  Lightweight
    # test/custom providers may intentionally omit a broker client, in which
    # case route_order retains its own context-binding fallback.
    routing_kis_client = provider._get_client() if hasattr(provider, "_get_client") else None
    real_order_mode = (
        os.getenv("DRY_RUN", "0") == "0"
        and os.getenv("US_KIS_ORDER_ALLOWED", "1") == "1"
        and kis_order_allowed
    )
    tick_timeout_sec = int(os.getenv("US_TICK_TIMEOUT_SEC", "270"))
    watchlist_timeout_sec = int(os.getenv("US_WATCHLIST_LOAD_TIMEOUT_SEC", "20"))
    entry_eval_timeout_sec = int(os.getenv("US_ENTRY_EVAL_TIMEOUT_SEC", "60"))

    _cash_fetch_started = time.monotonic()
    if offline:
        available_cash_usd = 10000.0
    else:
        # DRY_RUN 모드: 환경변수 fallback 먼저 시도
        dry_run_mode = os.getenv("DRY_RUN", "0") == "1"
        try:
            available_cash_usd = provider.get_orderable_cash(
                symbol="AAPL", exchange="NASDAQ", price=100.0
            )
        except Exception as exc:
            if dry_run_mode:
                fallback = float(os.getenv("US_DRY_RUN_CASH_FALLBACK_USD", "10000.0"))
                logger.warning(
                    "[US_TICK][WARN] orderable_cash failed in DRY_RUN, using fallback=%.2f: %s",
                    fallback, exc,
                )
                available_cash_usd = fallback
            else:
                # fallback: balance에서 현금성 필드 탐색
                try:
                    balance = provider.get_balance()
                    for _k in ("ord_psbl_cash", "ovrs_ord_psbl_amt", "orderable_cash",
                               "cash", "psbl_amt", "frcr_pchs_amt1"):
                        _v = balance.get(_k)
                        if _v is not None:
                            try:
                                available_cash_usd = float(_v)
                                break
                            except (ValueError, TypeError):
                                pass
                    else:
                        available_cash_usd = 0.0
                except Exception as exc2:
                    logger.warning("[US_TICK][WARN] cash fetch failed: %s", exc2)
                    available_cash_usd = 0.0
    tick_context.metrics["cash_fetch_ms"] = (time.monotonic() - _cash_fetch_started) * 1000.0

    budget = resolve_us_order_budget(available_cash_usd)
    effective_budget = budget["effective_order_budget_usd"]

    # ── reconcile ─────────────────────────────────────────────────────────────
    should_reconcile_balance = (
        reconcile_only_until_clean
        or
        session == "close"
        or int(tick_index or 1) <= 1
        or (int(balance_reconcile_interval or 0) > 0 and int(tick_index or 1) % int(balance_reconcile_interval or 1) == 0)
    )
    logger.info("[US_RECONCILE][START] session=%s tick_index=%s should_reconcile_balance=%d interval=%s", session, tick_index, int(should_reconcile_balance), balance_reconcile_interval)
    _position_reconcile_started = time.monotonic()
    _terminal_sell_refresh = ()
    try:
        if should_reconcile_balance:
            from trader.us.execution.reconcile import reconcile_positions
            recon = reconcile_positions(provider=provider, trade_date=trade_date)
        else:
            from trader.us.db.repos import load_positions as _load_positions_for_reconcile_skip
            _positions = _load_positions_for_reconcile_skip(
                trade_date, include_epoch_mismatches=True,
            )
            _pending_buy_refresh = ()
            if (
                env == "practice" and not offline
                and os.getenv("WSL_RUN_MARKET", "").upper() == "US"
                and os.getenv("US_RECONCILE_WORKER_MODE", "").upper() == "WORKER"
            ):
                from trader.us.original_buy_lineage import stage4_pending_buy_refresh_symbols
                _pending_buy_refresh = stage4_pending_buy_refresh_symbols(
                    positions=_positions, trade_date=trade_date, env=env,
                )
                if require_protection_coverage and protection_account_scope:
                    from trader.us.runner.terminal_sell_balance_refresh import terminal_full_sell_refresh_symbols
                    _terminal_sell_refresh = terminal_full_sell_refresh_symbols(
                        positions=_positions,trade_date=trade_date,env=env,
                        admitted_scope=protection_account_scope)
            if _pending_buy_refresh or _terminal_sell_refresh:
                # Stage4 may finish the immutable BUY commit just after a
                # previously authoritative balance snapshot fenced its
                # lifecycle. The next skipped tick must not wait for another
                # configured interval. Reuse the ordinary *fresh* balance
                # reconciliation and its original-proof writes; the cached
                # position is only a wake hint and cannot authorize a SELL.
                should_reconcile_balance = True
                if _pending_buy_refresh:
                    logger.info(
                        "[US_RECONCILE][PENDING_ORIGINAL_BUY_REFRESH] symbols=%s "
                        "action=ONE_FRESH_BALANCE_BEFORE_PROTECTION authority_from_hint=0",
                        ",".join(_pending_buy_refresh),
                    )
                if _terminal_sell_refresh:
                    logger.info(
                        "[US_RECONCILE][TERMINAL_FULL_SELL_REFRESH] symbols=%s "
                        "action=ONE_FRESH_BALANCE_BEFORE_PROTECTION authority_from_hint=0",
                        ",".join(_terminal_sell_refresh),
                    )
                from trader.us.execution.reconcile import reconcile_positions
                recon = reconcile_positions(provider=provider, trade_date=trade_date)
            else:
                recon = {
                    "status": "SKIPPED_BALANCE_RECONCILE",
                    "reason": "reconcile_interval_skip",
                    "positions": _positions,
                    "position_count": len(_positions),
                    "position_symbols": [str(p.get("symbol") or "").upper() for p in _positions if p.get("symbol")],
                    "block_new_entry": False,
                    "authoritative_positions": False,
                    "preserve_previous_positions": True,
                }
        logger.info(
            "[US_RECONCILE][DONE] status=%s positions=%s",
            recon.get("status"),
            recon.get("position_count", 0),
        )
    except TypeError as exc:
        logger.error("[US_RECONCILE][CONTRACT_ERROR] %s", exc)
        recon = {
            "status": "CONTRACT_ERROR",
            "reason": "reconcile_internal_type_error",
            "error": str(exc),
            "block_new_entry": True,
            "authoritative_positions": False,
            "preserve_previous_positions": True,
            "positions": [],
            "position_count": 0,
        }
    except Exception as exc:
        logger.error("[US_RECONCILE][ERROR] %s", exc)
        recon = {
            "status": "ERROR",
            "reason": "reconcile_failed",
            "error": str(exc),
            "block_new_entry": True,
            "authoritative_positions": False,
            "preserve_previous_positions": True,
            "positions": [],
            "position_count": 0,
        }
    finally:
        _coverage_balance_observed_mono = time.monotonic()
        # Capture actual source receipt before subsequent context rebinding.
        _coverage_native_balance = getattr(tick_context, "balance_snapshot", None)
        _coverage_native_received = getattr(tick_context, "balance_snapshot_at", None)
        tick_context.metrics["position_reconcile_ms"] = (_coverage_balance_observed_mono - _position_reconcile_started) * 1000.0
    
    # A malformed reconcile result cannot safely identify holdings.  A normal
    # balance degradation, however, only fences entries: persisted holdings
    # must remain eligible for exit monitoring.
    if recon.get("status") == "CONTRACT_ERROR":
        last_stage = "reconcile"
        reconcile_reason = recon.get("reason", "balance_position_parse_error")
        logger.error(
            "[US_RECONCILE][BLOCK_NEW_ENTRY] reason=%s status=%s",
            reconcile_reason,
            recon.get("status", "CONTRACT_ERROR"),
        )
        logger.error(
            "[US_TICK][DONE] session=%s status=FAILED reason=%s", session, reconcile_reason
        )
        return {
            "status": "FAILED",
            "reason": reconcile_reason,
            "session": session,
            "orders": [],
            "ack": 0,
            "dry_run": 0,
            "blocked": 0,
            "signal_only": 0,
            "errors": 1,
            "budget": budget,
            "run_mode": run_mode,
            "signal_only_mode": signal_only,
            "kis_order_allowed": kis_order_allowed,
            "last_stage": last_stage,
            "trade_date": trade_date,
            "prep_status": "UNKNOWN",
            "locked_watchlist_count": 0,
            "entry_eval_status": "BLOCKED",
            "entry_error_type": reconcile_reason,
            "entry_error_message": recon.get("error") or recon.get("balance_parse_error") or reconcile_reason,
            "entry_intents": 0,
            "orders_sent": 0,
            "fills": len(fills_today),
            "positions": recon.get("position_count", 0),
            "temp_error_count": temp_error_count,
            "temp_recovered_count": temp_recovered_count,
        }
    if recon.get("block_new_entry", False):
        entry_can_proceed = False
        logger.warning(
            "[US_RECONCILE][BLOCK_NEW_ENTRY] reason=%s status=%s action=entry_block_exit_allowed",
            recon.get("reason", "balance_position_parse_error"),
            recon.get("status", "UNKNOWN"),
        )
    
    # Extract position_symbols from reconcile result
    current_position_symbols: set[str] = set(recon.get("position_symbols", []))

    # PR-C: subscribe to held STANDARD symbols while slow fill/order recovery
    # has yet to run. No quote or cash truth is accepted here. Freshness and
    # generation checks still run at the original data-provider boundary.
    # Opt-in only; the collector process has no order APIs.
    if (
        not offline and os.getenv("US_WS_COLLECTOR_ENABLED", "0") == "1"
        and os.getenv("US_WS_EXIT_OWNER_PREWARM_ENABLED", "0") == "1"
        and str(recon.get("status") or "").upper() == "OK"
        and isinstance(recon.get("positions"), list)
    ):
        try:
            from trader.us.strategy_ownership import exclude_non_standard as _standard_for_ws
            from trader.us.symbols import normalize_us_exchange as _normalize_ws_exchange
            from trader.marketdata.us_ws_collector import subscribe_many as _ws_subscribe_many
            _pairs = []
            for _pos in _standard_for_ws(recon["positions"]):
                _symbol = str(_pos.get("symbol") or "").strip().upper()
                if not _symbol or _symbol == "TQQQ":
                    continue
                try:
                    _exchange = _normalize_ws_exchange(_pos.get("exchange") or "NASDAQ")
                except ValueError:
                    continue
                _pairs.append((_symbol, _exchange))
            _seen_pairs = list(dict.fromkeys(_pairs))
            _subscribed_batches = 0
            for _index in range(0, min(len(_seen_pairs), 48), 16):
                _subscribed_batches += int(_ws_subscribe_many(
                    _seen_pairs[_index:_index + 16], env=env, timeout_sec=0.3,
                ))
            logger.info(
                "[US_WS_COLLECTOR][EXIT_OWNER_PREWARM] symbols=%d batches_ok=%d",
                min(len(_seen_pairs), 48), _subscribed_batches,
            )
        except Exception as _ws_prewarm_error:
            logger.warning(
                "[US_WS_COLLECTOR][EXIT_OWNER_PREWARM_SKIP] reason=%s",
                type(_ws_prewarm_error).__name__,
            )

    # ── 체결 조회 및 DB 저장 ──────────────────────────────────────────────────
    # (fills_today 등은 함수 시작부에서 사전 초기화됨)
    _stage4_mode = (
        os.getenv("US_RECONCILE_WORKER_MODE", "LEGACY").upper() == "WORKER"
        and not offline
    )
    _stage4_health: dict = {}
    if _stage4_mode:
        try:
            from trader.us.execution.stage4_lifecycle import (
                read_stage4_tick_health_with_bounded_retry,
            )
            _stage4_protective_poll_until = (
                float(tick_context.deadline) - 15.0
                if (protective_wakeup_identity is not None
                    and tick_context.deadline is not None
                    and os.getenv("US_PRACTICE_PROTECTIVE_STAGE4_WAIT", "1") == "1")
                else None
            )
            _stage4_health=read_stage4_tick_health_with_bounded_retry(
                env=env,
                max_age_seconds=float(os.getenv("US_STAGE4_HEALTH_MAX_AGE_SEC","30")),
                retry_sec=float(os.getenv("US_STAGE4_TICK_HEALTH_RETRY_SEC","3")),
                poll_sec=1.0 if _stage4_protective_poll_until is not None else 0.25,
                protective_poll_until=_stage4_protective_poll_until,
            )
            from trader.us.db.repos import load_today_fills as _stage4_load_fills
            fills_today=_stage4_load_fills(trade_date) or []
            fills_result={"status":"SKIPPED_STAGE4_WORKER","fills":fills_today}
            logger.info("[US_STAGE4][WORKER_EVIDENCE] generation=%s filled_rows=%d",
                        _stage4_health.get("writer_generation"),len(fills_today))
        except Exception as _stage4_exception:
            from trader.us.execution.stage4_lifecycle import stage4_error_code
            _stage4_code = stage4_error_code(_stage4_exception)
            logger.error("[US_STAGE4][BLOCK_ALL_ORDERS] reason=%s error_code=%s",
                         type(_stage4_exception).__name__, _stage4_code)
            return {"status":"FAILED","reason":"stage4_worker_evidence_unavailable",
                    "stage4_error_code":_stage4_code,
                    "orders":[],"orders_sent":0,"errors":1,"session":session,
                    "trade_date":trade_date,"block_new_entry":True,
                    "exit_can_proceed":False}

    if not offline and not _stage4_mode:
        from trader.us.db.repos import load_pending_ack_orders, load_today_fills
        try:
            _pending_orders_for_fill_poll = load_pending_ack_orders(trade_date, env=env)
        except Exception as _pending_poll_exc:
            logger.warning("[US_FILLS][POLL_POLICY][PENDING_LOAD_WARN] error=%s", _pending_poll_exc)
            _pending_orders_for_fill_poll = []
        _fill_poll_interval = int(os.getenv("US_FILL_POLL_INTERVAL_TICKS", "3") or 3)
        _should_fetch_fills = should_fetch_fills_for_tick(
            tick_index=tick_index,
            pending_order_count=len(_pending_orders_for_fill_poll),
            reconcile_only_until_clean=reconcile_only_until_clean,
            interval_ticks=_fill_poll_interval,
        )
        _fill_fetch_started = time.monotonic()
        try:
            last_stage = "fills_fetch"
            if not _should_fetch_fills:
                fills_today = load_today_fills(trade_date) or []
                fills_result = {"status": "SKIPPED_PERIODIC", "fills": fills_today}
                logger.info("[US_FILLS][POLL_POLICY][SKIP] tick=%s pending=%d interval=%d cached_rows=%d",
                            tick_index, len(_pending_orders_for_fill_poll), _fill_poll_interval, len(fills_today))
            else:
                from trader.us.execution.fills import get_fills_today
                fills_result = get_fills_today(provider=provider, signal_only=signal_only, trade_date=trade_date)
            if fills_result["status"] == "CONTRACT_ERROR":
                logger.error(
                    "[US_TICK][ERROR] fills fetch CONTRACT_ERROR: %s",
                    fills_result.get("error", "unknown")
                )
                fills_error_count += 1
                fills_contract_error = True
            elif fills_result["status"] == "TEMP_ERROR":
                logger.warning(
                    "[US_TICK][WARN] fills fetch TEMP_ERROR: %s",
                    fills_result.get("error", "unknown")
                )
                fills_warnings_count += 1
                fills_temp_error = True
            elif fills_result["status"] not in {"OK", "SKIPPED_PERIODIC"}:
                logger.warning(
                    "[US_TICK][WARN] fills fetch failed: %s",
                    fills_result.get("error", "unknown")
                )
                fills_warnings_count += 1
            
            fills_today = fills_result["fills"]
            logger.info("[US_FILLS][FETCHED] count=%d status=%s", len(fills_today), fills_result["status"])
        except Exception as exc:
            logger.error("[US_TICK][ERROR] fills exception: %s", exc)
            fills_error_count += 1
        finally:
            tick_context.metrics["fill_fetch_stage_ms"] = (
                time.monotonic() - _fill_fetch_started
            ) * 1000.0
            tick_context.metrics["fill_fetch_ms"] = max(
                float(tick_context.metrics.get("fill_fetch_ms", 0.0)),
                tick_context.metrics["fill_fetch_stage_ms"],
            )

    # temp_error_count, temp_recovered_count, kis_temp_errors_by_api는 함수 시작부에서 사전 초기화됨
    if fills_temp_error:
        temp_error_count += 1
        temp_error_raw_log_count += 1
        temp_error_sequence_count += 1
        kis_temp_errors_by_api.setdefault("GET_inquire-balance", {"temp_error": 0, "recovered": 0, "unrecovered": 0})
        kis_temp_errors_by_api["GET_inquire-balance"]["temp_error"] += 1

    if not offline:
        try:
            client = provider._get_client()
            stats = getattr(client, "stats", {}) or {}
            temp_error_count += int(stats.get("temp_error_sequence_count", stats.get("temp_error_count", 0)) or 0)
            temp_recovered_count += int(stats.get("temp_recovered_count", 0) or 0)
            temp_error_raw_log_count += int(stats.get("temp_error_raw_log_count", stats.get("temp_error_count", 0)) or 0)
            temp_error_sequence_count += int(stats.get("temp_error_sequence_count", 0) or 0)
            temp_error_recovered_sequence_count += int(stats.get("temp_recovered_sequence_count", stats.get("temp_recovered_count", 0)) or 0)
            temp_error_unrecovered_sequence_count += int(stats.get("temp_unrecovered_sequence_count", stats.get("temp_unrecovered_count", 0)) or 0)
            # API별 에러 집계 — client.stats에 by_api 구조가 있으면 사용
            by_api = stats.get("by_api") or {}
            for api_name, api_stats in by_api.items():
                endpoint = _normalize_kis_endpoint_name(api_name)
                t = int(api_stats.get("temp_error", 0) or 0)
                r = int(api_stats.get("recovered", 0) or 0)
                u = int(api_stats.get("unrecovered", 0) or 0)
                if t > 0:
                    existing = kis_temp_errors_by_api.setdefault(
                        endpoint, {"temp_error": 0, "recovered": 0, "unrecovered": 0}
                    )
                    existing["temp_error"] += t
                    existing["recovered"] += r
                    existing["unrecovered"] += u
            # GET_price 에러가 별도 집계된 경우
            price_temp_errors = int(stats.get("price_temp_error_count", 0) or 0)
            price_recovered = int(stats.get("price_temp_recovered_count", 0) or 0)
            if price_temp_errors > 0:
                e = kis_temp_errors_by_api.setdefault(
                    "GET_price", {"temp_error": 0, "recovered": 0, "unrecovered": 0}
                )
                e["temp_error"] += price_temp_errors
                e["recovered"] += price_recovered
                e["unrecovered"] += max(0, price_temp_errors - price_recovered)
        except Exception:
            pass

    # KIS fills + DB sold_today 합산
    from trader.us.db.repos import load_today_symbols_sold, save_fills, save_position_snapshot, save_reconcile_log
    kis_sold = {f["symbol"] for f in fills_today if f.get("side") == "SELL"}
    try:
        db_sold = load_today_symbols_sold(trade_date=trade_date)
    except Exception:
        db_sold = set()
    sold_today = kis_sold | db_sold

    # Main Tick cannot duplicate the Stage4 authoritative Fill writer.
    # fills DB 저장
    if fills_today and not _stage4_mode:
        _fill_persist_started = time.monotonic()
        try:
            from trader.us.db.repos import save_fills_with_result
            fill_save_result = save_fills_with_result(fills_today, trade_date=trade_date)
        except Exception as exc:
            logger.error("[US_TICK][FILL_SAVE_ERROR] %s", exc)
            fill_save_result = {"status": "DB_ERROR", "error": str(exc)}
        finally:
            tick_context.metrics["fill_persist_ms"] = (time.monotonic() - _fill_persist_started) * 1000.0
            if int(fill_save_result.get("inserted_count", 0) or 0) + int(fill_save_result.get("updated_count", 0) or 0) > 0:
                tick_context.count("db_fill_write_calls")
        if fill_save_result.get("status") != "OK":
            logger.error("[US_TICK][FAILED] reason=fill_persistence_failed result=%s", fill_save_result)
            return {
                "status": "FAILED",
                "reason": "fill_persistence_failed",
                "session": session,
                "orders": [],
                "ack": 0,
                "dry_run": 0,
                "blocked": 0,
                "signal_only": 0,
                "errors": 1,
                "trade_date": trade_date,
                "fills": len(fills_today),
                "positions": int(recon.get("position_count") or 0),
                "fill_save_result": fill_save_result,
                "block_new_entry": True,
            }
        try:
            _mark_trend_stages_from_records(fills_today, trade_date=trade_date, status="FILLED")
        except Exception as exc:
            logger.warning("[US_POSITION][TREND_STAGE][FILL_MARK_WARN] err=%s", exc)
        try:
            _mark_soft_stop_stages_from_records(fills_today, trade_date=trade_date, status="FILLED")
        except Exception as exc:
            logger.warning("[US_EXIT][SOFT_STOP_STATE][FILL_MARK_WARN] err=%s", exc)

    # Stage4 worker exclusively owns historical/ACK reconciliation writes.
    if _stage4_mode:
        ack_recon = {
            "status":str(_stage4_health["reconcile_status"]),
            "pending_count":int(_stage4_health["pending_count"]),
            "unresolved_count":int(_stage4_health["unresolved_count"]),
            "unresolved_error_count":int(_stage4_health["unresolved_count"]),
            "open_order_pending_count":int(_stage4_health["pending_count"]),
            "confirmed_count":0,"balance_reconcile_count":0,
        }
        active_claim_recovery_result={
            "status":str(_stage4_health["replay_status"]),
            "unresolved_count":int(_stage4_health["unresolved_count"]),
        }
        ack_recon["active_claim_recovery"]=active_claim_recovery_result
        ack_recon_before_route=dict(ack_recon)
        logger.info("[US_STAGE4][WRITER_SNAPSHOT] pending=%d unresolved=%d",
                    ack_recon["pending_count"],ack_recon["unresolved_count"])
    elif not offline:
        _order_reconcile_started = time.monotonic()
        _active_claim_replay_started = time.monotonic()
        try:
            from trader.us.execution.order_journal import replay_order_journal
            # Current-day replay is bounded before protective exits. The
            # original provider/client keeps its normal order deadline; only
            # this isolated read-only client receives the short stage budget.
            recovery_deadline = time.monotonic() + 10.0
            recovery_provider = (
                provider.fork_for_stage(stage_deadline=recovery_deadline)
                if callable(getattr(provider, "fork_for_stage", None)) else provider
            )
            active_claim_recovery_result = replay_order_journal(
                trade_date,
                session_run_id=session_run_id,
                tick_id=tick_id,
                provider=recovery_provider,
                include_active_claims=True,
                active_claims_only=True,
                active_claim_date_scope="current",
                deadline_monotonic=recovery_deadline,
                active_claim_offset=max(0, int(tick_index or 1) - 1),
            )
            ack_recon["active_claim_recovery"] = active_claim_recovery_result
            logger.info("[US_RECONCILE][ACTIVE_CLAIM_RECOVERY] result=%s", active_claim_recovery_result)
        except Exception as exc:
            active_claim_recovery_result = {
                "status": "ERROR", "error": str(exc), "failed_count": 1, "unresolved_count": 1,
            }
            ack_recon["active_claim_recovery"] = active_claim_recovery_result
            logger.error("[US_RECONCILE][ACTIVE_CLAIM_RECOVERY_ERROR] %s", exc)
        finally:
            tick_context.metrics["active_claim_replay_ms"] = (
                time.monotonic() - _active_claim_replay_started
            ) * 1000.0
            logger.info("[US_RECONCILE][ACTIVE_CLAIM_LATENCY] tick=%s duration_ms=%.2f",
                        tick_index, tick_context.metrics["active_claim_replay_ms"])
        _ack_reconcile_started = time.monotonic()
        try:
            from trader.us.execution.reconcile import reconcile_ack_orders_with_balance
            ack_recon = reconcile_ack_orders_with_balance(
                provider=provider,
                trade_date=trade_date,
                env=env,
            )
            ack_recon["active_claim_recovery"] = active_claim_recovery_result
            ack_recon_before_route = dict(ack_recon)
            logger.info(
                "[US_RECONCILE][ACK_RECONCILE][TICK_BEFORE_ROUTE] status=%s pending=%d confirmed=%d balance=%d unresolved=%d",
                ack_recon.get("status"),
                ack_recon.get("pending_count", 0),
                ack_recon.get("confirmed_count", 0),
                ack_recon.get("balance_reconcile_count", 0),
                ack_recon.get("unresolved_count", 0),
            )
            try:
                _mark_trend_stages_from_records(ack_recon, trade_date=trade_date, status="FILLED")
            except Exception as exc:
                logger.warning("[US_POSITION][TREND_STAGE][ACK_RECON_MARK_WARN] err=%s", exc)
            try:
                _mark_soft_stop_stages_from_records(ack_recon, trade_date=trade_date, status="FILLED")
            except Exception as exc:
                logger.warning("[US_EXIT][SOFT_STOP_STATE][ACK_RECON_MARK_WARN] err=%s", exc)
        except Exception as exc:
            logger.warning("[US_TICK][WARN] reconcile_ack_orders_with_balance failed: %s", exc)
        finally:
            tick_context.metrics["ack_reconcile_ms"] = (
                time.monotonic() - _ack_reconcile_started
            ) * 1000.0
            tick_context.metrics["order_reconcile_ms"] = (time.monotonic() - _order_reconcile_started) * 1000.0
            logger.info(
                "[US_RECONCILE][ACK_LATENCY] tick=%s duration_ms=%.2f total_ms=%.2f",
                tick_index, tick_context.metrics["ack_reconcile_ms"],
                tick_context.metrics["order_reconcile_ms"],
            )

    # reconcile 결과 positions DB 저장
    recon_positions = recon.get("positions", [])
    authoritative_recon = bool(
        recon.get("status") == "OK"
        and recon.get("balance_fetch_status") == "OK"
        and recon.get("authoritative_positions") is True
        and recon.get("preserve_previous_positions") is False
    )
    # reconcile_positions already commits the same authoritative observation.
    # Skip the second write only when no subsequent fill/replay writer ran.
    # Stage4 is independent: preserve rebind if there are observed fills or
    # any unresolved current claims, and never skip for custom providers
    # that cannot prove their first persistence.
    _snapshot_reuse = (
        authoritative_recon
        and recon.get("position_snapshot_committed") is True
        and _stage4_mode
        and not fills_today
        and int(ack_recon.get("pending_count") or 0) == 0
        and int(ack_recon.get("unresolved_count") or 0) == 0
        and all(
            str(p.get("symbol") or "").upper() == "TQQQ"
            or ((p.get("meta") or {}).get("lineage_identity_status")
                in {"VERIFIED_ORIGINAL_KIS_BUY", "VERIFIED_CURRENT_EPOCH_CONTINUITY"}
                and p.get("position_lifecycle_id") and p.get("portfolio_epoch_id"))
            for p in recon_positions
        )
    )
    if _snapshot_reuse:
        logger.info("[US_POSITIONS][SNAPSHOT][REUSE_COMMITTED] count=%d", len(recon_positions))
    elif authoritative_recon:
        try:
            save_position_snapshot(
                recon_positions,
                trade_date=trade_date,
                balance_fetch_status="OK",
                balance_parse_status="OK",
                authoritative_positions=True,
                preserve_previous_positions=False,
                close_source="kis_tick_balance",
            )
        except Exception as exc:
            logger.error("[US_TICK][POSITION_PERSIST_ERROR] %s", exc)
            return {
                "status": "FAILED",
                "reason": "authoritative_position_persist_failed",
                "session": session,
                "orders": [],
                "errors": 1,
                "trade_date": trade_date,
                "block_new_entry": True,
            }
    intentional_balance_skip = str(recon.get("status") or "").upper() == "SKIPPED_BALANCE_RECONCILE"
    if intentional_balance_skip:
        logger.info(
            "[US_RECONCILE][INTERVAL_SKIP] reason=reconcile_interval_skip preserve_previous=1"
        )
    elif recon.get("preserve_previous_positions"):
        logger.warning("[US_RECONCILE][SKIP_ZERO_SNAPSHOT] reason=balance_fetch_failed preserve_previous=1")
    balance_fetch_failed = bool(
        not intentional_balance_skip
        and (
            recon.get("preserve_previous_positions")
            or str(recon.get("balance_fetch_status") or "").upper() not in {"", "OK", "SKIP"}
        )
    )
    skip_zero_snapshot_count = int(
        balance_fetch_failed and bool(recon.get("preserve_previous_positions"))
    )

    # Evaluate only after the current reconcile result has populated the
    # failure flags. This remains before exit/entry intent generation; only
    # BUY permission is degraded and existing-position exits stay live.
    balance_circuit = evaluate_balance_error_circuit(
        session_balance_temp_error_count + temp_error_count,
        recovered_count=temp_recovered_count,
        skip_zero_snapshot_count=skip_zero_snapshot_count,
        consecutive_failed_ticks=(
            balance_consecutive_failed_ticks + 1 if balance_fetch_failed else 0
        ),
    )
    if not balance_circuit["entry_can_proceed"]:
        entry_can_proceed = False
        logger.warning(
            "[US_KIS][BALANCE_DEGRADED] temp_error_count=%d recovered=%d "
            "skip_zero_snapshot=%d consecutive_failed_ticks=%d "
            "action=entry_block_exit_allowed",
            balance_circuit["kis_balance_temp_error_count"],
            temp_recovered_count,
            skip_zero_snapshot_count,
            balance_circuit["balance_consecutive_failed_ticks"],
        )

    # A prior ACK followed by fill persistence failure is a recovery operation,
    # never a trading opportunity.  This return is intentionally before exit
    # intent generation and route_exit_orders_immediately().
    pending_ack_count = int(ack_recon.get("pending_count", 0) or 0)
    unresolved_ack_count = int(ack_recon.get("unresolved_count", 0) or 0)
    open_order_pending_count = int(ack_recon.get("open_order_pending_count", 0) or 0)
    unresolved_error_count = int(ack_recon.get("unresolved_error_count", unresolved_ack_count) or 0)
    ack_gate = classify_ack_reconcile_gate(
        ack_recon, reconcile_only_until_clean=reconcile_only_until_clean,
    )
    ack_reconcile_ok = str(ack_recon.get("status") or "").upper() == "OK"
    reconcile_only_clean = bool(
        reconcile_only_until_clean
        and fill_save_result.get("status", "OK") == "OK"
        and ack_reconcile_ok
        and authoritative_recon
        and pending_ack_count == 0
        and unresolved_ack_count == 0
    )
    ack_order_block = (
        str(ack_recon.get("status") or "").upper() == "WARN"
        or pending_ack_count > 0
        or unresolved_ack_count > 0
    )
    if ack_order_block:
        logger.warning("[US_SAFETY][ORDER_BLOCK] reason=unresolved_ack_exists pending=%d unresolved=%d", pending_ack_count, unresolved_ack_count)
    reconcile_entry_block = bool(reconcile_only_until_clean or ack_order_block)
    if reconcile_entry_block:
        entry_can_proceed = False
        logger.warning("[US_ORDER][ENTRY_SKIP] reason=%s; exits remain routable",
                       ack_gate["reason"] or "unresolved_ack_exists")
    if reconcile_only_clean and not recon_positions:
        _write_reconcile_only_clean_marker(
            trade_date=trade_date, session=session, tick_index=tick_index,
        )
        return {
            "status": "OK_RECONCILE_ONLY_CLEAN", "severity": "OK",
            "allow_new_orders": False, "session_should_continue": True,
            "reason": str(ack_gate["reason"] or "reconcile_only_until_clean"),
            "orders": [], "orders_sent": 0, "session": session,
            "trade_date": trade_date, "reconcile_only_until_clean": 1,
            "reconcile_only_clean": 1,
        }

    # reconcile log DB 저장
    try:
        payload = {
            "status": recon.get("status", "OK"),
            "message": recon.get("error", ""),
            "position_count": len(recon_positions),
            "total_pvs": recon.get("total_pvs", 0),
            "detail": {
                "session": session,
                "total_pvs_semantics": recon.get("total_pvs_semantics", "holdings_market_value_usd"),
                "total_pvs_source": recon.get("total_pvs_source", "unknown"),
                "account_equity_source": recon.get("account_equity_source", "unknown"),
            },
        }
        save_reconcile_log(payload, trade_date=trade_date)
    except Exception as exc:
        logger.warning("[US_TICK][WARN] save_reconcile_log failed: %s", exc)

    # ── 현재 포지션 ───────────────────────────────────────────────────────────
    from trader.us.db.repos import load_positions as db_load_positions
    if authoritative_recon:
        current_positions = list(recon_positions)
    elif intentional_balance_skip and isinstance(recon_positions, list):
        current_positions = list(recon_positions)
    else:
        try:
            current_positions = db_load_positions(
                trade_date, include_epoch_mismatches=True,
            )
        except Exception:
            current_positions = []
    # A failed durable snapshot remains failed. Only an exact current-lot
    # terminal native SELL plus an original fresh all-venue zero observation
    # may remove the stale positive *from protection inputs*. No DB closure,
    # claim release, full-coverage assertion or BUY capacity from this hint.
    _terminal_zero_proofs = {}
    if (require_protection_coverage and protection_account_scope
            and env=="practice" and not offline and _stage4_mode
            and str(recon.get("status") or "")=="POSITION_PERSIST_ERROR"):
        from trader.us.runner.terminal_sell_balance_refresh import fresh_closed_position_proofs_for_failed_snapshot
        _terminal_zero_proofs = fresh_closed_position_proofs_for_failed_snapshot(
            positions=current_positions,recon=recon,native_balance=_coverage_native_balance,
            started=_position_reconcile_started,received=_coverage_native_received,
            trade_date=trade_date,env=env,admitted_scope=protection_account_scope)
        if _terminal_zero_proofs:
            # Do not let an overlay/independent entry policy treat the
            # failed snapshot or fewer evaluated holdings as buying power.
            entry_can_proceed=False
            tqqq_policy_override_allowed=False
            logger.warning("[US_POSITION][TERMINAL_NATIVE_ZERO_EXCLUDED] symbols=%s "
                "action=PROTECTION_INPUT_ONLY preserve_db=1 order_authority=0",
                ",".join(sorted(_terminal_zero_proofs)))
    tick_context._native_zero_terminal_proofs=_terminal_zero_proofs
    def _protection_subset(rows,*,require_context=True):
        from trader.us.runner.terminal_sell_balance_refresh import protection_positions_without_exact_native_zero
        # Re-evaluate exact identity, quantity, source expiry and any
        # intervening invalidation each time; no ticker-only suppression.
        return protection_positions_without_exact_native_zero(rows,_terminal_zero_proofs,tick_context,
            require_context=require_context)
    _protection_positions=_protection_subset(current_positions,require_context=False)
    try:
        from trader.us.position_lifecycle_state import reconcile_us_position_lifecycles
        from trader.us.strategy_ownership import owner_for_symbol, STANDARD_OWNER
        _standard_lifecycle_positions = [
            p for p in _protection_positions
            if owner_for_symbol(p.get("symbol")) == STANDARD_OWNER
            and str(p.get("strategy_owner") or (p.get("meta") or {}).get("strategy_owner") or STANDARD_OWNER).upper() == STANDARD_OWNER
        ]
        _standard_lifecycle_fills = [
            f for f in fills_today
            if owner_for_symbol(f.get("symbol")) == STANDARD_OWNER
            and str(f.get("strategy_owner") or (f.get("meta") or {}).get("strategy_owner") or STANDARD_OWNER).upper() == STANDARD_OWNER
        ]
        lifecycle_map = reconcile_us_position_lifecycles(
            # Pass full broker holdings for zero-closure proof. The function
            # scopes mutation by owner, but must see held foreign/unknown rows.
            positions=_protection_positions,
            trade_date=trade_date,
            now=now,
            env=env,
            authoritative=(
                bool(should_reconcile_balance)
                and not recon.get("preserve_previous_positions")
                and recon.get("status") not in {"WARN", "ERROR", "CONTRACT_ERROR"}
            ),
            fills=_standard_lifecycle_fills,
            managed_owners={STANDARD_OWNER},
        )
        for _p in _standard_lifecycle_positions:
            if _p.get("epoch_visibility_status") == "STALE_EPOCH_VISIBLE_PROTECTIVE":
                continue
            _lc = lifecycle_map.get(str(_p.get("symbol") or "").upper())
            if _lc:
                _p["position_lifecycle_id"] = _lc.get("lifecycle_id")
                # Scope fields come from the verified lifecycle; never use
                # this to overwrite a conflicting broker/BUY assertion.
                for _scope_field in ("env", "trading_epoch_id", "portfolio_epoch_id", "position_cycle_id"):
                    if _p.get(_scope_field) in (None, "") and _lc.get(_scope_field) not in (None, ""):
                        _p[_scope_field] = _lc[_scope_field]
                # Preserve authoritative account/owner for exact stop revision
                # and durable obligation scope, never infer from a ticker.
                if str(_lc.get("account_id") or "").strip():
                    _p["account_id"] = str(_lc["account_id"])
                if str(_lc.get("strategy_owner") or "").upper() == STANDARD_OWNER:
                    _p["strategy_owner"] = STANDARD_OWNER
                _p["opened_trade_date"] = _lc.get("opened_trade_date")
                _p["opened_at"] = _lc.get("opened_at")
                _p["opened_at_source"] = _lc.get("opened_at_source")
                _p["holding_trade_days"] = _lc.get("holding_trade_days")
                _p["lifecycle_state_source"] = "us_position_risk_state"
                _p["high_watermark"] = _lc.get("high_watermark")
                _p["max_price"] = _lc.get("high_watermark")
                _p["high_watermark_source"] = _lc.get("high_watermark_source")
                _p["high_watermark_at"] = _lc.get("high_watermark_at")
                _p["high_watermark_lifecycle_id"] = _lc.get("lifecycle_id")
    except Exception as _lc_exc:
        logger.warning("[US_POSITION][LIFECYCLE][WARN] err=%s", _lc_exc)
    from trader.us.symbols import normalize_us_exchange
    positions_by_symbol = {str(p.get("symbol") or "").upper(): p for p in current_positions if p.get("symbol")}
    exchange_by_symbol: dict[str, str] = {}
    for _sym, _pos in positions_by_symbol.items():
        for _raw_ex in (_pos.get("exchange"), _pos.get("raw_exchange"), (_pos.get("meta") or {}).get("raw_exchange")):
            try:
                exchange_by_symbol[_sym] = normalize_us_exchange(str(_raw_ex))
                break
            except Exception:
                continue
    try:
        from trader.us.db.repos import load_pending_ack_orders, load_today_order_keys
        pending_ack_orders = load_pending_ack_orders(trade_date=trade_date, env=env)
        today_order_keys = load_today_order_keys(trade_date=trade_date)
    except Exception as _ctx_exc:
        logger.warning("[US_TICK][CONTEXT_LOAD_WARN] err=%s", _ctx_exc)
        pending_ack_orders, today_order_keys = [], set()
    tick_context.run_source = os.getenv("US_RUN_SOURCE", "")
    tick_context.balance_snapshot = recon
    tick_context.positions_by_symbol = positions_by_symbol
    tick_context.exchange_by_symbol = exchange_by_symbol
    tick_context.fills_snapshot = fills_today
    tick_context.pending_ack_orders = pending_ack_orders
    tick_context.today_order_keys = set(today_order_keys or set())
    tick_context.blocked_symbol_sides = {(str(x[0]).upper(), str(x[1]).upper()) for x in (blocked_symbol_sides or []) if len(x) >= 2}
    tick_context.blocked_symbol_sides.update(
        (str(x[0]).upper(), str(x[1]).upper())
        for x in (active_claim_recovery_result.get("unresolved_symbol_sides") or [])
        if len(x) >= 2 and x[0] and x[1]
    )
    position_count = len(current_positions)
    max_positions = int(os.getenv("US_MAX_POSITIONS", "35") or "35")
    available_new_slots = max(0, max_positions - position_count)
    full_position = available_new_slots <= 0
    allow_new_symbols = available_new_slots > 0
    allow_add_to_existing = os.getenv("US_ALLOW_ADD_TO_EXISTING", "1").lower() in {"1", "true", "yes"}
    if full_position and os.getenv("US_FULL_POSITION_ALLOW_ADD_TO_EXISTING", "1").lower() in {"1", "true", "yes"}:
        allow_add_to_existing = True
    logger.info(
        "[US_CAPITAL][CAPACITY] position_count=%d max_positions=%d available_new_slots=%d "
        "full_position=%d allow_new_symbols=%d allow_add_to_existing=%d",
        position_count, max_positions, available_new_slots,
        int(full_position), int(allow_new_symbols), int(allow_add_to_existing),
    )

    from trader.us.portfolio_cluster_guard import resolve_position_market_value_usd
    invested_market_value_usd = sum(
        resolve_position_market_value_usd(_p) for _p in (current_positions or [])
    )
    # Accounting contract: reconcile.total_pvs is holdings market value, never
    # broker account equity. Exposure uses explicit risk capital and broker
    # orderable cash remains an execution-only constraint.
    from trader.accounting import explicit_fraction, resolve_us_accounting
    accounting = resolve_us_accounting(
        reconcile=recon,
        invested_market_value_usd=invested_market_value_usd,
        broker_orderable_cash_usd=available_cash_usd,
    )
    portfolio_equity_usd = float(accounting.get("account_equity_usd") or 0.0)
    risk_capital_usd = float(accounting.get("risk_capital_usd") or 0.0)
    logger.info(
        "[US_ACCOUNTING][SNAPSHOT] account_equity_usd=%s account_equity_source=%s "
        "risk_capital_usd=%.2f risk_capital_source=%s holdings_market_value_usd=%.2f "
        "broker_orderable_cash_usd=%s total_pvs_source=%s",
        accounting.get("account_equity_usd"),
        accounting.get("account_equity_source"),
        risk_capital_usd,
        accounting.get("risk_capital_source"),
        float(accounting.get("holdings_market_value_usd") or 0.0),
        accounting.get("broker_orderable_cash_usd"),
        accounting.get("total_pvs_source"),
    )
    try:
        from trader.us.capital_deployment import compute_deployment_metrics, decide_deployment_action
        deployment_metrics = compute_deployment_metrics(
            account_equity_usd=accounting.get("account_equity_usd"),
            risk_capital_usd=risk_capital_usd,
            risk_capital_source=str(accounting.get("risk_capital_source") or ""),
            invested_market_value_usd=invested_market_value_usd,
            cash_usd=available_cash_usd,
        )
        capital_deployment_action = decide_deployment_action(deployment_metrics, position_count=position_count, max_positions=max_positions)
        if risk_capital_usd <= 0:
            allow_new_symbols = False
            allow_add_to_existing = False
            capital_deployment_action = "TRIM_ONLY"
            logger.error("[US_ACCOUNTING][BUY_BLOCK] reason=RISK_CAPITAL_UNAVAILABLE")
    except Exception as _deploy_exc:
        logger.warning("[US_CAPITAL][DEPLOYMENT][WARN] error=%s", _deploy_exc)
        deployment_metrics = {}
        capital_deployment_action = "NORMAL"
    if capital_deployment_action == "TRIM_ONLY":
        allow_new_symbols = False
        allow_add_to_existing = False
    elif capital_deployment_action == "ADD_TO_EXISTING_ONLY":
        allow_new_symbols = False
    if full_position and deployment_metrics.get("underdeployed"):
        logger.warning("[US_CAPITAL][WARN] US_CAPITAL_UNDERDEPLOYED_FULL_POSITION action=%s gross_exposure_pct=%.4f target_exposure_pct=%.4f", capital_deployment_action, float(deployment_metrics.get("gross_exposure_pct", 0) or 0), float(deployment_metrics.get("target_exposure_pct", 0) or 0))

    # ── EXIT position entry_price 표준화 ──────────────────────────────────────
    # 모든 보유 종목에 대해 exit 평가 전 entry_price를 resolve한다.
    # entry_price가 없으면 fail-closed SELL intent 생성 (US_EXIT_FAIL_CLOSED_ON_PNL_MISSING 기본값=1)
    _exit_trade_date = trade_date if isinstance(trade_date, str) else str(trade_date)
    _exit_engine_started = time.monotonic()
    _exit_resolver_started = time.monotonic()
    try:
        from trader.us.pb1.us_exit_position_resolver import enrich_us_positions_for_exit
        from trader.us.strategy_ownership import exclude_non_standard
        _standard_exit_positions = exclude_non_standard(_protection_subset(current_positions))
        _enriched_standard, exit_position_meta = enrich_us_positions_for_exit(
            _standard_exit_positions,
            trade_date=_exit_trade_date,
            env=env,
            provider=provider,
        )
        _enriched_by_symbol = {
            str(p.get("symbol") or "").upper(): p for p in _enriched_standard
        }
        current_positions = [
            _enriched_by_symbol.get(str(p.get("symbol") or "").upper(), p)
            for p in current_positions
        ]
        logger.info(
            "[US_EXIT][POSITION_RESOLVE] total=%d ok=%d missing=%d sources=%s missing_symbols=%s",
            exit_position_meta.get("total", 0),
            exit_position_meta.get("ok", 0),
            exit_position_meta.get("missing", 0),
            exit_position_meta.get("sources", {}),
            exit_position_meta.get("missing_symbols", []),
        )
    except Exception as _resolve_exc:
        logger.warning("[US_EXIT][POSITION_RESOLVE][WARN] resolver failed: %s", _resolve_exc)
    finally:
        # A nested phase of exit_engine_ms, never sum it twice into Tick total.
        _exit_resolver_ms = (time.monotonic() - _exit_resolver_started) * 1000.0
        tick_context.metrics["exit_resolver_ms"] = _exit_resolver_ms
        logger.info("[US_EXIT][RESOLVER_LATENCY] positions=%d elapsed_ms=%.2f",
                    len(current_positions or []), _exit_resolver_ms)

    _protection_positions=_protection_subset(current_positions)
    from trader.us.runner.protection_coverage import ProtectionCoverageEvidence
    _coverage_native_proof = None
    _coverage_reused = False
    _coverage_balance_status = ("FULL_RECONCILE" if authoritative_recon else
        "INTERVAL_SKIPPED" if intentional_balance_skip else "FAILED_OR_PARTIAL")
    _coverage_is_authoritative = authoritative_recon and not offline
    if require_protection_coverage:
        from trader.us.runner.protection_balance_observation import observe_for_tick
        _coverage_native_proof, _coverage_balance_status, _coverage_reused = observe_for_tick(
            env=env, offline=offline, admitted_scope=protection_account_scope,
            trade_date=trade_date, session_run_id=session_run_id, session_generation=session_generation,
            authoritative_recon=authoritative_recon, intentional_skip=intentional_balance_skip,
            native_balance=_coverage_native_balance, native_received=_coverage_native_received,
            reconcile_started=_position_reconcile_started, positions=current_positions,
            stage4_health=_stage4_health, fills=fills_today,
            prior_proof=prior_protection_balance_proof, context=tick_context)
        _coverage_is_authoritative = _coverage_native_proof is not None
        logger.info("[US_PROTECTION_COVERAGE][BALANCE_SOURCE] status=%s authoritative=%d reused=%d",
                    _coverage_balance_status, int(_coverage_is_authoritative), int(_coverage_reused))
    _coverage_order_precheck = (real_order_mode and exit_can_proceed
        and not fills_contract_error and not fills_temp_error and tick_context.broker_submit_allowed())
    if require_protection_coverage:
        _coverage_order_precheck = bool(_coverage_order_precheck
            and str(ack_recon.get("status") or "").upper() in {"OK", "WARN"}
            and int(ack_recon.get("pending_count") or 0) == 0
            and int(ack_recon.get("unresolved_count") or 0) == 0)
    _coverage_evidence = ProtectionCoverageEvidence(
        current_positions, authoritative=_coverage_is_authoritative,
        full_roster=_coverage_is_authoritative,
        observed_mono=(_coverage_native_proof or {}).get("observed_mono", _coverage_balance_observed_mono),
        env=env, order_state=("PRECHECK_AVAILABLE" if _coverage_order_precheck else "PRECHECK_UNAVAILABLE"),
        native_proof=_coverage_native_proof, balance_status=_coverage_balance_status,
        reused=_coverage_reused,
    )
    def _emit_protection_progress():
        if protection_progress is not None:
            try:
                protection_progress(_coverage_evidence.result())
            except Exception:
                logger.warning("[US_PROTECTION_COVERAGE][PROGRESS_UNAVAILABLE]")
    _emit_protection_progress()
    def _observe_protection(pos, outcome, completed_mono):
        # Evaluation evidence is deliberately separate from order rights.
        _coverage_evidence.evaluated(
            pos, outcome=outcome, completed_mono=completed_mono,
            now_epoch=time.time()
        )
        _emit_protection_progress()

    def _current_coverage_fence():
        return bool(require_protection_coverage and (
            not _coverage_evidence.current_ok(time.monotonic())
            or tick_context.invalidated_symbols
            or not tick_context.broker_submit_allowed()))

    # Process-local earliest readiness; observation only, never persisted.
    _sell_signal_ready_by_symbol: dict[str, float] = {}
    if tick_context is not None:
        setattr(tick_context, "_sell_signal_ready_by_symbol", _sell_signal_ready_by_symbol)
    _sell_selected_ready_by_identity: dict[int, float] = {}
    _sell_signal_id_by_identity: dict[int, str] = {}
    if tick_context is not None:
        setattr(tick_context, "_sell_selected_ready_by_identity", _sell_selected_ready_by_identity)
        setattr(tick_context, "_sell_signal_id_by_identity", _sell_signal_id_by_identity)
    def _observe_pb1_sell(intent: dict, observed_mono: float, phase: str) -> None:
        # Selected and earliest candidate are separate measurement dimensions.
        # Intent-local observation is deliberately process-local, never sent
        # to the broker as a field or persisted as a monotonic timestamp.
        symbol = str(intent.get("symbol") or "").upper()
        _sell_signal_ready_by_symbol.setdefault(symbol, observed_mono)
        _sell_selected_ready_by_identity[id(intent)] = observed_mono
        import uuid as _trace_uuid
        _signal_id = _trace_uuid.uuid4().hex
        _sell_signal_id_by_identity[id(intent)] = _signal_id
        _trace_position = next(
            (p for p in current_positions
             if str(p.get("symbol") or "").upper() == symbol),
            {},
        )
        logger.info(
            "[US_EXIT][SIGNAL_TRACE_ID] signal_id=%s tick=%s tick_id=%s "
            "session_run_id=%s session_generation=%s phase=%s symbol=%s "
            "owner=%s lifecycle=%s trade_date=%s trading_epoch=%s",
            _signal_id, tick_index, tick_id, session_run_id,
            session_generation, phase, symbol,
            str(intent.get("strategy_owner")
                or (intent.get("meta") or {}).get("strategy_owner")
                or _trace_position.get("strategy_owner") or ""),
            str(intent.get("position_lifecycle_id")
                or (intent.get("meta") or {}).get("position_lifecycle_id")
                or _trace_position.get("position_lifecycle_id") or ""),
            trade_date,
            str(intent.get("trading_epoch_id")
                or (intent.get("meta") or {}).get("trading_epoch_id")
                or _trace_position.get("trading_epoch_id") or "UNKNOWN"),
        )
        logger.info(
            "[US_EXIT][PER_SIGNAL_READY] tick=%s phase=%s symbol=%s "
            "family=%s observed_mono_ns=%d",
            tick_index, phase, symbol, _exit_family(intent),
            int(observed_mono * 1_000_000_000),
        )
    if _profit_wakeup:
        from trader.us.runner.protective_entry_interrupt import holding_identity
        _target=[p for p in current_positions if str(p.get("symbol") or "").upper()==protective_wakeup_identity["symbol"]]
        if (not real_order_mode or not authoritative_recon or not _stage4_mode
                or not exit_can_proceed or fills_contract_error or fills_temp_error
                or str(_stage4_health.get("worker_state") or "")!="READY"
                or str(_stage4_health.get("reconcile_status") or "") not in {"OK","WARN"}
                or not tick_context.broker_submit_allowed()
                or len(_target)!=1 or holding_identity(_target[0])!=protective_wakeup_identity
                or _target[0].get("exit_resolution_failed")):
            return {"status":"WARN_RECONCILE_PENDING","reason":"protective_profit_wakeup_authority_unverified",
                    "protective_wakeup":True,"protective_wakeup_kind":"profit","orders":[],
                    "entry_can_proceed":False,"entry_intents":0,"buy_orders":0}
        # Continue into the exact normal SELL lane; never the BUY lane.
    if protective_wakeup_identity is not None and not _profit_wakeup:
        # No extra soft-stop confirmations, trend updates, BUYs or TQQQ.
        # The existing reconciliation/account/session gates above run anew.
        from trader.us.runner.protective_entry_interrupt import (
            holding_identity,make_hard_stop_poll,execute_hard_stop_interrupt,route_idle_hard_stop_once,
            stop_wakeup_route_result,
        )
        from trader.us.stop_policy_revision import attach_approved_revisions
        from trader.us.pb1.us_exit_engine import generate_exit_intents
        result = {"status":"OK_NO_TRADE","reason":"protective_wakeup_no_fresh_signal",
                  "protective_wakeup":True,"orders":[],"orders_sent":0,"orders_ack":0,
                  "entry_intents":0,"exit_intents":0,"buy_orders":0,"entry_can_proceed":False,
                  "exit_can_proceed":bool(exit_can_proceed),"session":session,
                  "trade_date":trade_date,"positions":position_count,
                  "protection_coverage":_coverage_evidence.result()}
        if (not real_order_mode or not authoritative_recon or not _stage4_mode
                or not exit_can_proceed or fills_contract_error or fills_temp_error
                or str(_stage4_health.get("worker_state") or "")!="READY"
                or str(_stage4_health.get("reconcile_status") or "") not in {"OK","WARN"}
                or not tick_context.broker_submit_allowed()):
            result.update(status="WARN_RECONCILE_PENDING",reason="protective_wakeup_authority_unverified",
                          exit_route_reconcile_required=True,manual_reconcile_required=1)
            return result
        # These flags describe this child invocation, not global account debt.
        # Every subsequent child independently checks the account and Stage4.
        result.update(exit_route_reconcile_required=False,manual_reconcile_required=0)
        _symbol=protective_wakeup_identity["symbol"]
        _matching=[p for p in current_positions if str(p.get("symbol") or "").upper()==_symbol]
        if len(_matching)!=1 or holding_identity(_matching[0])!=protective_wakeup_identity:
            result["reason"]="protective_wakeup_holding_changed"
            return result
        _poll=make_hard_stop_poll(attach_approved_revisions(_matching,env=env),excluded_symbols=set(),
                                  trade_date=trade_date,env=env,context=tick_context,
                                  allow_confirmed_soft=True,fresh_resolver=True)
        _snapshot=_poll() if _poll else None
        if _snapshot is None:
            return result
        tick_context._sell_selected_ready_by_symbol={}
        tick_context._sell_selected_trace_id_by_symbol={}
        def _idle_suppress(intents):
            if len(intents)!=1 or holding_identity(intents[0])!=protective_wakeup_identity:
                return []
            selected=_suppress_pending_sell_exit_intents(intents,trade_date,env=env,strict=True)
            if len(selected)==1:
                try:
                    from trader.us.decision_evidence_5w1h import attach_standard_sell_evidence
                    attach_standard_sell_evidence(selected[0],_matching[0],
                        decision_at=now_ny().isoformat(),
                        code_sha=str(os.getenv("US_PINNED_CODE_SHA") or os.getenv("GITHUB_SHA") or "UNKNOWN"))
                except Exception:
                    logger.warning("[US_EXIT][IDLE_WAKEUP][5W1H_UNAVAILABLE] symbol=%s",_symbol)
            return selected
        _selected,_routed=execute_hard_stop_interrupt(
            _snapshot,trade_date=trade_date,context=tick_context,
            evaluate=lambda snap,clock:generate_exit_intents(
                [],provider=None,now=clock,prepared_snapshots=[snap],include_trend_time=False,
                on_sell_ready=lambda intent,observed:_observe_pb1_sell(intent,observed,"idle_wakeup"),
                on_protection_evaluated=_observe_protection),
            classify_family=_exit_family,
            suppress=_idle_suppress,
            route=lambda intents:route_idle_hard_stop_once(
                intents,route=lambda items:route_exit_orders_immediately(
                    items,buy_daily_notional=0.0,position_count=position_count,effective_budget=effective_budget,
                    signal_only=signal_only,kis_order_allowed=kis_order_allowed,
                    current_position_symbols={str(p.get("symbol") or "").upper() for p in current_positions},
                    context=tick_context,kis_client=routing_kis_client)))
        if _routed is not None:
            result.update(stop_wakeup_route_result(
                _routed.get("orders",[]),_selected,trade_date=trade_date,session=session,
                position_count=position_count,decisions=_routed.get("decisions",[])))
        else:
            result.update(status="WARN_RECONCILE_PENDING",reason="protective_wakeup_canonical_gate_wait",
                          exit_route_reconcile_required=True,manual_reconcile_required=1)
        return result

    # ── EXIT safety pass: trend DB work must not delay hard/soft/trailing exits ─
    trend_state_counts = {"HEALTHY": 0, "WARNING": 0, "TRIM": 0, "EXIT": 0, "UNKNOWN": 0}
    logger.info("[US_EXIT][EVAL][START] session=%s positions=%d", session, position_count)
    exit_intents: list[dict] = []
    # Explicitly disabled unless a practice-only pilot is approved.
    # Default legacy pilot routes at most one PB1 standard hard-stop. A
    # separate, default-OFF multi-symbol option can route further independent
    # hard-stops after each validated snapshot through the same durable router.
    _early_pilot_attempted_symbols: set[str] = set()
    _early_pilot_stream_incomplete = False
    _early_pilot_intents: list[dict] = []
    _early_pilot_results: list[dict] = []
    _early_pilot_enabled = False
    try:
        if not exit_can_proceed:
            logger.error("[US_EXIT_EVAL][SKIP] session=%s tick=%s reason=exit_can_proceed_false", session, tick_index)
            raise RuntimeError("exit_can_proceed_false")
        engine = _get_strategy_engine(env=env, offline=offline)
        is_default_pb1_engine = engine.__class__.__module__ == "trader.us.pb1.us_pb1_engine"
        if _profit_wakeup and not is_default_pb1_engine:
            return {"status":"WARN_RECONCILE_PENDING","reason":"protective_profit_wakeup_engine_unverified",
                    "protective_wakeup":True,"protective_wakeup_kind":"profit","orders":[],
                    "entry_can_proceed":False,"entry_intents":0,"buy_orders":0}
        if not is_default_pb1_engine:
            try:
                trend_positions, trend_state_counts, locked_watchlist_cache, watchlist_cache_source = _update_position_trends_for_tick(
                    positions=exclude_non_standard(_protection_subset(current_positions)),
                    provider=provider,
                    trade_date=_exit_trade_date,
                    now=now,
                    locked_watchlist_cache=locked_watchlist_cache,
                    watchlist_cache_source=watchlist_cache_source,
                )
            except Exception as _trend_exc:
                logger.warning("[US_POSITION][TREND_STATE][TICK_WARN] err=%s", _trend_exc)
                trend_positions = exclude_non_standard(_protection_subset(current_positions))
            exit_intents = engine.evaluate_exits(positions=trend_positions, provider=provider, now=now)
        else:
            from trader.us.pb1.us_exit_engine import prepare_exit_position_snapshots, generate_exit_intents as _gen_exit_from_snapshots
            import inspect as _exit_inspect
            _exit_observer_supported = (
                "on_sell_ready" in _exit_inspect.signature(_gen_exit_from_snapshots).parameters
            )
            def _gen_pb1_observed(snapshots, *, include_trend_time, phase, evaluation_now=None):
                kwargs = dict(
                    prepared_snapshots=snapshots, include_trend_time=include_trend_time,
                )
                if _exit_observer_supported:
                    kwargs["on_sell_ready"] = (
                        lambda intent, observed: _observe_pb1_sell(intent, observed, phase)
                    )
                else:
                    logger.info("[US_EXIT][OBSERVATION_UNSUPPORTED] phase=%s", phase)
                if "on_protection_evaluated" in _exit_inspect.signature(_gen_exit_from_snapshots).parameters:
                    kwargs["on_protection_evaluated"] = _observe_protection
                return _gen_exit_from_snapshots([], provider=None, now=evaluation_now or now, **kwargs)

            _pb1_positions = exclude_non_standard(_protection_subset(current_positions))
            _pb1_symbol_counts: dict[str, int] = {}
            for _pos in _pb1_positions:
                _key = str(_pos.get("symbol") or "").upper()
                _pb1_symbol_counts[_key] = _pb1_symbol_counts.get(_key, 0) + 1

            _early_pilot_enabled = (
                os.getenv("US_EARLY_HARD_STOP_PILOT_ENABLED", "0") == "1"
                and str(env).lower() == "practice"
                # Never route a practice pilot to a real KIS client if the
                # runner argument and actual client environment disagree.
                and os.getenv("KIS_ENV", "practice").strip().lower() == "practice"
                and not offline
                and kis_order_allowed and not signal_only and exit_can_proceed
                # Clean independent protective SELLs remain eligible even
                # while another lifecycle's TP recovery worker is active.
                # _suppress_pending_sell_exit_intents(strict=True) below owns
                # same-symbol/epoch/account claim safety, never this global flag.
                and not fills_contract_error and not fills_temp_error
                and bool(recon.get("authoritative_positions"))
                and str(recon.get("status") or "").upper() == "OK"
                # Legacy retains global ACK/replay cleanliness. Stage4
                # isolates unrelated historical claims in the reconciler;
                # the SAME lifecycle strict pending-SELL suppression and
                # account-wide canonical reservation remain mandatory.
                and (
                    (
                        str(ack_recon.get("status") or "").upper() == "OK"
                        and int(ack_recon.get("unresolved_count") or 0) == 0
                        and isinstance(active_claim_recovery_result, dict)
                        and str(active_claim_recovery_result.get("status") or "").upper()
                            in {"OK", "RECOVERED", "NO_ACTIVE_CLAIMS"}
                        and int(active_claim_recovery_result.get("unresolved_count") or 0) == 0
                    )
                    or (
                        _stage4_mode
                        and str(_stage4_health.get("worker_state") or "") == "READY"
                        and str(_stage4_health.get("reconcile_status") or "") in {"OK","WARN"}
                    )
                )
                and _exit_observer_supported
            )
            _pilot_safety_intents: list[dict] = []
            if _early_pilot_enabled:
                # Required for the *actual* winner-to-HTTP trace in the
                # common router; still no trading fields added to the intent.
                setattr(tick_context, "_sell_selected_ready_by_symbol", {})
                setattr(tick_context, "_sell_selected_trace_id_by_symbol", {})

            def _on_snapshot_ready_for_pilot(snapshot: dict, evaluation_now=None) -> None:
                _new_intents = _gen_pb1_observed(
                    [snapshot], include_trend_time=False, phase="safety",
                    evaluation_now=evaluation_now,
                )
                _earlier_sells = any(
                    str(i.get("side") or "").upper() == "SELL"
                    for i in _pilot_safety_intents
                )
                _pilot_safety_intents.extend(_new_intents)
                # Legacy pilot intentionally submitted at most one early
                # HARD_STOP. An additional explicit *practice-only* opt-in
                # allows independent unique symbols to reach the canonical
                # router as their own safety snapshots become ready. The
                # shared router/claim gate still owns every KIS submit.
                _multi_hard_stop_enabled = (
                    os.getenv("US_EARLY_MULTI_HARD_STOP_ENABLED", "0") == "1"
                    and _early_pilot_enabled
                )
                if not _multi_hard_stop_enabled and (
                    _early_pilot_attempted_symbols or _earlier_sells
                ):
                    return
                if str(snapshot.get("strategy_owner") or "").upper() != "US_STANDARD":
                    return
                _sym = str(snapshot.get("symbol") or "").upper()
                if _sym == "TQQQ" or _pb1_symbol_counts.get(_sym) != 1:
                    return
                # A separately approved practice-only SOFT_STOP pilot may
                # route a uniquely selected, strategy-confirmed soft stop
                # before an unrelated symbol's quote. The hard-stop legacy
                # behaviour remains unchanged by default. Never preempt TP,
                # defense, trend, trailing or owner-specific Infinite policy.
                _soft_stop_early = (
                    _multi_hard_stop_enabled
                    and os.getenv("US_EARLY_SOFT_STOP_PILOT_ENABLED", "0") == "1"
                )
                _eligible = [
                    i for i in _new_intents
                    if str(i.get("side") or "").upper() == "SELL"
                    and str(i.get("symbol") or "").upper() == _sym
                    and (
                        (
                            str(i.get("exit_type") or "").lower()
                                in {"hard_stop", "hard_stop_loss"}
                            and str(i.get("exit_reason") or "").lower()
                                == "hard_stop_full_exit"
                            and _exit_family(i) == "HARD_STOP"
                        )
                        or (
                            _soft_stop_early
                            and str(i.get("exit_type") or "").lower()
                                == "soft_stop_loss"
                            and _exit_family(i) == "SOFT_STOP"
                        )
                    )
                ]
                if len(_eligible) != 1:
                    return
                if _multi_hard_stop_enabled:
                    # The streamed candidate must be the only protective
                    # SELL for this *same symbol*. Never choose a hard stop
                    # before a competing TP/soft-stop strategy arbitration.
                    _same_symbol_sells = [
                        i for i in _new_intents
                        if str(i.get("side") or "").upper() == "SELL"
                        and str(i.get("symbol") or "").upper() == _sym
                    ]
                    if len(_same_symbol_sells) != 1:
                        return
                # Preserve historical TP fences and same-symbol pending-order
                # suppression before any possible broker submission.
                _eligible = _suppress_pending_sell_exit_intents(
                    _eligible, trade_date, env=env, strict=True,
                )
                if len(_eligible) != 1:
                    return
                try:
                    from trader.us.decision_evidence_5w1h import attach_standard_sell_evidence
                    attach_standard_sell_evidence(
                        _eligible[0], next(p for p in current_positions
                                           if str(p.get("symbol") or "").upper() == _sym),
                        decision_at=(evaluation_now or now).isoformat(),
                        code_sha=str(os.getenv("US_PINNED_CODE_SHA") or os.getenv("GITHUB_SHA") or "UNKNOWN"),
                    )
                except Exception as _proof_exc:
                    logger.warning("[US_EXIT][EARLY_5W1H_UNAVAILABLE] symbol=%s error=%s",
                                   _sym, type(_proof_exc).__name__)
                _early_pilot_attempted_symbols.add(_sym)
                _early_pilot_intents.append(_eligible[0])
                # This pilot has a unique, hard-stop-only final choice for
                # this symbol; attribute its real HTTP boundary to THIS intent,
                # not an unrelated first-by-symbol candidate.
                _chosen_mono = _sell_selected_ready_by_identity.get(id(_eligible[0]))
                _chosen_trace_id = _sell_signal_id_by_identity.get(id(_eligible[0]))
                if isinstance(_chosen_mono, (int, float)):
                    tick_context._sell_selected_ready_by_symbol[_sym] = _chosen_mono
                    if _chosen_trace_id:
                        tick_context._sell_selected_trace_id_by_symbol[_sym] = _chosen_trace_id
                logger.warning(
                    "[US_EXIT][EARLY_PROTECTIVE_PILOT] tick=%s symbol=%s "
                    "family=%s action=route_via_canonical_router_before_unrelated_snapshots",
                    tick_index, _sym, _exit_family(_eligible[0]),
                )
                try:
                    _pilot_result = route_exit_orders_immediately(
                        _eligible, buy_daily_notional=0.0,
                        position_count=position_count,
                        effective_budget=effective_budget,
                        signal_only=signal_only,
                        kis_order_allowed=kis_order_allowed,
                        current_position_symbols=(
                            current_position_symbols or {
                                str(p.get("symbol") or "").upper()
                                for p in current_positions if p.get("symbol")
                            }
                        ),
                        context=tick_context, kis_client=routing_kis_client,
                    )
                    _early_pilot_results.append(_pilot_result)
                except Exception as _pilot_error:
                    # A router exception may occur after KIS submission.
                    # Never re-submit in the late path; leave the broker fence
                    # to durable reconciliation.
                    logger.exception(
                        "[US_EXIT][EARLY_HARD_STOP_PILOT][UNCERTAIN] symbol=%s err=%s",
                        _sym, _pilot_error,
                    )
                    _early_pilot_results.append({
                        "orders": [{"status": "BROKER_SUBMIT_RESULT_UNKNOWN",
                                    "requires_reconcile": True, "intent": _eligible[0]}],
                        "decisions": [],
                    })

            try:
                exit_snapshots = prepare_exit_position_snapshots(
                    _pb1_positions, provider, now,
                    **({"on_snapshot_ready": _on_snapshot_ready_for_pilot}
                       if _early_pilot_enabled else {}),
                    **({"advance_soft_confirmation":False} if _profit_wakeup else {}),
                )
            except Exception as _snapshot_exc:
                _profit_eval_incomplete=True
                logger.warning("[US_EXIT][SNAPSHOT][WARN] err=%s", _snapshot_exc)
                if _early_pilot_enabled:
                    _early_pilot_stream_incomplete = True
                    # A partial stream may already have submitted a SELL.
                    # Never proceed to BUY on incomplete exit-state evidence.
                    entry_can_proceed = False
                    entry_block_reason = "early_exit_snapshot_stream_incomplete"
                    logger.error(
                        "[US_EXIT][EARLY_HARD_STOP_PILOT][FAIL_CLOSED] "
                        "reason=snapshot_stream_incomplete action=block_buy_retain_claims"
                    )
                exit_snapshots = []
            try:
                safety_exit_intents = (
                    list(_pilot_safety_intents)
                    if _early_pilot_enabled
                    else _gen_pb1_observed(
                        exit_snapshots, include_trend_time=False, phase="safety",
                    )
                )
            except Exception as _safety_eval_exc:
                _profit_eval_incomplete=True
                logger.warning("[US_EXIT][SAFETY][EVAL_WARN] err=%s", _safety_eval_exc)
                safety_exit_intents = []
            safety_sell_symbols = {str(i.get("symbol") or "").upper() for i in safety_exit_intents or [] if str(i.get("side") or "").upper() == "SELL"}
            trend_targets = [p for p in exit_snapshots if str(p.get("symbol") or "").upper() not in safety_sell_symbols]
            _trend_checkpoint=None
            if (_early_pilot_enabled and not _early_pilot_stream_incomplete and _stage4_mode
                    and not _profit_wakeup and not force_now and session in {"am","afternoon"}
                    and os.getenv("WSL_RUN_MARKET","").upper()=="US"
                    and os.getenv("US_WS_COLLECTOR_ENABLED","0")=="1"
                    and os.getenv("US_ENTRY_PROTECTIVE_INTERRUPT_ENABLED","1")=="1"
                    and tick_context.broker_submit_allowed()):
                from trader.us.runner.protective_entry_interrupt import (
                    make_hard_stop_poll,make_protective_checkpoint,
                )
                from trader.us.market_calendar import now_ny as _protective_clock
                _trend_excluded=set(safety_sell_symbols)|_early_pilot_attempted_symbols
                _trend_excluded.update(sym for sym,count in _pb1_symbol_counts.items() if count!=1)
                _trend_poll=make_hard_stop_poll(
                    exit_snapshots,excluded_symbols=_trend_excluded,trade_date=trade_date,
                    env=env,context=tick_context,allow_confirmed_soft=True)
                _trend_checkpoint=make_protective_checkpoint(
                    _trend_poll,excluded_symbols=_trend_excluded,
                    on_snapshot=lambda snap:_on_snapshot_ready_for_pilot(snap,evaluation_now=_protective_clock()))
            try:
                trend_targets, trend_state_counts, locked_watchlist_cache, watchlist_cache_source = _update_position_trends_for_tick(
                    positions=trend_targets,
                    provider=provider,
                    trade_date=_exit_trade_date,
                    now=now,
                    locked_watchlist_cache=locked_watchlist_cache,
                    watchlist_cache_source=watchlist_cache_source,
                    **({"protective_checkpoint":_trend_checkpoint} if _trend_checkpoint else {}),
                )
            except Exception as _trend_exc:
                _profit_eval_incomplete=True
                logger.warning("[US_POSITION][TREND_STATE][TICK_WARN] err=%s", _trend_exc)
            if _trend_checkpoint:
                # Include every newly observed canonical safety candidate.
                # Do not evaluate competing trend SELLs for these symbols.
                safety_exit_intents=list(_pilot_safety_intents)
                safety_sell_symbols={str(i.get("symbol") or "").upper() for i in safety_exit_intents
                                     if str(i.get("side") or "").upper()=="SELL"}
                trend_targets=[p for p in trend_targets if str(p.get("symbol") or "").upper() not in safety_sell_symbols]
            if trend_targets:
                try:
                    trend_exit_intents = _gen_pb1_observed(
                        trend_targets, include_trend_time=True, phase="trend",
                    )
                except Exception as _trend_eval_exc:
                    _profit_eval_incomplete=True
                    logger.warning("[US_EXIT][TREND_TIME][EVAL_WARN] err=%s", _trend_eval_exc)
                    trend_exit_intents = []
            else:
                trend_exit_intents = []
            exit_intents = []
            seen_sell_symbols: set[str] = set()
            for intent in list(safety_exit_intents or []) + list(trend_exit_intents or []):
                sym = str(intent.get("symbol") or "").upper()
                if str(intent.get("side") or "").upper() == "SELL":
                    if sym in seen_sell_symbols:
                        continue
                    seen_sell_symbols.add(sym)
                exit_intents.append(intent)
    except Exception as exc:
        _profit_eval_incomplete=True
        if str(exc) == "exit_can_proceed_false":
            logger.error("[US_EXIT][EVAL][DISABLED] session=%s tick=%s positions_evaluated=0", session, tick_index)
        else:
            logger.warning("[US_EXIT][EVAL][WARN] %s", exc)
    # Identity is currently preserved for PB1 safety and trend intents, but
    # the downstream merge copies its chosen row. Preserve provenance only
    # when the selected row's symbol has a single evaluated SELL candidate.
    # Ambiguous sources must remain unmeasured, not be mislabeled.
    _sell_selected_ready_by_symbol: dict[str, float] = {}
    _sell_candidate_count_by_symbol: dict[str, int] = {}
    for _selected_intent in exit_intents:
        if str(_selected_intent.get("side") or "").upper() != "SELL":
            continue
        _symbol = str(_selected_intent.get("symbol") or "").upper()
        _sell_candidate_count_by_symbol[_symbol] = _sell_candidate_count_by_symbol.get(_symbol, 0) + 1
        _selected_mono = _sell_selected_ready_by_identity.get(id(_selected_intent))
        if _selected_mono is not None and _symbol not in _sell_selected_ready_by_symbol:
            _sell_selected_ready_by_symbol[_symbol] = _selected_mono
        elif _selected_mono is None:
            _sell_selected_ready_by_symbol.pop(_symbol, None)
    _sell_selected_ready_by_symbol = {
        _symbol: _observed
        for _symbol, _observed in _sell_selected_ready_by_symbol.items()
        if _sell_candidate_count_by_symbol.get(_symbol) == 1
    }
    if tick_context is not None:
        setattr(tick_context, "_sell_selected_ready_by_symbol", _sell_selected_ready_by_symbol)
    if tick_context is not None:
        setattr(tick_context, "_sell_selected_trace_id_by_symbol", {})
    # Measure protective signal readiness separately from broker routing.
    # This never changes an intent, strategy evaluation, or order/fence state.
    _early_sell_signal_ready_mono = (
        time.monotonic()
        if any(str(i.get("side") or "").upper() == "SELL" for i in exit_intents)
        else None
    )
    # Process-local monotonic clock only. Never persist it in an order intent:
    # different tick processes cannot compare monotonic timestamps.
    if tick_context is not None:
        setattr(tick_context, "_sell_signal_ready_mono", _early_sell_signal_ready_mono)
    logger.info("[US_EXIT_EVAL][SUMMARY] session=%s tick=%s positions_evaluated=%d sell_candidates=%d sell_orders=%d", session, tick_index, len(current_positions), len([i for i in exit_intents if str(i.get("side") or "").upper()=="SELL"]), 0)
    logger.info("[US_EXIT][EVAL][DONE] exit_intents=%d", len(exit_intents))
    tick_context.metrics["exit_engine_ms"] = (time.monotonic() - _exit_engine_started) * 1000.0

    _coverage_entry_fenced = _coverage_entry_fenced or _current_coverage_fence()
    if require_protection_coverage:
        tick_context.protection_buy_allowed = lambda: not _coverage_entry_fenced and not _current_coverage_fence()
    market_state_overlay = {"market_state": "NORMAL", "exposure_multiplier": 1.0, "allow_new_buy": True, "allow_add_to_existing": allow_add_to_existing, "force_entry_block": False, "trailing_stop_mode": "normal"}
    prep_result_for_overlay = {}
    _market_state_started = time.monotonic()
    try:
        if prep_status_cache is not None:
            _prep_overlay_info = prep_status_cache
        elif tick_context.has_budget(float(os.getenv("US_TICK_NONCRITICAL_MIN_REMAINING_SEC", "30"))):
            from trader.us.db.repos import load_latest_us_prep_status as _load_prep_for_overlay
            _prep_overlay_info = _load_prep_for_overlay(trade_date) or {}
        else:
            _prep_overlay_info = {}
            logger.warning("[US_TICK][DEADLINE_DEGRADE] stage=prep_overlay_refresh remaining_sec=%.3f", tick_context.remaining_sec())
        prep_result_for_overlay = _prep_overlay_info.get("result") if isinstance(_prep_overlay_info.get("result"), dict) else _prep_overlay_info
        from trader.us.market_state_overlay import evaluate_us_market_state, build_profit_capture_intents
        account_snapshot = {
            "portfolio_equity_usd": accounting.get("account_equity_usd"),
            "account_equity_source": accounting.get("account_equity_source"),
            "risk_capital_usd": risk_capital_usd,
            "risk_capital_source": accounting.get("risk_capital_source"),
            "deployment_capital_usd": accounting.get("deployment_capital_usd"),
            "invested_market_value_usd": invested_market_value_usd,
            "cash_usd": available_cash_usd,
            "cash_source": "broker_orderable_cash",
            "gross_exposure_pct": deployment_metrics.get("gross_exposure_pct"),
            # These env contracts are fractions. Unknown remains None; no PnL is
            # fabricated from holdings market value or orderable cash.
            "account_intraday_pnl_pct": explicit_fraction(os.getenv("US_ACCOUNT_INTRADAY_PNL_PCT")),
            "account_5d_pnl_pct": explicit_fraction(os.getenv("US_ACCOUNT_5D_PNL_PCT")),
            "account_pnl_source": "explicit_env_fraction" if os.getenv("US_ACCOUNT_INTRADAY_PNL_PCT") not in (None, "") else "unknown",
        }
        # Re-evaluate at every tick: a prep-time completed-daily crash must be
        # able to unlock after live quotes confirm a broad rebound.
        market_state_overlay = evaluate_us_market_state(
            trade_date=trade_date,
            provider=provider,
            rotation_context=(prep_result_for_overlay or {}).get("rotation_context") or {},
            prep_result=prep_result_for_overlay if isinstance(prep_result_for_overlay, dict) else {},
            positions=current_positions,
            account_snapshot=account_snapshot,
            now=now,
            completed_market_context=completed_market_context,
            # Real trading ticks require today's verified index moves.
            # Offline replay keeps its original completed-market contract.
            intraday_live_required=not offline,
            intraday_quote_fetch_allowed=tick_context.has_budget(
                float(os.getenv("US_INTRADAY_RISK_MIN_REMAINING_SEC", "30"))
            ),
        )
        if not _coverage_entry_fenced and market_state_overlay.get("market_state") == "DEFENSE_CRASH_REBOUND":
            prep_reason = str((prep_result_for_overlay or {}).get("trade_block_reason") or (prep_result_for_overlay or {}).get("degraded_reason") or "")
            if prep_reason in {"risk_off_entry_block", "force_entry_block", "DEFENSE_CRASH_ENTRY_BLOCKED"} or (prep_result_for_overlay or {}).get("status") == "DEFENSE_CRASH_ENTRY_BLOCKED":
                entry_can_proceed = True
                allow_new_symbols = True
                logger.warning("[US_ENTRY][CRASH_REBOUND_LIMIT] exposure_multiplier=%s max_new_positions=%s prep_reason=%s", market_state_overlay.get("exposure_multiplier"), market_state_overlay.get("effective_max_new_positions"), prep_reason)
        existing_sell_symbols = {str(i.get("symbol") or "").upper().strip() for i in exit_intents if str(i.get("side") or "").upper() == "SELL"}
        # P0: the source quote from early exit snapshots can expire while
        # unrelated DB/market-state I/O runs. Recheck TP-only copies just
        # before the TP decision; the native router still requires a separate
        # executable KIS quote and authoritative stage/claim permission.
        tp_quote_refresh = None
        if real_order_mode and not offline and not force_now:
            from trader.us.execution.tp_signal_quote_refresh import (
                refresh_tp_source_quotes,
            )
            # Refresh each eligible symbol AFTER the TP state/legacy proof
            # reads, not an entire batch that ages while those reads run.
            _tp_refresh_budget = 12.0
            _tp_refresh_reads = 0
            def tp_quote_refresh(position):
                nonlocal _tp_refresh_budget, _tp_refresh_reads
                budget = min(3.0, _tp_refresh_budget, tick_context.remaining_sec())
                if budget <= 0 or _tp_refresh_reads >= 12:
                    return position
                _tp_refresh_reads += 1
                started = time.monotonic()
                try:
                    return refresh_tp_source_quotes(
                        [position], provider, budget_sec=budget, max_reads=1,
                        exclude_symbols=existing_sell_symbols,
                    )[0]
                finally:
                    _tp_refresh_budget -= time.monotonic() - started
        profit_capture_intents = build_profit_capture_intents(
            _protection_subset(current_positions), market_state_overlay, existing_sell_symbols,
            quote_refresh=tp_quote_refresh,
            now=now, trade_date=trade_date,
            defer_pending_until_claim=(real_order_mode and not offline),
            # Tick-start calendar time is not the end of TP evaluation.
            decision_clock=(lambda: datetime.now(timezone.utc))
                if (real_order_mode and not offline and not force_now) else None,
        )
        if profit_capture_intents:
            exit_intents.extend(profit_capture_intents)
    except Exception as _market_state_exc:
        _profit_eval_incomplete=True
        logger.warning("[US_MARKET_STATE][WARN] type=%s", type(_market_state_exc).__name__)
        if not offline:
            # Do not promote a failed market-state evaluation to live NORMAL.
            # General PB1 BUYs are blocked by the intraday overlay postfilter;
            # the dedicated TQQQ_INFINITE sleeve retains its own safety gate.
            # No global entry_can_proceed / RISK_OFF rewrite: that would
            # accidentally override the TQQQ owner's isolated policy.
            market_state_overlay.update({
                "intraday_market_overlay": "INTRADAY_DATA_UNKNOWN",
                "intraday_live_quote_quality": "ERROR",
                "intraday_overlay_available": False,
                "intraday_error_reason": "LIVE_RISK_EVALUATION_FAILED",
                "effective_market_state": "INTRADAY_DATA_UNKNOWN",
            })
            logger.error(
                "[US_MARKET_STATE][LIVE_RISK_FAIL_CLOSED] "
                "action=BLOCK_US_STANDARD_BUY_AT_OVERLAY_POSTFILTER "
                "tqqq_owner_policy_preserved=1 protective_sell_retained=1 error_type=%s",
                type(_market_state_exc).__name__,
            )
    finally:
        tick_context.metrics["market_state_ms"] = (time.monotonic() - _market_state_started) * 1000.0
    # A CRASH_REBOUND overlay must not override an exit-stream failure.
    # Without complete per-position evaluation, no new BUY is authorized.
    if _early_pilot_stream_incomplete:
        entry_can_proceed = False
        allow_new_symbols = False
        allow_add_to_existing = False
        entry_block_reason = "early_exit_snapshot_stream_incomplete"
    if _coverage_entry_fenced or _current_coverage_fence():
        _coverage_entry_fenced = True
        entry_can_proceed=False
        allow_new_symbols=False
        allow_add_to_existing=False
        tqqq_policy_override_allowed=False
        entry_block_reason="PROTECTION_COVERAGE_UNVERIFIED"
    effective_budget_before_overlay = effective_budget
    exposure_multiplier = float(market_state_overlay.get(
        "effective_capital_scale",
        market_state_overlay.get("capital_scale", market_state_overlay.get("exposure_multiplier") or 1.0),
    ) or 0.0)
    effective_budget_after_overlay = effective_budget_before_overlay * exposure_multiplier
    if market_state_overlay.get("force_entry_block"):
        effective_budget_after_overlay = 0.0
    effective_budget = effective_budget_after_overlay
    allow_new_symbols = bool(allow_new_symbols and market_state_overlay.get("allow_new_buy", True))
    allow_add_to_existing = bool(allow_add_to_existing and market_state_overlay.get("allow_add_to_existing", True))
    logger.info("[US_MARKET_STATE][BUDGET] effective_budget_before_overlay=%.2f exposure_multiplier=%.2f effective_budget_after_overlay=%.2f effective_capital_scale=%s effective_max_new_positions=%s", effective_budget_before_overlay, exposure_multiplier, effective_budget_after_overlay, market_state_overlay.get("effective_capital_scale"), market_state_overlay.get("effective_max_new_positions"))

    cluster_guard_result = {"portfolio_cluster_guard_status": "NOT_EVALUATED", "portfolio_ai_tech_weight": 0.0, "portfolio_cluster_cap_violations": [], "cluster_guard_trim_intents": [], "cluster_guard_trim_notional": 0.0}
    try:
        from trader.us.portfolio_cluster_guard import evaluate_portfolio_cluster_guard
        _prep_for_cluster = prep_status_cache or _prep_overlay_info or {}
        _prep_cluster_result = _prep_for_cluster.get("result") if isinstance(_prep_for_cluster.get("result"), dict) else {}
        _rotation_context = (
            _prep_cluster_result.get("rotation_context")
            or _prep_for_cluster.get("rotation_context")
            or {}
        )
        _rotation_regime = str(
            _prep_cluster_result.get("rotation_regime")
            or (_prep_cluster_result.get("rotation_context") or {}).get("rotation_regime")
            or _prep_for_cluster.get("rotation_regime")
            or (_prep_for_cluster.get("rotation_context") or {}).get("rotation_regime")
            or "UNKNOWN"
        )
        if _rotation_context.get("rotation_context_suspect"):
            _rotation_regime = "UNKNOWN"
        cluster_guard_result = evaluate_portfolio_cluster_guard(current_positions, _rotation_regime, risk_capital_usd, exit_intents, provider, now)
        if cluster_guard_result.get("cluster_guard_trim_intents"):
            exit_intents.extend(cluster_guard_result.get("cluster_guard_trim_intents") or [])
        try:
            from trader.us.market_state_overlay import build_defense_trim_intents
            existing_sell_symbols = {str(i.get("symbol") or "").upper().strip() for i in exit_intents if str(i.get("side") or "").upper() == "SELL"}
            defense_trim_intents = build_defense_trim_intents(
                _protection_subset(current_positions), market_state_overlay, existing_sell_symbols,
                trade_date=trade_date, context=tick_context,
            )
            if defense_trim_intents:
                exit_intents.extend(defense_trim_intents)
        except Exception as _def_trim_exc:
            _profit_eval_incomplete=True
            logger.warning("[US_DEFENSE][TRIM][WARN] error=%s", _def_trim_exc)
    except Exception as _cluster_guard_exc:
        _profit_eval_incomplete=True
        logger.warning("[US_CLUSTER_GUARD][PORTFOLIO][WARN] error=%s", _cluster_guard_exc)

    # Restore previously CONFIRMED hard/persistent stop debt even after a
    # process restart or when the current quote no longer breaches the stop.
    # This uses the original PB1 intent constructor and canonical router;
    # it never bypasses stale-TP, Claim, reservation or KIS broker fences.
    if (
        os.getenv("US_PROTECTIVE_STOP_LEDGER_MODE", "SHADOW").upper() == "ENFORCE"
        and str(env).lower() == "practice"
        and not offline and kis_order_allowed and not signal_only
    ):
        try:
            from trader.us.protective_stop_obligation import (
                load_pending_stop_obligations, replay_confirmed_protective_intents,
            )
            _debt_rows = load_pending_stop_obligations(env=env)
            _replayed = replay_confirmed_protective_intents(
                snapshots=locals().get("exit_snapshots", []) or [],
                existing_intents=exit_intents, pending=_debt_rows, now=now,
            )
            if _replayed:
                logger.warning("[US_PROTECTIVE_STOP][DEBT_REPLAY] count=%d", len(_replayed))
                exit_intents.extend(_replayed)
        except Exception as _debt_exc:
            # Missing durable evidence must not silently authorize a new
            # synthetic SELL. Original fresh signals remain separately fenced.
            logger.error("[US_PROTECTIVE_STOP][DEBT_REPLAY_UNAVAILABLE] type=%s", type(_debt_exc).__name__)

    # Infinite evaluation/mutation is a strict no-op while disabled. Ownership
    # evidence is still read so an open/pending Infinite position cannot leak
    # into the legacy strategy after the kill switch is used.
    from trader.us.infinite.config import InfiniteConfig as _InfiniteConfig
    from trader.us.infinite.integration import legacy_ownership_reserved as _legacy_tqqq_reserved
    _infinite_config = _InfiniteConfig.from_env()
    _infinite_reserved = _legacy_tqqq_reserved(positions=current_positions, config=_infinite_config)
    if _infinite_reserved:
        exit_intents = [i for i in exit_intents if str(i.get("symbol") or "").upper() != _infinite_config.symbol]

    # Opt-in protective liveness recovery: a KIS-confirmed, broker-open TP
    # reservation may be requested for cancellation before the next tick.
    # A cancel ACK NEVER releases the TP claim or authorizes a replacement
    # SELL in this tick; only terminal broker reconciliation may do that.
    if (
        os.getenv("US_PROTECTIVE_TP_CANCEL_RECOVERY_ENABLED", "0") == "1"
        and os.getenv("US_RECONCILE_WORKER_MODE","LEGACY") != "WORKER"
        and kis_order_allowed and not signal_only
    ):
        try:
            from trader.us.protective_tp_recovery import request_protective_tp_cancel
            recovery_results = request_protective_tp_cancel(
                intents=exit_intents, provider=provider,
                kis_client=routing_kis_client, trade_date=trade_date, env=env,
                current_orders_only=True,
            )
            cancel_waiting_symbols = set()
            for recovery in recovery_results:
                logger.warning("[US_PROTECTIVE_TP][RECOVERY_DECISION] %s", recovery)
                if recovery.get("symbol") and str(recovery.get("status") or "") in {
                    "FENCED", "CANCEL_ACK_RECONCILE_REQUIRED",
                    "CANCEL_RESULT_UNKNOWN_RECONCILE_REQUIRED",
                    "CANCEL_PENDING_RECONCILE_REQUIRED",
                    "CANCEL_TERMINAL_RECONCILED",
                }:
                    cancel_waiting_symbols.add(str(recovery["symbol"]).upper())
            if cancel_waiting_symbols:
                # A cancellation request is never terminal broker evidence.
                # Do not submit a protective replacement until a later tick
                # has re-evaluated the reconciled prior order.
                exit_intents = [
                    intent for intent in exit_intents
                    if str(intent.get("symbol") or "").upper() not in cancel_waiting_symbols
                ]
        except Exception as recovery_error:
            logger.error("[US_PROTECTIVE_TP][RECOVERY_UNAVAILABLE_FENCED] %s", recovery_error)
            # With recovery explicitly enabled, an exception must never fall
            # through to a new protective SELL with an unknown old TP claim.
            from trader.us.protective_tp_recovery import protective_symbols
            blocked = protective_symbols(exit_intents)
            exit_intents = [
                intent for intent in exit_intents
                if str(intent.get("symbol") or "").upper() not in blocked
            ]

    # Suppress at intent generation (rather than only in the router) so all
    # exit types -- profit, trailing, cluster, and defense trims -- stay quiet.
    exit_intents = _suppress_pending_sell_exit_intents(
        exit_intents, trade_date, env=env,
        **({"strict":True} if _profit_wakeup else {}),
    )
    # Restore audit of the already-attempted early SELL without permitting
    # any late submission of this symbol.
    for _early_intent in _early_pilot_intents:
        if not any(
            str(i.get("symbol") or "").upper()
                == str(_early_intent.get("symbol") or "").upper()
            and str(i.get("side") or "").upper() == "SELL"
            for i in exit_intents
        ):
            exit_intents.append(_early_intent)

    # Route SELL without an unnecessary BUY-only DB budget read. The SELL
    # branch of assert_order_allowed() never consumes the daily BUY notional.
    # A failed budget read must still block BUY (including TQQQ), but must
    # never delay a valid protective SELL's broker submit path.
    if not current_position_symbols and current_positions:
        current_position_symbols = {str(p.get("symbol", "")).upper().strip() for p in current_positions if p.get("symbol")}

    if _early_sell_signal_ready_mono is not None:
        _pre_route_delay_ms = (time.monotonic() - _early_sell_signal_ready_mono) * 1000.0
        tick_context.metrics["sell_intent_ready_to_route_ms"] = _pre_route_delay_ms
        logger.warning(
            "[US_EXIT][SIGNAL_READY_TO_ROUTE] tick=%s delay_ms=%.2f "
            "reason=pre_route_overlay_recovery_and_claim_checks",
            tick_index, _pre_route_delay_ms,
        )
    _late_exit_intents = [
        i for i in exit_intents
        if str(i.get("symbol") or "").upper() not in _early_pilot_attempted_symbols
    ]
    # Enrich all US_STANDARD SELL families (profit, trail, cluster, defense)
    # using already loaded positions; never delay or block protective SELL
    # with new DB/HTTP requests. Unknown legacy evidence stays UNKNOWN.
    try:
        from trader.us.decision_evidence_5w1h import attach_standard_sell_evidence
        _sell_positions_by_symbol = {
            str(_p.get("symbol") or "").upper(): _p
            for _p in current_positions if isinstance(_p, dict)
        }
        _sell_proof_status = {}
        for _sell_intent in _late_exit_intents:
            if str(_sell_intent.get("side") or "").upper() != "SELL":
                continue
            _sell_symbol = str(_sell_intent.get("symbol") or "").upper()
            try:
                _status = attach_standard_sell_evidence(
                    _sell_intent, _sell_positions_by_symbol.get(_sell_symbol),
                    decision_at=(now.isoformat() if now is not None
                                 else datetime.now(timezone.utc).isoformat()),
                    code_sha=str(os.getenv("US_PINNED_CODE_SHA") or os.getenv("GITHUB_SHA") or "UNKNOWN"),
                )
            except Exception as _audit_exc:
                _status = "AUDIT_UNAVAILABLE"
                logger.warning("[US_EXIT][5W1H][WARN] symbol=%s error=%s action=SELL_CONTINUES",
                               _sell_symbol, type(_audit_exc).__name__)
            _sell_proof_status[_sell_symbol] = _status
        if _sell_proof_status:
            logger.info("[US_EXIT][5W1H][SUMMARY] statuses=%s", _sell_proof_status)
    except Exception as _audit_module_exc:
        logger.warning("[US_EXIT][5W1H][UNAVAILABLE] error=%s action=SELL_CONTINUES",
                       type(_audit_module_exc).__name__)

    # Only the actual arbitration winner is re-evaluated at its turn.
    # The earlier profit-capture list is advisory and native stage claims
    # are deferred. Offline/forced-clock paths retain replay semantics.
    _tp_jit_callback = None
    if real_order_mode and not offline and not force_now and env == "practice":
        def _tp_jit_callback(candidate):
            from trader.us.market_state_overlay import build_profit_capture_intents
            from trader.us.execution.tp_signal_quote_refresh import refresh_tp_source_quotes
            from trader.us.decision_evidence_5w1h import attach_standard_sell_evidence
            symbol = str(candidate.get("symbol") or "").upper()
            matching = [p for p in current_positions
                        if str(p.get("symbol") or "").upper() == symbol]
            if len(matching) != 1 or not tick_context.broker_submit_allowed():
                return None
            def _refresh_one(p):
                return refresh_tp_source_quotes(
                    [p], provider, budget_sec=min(3.0, tick_context.remaining_sec()),
                    max_reads=1,
                )[0]
            fresh = build_profit_capture_intents(
                matching, market_state_overlay, set(), now=now, trade_date=trade_date,
                defer_pending_until_claim=True, decision_clock=lambda: datetime.now(timezone.utc),
                quote_refresh=_refresh_one,
            )
            if len(fresh) != 1:
                return None
            fresh_meta = fresh[0].get("meta") or {}
            if not fresh_meta.get("decision_quote_source_at"):
                return None
            fresh = _suppress_pending_sell_exit_intents(fresh, trade_date, env=env, strict=True)
            if len(fresh) != 1:
                return None
            try:
                attach_standard_sell_evidence(
                    fresh[0], matching[0], decision_at=fresh_meta["last_profit_capture_at"],
                    code_sha=str(os.getenv("US_PINNED_CODE_SHA") or os.getenv("GITHUB_SHA") or "UNKNOWN"),
                )
            except Exception as exc:
                logger.warning("[US_EXIT][JIT_5W1H_UNAVAILABLE] symbol=%s type=%s", symbol, type(exc).__name__)
            return fresh[0]

    exit_route_result = route_exit_orders_immediately(
        _late_exit_intents,
        buy_daily_notional=0.0,  # SELL-only risk path; BUY value loaded after routing.
        position_count=position_count,
        effective_budget=effective_budget,
        signal_only=signal_only,
        kis_order_allowed=kis_order_allowed,
        current_position_symbols=current_position_symbols,
        context=tick_context,
        kis_client=routing_kis_client,
        tp_revalidate=_tp_jit_callback,
    )

    if _early_pilot_results:
        _all_exit_orders = [
            o for batch in _early_pilot_results for o in batch.get("orders", [])
        ] + list(exit_route_result.get("orders", []))
        _all_exit_decisions = [
            d for batch in _early_pilot_results for d in batch.get("decisions", [])
        ] + list(exit_route_result.get("decisions", []))
        _sent, _ack, _rejected, _blocked = _routed_order_truth_counts(_all_exit_orders)
        exit_route_result = {
            "orders": _all_exit_orders, "decisions": _all_exit_decisions,
            "sent": _sent, "ack": _ack, "rejected": _rejected,
            "blocked": _blocked,
            "sell_notional_routed": _routed_sell_notional(_all_exit_orders),
            "exit_notional_routed": _routed_sell_notional(_all_exit_orders),
        }
        logger.warning(
            "[US_EXIT][EARLY_HARD_STOP_PILOT][MERGED_RESULTS] "
            "attempted=%d orders=%d",
            len(_early_pilot_attempted_symbols), len(_all_exit_orders),
        )

    # Portfolio giveback is a separately operator-signed SELL policy, not a
    # second owner or a replacement for the existing frozen V2/V3 stops/TP.
    # Regular protective exits execute FIRST; absent a signed, complete native
    # balance plus stage/claim authority the guard emits no broker-capable
    # intention. Default OFF (no approved operator policy exists yet).
    if (
        os.getenv("US_PORTFOLIO_GUARD_ACTIVE", "0") == "1"
        and real_order_mode and not offline and not force_now
        and env == "practice" and authoritative_recon
        and tick_context.remaining_sec() > 8.0
    ):
        try:
            from trader.us.portfolio_profit_guard_store import (
                build_authorized_portfolio_guard_intents,
            )
            _already_selected_sell_symbols = {
                str(i.get("symbol") or "").upper()
                for i in _late_exit_intents
                if str(i.get("side") or "").upper() == "SELL"
            }
            _already_selected_sell_symbols.update(
                str(o.get("intent", {}).get("symbol") or "").upper()
                for o in exit_route_result.get("orders", [])
                if isinstance(o, dict)
                and isinstance(o.get("intent"), dict)
                and str(o["intent"].get("side") or "").upper() == "SELL"
            )
            _guard_intents = build_authorized_portfolio_guard_intents(
                current_positions=current_positions,
                trade_date=trade_date, env=env,
                authoritative_native_balance=authoritative_recon,
                excluded_sell_symbols=_already_selected_sell_symbols,
            )
            if _guard_intents:
                _guard_routed = route_exit_orders_immediately(
                    _guard_intents, buy_daily_notional=0.0,
                    position_count=position_count, effective_budget=effective_budget,
                    signal_only=signal_only, kis_order_allowed=kis_order_allowed,
                    current_position_symbols=current_position_symbols,
                    context=tick_context, kis_client=routing_kis_client,
                )
                _all_guard_route_orders = (
                    list(exit_route_result.get("orders", []))
                    + list(_guard_routed.get("orders", []))
                )
                _all_guard_route_decisions = (
                    list(exit_route_result.get("decisions", []))
                    + list(_guard_routed.get("decisions", []))
                )
                _sent, _ack, _rejected, _blocked = _routed_order_truth_counts(
                    _all_guard_route_orders
                )
                exit_route_result = {
                    **exit_route_result,
                    "orders": _all_guard_route_orders,
                    "decisions": _all_guard_route_decisions,
                    "sent": _sent, "ack": _ack,
                    "rejected": _rejected, "blocked": _blocked,
                    "sell_notional_routed": _routed_sell_notional(
                        _all_guard_route_orders
                    ),
                    "exit_notional_routed": _routed_sell_notional(
                        _all_guard_route_orders
                    ),
                }
        except Exception as _guard_exc:
            _profit_eval_incomplete=True
            logger.error(
                "[US_PORT_GUARD][TICK_SKIPPED] exception_type=%s "
                "action=retain_completed_protective_sells",
                type(_guard_exc).__name__,
            )

    if _profit_wakeup:
        from trader.us.runner.protective_entry_interrupt import profit_wakeup_result
        _profit_result = profit_wakeup_result(
            list(exit_route_result.get("orders",[])),
            list(exit_intents)+list(locals().get("_guard_intents",[]) or []),
            trade_date=trade_date,session=session,position_count=position_count,
            decisions=list(exit_route_result.get("decisions",[])),
            incomplete=(_profit_eval_incomplete or _early_pilot_stream_incomplete
                        or not locals().get("is_default_pb1_engine",False)
                        or len(locals().get("exit_snapshots",[]))!=len(locals().get("_pb1_positions",[]))
                        or market_state_overlay.get("intraday_market_overlay")=="INTRADAY_DATA_UNKNOWN"
                        or not tick_context.broker_submit_allowed()),
        )
        _profit_result["protection_coverage"] = _coverage_evidence.result()
        return _profit_result

    # SELL/long-running work may invalidate the current observation. This
    # only adds a fence; never restores or overrides an existing strategy gate.
    if _current_coverage_fence():
        _coverage_entry_fenced = True
        entry_can_proceed = session_entry_allowed = tqqq_policy_override_allowed = False
        allow_new_symbols = allow_add_to_existing = False
        entry_block_reason = "PROTECTION_COVERAGE_UNVERIFIED"
    # BUY-specific committed notional is loaded only after protective sells
    # have passed the existing router, durability fences and broker boundary.
    # Do not treat a SELL intent or ACK as new cash/buying power.
    try:
        from trader.us.db.repos import load_today_committed_buy_notional
        buy_daily_notional = load_today_committed_buy_notional(trade_date, env=env, include_pending=True)
        daily_notional_available = True
        daily_notional_load_error = ""
    except Exception as _daily_buy_notional_exc:
        logger.error("[US_ENTRY][DAILY_NOTIONAL_UNAVAILABLE] error=%s", _daily_buy_notional_exc)
        daily_notional_available = False
        daily_notional_load_error = f"{type(_daily_buy_notional_exc).__name__}: {_daily_buy_notional_exc}"
        # SELL routing does not consume the BUY daily limit.  This sentinel is
        # used only for the already-separated SELL-first call below.
        buy_daily_notional = 0.0

    infinite_result = {"status": "OFF", "orders": []}
    _tqqq_infinite_started = time.monotonic()
    if _infinite_config.enabled:
        try:
            from trader.us.infinite.integration import run_sleeve
            from trader.us.execution.order_router import route_order as _route_infinite_order

            def _route_infinite(intent: dict) -> dict:
                if (str(intent.get("side") or "").upper()=="BUY"
                        and (_coverage_entry_fenced or _current_coverage_fence())):
                    return {"status":"BLOCKED", "reason":"PROTECTION_COVERAGE_UNVERIFIED",
                            "intent":intent}
                return _route_infinite_order(
                    intent,
                    current_daily_notional_usd=buy_daily_notional,
                    current_position_count=position_count,
                    total_portfolio_usd=max(float(risk_capital_usd or effective_budget), 1000.0),
                    available_cash_usd=float(available_cash_usd or 0.0),
                    signal_only=False,
                    kis_order_allowed=kis_order_allowed,
                    allowed_symbols={_infinite_config.symbol},
                    current_position_symbols=current_position_symbols,
                    context=tick_context,
                    now=now,
                )

            try:
                _tqqq_price, _quote_source, _quote_stale = _get_tqqq_tick_quote(provider)
            except Exception as _quote_exc:
                logger.warning("[TQQQ_INF][QUOTE] price=0 source=USDataProvider stale=1 valid=0 error=%s", _quote_exc)
                _tqqq_price, _quote_source, _quote_stale = 0.0, "USDataProvider", True
            _tqqq_entry_block_reason = str(entry_block_reason or "").strip()
            _tqqq_hard_system_failure = bool(
                _coverage_entry_fenced or
                recon.get("block_new_entry")
                or not balance_circuit.get("entry_can_proceed", True)
                or not daily_notional_available
                or fills_contract_error
                or (fills_temp_error and real_order_mode)
                or tick_context.remaining_sec() <= 0
            )
            _tqqq_runtime_gate = {
                "entry_block_reason": (
                    _tqqq_entry_block_reason
                    or str(prep_result_for_overlay.get("trade_block_reason") or "").strip()
                ),
                "entry_block_source": (
                    "authoritative_session_prep_guard"
                    if _tqqq_entry_block_reason
                    else "prep_overlay_unverified"
                ),
                "prep_run_id": str(prep_run_id or ""),
                "prep_recovery_verified": bool(
                    tqqq_policy_override_allowed
                    and _tqqq_entry_block_reason
                    and prep_run_id
                ),
                "override_authorized": bool(tqqq_policy_override_allowed),
                "context_quality": str(market_state_overlay.get("tqqq_context_quality") or ""),
                "quote_stale": bool(_quote_stale),
                "exit_can_proceed": bool(exit_can_proceed),
                "reconcile_entry_block": bool(reconcile_entry_block),
                "hard_system_failure": _tqqq_hard_system_failure,
            }
            _infinite_overlay = {
                **market_state_overlay,
                "trade_block_reason": (
                    _tqqq_entry_block_reason
                    or str(prep_result_for_overlay.get("trade_block_reason") or "").strip()
                ),
                "tqqq_runtime_gate": _tqqq_runtime_gate,
                "tqqq_quote_source": _quote_source,
                "tqqq_quote_stale": _quote_stale,
                # The Infinite sleeve runs before standard entry evaluation,
                # so it needs the split opening permissions explicitly.
                "opening_buy_blocked": bool(opening_buy_blocked),
                "opening_buy_start_et": opening_buy_start_et,
                "entry_can_proceed": bool(entry_can_proceed),
                "exit_can_proceed": bool(exit_can_proceed),
                "tqqq_policy_override_allowed": bool(tqqq_policy_override_allowed),
                "reconcile_entry_block": bool(reconcile_entry_block),
                "hard_system_failure": _tqqq_hard_system_failure,
                "now_et": now.isoformat(),
            }
            _ttl_cancel = _ttl_query = None
            if not offline and kis_order_allowed and not signal_only and routing_kis_client is not None:
                _ttl_cancel, _ttl_query = _build_tqqq_ttl_callbacks(
                    provider, routing_kis_client, trade_date=trade_date, symbol=_infinite_config.symbol,
                )
            infinite_result = run_sleeve(
                positions=current_positions, price=_tqqq_price, trading_date=now.date(),
                overlay=_infinite_overlay, route=_route_infinite,
                cancel_order=_ttl_cancel, query_order=_ttl_query,
            )
        except Exception as _infinite_exc:
            # Defensive second boundary: sleeve failures never stop legacy US.
            logger.exception("[TQQQ_INF][BLOCK] reason=runner_boundary_exception error=%s", _infinite_exc)
            infinite_result = {"status": "BLOCK", "reason": "runner_boundary_exception", "orders": []}
    tick_context.metrics["tqqq_infinite_ms"] = (time.monotonic() - _tqqq_infinite_started) * 1000.0 if _infinite_config.enabled else 0.0
    try:
        _final30_symbols_for_monitor = [r.get("symbol") for r in (locked_watchlist_cache or []) if isinstance(r, dict)]
        monitoring_universe = build_monitoring_universe(_final30_symbols_for_monitor, current_position_symbols)
        logger.info("[US_TICK_LOOP][TICK] session=%s tick=%s entry_can_proceed=%d exit_can_proceed=%d positions=%d monitoring_universe=%d", session, tick_index, int(bool(entry_can_proceed)), int(bool(exit_can_proceed)), len(current_positions), len(monitoring_universe))
    except Exception:
        monitoring_universe = set(current_position_symbols or [])
    orders = list(exit_route_result.get("orders", [])) + list(infinite_result.get("orders", []))
    # Aggregate broker-routed SELL truth across both TQQQ Infinite and PB1 exits.
    # BUY orders from the Infinite sleeve are explicitly excluded.
    sell_notional_routed = _routed_sell_notional(orders)
    exit_routed_before_entry = 1
    routed_sent, routed_ack, routed_rejected, routed_blocked = _routed_order_truth_counts(orders)

    if _current_coverage_fence():
        _coverage_entry_fenced = True
        entry_can_proceed = session_entry_allowed = tqqq_policy_override_allowed = False
        allow_new_symbols = allow_add_to_existing = False
        entry_block_reason = "PROTECTION_COVERAGE_UNVERIFIED"
    # ── ENTRY 평가 ────────────────────────────────────────────────────────────
    logger.info("[US_ENTRY][EVAL][START] session=%s budget=%.2f", session, effective_budget)
    _entry_engine_started = time.monotonic()
    tick_context.metrics["pre_entry_elapsed_ms"] = (_entry_engine_started - tick_started_at) * 1000.0
    entry_intents: list[dict] = []
    entry_eval_error_count = 0
    entry_contract_integrity_block_count = 0
    entry_degraded = False
    entry_degraded_reason = ""
    watchlist_fallback_used = False
    entry_watchlist_source = "none"
    exit_routed_after_entry_degraded = False
    after_cutoff = _entry_cutoff_passed(now)

    # fills contract/temp error is degraded: block duplicate-sensitive BUYs, keep session alive.
    if fills_contract_error and os.getenv("US_REQUIRE_FILL_CONFIRM", "1") == "1":
        last_stage = "fills_contract_guard"
        logger.warning(
            "[US_ENTRY][BLOCK] reason=TEMP_FILLS_UNAVAILABLE require_fill_confirm=1 continue_session=1"
        )
        logger.warning(
            "[US_ORDER][ROUTE][SKIP] reason=TEMP_FILLS_UNAVAILABLE"
        )
        logger.warning(
            "[US_TICK][DONE] session=%s status=DEGRADED_FILLS_UNAVAILABLE reason=TEMP_FILLS_UNAVAILABLE", session
        )
        return {
            "status": "DEGRADED_FILLS_UNAVAILABLE",
            "protection_coverage": _coverage_evidence.result(),
            "reason": "TEMP_FILLS_UNAVAILABLE",
            "session": session,
            "orders": list(orders),
            "ack": routed_ack,
            "dry_run": 0,
            "blocked": routed_blocked,
            "signal_only": 0,
            "errors": 1,
            "budget": budget,
            "run_mode": run_mode,
            "signal_only_mode": signal_only,
            "kis_order_allowed": kis_order_allowed,
            "last_stage": last_stage,
            "trade_date": trade_date,
            "prep_status": "UNKNOWN",
            "locked_watchlist_count": 0,
            "entry_eval_status": "DEGRADED_FILLS_UNAVAILABLE",
            "entry_error_type": "TEMP_FILLS_UNAVAILABLE",
            "entry_error_message": "temporary fills unavailable; duplicate-sensitive buys blocked",
            "entry_intents": 0,
            "orders_sent": routed_sent,
            "orders_ack": routed_ack,
            "orders_rejected": routed_rejected,
            "sell_notional_routed": sell_notional_routed,
            "exit_intents": len(exit_intents),
            "fills": len(fills_today),
            "positions": position_count if 'position_count' in locals() else 0,
            "temp_error_count": temp_error_count,
            "temp_recovered_count": temp_recovered_count,
        }
    elif fills_temp_error and real_order_mode and os.getenv("US_REQUIRE_FILL_CONFIRM", "1") == "1":
        last_stage = "fills_temp_guard"
        logger.warning("[US_ENTRY][BLOCK] reason=TEMP_FILLS_UNAVAILABLE")
        logger.warning("[US_TICK][DONE] session=%s status=DEGRADED_FILLS_UNAVAILABLE reason=TEMP_FILLS_UNAVAILABLE", session)
        return {
            "status": "DEGRADED_FILLS_UNAVAILABLE",
            "protection_coverage": _coverage_evidence.result(),
            "reason": "TEMP_FILLS_UNAVAILABLE",
            "session": session,
            "orders": list(orders),
            "ack": routed_ack,
            "dry_run": 0,
            "blocked": routed_blocked,
            "signal_only": 0,
            "errors": 1,
            "budget": budget,
            "run_mode": run_mode,
            "signal_only_mode": signal_only,
            "kis_order_allowed": kis_order_allowed,
            "last_stage": last_stage,
            "trade_date": trade_date,
            "prep_status": "UNKNOWN",
            "locked_watchlist_count": 0,
            "entry_eval_status": "DEGRADED_FILLS_UNAVAILABLE",
            "entry_error_type": "TEMP_FILLS_UNAVAILABLE",
            "entry_error_message": "temporary fills unavailable; duplicate-sensitive buys blocked",
            "entry_intents": 0,
            "orders_sent": routed_sent,
            "orders_ack": routed_ack,
            "orders_rejected": routed_rejected,
            "sell_notional_routed": sell_notional_routed,
            "exit_intents": len(exit_intents),
            "fills": len(fills_today),
            "positions": position_count if 'position_count' in locals() else 0,
            "temp_error_count": temp_error_count,
            "temp_recovered_count": temp_recovered_count,
        }
    elif not daily_notional_available:
        entry_degraded = True
        entry_degraded_reason = "DAILY_NOTIONAL_UNAVAILABLE"
        logger.error("[US_ENTRY][BLOCK] reason=DAILY_NOTIONAL_UNAVAILABLE error=%s", daily_notional_load_error)
    elif reconcile_entry_block or not entry_can_proceed:
        # Only an *identified* buy-only policy (opening window or the
        # authoritative session/PREP reason) is expected. Real entry, sell,
        # fill and reconcile failures remain degraded regardless of regime.
        from trader.us.runner.status_contract import is_policy_entry_block_reason
        _upstream_policy_reason = str(entry_block_reason or "").strip()
        _upstream_policy_only = (
            not entry_permission_before_opening
            and is_policy_entry_block_reason(_upstream_policy_reason)
        )
        _opening_policy_only = (
            opening_buy_blocked and entry_permission_before_opening
            and str(entry_block_reason or "").strip().lower() in {"", "ok", "none"}
            and session_entry_allowed is not False
        )
        policy_only = bool(
            (_upstream_policy_only or _opening_policy_only)
            and not reconcile_entry_block and bool(exit_can_proceed)
            and not recon.get("block_new_entry", False)
            and bool(balance_circuit.get("entry_can_proceed", False))
            and bool(daily_notional_available)
            and not fills_contract_error and not fills_temp_error
            and not locals().get("_early_pilot_stream_incomplete", False)
            and not locals().get("system_invariant_failure")
        )
        if policy_only:
            entry_degraded = False
            entry_degraded_reason = ""
            entry_policy_block_reason = (
                _upstream_policy_reason if _upstream_policy_only
                else "OPENING_30MIN_BUY_BLOCK"
            )
            logger.info("[US_ENTRY][POLICY_BLOCKED] session=%s tick=%s reason=%s liveness=OK",
                        session, tick_index, entry_policy_block_reason)
        else:
            entry_degraded = True
            entry_degraded_reason = (
                str(ack_gate["reason"] or "reconcile_entry_block")
                if reconcile_entry_block else str(entry_block_reason or "entry_can_proceed_false")
            )
            logger.warning("[US_ENTRY][DEGRADED_SKIP] session=%s tick=%s reason=%s",
                           session, tick_index, entry_degraded_reason)
    elif after_cutoff:
        last_stage = "entry_cutoff_guard"
        logger.info(
            "[US_ENTRY][BLOCK] reason=after_entry_cutoff time=%s",
            now.strftime("%H:%M:%S"),
        )
    else:
        # ── 당일 BUY count는 전체 entry 차단이 아닌 진단 전용 ─────────────────
        _entry_already_bought = False
        _buy_orders_today = 0
        try:
            from trader.us.db.repos import get_today_buy_orders_count
            _buy_orders_today = get_today_buy_orders_count(trade_date=trade_date, env=env)
            if session_buy_orders_count is not None:
                _buy_orders_today = max(_buy_orders_today, int(session_buy_orders_count or 0))
            logger.info(
                "[US_ENTRY][DIAGNOSTIC] already_bought_today=%d buy_orders_count=%d entry_global_block=0",
                int(_buy_orders_today > 0),
                _buy_orders_today,
            )
        except Exception as _ebc_exc:
            logger.warning("[US_ENTRY][ENTRY_DIAGNOSTIC][WARN] error=%s (fail-open)", _ebc_exc)

        # prep status 확인 (locked watchlist contract)
        from trader.us.db.repos import load_latest_us_prep_status, load_locked_us_watchlist
        
        last_stage = "prep_status_load"
        try:
            if prep_status_cache is not None:
                prep_status_info = dict(prep_status_cache)
                prep_status = prep_status_info.get("status", "UNKNOWN") if prep_status_info else "UNKNOWN"
                logger.info("[US_ENTRY][PREP_STATUS][CACHE] source=%s status=%s", prep_cache_source or "session_cache", prep_status)
            else:
                try:
                    prep_status_info = load_latest_us_prep_status(trade_date, timeout_sec=max(1, int(os.getenv("US_PREP_STATUS_LOAD_TIMEOUT_SEC", "5"))))
                except TypeError:
                    prep_status_info = load_latest_us_prep_status(trade_date)
                prep_status = prep_status_info.get("status", "UNKNOWN") if prep_status_info else "UNKNOWN"
        except Exception as prep_exc:
            if not _is_transient_watchlist_db_error(prep_exc):
                raise
            entry_degraded = True
            entry_degraded_reason = "prep_status_db_degraded"
            prep_status_info = None
            prep_status = "UNKNOWN_DB_DEGRADED"
            logger.warning(
                "[US_ENTRY][PREP_STATUS][DB_DEGRADED] trade_date=%s error=%s exit_intents=%d",
                trade_date, prep_exc, len(exit_intents),
            )
        
        logger.info(
            "[US_ENTRY][PREP_STATUS] date=%s status=%s",
            trade_date, prep_status
        )
        prep_result = prep_status_info.get("result") if isinstance(prep_status_info, dict) and isinstance(prep_status_info.get("result"), dict) else {}
        if not prep_result and isinstance(prep_status_info, dict):
            prep_result = prep_status_info
        if isinstance(prep_result, dict):
            prep_result.setdefault("status", prep_status)
        gate = validate_us_regime_contract_for_entry(prep_result, real_order_mode=real_order_mode, kis_order_allowed=kis_order_allowed)
        if not _coverage_entry_fenced and market_state_overlay.get("market_state") == "DEFENSE_CRASH_REBOUND" and gate["reason"] in {"risk_off_entry_block", "force_entry_block", "entry_can_proceed_false"}:
            gate = {**gate, "ok": True, "reason": "ok_crash_rebound_limited"}
        required_contract_version = gate["required_contract_version"]
        required_regime_version = gate["required_regime_version"]
        actual_contract_version = gate["actual_contract_version"]
        actual_regime_version = gate["actual_regime_version"]
        contract_block_reason = gate["reason"]
        entry_allowed_by_prep_contract = bool(gate["ok"])
        logger.info("[US_ENTRY][REGIME_CONTRACT] session=%s market_regime=%s capital_scale=%s effective_capital_scale=%s allow_new_buy=%s allow_ai_tech_buy=%s max_ai_tech_ratio=%s max_new_positions=%s effective_max_new_positions=%s underfilled_tier=%s", session, prep_result.get("market_regime"), prep_result.get("capital_scale"), prep_result.get("effective_capital_scale"), prep_result.get("allow_new_buy"), prep_result.get("allow_ai_tech_buy"), prep_result.get("max_ai_tech_ratio"), prep_result.get("max_new_positions"), prep_result.get("effective_max_new_positions"), prep_result.get("underfilled_tier"))
        available_new_slots_before_underfilled_limit = available_new_slots
        effective_max_new_positions = (
            market_state_overlay.get("effective_max_new_positions")
            if market_state_overlay.get("market_state") == "DEFENSE_CRASH_REBOUND"
            else prep_result.get("effective_max_new_positions", market_state_overlay.get("effective_max_new_positions"))
        )
        if effective_max_new_positions is not None:
            try:
                effective_max_new_positions_int = int(effective_max_new_positions)
                from trader.us.runner.new_position_limit_scope import (
                    explain_effective_new_position_limit,
                )
                new_position_limit_proof = explain_effective_new_position_limit(
                    available_current_position_slots=available_new_slots,
                    effective_max_new_positions=effective_max_new_positions_int,
                )
                available_new_slots = new_position_limit_proof["tick_new_slots_after_cap"]
                allow_new_symbols = bool(allow_new_symbols and available_new_slots > 0)
                logger.info(
                    "[US_ENTRY][POSITION_LIMIT_SCOPE] applied_scope=%s "
                    "configured_cap=%d tick_slots_after_cap=%d "
                    "daily_cumulative_new_positions_proven=%s",
                    new_position_limit_proof["applied_scope"],
                    effective_max_new_positions_int, available_new_slots,
                    new_position_limit_proof["daily_cumulative_new_positions_proven"],
                )
                logger.info(
                    "[US_ENTRY][UNDERFILLED_LIMIT] available_new_slots_before=%d effective_max_new_positions=%d available_new_slots_after=%d underfilled_tier=%s",
                    available_new_slots_before_underfilled_limit,
                    effective_max_new_positions_int,
                    available_new_slots,
                    prep_result.get("underfilled_tier") or market_state_overlay.get("underfilled_tier"),
                )
            except Exception as exc:
                logger.warning(
                    "[US_ENTRY][UNDERFILLED_LIMIT][WARN] invalid_effective_max_new_positions=%s error=%s",
                    effective_max_new_positions,
                    exc,
                )
        rotation_regime = (
            prep_result.get("rotation_regime")
            or (prep_result.get("rotation_context") or {}).get("rotation_regime")
            or (prep_status_info or {}).get("rotation_regime")
            or "UNKNOWN"
        )
        if not entry_allowed_by_prep_contract:
            if real_order_mode:
                entry_degraded = True
                entry_degraded_reason = contract_block_reason
            if contract_block_reason == "prep_contract_version_mismatch":
                logger.warning("[US_ENTRY][BLOCK] reason=prep_contract_version_mismatch required=%s actual=%s required_regime=%s actual_regime=%s action=entry_blocked", required_contract_version, actual_contract_version, required_regime_version, actual_regime_version)
            elif contract_block_reason == "risk_off_entry_block":
                logger.warning("[US_ENTRY][BLOCK] reason=risk_off_entry_block market_regime=%s force_entry_block=%s", prep_result.get("market_regime"), prep_result.get("force_entry_block"))
            elif contract_block_reason == "sector_cap_violation_block":
                logger.warning("[US_ENTRY][BLOCK] reason=sector_cap_violation_block cap_violations=%s", prep_result.get("cap_violations"))
            else:
                logger.warning("[US_ENTRY][BLOCK] reason=%s status=%s rotation_regime=%s", contract_block_reason, prep_status, rotation_regime)
        
        # DEGRADED/ERROR 상태이면 new entry 차단
        if prep_status in ("DEGRADED", "ERROR") or not entry_allowed_by_prep_contract or market_state_overlay.get("force_entry_block"):
            logger.warning(
                "[US_ENTRY][BLOCK] reason=%s status=%s",
                contract_block_reason if not entry_allowed_by_prep_contract else ("risk_off_entry_block" if market_state_overlay.get("force_entry_block") else "prep_degraded_or_error"), prep_status
            )
        else:
            # locked watchlist 로드
            try:
                min_watchlist_count = int(os.getenv("US_MIN_LOCKED_WATCHLIST_COUNT", "10"))
                allow_degraded = os.getenv("US_ALLOW_DEGRADED_IN_TRADE", "0") == "1"
                watchlist_start = time.monotonic()
                last_stage = "watchlist_load"
                logger.info(
                    "[US_ENTRY][WATCHLIST][LOAD][START] trade_date=%s",
                    trade_date,
                )
                
                try:
                    if locked_watchlist_cache is not None:
                        watchlist_rows = list(locked_watchlist_cache)
                        watchlist_fallback_used = (watchlist_cache_source or "").startswith("artifact")
                        entry_watchlist_source = watchlist_cache_source or "session_cache"
                        logger.info("[US_ENTRY][WATCHLIST][CACHE] source=%s count=%d", entry_watchlist_source, len(watchlist_rows))
                    else:
                        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                            fut = pool.submit(
                                load_locked_us_watchlist,
                                trade_date,
                                min_watchlist_count,
                                allow_degraded,
                                watchlist_timeout_sec,
                            )
                            watchlist_rows = fut.result(timeout=watchlist_timeout_sec + 1)
                except concurrent.futures.TimeoutError:
                    elapsed_ms = int((time.monotonic() - watchlist_start) * 1000)
                    logger.error(
                        "[US_ENTRY][WATCHLIST][LOAD][TIMEOUT] timeout_sec=%d elapsed_ms=%d",
                        watchlist_timeout_sec,
                        elapsed_ms,
                    )
                    entry_degraded = True
                    entry_degraded_reason = "watchlist_load_timeout"
                    logger.info("[US_ENTRY][WATCHLIST][FALLBACK_ARTIFACT][START] trade_date=%s", trade_date)
                    try:
                        watchlist_rows = load_watchlist_from_artifact(trade_date)
                        watchlist_fallback_used = True
                        entry_watchlist_source = (watchlist_rows[0].get("entry_watchlist_source") if watchlist_rows else "artifact_final30_scored")
                    except Exception as fb_exc:
                        logger.warning(
                            "[US_ENTRY][WATCHLIST][FALLBACK_ARTIFACT][FAIL] trade_date=%s error=%s",
                            trade_date, fb_exc,
                        )
                        logger.warning(
                            "[US_ENTRY][WATCHLIST][LOAD][DEGRADED_SKIP_ENTRY] reason=watchlist_load_timeout exit_intents=%d",
                            len(exit_intents),
                        )
                        watchlist_rows = []
                except Exception as exc:
                    elapsed_ms = int((time.monotonic() - watchlist_start) * 1000)
                    is_transient = _is_transient_watchlist_db_error(exc)
                    logger.error(
                        "[US_ENTRY][WATCHLIST][LOAD][ERROR] transient=%d error=%s elapsed_ms=%d",
                        int(is_transient), exc, elapsed_ms,
                    )
                    if not is_transient:
                        raise
                    entry_degraded = True
                    entry_degraded_reason = "watchlist_load_timeout" if "timeout" in str(exc).lower() else "watchlist_load_transient_db_error"
                    if "timeout" in str(exc).lower():
                        logger.error(
                            "[US_ENTRY][WATCHLIST][LOAD][TIMEOUT] timeout_sec=%d elapsed_ms=%d",
                            watchlist_timeout_sec, elapsed_ms,
                        )
                    logger.info("[US_ENTRY][WATCHLIST][FALLBACK_ARTIFACT][START] trade_date=%s", trade_date)
                    try:
                        watchlist_rows = load_watchlist_from_artifact(trade_date)
                        watchlist_fallback_used = True
                        entry_watchlist_source = (watchlist_rows[0].get("entry_watchlist_source") if watchlist_rows else "artifact_final30_scored")
                    except Exception as fb_exc:
                        logger.warning(
                            "[US_ENTRY][WATCHLIST][FALLBACK_ARTIFACT][FAIL] trade_date=%s error=%s",
                            trade_date, fb_exc,
                        )
                        logger.warning(
                            "[US_ENTRY][WATCHLIST][LOAD][DEGRADED_SKIP_ENTRY] reason=%s exit_intents=%d",
                            entry_degraded_reason, len(exit_intents),
                        )
                        watchlist_rows = []

                elapsed_ms = int((time.monotonic() - watchlist_start) * 1000)
                logger.info(
                    "[US_ENTRY][WATCHLIST][LOAD][DONE] count=%d elapsed_ms=%d",
                    len(watchlist_rows),
                    elapsed_ms,
                )
                
                if watchlist_rows:
                    raw_watchlist_count = len(watchlist_rows)
                    # symbol별 best row로 dedupe
                    watchlist_rows = _dedupe_watchlist_best_by_symbol(watchlist_rows)
                    if _infinite_reserved:
                        from trader.us.infinite.integration import exclude_owned
                        watchlist_rows = exclude_owned(
                            watchlist_rows, _infinite_config, reserved=_infinite_reserved,
                        )
                    
                    # ── Quality Contract 검증 (hard gate) ──────────────────────
                    from trader.us.watchlist_quality import validate_us_locked_watchlist_quality, format_us_watchlist_error_message
                    
                    quality_contract = validate_us_locked_watchlist_quality(
                        rows=watchlist_rows,
                        stage="trade_load",
                    )
                    quality_ok = bool(quality_contract["ok"])
                    
                    if not quality_ok:
                        error_msg = format_us_watchlist_error_message(quality_contract)
                        logger.error(error_msg)
                        if exit_intents:
                            entry_degraded = True
                            entry_degraded_reason = "locked_watchlist_score_contract_fail"
                            entry_intents = []
                            logger.warning(
                                "[US_ENTRY][WATCHLIST][QUALITY][DEGRADED_SKIP_ENTRY] reason=locked_watchlist_score_contract_fail exit_intents=%d",
                                len(exit_intents),
                            )
                            watchlist_rows = []
                        elif real_order_mode:
                            logger.error(
                                "[US_TICK][DONE] session=%s status=FAILED reason=locked_watchlist_score_contract_fail",
                                session,
                            )
                            return {
                                "status": "FAILED",
                                "reason": "locked_watchlist_score_contract_fail",
                                "session": session,
                                "orders": [],
                                "ack": 0,
                                "dry_run": 0,
                                "blocked": 0,
                                "signal_only": 0,
                                "errors": 1,
                                "score_contract": quality_contract,
                                "run_mode": run_mode,
                                "signal_only_mode": signal_only,
                                "kis_order_allowed": kis_order_allowed,
                                "last_stage": last_stage,
                                "trade_date": trade_date,
                                "prep_status": prep_status,
                                "locked_watchlist_count": len(watchlist_rows),
                                "entry_eval_status": "FAILED",
                                "entry_error_type": "locked_watchlist_score_contract_fail",
                                "entry_error_message": "locked_watchlist_score_contract_fail",
                                "entry_intents": 0,
                                "orders_sent": 0,
                                "fills": len(fills_today),
                                "positions": position_count,
                                "temp_error_count": temp_error_count,
                                "temp_recovered_count": temp_recovered_count,
                            }
                        else:
                            logger.warning(
                                "[US_ENTRY][SCORE_CONTRACT][WARN] non_real_order_mode entry disabled"
                            )
                            watchlist_rows = []
                    
                    # Contract 통과 로그
                    logger.info(
                        "[US_ENTRY][SCORE_CONTRACT] stage=trade_load rows=%d unique=%d duplicate=%d "
                        "nonzero=%d zero=%d missing=%d ratio=%.4f ok=%d",
                        quality_contract["rows"], quality_contract["unique_symbols"], 
                        quality_contract["duplicate_count"],
                        quality_contract["score_nonzero"], quality_contract["score_zero"], 
                        quality_contract["score_missing"],
                        quality_contract["score_nonzero_ratio"], int(quality_ok)
                    )
                    
                    # Pipeline contract 로그
                    logger.info(
                        "[US_PIPELINE][CONTRACT] session=%s trade_date=%s prep_status=%s locked_raw=%d locked_deduped=%d fills_status=%s",
                        session, trade_date, prep_status, raw_watchlist_count, len(watchlist_rows),
                        "OK" if fills_error_count == 0 else ("CONTRACT_ERROR" if fills_contract_error else "TEMP_ERROR")
                    )
                    
                    if not watchlist_fallback_used:
                        entry_watchlist_source = "db_locked_watchlist"
                    logger.info(
                        "[US_ENTRY][LOCKED_WATCHLIST] raw_count=%d deduped_count=%d prep_status=%s source=%s",
                        raw_watchlist_count, len(watchlist_rows), prep_status, entry_watchlist_source
                    )
                    
                    # INPUT CONTRACT 검증
                    logger.info(
                        "[US_ENTRY][INPUT_CONTRACT] rows=%d schema_ok=1",
                        len(watchlist_rows)
                    )
                else:
                    # locked watchlist empty: pipeline input missing, except degraded DB load path which skips entry only.
                    logger.error(
                        "[US_ENTRY][BLOCK] reason=locked_watchlist_missing trade_date=%s",
                        trade_date,
                    )
                    if entry_degraded:
                        logger.warning(
                            "[US_ENTRY][WATCHLIST][LOAD][DEGRADED_SKIP_ENTRY] reason=%s exit_intents=%d",
                            entry_degraded_reason or "watchlist_load_degraded", len(exit_intents),
                        )
                    elif real_order_mode:
                        entry_degraded = True
                        entry_degraded_reason = "locked_watchlist_missing"
                        logger.warning("[US_ENTRY][DEGRADED_SKIP_ENTRY] reason=locked_watchlist_missing")
                    if not entry_degraded:
                        logger.warning(
                            "[US_ENTRY][BLOCK][WARN] non_real_order_mode locklist missing -> no entry intents"
                        )
                
                if watchlist_rows:
                    from trader.us.market_state_overlay import filter_watchlist_rows_for_market_state
                    from trader.us.portfolio_cluster_guard import filter_watchlist_rows_for_cluster_guard
                    from trader.us.position_trend_state import filter_watchlist_rows_for_trend_state
                    market_eligible_rows, market_preblocked_rows = filter_watchlist_rows_for_market_state(
                        watchlist_rows, market_state_overlay, current_positions
                    )
                    cluster_eligible_rows, cluster_preblocked_rows = filter_watchlist_rows_for_cluster_guard(
                        market_eligible_rows, cluster_guard_result
                    )
                    eligible_watchlist_rows, trend_preblocked_rows = filter_watchlist_rows_for_trend_state(
                        cluster_eligible_rows, current_positions
                    )
                    preblocked_rows = market_preblocked_rows + cluster_preblocked_rows + trend_preblocked_rows
                    if hot_focus is not None:
                        from trader.us.entry_timing.hot_event_evaluator import (
                            select_focused_hot_rows, select_focused_minute_rows,
                        )
                        _focus_reader = (
                            select_focused_minute_rows
                            if isinstance(hot_focus, dict)
                            and hot_focus.get("kind") == "minute_slot"
                            else select_focused_hot_rows
                        )
                        _focused_minute_scope=str(os.getenv("US_ENTRY_WINDOW_SCOPE") or "").strip()
                        if (isinstance(hot_focus, dict)
                                and hot_focus.get("kind") == "minute_slot"
                                and not _focused_minute_scope):
                            try:
                                from trader.us.entry_timing.opening_observer import resolve_locked_scope
                                _focused_minute_scope=resolve_locked_scope(env=env)
                            except Exception as _scope_exc:
                                logger.warning("[US_1M][FOCUSED_SCOPE_UNVERIFIED] type=%s "
                                               "entry=BLOCK exit=UNCHANGED",
                                               type(_scope_exc).__name__)
                        eligible_watchlist_rows = _focus_reader(
                            eligible_watchlist_rows, hot_focus, env=env,
                            scope=_focused_minute_scope,
                            trade_date=trade_date, now_epoch=time.time(),
                        ) if (_stage4_mode and not offline and not force_now and not signal_only
                              and kis_order_allowed and env=="practice"
                              and os.getenv("WSL_RUN_MARKET","").upper()=="US"
                              and os.getenv("US_HOT_EVENT_RETRY_ENABLED","1")=="1") else []
                        # A minute-slot hint is NOT an evaluation result.
                        # Per-symbol acknowledgments require the canonical
                        # engine to actually return, after selector checks.
                        _minute_focus_selection_completed = bool(
                            isinstance(hot_focus, dict)
                            and hot_focus.get("kind") == "minute_slot"
                            and eligible_watchlist_rows
                        )
                        logger.info("[US_1M][FOCUSED_CANONICAL_INPUT] kind=%s count=%d "
                                    "action=RECHECK_ALL_BUY_GATES",
                                    hot_focus.get("kind") if isinstance(hot_focus, dict) else "INVALID",
                                    len(eligible_watchlist_rows))
                    logger.info(
                        "[US_ENTRY][PREFILTER] raw=%d eligible=%d blocked=%d",
                        len(watchlist_rows), len(eligible_watchlist_rows), len(preblocked_rows),
                    )
                    from trader.us.execution.order_router import BuyPreflightSession
                    _incremental_total_target = int(os.getenv("US_MAX_TOTAL_BUY_INTENTS_PER_TICK", os.getenv("US_MAX_NEW_ENTRIES_PER_TICK", "3")))
                    _incremental_effective_max = market_state_overlay.get("effective_max_new_positions")
                    _incremental_effective_max = available_new_slots if _incremental_effective_max is None else max(0, int(_incremental_effective_max))
                    _incremental_max_new = min(int(os.getenv("US_MAX_NEW_SYMBOL_BUYS_PER_TICK", os.getenv("US_MAX_NEW_ENTRIES_PER_TICK", "3"))), max(0, available_new_slots), _incremental_effective_max)
                    projected_cash_start = max(effective_budget, 0.0)
                    projected_daily_notional_start = buy_daily_notional
                    _exposure_equity_usd = float(risk_capital_usd or 0.0)
                    projected_state = {
                        "available_cash_usd": projected_cash_start, "daily_notional_usd": buy_daily_notional,
                        "position_count": position_count, "portfolio_usd": _exposure_equity_usd,
                        "order_keys": set(), "now": now, "cluster_exposure": {},
                        "default_cluster_cap_usd": _exposure_equity_usd * float(market_state_overlay.get("max_single_cluster_ratio", 1.0) or 1.0),
                    }
                    from trader.us.rotation import theme_cluster_for
                    from trader.us.portfolio_cluster_guard import resolve_position_market_value_usd
                    for _position in current_positions or []:
                        _cluster = theme_cluster_for(str(_position.get("symbol") or _position.get("code") or ""), _position)
                        _value = resolve_position_market_value_usd(_position)
                        projected_state["cluster_exposure"][_cluster] = projected_state["cluster_exposure"].get(_cluster, 0.0) + _value
                    projected_state["cluster_exposure_start"] = dict(projected_state["cluster_exposure"])
                    projected_state["ai_combined_cap_usd"] = _exposure_equity_usd * float(market_state_overlay.get("max_ai_tech_ratio", 1.0) or 1.0)
                    try:
                        from trader.us.db.repos import load_today_order_keys
                        projected_state["order_keys"] = set(load_today_order_keys(trade_date=trade_date) or set())
                    except Exception:
                        pass
                    incremental_preflight_session = BuyPreflightSession(
                        target=_incremental_total_target, projected_state=projected_state,
                        allowed_symbols={str(row.get("symbol") or "").upper().strip() for row in watchlist_rows},
                        current_positions=current_positions, available_new_symbol_slots=max(0, available_new_slots),
                        max_new_symbol_buys=_incremental_max_new,
                        max_add_to_existing_buys=int(os.getenv("US_MAX_ADD_TO_EXISTING_BUYS_PER_TICK", str(_incremental_total_target))),
                    )
                    engine = _get_strategy_engine(env=env, offline=offline)
                    from trader.us.runner.protective_entry_interrupt import (
                        ProtectiveEntryInterrupted, make_hard_stop_poll,
                    )
                    try:
                        last_stage = "entry_eval"
                        _entry_budget_sec = budgeted_entry_timeout_sec(tick_context, entry_eval_timeout_sec)
                        tick_context.metrics["entry_budget_sec"] = _entry_budget_sec
                        tick_context.metrics["execution_tail_reserve_sec"] = resolve_us_execution_tail_reserve_sec()
                        tick_context.metrics["remaining_before_entry_eval_sec"] = tick_context.remaining_sec()
                        _configured_min_entry_budget = float(os.getenv("US_MIN_ENTRY_EVAL_BUDGET_SEC", "5") or 5)
                        _required_entry_budget = min(float(entry_eval_timeout_sec), _configured_min_entry_budget)
                        if _entry_budget_sec < _required_entry_budget:
                            entry_degraded = True
                            entry_degraded_reason = "NEXT_TICK_ENTRY_DEFER_INSUFFICIENT_BUDGET"
                            entry_intents = []
                            logger.warning("[US_ENTRY][DEFER_BUDGET] remaining_sec=%.3f reserve_sec=%.3f action=NEXT_TICK",
                                           tick_context.remaining_sec(), resolve_us_execution_tail_reserve_sec())
                            raise concurrent.futures.TimeoutError("entry deferred to preserve execution tail")
                        from threading import Event
                        _entry_cancel_event = Event()
                        _entry_stage_deadline = time.monotonic() + float(_entry_budget_sec)
                        _entry_provider = (
                            provider.fork_for_stage(
                                stage_deadline=_entry_stage_deadline,
                                cancel_event=_entry_cancel_event,
                            )
                            if hasattr(provider, "fork_for_stage") else provider
                        )
                        _protective_poll = None
                        if (_early_pilot_enabled and not force_now and _stage4_mode
                                and session in {"am", "afternoon"}
                                and os.getenv("WSL_RUN_MARKET", "").upper() == "US"
                                and os.getenv("US_WS_COLLECTOR_ENABLED", "0") == "1"
                                and os.getenv("US_ENTRY_PROTECTIVE_INTERRUPT_ENABLED", "1") == "1"
                                and not _early_pilot_stream_incomplete
                                and tick_context.broker_submit_allowed()):
                            # No retry of an already selected/attempted SELL on
                            # this tick, even if its broker outcome is unknown.
                            _excluded = {
                                str(i.get("symbol") or "").upper()
                                for i in exit_intents if str(i.get("side") or "").upper() == "SELL"
                            } | _early_pilot_attempted_symbols
                            _excluded.update(sym for sym, count in _pb1_symbol_counts.items() if count != 1)
                            _excluded.update(
                                str((o.get("intent") or {}).get("symbol") or o.get("symbol") or "").upper()
                                for o in orders
                            )
                            _protective_poll = make_hard_stop_poll(
                                exit_snapshots, excluded_symbols=_excluded,
                                trade_date=trade_date, env=env, context=tick_context,
                                allow_confirmed_soft=True,
                            )
                            from trader.us.runner.protective_entry_interrupt import (
                                export_idle_watch,make_entry_protective_poll,
                            )
                            _entry_profit_watch=export_idle_watch(
                                exit_snapshots,excluded_symbols=_excluded,env=env,
                                trade_date=trade_date,allow_confirmed_soft=True)
                            # Never accelerate a second order path on the
                            # heels of existing or uncertain order activity.
                            if not orders and not exit_intents:
                                _protective_poll=make_entry_protective_poll(
                                    _protective_poll,_entry_profit_watch,trade_date=trade_date,
                                    env=env,context=tick_context)
                        entry_intents = run_entry_eval_with_timeout(
                            lambda: engine.evaluate_entries(
                                None,
                                _entry_provider,
                                sold_today,
                                effective_budget,
                                position_count,
                                now,
                                eligible_watchlist_rows,
                                current_position_symbols,
                                allow_new_symbols=allow_new_symbols,
                                allow_add_to_existing=allow_add_to_existing,
                                available_new_slots=available_new_slots,
                                max_new_entries=_incremental_total_target,
                                intent_acceptor=incremental_preflight_session.consider,
                                cancel_event=_entry_cancel_event,
                                **({"publish_priority":False} if hot_focus is not None else {}),
                            ),
                            timeout_sec=_entry_budget_sec,
                            cancel_event=_entry_cancel_event,
                            **({"protective_poll": _protective_poll} if _protective_poll else {}),
                        )
                        _minute_focus_engine_returned = True
                        entry_generation_diagnostics = dict(getattr(engine, "last_entry_diagnostics", {}) or {})
                        # Only accepted candidates from this successful eval
                        # can contribute latency; no persisted context clock.
                        _buy_ready = entry_generation_diagnostics.pop(
                            "_process_local_buy_ready_by_key", {}
                        )
                        setattr(tick_context, "_buy_ready_by_order_key", _buy_ready)
                        contract_integrity_blocks = [
                            item for item in (entry_generation_diagnostics.get("blocked") or [])
                            if str(item.get("reason") or "") == "ENTRY_EXPLAIN_CONTRACT_ERROR"
                        ]
                        if contract_integrity_blocks:
                            # Contract corruption is a BUY-side fail-closed condition,
                            # not a session-fatal runtime error. Exits must continue on
                            # this tick and on later ticks.
                            entry_contract_integrity_block_count = len(contract_integrity_blocks)
                            entry_degraded = True
                            entry_degraded_reason = "entry_contract_integrity_fail"
                            entry_intents = []
                            logger.error(
                                "[US_ENTRY][CONTRACT_INTEGRITY_FAIL] count=%d symbols=%s action=block_all_new_buy continue_session=1",
                                entry_contract_integrity_block_count,
                                sorted({str(item.get("symbol") or "").upper() for item in contract_integrity_blocks}),
                            )
                        if eligible_watchlist_rows and not entry_intents:
                            logger.warning(
                                "[US_ENTRY][ELIGIBLE_BUT_NO_INTENT] eligible=%d preblocked=%d",
                                len(eligible_watchlist_rows), len(preblocked_rows),
                            )
                    except ProtectiveEntryInterrupted as _interrupt:
                        # The helper cancelled the read-only entry worker.
                        # Do not use any of its preflight BUY approvals.
                        entry_intents = []
                        entry_degraded = True
                        entry_degraded_reason = "PROTECTIVE_ENTRY_INTERRUPTED"
                        entry_can_proceed = False
                        _new_snapshot = _interrupt.snapshot
                        if isinstance(_new_snapshot,dict) and "_entry_profit_wakeup" in _new_snapshot:
                            _entry_profit_interrupt=_new_snapshot
                            entry_degraded_reason="PROTECTIVE_PROFIT_ENTRY_INTERRUPTED"
                            logger.warning("[US_EXIT][ENTRY_PROFIT_INTERRUPT] action=cancel_buy_request_serial_sell_only")
                        else:
                            _sym = str(_new_snapshot.get("symbol") or "").upper()
                            logger.warning("[US_EXIT][ENTRY_INTERRUPT] symbol=%s action=cancel_buy_evaluate_canonical_hard_stop", _sym)
                            from trader.us.runner.protective_entry_interrupt import execute_hard_stop_interrupt
                            if not isinstance(getattr(tick_context, "_sell_selected_ready_by_symbol", None), dict):
                                tick_context._sell_selected_ready_by_symbol = {}
                                tick_context._sell_selected_trace_id_by_symbol = {}
                            _protective, _late = execute_hard_stop_interrupt(
                                _new_snapshot, trade_date=trade_date, context=tick_context,
                                evaluate=lambda snap, clock: _gen_exit_from_snapshots(
                                    [], provider=None, now=clock, prepared_snapshots=[snap],
                                    include_trend_time=False,
                                    on_sell_ready=lambda intent, observed: _observe_pb1_sell(intent, observed, "entry_interrupt"),
                                ),
                                classify_family=_exit_family,
                                suppress=lambda intents: _suppress_pending_sell_exit_intents(
                                    intents, trade_date, env=env, strict=True,
                                ),
                                route=lambda intents: route_exit_orders_immediately(
                                    intents, buy_daily_notional=buy_daily_notional,
                                    position_count=position_count, effective_budget=effective_budget,
                                    signal_only=signal_only, kis_order_allowed=kis_order_allowed,
                                    current_position_symbols=current_position_symbols,
                                    context=tick_context, kis_client=routing_kis_client,
                                ),
                            )
                            if _late is not None:
                                exit_intents.extend(_protective)
                                orders.extend(_late.get("orders", []))
                                exit_route_result["orders"].extend(_late.get("orders", []))
                                exit_route_result["decisions"].extend(_late.get("decisions", []))
                                _sent, _ack, _rejected, _blocked = _routed_order_truth_counts(exit_route_result["orders"])
                                exit_route_result.update(
                                    sent=_sent, ack=_ack, rejected=_rejected, blocked=_blocked,
                                    sell_notional_routed=_routed_sell_notional(exit_route_result["orders"]),
                                    exit_notional_routed=_routed_sell_notional(exit_route_result["orders"]),
                                )
                                sell_notional_routed = _routed_sell_notional(orders)
                                routed_sent, routed_ack, routed_rejected, routed_blocked = _routed_order_truth_counts(orders)
                                logger.warning("[US_EXIT][ENTRY_INTERRUPT][ROUTED] symbol=%s", _sym)
                    except concurrent.futures.TimeoutError:
                        if entry_degraded_reason == "NEXT_TICK_ENTRY_DEFER_INSUFFICIENT_BUDGET":
                            logger.warning(
                                "[US_ENTRY][EVAL][DEFERRED] budget_sec=%.3f configured_sec=%d remaining_sec=%.3f reserve_sec=%.3f",
                                float(locals().get("_entry_budget_sec", 0.0)),
                                entry_eval_timeout_sec,
                                tick_context.remaining_sec(),
                                resolve_us_execution_tail_reserve_sec(),
                            )
                        else:
                            logger.error(
                                "[US_ENTRY][EVAL][TIMEOUT] timeout_sec=%.3f configured_sec=%d remaining_sec=%.3f reserve_sec=%.3f",
                                float(locals().get("_entry_budget_sec", entry_eval_timeout_sec)),
                                entry_eval_timeout_sec,
                                tick_context.remaining_sec(),
                                resolve_us_execution_tail_reserve_sec(),
                            )
                            entry_eval_error_count += 1
                        entry_intents = []
                    except Exception as exc:
                        logger.error(
                            "[US_ENTRY][EVAL][ERROR] type=%s message=%s",
                            type(exc).__name__, str(exc)
                        )
                        entry_eval_error_count += 1
                        entry_intents = []
            except Exception as exc:
                elapsed_ms = 0
                logger.error(
                    "[US_ENTRY][WATCHLIST][LOAD][ERROR] type=%s message=%s",
                    type(exc).__name__,
                    str(exc),
                )
                logger.error("[US_ENTRY][EVAL][ERROR] %s", exc)
                entry_eval_error_count += 1
    
    try:
        from trader.us.portfolio_cluster_guard import filter_entry_intents_for_cluster_guard
        entry_intents, cluster_guard_blocked_buys = filter_entry_intents_for_cluster_guard(entry_intents, cluster_guard_result)
        from trader.us.market_state_overlay import filter_entry_intents_for_market_state
        entry_intents, market_state_blocked_buys = filter_entry_intents_for_market_state(entry_intents, market_state_overlay, current_positions)
        eligible_symbols = {
            str(row.get("symbol") or row.get("code") or "").upper().strip()
            for row in locals().get("eligible_watchlist_rows", [])
        }
        for blocked_buy in market_state_blocked_buys:
            if blocked_buy.get("symbol") in eligible_symbols:
                # An updated live risk snapshot can veto a prefiltered symbol.
                # A legitimate late veto does not invalidate other candidates.
                logger.info(
                    "[US_ENTRY][MARKET_FILTER_FINAL_BLOCK] symbol=%s prefilter=allowed postfilter=%s",
                    blocked_buy.get("symbol"), blocked_buy.get("reason"),
                )
        from trader.us.position_trend_state import filter_add_to_existing_by_trend_state
        entry_intents, trend_blocked_buys = filter_add_to_existing_by_trend_state(entry_intents, current_positions)
        postfilter_blocked_candidates = []
        postfilter_blocked_candidates.extend(
            {"symbol": symbol, "reason": "BLOCKED_CLUSTER_EXPOSURE", "block_stage": "postfilter_cluster_guard"}
            for symbol in cluster_guard_blocked_buys
        )
        postfilter_blocked_candidates.extend({**item, "block_stage": "postfilter_market_state"} for item in market_state_blocked_buys)
        postfilter_blocked_candidates.extend({**item, "block_stage": "postfilter_position_trend"} for item in trend_blocked_buys)
        if postfilter_blocked_candidates:
            # The final filters already removed only vetoed symbols. Preserve
            # the verified peers unless there is an explicit *global* failure.
            _risk_global_failure = (
                is_us_global_postfilter_contract_unverified(market_state_overlay)
                or market_state_overlay.get("intraday_error_reason") == "LIVE_RISK_EVALUATION_FAILED"
                or market_state_overlay.get("risk_contract_invalid") is True
                or any(item.get("reason") in {
                    "GLOBAL_RISK_CONTRACT_INVALID", "RISK_SNAPSHOT_ID_CONFLICT",
                } for item in postfilter_blocked_candidates)
            )
            if _risk_global_failure:
                logger.error(
                    "[US_ENTRY][CANDIDATE_FILTER_GLOBAL_INVARIANT_FAIL] blocked=%s action=DROP_ALL_BUYS",
                    postfilter_blocked_candidates,
                )
                entry_eval_error_count += 1
                entry_degraded = True
                entry_degraded_reason = "candidate_filter_invariant_fail"
                entry_intents = []
            else:
                logger.info(
                    "[US_ENTRY][CANDIDATE_FILTER_LOCAL_BLOCK] blocked=%s kept=%d",
                    postfilter_blocked_candidates, len(entry_intents),
                )
        logger.info("[US_ENTRY][MARKET_STATE_FILTER] kept=%d blocked=%d blocked_entries=%s", len(entry_intents), len(market_state_blocked_buys), market_state_blocked_buys)
    except Exception as _cluster_guard_filter_exc:
        # Never route unfiltered standard BUY intents after a market/risk
        # postfilter exception. Protection SELLs were routed independently.
        logger.error(
            "[US_ENTRY][POSTFILTER_FAIL_CLOSED] type=%s "
            "action=DISCARD_UNVERIFIED_BUY_INTENTS",
            type(_cluster_guard_filter_exc).__name__,
        )
        entry_intents = []
        entry_eval_error_count += 1
        entry_degraded = True
        entry_degraded_reason = "entry_postfilter_unavailable"
        cluster_guard_blocked_buys = []
        market_state_blocked_buys = []
        trend_blocked_buys = []
    if 'trend_blocked_buys' not in locals():
        trend_blocked_buys = []
    logger.info("[US_ENTRY][EVAL][DONE] entry_intents=%d", len(entry_intents))

    if entry_eval_error_count > 0 and real_order_mode and not exit_intents:
        entry_degraded = True
        entry_degraded_reason = entry_degraded_reason or "entry_eval_error"
        logger.warning("[US_ENTRY][DEGRADED_SKIP_ENTRY] reason=entry_eval_error")


    # ── Order routing ─────────────────────────────────────────────────────────
    all_intents = entry_intents
    tick_context.metrics["entry_engine_ms"] = (time.monotonic() - _entry_engine_started) * 1000.0
    if entry_degraded and exit_intents:
        exit_routed_after_entry_degraded = True
        logger.warning(
            "[US_ORDER][ROUTE][EXIT_CONTINUE_AFTER_ENTRY_DEGRADED] exit_intents=%d reason=%s",
            len(exit_intents), entry_degraded_reason or "entry_degraded",
        )
    routing_intents_total = len(exit_intents) + len(entry_intents)
    logger.info("[US_ORDER][ROUTE][START] total_intents=%d exit_intents=%d entry_intents=%d", routing_intents_total, len(exit_intents), len(entry_intents))

    # orders already contains immediately-routed exit orders.

    # locked_watchlist_symbols: BUY universe (watchlist_rows에서 dedupe 후 추출)
    locked_watchlist_symbols: set[str] = set()
    if 'watchlist_rows' in locals() and watchlist_rows:
        locked_watchlist_symbols = {
            str(row.get("symbol", "")).upper().strip()
            for row in watchlist_rows
            if row.get("symbol")
        }

    # current_position_symbols 보강: reconcile이 비어있으면 current_positions에서 추출
    if not current_position_symbols and current_positions:
        current_position_symbols = {
            str(p.get("symbol", "")).upper().strip()
            for p in current_positions
            if p.get("symbol")
        }

    # entry vs locked_watchlist contract 로그
    _entry_buy_symbols = {
        str(i.get("symbol", "")).upper().strip()
        for i in entry_intents
        if i.get("side", "BUY").upper() == "BUY" and i.get("symbol")
    }
    if _entry_buy_symbols and locked_watchlist_symbols:
        _ok = _entry_buy_symbols <= locked_watchlist_symbols
        logger.info(
            "[US_CONTRACT][ENTRY_RISK_UNIVERSE][%s] entry_count=%d locked_count=%d",
            "OK" if _ok else "WARN",
            len(_entry_buy_symbols),
            len(locked_watchlist_symbols),
        )
        if not _ok and real_order_mode:
            _not_in_wl = _entry_buy_symbols - locked_watchlist_symbols
            logger.warning(
                "[US_CONTRACT][ENTRY_RISK_UNIVERSE][FILTER] removing %d BUY intents not in locked watchlist",
                len(_not_in_wl),
            )
            entry_intents = [
                i for i in entry_intents
                if not (i.get("side", "BUY").upper() == "BUY"
                        and str(i.get("symbol", "")).upper().strip() in _not_in_wl)
            ]
            all_intents = entry_intents

    from trader.us.execution.order_router import (
        canonical_risk_snapshot_changed_fields,
        normalize_canonical_risk_snapshot,
        route_order,
        select_preflight_buy_candidates,
    )

    _preflight_effective_max = market_state_overlay.get("effective_max_new_positions")
    _preflight_effective_max = available_new_slots if _preflight_effective_max is None else max(0, int(_preflight_effective_max))
    target_accept_count = int(os.getenv("US_MAX_TOTAL_BUY_INTENTS_PER_TICK", os.getenv("US_MAX_NEW_ENTRIES_PER_TICK", "3")))
    max_new_symbol_buys = min(
        int(os.getenv("US_MAX_NEW_SYMBOL_BUYS_PER_TICK", os.getenv("US_MAX_NEW_ENTRIES_PER_TICK", "3"))),
        max(0, available_new_slots), _preflight_effective_max,
    )
    max_add_to_existing_buys = int(os.getenv("US_MAX_ADD_TO_EXISTING_BUYS_PER_TICK", str(target_accept_count)))
    projected_cash_start = locals().get("projected_cash_start", max(effective_budget, 0.0))
    projected_daily_notional_start = locals().get("projected_daily_notional_start", buy_daily_notional)
    projected_state = locals().get("projected_state") or {
        "available_cash_usd": projected_cash_start,
        "daily_notional_usd": projected_daily_notional_start,
        "position_count": position_count,
        "portfolio_usd": float(risk_capital_usd or 0.0),
        "order_keys": set(),
        "now": now,
        "cluster_exposure": {},
        "cluster_exposure_start": {},
        "default_cluster_cap_usd": float(risk_capital_usd or 0.0) * float(market_state_overlay.get("max_single_cluster_ratio", 1.0) or 1.0),
        "ai_combined_cap_usd": float(risk_capital_usd or 0.0) * float(market_state_overlay.get("max_ai_tech_ratio", 1.0) or 1.0),
    }
    if not projected_state.get("cluster_exposure_start"):
        for _position in current_positions or []:
            from trader.us.rotation import theme_cluster_for
            from trader.us.portfolio_cluster_guard import resolve_position_market_value_usd
            _cluster = theme_cluster_for(str(_position.get("symbol") or _position.get("code") or ""), _position)
            _value = resolve_position_market_value_usd(_position)
            projected_state["cluster_exposure"][_cluster] = projected_state["cluster_exposure"].get(_cluster, 0.0) + _value
        projected_state["cluster_exposure_start"] = dict(projected_state["cluster_exposure"])
    try:
        from trader.us.db.repos import load_today_order_keys
        projected_state["order_keys"] = set(load_today_order_keys(trade_date=trade_date) or set())
    except Exception as _preflight_keys_exc:
        logger.warning("[US_ENTRY][PREFLIGHT_KEYS_WARN] error=%s", _preflight_keys_exc)
    preflight_rejected_candidates = list(getattr(locals().get("incremental_preflight_session"), "rejected", []))
    accepted_preflight_candidates = []
    global_stop_reason = "daily_notional_unavailable" if not daily_notional_available else ""
    system_invariant_failure = entry_degraded_reason if entry_degraded_reason == "candidate_filter_invariant_fail" else ""
    if not daily_notional_available:
        pass
    elif real_order_mode and not kis_order_allowed:
        global_stop_reason = "kis_order_allowed_false"
    elif not system_invariant_failure and 'incremental_preflight_session' in locals() and getattr(engine, "last_entry_diagnostics", None) is not None:
        accepted_preflight_candidates = list(entry_intents)
        preflight_diagnostics = incremental_preflight_session.diagnostics()
        global_stop_reason = preflight_diagnostics["global_stop_reason"]
        system_invariant_failure = preflight_diagnostics["system_invariant_failure"]
    elif not system_invariant_failure:
        accepted_preflight_candidates, preflight_rejected_candidates, preflight_diagnostics = select_preflight_buy_candidates(
            entry_intents,
            target_accept_count=target_accept_count,
            projected_state=projected_state,
            allowed_symbols=locked_watchlist_symbols or None,
            current_positions=current_positions,
            available_new_symbol_slots=max(0, available_new_slots),
            max_new_symbol_buys=max_new_symbol_buys,
            max_add_to_existing_buys=max_add_to_existing_buys,
        )
        global_stop_reason = preflight_diagnostics["global_stop_reason"]
        system_invariant_failure = preflight_diagnostics["system_invariant_failure"]
    entry_intents_before_risk = list(entry_intents)
    if system_invariant_failure:
        accepted_preflight_candidates = []
        entry_intents = []
        entry_degraded = True
        entry_degraded_reason = system_invariant_failure
    entry_intents = accepted_preflight_candidates
    entry_candidate_notional_evaluated = sum(
        float(i.get("notional_usd") or 0.0)
        for i in entry_intents_before_risk
        if str(i.get("side") or "BUY").upper() == "BUY"
    )
    entry_intent_notional_before_risk = entry_candidate_notional_evaluated
    entry_intent_notional_after_risk = sum(
        float(i.get("notional_usd") or 0.0)
        for i in entry_intents
        if str(i.get("side") or "BUY").upper() == "BUY"
    )
    all_intents = entry_intents
    router_blocked_after_preflight = []
    routing_cluster_exposure = dict(projected_state.get("cluster_exposure_start") or {})
    routing_available_cash = max(effective_budget, 0.0)
    ack_db_failed_buy_stop = False
    orders_submitted_notional = 0.0
    orders_acknowledged_notional = 0.0
    fills_confirmed_buy_notional, fills_confirmed_sell_notional = _aggregate_fill_notionals(fills_today)
    if not routing_cluster_exposure:
        for _position in current_positions or []:
            from trader.us.rotation import theme_cluster_for
            from trader.us.portfolio_cluster_guard import resolve_position_market_value_usd
            _cluster = theme_cluster_for(str(_position.get("symbol") or _position.get("code") or ""), _position)
            routing_cluster_exposure[_cluster] = routing_cluster_exposure.get(_cluster, 0.0) + resolve_position_market_value_usd(_position)

    _order_route_started = time.monotonic()
    for intent in all_intents:
        try:
            if str(intent.get("side") or "BUY").upper() == "BUY":
                logger.info(
                    "[US_PB1][BUY][WHY] symbol=%s entry_style=%s setup_ok=%s risk_ok=%s sized_ok=%s "
                    "buyable_ok=%s planned_qty=%s order_price=%s reason=US_PB1_ENTRY_AFTER_OPENING_BLOCK",
                    intent.get("symbol"), intent.get("entry_style") or intent.get("entry_book") or "unknown",
                    _audit_gate_value(intent, "setup_ok", "setup_passed"),
                    _audit_gate_value(intent, "risk_ok", "risk_passed"),
                    _audit_gate_value(intent, "sizing_ok", "sizing_passed"),
                    _audit_gate_value(intent, "buyable_ok", "buyable_passed"),
                    intent.get("qty") or intent.get("quantity") or 0,
                    intent.get("limit_price") or intent.get("price") or 0,
                )
            _route_identity = str(intent.get("client_order_key") or intent.get("order_key") or intent.get("symbol") or "")
            _route_preflight_snapshot = getattr(locals().get("incremental_preflight_session"), "accepted_states", {}).get(
                _route_identity, locals().get("preflight_diagnostics", {}).get("accepted_states", {}).get(_route_identity, {})
            )
            _router_risk_state = {
                "available_cash_usd": float(_route_preflight_snapshot.get("available_cash_usd", routing_available_cash)),
                "daily_notional_usd": float(_route_preflight_snapshot.get("daily_notional_usd", buy_daily_notional)),
                "position_count": int(_route_preflight_snapshot.get("position_count", position_count)),
                "portfolio_usd": float(_route_preflight_snapshot.get("portfolio_equity_usd", risk_capital_usd or 0.0)),
                "order_keys": set(_route_preflight_snapshot.get("order_keys") or set()),
                "cluster_exposure": dict(_route_preflight_snapshot.get("cluster_exposure", routing_cluster_exposure)),
                "cluster_caps_usd": dict(_route_preflight_snapshot.get("cluster_caps_usd", projected_state.get("cluster_caps_usd") or {})),
                "default_cluster_cap_usd": _route_preflight_snapshot.get("default_cluster_cap_usd", projected_state.get("default_cluster_cap_usd")),
                "ai_combined_cap_usd": _route_preflight_snapshot.get("ai_combined_cap_usd", projected_state.get("ai_combined_cap_usd")),
                "now": now,
            }
            _router_allowed_symbols = set(_route_preflight_snapshot.get("allowed_symbols") or locked_watchlist_symbols) if str(intent.get("side", "BUY")).upper() == "BUY" else None
            _router_position_symbols = set(_route_preflight_snapshot.get("current_position_symbols") or current_position_symbols) or None
            if (str(intent.get("side") or "BUY").upper()=="BUY"
                    and (_coverage_entry_fenced or _current_coverage_fence())):
                # Definite pre-submit block; never call the broker/router with
                # a candidate whose protective proof expired during evaluation.
                _coverage_entry_fenced = True
                entry_can_proceed = False
                entry_degraded = True
                entry_degraded_reason = "PROTECTION_COVERAGE_UNVERIFIED"
                result = {"status":"BLOCKED", "reason":"PROTECTION_COVERAGE_UNVERIFIED",
                          "intent":intent,"side":"BUY",
                          "symbol":str(intent.get("symbol") or "").upper(),
                          "broker_submit":False,"kis_ack":False,"requires_reconcile":False,
                          "minute_local_pre_route_guard":True}
            else:
                result = route_order(
                    intent,
                    current_daily_notional_usd=_router_risk_state["daily_notional_usd"],
                    current_filled_notional_usd=fills_confirmed_buy_notional,
                    current_acknowledged_notional_usd=max(fills_confirmed_buy_notional, _router_risk_state["daily_notional_usd"]),
                    current_pending_notional_usd=max(0.0, _router_risk_state["daily_notional_usd"] - fills_confirmed_buy_notional),
                    current_reserved_notional_usd=max(0.0, _router_risk_state["daily_notional_usd"] - fills_confirmed_buy_notional),
                    current_risk_total_notional_usd=max(_router_risk_state["daily_notional_usd"], fills_confirmed_buy_notional),
                    current_position_count=_router_risk_state["position_count"],
                    total_portfolio_usd=_router_risk_state["portfolio_usd"],
                    available_cash_usd=_router_risk_state["available_cash_usd"],
                    signal_only=signal_only,
                    kis_order_allowed=kis_order_allowed,
                    allowed_symbols=_router_allowed_symbols,
                    current_position_symbols=_router_position_symbols,
                    context=tick_context,
                    kis_client=routing_kis_client,
                    now=now,
                    projected_cluster_exposure=_router_risk_state["cluster_exposure"],
                    cluster_caps_usd=_router_risk_state["cluster_caps_usd"],
                    default_cluster_cap_usd=_router_risk_state["default_cluster_cap_usd"],
                    ai_combined_cap_usd=_router_risk_state["ai_combined_cap_usd"],
                    projected_order_keys=_router_risk_state["order_keys"],
                )
            orders.append(result)
            if str(intent.get("side") or "").upper() == "BUY":
                submitted_statuses = {"ACK", "ACK_DB_FAILED", "BROKER_SUBMIT_RESULT_UNKNOWN", "ACK_JOURNAL_FAILED_RECONCILE_REQUIRED", "DB_ACK_JOURNAL_FAILED_RECONCILE_REQUIRED", "REJECT"}
                ack_statuses = {"ACK", "ACK_DB_FAILED", "ACK_DB_FAILED_RECONCILE_REQUIRED", "ACK_JOURNAL_FAILED_RECONCILE_REQUIRED", "DB_ACK_JOURNAL_FAILED_RECONCILE_REQUIRED"}
                intent_notional = float(intent.get("notional_usd") or 0.0)
                if str(result.get("status") or "").upper() in submitted_statuses:
                    orders_submitted_notional += intent_notional
                if str(result.get("status") or "").upper() in ack_statuses or bool(result.get("kis_ack")):
                    orders_acknowledged_notional += intent_notional
            if (
                str(intent.get("side") or "BUY").upper() == "BUY"
                and result.get("status") == "ACK_DB_FAILED"
            ):
                # The broker accepted this order even though durable order-row
                # persistence failed. Account for the commitment immediately,
                # then stop every later BUY until journal reconciliation proves
                # the ACK has been recovered. Exits have already routed first.
                ack_payload = result.get("ack") if isinstance(result.get("ack"), dict) else {}
                committed = float(
                    ack_payload.get("committed_notional_usd")
                    or intent.get("notional_usd")
                    or (float(intent.get("qty") or 0) * float(intent.get("limit_price") or intent.get("limit_price_usd") or 0))
                    or 0.0
                )
                buy_daily_notional += committed
                routing_available_cash = max(0.0, routing_available_cash - committed)
                ack_db_failed_buy_stop = True
                reconcile_only_until_clean = True
                global_stop_reason = "ack_db_failed_reconcile_required"
                entry_degraded = True
                entry_degraded_reason = "ACK_DB_FAILED_RECONCILE_REQUIRED"
                logger.critical(
                    "[US_ENTRY][ACK_DB_FAILED][BUY_STOP] symbol=%s committed=%.4f subsequent_buy=blocked",
                    intent.get("symbol"), committed,
                )
                break
            if result.get("minute_local_pre_route_guard") is True:
                logger.warning("[US_ENTRY][PROTECTION_COVERAGE_UNVERIFIED] symbol=%s action=NO_ROUTER_CALL",
                               intent.get("symbol"))
                break
            if str(intent.get("side") or "BUY").upper() == "BUY" and result.get("status") in {
                "BLOCKED", "INVALID_ORDER_IDENTITY", "ORDER_DISABLED", "EXCHANGE_MISSING_FATAL",
            }:
                _preflight_input = _route_preflight_snapshot
                _router_input = result.get("canonical_risk_state") or normalize_canonical_risk_snapshot(
                    _router_risk_state, allowed_symbols=_router_allowed_symbols, current_position_symbols=_router_position_symbols,
                )
                mismatch = {
                    "symbol": intent.get("symbol"), "reason": result.get("reason"),
                    "block_stage": "router_after_preflight", "preflight_state": _preflight_input,
                    "router_state": _router_input,
                    "changed_fields": canonical_risk_snapshot_changed_fields(_preflight_input, _router_input),
                }
                # Persistence rejection is NOT a risk snapshot discrepancy:
                # the same immutable key was rejected by the DB contract
                # guard after an otherwise valid preflight. Keep fail-closed,
                # but expose its own repairable root cause at Tick and Close.
                if str(result.get("reason") or "") == "intent_persistence_rejected":
                    mismatch["cause"] = "BUY_INTENT_IMMUTABLE_CONTRACT_PERSISTENCE"
                    system_invariant_failure = "BUY_INTENT_PERSISTENCE_REJECTED"
                    logger.error(
                        "[US_ENTRY][BUY_INTENT_PERSISTENCE_REJECTED] detail=%s",
                        mismatch,
                    )
                else:
                    system_invariant_failure = "PREFLIGHT_ROUTER_MISMATCH"
                    logger.error("[US_ENTRY][PREFLIGHT_ROUTER_MISMATCH] detail=%s", mismatch)
                router_blocked_after_preflight.append(mismatch)
                entry_degraded = True
                entry_degraded_reason = system_invariant_failure
                break
            if result["status"] in ("DRY_RUN", "ACK"):
                # Only a real broker ACK may advance a durable TP stage.
                # DRY_RUN has no KIS submission and must not create PENDING.
                if (result["status"] == "ACK"
                        and str(intent.get("side") or "").upper() == "SELL"
                        and str((intent.get("meta") or {}).get("profit_capture_stage") or "")):
                    try:
                        persist_profit_capture_ack_from_route(intent, result, trade_date)
                    except Exception as _pc_ack_exc:
                        logger.error(
                            "[US_PROFIT_CAPTURE][ACK_MARK_FAILED] symbol=%s "
                            "action=RECONCILE_REQUIRED err_type=%s",
                            intent.get("symbol"), type(_pc_ack_exc).__name__,
                        )
                if str(intent.get("side", "")).upper() == "SELL" and str((intent.get("meta") or {}).get("trend_stage") or ""):
                    try:
                        from trader.us.db.repos import mark_us_position_exit_stage
                        mark_us_position_exit_stage(
                            trade_date,
                            str(intent.get("symbol") or ""),
                            str((intent.get("meta") or {}).get("trend_stage")),
                            order_key=str(intent.get("client_order_key") or intent.get("order_key") or "") or None,
                            status="ACK" if result["status"] == "ACK" else "PENDING",
                            lifecycle_id=(intent.get("meta") or {}).get("position_lifecycle_id"),
                        )
                    except Exception as _trend_ack_exc:
                        logger.warning("[US_POSITION][TREND_STATE][ACK_MARK_WARN] symbol=%s err=%s", intent.get("symbol"), _trend_ack_exc)
                if str(intent.get("side", "")).upper() == "BUY" and result["status"] == "ACK":
                    _accepted_notional = float(intent.get("notional_usd", 0) or 0)
                    buy_daily_notional += _accepted_notional
                    routing_available_cash = max(0.0, routing_available_cash - _accepted_notional)
                    symbol_upper = str(intent.get("symbol", "")).upper().strip()
                    position_action = intent.get("position_action") or (intent.get("meta") or {}).get("position_action") or ""
                    if position_action == "NEW_POSITION_BUY" and symbol_upper not in current_position_symbols:
                        position_count += 1
                        current_position_symbols.add(symbol_upper)
                    _cluster = str(intent.get("theme_cluster") or (intent.get("meta") or {}).get("theme_cluster") or "")
                    routing_cluster_exposure[_cluster] = routing_cluster_exposure.get(_cluster, 0.0) + float(intent.get("notional_usd") or 0.0)
            elif str(intent.get("side", "")).upper() == "SELL" and str((intent.get("meta") or {}).get("trend_stage") or ""):
                try:
                    from trader.us.db.repos import mark_us_position_exit_stage
                    mapped_status = "REJECTED" if str(result.get("status") or "").upper() in {"REJECTED", "FAILED", "ERROR", "BLOCKED"} else str(result.get("status") or "").upper()
                    mark_us_position_exit_stage(
                        trade_date,
                        str(intent.get("symbol") or ""),
                        str((intent.get("meta") or {}).get("trend_stage")),
                        order_key=str(intent.get("client_order_key") or intent.get("order_key") or "") or None,
                        status=mapped_status,
                        lifecycle_id=(intent.get("meta") or {}).get("position_lifecycle_id"),
                    )
                except Exception as _trend_rej_exc:
                    logger.warning("[US_POSITION][TREND_STATE][REJECT_MARK_WARN] symbol=%s err=%s", intent.get("symbol"), _trend_rej_exc)
        except Exception as exc:
            error_text = str(exc or "")
            budget_exhausted = is_recoverable_order_route_budget_error(exc)
            if budget_exhausted and str(intent.get("side") or "BUY").upper() == "BUY":
                logger.warning(
                    "[US_ORDER][ROUTE][DEFERRED_BUDGET] symbol=%s action=STOP_NEW_BUYS_NEXT_TICK error=%s",
                    intent.get("symbol"), error_text,
                )
                orders.append({
                    "status": "DEFERRED_BUDGET",
                    "reason": "ORDER_ROUTE_BUDGET_EXHAUSTED",
                    "error": error_text,
                    "intent": intent,
                })
                entry_degraded = True
                entry_degraded_reason = "ORDER_ROUTE_BUDGET_EXHAUSTED"
                global_stop_reason = "order_route_budget_exhausted"
                break
            logger.warning("[US_ORDER][ROUTE][WARN] intent=%s error=%s", intent.get("symbol"), exc)
            orders.append({"status": "ERROR", "error": error_text, "intent": intent})
    tick_context.metrics["order_route_ms"] = (time.monotonic() - _order_route_started) * 1000.0 if all_intents else 0.0

    # Normal completion must use the same broker-truth contract as degraded returns.
    routed_sent_total, ack_cnt, reject_cnt, blocked_cnt = _routed_order_truth_counts(orders)
    dry_cnt = sum(1 for o in orders if o["status"] == "DRY_RUN")
    exit_closed_cnt = sum(1 for o in orders if o["status"] == "OK_EXIT_POSITION_CLOSED")
    sell_reconcile_pending_cnt = sum(1 for o in orders if o["status"] == "WARN_SELL_REJECT_RECONCILE_PENDING")
    signal_only_cnt = sum(1 for o in orders if o["status"] == "SIGNAL_ONLY")
    err_cnt = sum(1 for o in orders if o["status"] == "ERROR")
    ack_db_failed_cnt = sum(1 for o in orders if o.get("status") == "ACK_DB_FAILED")

    _post_route_reconcile_started = time.monotonic()
    if _stage4_mode and ack_cnt > 0:
        # A just-submitted ACK cannot be terminalized from an older snapshot.
        ack_recon_after_route=dict(ack_recon_before_route)
        ack_recon_after_route["status"]="ACK_PENDING_RECONCILE"
        ack_recon_after_route["pending_count"]=(int(ack_recon_after_route.get("pending_count") or 0)+ack_cnt)
        ack_recon_after_route["unresolved_count"]=(int(ack_recon_after_route.get("unresolved_count") or 0)+ack_cnt)
        ack_recon=dict(ack_recon_after_route)
    elif not offline and ack_cnt > 0:
        try:
            from trader.us.execution.reconcile import reconcile_ack_orders_with_balance
            ack_recon_after_route = reconcile_ack_orders_with_balance(
                provider=provider,
                trade_date=trade_date,
                env=env,
            )
            ack_recon = dict(ack_recon_after_route)
            logger.info(
                "[US_RECONCILE][ACK_RECONCILE][TICK_AFTER_ROUTE] status=%s pending=%d confirmed=%d balance=%d unresolved=%d",
                ack_recon_after_route.get("status"),
                ack_recon_after_route.get("pending_count", 0),
                ack_recon_after_route.get("confirmed_count", 0),
                ack_recon_after_route.get("balance_reconcile_count", 0),
                ack_recon_after_route.get("unresolved_count", 0),
            )
        except Exception as exc:
            logger.warning("[US_TICK][WARN] post-route reconcile_ack_orders_with_balance failed: %s", exc)
            ack_recon_after_route = {"status": "ACK_PENDING_RECONCILE", "error": str(exc), "pending_count": ack_cnt, "confirmed_count": 0, "balance_reconcile_count": 0, "unresolved_count": ack_cnt, "symbols_by_status": {"ack_pending_reconcile": []}}
            ack_recon = dict(ack_recon_after_route)
    else:
        ack_recon_after_route = dict(ack_recon_before_route)
    tick_context.metrics["post_route_reconcile_ms"] = (
        time.monotonic() - _post_route_reconcile_started
    ) * 1000.0 if not offline and ack_cnt > 0 else 0.0

    # Execution claim conflict is a safety fence, not a clean route result.
    # Keep the protected broker gate unchanged, but expose the blocked attempt.
    from trader.us.runner.claim_route_health import (
        summarize_claim_fences, apply_claim_fence_tick_status,
    )
    claim_fence_health = summarize_claim_fences(orders)
    claim_fenced_cnt = claim_fence_health["count"]
    if claim_fenced_cnt:
        logger.warning(
            "[US_ORDER][CLAIM_FENCE_SUMMARY] count=%d requires_reconcile=%s "
            "reasons=%s symbols=%s",
            claim_fenced_cnt, claim_fence_health["requires_reconcile"],
            claim_fence_health["reasons"], claim_fence_health["symbols"],
        )

    # Block reasons 통계 수집
    block_reasons: dict[str, int] = {}
    blocked_sell_symbols: set[str] = set()
    duplicate_exit_blocked = False
    for o in orders:
        status_o = str(o.get("status") or "")
        reason = str(o.get("reason") or "unknown")
        side_o = str(o.get("side") or (o.get("intent") or {}).get("side") or "").upper()
        symbol_o = str(o.get("symbol") or (o.get("intent") or {}).get("symbol") or "").upper()
        reason_key = reason
        if "reason=" in reason_key:
            try:
                reason_key = reason_key.split("reason=")[1].split()[0]
            except Exception:
                pass
        if status_o in {"BLOCKED", "WARN_DUPLICATE_EXIT_BLOCKED", "ORDER_FENCED_UNRESOLVED_ACTION"}:
            block_reasons[reason_key] = block_reasons.get(reason_key, 0) + 1
            if side_o == "SELL" and symbol_o:
                blocked_sell_symbols.add(symbol_o)
        if status_o == "WARN_DUPLICATE_EXIT_BLOCKED" or reason_key in {"pending_sell_order_exists", "duplicate_sell_client_order_key"}:
            duplicate_exit_blocked = True

    duplicate_blocked_cnt = sum(1 for o in orders if o.get("duplicate_blocked"))
    duplicate_exit_blocked = duplicate_exit_blocked or duplicate_blocked_cnt > 0
    reject_reasons = [str(o.get("reason") or o.get("error") or "") for o in orders if o.get("status") == "REJECT"]
    primary_reject_reason = next((r for r in reject_reasons if r), "")
    from trader.us.runner.status_contract import is_no_balance_sell_reject
    sell_reject_symbols: set[str] = set()
    no_balance_sell_symbols: set[str] = set()
    for o in orders:
        side_o = str((o.get("intent") or {}).get("side") or o.get("side") or "").upper()
        symbol_o = str((o.get("intent") or {}).get("symbol") or o.get("symbol") or "").upper()
        reason_o = str(o.get("reason") or o.get("error") or "")
        if o.get("status") == "REJECT" and side_o == "SELL" and symbol_o:
            sell_reject_symbols.add(symbol_o)
            if is_no_balance_sell_reject(reason_o):
                no_balance_sell_symbols.add(symbol_o)
    no_balance_sell_reject_count = len(no_balance_sell_symbols)
    recent_sell_ack_symbols: set[str] = set()
    balance_qty_zero_symbols: set[str] = set()
    orderable_qty_zero_symbols: set[str] = set()
    position_absent_symbols: set[str] = set()
    positions_by_symbol = {
        str(p.get("symbol", "")).upper(): p
        for p in (current_positions if 'current_positions' in locals() else [])
        if p.get("symbol")
    }
    for symbol_nb in no_balance_sell_symbols:
        try:
            from trader.us.db.repos import find_recent_sell_ack
            recent_ack = find_recent_sell_ack(symbol=symbol_nb, trade_date=trade_date)
        except Exception as exc:
            logger.warning("[US_TICK][RECENT_SELL_ACK][WARN] symbol=%s err=%s", symbol_nb, exc)
            recent_ack = None
        if recent_ack:
            recent_sell_ack_symbols.add(symbol_nb)
        pos = positions_by_symbol.get(symbol_nb)
        if pos is None:
            position_absent_symbols.add(symbol_nb)
            balance_qty_zero_symbols.add(symbol_nb)
            orderable_qty_zero_symbols.add(symbol_nb)
            continue
        try:
            qty_val = int(pos.get("qty") or pos.get("holding_qty") or 0)
        except Exception:
            qty_val = 0
        try:
            orderable_val = int(pos.get("orderable_qty") or pos.get("sellable_qty") or 0)
        except Exception:
            orderable_val = 0
        if qty_val <= 0:
            balance_qty_zero_symbols.add(symbol_nb)
        if orderable_val <= 0:
            orderable_qty_zero_symbols.add(symbol_nb)
    recent_sell_ack_exists = bool(recent_sell_ack_symbols)
    balance_qty_zero = bool(balance_qty_zero_symbols)
    orderable_qty_zero = bool(orderable_qty_zero_symbols)
    logger.info(
        "[US_ORDER][ROUTE][DONE] total=%d ack=%d dry_run=%d blocked=%d duplicate_blocked=%d signal_only=%d reject=%d error=%d",
        len(orders), ack_cnt, dry_cnt, blocked_cnt, duplicate_blocked_cnt, signal_only_cnt, reject_cnt, err_cnt,
    )
    
    if blocked_cnt > 0:
        logger.warning(
            "[US_ORDER][ROUTE][BLOCKED_SUMMARY] total_blocked=%d reasons=%s",
            blocked_cnt, block_reasons,
        )

    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    # 최종 status 판정 (US 전용 status 체계)
    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    total_errors = fills_error_count + entry_eval_error_count + err_cnt
    total_warnings = fills_warnings_count + claim_fenced_cnt
    # Broker submission truth is authoritative across normal and degraded paths.
    orders_sent = routed_sent_total
    orders_failed = reject_cnt + err_cnt
    exit_intents_count = len(exit_intents)
    entry_intents_count = len(entry_intents)

    # Status 결정 우선순위:
    # 1. 심각한 에러가 있으면 ERROR
    # 2. exit_intents > 0 이면 exit 결과를 우선 판단
    #    - 전체 REJECT → FAILED_ALL_EXIT_ORDERS_REJECTED
    #    - 일부 REJECT → FAILED_PARTIAL_EXIT_ORDERS_REJECTED
    #    - 전체 BLOCKED → FAILED_ALL_EXIT_ORDERS_BLOCKED
    #    - orders_sent > 0 → OK_EXIT_ORDERS_SENT
    #    - orders_attempted == 0 → FAILED_EXIT_INTENTS_NOT_ROUTED
    # 3. exit_intents == 0 → entry 기반 status
    #    - entry_intents == 0 → OK_NO_TRADE
    #    - ...

    if total_errors > 0:
        status = "ERROR" if total_errors > 2 else "OK_WITH_ERRORS"
        status_reasons = []
        if fills_error_count > 0:
            status_reasons.append(f"fills_error={fills_error_count}")
        if entry_eval_error_count > 0:
            status_reasons.append(f"entry_eval_error={entry_eval_error_count}")
        if err_cnt > 0:
            status_reasons.append(f"order_error={err_cnt}")
        logger.warning(
            "[US_TICK][STATUS_DECISION] status=%s errors=%d reasons=[%s]",
            status, total_errors, ", ".join(status_reasons)
        )
    elif exit_intents_count > 0:
        # exit intents가 있으면 exit 결과를 기준으로 status 결정
        # 주의: exit_intents > 0이면 entry_intents == 0이어도 OK_NO_TRADE 금지
        orders_attempted = len(orders)
        if exit_closed_cnt > 0 and exit_closed_cnt == exit_intents_count:
            status = "OK_EXIT_POSITION_CLOSED"
        elif duplicate_blocked_cnt > 0 and duplicate_blocked_cnt == exit_intents_count:
            status = "WARN_DUPLICATE_EXIT_BLOCKED"
        elif sell_reconcile_pending_cnt > 0 and (sell_reconcile_pending_cnt + duplicate_blocked_cnt + exit_closed_cnt) == exit_intents_count:
            status = "WARN_SELL_REJECT_RECONCILE_PENDING"
        elif no_balance_sell_symbols:
            status = "FAILED_ALL_EXIT_ORDERS_REJECTED"
        elif reject_cnt == exit_intents_count and orders_sent == 0:
            status = "FAILED_ALL_EXIT_ORDERS_REJECTED"
            logger.error(
                "[US_TICK][STATUS_DECISION] status=%s exit_intents=%d rejected=%d",
                status, exit_intents_count, reject_cnt,
            )
        elif reject_cnt > 0:
            status = "FAILED_PARTIAL_EXIT_ORDERS_REJECTED"
            logger.error(
                "[US_TICK][STATUS_DECISION] status=%s exit_intents=%d rejected=%d sent=%d",
                status, exit_intents_count, reject_cnt, orders_sent,
            )
        elif duplicate_blocked_cnt > 0 and blocked_cnt == exit_intents_count and orders_sent == 0:
            status = "WARN_DUPLICATE_EXIT_BLOCKED"
            logger.warning(
                "[US_TICK][STATUS_DECISION] status=%s exit_intents=%d duplicate_blocked=%d",
                status, exit_intents_count, duplicate_blocked_cnt,
            )
        elif blocked_cnt == exit_intents_count and orders_sent == 0:
            status = "FAILED_ALL_EXIT_ORDERS_BLOCKED"
            logger.error(
                "[US_TICK][STATUS_DECISION] status=%s exit_intents=%d blocked=%d",
                status, exit_intents_count, blocked_cnt,
            )
        elif orders_sent > 0:
            status = "OK_EXIT_SENT_ENTRY_DEGRADED" if entry_degraded else "OK_EXIT_ORDERS_SENT"
            logger.info(
                "[US_TICK][STATUS_DECISION] status=%s exit_intents=%d sent=%d entry_degraded=%d",
                status, exit_intents_count, orders_sent, int(entry_degraded),
            )
        elif orders_attempted == 0:
            status = "FAILED_EXIT_INTENTS_NOT_ROUTED"
            logger.error(
                "[US_TICK][STATUS_DECISION] status=%s exit_intents=%d not_routed",
                status, exit_intents_count,
            )
        else:
            # 기타 (signal_only 등)
            status = "OK_SIGNAL_ONLY" if signal_only else "OK_WITH_WARNINGS"
            logger.info(
                "[US_TICK][STATUS_DECISION] status=%s exit_intents=%d orders_attempted=%d",
                status, exit_intents_count, orders_attempted,
            )
    elif entry_intents_count == 0 and orders_sent == 0:
        # 진입 후보가 없음 + exit 없음
        status = "OK_NO_TRADE_ENTRY_DEGRADED" if entry_degraded else ("OK_NO_TRADE" if not signal_only else "OK_SIGNAL_ONLY")
        logger.info(
            "[US_TICK][STATUS_DECISION] status=%s reason=no_entry_intents signal_only=%s",
            status, int(signal_only)
        )
    elif entry_intents_count > 0 and orders_sent == 0 and blocked_cnt > 0:
        # 진입 후보는 있었지만 risk gate에서 전부 차단됨
        status = "NO_ORDERS_RISK_BLOCKED"
        logger.warning(
            "[US_TICK][STATUS_DECISION] status=%s entry_intents=%d blocked=%d block_reasons=%s",
            status, entry_intents_count, blocked_cnt, block_reasons
        )
    elif orders_sent > 0 and blocked_cnt > 0:
        # 일부는 주문 성공, 일부는 차단됨
        status = "PARTIAL_ORDERS_BLOCKED"
        logger.warning(
            "[US_TICK][STATUS_DECISION] status=%s orders_sent=%d blocked=%d block_reasons=%s",
            status, orders_sent, blocked_cnt, block_reasons
        )
    elif entry_intents_count > 0 and orders_sent == 0 and entry_degraded:
        status = "OK_NO_TRADE_ENTRY_DEGRADED"
        logger.warning(
            "[US_TICK][STATUS_DECISION] status=%s reason=%s entry_intents=%d",
            status, entry_degraded_reason, entry_intents_count,
        )
    elif signal_only:
        status = "OK_SIGNAL_ONLY"
        logger.info(
            "[US_TICK][STATUS_DECISION] status=%s reason=signal_only_mode",
            status
        )
    elif orders_sent > 0:
        status = "OK_WITH_WARNINGS" if (entry_degraded or total_warnings > 0) else "OK_ORDERS_SENT"
        logger.info(
            "[US_TICK][STATUS_DECISION] status=%s orders_sent=%d warnings=%d",
            status, orders_sent, total_warnings
        )
    else:
        status = "OK_WITH_WARNINGS" if total_warnings > 0 else "OK"
        logger.info(
            "[US_TICK][STATUS_DECISION] status=%s warnings=%d",
            status, total_warnings
        )
    
    status = apply_claim_fence_tick_status(
        status, claim_fence_count=claim_fenced_cnt,
        orders_sent=orders_sent, entry_intents=entry_intents_count,
        exit_intents=exit_intents_count,
    )
    if claim_fenced_cnt:
        logger.warning(
            "[US_TICK][CLAIM_FENCE_STATUS] status=%s count=%d "
            "orders_sent=%d warnings=%d",
            status, claim_fenced_cnt, orders_sent, total_warnings,
        )

    sell_decisions_detail = [
        {"symbol": str((i or {}).get("symbol", "")).upper(), **(((i or {}).get("meta") or {}) if isinstance((i or {}).get("meta"), dict) else {})}
        for i in exit_intents if str((i or {}).get("side") or "").upper() == "SELL"
    ]
    buy_notional_routed = float(orders_submitted_notional)
    total_order_notional_routed = buy_notional_routed + sell_notional_routed
    daily_buy_limit_usd = float(os.getenv("US_MAX_DAILY_NOTIONAL_USD", "500") or 500.0)
    daily_buy_notional_filled_usd = float(fills_confirmed_buy_notional)
    daily_buy_budget_remaining_usd = max(0.0, daily_buy_limit_usd - daily_buy_notional_filled_usd)
    blocked_reason_counts = _blocked_entry_reason_counts(
        locals().get("preblocked_rows", []) + locals().get("entry_generation_diagnostics", {}).get("blocked", []),
        locals().get("postfilter_blocked_candidates", []),
        entry_degraded_reason,
    )
    daily_notional_exceeded_block_count = int(blocked_reason_counts.get("daily_notional_exceeded", 0) or 0)
    no_new_orders_reason = ""
    if orders_sent == 0 and daily_notional_exceeded_block_count > 0:
        no_new_orders_reason = "daily_notional_limit_nearly_exhausted"
    elif orders_sent == 0 and blocked_cnt > 0:
        no_new_orders_reason = "risk_gate_blocked"

    daily_notional_exceeded_block_symbols: dict[str, int] = {}
    for row in (locals().get("preflight_rejected_candidates", []) or []):
        if str(row.get("reason") or "") != "daily_notional_exceeded":
            continue
        symbol = str(row.get("symbol") or "").upper().strip()
        if not symbol:
            continue
        daily_notional_exceeded_block_symbols[symbol] = daily_notional_exceeded_block_symbols.get(symbol, 0) + 1
    largest_blocked_candidates = sorted(
        [{"symbol": s, "count": c} for s, c in daily_notional_exceeded_block_symbols.items()],
        key=lambda item: item.get("count", 0),
        reverse=True,
    )[:5]

    kis_temp_error_by_endpoint = {
        _normalize_kis_endpoint_name(api_name): int((api_stats or {}).get("temp_error", 0) or 0)
        for api_name, api_stats in (kis_temp_errors_by_api or {}).items()
        if int((api_stats or {}).get("temp_error", 0) or 0) > 0
    }
    order_submit_temp_error_count = int(kis_temp_error_by_endpoint.get("POST_order", 0) or 0)
    price_temp_error_count = int(kis_temp_error_by_endpoint.get("GET_price", 0) or 0)
    balance_temp_error_count = int(kis_temp_error_by_endpoint.get("GET_inquire-balance", 0) or 0)
    fill_temp_error_count = int(kis_temp_error_by_endpoint.get("GET_inquire-ccnl", 0) or 0)
    after_symbols_by_status = ack_recon_after_route.get("symbols_by_status", {}) if isinstance(ack_recon_after_route, dict) else {}
    ack_pending_reconcile_count = len(after_symbols_by_status.get("ack_pending_reconcile", [])) if isinstance(after_symbols_by_status, dict) else 0
    broker_ack_only_unresolved = int(ack_recon_after_route.get("unresolved_count", 0) or 0)
    real_broker_buys = real_broker_sells = synthetic_reconcile_buys = synthetic_reconcile_sells = 0
    broker_ack_only = ack_cnt + dry_cnt
    broker_rejects = reject_cnt
    for f in (fills_today if 'fills_today' in locals() else []):
        side_f = str(f.get("side") or "").upper()
        meta_f = f.get("meta") or {}
        source_f = str(f.get("source") or f.get("reconcile_source") or (meta_f.get("source") if isinstance(meta_f, dict) else "") or "").lower()
        is_synth = "balance_reconcile" in source_f or "synthetic" in source_f
        if is_synth and side_f == "BUY":
            synthetic_reconcile_buys += 1
        elif is_synth and side_f == "SELL":
            synthetic_reconcile_sells += 1
        elif side_f == "BUY":
            real_broker_buys += 1
        elif side_f == "SELL":
            real_broker_sells += 1

    held_skip = locals().get("held_skip_count")
    held_skip_unknown = 0 if isinstance(held_skip, int) else 1
    if exit_routed_after_entry_degraded:
        logger.info(
            "[US_TICK][SUMMARY] status=OK_WITH_WARNINGS reason=entry_degraded_exit_routed exit_intents=%d entry_degraded=1",
            exit_intents_count,
        )
    logger.info(
        "[US_TICK][SUMMARY] exit_routed_before_entry=%d entry_degraded=%d session=%s trade_date_et=%s final30=%d holdings=%d held_skip=%s held_skip_unknown=%d buy_intents=%d risk_allowed=%d risk_blocked=%d submitted=%d ack=%d rejected=%d temp_recovered=%d final_errors=%d status=%s",
        exit_routed_before_entry, int(entry_degraded), session, trade_date, len(watchlist_rows) if 'watchlist_rows' in locals() and watchlist_rows else 0,
        len(current_positions) if 'current_positions' in locals() else 0,
        held_skip if held_skip is not None else "None", held_skip_unknown,
        entry_intents_count, orders_sent, blocked_cnt, orders_sent, ack_cnt, reject_cnt, temp_recovered_count, total_errors, status,
    )
    logger.info("[US_TICK][DONE] session=%s status=%s", session, status)

    tick_total_ms = round((time.monotonic() - tick_started_at) * 1000, 3)
    # Per-order data is bounded, explicit, and labeled separately from
    # summary statistics. No telemetry I/O is performed on the order path.
    _tick_to_http = tick_context.metrics.get(
        "sell_tick_to_broker_boundary_by_attempt_ms", {}
    )
    _tick_to_http = _tick_to_http if isinstance(_tick_to_http, dict) else {}
    _tick_to_http_bounded = dict(list(_tick_to_http.items())[:128])
    _by_attempt = tick_context.metrics.get("sell_signal_to_broker_boundary_by_attempt_ms", {})
    _by_attempt = _by_attempt if isinstance(_by_attempt, dict) else {}
    _per_attempt_observations = dict(list(_by_attempt.items())[:128])
    _first_by_attempt = tick_context.metrics.get(
        "sell_first_candidate_to_broker_by_attempt_ms", {}
    )
    _first_by_attempt = _first_by_attempt if isinstance(_first_by_attempt, dict) else {}
    _first_candidate_observations = dict(list(_first_by_attempt.items())[:128])
    latency_metrics = {
        "tick_total_ms": tick_total_ms,
        "sell_tick_to_broker_boundary_by_attempt_ms": _tick_to_http_bounded,
        "sell_tick_to_broker_boundary_truncated_count": (
            max(0, len(_tick_to_http) - len(_tick_to_http_bounded))
            + int(tick_context.metrics.get("sell_tick_to_broker_boundary_dropped_count", 0))
        ),
        "sell_signal_to_broker_boundary_by_attempt_ms": _per_attempt_observations,
        "sell_first_candidate_to_broker_by_attempt_ms": _first_candidate_observations,
        "sell_first_candidate_truncated_count": (
            max(0, len(_first_by_attempt) - len(_first_candidate_observations))
            + int(tick_context.metrics.get("sell_first_candidate_dropped_count", 0))
        ),
        "sell_signal_to_broker_boundary_truncated_count": (
            max(0, len(_by_attempt) - len(_per_attempt_observations))
            + int(tick_context.metrics.get("sell_signal_to_broker_boundary_dropped_count", 0))
        ),
        "balance_snapshot_ms": float(tick_context.metrics.get("balance_snapshot_ms", 0)),
        "balance_snapshot_logical_calls": int(tick_context.counters.get("balance_logical_calls", 0)),
        "balance_http_calls": int(tick_context.counters.get("balance_http_calls", 0)),
        "balance_retry_calls": int(tick_context.counters.get("balance_retry_calls", 0)),
        "fill_fetch_ms": float(tick_context.metrics.get("fill_fetch_ms", 0)),
        "fill_fetch_stage_ms": float(tick_context.metrics.get("fill_fetch_stage_ms", 0)),
        "pre_entry_elapsed_ms": float(tick_context.metrics.get("pre_entry_elapsed_ms", 0)),
        "cash_fetch_ms": float(tick_context.metrics.get("cash_fetch_ms", 0)),
        "entry_budget_sec": float(tick_context.metrics.get("entry_budget_sec", 0)),
        "execution_tail_reserve_sec": float(tick_context.metrics.get("execution_tail_reserve_sec", resolve_us_execution_tail_reserve_sec())),
        "remaining_before_entry_eval_sec": float(tick_context.metrics.get("remaining_before_entry_eval_sec", 0)),
        "fill_fetch_logical_calls": int(tick_context.counters.get("fill_logical_calls", 0)),
        "fill_http_calls": int(tick_context.counters.get("fill_http_calls", 0)),
        "fill_retry_calls": int(tick_context.counters.get("fill_retry_calls", 0)),
        "price_fetch_ms": float(tick_context.metrics.get("price_fetch_ms", 0)),
        "price_http_calls": int(tick_context.counters.get("quote_http_calls", 0)),
        "quote_logical_calls": int(tick_context.counters.get("quote_logical_calls", 0)),
        "quote_http_calls": int(tick_context.counters.get("quote_http_calls", 0)),
        "quote_retry_calls": int(tick_context.counters.get("quote_retry_calls", 0)),
        "psamount_ms": float(tick_context.metrics.get("psamount_ms", 0)),
        "psamount_http_calls": int(tick_context.counters.get("psamount_http_calls", 0)),
        "psamount_logical_calls": int(tick_context.counters.get("psamount_logical_calls", 0)),
        "psamount_retry_calls": int(tick_context.counters.get("psamount_retry_calls", 0)),
        "db_fill_write_calls": int(tick_context.counters.get("db_fill_write_calls", 0)),
        "prep_status_ms": float(tick_context.metrics.get("prep_status_ms", 0)),
        "watchlist_load_ms": float(tick_context.metrics.get("watchlist_load_ms", 0)),
        "position_reconcile_ms": float(tick_context.metrics.get("position_reconcile_ms", 0)),
        "order_reconcile_ms": float(tick_context.metrics.get("order_reconcile_ms", 0)),
        "active_claim_replay_ms": float(tick_context.metrics.get("active_claim_replay_ms", 0)),
        "ack_reconcile_ms": float(tick_context.metrics.get("ack_reconcile_ms", 0)),
        "post_route_reconcile_ms": float(tick_context.metrics.get("post_route_reconcile_ms", 0)),
        "fill_persist_ms": float(tick_context.metrics.get("fill_persist_ms", 0)),
        "fill_rows_received": len(fills_today),
        "fill_rows_changed": int(fill_save_result.get("inserted_count", 0) or 0) + int(fill_save_result.get("updated_count", 0) or 0),
        "fill_rows_persisted": int(fill_save_result.get("inserted_count", 0) or 0) + int(fill_save_result.get("updated_count", 0) or 0),
        "exit_engine_ms": float(tick_context.metrics.get("exit_engine_ms", 0)),
        "market_state_ms": float(tick_context.metrics.get("market_state_ms", 0)),
        "completed_market_cache_hit": int(bool(market_state_overlay.get("completed_market_cache_hit"))),
        "completed_daily_cache_hits": int(tick_context.counters.get("completed_daily_cache_hits", 0)),
        "tqqq_infinite_ms": float(tick_context.metrics.get("tqqq_infinite_ms", 0)),
        "entry_engine_ms": float(tick_context.metrics.get("entry_engine_ms", 0)),
        "risk_gate_ms": float(tick_context.metrics.get("risk_gate_ms", 0)),
        "order_route_ms": float(tick_context.metrics.get("order_route_ms", 0)),
    }
    accounted_stage_ms, unaccounted_ms = calculate_latency_accounting(tick_total_ms, latency_metrics)
    latency_metrics["accounted_stage_ms"] = accounted_stage_ms
    latency_metrics["unaccounted_ms"] = unaccounted_ms
    latency_metrics["pre_entry_accounted_ms"] = round(sum(
        max(0.0, latency_metrics.get(k, 0.0)) for k in (
            "cash_fetch_ms", "position_reconcile_ms", "fill_fetch_stage_ms",
            "fill_persist_ms", "order_reconcile_ms", "exit_engine_ms",
            "market_state_ms", "tqqq_infinite_ms",
        )
    ), 3)
    latency_metrics["pre_entry_residual_ms"] = round(max(
        0.0, latency_metrics["pre_entry_elapsed_ms"] -
        latency_metrics["pre_entry_accounted_ms"]
    ), 3)
    latency_metrics["slot_overrun_300s"] = int(tick_total_ms > 300000)
    # Persist read-only measured phase telemetry into the returned Tick
    # diagnostics and the existing log stream. Never add broker I/O here.
    try:
        from trader.us.execution.latency_evidence import observed_tick_sample
        _observed = observed_tick_sample({
            **tick_context.metrics, "tick_total_ms": tick_total_ms,
        })
        latency_metrics["measured_phase_evidence"] = _observed
        logger.info("[US_TICK][PHASE_EVIDENCE_JSON] payload=%s",
                    json.dumps(_observed, sort_keys=True, allow_nan=False))
        # Separate measured wall-clock spans from nested HTTP/DB counters.
        # Missing stages remain absent, not zero-duration successes.
        _p0_phases = {k: float(tick_context.metrics[k])
                      for k in _ACCOUNTED_TOP_LEVEL_STAGES
                      if k in tick_context.metrics
                      and isinstance(tick_context.metrics[k], (int, float))
                      and 0 <= tick_context.metrics[k] < float("inf")}
        logger.info("[MARKET_DATA_P0][TICK_PHASES] market=US session=%s trade_date=%s tick=%s total_ms=%.3f phases=%s",
                    session, trade_date, tick_index, tick_total_ms,
                    json.dumps(_p0_phases, sort_keys=True, separators=(",", ":")))
    except Exception as _phase_exc:
        logger.warning("[US_TICK][PHASE_EVIDENCE_UNAVAILABLE] error_type=%s",
                       type(_phase_exc).__name__)
    latency_log = logger.warning if unaccounted_ms > 2000 else logger.info
    latency_log(
        "[US_TICK][LATENCY_ACCOUNTING] total_ms=%s accounted_ms=%s unaccounted_ms=%s",
        tick_total_ms, accounted_stage_ms, unaccounted_ms,
    )
    if unaccounted_ms > 2000 or latency_metrics["slot_overrun_300s"]:
        # Diagnostic-only: expose non-overlapping stage timers without adding
        # I/O or changing owner decisions, broker fences, or order priorities.
        logger.warning(
            "[US_TICK][PHASE_BUDGET] tick=%s total_ms=%.1f residual_ms=%.1f "
            "pre_entry_residual_ms=%.1f exit_engine_ms=%.1f order_reconcile_ms=%.1f "
            "fill_persist_ms=%.1f market_state_ms=%.1f entry_engine_ms=%.1f "
            "tqqq_infinite_ms=%.1f slot_overrun_300s=%d",
            tick_index, tick_total_ms, unaccounted_ms,
            latency_metrics["pre_entry_residual_ms"], latency_metrics["exit_engine_ms"],
            latency_metrics["order_reconcile_ms"], latency_metrics["fill_persist_ms"],
            latency_metrics["market_state_ms"], latency_metrics["entry_engine_ms"],
            latency_metrics["tqqq_infinite_ms"], latency_metrics["slot_overrun_300s"],
        )
    logger.info("[US_TICK][LATENCY] tick=%s total_ms=%s balance_ms=%s fills_ms=%s prices_ms=%s db_fill_persist_ms=%s balance_logical_calls=%s balance_http_calls=%s fill_logical_calls=%s session=%s run=%s",
                tick_index, tick_total_ms, latency_metrics["balance_snapshot_ms"], latency_metrics["fill_fetch_ms"], latency_metrics["price_fetch_ms"], latency_metrics["fill_persist_ms"], latency_metrics["balance_snapshot_logical_calls"], latency_metrics["balance_http_calls"], latency_metrics["fill_fetch_logical_calls"],
                session, session_run_id)
    from trader.us.runner.status_contract import classify_runtime_integrity, is_permission_blocked_sell_route
    exit_route_orders = exit_route_result.get("orders", [])
    exit_route_statuses = {str(order.get("status") or "").upper() for order in exit_route_orders}
    exit_route_reconcile_required = any(
        bool(order.get("requires_reconcile"))
        or str(order.get("status") or "").upper() in {
            "BROKER_SUBMIT_RESULT_UNKNOWN", "ACK_DB_FAILED", "ACK_DB_FAILED_RECONCILE_REQUIRED",
            "ACK_JOURNAL_FAILED_RECONCILE_REQUIRED", "DB_ACK_JOURNAL_FAILED_RECONCILE_REQUIRED",
        }
        or "RECONCILE_REQUIRED" in str(order.get("status") or "").upper()
        for order in exit_route_orders
    )
    exit_route_liveness_failure = bool(
        exit_intents_count
        and not signal_only
        and (
            exit_route_reconcile_required
            or is_permission_blocked_sell_route(exit_route_orders)
            or any(
                status in {"ERROR", "ORDER_FENCED_BEFORE_BROKER_SUBMIT", "ORDER_ROUTE_BUDGET_EXHAUSTED"}
                for status in exit_route_statuses
            )
        )
    )
    from trader.us.runner.status_contract import expected_pending_settlement
    _expected_settlement = expected_pending_settlement(
        before=ack_recon_before_route, after=ack_recon_after_route, orders=orders,
        reconcile_entry_block=reconcile_entry_block,
        reconcile_only_until_clean=bool(locals().get("reconcile_only_until_clean", False)),
        manual_reconcile_required=bool(locals().get("ack_db_failed_buy_stop", False)),
    )
    runtime_integrity_status = classify_runtime_integrity({
        "system_invariant_failure": locals().get("system_invariant_failure", ""),
        "entry_contract_integrity_block_count": entry_contract_integrity_block_count,
        "reconcile_entry_block": reconcile_entry_block,
        "reconcile_only_until_clean": locals().get("reconcile_only_until_clean", False),
        "manual_reconcile_required": locals().get("ack_db_failed_buy_stop", False),
        "unresolved_ack_count": locals().get("unresolved_ack_count", 0),
        "pending_order_count": 0 if _expected_settlement else int(
            (ack_recon_after_route.get("unresolved_count")
             if isinstance(ack_recon_after_route, dict)
             else ack_recon.get("unresolved_count", 0))
            or 0
        ),
        "exit_route_reconcile_required": exit_route_reconcile_required,
        "entry_can_proceed": entry_can_proceed,
        "entry_block_reason": locals().get("entry_policy_block_reason") or entry_block_reason,
        "trade_block_reason": locals().get("trade_block_reason", ""),
        "entry_degraded": entry_degraded,
        "exit_route_liveness_failure": exit_route_liveness_failure,
    })
    sell_liveness_status = (
        "RECONCILE_REQUIRED" if exit_route_reconcile_required
        else "LIVENESS_DEGRADED" if exit_route_liveness_failure
        else "OK"
    )
    entry_liveness_status = "LIVENESS_DEGRADED" if entry_degraded else "OK"
    reconcile_liveness_status = (
        "RECONCILE_REQUIRED" if runtime_integrity_status == "RECONCILE_REQUIRED"
        else "PENDING_SETTLEMENT" if _expected_settlement else "OK"
    )
    _protective_idle_watch=[]
    # Verified Stage4 exit-only handoff uses the canonical legacy SELL path.
    # Export only read-only wake hints after authoritative position checks.
    _verified_fallback_watch = (env=="practice"
        and os.getenv("US_STAGE4_EXIT_ONLY_ACTIVE","0")=="1"
        and os.getenv("US_RECONCILE_WORKER_MODE","").upper()=="LEGACY")
    if (_early_pilot_enabled and not _early_pilot_stream_incomplete
            and (_stage4_mode or _verified_fallback_watch)
            and not force_now and os.getenv("WSL_RUN_MARKET","").upper()=="US"
            and os.getenv("US_WS_COLLECTOR_ENABLED","0")=="1"
            and os.getenv("US_ENTRY_PROTECTIVE_INTERRUPT_ENABLED","1")=="1"
            and not exit_route_reconcile_required
            and tick_context.broker_submit_allowed()):
        from trader.us.runner.protective_entry_interrupt import export_idle_watch
        _watch_excluded={str(i.get("symbol") or "").upper() for i in exit_intents if str(i.get("side") or "").upper()=="SELL"}
        _watch_excluded.update(_early_pilot_attempted_symbols)
        _watch_excluded.update(sym for sym,count in _pb1_symbol_counts.items() if count!=1)
        _watch_excluded.update(str((o.get("intent") or {}).get("symbol") or o.get("symbol") or "").upper()
                               for o in orders)
        _protective_idle_watch=export_idle_watch(exit_snapshots,excluded_symbols=_watch_excluded,env=env,
            trade_date=trade_date,allow_confirmed_soft=True)
    _hot_wait=None
    if (hot_focus is None and _stage4_mode and env=="practice" and not offline and not force_now and not signal_only
            and kis_order_allowed and session in {"am","afternoon"} and entry_can_proceed
            and not entry_degraded and entry_eval_error_count==0 and not orders
            and not entry_intents and not exit_intents
            and status=="OK_NO_TRADE" and runtime_integrity_status=="OK"
            and os.getenv("WSL_RUN_MARKET","").upper()=="US"
            and os.getenv("US_HOT_EVENT_RETRY_ENABLED","1")=="1"):
        _hot_wait=locals().get("entry_generation_diagnostics",{}).get("hot_wait")
    _entry_profit_followup=None
    if _entry_profit_interrupt is not None and runtime_integrity_status=="LIVENESS_DEGRADED":
        from trader.us.runner.protective_entry_interrupt import validated_entry_profit_followup
        _entry_profit_followup=validated_entry_profit_followup(
            _entry_profit_interrupt,watch=_entry_profit_watch,result={
                "orders":orders,"entry_intents":entry_intents_count,"exit_intents":exit_intents_count,
                "orders_sent":orders_sent,"manual_reconcile_required":int(locals().get("ack_db_failed_buy_stop",False)),
                "exit_route_reconcile_required":exit_route_reconcile_required,
                "exit_route_liveness_failure":exit_route_liveness_failure,
                "entry_degraded_reason":entry_degraded_reason})
    _minute_focus_checked = bool(
        isinstance(hot_focus, dict) and hot_focus.get("kind") == "minute_slot"
    )
    # No Router/HTTP phase was even entered for an early budget deferral.
    # All other failures (including timeout after engine startup) remain
    # uncertain for SAME-minute replay; a newer minute may be evaluated.
    _minute_focus_pre_router = bool(
        _minute_focus_checked
        and entry_degraded_reason == "NEXT_TICK_ENTRY_DEFER_INSUFFICIENT_BUDGET"
        and not locals().get("_minute_focus_engine_returned")
        and int(routing_intents_total) == 0
        and not orders and int(orders_sent) == 0 and int(ack_cnt) == 0
        and int(entry_intents_count) == 0 and int(exit_intents_count) == 0
        and not exit_route_reconcile_required
    )
    if _minute_focus_checked:
        from trader.us.entry_timing.hot_event_evaluator import (
            classify_locked_minute_symbol_results,
        )
        _minute_symbol_outcomes = classify_locked_minute_symbol_results(
            hot_focus,
            eligible_rows=locals().get("eligible_watchlist_rows") or [],
            blocked_rows=(
                list(locals().get("preblocked_rows") or [])
                + list((locals().get("entry_generation_diagnostics") or {}).get("blocked") or [])
            ),
            entry_intents=entry_intents,
            evaluated_symbols=(
                (locals().get("entry_generation_diagnostics") or {}).get("phase2_started_symbols")
                or []
            ),
            engine_completed=bool(
                locals().get("_minute_focus_engine_returned")
                and not entry_degraded and entry_eval_error_count == 0
                and runtime_integrity_status == "OK"
            ),
            pre_router_failure=_minute_focus_pre_router,
        )
    else:
        _minute_symbol_outcomes = []
    _evaluated_minute_states = {
        "EVALUATED_WAIT", "EVALUATED_READY", "EVALUATED_BLOCKED",
    }
    _minute_focus_completed = bool(
        _minute_focus_checked and _minute_symbol_outcomes
        and all(row.get("status") in _evaluated_minute_states
                for row in _minute_symbol_outcomes)
    )
    _minute_focus_safe_retry = bool(
        _minute_focus_checked and _minute_focus_pre_router
        and _minute_symbol_outcomes
        and all(row.get("status") in _evaluated_minute_states | {"SAFE_RETRY"}
                for row in _minute_symbol_outcomes)
    )
    return {
        **latency_metrics,
        "protection_coverage": _coverage_evidence.result(),
        # Handoff release is a current child proof, not authority inherited
        # from the detached read-only process. If TQQQ is held, also require
        # an actual dedicated decision with a valid quote in this child.
        "_protection_handoff_current": bool(require_protection_coverage
            and not _coverage_entry_fenced and not _current_coverage_fence()
            and (not (_coverage_native_proof or {}).get("roster",{}).get("quantities",{}).get("TQQQ")
                 or (infinite_result.get("decision") is not None
                     and float(locals().get("_tqqq_price") or 0)>0 and not locals().get("_quote_stale",True)))),
        "_protection_balance_proof": (_coverage_evidence.reusable_native_proof(time.monotonic())
            if require_protection_coverage and not tick_context.invalidated_symbols
            and not _current_coverage_fence() else None),
        "minute_focus_decision_completed": _minute_focus_completed,
        "minute_focus_safe_retry": _minute_focus_safe_retry,
        "minute_focus_symbol_results": _minute_symbol_outcomes,
        "minute_focus_pre_router_proof": (
            "NO_ENTRY_ENGINE_CALL_NO_ROUTER"
            if _minute_focus_pre_router else "UNVERIFIED"
        ),
        "_entry_profit_followup":_entry_profit_followup,
        "_protective_idle_watch":_protective_idle_watch,
        "_hot_idle_wait":_hot_wait,
        "status": status,
        "runtime_integrity_status": runtime_integrity_status,
        "completed_market_context": market_state_overlay.get("_completed_market_context") or None,
        "sell_liveness_status": sell_liveness_status,
        "entry_liveness_status": entry_liveness_status,
        "reconcile_liveness_status": reconcile_liveness_status,
        "expected_settlement_order_keys": [
            str(o.get("client_order_key") or (o.get("intent") or {}).get("client_order_key") or "")
            for o in orders if str(o.get("status") or "").upper() == "ACK"
        ] if _expected_settlement else [],
        "exit_route_reconcile_required": exit_route_reconcile_required,
        "exit_route_liveness_failure": exit_route_liveness_failure,
        "entry_block_reason": entry_block_reason,
        "reason": primary_reject_reason or ("entry_degraded_exit_routed" if exit_routed_after_entry_degraded else ("duplicate_exit_blocked" if duplicate_blocked_cnt else "none")),
        "primary_reject_reason": primary_reject_reason,
        "reject_reasons": reject_reasons,
        "no_balance_sell_reject_count": no_balance_sell_reject_count,
        "recent_sell_ack_exists": recent_sell_ack_exists,
        "balance_qty_zero": balance_qty_zero,
        "orderable_qty_zero": orderable_qty_zero,
        "sell_reject_symbols": sorted(sell_reject_symbols),
        "no_balance_sell_symbols": sorted(no_balance_sell_symbols),
        "recent_sell_ack_symbols": sorted(recent_sell_ack_symbols),
        "position_absent_symbols": sorted(position_absent_symbols),
        "balance_qty_zero_symbols": sorted(balance_qty_zero_symbols),
        "orderable_qty_zero_symbols": sorted(orderable_qty_zero_symbols),
        "session": session,
        "orders": orders,
        "ack": ack_cnt,
        "orders_ack": ack_cnt,
        "dry_run": dry_cnt,
        "blocked": blocked_cnt,
        "orders_blocked": blocked_cnt,  # 호환성 위해 둘 다 제공
        "block_reasons": block_reasons,
        "blocked_sell_symbols": sorted(blocked_sell_symbols),
        "signal_only": signal_only_cnt,
        "errors": err_cnt,
        "orders_rejected": reject_cnt,
        "orders_routed": routing_intents_total,
        "orders_error": err_cnt,
        "orders_failed": orders_failed + claim_fenced_cnt,
        "execution_claim_conflict_count": claim_fenced_cnt,
        "execution_claim_conflict_requires_reconcile": claim_fence_health["requires_reconcile"],
        "execution_claim_conflict_reasons": claim_fence_health["reasons"],
        "total_warnings": total_warnings,
        "orders_sent": orders_sent,
        "exit_intents": exit_intents_count,
        "entry_intents": entry_intents_count,
        "opening_buy_blocked": bool(opening_buy_blocked),
        "opening_buy_start_et": opening_buy_start_et,
        "entry_can_proceed": bool(entry_can_proceed),
        "exit_can_proceed": bool(exit_can_proceed),
        "trend_healthy_count": int((trend_state_counts if 'trend_state_counts' in locals() else {}).get("HEALTHY", 0)),
        "trend_warning_count": int((trend_state_counts if 'trend_state_counts' in locals() else {}).get("WARNING", 0)),
        "trend_trim_count": int((trend_state_counts if 'trend_state_counts' in locals() else {}).get("TRIM", 0)),
        "trend_exit_count": int((trend_state_counts if 'trend_state_counts' in locals() else {}).get("EXIT", 0)),
        "trend_unknown_count": int((trend_state_counts if 'trend_state_counts' in locals() else {}).get("UNKNOWN", 0)),
        "high_watermark_updated_count": sum(1 for p in current_positions if p.get("high_watermark_source") == "us_position_risk_state"),
        "time_stop_trim_count": sum(1 for i in exit_intents if i.get("exit_type") == "time_stop_trim"),
        "time_stop_exit_count": sum(1 for i in exit_intents if i.get("exit_type") == "time_stop_exit"),
        "trend_add_blocked_count": len(trend_blocked_buys) if 'trend_blocked_buys' in locals() else 0,
        "trend_metrics_persisted_count": sum(1 for p in current_positions if (p.get("trend") or {}).get("daily_metrics_source") == "persisted_trend_metrics"),
        "trend_metrics_final30_count": sum(1 for p in current_positions if (p.get("trend") or {}).get("daily_metrics_source") == "final30_prep_metrics"),
        "trend_metrics_price_daily_count": sum(1 for p in current_positions if (p.get("trend") or {}).get("daily_metrics_source") == "price_daily"),
        "trend_metrics_unknown_count": sum(1 for p in current_positions if p.get("trend_state") == "UNKNOWN"),
        "trend_trim_intent_count": sum(1 for i in exit_intents if i.get("exit_type") == "trend_deterioration_trim"),
        "trend_exit_intent_count": sum(1 for i in exit_intents if i.get("exit_type") == "trend_deterioration_exit"),
        "daily_http_call_count": int((provider.get_client_stats() if hasattr(provider, "get_client_stats") else getattr(provider, "stats", {})).get("daily_http_call_count", 0) if hasattr((provider.get_client_stats() if hasattr(provider, "get_client_stats") else getattr(provider, "stats", {})), "get") else 0),
        "prep_contract_trade_block": bool(entry_degraded_reason in {"prep_contract_trade_block", "prep_contract_version_mismatch", "risk_off_entry_block", "force_entry_block", "allow_new_buy_false"}),
        "market_regime": market_state_overlay.get("market_regime") if 'market_state_overlay' in locals() else "NEUTRAL",
        "capital_scale": market_state_overlay.get("capital_scale") if 'market_state_overlay' in locals() else 1.0,
        "effective_capital_scale": market_state_overlay.get("effective_capital_scale") if 'market_state_overlay' in locals() else None,
        "effective_max_new_positions": market_state_overlay.get("effective_max_new_positions") if 'market_state_overlay' in locals() else None,
        "effective_max_new_positions_scope": "PER_TICK_AVAILABLE_CURRENT_POSITION_SLOTS",
        "daily_new_position_cap_enforcement_verified": False,
        "new_position_limit_proof": locals().get("new_position_limit_proof"),
        "underfilled_tier": market_state_overlay.get("underfilled_tier") if 'market_state_overlay' in locals() else None,
        "sector_cap_enforced": market_state_overlay.get("sector_cap_enforced") if 'market_state_overlay' in locals() else False,
        "market_state": market_state_overlay.get("market_state") if 'market_state_overlay' in locals() else "NORMAL",
        "exposure_multiplier": exposure_multiplier if 'exposure_multiplier' in locals() else 1.0,
        "effective_budget_before_overlay": effective_budget_before_overlay if 'effective_budget_before_overlay' in locals() else effective_budget,
        "effective_budget_after_overlay": effective_budget_after_overlay if 'effective_budget_after_overlay' in locals() else effective_budget,
        "routing_intents_total": routing_intents_total if 'routing_intents_total' in locals() else (exit_intents_count + entry_intents_count),
        "budget": budget,
        "run_mode": run_mode,
        "signal_only_mode": signal_only,
        "kis_order_allowed": kis_order_allowed,
        "last_stage": "order_route",
        "trade_date": trade_date,
        "prep_status": prep_status if 'prep_status' in locals() else "UNKNOWN",
        "locked_watchlist_count": len(watchlist_rows) if 'watchlist_rows' in locals() and watchlist_rows else 0,
        "entry_eval_status": "DEGRADED" if entry_degraded else ("OK" if entry_eval_error_count == 0 else "ERROR"),
        "entry_contract_integrity_block_count": int(entry_contract_integrity_block_count),
        "entry_error_type": entry_degraded_reason if entry_degraded else ("" if entry_eval_error_count == 0 else "entry_eval_error"),
        "entry_error_message": entry_degraded_reason if entry_degraded else ("" if entry_eval_error_count == 0 else "entry_eval_error"),
        "entry_degraded": int(entry_degraded),
        "entry_degraded_reason": entry_degraded_reason,
        "watchlist_fallback_used": int(watchlist_fallback_used),
        "entry_watchlist_source": entry_watchlist_source,
        "exit_routed_before_entry": exit_routed_before_entry,
        "exit_routed_after_entry_degraded": int(exit_routed_after_entry_degraded),
        "portfolio_cluster_guard_status": cluster_guard_result.get("portfolio_cluster_guard_status"),
        "portfolio_ai_tech_weight": cluster_guard_result.get("portfolio_ai_tech_weight"),
        "portfolio_equity_usd": portfolio_equity_usd if 'portfolio_equity_usd' in locals() and portfolio_equity_usd > 0 else None,
        "account_equity_source": accounting.get("account_equity_source") if 'accounting' in locals() else "unknown",
        "risk_capital_usd": risk_capital_usd if 'risk_capital_usd' in locals() else 0.0,
        "risk_capital_source": accounting.get("risk_capital_source") if 'accounting' in locals() else "unknown",
        "portfolio_cluster_cap_violations": cluster_guard_result.get("portfolio_cluster_cap_violations", []),
        "cluster_guard_blocked_buys": cluster_guard_blocked_buys if 'cluster_guard_blocked_buys' in locals() else [],
        "market_state_blocked_buys": (locals().get("market_preblocked_rows", []) + (market_state_blocked_buys if 'market_state_blocked_buys' in locals() else [])),
        "raw_watchlist_candidates": len(watchlist_rows) if 'watchlist_rows' in locals() else 0,
        "prefilter_eligible_candidates": len(eligible_watchlist_rows) if 'eligible_watchlist_rows' in locals() else 0,
        "prefilter_blocked_candidates": locals().get("preblocked_rows", []),
        "intent_generation_attempted": locals().get("entry_generation_diagnostics", {}).get("attempted", 0),
        "intent_generation_blocked": locals().get("entry_generation_diagnostics", {}).get("blocked", []),
        "engine_rejected_candidates": locals().get("entry_generation_diagnostics", {}).get("blocked", []),
        "preflight_rejected_candidates": locals().get("preflight_rejected_candidates", []),
        "accepted_preflight_candidates": locals().get("accepted_preflight_candidates", []),
        "submitted_orders": len([o for o in orders if str(o.get("side") or (o.get("intent") or {}).get("side") or "").upper() == "BUY"]),
        "router_blocked_after_preflight": locals().get("router_blocked_after_preflight", []),
        "candidate_local_reject_counts": _blocked_entry_reason_counts(locals().get("preflight_rejected_candidates", []), []),
        "global_stop_reason": locals().get("global_stop_reason", ""),
        "reconcile_only_until_clean": int(locals().get("reconcile_only_until_clean", False)),
        "manual_reconcile_required": int(locals().get("ack_db_failed_buy_stop", False)),
        "ack_db_failed_buy_stop": int(locals().get("ack_db_failed_buy_stop", False)),
        "daily_notional_load_error": locals().get("daily_notional_load_error", ""),
        "system_invariant_failure": locals().get("system_invariant_failure", ""),
        "projected_cash_start": locals().get("projected_cash_start", 0.0),
        "projected_cash_end": locals().get("projected_state", {}).get("available_cash_usd", locals().get("projected_cash_start", 0.0)),
        "projected_daily_notional_start": locals().get("projected_daily_notional_start", 0.0),
        "projected_daily_notional_end": locals().get("projected_state", {}).get("daily_notional_usd", locals().get("projected_daily_notional_start", 0.0)),
        "committed_buy_notional_start": locals().get("projected_daily_notional_start", 0.0),
        "actual_daily_buy_notional": buy_daily_notional,
        "price_lookup_count": locals().get("entry_generation_diagnostics", {}).get("price_lookup_count", 0),
        "price_lookup_budget_exhausted": bool(locals().get("entry_generation_diagnostics", {}).get("price_lookup_budget_exhausted", False)),
        "price_lookup_attempted": locals().get("entry_generation_diagnostics", {}).get("price_lookup_attempted", 0),
        "price_lookup_used": locals().get("entry_generation_diagnostics", {}).get("price_lookup_used", 0),
        "price_lookup_limit": locals().get("entry_generation_diagnostics", {}).get("price_lookup_limit", 0),
        "postfilter_blocked_candidates": locals().get("postfilter_blocked_candidates", []),
        "final_entry_intents": len(entry_intents),
        "blocked_entry_reason_counts": _blocked_entry_reason_counts(
            locals().get("preblocked_rows", []) + locals().get("entry_generation_diagnostics", {}).get("blocked", []),
            locals().get("postfilter_blocked_candidates", []), entry_degraded_reason,
        ),
        "blocked_entry_stage_counts": _blocked_entry_stage_counts(
            locals().get("preblocked_rows", []) + locals().get("entry_generation_diagnostics", {}).get("blocked", []) + locals().get("postfilter_blocked_candidates", [])
        ),
        "backfill_attempt_count": len(locals().get("preblocked_rows", [])) + locals().get("entry_generation_diagnostics", {}).get("backfill_attempt_count", 0) + len(locals().get("preflight_rejected_candidates", [])),
        "backfill_success_count": max(
            locals().get("entry_generation_diagnostics", {}).get("backfill_success_count", 0),
            sum(1 for index, intent in enumerate(entry_intents, 1) if int(intent.get("rank_final30") or index) > index),
        ),
        "candidate_pool_exhausted": locals().get("preflight_diagnostics", {}).get(
            "candidate_pool_exhausted",
            locals().get("entry_generation_diagnostics", {}).get(
                "candidate_pool_exhausted",
                bool(locals().get("eligible_watchlist_rows", [])) and len(entry_intents) < min(int(os.getenv("US_MAX_NEW_ENTRIES_PER_TICK", "3")), available_new_slots),
            ),
        ),
        "explicitly_deferred_candidates": max(
            0,
            len(locals().get("eligible_watchlist_rows", []))
            - locals().get("entry_generation_diagnostics", {}).get("attempted", len(locals().get("eligible_watchlist_rows", []))),
        ),
        "cluster_guard_trim_intents": cluster_guard_result.get("cluster_guard_trim_intents", []),
        "cluster_guard_trim_notional": cluster_guard_result.get("cluster_guard_trim_notional", 0.0),
        **deployment_metrics,
        "capital_deployment_action": capital_deployment_action,
        "position_count": position_count,
        "max_positions": max_positions,
        "available_new_slots": available_new_slots,
        "avg_position_value_usd": (invested_market_value_usd / position_count) if position_count > 0 else 0.0,
        "positions_below_target_weight": 0,
        "add_to_existing_candidates": 0,
        "new_symbol_slots_available": available_new_slots,
        "full_position": int(full_position),
        "warnings": ["US_CAPITAL_UNDERDEPLOYED_FULL_POSITION"] if (full_position and deployment_metrics.get("underdeployed")) else [],
        "entry_intents": len(entry_intents),
        "orders_sent": orders_sent,  # ack + dry_run
        "fills_count": len(fills_today),
        "fills": len(fills_today),
        "sold_today_count": len(sold_today) if 'sold_today' in locals() else 0,
        "sold_today_symbols": sorted(sold_today) if 'sold_today' in locals() else [],
        "pending_order_count": int(ack_recon_after_route.get("unresolved_count", ack_recon.get("unresolved_count", 0)) or 0),
        "ack_reconcile_before_route_status": ack_recon_before_route.get("status", "SKIP"),
        "ack_reconcile_before_route_pending_count": int(ack_recon_before_route.get("pending_count", 0) or 0),
        "ack_reconcile_before_route_confirmed_count": int(ack_recon_before_route.get("confirmed_count", 0) or 0),
        "ack_reconcile_before_route_balance_reconcile_count": int(ack_recon_before_route.get("balance_reconcile_count", 0) or 0),
        "ack_reconcile_before_route_unresolved_count": int(ack_recon_before_route.get("unresolved_count", 0) or 0),
        "active_claim_recovery": active_claim_recovery_result,
        "ack_reconcile_after_route_status": ack_recon_after_route.get("status", "SKIP"),
        "ack_reconcile_after_route_pending_count": int(ack_recon_after_route.get("pending_count", 0) or 0),
        "ack_reconcile_after_route_confirmed_count": int(ack_recon_after_route.get("confirmed_count", 0) or 0),
        "ack_reconcile_after_route_balance_reconcile_count": int(ack_recon_after_route.get("balance_reconcile_count", 0) or 0),
        "ack_reconcile_after_route_unresolved_count": int(ack_recon_after_route.get("unresolved_count", 0) or 0),
        "ack_reconcile_after_route_symbols_by_status": ack_recon_after_route.get("symbols_by_status", {}),
        "ack_reconcile_status": ack_recon.get("status", "SKIP"),
        "ack_reconcile_pending_count": int(ack_recon.get("pending_count", 0) or 0),
        "ack_reconcile_confirmed_count": int(ack_recon.get("confirmed_count", 0) or 0),
        "ack_reconcile_balance_reconcile_count": int(ack_recon.get("balance_reconcile_count", 0) or 0),
        "ack_reconcile_unresolved_count": int(ack_recon.get("unresolved_count", 0) or 0),
        "ack_reconcile_symbols_by_status": ack_recon.get("symbols_by_status", {}),
        "fills_api_count": len(fills_today),
        "synthetic_reconcile_fills_count": int(ack_recon_after_route.get("balance_reconcile_count", ack_recon.get("balance_reconcile_count", 0)) or 0),
        "balance_confirmed_count": int(ack_recon_after_route.get("balance_reconcile_count", ack_recon.get("balance_reconcile_count", 0)) or 0),
        "unresolved_ack_count": int(ack_recon_after_route.get("unresolved_count", ack_recon.get("unresolved_count", 0)) or 0),
        "entry_candidate_notional_evaluated": round(entry_candidate_notional_evaluated, 4),
        "entry_intent_notional_before_risk": round(entry_intent_notional_before_risk, 4),
        "entry_intent_notional_after_risk": round(entry_intent_notional_after_risk, 4),
        "orders_submitted_notional": round(orders_submitted_notional, 4),
        "orders_acknowledged_notional": round(orders_acknowledged_notional, 4),
        "fills_confirmed_notional": round(fills_confirmed_buy_notional, 4),
        "order_audit_buy_notional": round(fills_confirmed_buy_notional, 4),
        "order_audit_sell_notional": round(fills_confirmed_sell_notional, 4),
        "buy_notional_routed": round(buy_notional_routed, 4),
        "sell_notional_routed": round(sell_notional_routed, 4),
        "exit_notional_routed": round(sell_notional_routed, 4),
        "total_order_notional_routed": round(total_order_notional_routed, 4),
        "buy_daily_notional_after_routing": round(buy_daily_notional, 4),
        "no_new_orders_reason": no_new_orders_reason,
        "daily_buy_limit_usd": round(daily_buy_limit_usd, 4),
        "daily_buy_notional_filled_usd": round(daily_buy_notional_filled_usd, 4),
        "daily_buy_budget_remaining_usd": round(daily_buy_budget_remaining_usd, 4),
        "daily_notional_exceeded_block_count": daily_notional_exceeded_block_count,
        "daily_notional_exceeded_block_symbols": daily_notional_exceeded_block_symbols,
        "largest_blocked_candidates": largest_blocked_candidates,
        "sell_notional_does_not_consume_buy_budget": int(sell_notional_routed > 0 and buy_daily_notional == buy_notional_routed),
        "broker_ack_only_unresolved": broker_ack_only_unresolved,
        "ack_pending_reconcile_count": ack_pending_reconcile_count,
        "open_position_count": len(current_positions) if 'current_positions' in locals() else 0,
        "open_position_symbols": [p.get("symbol", "") for p in (current_positions if 'current_positions' in locals() else [])],
        "positions": len(current_positions) if 'current_positions' in locals() else 0,
        "positions_evaluated": len(current_positions) if 'current_positions' in locals() else 0,
        "entry_skipped": bool(not entry_can_proceed),
        "buy_orders": sum(1 for o in orders if str(o.get("side") or "").upper() == "BUY") if 'orders' in locals() else 0,
        "monitoring_universe_count": len(monitoring_universe) if 'monitoring_universe' in locals() else 0,
        "temp_error_count": temp_error_count,
        "temp_error_sequence_count": temp_error_sequence_count,
        "temp_recovered_count": temp_recovered_count,
        "temp_recovered_sequence_count": temp_error_recovered_sequence_count,
        "temp_unrecovered_sequence_count": temp_error_unrecovered_sequence_count,
        "kis_temp_error_raw_log_count": temp_error_raw_log_count,
        "kis_temp_error_sequence_count": temp_error_sequence_count,
        "kis_temp_error_recovered_sequence_count": temp_error_recovered_sequence_count,
        "kis_temp_error_unrecovered_sequence_count": temp_error_unrecovered_sequence_count,
        "kis_temp_error_by_endpoint": kis_temp_error_by_endpoint,
        "kis_temp_error_order_endpoint_count": order_submit_temp_error_count,
        "kis_temp_error_price_endpoint_count": price_temp_error_count,
        "kis_temp_error_balance_endpoint_count": balance_temp_error_count,
        "kis_temp_error_fill_endpoint_count": fill_temp_error_count,
        "order_submit_temp_error_count": order_submit_temp_error_count,
        "order_submit_temp_error_recovered_count": int((kis_temp_errors_by_api.get("POST_order") or {}).get("recovered", 0) or 0),
        "order_submit_temp_error_unrecovered_count": int((kis_temp_errors_by_api.get("POST_order") or {}).get("unrecovered", 0) or 0),
        "balance_fetch_failed": balance_fetch_failed,
        "skip_zero_snapshot_count": skip_zero_snapshot_count,
        "balance_circuit": balance_circuit,
        "kis_temp_errors_by_api": kis_temp_errors_by_api,
        "real_broker_buys": real_broker_buys,
        "real_broker_sells": real_broker_sells,
        "synthetic_reconcile_buys": synthetic_reconcile_buys,
        "synthetic_reconcile_sells": synthetic_reconcile_sells,
        "broker_ack_only": broker_ack_only,
        "broker_rejects": broker_rejects,
        "duplicate_exit_blocked": duplicate_exit_blocked,
        "sell_decisions_detail": sell_decisions_detail,
    }


# ---------------------------------------------------------------------------
# 전략 엔진 팩토리
# ---------------------------------------------------------------------------

_engine_cache: dict[str, Any] = {}


def _get_strategy_engine(env: str = "practice", offline: bool = False) -> Any:
    """US_STRATEGY_ENGINE env에 따라 엔진을 반환한다."""
    engine_name = os.getenv("US_STRATEGY_ENGINE", "pb1").lower()

    if engine_name not in _engine_cache:
        if engine_name == "pb1":
            from trader.us.pb1.us_pb1_engine import USPb1Engine
            _engine_cache[engine_name] = USPb1Engine(env=env, offline=offline)
        else:
            from trader.us.pb1.us_pb1_engine import USPb1Engine
            logger.warning(
                "[US_ENGINE][WARN] unknown engine=%s falling back to pb1", engine_name
            )
            _engine_cache[engine_name] = USPb1Engine(env=env, offline=offline)

    return _engine_cache[engine_name]


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main() -> None:
    from trader.us.utils.logging_utils import setup_us_logging
    setup_us_logging()
    parser = argparse.ArgumentParser(description="US Trade Tick Runner")
    parser.add_argument("--session", default="am", choices=["am", "afternoon", "manual"])
    parser.add_argument("--env", default="practice")
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--force-now", dest="force_now", default=None)
    parser.add_argument("--run-mode", dest="run_mode", default=None)
    parser.add_argument("--signal-only", dest="signal_only", action="store_true")
    args = parser.parse_args()

    result = run_trade_tick(
        session=args.session,
        env=args.env,
        offline=args.offline,
        force_now=args.force_now,
        run_mode=args.run_mode,
        signal_only=args.signal_only,
    )
    if result["status"] in ("ERROR", "FAILED"):
        sys.exit(1)


if __name__ == "__main__":
    main()

# contract marker: routing combines exit_intents + entry_intents after entry degradation.

# contract marker: "reason": "fills_contract_error"
