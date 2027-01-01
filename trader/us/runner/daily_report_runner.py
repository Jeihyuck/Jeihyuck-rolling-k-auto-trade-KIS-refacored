# -*- coding: utf-8 -*-
"""US Daily Report Runner.

미국장 trading session 종료 후一日 summary report 생성.

Features:
- session 지원 (am, afternoon, close)
- trade_date: NY 기준 trade_date 자동 계산 또는 force_now 사용
- stale report 방지: force_now 사용 시 해당 날짜의 report 생성
- DB 기반 metrics: US order/fill/position/watchlist score contract
- fresh report guarantee: workflow 종료 후 새 report 생성 보장
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import subprocess
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)

_CONSISTENCY_SEVERITY = {"OK": 0, "DEGRADED_DB_FALLBACK_TO_KIS": 1, "SOURCE_MISMATCH": 2,
                         "REPORT_INCONSISTENT": 3, "FAILED": 5,
                         "REPORT_INCONSISTENT_POSITION_VALUE": 6}


def worsen_consistency(current: str, new: str) -> str:
    return new if _CONSISTENCY_SEVERITY.get(new, 3) > _CONSISTENCY_SEVERITY.get(current, 0) else current


def _scheduled_session_ended_failed(row: dict | None) -> bool:
    """A healthy last Tick is not proof of full AM/Afternoon coverage.

    The scheduler's final session/liveness outcome is independent of its
    execution-health dimensions. Do not mistake explicit SKIP for a failure.
    """
    if not isinstance(row, dict):
        return False
    from trader.us.runner.session_termination_evidence import classify_schedule_end
    return classify_schedule_end(row) in {"CONFIRMED_EARLY","REPORTED_EARLY","UNVERIFIED","SLOT_COVERAGE_BREACH_AT_BOUNDARY"}


def _validated_minute_partition(value):
    """Read session-attempt evidence; never infer zero from a missing legacy field."""
    keys = {"STRATEGY_EVALUATED", "PRE_SEND_BLOCKED", "PRE_SEND_DEFERRED",
            "COLLECTED_ONLY", "SKIPPED_GUARD", "SUBMIT_UNCERTAIN"}
    if not isinstance(value, dict):
        return {"status": "NOT_RECORDED"}
    counts = value.get("counts")
    totals = ("attempted_bundles", "input_members", "distinct_members", "missing_ack_members")
    if (value.get("schema") != "US_MINUTE_SESSION_PARTITION_V1"
            or value.get("unit") != "MEMBER_DISPATCH_ATTEMPT_NOT_ORDER"
            or not isinstance(counts, dict) or set(counts) != keys
            or any(type(x) is not int or x < 0 for x in counts.values())
            or any(type(value.get(k)) is not int or value[k] < 0 for k in totals)
            or sum(counts.values()) != value["input_members"]
            or value["distinct_members"] > value["input_members"]
            or value["attempted_bundles"] > value["input_members"]
            or value["input_members"] > 8 * value["attempted_bundles"]
            or value["missing_ack_members"] > counts["SUBMIT_UNCERTAIN"]):
        return {"status": "UNVERIFIED"}
    return {"status": "RECORDED", "unit": value["unit"],
            **{k: value[k] for k in totals}, "counts": dict(counts)}


def _session_phase_diagnostics(sessions_payload):
    """Report independent dimensions even if the aggregate day or session fails."""
    from trader.us.runner.session_termination_evidence import classify_schedule_end
    result = {}
    for name in ("am", "afternoon"):
        row = sessions_payload.get(name) if isinstance(sessions_payload, dict) else None
        if not isinstance(row, dict):
            result[name] = {"status": "NOT_RECORDED",
                            "minute_ack_partition": {"status": "NOT_RECORDED"}}
            continue
        coverage = row.get("protection_coverage")
        coverage = coverage if isinstance(coverage, dict) else {}
        result[name] = {
            "status": "REPORTED",
            "overall_session_status": row.get("final_status") or row.get("status") or "UNKNOWN",
            "schedule_end_classification": classify_schedule_end(row),
            "protection_coverage": {
                "status": coverage.get("status") or "NOT_RECORDED",
                "entry_blocked": coverage.get("entry_blocked"),
                "max_confirmed_gap_sec": coverage.get("max_confirmed_gap_sec"),
                "scope": coverage.get("scope"),
            },
            "sell_liveness_status": row.get("sell_liveness_status") or "UNKNOWN",
            "entry_liveness_status": row.get("entry_liveness_status") or "UNKNOWN",
            "entry_degraded": row.get("entry_degraded"),
            "entry_degraded_reason": row.get("entry_degraded_reason") or "",
            "reconcile_liveness_status": row.get("reconcile_liveness_status") or "UNKNOWN",
            "minute_ack_partition": _validated_minute_partition(row.get("minute_ack_partition")),
        }
    return result


def _native_close_phase_diagnostics(value):
    """These are raw reported phase results, not authority or complete settlement proof."""
    if not isinstance(value, dict):
        return {"status": "NOT_RECORDED"}
    phases = ("fills_status", "reconcile_status", "ack_reconcile_status")
    counts = ("ack_failed_count", "ack_unresolved_count")
    if (any(not isinstance(value.get(k), str) or not value[k] for k in phases)
            or any(type(value.get(k)) is not int or value[k] < 0 for k in counts)
            or type(value.get("position_snapshot_error")) is not bool
            or type(value.get("offline")) is not bool):
        return {"status": "UNVERIFIED",
                **{k:value[k] for k in phases if isinstance(value.get(k), str)}}
    statuses = [value[k].upper() for k in phases]
    if value["offline"]:
        status = "OFFLINE_NOT_ASSESSED"
    elif (statuses == ["OK","OK","OK"] and not any(value[k] for k in counts)
            and not value["position_snapshot_error"]):
        status = "REPORTED_PHASES_OK_NOT_FULL_SETTLEMENT_PROOF"
    else:
        status = "REPORTED_PHASES_NOT_ALL_OK"
    return {"status": status, **{k:value[k] for k in (*phases,*counts,
                "position_snapshot_error","offline")}}


def _apply_runtime_liveness_failures(report, sessions_payload, *, session):
    """Preserve all failing dimensions while distinguishing schedule evidence."""
    runtime_liveness_failures = []
    runtime_liveness_failure_reasons = []
    runtime_liveness_causal_breakdown = []
    for _name in ("am", "afternoon"):
        _row = sessions_payload.get(_name) if isinstance(sessions_payload, dict) else None
        if not isinstance(_row, dict):
            continue
        _runtime_status = str(_row.get("runtime_integrity_status") or "").upper()
        _sell_status = str(_row.get("sell_liveness_status") or "").upper()
        _entry_status = str(_row.get("entry_liveness_status") or "").upper()
        _reconcile_status = str(_row.get("reconcile_liveness_status") or "").upper()
        # P09: a scheduled session that ended early must be recorded as a
        # Close integrity failure even if the final Tick itself was healthy.
        # A clean Tick cannot prove the unattended hours were covered.
        _session_liveness = str(_row.get("liveness_status") or "").upper()
        _session_final = str(_row.get("final_status") or _row.get("status") or "").upper()
        from trader.us.runner.session_termination_evidence import classify_schedule_end
        _schedule_end = classify_schedule_end(_row)
        _early_termination_bad = _schedule_end in {"CONFIRMED_EARLY","REPORTED_EARLY"}
        _schedule_end_unverified = _schedule_end == "UNVERIFIED"
        _schedule_slots_bad = _schedule_end == "SLOT_COVERAGE_BREACH_AT_BOUNDARY"
        # A boundary-reached failed session is still a failure: termination
        # proof does not prove healthy protection/entry/reconciliation.
        _reported_session_failed = any(
            str(_row.get(field) or "").upper().startswith("FAILED")
            for field in ("liveness_status", "final_status", "status")
        )
        _sell_bad = _sell_status in {"LIVENESS_DEGRADED", "RECONCILE_REQUIRED"} or bool(_row.get("exit_route_liveness_failure"))
        _reconcile_bad = _reconcile_status == "RECONCILE_REQUIRED" or _runtime_status == "RECONCILE_REQUIRED"
        _entry_bad = _entry_status == "LIVENESS_DEGRADED" or bool(_row.get("entry_degraded"))
        if (
            _runtime_status in {"LIVENESS_DEGRADED", "RECONCILE_REQUIRED", "INTEGRITY_DEGRADED"}
            or _sell_bad or _reconcile_bad or _entry_bad or _early_termination_bad
            or _schedule_end_unverified or _schedule_slots_bad or _reported_session_failed
        ):
            _failure_reason = (
                "protective_sell_liveness_failure" if _sell_bad
                else "reconcile_liveness_failure" if _reconcile_bad
                else "entry_liveness_degraded" if _entry_bad
                else "scheduled_session_early_termination" if _early_termination_bad
                else "scheduled_session_termination_unverified" if _schedule_end_unverified
                else "scheduled_session_slot_coverage_breach" if _schedule_slots_bad
                else "runtime_integrity_degraded"
            )
            # Keep the legacy public list shape: existing dashboards compare
            # these keys exactly. Report the separate causal status alongside.
            runtime_liveness_failures.append({
                "session": _name,
                "runtime_integrity_status": _runtime_status or "UNKNOWN",
                "sell_liveness_status": _sell_status or "UNKNOWN",
            })
            runtime_liveness_failure_reasons.append({
                "session": _name,
                "reason": _failure_reason,
                "entry_liveness_status": _entry_status or "UNKNOWN",
                "reconcile_liveness_status": _reconcile_status or "UNKNOWN",
            })
            # Report *every* failing dimension, not just the highest-priority
            # legacy error. This is observation only; never downgrade fatal
            # current-day reconcile/account-integrity outcomes.
            _all_reasons = []
            if _early_termination_bad:
                _all_reasons.append("scheduled_session_early_termination")
            if _schedule_end_unverified:
                _all_reasons.append("scheduled_session_termination_unverified")
            if _schedule_slots_bad:
                _all_reasons.append("scheduled_session_slot_coverage_breach")
            if _reported_session_failed and _schedule_end == "BOUNDARY_REACHED":
                _all_reasons.append("session_failure_at_scheduled_boundary")
            if _sell_bad:
                _all_reasons.append("protective_sell_liveness_failure")
            if _reconcile_bad:
                _all_reasons.append("reconcile_liveness_failure")
            if _entry_bad:
                _all_reasons.append("entry_liveness_degraded")
            if _runtime_status in {"LIVENESS_DEGRADED", "RECONCILE_REQUIRED", "INTEGRITY_DEGRADED"}:
                _all_reasons.append("runtime_integrity_degraded")
            runtime_liveness_causal_breakdown.append({
                "session": _name,
                "all_failed_dimensions": _all_reasons,
                "runtime_integrity_status": _runtime_status or "UNKNOWN",
                "sell_liveness_status": _sell_status or "UNKNOWN",
                "entry_liveness_status": _entry_status or "UNKNOWN",
                "reconcile_liveness_status": _reconcile_status or "UNKNOWN",
                "exit_route_liveness_failure": bool(_row.get("exit_route_liveness_failure")),
                "entry_degraded": bool(_row.get("entry_degraded")),
                "session_liveness_status": _session_liveness or "UNKNOWN",
                "session_final_status": _session_final or "UNKNOWN",
                "schedule_end_classification": _schedule_end,
                "reconciliation_scope": "UNVERIFIED",
                "scope_reason": "schedule_health_does_not_prove_current_vs_historical_lineage",
            })
    report["runtime_liveness_failures"] = runtime_liveness_failures
    report["runtime_liveness_failure_reasons"] = runtime_liveness_failure_reasons
    report["runtime_liveness_causal_breakdown"] = runtime_liveness_causal_breakdown
    if session == "close" and runtime_liveness_failures:
        for _reason in sorted({row["reason"] for row in runtime_liveness_failure_reasons}):
            report["errors"].append(f"CLOSE_INTEGRITY_FAILED: {_reason}")
        report["report_consistency"] = worsen_consistency(report.get("report_consistency", "OK"), "FAILED")
        report["close_integrity_status"] = (
            "RECONCILE_REQUIRED"
            if report.get("close_integrity_status") == "RECONCILE_REQUIRED" or any(
                row["runtime_integrity_status"] == "RECONCILE_REQUIRED"
                or row["sell_liveness_status"] == "RECONCILE_REQUIRED"
                for row in runtime_liveness_failures
            )
            else "INTEGRITY_DEGRADED"
        )
    return runtime_liveness_causal_breakdown


def _broker_recovery_health_errors(health: dict | None) -> list[str]:
    if not isinstance(health, dict) or health.get("available") is not True:
        return ["BROKER_RECOVERY_HEALTH_UNAVAILABLE"]
    errors = []
    for field, error in (
        ("recovery_health_error_count", "BROKER_RECOVERY_HEALTH_ERRORS"),
        ("unattributed_broker_fills", "BROKER_FILLS_UNATTRIBUTED"),
        ("broker_fill_rebound_failure_count", "BROKER_FILL_REBOUND_FAILED"),
        # This legacy metric counts blocked execution-claim conflicts, NOT broker submits.
        # Keep it fatal, but do not report it as an actual duplicate order submission.
        ("duplicate_semantic_submit_detection_count", "EXECUTION_CLAIM_CONFLICT_BLOCKED"),
        ("broker_local_cumulative_fill_mismatch_count", "BROKER_LOCAL_FILL_MISMATCH"),
        ("unresolved_execution_actions", "UNRESOLVED_EXECUTION_ACTIONS"),
        ("filled_sell_missing_cost_basis_count", "FILLED_SELL_COST_BASIS_MISSING"),
        ("stale_pending_exit_stage_after_fill_count", "STALE_PENDING_EXIT_STAGE_AFTER_FILL"),
        ("closed_lifecycle_open_state_count", "CLOSED_LIFECYCLE_OPEN_STATE"),
    ):
        try:
            count = int(health.get(field) or 0)
        except (TypeError, ValueError, OverflowError):
            count = 1
        if count > 0:
            errors.append(f"{error}:{count}")
    return errors


def _fill_is_synthetic(fill: dict) -> bool:
    meta = fill.get("meta") or {}
    if isinstance(meta, str):
        try: meta = json.loads(meta)
        except Exception: meta = {}
    return bool(meta.get("is_synthetic") or meta.get("synthetic") or meta.get("synthetic_fill")
                or meta.get("fill_evidence_type") in {"BALANCE_DELTA_SYNTHETIC", "LEGACY_SYNTHETIC"})

def _positive_float(value: object) -> float | None:
    """A nonfinite KIS execution price is never proof of a valid fill."""
    import math
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) and number > 0 else None


def _order_lifecycle_truth(status: str, timeline: dict) -> dict[str, bool]:
    """Report only broker-confirmed terminal lifecycle facts."""
    normalized = str(status or "").upper()
    return {
        "acknowledged": normalized in {"ACK", "ACKED", "ACCEPTED", "FILLED", "PARTIALLY_FILLED"},
        "open": normalized in {"OPEN", "PENDING", "PARTIALLY_FILLED"},
        "partially_filled": normalized == "PARTIALLY_FILLED",
        "filled": normalized == "FILLED",
        "cancelled": normalized == "CANCELLED" or str(timeline.get("broker_status") or "").upper() == "CANCELLED",
    }


def _sell_audit_pnl(order: dict, meta: dict, timeline: dict, status: str) -> dict:
    """Calculate reportable filled-SELL PnL when journal metadata is incomplete."""
    fill_price = _positive_float(timeline.get("fill_price"))
    if fill_price is None and status in {"FILLED", "PARTIALLY_FILLED"}:
        fill_price = _positive_float(order.get("fill_price")) or _positive_float(order.get("avg_price_usd"))
    filled_qty = _positive_float(timeline.get("filled_qty")) or _positive_float(order.get("qty_filled"))
    cost_basis = next((value for value in (
        _positive_float(meta.get("broker_avg_price")), _positive_float(meta.get("avg_cost")),
        _positive_float(meta.get("entry_price")), _positive_float(order.get("avg_price_usd")),
        _positive_float(order.get("reconciled_avg_price")), _positive_float(order.get("kis_avg_price")),
    ) if value is not None), None)
    gross = _safe_number(meta.get("gross_realized_pnl"))
    # A profit number alone cannot validate a filled SELL with missing broker
    # price/quantity. Keep it unknown; never publish NaN/Infinity as profit.
    if fill_price is None or filled_qty is None:
        gross = None
    if gross is None and fill_price is not None and filled_qty is not None and cost_basis is not None:
        gross = round((fill_price - cost_basis) * filled_qty, 6)
    return_rate = (fill_price / cost_basis) - 1 if fill_price is not None and cost_basis is not None else None
    filled_status = status in {"FILLED", "PARTIALLY_FILLED"}
    missing_fill_price = filled_status and filled_qty is not None and fill_price is None
    missing_cost_basis = filled_status and fill_price is not None and filled_qty is not None and cost_basis is None
    missing_metadata = filled_status and not any((
        meta.get("reason"), meta.get("exit_reason"), meta.get("profit_capture_stage"),
        meta.get("position_lifecycle_id"), meta.get("broker_avg_price"), meta.get("entry_price"), meta.get("avg_cost"),
    ))
    return {"fill_price": fill_price, "filled_qty": filled_qty, "gross_realized_pnl": gross,
            "return_rate_at_fill": return_rate, "missing_metadata": missing_metadata,
            "missing_cost_basis": missing_cost_basis,
            "missing_fill_price": missing_fill_price,
            "error": (
                "ERROR_MISSING_SELL_FILL_PRICE" if missing_fill_price
                else "ERROR_MISSING_SELL_COST_BASIS" if missing_cost_basis else None
            )}


def _safe_number(value: object) -> float | None:
    import math
    try:
        if value in (None, ""):
            return None
        number = float(value)
        return number if math.isfinite(number) else None
    except (TypeError, ValueError, OverflowError):
        return None


def _fill_event_sort_key(fill: dict) -> tuple:
    """Stable chronological key for same-day fill allocation."""
    raw_meta = fill.get("meta")
    if isinstance(raw_meta, dict):
        meta = raw_meta
    elif isinstance(raw_meta, str):
        try:
            meta = json.loads(raw_meta)
        except Exception:
            meta = {}
    else:
        meta = {}
    timestamp = str(
        fill.get("allocation_sort_at")
        or fill.get("filled_at")
        or fill.get("observed_at")
        or meta.get("observed_at")
        or meta.get("order_timestamp")
        or ""
    )
    return (
        timestamp,
        str(fill.get("order_no") or ""),
        str(fill.get("client_order_key") or ""),
        str(fill.get("side") or ""),
    )


def _allocate_eod_same_day_buy_lots(
    *,
    fill_rows: list[dict],
    positions: dict[str, dict],
) -> dict[str, dict]:
    """Allocate EOD remaining inventory to same-day BUY fills once per symbol.

    Reporting-only attribution uses FIFO over an inferred opening-position lot
    followed by authoritative same-day fills in chronological order.  This
    prevents multiple BUY orders from independently claiming the same EOD
    shares after later SELLs.
    """
    active_by_symbol: dict[str, list[dict]] = {}
    for fill in fill_rows or []:
        raw_meta = fill.get("meta")
        if isinstance(raw_meta, dict):
            meta = raw_meta
        elif isinstance(raw_meta, str):
            try:
                meta = json.loads(raw_meta)
            except Exception:
                meta = {}
        else:
            meta = {}
        if meta.get("accounting_active") is False:
            continue
        if bool(meta.get("is_synthetic") or meta.get("synthetic") or meta.get("synthetic_fill")):
            continue
        evidence = str(meta.get("fill_evidence_type") or fill.get("fill_evidence_type") or "")
        if evidence in {"BALANCE_DELTA_SYNTHETIC", "LEGACY_SYNTHETIC"}:
            continue
        symbol = str(fill.get("symbol") or "").upper().strip()
        side = str(fill.get("side") or "").upper()
        qty = _safe_number(fill.get("qty")) or 0.0
        if not symbol or side not in {"BUY", "SELL"} or qty <= 0:
            continue
        active_by_symbol.setdefault(symbol, []).append(fill)

    allocations: dict[str, dict] = {}
    for symbol, fills in active_by_symbol.items():
        eod_qty = _safe_number((positions.get(symbol) or {}).get("qty")) or 0.0
        fills = sorted(fills, key=_fill_event_sort_key)
        total_buy = sum((_safe_number(f.get("qty")) or 0.0) for f in fills if str(f.get("side") or "").upper() == "BUY")
        total_sell = sum((_safe_number(f.get("qty")) or 0.0) for f in fills if str(f.get("side") or "").upper() == "SELL")

        opening_qty_evidence = None
        if fills:
            first_meta_raw = fills[0].get("meta")
            if isinstance(first_meta_raw, dict):
                first_meta = first_meta_raw
            elif isinstance(first_meta_raw, str):
                try:
                    first_meta = json.loads(first_meta_raw)
                except Exception:
                    first_meta = {}
            else:
                first_meta = {}
            for key in ("pre_order_holding_qty", "pre_order_position_qty"):
                value = _safe_number(first_meta.get(key))
                if value is not None and value >= 0:
                    opening_qty_evidence = value
                    break
        opening_qty = (
            max(0.0, opening_qty_evidence)
            if opening_qty_evidence is not None
            else max(0.0, eod_qty - total_buy + total_sell)
        )

        inventory: list[dict] = []
        if opening_qty > 0:
            inventory.append({
                "kind": "OPENING",
                "remaining_qty": opening_qty,
                "client_order_key": "",
                "price": None,
            })

        for fill in fills:
            side = str(fill.get("side") or "").upper()
            qty = _safe_number(fill.get("qty")) or 0.0
            if side == "BUY":
                key = str(fill.get("client_order_key") or fill.get("order_no") or "")
                price = _safe_number(fill.get("price_usd") or fill.get("price"))
                inventory.append({
                    "kind": "SAME_DAY_BUY",
                    "remaining_qty": qty,
                    "client_order_key": key,
                    "price": price,
                })
                bucket = allocations.setdefault(key, {
                    "symbol": symbol,
                    "filled_qty": 0.0,
                    "remaining_qty": 0.0,
                    "remaining_cost_basis_usd": 0.0,
                    "source": "AUTHORITATIVE_KIS_BUY_FILL_FIFO",
                })
                bucket["filled_qty"] += qty
                continue

            to_sell = qty
            idx = 0
            while to_sell > 1e-9 and idx < len(inventory):
                lot = inventory[idx]
                available = max(0.0, float(lot.get("remaining_qty") or 0.0))
                if available <= 1e-9:
                    idx += 1
                    continue
                consumed = min(available, to_sell)
                lot["remaining_qty"] = available - consumed
                to_sell -= consumed
                if lot["remaining_qty"] <= 1e-9:
                    idx += 1

        # Reconcile reporting attribution to authoritative EOD qty if fill
        # history contains unexpected gaps.  Never allocate more than EOD.
        remaining_inventory_qty = sum(max(0.0, float(l.get("remaining_qty") or 0.0)) for l in inventory)
        excess = max(0.0, remaining_inventory_qty - eod_qty)
        if excess > 1e-9:
            # Trim newest same-day lots first only as an integrity fallback;
            # normal complete fill histories should require no trim.
            for lot in reversed(inventory):
                if excess <= 1e-9:
                    break
                available = max(0.0, float(lot.get("remaining_qty") or 0.0))
                if available <= 1e-9:
                    continue
                cut = min(available, excess)
                lot["remaining_qty"] = available - cut
                excess -= cut

        for lot in inventory:
            if lot.get("kind") != "SAME_DAY_BUY":
                continue
            key = str(lot.get("client_order_key") or "")
            if not key:
                continue
            remaining = max(0.0, float(lot.get("remaining_qty") or 0.0))
            price = _safe_number(lot.get("price"))
            bucket = allocations.setdefault(key, {
                "symbol": symbol,
                "filled_qty": 0.0,
                "remaining_qty": 0.0,
                "remaining_cost_basis_usd": 0.0,
                "source": "AUTHORITATIVE_KIS_BUY_FILL_FIFO",
            })
            bucket["remaining_qty"] += remaining
            if price is not None:
                bucket["remaining_cost_basis_usd"] += remaining * price

    return allocations


def _build_trade_reason_pnl_summary(order_audit: list[dict], position_rows: list[dict],
                                    fill_rows: list[dict] | None = None) -> dict:
    """Build auditable reasons plus realized PnL and non-duplicated EOD BUY-lot PnL."""
    positions: dict[str, dict] = {}
    for row in position_rows or []:
        symbol = str(row.get("symbol") or row.get("pdno") or "").upper().strip()
        if not symbol:
            continue
        meta = row.get("meta") if isinstance(row.get("meta"), dict) else {}
        qty = _safe_number(row.get("qty") or row.get("holding_qty")) or 0.0
        avg = _safe_number(row.get("avg_cost") or row.get("avg_price") or row.get("entry_price"))
        px = _safe_number(row.get("current_px") or row.get("current_price") or row.get("current_price_usd") or row.get("last_price"))
        unreal = _safe_number(row.get("unrealized_pnl_usd"))
        if unreal is None and qty > 0 and avg and px:
            unreal = (px - avg) * qty
        unreal_pct = ((px / avg) - 1.0) * 100.0 if avg and px else None
        positions[symbol] = {
            "qty": qty, "avg_cost": avg, "current_price": px,
            "unrealized_pnl_usd": round(unreal, 4) if unreal is not None else None,
            "unrealized_pnl_pct": round(unreal_pct, 4) if unreal_pct is not None else None,
            "entry_reason": meta.get("entry_reason") or row.get("entry_reason"),
            "entry_strategy": meta.get("entry_strategy") or row.get("entry_strategy"),
        }

    authoritative_sell_pnl: dict[str, float] = {}
    authoritative_sell_pct: dict[str, float] = {}
    for fill in fill_rows or []:
        raw_meta = fill.get("meta")
        if isinstance(raw_meta, dict):
            meta = raw_meta
        elif isinstance(raw_meta, str):
            try:
                meta = json.loads(raw_meta)
            except Exception:
                meta = {}
        else:
            meta = {}
        if meta.get("accounting_active") is False:
            continue
        if bool(meta.get("is_synthetic") or meta.get("synthetic") or meta.get("synthetic_fill")):
            continue
        evidence = str(meta.get("fill_evidence_type") or fill.get("fill_evidence_type") or "")
        if evidence in {"BALANCE_DELTA_SYNTHETIC", "LEGACY_SYNTHETIC"}:
            continue
        if str(fill.get("side") or "").upper() != "SELL":
            continue
        key = str(fill.get("client_order_key") or fill.get("order_no") or "")
        pnl = _safe_number(fill.get("realized_pnl_usd"))
        if pnl is None:
            pnl = _safe_number(meta.get("realized_pnl_usd"))
        pct = _safe_number(fill.get("realized_pnl_pct"))
        if pct is None:
            pct = _safe_number(meta.get("realized_pnl_pct"))
        if key and pnl is not None:
            authoritative_sell_pnl[key] = authoritative_sell_pnl.get(key, 0.0) + pnl
            if pct is not None:
                authoritative_sell_pct[key] = pct

    allocation_fill_rows = list(fill_rows or [])
    observed_order_keys: set[str] = set()
    for fill in allocation_fill_rows:
        for candidate in (fill.get("client_order_key"), fill.get("order_no")):
            if candidate:
                observed_order_keys.add(str(candidate))

    # If canonical fill rows are unavailable for an otherwise filled order,
    # feed order-audit evidence into the same chronological ledger.  Do not
    # fall back to independent per-BUY EOD caps, which can double-count shares.
    for audit in order_audit or []:
        side = str(audit.get("side") or "").upper()
        if side not in {"BUY", "SELL"}:
            continue
        key = str(audit.get("client_order_key") or audit.get("canonical_order_no") or audit.get("raw_order_no") or "")
        if not key or key in observed_order_keys:
            continue
        qty = _safe_number(audit.get("filled_qty")) or 0.0
        price = _safe_number(audit.get("fill_price"))
        if qty <= 0 or price is None:
            continue
        allocation_fill_rows.append({
            "symbol": audit.get("symbol"),
            "side": side,
            "qty": qty,
            "price_usd": price,
            "client_order_key": key,
            # Reporting allocation may use an observed/ACK/order time as an
            # ordering hint only. No broker execution time was proven here.
            "filled_at": None,
            "allocation_sort_at": (audit.get("legacy_fill_ordering_hint_at") or audit.get("filled_at")
                                   or audit.get("acknowledged_at") or audit.get("submitted_at") or ""),
            "meta": {
                "is_synthetic": False,
                "fill_evidence_type": "ORDER_AUDIT_FILL_FALLBACK",
                "pre_order_holding_qty": audit.get("pre_order_holding_qty"),
                "pre_order_position_qty": audit.get("pre_order_holding_qty"),
            },
        })
        observed_order_keys.add(key)

    buy_allocations = _allocate_eod_same_day_buy_lots(
        fill_rows=allocation_fill_rows,
        positions=positions,
    )

    trades: list[dict] = []
    realized_total = 0.0
    realized_known = 0
    same_day_buy_lot_unrealized_total = 0.0
    same_day_buy_lot_basis_total = 0.0
    consumed_buy_keys: set[str] = set()

    for audit in order_audit or []:
        symbol = str(audit.get("symbol") or "").upper().strip()
        side = str(audit.get("side") or "").upper()
        item = dict(audit)
        if side == "SELL":
            fill_key = str(audit.get("client_order_key") or audit.get("canonical_order_no") or audit.get("raw_order_no") or "")
            pnl = authoritative_sell_pnl.get(fill_key)
            if pnl is None:
                pnl = _safe_number(audit.get("gross_realized_pnl"))
                item["pnl_source"] = "ORDER_AUDIT_RECONSTRUCTED" if pnl is not None else "UNKNOWN"
            else:
                item["pnl_source"] = "AUTHORITATIVE_KIS_FILL"
                item["gross_realized_pnl"] = round(pnl, 4)
                if fill_key in authoritative_sell_pct:
                    item["return_rate_at_fill_pct"] = authoritative_sell_pct[fill_key]
            if pnl is not None:
                realized_total += pnl
                realized_known += 1
            item["pnl_kind"] = "REALIZED"

        elif side == "BUY":
            pos = positions.get(symbol) or {}
            item.update({
                "eod_position_qty": pos.get("qty"),
                "eod_position_avg_cost": pos.get("avg_cost"),
                "eod_price": pos.get("current_price"),
                "eod_position_unrealized_pnl_usd": pos.get("unrealized_pnl_usd"),
                "eod_position_unrealized_pnl_pct": pos.get("unrealized_pnl_pct"),
            })

            fill_key = str(audit.get("client_order_key") or audit.get("canonical_order_no") or audit.get("raw_order_no") or "")
            allocation = buy_allocations.get(fill_key) or {}
            duplicate_audit = bool(fill_key and fill_key in consumed_buy_keys)
            if fill_key:
                consumed_buy_keys.add(fill_key)
            filled_qty = 0.0 if duplicate_audit else float(allocation.get("filled_qty") or 0.0)
            lot_qty = 0.0 if duplicate_audit else float(allocation.get("remaining_qty") or 0.0)
            lot_basis = 0.0 if duplicate_audit else float(allocation.get("remaining_cost_basis_usd") or 0.0)
            eod_price = _safe_number(pos.get("current_price"))
            lot_pnl = (lot_qty * eod_price - lot_basis) if lot_qty > 0 and eod_price is not None else 0.0
            lot_pct = (lot_pnl / lot_basis) * 100.0 if lot_basis > 0 else None

            # Legacy/order-audit fallback only when authoritative BUY fill rows
            # are unavailable for this order.
            lot_source = str(allocation.get("source") or "UNKNOWN")
            if not allocation and eod_price is not None and not duplicate_audit:
                fallback_qty = _safe_number(audit.get("filled_qty")) or 0.0
                fallback_price = _safe_number(audit.get("fill_price"))
                if fallback_qty > 0 and fallback_price is not None:
                    max_open_qty = min(fallback_qty, _safe_number(pos.get("qty")) or 0.0)
                    filled_qty = fallback_qty
                    lot_qty = max_open_qty
                    lot_basis = lot_qty * fallback_price
                    lot_pnl = lot_qty * (eod_price - fallback_price)
                    lot_pct = (lot_pnl / lot_basis) * 100.0 if lot_basis > 0 else None
                    lot_source = "ORDER_AUDIT_FILL_FALLBACK"

            item.update({
                "same_day_buy_filled_qty": filled_qty if filled_qty > 0 else None,
                "same_day_buy_lot_qty": lot_qty if lot_qty > 0 else None,
                "same_day_buy_lot_attribution": "SYMBOL_CHRONOLOGICAL_FIFO",
                "same_day_buy_lot_cost_basis_usd": round(lot_basis, 4) if lot_basis > 0 else None,
                "same_day_buy_lot_unrealized_pnl_usd": round(lot_pnl, 4) if lot_qty > 0 else None,
                "same_day_buy_lot_unrealized_pnl_pct": round(lot_pct, 4) if lot_pct is not None else None,
                "same_day_buy_lot_pnl_source": lot_source,
                "pnl_kind": "SAME_DAY_BUY_LOT_UNREALIZED_EOD",
            })
            if lot_qty > 0:
                same_day_buy_lot_unrealized_total += lot_pnl
                same_day_buy_lot_basis_total += lot_basis
        trades.append(item)

    same_day_buy_lot_pct = (
        (same_day_buy_lot_unrealized_total / same_day_buy_lot_basis_total) * 100.0
        if same_day_buy_lot_basis_total > 0 else None
    )
    return {
        "accounting_basis": "gross_before_fees_unless_fees_available",
        "buy_lot_attribution": "SYMBOL_CHRONOLOGICAL_FIFO",
        "realized_pnl_usd": round(realized_total, 4),
        "realized_trade_count_with_pnl": realized_known,
        "realized_pnl_status": (
            "PARTIAL_UNVERIFIED" if sum(
                1 for trade in trades
                if trade.get("side") == "SELL" and (
                    (trade.get("lifecycle") or {}).get("filled")
                    or (trade.get("lifecycle") or {}).get("partially_filled")
                ) and trade.get("pnl_source") == "UNKNOWN"
            ) else "VERIFIED"
        ),
        "realized_pnl_usd_is_verified_subtotal": True,
        "same_day_buy_lot_unrealized_pnl_usd": round(same_day_buy_lot_unrealized_total, 4),
        "same_day_buy_lot_cost_basis_usd": round(same_day_buy_lot_basis_total, 4),
        "same_day_buy_lot_unrealized_pnl_pct": round(same_day_buy_lot_pct, 4) if same_day_buy_lot_pct is not None else None,
        "gross_trade_day_impact_usd": round(realized_total + same_day_buy_lot_unrealized_total, 4),
        "trade_details": trades,
        "position_pnl_snapshot": positions,
    }


def _position_market_value_usd(position: dict) -> float:
    """Return the best available USD market value from DB or KIS balance rows."""
    for key in (
        "market_value_usd",
        "market_value",
        "total_pvs_usd",
        "eval_amount_usd",
        "eval_amount",
        "ord_psbl_amt",
        "evlu_amt", "frcr_evlu_amt2", "ovrs_stck_evlu_amt",
    ):
        try:
            value = float(position.get(key) or 0)
        except (TypeError, ValueError, AttributeError):
            value = 0.0
        if value > 0:
            return value
    try:
        qty = float(position.get("qty") or position.get("holding_qty") or 0)
        price = float(position.get("current_price_usd") or position.get("current_price")
                      or position.get("current_px") or position.get("last_price") or 0)
        if qty > 0 and price > 0:
            return qty * price
    except (TypeError, ValueError, AttributeError):
        pass
    return 0.0


def _extract_positions_from_payload(payload: object) -> list[dict]:
    if not isinstance(payload, dict):
        return []
    for key in ("final_balance_positions", "kis_final_balance_positions_detail", "balance_positions", "positions_detail", "positions"):
        rows = payload.get(key)
        if isinstance(rows, list) and rows and all(isinstance(row, dict) for row in rows):
            return rows
    final_balance = payload.get("final_balance") or payload.get("kis_final_balance") or payload.get("balance_snapshot")
    if isinstance(final_balance, dict):
        return _extract_positions_from_payload(final_balance)
    return []


def _load_close_final_balance_positions(trade_date: str) -> list[dict]:
    """Load close-session KIS final balance positions persisted by session reports."""
    candidates = [
        Path("reports/us_daily") / trade_date / "close_summary.json",
        Path("reports/us_daily") / trade_date / "close" / "us_daily_report.json",
        Path("reports/us_daily/latest_us_daily_report.json"),
    ]
    for path in candidates:
        try:
            if not path.exists():
                continue
            payload = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            continue
        if str(payload.get("trade_date") or "") != str(trade_date):
            continue
        rows = _extract_positions_from_payload(payload)
        if rows:
            return rows
    return []

def _git_value(args: list[str]) -> str:
    try:
        return subprocess.check_output(["git", *args], text=True, stderr=subprocess.DEVNULL).strip()
    except Exception:
        return ""


def _report_provenance(session: str | None) -> dict:
    branch = os.getenv("GITHUB_REF_NAME") or _git_value(["rev-parse", "--abbrev-ref", "HEAD"])
    sha = os.getenv("GITHUB_SHA") or _git_value(["rev-parse", "HEAD"])
    workflow = os.getenv("GITHUB_WORKFLOW") or "local"
    run_id = os.getenv("GITHUB_RUN_ID", "local")
    from datetime import timezone
    utc = timezone.utc
    kst = ZoneInfo("Asia/Seoul")
    now = datetime.now(utc)

    def event_timestamp(value: str) -> datetime:
        event = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if event.tzinfo is None or event.utcoffset() is None:
            raise ValueError("US_DAILY_REPORT_NAIVE_PROVENANCE")
        return event.astimezone(utc)

    # Prefer a single supplied start/end event over three independently
    # exported timestamps. Without a source event this is the report
    # generation time, not a claim that the trading session began now.
    started_raw = (
        os.getenv("US_STARTED_AT_ET") or os.getenv("US_STARTED_AT_UTC")
        or os.getenv("US_STARTED_AT_KST") or ""
    )
    ended_raw = (
        os.getenv("US_ENDED_AT_ET") or os.getenv("US_ENDED_AT_UTC")
        or os.getenv("US_ENDED_AT_KST") or ""
    )
    try:
        started = event_timestamp(started_raw) if started_raw else now
        ended = event_timestamp(ended_raw) if ended_raw else now
        timestamp_status = "OK"
    except (ValueError, OverflowError):
        started, ended = now, now
        timestamp_status = "INVALID_OR_UNVERIFIED_EVENT_TIME"
    def utc_iso(value: datetime) -> str:
        return value.astimezone(utc).isoformat().replace("+00:00", "Z")

    return {
        "branch": branch or "unknown",
        "commit_sha": sha or "unknown",
        "sha": sha or "unknown",
        "workflow": workflow,
        "github_run_id": run_id,
        "github_run_attempt": os.getenv("GITHUB_RUN_ATTEMPT", "0"),
        "event_name": os.getenv("GITHUB_EVENT_NAME", "local"),
        "actor": os.getenv("GITHUB_ACTOR", os.getenv("USER", "local")),
        "session": session,
        "run_id": run_id,
        "session_id": f"{session or 'daily'}-{run_id}",
        "source_log_file": os.getenv("US_SOURCE_LOG_FILE", "runtime/wsl-us-trader.log"),
        "started_at_utc": utc_iso(started),
        "started_at_et": started.astimezone(NY_TZ).isoformat(),
        "started_at_kst": started.astimezone(kst).isoformat(),
        "ended_at_utc": utc_iso(ended),
        "ended_at_et": ended.astimezone(NY_TZ).isoformat(),
        "ended_at_kst": ended.astimezone(kst).isoformat(),
        "timestamp_provenance_status": timestamp_status,
        "started_at_source": (
            "supplied_event" if started_raw and timestamp_status == "OK"
            else "report_generation_fallback"
        ),
        "wall_elapsed_sec": float(os.getenv("US_WALL_ELAPSED_SEC", "0") or 0),
        "code_version_source": "github_actions" if os.getenv("GITHUB_RUN_ID") else "git_fallback",
    }

NY_TZ = ZoneInfo("America/New_York")


def get_ny_trade_date(force_now: str | None = None) -> str:
    """Get NY-based trade date.
    
    Args:
        force_now: Manual datetime string, e.g. "2026-05-05T09:35:00-04:00"
        
    Returns:
        Trade date string YYYY-MM-DD
    """
    if force_now:
        try:
            dt = datetime.fromisoformat(force_now).astimezone(NY_TZ)
            return dt.strftime("%Y-%m-%d")
        except Exception as exc:
            logger.warning("[US_DAILY_REPORT][WARN] force_now parse failed: %s, using today", exc)
    
    return datetime.now(tz=NY_TZ).strftime("%Y-%m-%d")



def merge_reason_counts(dst: dict | None, src: dict | None) -> dict[str, int]:
    out = dict(dst or {})
    for k, v in (src or {}).items():
        try:
            out[str(k)] = out.get(str(k), 0) + int(v or 0)
        except (TypeError, ValueError):
            out[str(k)] = out.get(str(k), 0) + 1
    return out


def _apply_regime_session_summary(report: dict, session_summary: dict | None) -> dict:
    if not isinstance(session_summary, dict):
        return report
    for key in ("market_regime", "capital_scale", "effective_capital_scale", "effective_max_new_positions", "underfilled_tier", "sector_cap_enforced", "trade_block_reason"):
        if key in session_summary and session_summary.get(key) not in (None, "", {}):
            report[key] = session_summary.get(key)
    if session_summary.get("blocked_entry_reason_counts"):
        report["blocked_entry_reason_counts"] = merge_reason_counts(
            report.get("blocked_entry_reason_counts") or {},
            session_summary.get("blocked_entry_reason_counts") or {},
        )
    if session_summary.get("blocked_entry_stage_counts"):
        report["blocked_entry_stage_counts"] = merge_reason_counts(
            report.get("blocked_entry_stage_counts") or {},
            session_summary.get("blocked_entry_stage_counts") or {},
        )
    for key in (
        "raw_watchlist_candidates", "prefilter_eligible_candidates",
        "intent_generation_attempted", "final_entry_intents",
        "backfill_attempt_count", "backfill_success_count", "submitted_orders",
        "price_lookup_count", "price_lookup_attempted", "price_lookup_used",
    ):
        if key in session_summary:
            report[key] = int(report.get(key) or 0) + int(session_summary.get(key) or 0)
    if "candidate_pool_exhausted" in session_summary:
        report["candidate_pool_exhausted"] = bool(session_summary.get("candidate_pool_exhausted"))
    if "price_lookup_budget_exhausted" in session_summary:
        report["price_lookup_budget_exhausted"] = bool(session_summary.get("price_lookup_budget_exhausted"))
    if "price_lookup_limit" in session_summary:
        report["price_lookup_limit"] = int(session_summary.get("price_lookup_limit") or 0)
    if session_summary.get("candidate_local_reject_counts"):
        report["candidate_local_reject_counts"] = merge_reason_counts(
            report.get("candidate_local_reject_counts") or {},
            session_summary.get("candidate_local_reject_counts") or {},
        )
    for key in (
        "global_stop_reason", "system_invariant_failure", "projected_cash_start",
        "projected_cash_end", "projected_daily_notional_start", "projected_daily_notional_end",
        "committed_buy_notional_start", "actual_daily_buy_notional",
    ):
        if key in session_summary and session_summary.get(key) not in (None, ""):
            report[key] = session_summary.get(key)
    for key in (
        "session_orders_sent", "session_orders_ack", "session_orders_rejected",
        "session_fills_count", "cumulative_fills_count", "daily_cumulative_fills_count",
        "session_buy_notional_routed", "session_fills_confirmed_notional",
        "daily_cumulative_orders_sent", "daily_cumulative_orders_ack",
        "daily_orders_sent_total", "daily_orders_ack_total", "daily_fills_confirmed_total",
        "daily_buy_notional_filled", "daily_sell_notional_filled", "daily_net_notional_filled",
        "daily_order_audit_buy_notional", "daily_order_audit_sell_notional",
        "entry_candidate_notional_evaluated", "entry_intent_notional_before_risk",
        "entry_intent_notional_after_risk", "orders_submitted_notional",
        "orders_acknowledged_notional", "fills_confirmed_notional",
        "order_audit_buy_notional", "order_audit_sell_notional",
        "close_session_orders_sent", "close_session_buy_notional_routed",
        "no_new_orders_reason", "daily_buy_limit_usd", "daily_buy_notional_filled_usd",
        "daily_buy_budget_remaining_usd", "daily_notional_exceeded_block_count",
        "daily_notional_exceeded_block_symbols", "largest_blocked_candidates",
        "kis_temp_error_raw_log_count", "kis_temp_error_sequence_count",
        "kis_temp_error_recovered_sequence_count", "kis_temp_error_unrecovered_sequence_count",
        "kis_temp_error_by_endpoint", "kis_temp_error_by_session",
        "kis_temp_error_order_endpoint_count", "kis_temp_error_price_endpoint_count",
        "kis_temp_error_balance_endpoint_count", "kis_temp_error_fill_endpoint_count",
        "order_submit_temp_error_count", "order_submit_temp_error_recovered_count",
        "order_submit_temp_error_unrecovered_count",
        "temporary_error_count", "recovered_count", "unrecovered_count", "endpoint_breakdown",
    ):
        if key in session_summary:
            report[key] = session_summary.get(key)
    return report


def _project_daily_native_fill_notional(report: dict, breakdown: dict | None) -> None:
    """Publish CLOSE daily fill aliases from one verified ledger population.

    Session/scheduler summaries and repeated journal observations are not
    additional executions. Apply after all phase summary overlays. Net retains
    the established BUY minus SELL convention; budget/routed/session fields
    have their own semantics and are intentionally untouched.
    """
    status = (breakdown or {}).get("native_fill_notional_status")
    values = ("daily_cumulative_buy_notional_filled", "daily_buy_notional_filled",
              "daily_sell_notional_filled", "daily_net_notional_filled")
    if status not in {"VERIFIED", "VERIFIED_EMPTY"}:
        report.update({key: None for key in values})
        report["daily_fill_notional_projection_status"] = "UNVERIFIED"
        report["daily_fill_notional_projection_source"] = "unverified_native_fill_ledger"
        report["warnings"].append("DAILY_NATIVE_FILL_NOTIONAL_UNVERIFIED")
        return
    buy = float(breakdown["real_broker_buy_notional"])
    sell = float(breakdown["real_broker_sell_notional"])
    report.update(dict(zip(values, (round(buy, 4), round(buy, 4),
                                    round(sell, 4), round(buy - sell, 4)))))
    report["daily_fill_notional_projection_status"] = status
    report["daily_fill_notional_projection_source"] = "scoped_unique_active_native_fill_ledger"


def _load_json_if_exists(path: str | None) -> dict:
    if not path or not os.path.exists(path):
        return {}
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except Exception as exc:
        logger.warning("[US_DAILY_REPORT][SESSION_SUMMARY][WARN] path=%s err=%s", path, exc)
        return {}


def _load_contract_status_snapshot(trade_date: str) -> dict:
    pinned_contract = {}
    latest_contract = {}
    try:
        from trader.us.runtime_paths import us_prep_contract_path, us_signals_latest_prep_contract_path
        pinned_path = us_prep_contract_path(trade_date)
        if pinned_path.exists():
            payload = json.loads(pinned_path.read_text(encoding="utf-8"))
            if isinstance(payload, dict):
                pinned_contract = payload
        latest_path = us_signals_latest_prep_contract_path()
        if latest_path.exists():
            payload = json.loads(latest_path.read_text(encoding="utf-8"))
            if isinstance(payload, dict) and str(payload.get("trade_date") or "") == str(trade_date):
                latest_contract = payload
    except Exception as exc:
        logger.warning("[US_DAILY_REPORT][CONTRACT_SNAPSHOT][WARN] %s", exc)

    pinned_status = str(pinned_contract.get("status") or "") if pinned_contract else None
    latest_status = str(latest_contract.get("status") or "") if latest_contract else None
    effective = pinned_contract or latest_contract
    return {
        "pinned_contract_status": pinned_status,
        "latest_contract_status": latest_status,
        "effective_contract_status": str(effective.get("status") or "") if effective else None,
        "pinned_entry_can_proceed": int(effective.get("entry_can_proceed", 0) or 0) if effective else None,
        "pinned_trade_block_reason": str(effective.get("trade_block_reason") or "") if effective else None,
    }

def _explicit_order_filled_qty(order: dict) -> int | None:
    """Return explicit fill truth, preferring the latest broker evidence.

    us_orders.qty_filled has an ACK-time default of zero.  For CANCELLED rows
    that default must not outrank a later broker observation, especially when
    the cancellation itself reported a partial cumulative fill or explicitly
    omitted the fill field.
    """
    meta = order.get("meta") or {}
    if isinstance(meta, str):
        try:
            meta = json.loads(meta)
        except Exception:
            meta = {}
    broker_row = meta.get("broker_raw_row") if isinstance(meta, dict) else None
    if isinstance(broker_row, str):
        try:
            broker_row = json.loads(broker_row)
        except Exception:
            broker_row = None
    if isinstance(broker_row, dict):
        if broker_row.get("filled_qty_present") is False:
            return None
        for key in ("filled_qty", "cumulative_filled_qty"):
            raw = broker_row.get(key)
            if raw in (None, ""):
                continue
            try:
                qty = int(float(raw))
            except (TypeError, ValueError):
                return None
            return qty if qty >= 0 else None

    for key in ("qty_filled", "filled_qty", "cumulative_filled_qty"):
        raw = order.get(key)
        if raw in (None, ""):
            continue
        try:
            qty = int(float(raw))
        except (TypeError, ValueError):
            return None
        return qty if qty >= 0 else None
    return None


def reconcile_order_sources(*, db_orders: int, fills: int, balance_confirmed: int, router_summary: int,
                            zero_fill_canceled_orders: int = 0, broker_pending: int = 0,
                            fills_query_ok: bool = True, balance_snapshot_ok: bool = True) -> dict:
    canceled = max(0, int(zero_fill_canceled_orders or 0))
    active_db_orders = max(0, int(db_orders or 0) - canceled)
    # router_summary may be session-scoped while cancellations are counted over
    # the full trade day.  Never subtract day-wide cancellations from a
    # session-scoped router count at this generic boundary.
    active_router_summary = max(0, int(router_summary or 0))
    sources = {
        "db_orders": active_db_orders,
        "fills": int(fills or 0),
        "balance_confirmed": int(balance_confirmed or 0),
        "router_summary": active_router_summary,
    }


    orders_ack = max(sources.values())
    warnings = []
    nonzero = [v for v in sources.values() if v > 0]
    # A persisted KIS actual fill is authoritative for its ACK order.  Balance
    # confirmation is supplementary evidence, not a prerequisite; treating its
    # zero value as a source mismatch made fully-filled SELL orders look broken.
    broker_reconciled = sources["fills"] > 0 and sources["fills"] == sources["db_orders"] and (
        sources["router_summary"] in {0, sources["db_orders"]} or sources["router_summary"] <= sources["fills"]
    )
    broker_clean = int(broker_pending or 0) == 0 and fills_query_ok and balance_snapshot_ok
    if nonzero and len(set(sources.values())) > 1 and not broker_reconciled:
        warnings.append("SOURCE_MISMATCH")
        if sources["db_orders"] > 0 and sources["router_summary"] == 0:
            warnings.append("SOURCE_MISMATCH_DB_ORDER_EXISTS_ROUTER_SUMMARY_MISSING")
        if sources["fills"] > 0 and sources["balance_confirmed"] == 0:
            warnings.append("SOURCE_MISMATCH_FILLS_EXIST_BALANCE_CONFIRMATION_MISSING")
        if sources["db_orders"] > sources["fills"]:
            warnings.append("SOURCE_MISMATCH_ACK_EXISTS_FILL_MISSING")
        if sources["router_summary"] == 0 and sources["db_orders"] > 0:
            warnings.append("SOURCE_MISMATCH_SESSION_SUMMARY_OVERWRITTEN_OR_MISSING")
    if sources["fills"] < orders_ack:
        warnings.append("FILL_API_LESS_THAN_ACK")
    consistency = "BROKER_RECONCILED" if broker_reconciled else ("OK_WITH_WARNINGS" if broker_clean and warnings else "OK")
    return {
        **sources,
        "orders_ack": orders_ack,
        "fill_api_count": sources["fills"],
        "balance_confirmed_count": sources["balance_confirmed"],
        "warnings": warnings,
        "zero_fill_canceled_orders": canceled,
        "raw_db_orders": int(db_orders or 0),
        "raw_router_summary": int(router_summary or 0),
        "consistency": consistency,
        "broker_reconciled": broker_reconciled,
    }

def classify_close_order_reconcile_summary(
    *, ack_total: int, fill_confirmed_total: int, balance_confirmed_total: int = 0,
    open_order_pending_total: int = 0, cancelled_total: int = 0,
    expired_total: int = 0, unresolved_error_total: int = 0,
) -> dict:
    """Classify close reconciliation without treating known open orders as errors."""
    accounted = sum(max(0, int(value or 0)) for value in (
        fill_confirmed_total, balance_confirmed_total, open_order_pending_total,
        cancelled_total, expired_total, unresolved_error_total,
    ))
    consistent = int(ack_total or 0) == accounted
    if int(unresolved_error_total or 0) > 0 or not consistent:
        status, exit_code, manual = "ERROR_RECONCILE_UNRESOLVED", 1, 1
    elif int(open_order_pending_total or 0) > 0:
        status, exit_code, manual = "WARNING_OPEN_ORDER_PENDING", 0, 0
    else:
        status, exit_code, manual = "OK", 0, 0
    return {
        "status": status, "consistent": consistent, "exit_code": exit_code,
        "manual_reconcile_required": manual, "ack_total": int(ack_total or 0),
        "fill_confirmed_total": int(fill_confirmed_total or 0),
        "balance_confirmed_total": int(balance_confirmed_total or 0),
        "open_order_pending_total": int(open_order_pending_total or 0),
        "cancelled_total": int(cancelled_total or 0), "expired_total": int(expired_total or 0),
        "unresolved_error_total": int(unresolved_error_total or 0),
    }



def _session_summary_paths(report_base: str, trade_date: str, session: str | None) -> tuple[str | None, str | None]:
    if not session:
        return None, None
    base = os.path.join(report_base, trade_date)
    os.makedirs(base, exist_ok=True)
    return (
        os.path.join(base, f"{session}_summary.json"),
        os.path.join(base, f"{session}_summary.md"),
    )


def _canonical_source_summary(*, db_orders: int, fills: int, final_positions: int, open_position_symbols: list,
                              router_summary: int, zero_fill_canceled_orders: int = 0) -> dict:
    canceled = max(0, int(zero_fill_canceled_orders or 0))
    sources = {
        "kis_fills_inquire_ccnl": int(fills or 0),
        "kis_final_balance_positions": int(final_positions or 0),
        "db_orders": max(0, int(db_orders or 0) - canceled),
        "router_session_summary": max(0, int(router_summary or 0)),
    }
    inconsistencies: list[str] = []
    if sources["db_orders"] and sources["kis_fills_inquire_ccnl"] and sources["db_orders"] != sources["kis_fills_inquire_ccnl"]:
        inconsistencies.append("db_orders_fills_mismatch")
    if sources["db_orders"] and sources["router_session_summary"] and sources["db_orders"] != sources["router_session_summary"]:
        inconsistencies.append("db_orders_router_summary_mismatch")
    if sources["kis_final_balance_positions"] == 0 and open_position_symbols:
        inconsistencies.append("positions_zero_but_open_position_symbols_present")
    return {
        "canonical_priority": ["kis_fills_inquire_ccnl", "kis_final_balance", "db_orders", "router_session_summary"],
        "canonical_order_source": "kis_fills_inquire_ccnl" if sources["kis_fills_inquire_ccnl"] else ("db_orders" if sources["db_orders"] else "router_session_summary"),
        "canonical_position_source": "kis_final_balance",
        "source_counts": sources,
        "raw_db_orders": int(db_orders or 0),
        "raw_router_session_summary": int(router_summary or 0),
        "zero_fill_canceled_orders": canceled,
        "inconsistencies": inconsistencies,
        "report_consistency": "REPORT_INCONSISTENT" if inconsistencies else "OK",
    }

def run_daily_report(
    env: str = "practice",
    session: str | None = None,
    trade_date: str | None = None,
    offline: bool = False,
    final_balance: dict | None = None,
    final_positions: list[dict] | None = None,
    kis_fills: list[dict] | None = None,
    close_order_classification: dict | None = None,
    close_run_id: str | None = None,
    broker_recovery_health: dict | None = None,
) -> dict:
    """Generate US daily report.
    
    Args:
        env: "practice" | "real"
        session: "am" | "afternoon" | "close" (optional)
        trade_date: YYYY-MM-DD or None (auto-detect from force_now or NY now)
        offline: If True, skip DB queries
        
    Returns:
        {"status": "OK" | "ERROR", "report": {...}}
    """
    force_now = os.getenv("FORCE_NOW", "").strip()
    
    # Auto-detect trade_date from force_now or current NY time
    if trade_date is None:
        trade_date = get_ny_trade_date(force_now)
    
    logger.info(
        "[US_DAILY_REPORT][START] env=%s session=%s trade_date=%s force_now=%s",
        env, session, trade_date, force_now or "None"
    )
    
    report: dict = {
        **_report_provenance(session),
        "trade_date": trade_date,
        "session": session,
        "env": env,
        "kis_env": env,
        "broker_environment": env,
        "environment_notice": (
            "모의투자 주문이며 실계좌/MTS에는 표시되지 않음"
            if str(env).lower() in {"practice", "paper", "mock"}
            else "실계좌 주문 환경"
        ),
        "dry_run": None,
        "orders_ack": 0,
        "session_orders_sent": 0,
        "session_orders_ack": 0,
        "session_orders_rejected": 0,
        "orders_submitted_total": 0,
        "session_orders_submitted": 0,
        "daily_orders_submitted_total": 0,
        "orders_sent_total": 0,
        "orders_ack_total": 0,
        "orders_balance_confirmed_total": 0,
        "buy_order_count": 0,
        "sell_order_count": 0,
        "orders_dry_run": 0,
        "orders_blocked": 0,
        "orders_rejected": 0,
        "orders_rejected_total": 0,
        "orders_cancelled_total": 0,
        "orders_zero_fill_cancelled_total": 0,
        "orders_partial_fill_cancelled_total": 0,
        "orders_unknown_fill_cancelled_total": 0,
        "orders_unresolved_total": 0,
        "orders_submitted": 0,
        "broker_fill_confirmed": 0,
        "balance_delta_confirmed": 0,
        "ack_only_unresolved": 0,
        "broker_orderable_cash_blocks": 0,
        "broker_orderable_cash_unknown_blocks": 0,
        "broker_orderable_qty_blocks": 0,
        "broker_position_mismatch": 0,
        "cash_exhausted": False,
        "buy_notional_total": 0.0,
        "sell_notional_total": 0.0,
        "session_buy_notional": 0.0,
        "session_sell_notional": 0.0,
        "daily_buy_notional_total": 0.0,
        "daily_sell_notional_total": 0.0,
        "daily_fills_total": 0,
        "actual_new_positions": 0,
        "open_position_count": 0,
        "account_equity_krw": None,
        "account_equity_usd": None,
        "account_equity_source": "unknown",
        "risk_capital_krw": 0.0,
        "risk_capital_usd": 0.0,
        "risk_capital_source": "unknown",
        "deployment_capital_krw": 0.0,
        "deployment_capital_usd": 0.0,
        "invested_market_value_usd": 0.0,
        "holdings_market_value_usd": 0.0,
        "cash_usd": None,
        "cash_source": "unknown",
        "deployment_cash_headroom_usd": 0.0,
        "gross_exposure_pct": 0.0,
        "target_exposure_pct": 0.0,
        "max_exposure_pct": 0.0,
        "min_cash_buffer_pct": 0.0,
        "deployment_gap_usd": 0.0,
        "deployable_cash_usd": 0.0,
        "allowed_new_buy_usd": 0.0,
        "capital_deployment_action": "NORMAL",
        "position_count": 0,
        "max_positions": int(os.getenv("US_MAX_POSITIONS", "35") or 35),
        "available_new_slots": 0,
        "avg_position_value_usd": 0.0,
        "positions_below_target_weight": 0,
        "add_to_existing_candidates": 0,
        "new_symbol_slots_available": 0,
        "underdeployed": False,
        "full_position": False,
        "orders_disabled": 0,
        "orders_signal_only": 0,
        "fills": 0,
        "fills_count": 0,
        "session_fills_count": 0,
        "cumulative_fills_count": 0,
        "daily_cumulative_fills_count": 0,
        "session_fills_confirmed_notional": 0.0,
        "daily_cumulative_buy_notional_filled": 0.0,
        "daily_orders_sent_total": 0,
        "daily_orders_ack_total": 0,
        "daily_fills_confirmed_total": 0,
        "daily_buy_notional_filled": 0.0,
        "daily_sell_notional_filled": 0.0,
        "daily_net_notional_filled": 0.0,
        "daily_order_audit_buy_notional": 0.0,
        "daily_order_audit_sell_notional": 0.0,
        "entry_candidate_notional_evaluated": 0.0,
        "entry_intent_notional_before_risk": 0.0,
        "entry_intent_notional_after_risk": 0.0,
        "orders_submitted_notional": 0.0,
        "orders_acknowledged_notional": 0.0,
        "fills_confirmed_notional": 0.0,
        "order_audit_buy_notional": 0.0,
        "order_audit_sell_notional": 0.0,
        "close_session_orders_sent": 0,
        "close_session_buy_notional_routed": 0.0,
        "no_new_orders_reason": "",
        "daily_buy_limit_usd": 0.0,
        "daily_buy_notional_filled_usd": 0.0,
        "daily_buy_budget_remaining_usd": 0.0,
        "daily_notional_exceeded_block_count": 0,
        "daily_notional_exceeded_block_symbols": {},
        "largest_blocked_candidates": [],
        "kis_temp_error_raw_log_count": 0,
        "kis_temp_error_sequence_count": 0,
        "kis_temp_error_recovered_sequence_count": 0,
        "kis_temp_error_unrecovered_sequence_count": 0,
        "kis_temp_error_by_endpoint": {},
        "kis_temp_error_by_session": {},
        "kis_temp_error_order_endpoint_count": 0,
        "kis_temp_error_price_endpoint_count": 0,
        "kis_temp_error_balance_endpoint_count": 0,
        "kis_temp_error_fill_endpoint_count": 0,
        "order_submit_temp_error_count": 0,
        "order_submit_temp_error_recovered_count": 0,
        "order_submit_temp_error_unrecovered_count": 0,
        "temporary_error_count": 0,
        "recovered_count": 0,
        "unrecovered_count": 0,
        "endpoint_breakdown": {},
        "real_broker_buys": 0,
        "real_broker_sells": 0,
        "synthetic_reconcile_buys": 0,
        "synthetic_reconcile_sells": 0,
        "fill_api_count": 0,
        "balance_confirmed_count": 0,
        "positions": 0,
        "watchlist_raw_count": 0,
        "watchlist_unique_count": 0,
        "watchlist_duplicate_count": 0,
        "score_nonzero_count": 0,
        "score_zero_count": 0,
        "score_missing_count": 0,
        "score_nonzero_ratio": 0.0,
        "score_contract_ok": None,
        "prep_status": None,
        "market_state": "UNKNOWN",
        "defense_regime": "NONE",
        "risk_on_regime": "NONE",
        "market_state_reasons": [],
        "exposure_multiplier": 1.0,
        "effective_budget_before_overlay": 0.0,
        "effective_budget_after_overlay": 0.0,
        "defense_entry_blocked_count": 0,
        "defense_trim_count": 0,
        "defense_trim_notional": 0.0,
        "partial_take_profit_count": 0,
        "partial_take_profit_notional": 0.0,
        "runner_positions_count": 0,
        "trailing_stop_mode": "normal",
        "profit_locked_notional": 0.0,
        "account_loss_kill_switch_triggered": False,
        "forbidden_hedge_block_count": 0,
        "prep_trade_can_proceed": None,
        "kis_retry_count": 0,
        "warnings": [],
        "errors": [],
        "order_final_classification": [],
        "order_final_classification_counts": {},
        "entry_degraded": 0,
        "entry_degraded_reason": "",
        "entry_watchlist_source": "",
        "watchlist_fallback_used": 0,
        "exit_routed_before_entry": 0,
        "buy_notional_routed": 0.0,
        "sell_notional_routed": 0.0,
        "total_order_notional_routed": 0.0,
        "buy_daily_notional_after_routing": 0.0,
        "sell_notional_does_not_consume_buy_budget": 0,
        "ack_reconcile_before_route_status": "",
        "ack_reconcile_after_route_status": "",
        "ack_reconcile_after_route_unresolved_count": 0,
        "ack_pending_reconcile_count": 0,
        "pending_order_count": 0,
        "open_position_symbols": [],
        "canonical_sources": {},
        "report_consistency": "OK",
        "rotation_regime": "UNKNOWN",
        "portfolio_cluster_weights": {},
        "cluster_exposure": {},
        "cap_violations": [],
        "market_regime": "NEUTRAL",
        "capital_scale": 1.0,
        "effective_capital_scale": None,
        "effective_max_new_positions": None,
        "final30_complete": None,
        "final30_trade_ready": None,
        "underfilled_final30": None,
        "underfilled_tier": None,
        "underfilled_capital_haircut": None,
        "blocked_entry_reason_counts": {},
        "trade_block_reason": "ok",
        "sector_cap_enforced": False,
        "report_run_id": close_run_id or "",
        "broker_orders_created": 0, "broker_orders_submitted": 0, "broker_orders_ack": 0,
        "broker_orders_filled": 0, "broker_orders_rejected": 0, "broker_orders_unresolved": 0,
        "unresolved_submit_attempt_count": 0,
        "close_integrity_status": "OK",
        "kis_fill_order_count": 0, "kis_fill_execution_count": 0,
        "balance_delta_confirmed_order_count": 0, "synthetic_fill_order_count": 0,
        "first_failed_dirty_code": "",
        "pinned_contract_status": None,
        "latest_prep_attempt_status": None,
        "effective_contract_status_used_by_session": None,
        "entry_block_source": "",
        "entry_block_root_cause": "",
    }
    if offline:
        report["execution_claim_health"] = {"available": False, "reason": "offline_mode"}
        report["broker_recovery_health"] = {"available": False, "reason": "offline_mode"}
    else:
        try:
            from trader.us.db.repos import load_execution_claim_health
            report["execution_claim_health"] = {
                "available": True,
                **load_execution_claim_health(),
            }
        except Exception as exc:
            logger.error("[US_DAILY_REPORT][EXECUTION_CLAIM_HEALTH_UNAVAILABLE] err=%s", exc)
            report["execution_claim_health"] = {
                "available": False,
                "error": type(exc).__name__,
            }
        try:
            from trader.us.db.repos import load_broker_recovery_health
            report["broker_recovery_health"] = load_broker_recovery_health(trade_date)
        except Exception as exc:
            logger.error("[US_DAILY_REPORT][BROKER_RECOVERY_HEALTH_UNAVAILABLE] err=%s", exc)
            report["broker_recovery_health"] = {
                "available": False,
                "error": type(exc).__name__,
            }
        if broker_recovery_health is not None:
            report["broker_recovery_health"] = broker_recovery_health

    contract_snapshot = _load_contract_status_snapshot(trade_date)
    report["pinned_contract_status"] = contract_snapshot.get("pinned_contract_status")
    report["effective_contract_status_used_by_session"] = contract_snapshot.get("effective_contract_status")
    
    # DRY_RUN
    try:
        from trader.utils.env import env_bool
        report["dry_run"] = env_bool("DRY_RUN", default=True)
    except Exception:
        pass
    
    fill_breakdown = None
    if offline:
        logger.info("[US_DAILY_REPORT][OFFLINE] skipping DB queries")
    else:
        # DB queries
        try:
            try:
                from trader.us.db.repos import (
                    load_locked_us_watchlist, load_positions, load_us_prep_status,
                    load_us_daily_orders_for_report, load_today_fills,
                )
            except Exception as exc:
                logger.warning("[US_DAILY_REPORT][WARN] optional repo imports failed: %s", exc)
                load_locked_us_watchlist = lambda _td: []
                load_positions = lambda as_of=None: []
                load_us_prep_status = lambda _td: None
                load_us_daily_orders_for_report = lambda _td: []
                load_today_fills = lambda _td: []
            try:
                from trader.us.score_columns import collect_us_score_nonzero_stats
            except Exception:
                collect_us_score_nonzero_stats = lambda rows: {"score_nonzero": 0, "score_zero": 0, "score_missing": 0, "score_nonzero_ratio": 0.0}

            # Watchlist
            try:
                watchlist = load_locked_us_watchlist(trade_date)
                report["watchlist_raw_count"] = len(watchlist)
                
                if watchlist:
                    # Dedupe to count unique symbols
                    unique_symbols = set(row.get("symbol") for row in watchlist if row.get("symbol"))
                    report["watchlist_unique_count"] = len(unique_symbols)
                    report["watchlist_duplicate_count"] = len(watchlist) - len(unique_symbols)
                    
                    # Score stats
                    stats = collect_us_score_nonzero_stats(watchlist)
                    report["score_nonzero_count"] = stats["score_nonzero"]
                    report["score_zero_count"] = stats["score_zero"]
                    report["score_missing_count"] = stats["score_missing"]
                    report["score_nonzero_ratio"] = stats["score_nonzero_ratio"]
            except Exception as exc:
                report["warnings"].append(f"watchlist_load_failed: {exc}")
                logger.warning("[US_DAILY_REPORT][WARN] watchlist load failed: %s", exc)
            
            # Prep status
            try:
                prep_status_result = load_us_prep_status(trade_date)
                if prep_status_result:
                    report["prep_status"] = prep_status_result.get("status")
                    report["latest_prep_attempt_status"] = prep_status_result.get("status")
                    # Check_if prep allows trade to proceed
                    result_data = prep_status_result.get("result") or {}
                    if isinstance(result_data, str):
                        try:
                            result_data = json.loads(result_data)
                        except Exception:
                            result_data = {}
                    report["prep_trade_can_proceed"] = result_data.get("trade_can_proceed")
                    report["score_contract_ok"] = result_data.get("score_contract_ok")
                    report["rotation_regime"] = result_data.get("rotation_regime") or result_data.get("rotation_context", {}).get("rotation_regime") or report.get("rotation_regime")
                    report["portfolio_cluster_weights"] = result_data.get("portfolio_cluster_weights") or report.get("portfolio_cluster_weights")
                    report["cap_violations"] = result_data.get("cap_violations") or report.get("cap_violations")
                    for key in ("market_state", "market_regime", "capital_scale", "effective_capital_scale", "effective_max_new_positions", "final30_complete", "final30_trade_ready", "underfilled_final30", "underfilled_tier", "underfilled_capital_haircut", "sector_cap_enforced", "trade_block_reason", "defense_regime", "risk_on_regime", "market_state_reasons", "exposure_multiplier", "trailing_stop_mode", "account_loss_kill_switch_triggered"):
                        if key in result_data:
                            report[key] = result_data.get(key)
            except Exception as exc:
                report["warnings"].append(f"prep_status_load_failed: {exc}")
                logger.warning("[US_DAILY_REPORT][WARN] prep status load failed: %s", exc)
            
            # Orders - count by status
            try:
                all_orders_today = load_us_daily_orders_for_report(trade_date)
                from trader.us.execution.order_journal import order_audit_timelines
                audit_timelines = order_audit_timelines(trade_date)
                if all_orders_today:
                    for order in all_orders_today:
                        status = order.get("status", "").upper()
                        side = str(order.get("side", "")).upper()
                        submitted_statuses = {"SUBMITTED", "SENT", "ACK", "ACKED", "ACCEPTED", "FILLED", "PARTIALLY_FILLED", "ACK_UNRESOLVED", "ACK_STALE_UNRESOLVED", "ACK_PENDING_RECONCILE"}
                        if status in submitted_statuses and side == "BUY":
                            report["buy_order_count"] += 1
                        elif status in submitted_statuses and side == "SELL":
                            report["sell_order_count"] += 1
                        meta = order.get("meta") or {}
                        if isinstance(meta, str):
                            try:
                                meta = json.loads(meta)
                            except ValueError:
                                meta = {}
                        timeline = audit_timelines.get(str(order.get("client_order_key") or ""), {})
                        fees = timeline.get("fees") if timeline.get("fees") is not None else order.get("fees") if order.get("fees") is not None else meta.get("fees")
                        sell_pnl = _sell_audit_pnl(order, meta, timeline, status) if side == "SELL" else {}
                        if sell_pnl.get("missing_metadata"):
                            warning = f"ERROR_MISSING_SELL_METADATA symbol={order.get('symbol') or ''} client_order_key={order.get('client_order_key') or ''}"
                            report["warnings"].append(warning)
                            logger.error("[US_DAILY_REPORT][%s]", warning)
                        if sell_pnl.get("missing_fill_price"):
                            warning = f"ERROR_MISSING_SELL_FILL_PRICE symbol={order.get('symbol') or ''} client_order_key={order.get('client_order_key') or ''}"
                            report["warnings"].append(warning)
                            report.setdefault("errors", []).append(warning)
                            report["report_consistency"] = worsen_consistency(
                                report.get("report_consistency", "OK"), "REPORT_INCONSISTENT"
                            )
                            logger.error("[US_DAILY_REPORT][%s]", warning)
                        if sell_pnl.get("missing_cost_basis"):
                            warning = f"ERROR_MISSING_SELL_COST_BASIS symbol={order.get('symbol') or ''} client_order_key={order.get('client_order_key') or ''}"
                            report["warnings"].append(warning)
                            report.setdefault("errors", []).append(warning)
                            report["report_consistency"] = worsen_consistency(
                                report.get("report_consistency", "OK"), "REPORT_INCONSISTENT"
                            )
                            logger.error("[US_DAILY_REPORT][%s]", warning)
                        # Report-only: evidence verification never alters broker truth.
                        try:
                            from trader.us.decision_evidence_5w1h import summarize_order_evidence
                            _decision_evidence = summarize_order_evidence(meta, side=side)
                        except Exception as _evidence_exc:
                            _decision_evidence = {"status": "UNAVAILABLE", "evidence_hash": None}
                            logger.warning(
                                "[US_DAILY_REPORT][DECISION_EVIDENCE_ERROR] symbol=%s type=%s",
                                order.get("symbol"), type(_evidence_exc).__name__,
                            )
                        report.setdefault("order_audit", []).append({
                            "symbol": order.get("symbol"), "side": side,
                            "strategy_owner": meta.get("strategy_owner") or order.get("strategy_owner"),
                            "strategy": order.get("strategy") or meta.get("strategy"),
                            "entry_reason": meta.get("entry_reason"),
                            "entry_strategy": meta.get("entry_strategy"),
                            "entry_signal_type": meta.get("entry_signal_type"),
                            "position_action": meta.get("position_action"),
                            "strategy_reason": meta.get("reason") or order.get("reason"),
                            "reason": meta.get("reason") or order.get("reason"),
                            "exit_family": meta.get("exit_family"),
                            "tp_stage": meta.get("profit_capture_stage"),
                            "position_lifecycle_id": meta.get("position_lifecycle_id"),
                            "broker_avg_price": meta.get("broker_avg_price"),
                            "broker_avg_price_source": meta.get("broker_avg_price_source"),
                            "entry_price": meta.get("entry_price"),
                            "decision_price": meta.get("decision_price") or meta.get("executable_price"),
                            "expected_realized_pnl": meta.get("expected_realized_pnl"),
                            "limit_price": order.get("limit_price") or order.get("avg_price_usd"),
                            "fill_price": sell_pnl.get("fill_price") if side == "SELL" else timeline.get("fill_price") or ((order.get("fill_price") or order.get("avg_price_usd")) if status in {"FILLED", "PARTIALLY_FILLED"} else None),
                            "filled_qty": sell_pnl.get("filled_qty") if side == "SELL" else timeline.get("filled_qty") if timeline.get("filled_qty") is not None else order.get("qty_filled"),
                            "gross_realized_pnl": sell_pnl.get("gross_realized_pnl") if side == "SELL" else meta.get("gross_realized_pnl"), "fees": fees,
                            "fees_status": "AVAILABLE" if fees is not None else "UNAVAILABLE",
                            "net_realized_pnl": meta.get("net_realized_pnl") if fees is not None else None,
                            "return_rate_at_decision": meta.get("return_rate_at_decision"),
                            "return_rate_at_fill": meta.get("return_rate_at_fill") or sell_pnl.get("return_rate_at_fill"),
                            "pre_order_holding_qty": (
                                meta.get("pre_order_holding_qty")
                                if meta.get("pre_order_holding_qty") is not None
                                else meta.get("pre_order_position_qty")
                            ),
                            "post_order_expected_qty": meta.get("post_order_expected_qty") or meta.get("expected_post_order_qty"),
                            "absorbed_exit_reasons": meta.get("absorbed_exit_reasons", []),
                            "same_day_exit_cooldown_applied": bool(meta.get("same_day_exit_cooldown_applied", False)),
                            **{key: meta.get(key) for key in (
                                "rank_final30", "score_final", "trend_score", "theme_cluster", "sector", "industry",
                                "market_state", "market_regime", "rotation_regime", "capital_scale",
                                "effective_capital_scale", "entry_style", "selected_reason", "risk_gate_result",
                                "risk_gate_reason", "blocked_peer_count", "candidate_pool_rank", "watchlist_source",
                                "price_source", "trend_state", "pnl_pct",
                                "strategy_requested_qty", "strategy_requested_notional_usd",
                                "execution_final_qty", "execution_final_notional_usd",
                                "execution_qty_changed", "execution_qty_change_reason",
                                "broker_orderable_cash_usd", "broker_cash_resized",
                            )},
                            "raw_order_no": meta.get("order_no_raw") or order.get("order_no"),
                            "canonical_order_no": meta.get("order_no_norm"),
                            "decision_evidence_5w1h": _decision_evidence,
                            "decision_evidence_status": _decision_evidence.get("status"),
                            "decision_evidence_sha256": _decision_evidence.get("evidence_hash"),
                            "client_order_key": order.get("client_order_key"),
                            "submit_attempt_id": meta.get("submit_attempt_id"),
                            "submitted_at": timeline.get("submitted_at"),
                            "acknowledged_at": timeline.get("acknowledged_at"),
                            "filled_at": None,
                            "legacy_fill_ordering_hint_at": timeline.get("filled_at"),
                            "session_revision": meta.get("session_revision") or report.get("commit_sha"),
                            "lifecycle": _order_lifecycle_truth(status, timeline),
                        })
                        reason = str((meta.get("reason") if isinstance(meta, dict) else "") or order.get("reason") or "")
                        reason_counts = report.setdefault("blocked_entry_reason_counts", {})
                        if status in {"BLOCKED", "ORDER_DISABLED", "SIGNAL_ONLY"} and reason:
                            reason_counts[reason] = reason_counts.get(reason, 0) + 1
                        if "FORBIDDEN_HEDGE_OR_INVERSE_ETF" in reason:
                            report["forbidden_hedge_block_count"] += 1
                        if "DEFENSE_" in reason and "ENTRY" in reason:
                            report["defense_entry_blocked_count"] += 1
                        if "DEFENSE_" in reason and "TRIM" in reason:
                            report["defense_trim_count"] += 1
                            report["defense_trim_notional"] += float(order.get("notional_usd") or order.get("notional") or 0)
                        if "TAKE_PROFIT_TP" in reason:
                            report["partial_take_profit_count"] += 1
                            report["partial_take_profit_notional"] += float(order.get("notional_usd") or order.get("notional") or 0)
                            report["profit_locked_notional"] += float(order.get("notional_usd") or order.get("notional") or 0)
                        if status in {"SUBMITTED", "SENT"}:
                            report["orders_submitted_total"] += 1
                            report["orders_submitted"] += 1
                        elif status in {"ACK", "ACKED", "ACCEPTED"}:
                            report["orders_ack_total"] += 1
                            report["ack_only_unresolved"] += 1
                        elif status in {"FILLED", "PARTIALLY_FILLED"}:
                            report["orders_ack_total"] += 1
                            report["broker_fill_confirmed"] += 1
                        elif status in {"BALANCE_CONFIRMED", "BALANCE_DELTA_CONFIRMED"}:
                            report["orders_balance_confirmed_total"] += 1
                            report["balance_delta_confirmed"] += 1
                        elif status == "DRY_RUN":
                            report["orders_dry_run"] += 1
                        elif status == "BLOCKED" and "broker_orderable_cash_unavailable" in reason:
                            report["orders_blocked"] += 1
                            report["broker_orderable_cash_blocks"] += 1
                            report["broker_orderable_cash_unknown_blocks"] += 1
                        elif status == "BLOCKED" and "broker_orderable_cash_insufficient" in reason:
                            report["orders_blocked"] += 1
                            report["broker_orderable_cash_blocks"] += 1
                            report["cash_exhausted"] = True
                        elif status == "BLOCKED" and "broker_orderable_qty_zero" in reason:
                            report["orders_blocked"] += 1
                            report["broker_orderable_qty_blocks"] += 1
                        elif status == "BLOCKED":
                            report["orders_blocked"] += 1
                        elif status in {"CANCELLED", "CANCELED"}:
                            # CANCELLED is a terminal state of an accepted broker
                            # order.  Count it in the raw ACK population first;
                            # reconciliation below removes only explicit zero-fill
                            # cancellations.  Partial-fill cancellations must
                            # remain because they still contribute executions.
                            report["orders_ack_total"] += 1
                            report["orders_cancelled_total"] += 1
                            cancel_filled_qty = _explicit_order_filled_qty(order)
                            if cancel_filled_qty is None:
                                report["orders_unknown_fill_cancelled_total"] += 1
                            elif cancel_filled_qty == 0:
                                report["orders_zero_fill_cancelled_total"] += 1
                            else:
                                report["orders_partial_fill_cancelled_total"] += 1
                        elif status == "REJECTED":
                            report["orders_rejected"] += 1
                            report["orders_rejected_total"] += 1
                            if "broker_orderable_cash_unavailable" in reason:
                                report["broker_orderable_cash_blocks"] += 1
                                report["broker_orderable_cash_unknown_blocks"] += 1
                            if "broker_orderable_cash_insufficient" in reason or "주문가능금액" in reason:
                                report["broker_orderable_cash_blocks"] += 1
                                report["cash_exhausted"] = True
                            if "잔고내역" in reason or "broker_position_mismatch" in reason:
                                report["broker_position_mismatch"] += 1
                        elif status in {"ACK_UNRESOLVED", "ACK_STALE_UNRESOLVED", "ACK_PENDING_RECONCILE"}:
                            report["orders_unresolved_total"] += 1
                            report["ack_only_unresolved"] += 1
                        elif status == "ORDER_DISABLED":
                            report["orders_disabled"] += 1
                        elif status == "SIGNAL_ONLY":
                            report["orders_signal_only"] += 1
                    # ACK is a lifecycle transition of an already submitted order,
                    # not another order.  Submitted side counts are the single source.
                    report["orders_sent_total"] = report["buy_order_count"] + report["sell_order_count"]
                    report["orders_ack"] = report["orders_ack_total"]
                    report["orders_submitted"] = report["orders_submitted_total"]
                from trader.us.execution.order_journal import aggregate_order_events
                journal_counts = aggregate_order_events(trade_date)
                report["unresolved_submit_attempt_count"] = int(
                    journal_counts.get("unresolved_submit_attempt_count") or 0
                )
                if report["unresolved_submit_attempt_count"]:
                    report["close_integrity_status"] = "RECONCILE_REQUIRED"
                    report["errors"].append(
                        "RECONCILE_REQUIRED:unresolved_broker_submit_attempts="
                        f"{report['unresolved_submit_attempt_count']}"
                    )
                    report["report_consistency"] = "FAILED"
                if journal_counts.get("orders_sent_total", 0):
                    report.update(journal_counts)
                    report["daily_orders_sent_total"] = journal_counts["orders_sent_total"]
                    report["daily_orders_ack_total"] = journal_counts["orders_ack_total"]
                    report["daily_fills_confirmed_total"] = journal_counts.get(
                        "orders_with_confirmed_fills", journal_counts["orders_fill_confirmed"])
                    report["daily_fills_confirmed_unit"] = "distinct_orders_with_native_fill_observation"
                    report["daily_aggregate_source"] = "scoped_durable_order_journal"
                    report["buy_order_count"] = journal_counts["buy_orders_count"]
                    report["sell_order_count"] = journal_counts["sell_orders_count"]
                    invariant_ok = (
                        report["orders_sent_total"] == report["buy_order_count"] + report["sell_order_count"]
                        and report["orders_ack_total"] + report["orders_reject_total"] <= report["orders_sent_total"]
                        and report["orders_fill_confirmed"] <= report["orders_ack_total"]
                    )
                    if not invariant_ok:
                        report["warnings"].append("ORDER_JOURNAL_INVARIANT_FAILED")
                        report["report_consistency"] = "REPORT_INCONSISTENT"
            except Exception as exc:
                report["warnings"].append(f"orders_load_failed: {exc}")
                report["errors"].append("INTEGRITY_DEGRADED:order_journal_or_order_store_unavailable")
                report["close_integrity_status"] = "INTEGRITY_DEGRADED"
                report["report_consistency"] = "FAILED"
                logger.warning("[US_DAILY_REPORT][WARN] orders load failed: %s", exc)
            
            # Fills
            try:
                fill_breakdown = load_us_fills_breakdown(trade_date)
                report.update(fill_breakdown)
                report["fills"] = fill_breakdown["fills_count"]
                # A close-session report is daily-cumulative.  Authoritative
                # fills outrank a zero-order close tick for counts/notional.
                report["daily_fills_total"] = fill_breakdown["fills_count"]
                report["daily_buy_notional_total"] = fill_breakdown["real_broker_buy_notional"]
                report["daily_sell_notional_total"] = fill_breakdown["real_broker_sell_notional"]
                logger.info(
                    "[US_DAILY_REPORT][ORDER_COUNTS] submitted=%d ack=%d balance_confirmed=%d sent_total=%d fills=%d",
                    report["orders_submitted_total"], report["orders_ack_total"],
                    report["orders_balance_confirmed_total"], report["orders_sent_total"],
                    report["fills"],
                )
            except Exception as exc:
                report["warnings"].append(f"fills_load_failed: {exc}")
                logger.warning("[US_DAILY_REPORT][WARN] fills load failed: %s", exc)
            
            # Positions
            try:
                final_balance_positions = _load_close_final_balance_positions(trade_date)
                if final_balance_positions:
                    logger.info("[US_DAILY_REPORT][POSITION_SOURCE] source=kis_authoritative positions=%d", len(final_balance_positions))
                positions = load_positions(as_of=trade_date)
                report["positions"] = len(positions)
                report["position_count"] = len(positions)
                report["open_position_count"] = len(positions)
                report["open_position_symbols"] = sorted({str(p.get("symbol") or "").upper() for p in positions if p.get("symbol")})
                report["available_new_slots"] = max(0, int(report.get("max_positions", 35) or 35) - len(positions))
                report["new_symbol_slots_available"] = report["available_new_slots"]
                report["full_position"] = report["available_new_slots"] <= 0
                invested = sum(_position_market_value_usd(pos) for pos in positions)
                final_balance_invested = sum(_position_market_value_usd(pos) for pos in final_balance_positions)
                canonical_positions = positions
                if final_balance_positions:
                    canonical_positions = final_balance_positions
                    invested = final_balance_invested
                    report["positions"] = len(canonical_positions)
                    report["position_count"] = len(canonical_positions)
                    report["open_position_count"] = len(canonical_positions)
                    report["open_position_symbols"] = sorted({str(p.get("symbol") or p.get("pdno") or "").upper() for p in canonical_positions if p.get("symbol") or p.get("pdno")})
                    report["available_new_slots"] = max(0, int(report.get("max_positions", 35) or 35) - len(canonical_positions))
                    report["new_symbol_slots_available"] = report["available_new_slots"]
                    report["full_position"] = report["available_new_slots"] <= 0
                    report["canonical_position_source"] = "kis_final_balance"
                else:
                    report["canonical_position_source"] = "db_positions"
                if len(canonical_positions) > 0 and invested <= 0:
                    report["warnings"].append("REPORT_INCONSISTENT: positions_nonzero_but_invested_zero")
                    report["report_consistency"] = worsen_consistency(report.get("report_consistency", "OK"), "REPORT_INCONSISTENT")
                try:
                    from trader.us.rotation import apply_cap_flags, compute_cluster_exposure
                    regime = str(report.get("rotation_regime") or "NEUTRAL")
                    report["cluster_exposure"] = apply_cap_flags(compute_cluster_exposure(canonical_positions), regime)
                    if not report.get("portfolio_cluster_weights"):
                        report["portfolio_cluster_weights"] = report["cluster_exposure"]
                    if not report.get("cap_violations"):
                        report["cap_violations"] = [c for c, v in report["cluster_exposure"].items() if v.get("over_cap")]
                except Exception as exc:
                    logger.warning("[US_DAILY_REPORT][CLUSTER][WARN] %s", exc)
                try:
                    from trader.accounting import resolve_us_accounting
                    from trader.us.capital_deployment import compute_deployment_metrics, decide_deployment_action
                    accounting = resolve_us_accounting(
                        reconcile={
                            "account_equity_usd": report.get("account_equity_usd"),
                            "account_equity_source": report.get("account_equity_source"),
                        },
                        invested_market_value_usd=invested,
                        broker_orderable_cash_usd=None,
                    )
                    metrics = compute_deployment_metrics(
                        account_equity_usd=accounting.get("account_equity_usd"),
                        risk_capital_usd=accounting.get("risk_capital_usd"),
                        risk_capital_source=str(accounting.get("risk_capital_source") or ""),
                        invested_market_value_usd=invested,
                        cash_usd=None,
                    )
                    report.update(metrics)
                    report["account_equity_source"] = accounting.get("account_equity_source")
                    report["cash_usd"] = None
                    report["cash_source"] = "unavailable_in_daily_report"
                    report["capital_deployment_action"] = decide_deployment_action(metrics, position_count=len(canonical_positions), max_positions=int(report.get("max_positions", 35) or 35))
                    report["avg_position_value_usd"] = invested / len(canonical_positions) if canonical_positions else 0.0
                    if report["full_position"] and metrics.get("underdeployed"):
                        report["warnings"].append("US_CAPITAL_UNDERDEPLOYED_FULL_POSITION")
                except Exception as exc:
                    logger.warning("[US_DAILY_REPORT][CAPITAL][WARN] %s", exc)
            except Exception as exc:
                try:
                    final_balance_positions = _load_close_final_balance_positions(trade_date)
                except Exception:
                    final_balance_positions = []
                if final_balance_positions:
                    invested = sum(_position_market_value_usd(pos) for pos in final_balance_positions)
                    report["positions"] = len(final_balance_positions)
                    report["position_count"] = len(final_balance_positions)
                    report["open_position_count"] = len(final_balance_positions)
                    report["open_position_symbols"] = sorted({str(p.get("symbol") or p.get("pdno") or "").upper() for p in final_balance_positions if p.get("symbol") or p.get("pdno")})
                    report["invested_market_value_usd"] = invested
                    report["gross_exposure_usd"] = invested
                    report["canonical_position_source"] = "kis_final_balance"
                    report["report_consistency"] = worsen_consistency(report.get("report_consistency", "OK"), "DEGRADED_DB_FALLBACK_TO_KIS")
                    report["warnings"].append("db_error_but_kis_authoritative_positions_used")
                    logger.info("[US_DAILY_REPORT][POSITION_SOURCE] source=kis_authoritative positions=%d", len(final_balance_positions))
                else:
                    report["warnings"].append("position_source_unavailable")
                    report["report_consistency"] = worsen_consistency(report.get("report_consistency", "OK"), "FAILED")
                report["warnings"].append(f"positions_load_failed: {exc}")
                logger.warning("[US_DAILY_REPORT][WARN] positions load failed: %s", exc)

            db_ack = int(report.get("orders_ack", 0) or 0)
            fill_count = int(report.get("fills", 0) or 0)
            balance_confirmed = load_balance_confirmed_count(trade_date)
            router_summary_loaded = load_router_summary_ack_count(trade_date, session=session)
            router_summary = int(router_summary_loaded or 0)
            router_summary_scope = str(getattr(router_summary_loaded, "scope", "unknown") or "unknown")
            router_summary_source_path = str(getattr(router_summary_loaded, "source_path", "") or "")
            schedule_fallback = load_schedule_health_fallback(trade_date, session=session)
            if schedule_fallback:
                _apply_regime_session_summary(report, schedule_fallback)
            if router_summary == 0 and int(schedule_fallback.get("orders_ack") or 0) > 0:
                report["warnings"].append("SOURCE_MISMATCH_ROUTER_SUMMARY_ZERO_USING_SCHEDULE_HEALTH")
                router_summary = int(schedule_fallback.get("orders_ack") or 0)
                router_summary_scope = str(schedule_fallback.get("_scope") or "daily")
                router_summary_source_path = str(schedule_fallback.get("_source_path") or "")
                report["orders_ack"] = max(db_ack, router_summary)
                report["orders_ack_total"] = max(db_ack, router_summary)
                report["buy_notional_routed"] = max(float(report.get("buy_notional_routed") or 0.0), float(schedule_fallback.get("buy_notional_routed") or 0.0))
                report["sell_notional_routed"] = max(float(report.get("sell_notional_routed") or 0.0), float(schedule_fallback.get("sell_notional_routed") or 0.0))
                report["total_order_notional_routed"] = max(float(report.get("total_order_notional_routed") or 0.0), float(schedule_fallback.get("total_order_notional_routed") or 0.0))
                report["buy_notional_total"] = max(float(report.get("buy_notional_total") or 0.0), float(report.get("buy_notional_routed") or 0.0))
                report["sell_notional_total"] = max(float(report.get("sell_notional_total") or 0.0), float(report.get("sell_notional_routed") or 0.0))
                report["notional_total_source_note"] = "buy_notional_total/sell_notional_total synchronized from routed fallback; prefer *_routed fields"
                report["deprecated_notional_total_fields"] = ["buy_notional_total", "sell_notional_total"]
                db_ack = int(report.get("orders_ack") or 0)
            zero_fill_canceled_orders = int(report.get("orders_zero_fill_cancelled_total") or 0)
            partial_fill_canceled_orders = int(report.get("orders_partial_fill_cancelled_total") or 0)
            unknown_fill_canceled_orders = int(report.get("orders_unknown_fill_cancelled_total") or 0)
            active_db_ack = max(0, db_ack - zero_fill_canceled_orders)
            router_summary_is_session_scoped = router_summary_scope == "session"
            active_router_summary = (
                max(0, router_summary)
                if router_summary_is_session_scoped
                else max(0, router_summary - zero_fill_canceled_orders)
            )
            router_summary_for_daily_compare = (
                0 if router_summary_is_session_scoped else active_router_summary
            )
            report["source_numbers"] = {
                "db_orders": db_ack,
                "db_orders_active": active_db_ack,
                "canceled_orders_total": int(report.get("orders_cancelled_total") or 0),
                "zero_fill_canceled_orders": zero_fill_canceled_orders,
                "partial_fill_canceled_orders": partial_fill_canceled_orders,
                "unknown_fill_canceled_orders": unknown_fill_canceled_orders,
                "kis_fills": fill_count,
                "router_session_summary": router_summary,
                "router_session_summary_active": active_router_summary,
                "router_summary_scope": router_summary_scope,
                "router_summary_source_path": router_summary_source_path,
                "router_summary_used_for_daily_compare": router_summary_for_daily_compare,
                "schedule_health_fallback": schedule_fallback,
                "final_balance_positions": int(report.get("positions", 0) or 0),
            }
            reconciled = reconcile_order_sources(
                db_orders=db_ack, fills=fill_count, balance_confirmed=balance_confirmed,
                router_summary=router_summary_for_daily_compare,
                zero_fill_canceled_orders=zero_fill_canceled_orders,
            )
            # Canonical daily counts come from US order rows for submitted/ACK and unique fills for executions.
            report["orders_ack"] = db_ack
            report["orders_ack_total"] = db_ack
            report["daily_orders_submitted_total"] = max(
                int(report.get("orders_sent_total") or 0),
                int(report.get("orders_ack_total") or 0),
                int(report.get("daily_fills_total") or 0),
            )
            report["session_orders_submitted"] = int(report.get("session_orders_sent") or 0)
            report["session_buy_notional"] = float(report.get("session_buy_notional_routed") or 0.0)
            report["session_sell_notional"] = float(report.get("session_sell_notional_routed") or 0.0)
            # Backward-compatible totals now carry the authoritative daily value.
            report["orders_submitted_total"] = report["daily_orders_submitted_total"]
            report["buy_notional_total"] = report["daily_buy_notional_total"]
            report["sell_notional_total"] = report["daily_sell_notional_total"]
            report["fill_api_count"] = reconciled["fill_api_count"]
            report["balance_confirmed_count"] = reconciled["balance_confirmed_count"]
            logger.info("[US_DAILY_REPORT][ORDER_SOURCES] db_orders=%s fills=%s balance_confirmed=%s router_summary=%s", db_ack, fill_count, balance_confirmed, router_summary)
            if reconciled["orders_ack"] == 0 and fill_count == 0 and balance_confirmed == 0 and router_summary == 0:
                reconciled["warnings"].append("ORDER_SOURCE_EMPTY")
            for warn in reconciled["warnings"]:
                report["warnings"].append(warn)
                logger.warning("[US_DAILY_REPORT][RECONCILE_WARN] reason=%s db_orders=%s fills=%s balance_confirmed=%s router_summary=%s", warn, db_ack, fill_count, balance_confirmed, router_summary)

            report["canonical_sources"] = _canonical_source_summary(
                db_orders=db_ack,
                fills=fill_count,
                final_positions=int(report.get("positions", 0) or 0),
                open_position_symbols=report.get("open_position_symbols") or [],
                router_summary=router_summary_for_daily_compare,
                zero_fill_canceled_orders=zero_fill_canceled_orders,
            )
            if report["canonical_sources"].get("report_consistency") == "REPORT_INCONSISTENT":
                report["warnings"].append("REPORT_INCONSISTENT:" + ",".join(report["canonical_sources"].get("inconsistencies") or []))

            # Close-session final balance delta classification
            if session == "close":
                try:
                    from trader.us.data_provider import USDataProvider
                    from trader.us.execution.reconcile import classify_ack_orders_with_final_balance
                    close_provider = USDataProvider(offline=offline)
                    close_class = classify_ack_orders_with_final_balance(provider=close_provider, trade_date=trade_date, env=env)
                    report["order_final_classification"] = close_class.get("orders", [])
                    report["order_final_classification_counts"] = close_class.get("counts", {})
                    if close_class.get("pending_order_count") is not None:
                        report["pending_order_count"] = int(close_class.get("pending_order_count") or 0)
                        report["broker_orders_unresolved"] = report["pending_order_count"]
                        report["orders_unresolved_total"] = report["pending_order_count"]
                        report["ack_only_unresolved"] = report["pending_order_count"]
                except Exception as exc:
                    report["warnings"].append(f"close_balance_delta_classification_failed: {exc}")
                    logger.warning("[US_DAILY_REPORT][WARN] close balance delta classification failed: %s", exc)
        
        except Exception as exc:
            report["errors"].append(f"DB_query_failed: {exc}")
            logger.error("[US_DAILY_REPORT][ERROR] DB query failed: %s", exc)
    
    # A close runner's in-memory broker response is the highest-priority source.
    if final_positions is not None:
        canonical = [p for p in final_positions if int(float(p.get("qty", p.get("holding_qty", 0)) or 0)) > 0]
        invested = sum(_position_market_value_usd(p) for p in canonical)
        report.update({"positions": len(canonical), "position_count": len(canonical), "open_position_count": len(canonical),
                       "open_position_symbols": sorted({str(p.get("symbol") or p.get("pdno") or "").upper() for p in canonical}),
                       "invested_market_value_usd": invested, "canonical_position_source": "close_direct_kis_balance"})
        if final_balance:
            from trader.accounting import resolve_us_accounting
            accounting = resolve_us_accounting(
                reconcile=final_balance,
                invested_market_value_usd=invested,
                broker_orderable_cash_usd=None,
            )
            report["account_equity_usd"] = accounting.get("account_equity_usd")
            report["account_equity_source"] = accounting.get("account_equity_source")
            report["risk_capital_usd"] = float(accounting.get("risk_capital_usd") or 0.0)
            report["risk_capital_source"] = accounting.get("risk_capital_source")
            report["deployment_capital_usd"] = float(accounting.get("deployment_capital_usd") or 0.0)
            report["deployment_capital_krw"] = float(accounting.get("deployment_capital_krw") or 0.0)
            report["holdings_market_value_usd"] = float(accounting.get("holdings_market_value_usd") or invested)
            if accounting.get("account_equity_usd") is None:
                report["warnings"].append("ACCOUNT_EQUITY_UNAVAILABLE_HOLDINGS_ONLY_BALANCE")
        if canonical and invested <= 0:
            report["report_consistency"] = worsen_consistency(report.get("report_consistency", "OK"), "REPORT_INCONSISTENT_POSITION_VALUE")
            report["errors"].append("REPORT_INCONSISTENT_POSITION_VALUE")
    if isinstance(final_balance, dict) and isinstance(final_balance.get("account_summary_observation"), dict):
        observation = final_balance["account_summary_observation"]
        report["account_summary_observation"] = observation
        if observation.get("status") != "OBSERVED_REPORT_ONLY":
            report["warnings"].append("ACCOUNT_PRESENT_BALANCE_UNAVAILABLE")
        # This is not validated USD NAV or an epoch cash-flow ledger. Do not
        # overwrite authoritative trading equity or infer USD cash from KRW.
    if kis_fills is not None:
        actual = [f for f in kis_fills if not _fill_is_synthetic(f)]
        report["kis_fill_execution_count"] = len(actual)
        report["kis_fill_order_count"] = len({(trade_date, str(f.get("order_no") or "").strip()) for f in actual if str(f.get("order_no") or "").strip()})
        report["kis_actual_fill_execution_count"] = len(actual)
        report["kis_actual_fill_order_count"] = report["kis_fill_order_count"]
        # PR #267 (KR) lesson: an initialized zero is not authoritative proof
        # of zero new positions. Count only exact broker BUY fill/order joins.
        from trader.us.runner.new_position_count_proof import verified_new_positions
        new_position_proof = verified_new_positions(
            report.get("order_audit") or [], actual,
        )
        report["actual_new_positions"] = new_position_proof["actual_new_positions"]
        report["actual_new_positions_proof"] = new_position_proof
        if new_position_proof["status"] != "VERIFIED":
            report["warnings"].append("NEW_POSITION_COUNT_UNVERIFIED")
            logger.warning(
                "[US_DAILY_REPORT][NEW_POSITION_COUNT_UNVERIFIED] "
                "kis_buy_fills=%d unmatched=%d",
                new_position_proof["kis_buy_fill_rows"],
                new_position_proof["unmatched_buy_fill_rows"],
            )
        report["balance_synthetic_confirmation_count"] = sum(1 for f in kis_fills if _fill_is_synthetic(f) and str(((f.get("meta") or {}) if isinstance(f.get("meta"), dict) else {}).get("fill_evidence_type") or "") == "BALANCE_DELTA_SYNTHETIC")
    if close_order_classification is not None:
        report["order_final_classification"] = close_order_classification.get("orders", [])
        report["order_final_classification_counts"] = close_order_classification.get("counts", {})
        report["pending_order_count"] = int(close_order_classification.get("pending_order_count") or 0)
        report["broker_orders_unresolved"] = report["pending_order_count"]
        # The close balance classification is authoritative for unresolved ACKs.
        # Do not retain an earlier DB-only ACK count after a balance-confirmed sell.
        report["orders_unresolved_total"] = report["pending_order_count"]
        report["ack_only_unresolved"] = report["pending_order_count"]
        report["open_order_pending_total"] = int(close_order_classification.get("open_order_pending_count") or 0)
        report["unresolved_error_total"] = int(close_order_classification.get("unresolved_error_count", report["pending_order_count"]) or 0)
        if report["open_order_pending_total"] > 0 and report["unresolved_error_total"] == 0:
            report["warnings"] = [
                warning for warning in report.get("warnings", [])
                if warning not in {"SOURCE_MISMATCH_ACK_EXISTS_FILL_MISSING", "FILL_API_LESS_THAN_ACK"}
                and not str(warning).startswith("REPORT_INCONSISTENT:db_orders_fills_mismatch")
            ]
            canonical = report.get("canonical_sources") or {}
            canonical["inconsistencies"] = [
                item for item in canonical.get("inconsistencies", []) if item != "db_orders_fills_mismatch"
            ]
            if not canonical.get("inconsistencies"):
                canonical["report_consistency"] = "OK"
                if report.get("report_consistency") == "REPORT_INCONSISTENT":
                    report["report_consistency"] = "OK"
            report["warnings"].append("OPEN_ORDER_PENDING_AT_CLOSE")

    # Canonical trade reason + PnL analysis for logs/mail.
    try:
        _position_rows_for_pnl = locals().get("canonical_positions") or locals().get("final_balance_positions") or []
        _fill_rows_for_pnl = load_today_fills(trade_date) if not offline else []
        report["trade_pnl_analysis"] = _build_trade_reason_pnl_summary(
            report.get("order_audit") or [], _position_rows_for_pnl, _fill_rows_for_pnl
        )
        report["daily_realized_pnl_usd"] = report["trade_pnl_analysis"]["realized_pnl_usd"]
        report["daily_same_day_buy_lot_unrealized_pnl_usd"] = report["trade_pnl_analysis"]["same_day_buy_lot_unrealized_pnl_usd"]
        report["daily_gross_trade_impact_usd"] = report["trade_pnl_analysis"]["gross_trade_day_impact_usd"]
    except Exception as _trade_pnl_exc:
        logger.warning("[US_DAILY_REPORT][TRADE_PNL][WARN] %s", _trade_pnl_exc)
        report["trade_pnl_analysis"] = {"error": str(_trade_pnl_exc), "trade_details": []}

    # Original policy inputs and broker evidence are independent proofs.
    # Keep all KIS/DB-backed orders visible, but never call a filled order
    # EXPECTED just because its broker ACK/FILL is confirmed.
    try:
        from trader.us.runner.order_chain_verification import audit_us_order_chains
        from trader.us.execution.order_journal import load_order_events
        _audit_fills = (
            locals().get("_fill_rows_for_pnl") if not offline else []
        )
        _audit_events = load_order_events(trade_date) if not offline else []
        report["order_chain_verification"] = audit_us_order_chains(
            report.get("order_audit") or [], _audit_fills, _audit_events,
        )
        from trader.us.runner.fill_time_provenance import publish_us_report_fill_clocks
        publish_us_report_fill_clocks(report)
        if report["order_chain_verification"]["status"] in {
            "AUDIT_INCOMPLETE", "UNAVAILABLE",
        }:
            report["warnings"].append("ORDER_CHAIN_POLICY_EVIDENCE_REVIEW_REQUIRED")
    except Exception as _chain_exc:
        logger.exception(
            "[US_DAILY_REPORT][ORDER_CHAIN_AUDIT_UNAVAILABLE] type=%s",
            type(_chain_exc).__name__,
        )
        report["order_chain_verification"] = {
            "status": "UNAVAILABLE",
            "reason": type(_chain_exc).__name__,
        }
        report["warnings"].append("ORDER_CHAIN_AUDIT_UNAVAILABLE")

    # Budget cap
    try:
        from trader.us.budget import get_us_capital_usd_cap
        budget_cap_usd = round(get_us_capital_usd_cap(), 2)
        report["budget_cap_usd"] = budget_cap_usd
    except Exception:
        pass
    
    # Save reports
    report_base = os.getenv("US_DAILY_REPORT_BASE", "reports/us_daily")
    os.makedirs(report_base, exist_ok=True)

    # Latest report (always overwrite)
    latest_md_path = f"{report_base}/latest_us_daily_report.md"
    latest_json_path = f"{report_base}/latest_us_daily_report.json"
    session_summary_json_path, session_summary_md_path = _session_summary_paths(report_base, trade_date, session)
    session_summary = _load_json_if_exists(session_summary_json_path)
    if session_summary:
        _apply_regime_session_summary(report, session_summary)
        prep_contract_meta = session_summary.get("prep_contract") if isinstance(session_summary.get("prep_contract"), dict) else {}
        report["effective_contract_status_used_by_session"] = (
            session_summary.get("prep_status")
            or report.get("effective_contract_status_used_by_session")
        )
        report["entry_block_source"] = (
            session_summary.get("contract_block_reason")
            or prep_contract_meta.get("reason")
            or session_summary.get("trade_block_reason")
            or report.get("trade_block_reason")
            or ""
        )

    if session in (None, "close") and not offline:
        _project_daily_native_fill_notional(report, fill_breakdown)

    if not report.get("latest_prep_attempt_status"):
        report["latest_prep_attempt_status"] = report.get("prep_status") or contract_snapshot.get("latest_contract_status")
    if not report.get("effective_contract_status_used_by_session"):
        report["effective_contract_status_used_by_session"] = report.get("pinned_contract_status") or contract_snapshot.get("latest_contract_status")

    schedule_health_payload = _load_json_if_exists(os.path.join("reports", "us_schedule_health", f"{trade_date}.json"))
    sessions_payload = schedule_health_payload.get("sessions") if isinstance(schedule_health_payload.get("sessions"), dict) else {}
    runtime_liveness_causal_breakdown = _apply_runtime_liveness_failures(report, sessions_payload, session=session)
    report["session_phase_diagnostics"] = _session_phase_diagnostics(sessions_payload)
    report["native_close_phase_diagnostics"] = _native_close_phase_diagnostics(
        (close_order_classification or {}).get("native_close_phase_evidence"))
    failed_dirty_code = ""
    for _name in ("am", "afternoon", "close"):
        row = sessions_payload.get(_name) if isinstance(sessions_payload, dict) else None
        if not isinstance(row, dict):
            continue
        attempts = row.get("attempts") if isinstance(row.get("attempts"), list) else []
        for att in attempts:
            if not isinstance(att, dict):
                continue
            reason_text = str(att.get("reason") or "")
            if "dirty" in reason_text.lower() and "code" in reason_text.lower():
                failed_dirty_code = reason_text
                break
        if failed_dirty_code:
            break
    report["first_failed_dirty_code"] = failed_dirty_code

    # Dated report (for history)
    dated_dir = f"{report_base}/{trade_date}"
    if session:
        dated_dir = f"{dated_dir}/{session}"
    os.makedirs(dated_dir, exist_ok=True)
    dated_md_path = f"{dated_dir}/us_daily_report.md"
    dated_json_path = f"{dated_dir}/us_daily_report.json"
    
    # P12/P14 Close verification of independently captured KIS execution proof.
    # Only the Stage4 owner can settle it; a pending inbox row is NOT an
    # economically applied fill.  A missing collector is UNKNOWN, never zero.
    if (session in (None, "close") and not offline and env == "practice"
            and os.getenv("US_RECONCILE_WORKER_MODE") == "WORKER"):
        try:
            from trader.us.execution.fill_evidence_inbox import read_only_inbox_health
            from trader.us.db.repos import _us_execution_claim_scope
            _fill_scope = _us_execution_claim_scope()
            _fill_evidence = read_only_inbox_health(
                env="practice", account_id=str(_fill_scope["account_id"]),
                epoch_id=str(_fill_scope["trading_epoch_id"]),
                trade_date=trade_date,
            )
        except Exception as _fill_evidence_exc:
            _fill_evidence = {"status": "READ_UNVERIFIED", "pending": None,
                              "error_type": type(_fill_evidence_exc).__name__}
        report["independent_fill_evidence"] = _fill_evidence
        if _fill_evidence.get("status") == "PENDING_SETTLEMENT":
            report["close_integrity_status"] = "RECONCILE_REQUIRED"
            report["report_consistency"] = worsen_consistency(
                report.get("report_consistency", "OK"), "FAILED",
            )
            report["errors"].append("CURRENT_DAY_AUTHENTIC_FILL_PROOF_NOT_SETTLED")
        elif _fill_evidence.get("status") not in {"OK"}:
            report["warnings"].append(
                "INDEPENDENT_FILL_RECEIVER_" + str(_fill_evidence.get("status")),
            )

    # Generate markdown
    # Independent read-only audit; do not modify order/fill states or
    # normalize different source populations into misleading equality.
    if session in (None, "close"):
        from trader.us.runner.close_audit import audit_us_close_report
        report["cross_source_close_audit"] = audit_us_close_report(report)

    md_lines = [
        f"# US Daily Report — {trade_date}",
        "",
    ]
    
    md_lines.extend([
        f"> **KIS_ENV: {str(env).upper()}**",
        f"> {report.get('environment_notice', '')}",
        "",
    ])
    md_lines.extend(["## Session and Close Phase Evidence", "",
                     f"- Native Close reported phases: {report['native_close_phase_diagnostics']}",
                     "- Native phase results are separate from overall integrity; neither phase success nor an analysis ACK grants order authority."])
    for _name, _phase in report["session_phase_diagnostics"].items():
        md_lines.append(f"- {_name}: {_phase}")
    md_lines.append("")
    _trade_pnl = report.get("trade_pnl_analysis") or {}
    md_lines.extend([
        "## Trade Reason & PnL",
        (
            f"- Realized PnL (gross): ${float(_trade_pnl.get('realized_pnl_usd') or 0):,.2f}"
            if _trade_pnl.get("realized_pnl_status", "VERIFIED") == "VERIFIED"
            else "- Realized PnL (gross): UNRESOLVED (known-fill subtotal reported in JSON)"
        ),
        f"- Same-day BUY-lot EOD unrealized PnL: ${float(_trade_pnl.get('same_day_buy_lot_unrealized_pnl_usd') or 0):,.2f}",
        f"- Gross trade-day impact: ${float(_trade_pnl.get('gross_trade_day_impact_usd') or 0):,.2f}",
        "- Fees/taxes: excluded unless explicitly available in broker evidence",
        "",
    ])
    for _trade in _trade_pnl.get("trade_details") or []:
        _reason = _trade.get("reason") or _trade.get("strategy_reason") or _trade.get("entry_reason") or ""
        _pnl = _trade.get("gross_realized_pnl") if str(_trade.get("side") or "").upper() == "SELL" else _trade.get("same_day_buy_lot_unrealized_pnl_usd")
        md_lines.append(f"- {_trade.get('symbol','')} {_trade.get('side','')}: reason={_reason} filled_qty={_trade.get('filled_qty')} fill_price={_trade.get('fill_price')} pnl_usd={_pnl}")
    md_lines.append("")
    md_lines.extend(["## Verified Trade Decision Evidence (5W1H)", ""])
    for _audit in report.get("order_audit") or []:
        _evidence = _audit.get("decision_evidence_5w1h") or {}
        _label = f"{_audit.get('symbol', '?')} {_audit.get('side', '?')}"
        _status = _evidence.get("status") or "MISSING"
        if _status not in {"VERIFIED", "CURRENT_DECISION_VERIFIED_LEGACY_ENTRY"}:
            md_lines.append(f"- {_label}: evidence={_status}; no verified 5W1H claim")
            continue
        # Quote values are structured observed facts, never generated rationale.
        def _safe_cell(_value):
            return str(_value).replace("|", "/").replace("\\n", " ").replace("\\r", " ")
        md_lines.extend([
            f"### {_label} — {_safe_cell(_evidence.get('decision_reason'))}",
            f"- Evidence status: {_status}",
            f"- Who: {_safe_cell(_evidence.get('strategy_owner'))}",
            f"- What: {_safe_cell(_audit.get('position_lifecycle_id'))}; key={_safe_cell(_audit.get('client_order_key'))}",
            f"- When: {_safe_cell(_evidence.get('when'))}",
            f"- Where: {_safe_cell(_evidence.get('market_context'))}",
            f"- Why: facts={_safe_cell(_evidence.get('facts'))}; thresholds={_safe_cell(_evidence.get('thresholds'))}",
            f"- How: {_safe_cell(_evidence.get('sizing'))}",
            f"- Changed since entry: {_safe_cell(_evidence.get('changed_since_entry'))}",
            f"- Entry evidence link: {_safe_cell(_evidence.get('entry_link'))}",
            f"- Evidence SHA-256: \`{_safe_cell(_evidence.get('evidence_hash'))}\`",
            "",
        ])
    md_lines.append("")
    _chain = report.get("order_chain_verification") or {}
    md_lines.extend([
        "## Order Chain Proof and Strategy Policy Audit",
        "",
        f"- Audit status: {_chain.get('status', 'UNAVAILABLE')}",
        f"- Broker-confirmed order chains: {_chain.get('kis_broker_chain_verified_count', 0)} / {_chain.get('order_count', 0)}",
        f"- Pre-HTTP aborts (not submitted orders): {_chain.get('safe_pre_http_abort_attempt_count', 0)}",
        f"- Pre-HTTP abort reasons (exact verified attempts only): {_chain.get('pre_http_abort_reason_counts', {})}",
        f"- Contradictory pre-HTTP abort certificates: {_chain.get('pre_http_abort_contradictory_attempt_count', 0)}",
        f"- Missing verified 5W1H decisions: {_chain.get('missing_5w1h_count', 0)}",
        f"- Verified 5W1H, exact owner-policy replay pending: {_chain.get('verified_5w1h_policy_replay_pending_count')}",
        f"- Broker/DB evidence quantity discrepancies: {_chain.get('broker_db_quantity_conflict_count', 0)}",
        f"- Broker ACKs by session: {_chain.get('broker_ack_by_session', {})}",
        f"- Policy verdict counts: {_chain.get('policy_verdict_counts', {})}",
        "",
    ])
    for _verified in _chain.get("orders") or []:
        md_lines.append(
            f"- {_verified.get('symbol', '?')} {_verified.get('side', '?')}: "
            f"owner={_verified.get('strategy_owner', 'UNKNOWN')} "
            f"broker={_verified.get('broker_chain_status', 'UNKNOWN')} "
            f"policy={_verified.get('policy_verdict', 'PENDING_EVIDENCE')}"
        )
        _clocks = _verified.get("fill_time_provenance") or {}
        if _clocks:
            md_lines.append(
                f"  - Broker execution: {_clocks.get('broker_execution_at') or 'UNKNOWN'}; "
                f"broker order: {_clocks.get('broker_order_at') or 'UNKNOWN'}; "
                f"earliest retained receipt: {_clocks.get('earliest_retained_fill_receipt_at') or 'UNKNOWN'}; "
                f"persisted: {_clocks.get('fill_persisted_at') or 'UNKNOWN'}; "
                f"reconciled: {_clocks.get('reconciled_at') or 'UNKNOWN'}"
            )
    md_lines.append("")

    # Independently report what each evidence source can actually prove.
    # A broker-confirmed fill does NOT imply immutable policy, economics,
    # historical claim or WSL worker readiness verification.
    if session in (None, "close"):
        _five_axis = (report.get("cross_source_close_audit") or {}).get("five_axis") or {}
        md_lines.extend([
            "## Close — Five Independent Evidence Axes (Read-Only)",
            "",
            f"- Strict verdict: {_five_axis.get('strict_status', 'UNVERIFIED')}",
            f"- Verified axes: {_five_axis.get('verified_axis_count', 0)} / 5",
        ])
        for _axis_name, _axis in (_five_axis.get("axes") or {}).items():
            md_lines.append(
                f"- {_axis_name}: {_axis.get('status', 'UNVERIFIED')}; "
                f"authority={_axis.get('authority', 'UNKNOWN')}"
            )
        md_lines.extend([
            "- This summary never authorizes broker orders or certifies live KIS practice.",
            "",
        ])

    if session in (None, "close") and report.get("independent_fill_evidence") is not None:
        _fill_inbox = report["independent_fill_evidence"]
        _inbox_latency = _fill_inbox.get("receipt_to_commit") or {}
        md_lines.extend([
            "## Independent KIS Fill Evidence (Read-Only)",
            f"- Evidence state: {_fill_inbox.get('status', 'UNKNOWN')}",
            f"- Broker proof pending Stage4 settlement: {_fill_inbox.get('pending')}",
            f"- Committed proof snapshots: {_fill_inbox.get('committed')}",
            f"- First receipt → PG commit p95 (ms): {_inbox_latency.get('p95_ms')}",
            "- Missing proof is UNKNOWN; no synthetic broker execution timestamp.",
            "",
        ])
    if session:
        md_lines.append(f"**Session**: {session.upper()}")
        md_lines.append("")

    if int(report.get("positions", 0) or 0) == 0 and report.get("open_position_symbols"):
        report["errors"].append("REPORT_VALIDATION_FAILED: positions_zero_but_open_position_symbols_present")
    if str(report.get("started_at_utc") or "") == str(report.get("ended_at_utc") or "") and float(report.get("wall_elapsed_sec") or 0) > 1:
        report["errors"].append("REPORT_VALIDATION_FAILED: identical_start_end_with_elapsed")
    if int(report.get("close_kis_position_count", 0) or 0) > 0 and int(report.get("open_position_count", 0) or 0) == 0:
        report["report_consistency"] = worsen_consistency(report.get("report_consistency", "OK"), "FAILED")
        report["errors"].append("REPORT_VALIDATION_FAILED: kis_positions_nonzero_report_zero")
        logger.error("[US_DAILY_REPORT][CONSISTENCY_FAIL] reason=kis_positions_nonzero_report_zero")
    historical_unresolved = (report.get("broker_recovery_health") or {}).get("historical_recovery_unresolved")
    # Historical unresolved and current-session integrity have different
    # meanings. Neither a stale 2-order count nor a writer pending=0 snapshot
    # proves that the other scope is healthy. Keep all existing fatal gates.
    _broker_health = report.get("broker_recovery_health") or {}
    report["reconciliation_scope_diagnostics"] = {
        "historical_recovery_unresolved": historical_unresolved,
        "current_execution_actions_unresolved": _broker_health.get("unresolved_execution_actions"),
        "current_recovery_health_available": _broker_health.get("available"),
        "current_recovery_error_count": _broker_health.get("recovery_health_error_count"),
        "historical_vs_current_attribution": "SEPARATE_SOURCE_FIELDS_NOT_CAUSALLY_PROVEN",
        "runtime_session_causal_breakdown": runtime_liveness_causal_breakdown,
    }
    if session == "close" and historical_unresolved:
        report["warnings"].append(f"HISTORICAL_RECOVERY_UNRESOLVED:{historical_unresolved}")
    report["historical_tp_resolution"] = _broker_health.get("historical_tp_resolution") or {}
    if session == "close" and _broker_health.get("historical_tp_unresolved_count"):
        report["warnings"].append("HISTORICAL_TP_UNRESOLVED:" + str(_broker_health["historical_tp_unresolved_count"]))
    broker_health_errors = (
        _broker_recovery_health_errors(report.get("broker_recovery_health"))
        if session == "close" and not offline else []
    )
    if broker_health_errors:
        report["broker_recovery_integrity_errors"] = broker_health_errors
        report["errors"].extend(broker_health_errors)
        report["warnings"].extend(broker_health_errors)
        report["report_consistency"] = worsen_consistency(report.get("report_consistency", "OK"), "FAILED")
        if session == "close":
            reconcile_errors = (
                "BROKER_RECOVERY_HEALTH_UNAVAILABLE",
                "BROKER_RECOVERY_HEALTH_ERRORS",
                "UNRESOLVED_EXECUTION_ACTIONS",
                "BROKER_FILLS_UNATTRIBUTED",
                "BROKER_FILL_REBOUND_FAILED",
            )
            if any(error.startswith(reconcile_errors) for error in broker_health_errors):
                report["close_integrity_status"] = "RECONCILE_REQUIRED"
            elif report.get("close_integrity_status") == "OK":
                report["close_integrity_status"] = "INTEGRITY_DEGRADED"
    if report.get("report_consistency") in {"DEGRADED_DB_FALLBACK_TO_KIS", "FAILED"}:
        pass
    elif any(str(w).startswith("REPORT_INCONSISTENT") for w in report.get("warnings", [])):
        report["report_consistency"] = worsen_consistency(report.get("report_consistency", "OK"), "REPORT_INCONSISTENT")
    elif any(str(w).startswith("SOURCE_MISMATCH") for w in report.get("warnings", [])):
        report["report_consistency"] = worsen_consistency(report.get("report_consistency", "OK"), "SOURCE_MISMATCH")
    else:
        report["report_consistency"] = worsen_consistency(report.get("report_consistency", "OK"), (report.get("canonical_sources") or {}).get("report_consistency", "OK"))

    if report.get("close_integrity_status") == "OK":
        if (
            int(report.get("orders_unresolved_total", 0) or 0) > 0
            or int(report.get("unresolved_error_total", 0) or 0) > 0
            or int(report.get("open_order_pending_total", 0) or 0) > 0
        ):
            report["close_integrity_status"] = "RECONCILE_REQUIRED"
        elif report.get("errors") or report.get("report_consistency") in {
            "REPORT_INCONSISTENT_POSITION_VALUE", "FAILED", "REPORT_INCONSISTENT"
        }:
            report["close_integrity_status"] = "INTEGRITY_DEGRADED"

    if report.get("report_consistency") in {"REPORT_INCONSISTENT_POSITION_VALUE", "FAILED"}:
        report["status"] = "FAILED_RECONCILE"
    elif report.get("report_consistency") in {"SOURCE_MISMATCH", "REPORT_INCONSISTENT"}:
        report["status"] = "WARNING_RECONCILE_MISMATCH"
    elif report.get("report_consistency") == "DEGRADED_DB_FALLBACK_TO_KIS":
        report["status"] = "OK_WITH_WARNINGS"
    elif report["errors"]:
        report["status"] = "FAILED_RECONCILE"
    elif int(report.get("orders_unresolved_total", 0) or 0) > 0:
        report["status"] = "WARNING_RECONCILE_MISMATCH"
    elif int(report.get("open_order_pending_total", 0) or 0) > 0:
        report["status"] = "WARNING_OPEN_ORDER_PENDING"
    else:
        report["status"] = "OK"
    if report.get("report_consistency") == "FAILED" and report.get("status") != "FAILED_RECONCILE":
        report["status"] = "FAILED_RECONCILE"
    report["manual_reconcile_required"] = int(
        bool(report.get("manual_reconcile_required"))
        or int(report.get("unresolved_error_total", report.get("pending_order_count", 0)) or 0) > 0
        or int(report.get("broker_orders_unresolved", 0) or 0) > 0
        or report.get("status") == "WARNING_RECONCILE_MISMATCH"
        or report.get("report_consistency") == "REPORT_INCONSISTENT"
        or bool(broker_health_errors)
        or any("ERROR_MISSING_SELL_COST_BASIS" in str(error) for error in report.get("errors", []))
    )

    if not report.get("entry_block_source"):
        report["entry_block_source"] = str(report.get("trade_block_reason") or "")

    no_new_buy = int(report.get("buy_order_count", 0) or 0) == 0 and int(report.get("orders_sent_total", 0) or 0) == 0
    pinned_status = str(report.get("pinned_contract_status") or "")
    latest_attempt_status = str(report.get("latest_prep_attempt_status") or "")
    stale_pinned_like = pinned_status in {"DEFENSE_CRASH_ENTRY_BLOCKED", "ERROR", "DEGRADED"}
    latest_recovered_like = latest_attempt_status in {"OK", "OK_WITH_WARNINGS"}
    if no_new_buy and stale_pinned_like and latest_recovered_like:
        report["entry_block_root_cause"] = "NO_BUY_DUE_TO_STALE_PINNED_PREP_CONTRACT"
    elif no_new_buy and report.get("entry_block_source"):
        report["entry_block_root_cause"] = str(report.get("entry_block_source") or "")

    if report.get("report_consistency") == "SOURCE_MISMATCH":
        md_lines.extend(["# ⚠️ SOURCE_MISMATCH", "", f"source_counts={(report.get('canonical_sources') or {}).get('source_counts', {})}", ""])

    md_lines.extend([
        "## Runtime Metadata",
        "",
        "| Field | Value |",
        "|---|---|",
        f"| trade_date | {trade_date} |",
        f"| branch | {report.get('branch')} |",
        f"| commit_sha | {report.get('commit_sha')} |",
        f"| workflow | {report.get('workflow')} |",
        f"| run_id | {report.get('run_id')} |",
        f"| session | {session or 'N/A'} |",
        f"| env | {env} |",
        f"| KIS_ENV | {report.get('kis_env')} |",
        f"| environment_notice | {report.get('environment_notice')} |",
        f"| dry_run | {report['dry_run']} |",
        f"| force_now | {force_now or 'N/A'} |",
        "",
        "## Trading Summary",
        "",
        "| Metric | Value |",
        "|---|---|",
        f"| report_status | {report.get('status')} |",
        f"| market_state | {report.get('market_state')} |",
        f"| defense_regime | {report.get('defense_regime')} |",
        f"| risk_on_regime | {report.get('risk_on_regime')} |",
        f"| market_state_reasons | {report.get('market_state_reasons')} |",
        f"| exposure_multiplier | {report.get('exposure_multiplier')} |",
        f"| effective_budget_before_overlay | {report.get('effective_budget_before_overlay')} |",
        f"| effective_budget_after_overlay | {report.get('effective_budget_after_overlay')} |",
        f"| 신규매수 허용/차단 | {report.get('market_state')} / blocked={report.get('defense_entry_blocked_count')} |",
        f"| 방어 trim | count={report.get('defense_trim_count')} notional={report.get('defense_trim_notional')} |",
        f"| 부분익절 | count={report.get('partial_take_profit_count')} notional={report.get('partial_take_profit_notional')} |",
        f"| trailing_stop_mode | {report.get('trailing_stop_mode')} |",
        f"| account_loss_kill_switch_triggered | {report.get('account_loss_kill_switch_triggered')} |",
        f"| forbidden_hedge_block_count | {report.get('forbidden_hedge_block_count')} |",
        f"| report_consistency | {report.get('report_consistency')} |",
        f"| canonical_order_source | {(report.get('canonical_sources') or {}).get('canonical_order_source', '')} |",
        f"| canonical_position_source | {(report.get('canonical_sources') or {}).get('canonical_position_source', '')} |",
        f"| orders_submitted_total | {report.get('orders_submitted_total', 0)} |",
        f"| session_orders_submitted | {report.get('session_orders_submitted', 0)} |",
        f"| daily_orders_submitted_total | {report.get('daily_orders_submitted_total', 0)} |",
        f"| orders_ack_total | {report.get('orders_ack_total', 0)} |",
        f"| orders_rejected_total | {report.get('orders_rejected_total', 0)} |",
        f"| orders_cancelled_total | {report.get('orders_cancelled_total', 0)} |",
        f"| orders_zero_fill_cancelled_total | {report.get('orders_zero_fill_cancelled_total', 0)} |",
        f"| orders_partial_fill_cancelled_total | {report.get('orders_partial_fill_cancelled_total', 0)} |",
        f"| orders_unknown_fill_cancelled_total | {report.get('orders_unknown_fill_cancelled_total', 0)} |",
        f"| orders_unresolved_total | {report.get('orders_unresolved_total', 0)} |",
        f"| buy_notional_total | {report.get('buy_notional_total', 0)} |",
        f"| sell_notional_total | {report.get('sell_notional_total', 0)} |",
        f"| session_buy_notional | {report.get('session_buy_notional', 0)} |",
        f"| session_sell_notional | {report.get('session_sell_notional', 0)} |",
        f"| daily_buy_notional_total | {report.get('daily_buy_notional_total', 0)} |",
        f"| daily_sell_notional_total | {report.get('daily_sell_notional_total', 0)} |",
        f"| daily_fills_total | {report.get('daily_fills_total', 0)} |",
        f"| actual_new_positions | {report.get('actual_new_positions', 0)} |",
        f"| open_position_count | {report.get('open_position_count', 0)} |",
        f"| account_equity_krw | {report.get('account_equity_krw', 0)} |",
        f"| account_equity_usd | {report.get('account_equity_usd', 0)} |",
        f"| invested_market_value_usd | {report.get('invested_market_value_usd', 0)} |",
        f"| cash_usd | {report.get('cash_usd', 0)} |",
        f"| gross_exposure_pct | {report.get('gross_exposure_pct', 0)} |",
        f"| target_exposure_pct | {report.get('target_exposure_pct', 0)} |",
        f"| max_exposure_pct | {report.get('max_exposure_pct', 0)} |",
        f"| min_cash_buffer_pct | {report.get('min_cash_buffer_pct', 0)} |",
        f"| deployment_gap_usd | {report.get('deployment_gap_usd', 0)} |",
        f"| deployable_cash_usd | {report.get('deployable_cash_usd', 0)} |",
        f"| allowed_new_buy_usd | {report.get('allowed_new_buy_usd', 0)} |",
        f"| capital_deployment_action | {report.get('capital_deployment_action', '')} |",
        f"| max_positions | {report.get('max_positions', 0)} |",
        f"| available_new_slots | {report.get('available_new_slots', 0)} |",
        f"| avg_position_value_usd | {report.get('avg_position_value_usd', 0)} |",
        f"| underdeployed | {report.get('underdeployed', False)} |",
        f"| full_position | {report.get('full_position', False)} |",
        f"| orders_submitted | {report.get('orders_submitted', 0)} |",
        f"| orders_ack | {report['orders_ack']} |",
        f"| broker_fill_confirmed | {report.get('broker_fill_confirmed', 0)} |",
        f"| balance_delta_confirmed | {report.get('balance_delta_confirmed', 0)} |",
        f"| ack_only_unresolved | {report.get('ack_only_unresolved', 0)} |",
        f"| broker_orderable_cash_blocks | {report.get('broker_orderable_cash_blocks', 0)} |",
        f"| broker_orderable_cash_unknown_blocks | {report.get('broker_orderable_cash_unknown_blocks', 0)} |",
        f"| broker_orderable_qty_blocks | {report.get('broker_orderable_qty_blocks', 0)} |",
        f"| broker_position_mismatch | {report.get('broker_position_mismatch', 0)} |",
        f"| cash_exhausted | {report.get('cash_exhausted', False)} |",
        f"| orders_dry_run | {report['orders_dry_run']} |",
        f"| orders_blocked | {report['orders_blocked']} |",
        f"| orders_rejected | {report['orders_rejected']} |",
        f"| orders_disabled | {report['orders_disabled']} |",
        f"| orders_signal_only | {report['orders_signal_only']} |",
        f"| fills | {report['fills']} |",
        f"| fill_api_count | {report['fill_api_count']} |",
        f"| balance_confirmed_count | {report['balance_confirmed_count']} |",
        f"| pending_order_count | {report.get('pending_order_count', 0)} |",
        f"| buy_notional_routed | {report.get('buy_notional_routed', 0)} |",
        f"| sell_notional_routed | {report.get('sell_notional_routed', 0)} |",
        f"| total_order_notional_routed | {report.get('total_order_notional_routed', 0)} |",
        f"| ack_reconcile_after_route_status | {report.get('ack_reconcile_after_route_status', '')} |",
        f"| ack_pending_reconcile_count | {report.get('ack_pending_reconcile_count', 0)} |",
        f"| positions | {report['positions']} |",
        f"| rotation_regime | {report.get('rotation_regime', 'UNKNOWN')} |",
        f"| market_regime | {report.get('market_regime', 'NEUTRAL')} |",
        f"| capital_scale | {report.get('capital_scale', 1.0)} |",
        f"| effective_capital_scale | {report.get('effective_capital_scale')} |",
        f"| effective_max_new_positions | {report.get('effective_max_new_positions')} |",
        f"| final30_complete | {report.get('final30_complete')} |",
        f"| final30_trade_ready | {report.get('final30_trade_ready')} |",
        f"| underfilled_final30 | {report.get('underfilled_final30')} |",
        f"| underfilled_tier | {report.get('underfilled_tier')} |",
        f"| underfilled_capital_haircut | {report.get('underfilled_capital_haircut')} |",
        f"| sector_cap_enforced | {report.get('sector_cap_enforced', False)} |",
        f"| blocked_entry_reason_counts | {report.get('blocked_entry_reason_counts', {})} |",
        f"| trade_block_reason | {report.get('trade_block_reason', 'ok')} |",
        f"| cap_violations | {report.get('cap_violations', [])} |",
        "",
        "## Watchlist & Score Contract",
        "",
        "| Metric | Value |",
        "|---|---|",
        f"| watchlist_raw_count | {report['watchlist_raw_count']} |",
        f"| watchlist_unique_count | {report['watchlist_unique_count']} |",
        f"| watchlist_duplicate_count | {report['watchlist_duplicate_count']} |",
        f"| score_nonzero | {report['score_nonzero_count']} |",
        f"| score_zero | {report['score_zero_count']} |",
        f"| score_missing | {report['score_missing_count']} |",
        f"| score_nonzero_ratio | {report['score_nonzero_ratio']:.4f} |",
        f"| score_contract_ok | {report['score_contract_ok']} |",
        "",
        "## Prep Status",
        "",
        "| Field | Value |",
        "|---|---|",
        f"| prep_status | {report['prep_status'] or 'N/A'} |",
        f"| prep_trade_can_proceed | {report['prep_trade_can_proceed']} |",
        f"| first_failed_dirty_code | {report.get('first_failed_dirty_code') or 'N/A'} |",
        f"| pinned_contract_status | {report.get('pinned_contract_status') or 'N/A'} |",
        f"| latest_prep_attempt_status | {report.get('latest_prep_attempt_status') or 'N/A'} |",
        f"| effective_contract_status_used_by_session | {report.get('effective_contract_status_used_by_session') or 'N/A'} |",
        f"| entry_block_source | {report.get('entry_block_source') or 'N/A'} |",
        f"| entry_block_root_cause | {report.get('entry_block_root_cause') or 'N/A'} |",
        "",
        "## Cluster Exposure & Rotation",
        "",
        f"**rotation_regime**: {report.get('rotation_regime', 'UNKNOWN')}",
        "",
        "| Cluster | Market Value | Weight | Unrealized PNL | 1D PNL | Cap | Over Cap |",
        "|---|---:|---:|---:|---:|---:|---|",
    ])
    for cluster, row in sorted((report.get('portfolio_cluster_weights') or report.get('cluster_exposure') or {}).items()):
        md_lines.append(
            f"| {cluster} | {float(row.get('cluster_market_value', 0.0)):.2f} | {float(row.get('cluster_weight', 0.0)):.4f} | "
            f"{float(row.get('cluster_unrealized_pnl', 0.0)):.2f} | {float(row.get('cluster_1d_pnl', 0.0)):.2f} | "
            f"{float(row.get('cluster_cap', 0.0)):.4f} | {row.get('over_cap', False)} |"
        )
    md_lines.append("")
    

    if report.get("order_final_classification"):
        md_lines.extend([
            "## Order Final Classification",
            "",
            "| time | side | symbol | qty | order_no | ack_status | fill_api_status | balance_delta_status | final_status | price_source | pnl_if_sell |",
            "|---|---|---|---:|---|---|---|---|---|---|---:|",
        ])
        for row in report.get("order_final_classification", []):
            md_lines.append(
                f"| {row.get('time', '')} | {row.get('side', '')} | {row.get('symbol', '')} | {row.get('qty', 0)} | "
                f"{row.get('order_no', '')} | {row.get('ack_status', '')} | {row.get('fill_api_status', '')} | "
                f"{row.get('balance_delta_status', '')} | {row.get('final_status', '')} | {row.get('price_source', '')} | {row.get('pnl_if_sell', '')} |"
            )
        md_lines.append("")

    if report["warnings"]:
        md_lines.append("## Warnings")
        md_lines.append("")
        for warn in report["warnings"]:
            md_lines.append(f"-{warn}")
        md_lines.append("")
    
    if report["errors"]:
        md_lines.append("## Errors")
        md_lines.append("")
        for err in report["errors"]:
            md_lines.append(f"- {err}")
        md_lines.append("")
    
    md_content = "\n".join(md_lines)
    
    # Write reports
    try:
        if session_summary_md_path and session_summary_json_path:
            with open(session_summary_md_path, "w") as f:
                f.write(md_content)
            with open(session_summary_json_path, "w") as f:
                json.dump(report, f, indent=2, default=str)
        if session in (None, "close"):
            with open(latest_md_path, "w") as f:
                f.write(md_content)
            with open(latest_json_path, "w") as f:
                json.dump(report, f, indent=2, default=str)
        with open(dated_md_path, "w") as f:
            f.write(md_content)
        with open(dated_json_path, "w") as f:
            json.dump(report, f, indent=2, default=str)
        
        logger.info(
            "[US_DAILY_REPORT][SAVED] latest=%s dated=%s",
            latest_md_path, dated_md_path
        )
    except Exception as exc:
        logger.error("[US_DAILY_REPORT][SAVE_FAILED] %s", exc)
        report["errors"].append(f"report_save_failed: {exc}")
    
    if report.get("status") == "OK" and report.get("report_consistency") == "OK" and not report.get("errors"):
        logger.info(
            "[US_DAILY_REPORT][OK] date=%s session=%s orders_ack=%d",
            trade_date, session or "N/A", report["orders_ack"]
        )
    else:
        logger.warning(
            "[US_DAILY_REPORT][NOT_OK] date=%s session=%s status=%s consistency=%s errors=%d",
            trade_date, session or "N/A", report.get("status"), report.get("report_consistency"), len(report.get("errors") or [])
        )
    
    return {"status": report.get("status", "OK" if not report["errors"] else "ERROR"), "report": report}


def _dict_rows(result) -> list[dict]:
    return [dict(getattr(r, "_mapping", r)) for r in result]


def _read_autocommit(engine, sql: str, params: dict) -> list[dict]:
    from sqlalchemy import text
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        return _dict_rows(conn.execute(text(sql), params))


def _ny_date_bounds_utc(trade_date: str) -> tuple[str, str]:
    from datetime import date, datetime, time, timedelta
    from zoneinfo import ZoneInfo
    ny = ZoneInfo("America/New_York")
    utc = ZoneInfo("UTC")
    d = date.fromisoformat(trade_date)
    start = datetime.combine(d, time.min, tzinfo=ny).astimezone(utc).isoformat()
    end = datetime.combine(d + timedelta(days=1), time.min, tzinfo=ny).astimezone(utc).isoformat()
    return start, end


def load_us_fills_count(trade_date: str) -> int:
    """Count fill API-confirmed fills from fills/us_fills tables, not sold-symbol proxy."""
    from trader.us.db.repos import _get_engine_or_none
    engine = _get_engine_or_none()
    if engine is None:
        return 0
    from trader.us.db.repos import _active_us_epoch
    epoch_id = _active_us_epoch(engine)
    epoch_clause = " AND trading_epoch_id=:epoch_id" if epoch_id else ""
    epoch_params = {"epoch_id": epoch_id} if epoch_id else {}
    queries = [
        "SELECT COUNT(*) AS n FROM us_fills WHERE trade_date = :td" + epoch_clause,
    ]
    for sql in queries:
        try:
            rows = _read_autocommit(engine, sql, {"td": trade_date, **epoch_params})
            if rows:
                return int(rows[0].get("n") or 0)
        except Exception as exc:
            logger.debug("[US_FILLS][LOAD][FALLBACK] sql=%s err=%s", sql, exc)
    return int(os.getenv("US_DAILY_FILL_API_COUNT", "0") or 0) if os.getenv("PYTEST_CURRENT_TEST") else 0


def load_us_fills_breakdown(trade_date: str) -> dict:
    """Count unique fills by broker/synthetic source and side."""
    from trader.us.db.repos import _get_engine_or_none
    result = {
        "fills_count": 0,
        "real_broker_buys": 0,
        "real_broker_sells": 0,
        "synthetic_reconcile_buys": 0,
        "synthetic_reconcile_sells": 0,
        "kis_actual_fill_execution_count": 0,
        "kis_actual_fill_order_count": 0,
        "balance_synthetic_confirmation_count": 0,
        "legacy_synthetic_fill_count": 0,
        "accounting_confirmed_order_count": 0,
        "physical_fill_row_count": 0,
        "accounting_active_fill_count": 0,
        "real_broker_buy_notional": 0.0,
        "real_broker_sell_notional": 0.0,
        "superseded_synthetic_row_count": 0,
        "native_fill_notional_status": "UNVERIFIED",
    }
    engine = _get_engine_or_none()
    if engine is None:
        result["fills_count"] = load_us_fills_count(trade_date)
        return result
    try:
        from trader.us.db.repos import _active_us_epoch
        epoch_id = _active_us_epoch(engine)
        epoch_clause = " AND trading_epoch_id=:epoch_id" if epoch_id else ""
        epoch_params = {"epoch_id": epoch_id} if epoch_id else {}
        rows = _read_autocommit(
            engine,
            """
            SELECT side, symbol, order_no, client_order_key, fill_idempotency_key,
              account_id, trading_epoch_id, trade_date,
              qty, price_usd, COALESCE(meta->>'fill_evidence_type','') AS evidence_type,
              COALESCE((meta->>'is_synthetic')::boolean,(meta->>'synthetic')::boolean,
                       (meta->>'synthetic_fill')::boolean,false) AS is_synthetic,
              COALESCE((meta->>'accounting_active')::boolean,true) AS accounting_active,
              COALESCE(meta->>'fill_source', meta->>'source', '') AS fill_source
            FROM us_fills
            WHERE trade_date = :td
            """ + epoch_clause,
            {"td": trade_date, **epoch_params},
        )
        unique_rows = {}
        native_rows = []
        native_identity_conflict = False
        for row in rows:
            # Physical rows are a storage diagnostic, not an accounting count:
            # retain every persisted/grouped row even when execution identity
            # deduplication below collapses it for fills_count.
            result["physical_fill_row_count"] += int(row.get("n") or 1)
            evidence = str(row.get("evidence_type") or "")
            is_synthetic = (bool(row.get("is_synthetic")) or evidence in {"BALANCE_DELTA_SYNTHETIC", "LEGACY_SYNTHETIC"})
            identity = str(row.get("fill_idempotency_key") or "").strip()
            if not identity:
                # Synthetic balance evidence and an actual KIS execution can
                # legitimately share one broker order number.  They are
                # different evidence rows; only repeated evidence of the same
                # class is a duplicate.
                identity = "|".join(str(row.get(k) or "").strip().upper() for k in ("order_no", "client_order_key", "symbol", "side"))
                identity += "|SYNTHETIC" if is_synthetic else "|ACTUAL"
            if not is_synthetic and row.get("accounting_active") is not False:
                native_rows.append(row)
            previous = unique_rows.get(identity)
            if previous is not None:
                # Identical repeated native evidence is one execution. If a
                # key collides with different economics/scope/class, do not
                # newly certify the notional even though legacy counts stay
                # compatible.
                compare_keys = ("side", "symbol", "order_no", "client_order_key",
                                "account_id", "trading_epoch_id", "trade_date",
                                "qty", "price_usd", "evidence_type",
                                "is_synthetic", "accounting_active")
                if any(previous.get(k) != row.get(k) for k in compare_keys):
                    native_identity_conflict = True
            unique_rows.setdefault(identity, row)
        for row in unique_rows.values():
            side = str(row.get("side") or "").upper()
            source = str(row.get("fill_source") or "").lower()
            n = int(row.get("n") or 1)
            evidence = str(row.get("evidence_type") or "")
            is_synthetic = (bool(row.get("is_synthetic")) or evidence in {"BALANCE_DELTA_SYNTHETIC", "LEGACY_SYNTHETIC"})
            accounting_active = row.get("accounting_active") is not False
            if not accounting_active:
                if is_synthetic:
                    result["superseded_synthetic_row_count"] += n
                continue
            result["fills_count"] += n
            result["accounting_active_fill_count"] += n
            if not is_synthetic:
                result["kis_actual_fill_execution_count"] += n
            elif evidence == "BALANCE_DELTA_SYNTHETIC":
                result["balance_synthetic_confirmation_count"] += n
            else:
                result["legacy_synthetic_fill_count"] += n
            if side == "BUY":
                result["synthetic_reconcile_buys" if is_synthetic else "real_broker_buys"] += n
                if not is_synthetic:
                    result["real_broker_buy_notional"] += float(row.get("qty") or 0) * float(row.get("price_usd") or 0)
            elif side == "SELL":
                result["synthetic_reconcile_sells" if is_synthetic else "real_broker_sells"] += n
                if not is_synthetic:
                    result["real_broker_sell_notional"] += float(row.get("qty") or 0) * float(row.get("price_usd") or 0)
        actual_orders = set()
        synthetic_orders = set()
        for row in unique_rows.values():
            evidence = str(row.get("evidence_type") or "")
            accounting_active = row.get("accounting_active") is not False
            is_synthetic = (bool(row.get("is_synthetic")) or evidence in {"BALANCE_DELTA_SYNTHETIC", "LEGACY_SYNTHETIC"})
            from trader.us.utils.order_no import normalize_us_order_no
            order_no = normalize_us_order_no(row.get("order_no"))
            if not order_no or not accounting_active:
                continue
            (synthetic_orders if is_synthetic else actual_orders).add(order_no)
        synthetic_orders -= actual_orders
        from trader.us.execution.report_scope import population_scope
        result["broker_fill_identity_scope"] = population_scope([
            row for row in unique_rows.values()
            if row.get("accounting_active") is not False and not row.get("is_synthetic")
            and str(row.get("evidence_type") or "") not in {"BALANCE_DELTA_SYNTHETIC", "LEGACY_SYNTHETIC"}
        ], trade_date)
        result["kis_actual_fill_order_count"] = len(actual_orders)
        result["accounting_confirmed_order_count"] = len(actual_orders | synthetic_orders)
        # Certify the same population, not a second query or journal count.
        # A known active-epoch empty read proves zero native fills; unavailable
        # scope, missing execution identity, or malformed economics do not.
        import math
        import hashlib
        from trader.account_state import get_account_key, resolve_env_name
        from trader.us.utils.order_no import normalize_us_order_no
        try:
            # The same account fingerprint used by repos._us_execution_claim_scope;
            # active epoch was already resolved above, do not re-query it.
            account_key = str(get_account_key(env=resolve_env_name()) or "").strip()
            expected_account = hashlib.sha256(account_key.encode("utf-8")).hexdigest() if account_key else None
        except Exception:
            expected_account = None
        native_scope = population_scope(native_rows, trade_date)
        cumulative_types = {"KIS_ORDER_CUMULATIVE_ACTUAL", "KIS_ORDER_DETAIL_ACTUAL"}
        execution_types = {"KIS_EXECUTION_ACTUAL", "KIS_ACTUAL"}
        native_economics_ok = all(
            bool(str(row.get("fill_idempotency_key") or "").strip())
            and bool(normalize_us_order_no(row.get("order_no")))
            and bool(str(row.get("client_order_key") or "").strip())
            and row.get("evidence_type") in cumulative_types | execution_types
            and str(row.get("side") or "").upper() in {"BUY", "SELL"}
            and str(row.get("trading_epoch_id") or "") == str(epoch_id)
            and str(row.get("account_id") or "") == expected_account
            and math.isfinite(float(row.get("qty") or 0)) and float(row.get("qty") or 0) > 0
            and float(row.get("qty") or 0).is_integer()
            and math.isfinite(float(row.get("price_usd") or 0)) and float(row.get("price_usd") or 0) > 0
            for row in native_rows
        )
        # Never certify overlapping cumulative and execution populations
        # for one broker order, or multiple different cumulative identities.
        # Legacy storage counters are left untouched for investigation.
        order_modes = {}
        for row in native_rows:
            mode = "CUMULATIVE" if row.get("evidence_type") in cumulative_types else "EXECUTION"
            key = normalize_us_order_no(row.get("order_no"))
            identities = order_modes.setdefault(key, {"CUMULATIVE": set(), "EXECUTION": set()})
            identities[mode].add(str(row.get("fill_idempotency_key") or ""))
        overlaps = any((m["CUMULATIVE"] and m["EXECUTION"]) or len(m["CUMULATIVE"]) > 1
                       for m in order_modes.values())
        finite_totals = all(math.isfinite(result[key]) for key in
                            ("real_broker_buy_notional", "real_broker_sell_notional"))
        if (epoch_id and expected_account and not native_identity_conflict and native_economics_ok
                and not overlaps and finite_totals
                and (not native_rows or native_scope.get("verified") is True)):
            result["native_fill_notional_status"] = "VERIFIED" if native_rows else "VERIFIED_EMPTY"
    except Exception as exc:
        logger.debug("[US_FILLS][BREAKDOWN][FALLBACK] err=%s", exc)
        result["fills_count"] = load_us_fills_count(trade_date)
    return result


def load_balance_confirmed_count(trade_date: str) -> int:
    """Count balance-confirmed orders/positions from persisted reconciliation state."""
    from trader.us.db.repos import _get_engine_or_none
    engine = _get_engine_or_none()
    if engine is None:
        return 0
    from trader.us.db.repos import _active_us_epoch
    epoch_id = _active_us_epoch(engine)
    epoch_clause = " AND trading_epoch_id=:epoch_id" if epoch_id else ""
    epoch_params = {"epoch_id": epoch_id} if epoch_id else {}
    queries = [
        "SELECT COUNT(*) AS n FROM us_orders WHERE trade_date = :td AND UPPER(COALESCE(state, status, '')) = 'BALANCE_CONFIRMED'" + epoch_clause,
        "SELECT COUNT(*) AS n FROM us_positions WHERE as_of = :td AND COALESCE(qty, quantity, 0) > 0" + epoch_clause,
    ]
    for sql in queries:
        try:
            rows = _read_autocommit(engine, sql, {"td": trade_date, **epoch_params})
            if rows and int(rows[0].get("n") or 0) > 0:
                return int(rows[0].get("n") or 0)
        except Exception as exc:
            logger.debug("[US_BALANCE_CONFIRMED][LOAD][FALLBACK] sql=%s err=%s", sql, exc)
    return int(os.getenv("US_DAILY_BALANCE_CONFIRMED_COUNT", "0") or 0) if os.getenv("PYTEST_CURRENT_TEST") else 0


class _ScopedAckCount(int):
    def __new__(cls, value: int, *, scope: str, source_path: str):
        obj = int.__new__(cls, int(value or 0))
        obj.scope = str(scope or "unknown")
        obj.source_path = str(source_path or "")
        return obj


def load_schedule_health_fallback(trade_date: str, session: str | None = None) -> dict:
    path = os.path.abspath(f"reports/us_schedule_health/{trade_date}.json")
    if not os.path.exists(path):
        return {}
    try:
        with open(path, encoding="utf-8") as f:
            payload = json.load(f)
        candidates: list[tuple[dict | None, str, str]] = []
        if session:
            candidates.extend([
                (payload.get(session), "session", f"top.{session}"),
                ((payload.get("sessions") or {}).get(session), "session", f"sessions.{session}"),
                ((payload.get("session_aggregate") or {}).get(session), "session", f"session_aggregate.{session}"),
            ])
        candidates.extend([
            (payload.get("aggregate"), "daily", "aggregate"),
            (payload.get("totals"), "daily", "totals"),
            (payload, "daily", "root"),
        ])
        for row, scope, source_key in candidates:
            if isinstance(row, dict) and any(k in row for k in ("orders_ack", "fills_count", "buy_notional_routed", "sell_notional_routed")):
                return {
                    "orders_ack": int(row.get("orders_ack") or row.get("ack") or 0),
                    "fills_count": int(row.get("fills_count") or row.get("fills") or 0),
                    "buy_notional_routed": float(row.get("buy_notional_routed") or 0.0),
                    "sell_notional_routed": float(row.get("sell_notional_routed") or 0.0),
                    "total_order_notional_routed": float(row.get("total_order_notional_routed") or (float(row.get("buy_notional_routed") or 0.0) + float(row.get("sell_notional_routed") or 0.0))),
                    "market_regime": row.get("market_regime"),
                    "capital_scale": row.get("capital_scale"),
                    "sector_cap_enforced": row.get("sector_cap_enforced"),
                    "blocked_entry_reason_counts": row.get("blocked_entry_reason_counts") or {},
                    "trade_block_reason": row.get("trade_block_reason"),
                    "_scope": scope,
                    "_source_path": path,
                    "_source_key": source_key,
                }
    except Exception as exc:
        logger.warning("[US_DAILY_REPORT][SCHEDULE_HEALTH_FALLBACK][WARN] path=%s err=%s", path, exc)
    return {}


def load_router_summary_ack_count(trade_date: str, session: str | None = None) -> int:
    """Read router ACK count and retain the scope of the artifact actually loaded."""
    candidates: list[tuple[str, str]] = []
    if session:
        candidates.append((f"runtime/us/order_router_summary/{trade_date}/{session}.json", "session"))
    else:
        candidates.append((f"runtime/us/order_router_summary/{trade_date}/all.json", "daily"))
    candidates.extend([
        (f"runtime/us/order_router_summary/{trade_date}/latest.json", "daily"),
        ("runtime/us/order_router_summary/latest.json", "daily"),
        ("runtime/us_order_router_summary.json", "daily"),
    ])
    for raw, default_scope in candidates:
        path = os.path.abspath(raw)
        if not os.path.exists(path):
            continue
        try:
            with open(path, encoding="utf-8") as f:
                payload = json.load(f)
            explicit_scope = str(payload.get("scope") or "").strip().lower()
            scope = explicit_scope if explicit_scope in {"session", "daily"} else default_scope
            if scope == "daily" and session:
                payload_session = str(payload.get("session") or "").strip().lower()
                if payload_session and payload_session == str(session).strip().lower():
                    scope = "session"
            return _ScopedAckCount(
                int(payload.get("orders_ack") or payload.get("ack") or payload.get("acked") or 0),
                scope=scope,
                source_path=path,
            )
        except Exception as exc:
            logger.warning("[US_DAILY_REPORT][WARN] router summary load failed path=%s err=%s", path, exc)
    fallback = int(os.getenv("US_DAILY_ROUTER_ACK_COUNT", "0") or 0) if os.getenv("PYTEST_CURRENT_TEST") else 0
    return _ScopedAckCount(fallback, scope="unknown", source_path="env_or_none")


def main() -> None:
    from trader.us.utils.logging_utils import setup_us_logging
    setup_us_logging()
    parser = argparse.ArgumentParser(description="US Daily Report Runner")
    parser.add_argument("--env", default="practice", help="Environment (practice|real)")
    parser.add_argument("--session", default=None, help="Session (am|afternoon|close)")
    parser.add_argument("--trade-date", default=None, help="Trade date YYYY-MM-DD (auto if not specified)")
    parser.add_argument("--offline", action="store_true", help="Offline mode (skip DB)")
    args = parser.parse_args()
    
    result = run_daily_report(
        env=args.env,
        session=args.session,
        trade_date=args.trade_date,
        offline=args.offline,
    )
    
    if result["status"] == "ERROR":
        sys.exit(1)


if __name__ == "__main__":
    main()

