#!/usr/bin/env python3
"""Read-only KR P0 trading latency acceptance audit.

Consumes existing WSL logs; does not place orders or write to a database.
NEVER treats per-stage coverage or KR_EVENT_TO_ORDER's unverified attribution
as a verified event-to-order SLA. Strict mode fails closed on sparse evidence.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import date, datetime, timedelta
import json
from math import ceil, isfinite
from statistics import mean
from pathlib import Path
import re


TICK_RE = re.compile(
    r"\[KR_LATENCY\]\[TICK_END\].*?"
    r"total_elapsed_s=([0-9]+(?:\.[0-9]+)?).*?"
    r"result_status=([^\s]+).*?sha=([0-9a-f]{40})"
)
DAY_RE = re.compile(r"(?<!\d)(20\d\d-\d\d-\d\d)(?!\d)")
TRACE_MARKER = "[KR_CRITICAL_PATH][RUN] "
FULL_TICK_TRACE_MARKER = "[KR_CRITICAL_PATH][TICK] "
TICK_ID_RE = re.compile(
    r"\[KR_LATENCY\]\[TICK_END\].*?kind=([^\s]+).*?"
    r"index=(\d+).*?tick_run_id=([^\s]+)"
)


def _p(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    items = sorted(values)
    return round(items[max(0, ceil(fraction * len(items)) - 1)], 3)


# The real KR runner emits TICK_END without a date prefix. Bind the
# date only to exactly one same-kind, KST CALL_RUN_ONCE in that interval.
LOG_BOUNDARY = "[KR_AUDIT_LOG_BOUNDARY]"
CALL_RE = re.compile(
    r"\[PB1\]\[TICK\]\[CALL_RUN_ONCE\] kind=(\S+) now=(\S+) session_end=(\S+)"
)
NORMAL_STATUSES = {"OK", "OK_NO_TRADE", "OK_TRADE"}
DIAGNOSTIC_STAGES = (
    "engine_run", "post_capital.exit_pass", "entry.buyable_gate",
    "pre_reconcile_call", "entry.candidate_scoped_compute",
)


def _call_day(match):
    kind, start, end = match.groups()
    try:
        a, b = datetime.fromisoformat(start), datetime.fromisoformat(end)
        if (a.utcoffset() == b.utcoffset() == timedelta(hours=9)
                and a.date() == b.date() and a <= b):
            return kind, a.date().isoformat()
    except ValueError:
        pass
    return None


def _diagnostic_stats(values):
    return {
        "observed_count": len(values),
        "mean_sec": round(mean(values), 3) if values else None,
        "p50_sec": _p(values, 0.5),
        "p95_sec": _p(values, 0.95),
        "max_sec": round(max(values), 3) if values else None,
    }


def _stage_seconds(trace, stage):
    # Union repeated exact stage spans inside this trace. Never sum a
    # parent with its child, nor assume an absent stage took zero time.
    intervals = []
    for span in trace.get("spans", []):
        if not isinstance(span, dict) or span.get("stage") != stage:
            continue
        try:
            offset, duration = float(span["offset_ms"]), float(span["duration_ms"])
            window = float(trace["observed_window_ms"])
            if (not all(isfinite(x) for x in (offset, duration, window))
                    or offset < -0.01 or duration < 0 or offset + duration > window + 0.01):
                return None
        except (KeyError, TypeError, ValueError, OverflowError):
            return None
        intervals.append((offset, offset + duration))
    if not intervals:
        return None
    total, end = 0.0, -1.0
    for a, b in sorted(intervals):
        total += max(0., b - max(a, end))
        end = max(end, b)
    return total / 1000.0


def _normal_diagnostics(unique_tick_ids, trace_by_id, duplicate_ids):
    normal = {k: (seconds, status) for k, (seconds, status) in unique_tick_ids.items()
              if status in NORMAL_STATUSES and k not in duplicate_ids}
    matched = []
    for identity, (seconds, status) in normal.items():
        trace = trace_by_id.get(identity)
        if trace is None:
            continue
        try:
            window = float(trace["observed_window_ms"]) / 1000.0
            if (not isfinite(window) or window < 0
                    or abs(window - seconds) > max(.25, seconds * .05)
                    or str((trace.get("context") or {}).get("result_status")) != status
                    or int(trace.get("overflow") or 0) or int(trace.get("invalid") or 0)
                    or not isinstance(trace.get("spans"), list)):
                continue
        except (KeyError, ValueError, TypeError, OverflowError):
            continue
        matched.append(trace)
    result = {
        "unique_normal_ticks": len(normal),
        "matched_normal_traces": len(matched),
        "full_tick": _diagnostic_stats([s for s, _ in normal.values()]),
        "stages": {},
    }
    for stage in DIAGNOSTIC_STAGES:
        values = [v for t in matched if (v := _stage_seconds(t, stage)) is not None]
        result["stages"][stage] = {
            **_diagnostic_stats(values), "unobserved_ticks": len(normal) - len(values)
        }
    return result


def analyze_log(text: str, *, sha: str, min_ticks: int = 60,
                min_days: int = 2) -> dict:
    """Full tick outcomes include failures; stages are reported separately."""
    elapsed: list[float] = []
    dates: Counter[str] = Counter()
    statuses: Counter[str] = Counter()
    traces: list[dict] = []
    tick_traces: list[dict] = []
    unique_tick_ids: dict[tuple[str, str, str], tuple[float, str]] = {}
    distinct_per_day: Counter[str] = Counter()
    duplicate_tick_rows = 0
    rejected_shas = 0
    malformed = 0
    pending_calls = []
    duplicate_ids = set()
    undated_ticks = 0
    inferred_exact_call_days = 0
    for line in text.splitlines():
        if line == LOG_BOUNDARY:
            pending_calls = []
            continue
        call = CALL_RE.search(line)
        if call is not None:
            if len(pending_calls) < 2:
                pending_calls.append(_call_day(call))
        match = TICK_RE.search(line)
        if match:
            call_day = pending_calls[0] if len(pending_calls) == 1 else None
            pending_calls = []  # consume even for a different SHA
            seconds, result_status, actual_sha = match.groups()
            if actual_sha != sha:
                rejected_shas += 1
                continue
            seconds = float(seconds)
            if not isfinite(seconds) or seconds < 0:
                malformed += 1
                continue
            elapsed.append(seconds)
            statuses[result_status] += 1
            explicit_day = DAY_RE.search(line[:match.start()])
            tick_meta = TICK_ID_RE.search(line)
            day = None
            if explicit_day:
                try:
                    day = date.fromisoformat(explicit_day.group(1)).isoformat()
                except ValueError:
                    malformed += 1
            if tick_meta:
                kind, index, run_id = tick_meta.groups()
                identity = (run_id, index, kind)
                if identity in unique_tick_ids:
                    duplicate_tick_rows += 1
                    duplicate_ids.add(identity)
                else:
                    unique_tick_ids[identity] = (seconds, result_status)
                    if call_day and call_day[0] == kind:
                        if day is None:
                            day = call_day[1]
                            inferred_exact_call_days += 1
                        elif day != call_day[1]:
                            day = None
                            malformed += 1
                    if day is not None:
                        distinct_per_day[day] += 1
                    else:
                        undated_ticks += 1
            if day is not None:
                dates[day] += 1
        if TRACE_MARKER in line:
            try:
                trace = json.loads(line.split(TRACE_MARKER, 1)[1])
                if isinstance(trace, dict):
                    traces.append(trace)
            except (ValueError, TypeError):
                malformed += 1
        if FULL_TICK_TRACE_MARKER in line:
            try:
                trace = json.loads(line.split(FULL_TICK_TRACE_MARKER, 1)[1])
                if (isinstance(trace, dict)
                        and trace.get("scope") == "serial_tick_through_run_once"):
                    context = trace.get("context") or {}
                    if context.get("checkout_sha") == sha:
                        tick_traces.append(trace)
                    else:
                        rejected_shas += 1
            except (ValueError, TypeError, AttributeError):
                malformed += 1
    # A run_once trace does NOT cover scheduler setup, finalizers, polling
    # or the entire session, so 95% stage attribution is not yet proven.
    root = [t for t in traces if t.get("scope") == "run_once_entry_to_engine_exit"]
    roots_covered = [float(t["coverage_pct"]) for t in root
                     if isinstance(t.get("coverage_pct"), (int, float))]
    tick_coverages = [
        float(t["coverage_pct"]) for t in tick_traces
        if isinstance(t.get("coverage_pct"), (int, float))
    ]
    # A coverage claim must be joined one-to-one to the exact running tick
    # identity, SHA, and final status. A duplicated log, missing trace or
    # broad engine-run container must never manufacture a 95% PASS.
    trace_by_id = {}
    duplicate_traces = 0
    for trace in tick_traces:
        ctx = trace.get("context") or {}
        identity = (
            str(trace.get("run_id") or ""),
            str(ctx.get("tick_index") or ""),
            str(ctx.get("session_kind") or ""),
        )
        if identity in trace_by_id:
            duplicate_traces += 1
            duplicate_ids.add(identity)
        else:
            trace_by_id[identity] = trace
    matched_full_trace_ids = set()
    for identity, (seconds, status) in unique_tick_ids.items():
        trace = trace_by_id.get(identity)
        if not trace:
            continue
        ctx = trace.get("context") or {}
        try:
            window = float(trace.get("observed_window_ms"))
            covered = float(trace.get("covered_ms"))
            unknown = float(trace.get("unattributed_ms"))
            pct = float(trace.get("coverage_pct"))
            complete = (
                all(isfinite(x) and x >= 0 for x in (window, covered, unknown, pct))
                and abs(window / 1000.0 - seconds) <= max(.25, seconds * .05)
                and abs((covered + unknown) - window) <= max(1., window * .001)
                and pct >= 95.0
                and int(trace.get("overflow") or 0) == 0
                and int(trace.get("invalid") or 0) == 0
                and str(ctx.get("result_status")) == status
                and len(trace.get("spans") or []) > 0
            )
        except (TypeError, ValueError, OverflowError):
            complete = False
        if complete:
            matched_full_trace_ids.add(identity)
    full_trace_proof = (
        bool(unique_tick_ids) and not duplicate_tick_rows
        and not duplicate_traces
        and len(matched_full_trace_ids) == len(unique_tick_ids)
        and len(tick_traces) == len(unique_tick_ids)
    )
    stats = {
        "sha": sha, "tick_count": len(elapsed),
        "known_days": dict(sorted(dates.items())),
        "unique_tick_count": len(unique_tick_ids),
        "unique_ticks_by_day": dict(sorted(distinct_per_day.items())),
        "duplicate_tick_rows": duplicate_tick_rows,
        "duplicate_traces": duplicate_traces,
        "undated_unique_ticks": undated_ticks,
        "call_bound_unique_ticks": inferred_exact_call_days,
        "normal_tick_diagnostics": _normal_diagnostics(
            unique_tick_ids, trace_by_id, duplicate_ids
        ),
        "normal_diagnostics_by_session_kind": {
            kind: _normal_diagnostics(
                {k: v for k, v in unique_tick_ids.items() if k[2] == kind},
                trace_by_id, duplicate_ids
            )
            for kind in sorted({k[2] for k in unique_tick_ids})
        },
        "matched_95pct_full_tick_traces": len(matched_full_trace_ids),
        "status_counts": dict(statuses),
        "tick_p50_sec": _p(elapsed, 0.50),
        "tick_p95_sec": _p(elapsed, 0.95),
        "tick_p99_sec": _p(elapsed, 0.99),
        "tick_max_sec": max(elapsed) if elapsed else None,
        "root_trace_count": len(root),
        "serial_tick_trace_count": len(tick_traces),
        "serial_tick_stage_coverage_p50_pct": _p(tick_coverages, 0.50),
        "serial_tick_stage_coverage_p95_pct": _p(tick_coverages, 0.95),
        "serial_tick_trace_overflows": sum(int(t.get("overflow") or 0) for t in tick_traces),
        "root_stage_coverage_p50_pct": _p(roots_covered, 0.50),
        "root_stage_coverage_p95_pct": _p(roots_covered, 0.95),
        "full_cycle_stage_attribution_proven": full_trace_proof,
        "event_to_order_latency_proven": False,
        "fill_atomic_commit_latency_proven": False,
        "rejected_other_sha": rejected_shas,
        "malformed_evidence": malformed,
    }
    errors: list[str] = []
    if len(unique_tick_ids) < min_ticks:
        errors.append("INSUFFICIENT_UNIQUE_TICK_SAMPLE")
    if duplicate_tick_rows:
        errors.append("DUPLICATE_TICK_ID_LOG_ROWS")
    if duplicate_traces:
        errors.append("DUPLICATE_FULL_TICK_TRACES")
    if undated_ticks:
        errors.append("UNDATED_UNIQUE_TICKS")
    if len(dates) < min_days:
        errors.append("INSUFFICIENT_DISTINCT_DAYS")
    if not distinct_per_day or min(distinct_per_day.values()) < min_ticks // max(1, min_days):
        errors.append("INSUFFICIENT_PER_DAY_UNIQUE_TICK_SAMPLE")
    if stats["tick_p95_sec"] is None or stats["tick_p95_sec"] > 60.0:
        errors.append("P95_TICK_TARGET_NOT_PROVEN")
    if not stats["full_cycle_stage_attribution_proven"]:
        errors.append("FULL_CYCLE_95_PERCENT_ATTRIBUTION_NOT_PROVEN")
    if not stats["event_to_order_latency_proven"]:
        errors.append("EVENT_TO_ORDER_SLA_NOT_PROVEN")
    if not stats["fill_atomic_commit_latency_proven"]:
        errors.append("ATOMIC_FILL_SLA_NOT_PROVEN")
    stats["operational_acceptance"] = "NOT_PROVEN" if errors else "PASS"
    stats["missing_gates"] = errors
    return stats


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("logs", nargs="+", type=Path)
    parser.add_argument("--sha", required=True,
                        help="exact 40-character running checkout SHA")
    parser.add_argument("--min-ticks", type=int, default=60)
    parser.add_argument("--min-days", type=int, default=2)
    parser.add_argument("--strict", action="store_true")
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9a-f]{40}", args.sha):
        parser.error("--sha must be the exact 40-digit lowercase commit SHA")
    content = ("\n" + LOG_BOUNDARY + "\n").join(path.read_text(encoding="utf-8", errors="replace")
                        for path in args.logs)
    result = analyze_log(content, sha=args.sha,
                         min_ticks=args.min_ticks, min_days=args.min_days)
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 2 if args.strict and result["operational_acceptance"] != "PASS" else 0


if __name__ == "__main__":
    raise SystemExit(main())
