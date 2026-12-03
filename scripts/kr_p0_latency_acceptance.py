#!/usr/bin/env python3
"""Read-only KR P0 trading latency acceptance audit.

Consumes existing WSL logs; does not place orders or write to a database.
NEVER treats per-stage coverage or KR_EVENT_TO_ORDER's unverified attribution
as a verified event-to-order SLA. Strict mode fails closed on sparse evidence.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import date
import json
from math import ceil, isfinite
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


def _p(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    items = sorted(values)
    return round(items[max(0, ceil(fraction * len(items)) - 1)], 3)


def analyze_log(text: str, *, sha: str, min_ticks: int = 60,
                min_days: int = 2) -> dict:
    """Full tick outcomes include failures; stages are reported separately."""
    elapsed: list[float] = []
    dates: Counter[str] = Counter()
    statuses: Counter[str] = Counter()
    traces: list[dict] = []
    tick_traces: list[dict] = []
    rejected_shas = 0
    malformed = 0
    for line in text.splitlines():
        match = TICK_RE.search(line)
        if match:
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
            day = DAY_RE.search(line[:match.start()])
            if day:
                try:
                    date.fromisoformat(day.group(1))
                    dates[day.group(1)] += 1
                except ValueError:
                    malformed += 1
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
    stats = {
        "sha": sha, "tick_count": len(elapsed),
        "known_days": dict(sorted(dates.items())),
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
        "full_cycle_stage_attribution_proven": False,
        "event_to_order_latency_proven": False,
        "fill_atomic_commit_latency_proven": False,
        "rejected_other_sha": rejected_shas,
        "malformed_evidence": malformed,
    }
    errors: list[str] = []
    if len(elapsed) < min_ticks:
        errors.append("INSUFFICIENT_TICK_SAMPLE")
    if len(dates) < min_days:
        errors.append("INSUFFICIENT_DISTINCT_DAYS")
    if not dates or min(dates.values()) < min_ticks // max(1, min_days):
        errors.append("INSUFFICIENT_PER_DAY_TICK_SAMPLE")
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
    content = "\n".join(path.read_text(encoding="utf-8", errors="replace")
                        for path in args.logs)
    result = analyze_log(content, sha=args.sha,
                         min_ticks=args.min_ticks, min_days=args.min_days)
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 2 if args.strict and result["operational_acceptance"] != "PASS" else 0


if __name__ == "__main__":
    raise SystemExit(main())
