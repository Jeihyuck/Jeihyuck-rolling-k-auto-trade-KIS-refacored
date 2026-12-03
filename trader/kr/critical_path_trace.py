"""Read-only monotonic stage evidence for KR P0 latency investigation.

This records *observed* spans, not an assertion that uninstrumented time is idle.
Stage timestamps are process-local monotonic seconds; never compare them across
processes. No database writes, market-data calls, order permissions or threads.
"""
from __future__ import annotations

import json
from math import isfinite
from typing import Any


class KRStageTrace:
    """Bounded in-memory timeline of observed critical-path intervals.

    The inclusive sum can exceed observed wall time when stages overlap.
    Coverage uses the union of intervals, not the sum, and only describes
    the first-to-last OBSERVED interval (not the complete trading tick).
    """

    def __init__(self, *, run_id: str, max_spans: int = 64):
        self.run_id = str(run_id or "UNKNOWN")
        self.max_spans = max(1, min(int(max_spans), 512))
        self._spans: list[dict[str, Any]] = []
        self._overflow = 0
        self._invalid = 0

    def record(self, stage: str, started: float, finished: float,
               *, outcome: str = "DONE", lane: str = "KR") -> bool:
        """Record a completed window; no reliance on exchange timestamps."""
        try:
            start, end = float(started), float(finished)
            if not stage or not isfinite(start) or not isfinite(end) or end < start:
                raise ValueError("invalid stage window")
        except (TypeError, ValueError, OverflowError):
            self._invalid += 1
            return False
        if len(self._spans) >= self.max_spans:
            self._overflow += 1
            return False
        self._spans.append({
            "stage": str(stage)[:96],
            "started": start,
            "finished": end,
            "duration_ms": round((end - start) * 1000.0, 3),
            "outcome": str(outcome)[:32],
            "lane": str(lane)[:32],
        })
        return True

    def snapshot(self) -> dict[str, Any]:
        """Account for overlaps and unknown gaps without inventing attribution."""
        spans = sorted(self._spans, key=lambda s: (s["started"], s["finished"]))
        if not spans:
            return {
                "run_id": self.run_id, "spans": [], "span_count": 0,
                "observed_window_ms": 0.0, "covered_ms": 0.0,
                "unattributed_ms": 0.0, "overlap_ms": 0.0,
                "coverage_pct": None, "overflow": self._overflow,
                "invalid": self._invalid, "scope": "observed_stages_only",
            }
        first = spans[0]["started"]
        last = max(x["finished"] for x in spans)
        union_start = spans[0]["started"]
        union_end = spans[0]["finished"]
        union_sec = 0.0
        for span in spans[1:]:
            if span["started"] <= union_end:
                union_end = max(union_end, span["finished"])
            else:
                union_sec += union_end - union_start
                union_start, union_end = span["started"], span["finished"]
        union_sec += union_end - union_start
        window_ms = max(0.0, (last - first) * 1000.0)
        covered_ms = union_sec * 1000.0
        inclusive_ms = sum(span["duration_ms"] for span in spans)
        output_spans = [
            {
                "stage": span["stage"], "lane": span["lane"],
                "offset_ms": round((span["started"] - first) * 1000.0, 3),
                "duration_ms": span["duration_ms"],
                "outcome": span["outcome"],
            }
            for span in spans
        ]
        return {
            "run_id": self.run_id, "spans": output_spans,
            "span_count": len(spans),
            "observed_window_ms": round(window_ms, 3),
            "covered_ms": round(covered_ms, 3),
            "unattributed_ms": round(max(0.0, window_ms - covered_ms), 3),
            "overlap_ms": round(max(0.0, inclusive_ms - covered_ms), 3),
            "coverage_pct": round(100.0 * covered_ms / window_ms, 2)
                if window_ms > 0 else None,
            "overflow": self._overflow, "invalid": self._invalid,
            "scope": "observed_stages_only",
        }

    def emit(self, logger) -> None:
        """One local log record per tick; never a remote metrics INSERT."""
        logger.info(
            "[KR_CRITICAL_PATH][RUN] %s",
            json.dumps(self.snapshot(), ensure_ascii=False, separators=(",", ":")),
        )
