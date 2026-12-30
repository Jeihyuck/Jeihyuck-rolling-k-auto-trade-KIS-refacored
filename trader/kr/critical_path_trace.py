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
        self._window: tuple[float, float] | None = None
        self._scope = "run_once_entry_to_engine_exit"
        self.context: dict[str, Any] = {}

    def record(self, stage: str, started: float, finished: float,
               *, outcome: str = "DONE", lane: str = "KR",
               attributed: bool = True) -> bool:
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
            "attributed": bool(attributed),
        })
        return True

    def set_window(self, started: float, finished: float, *,
                   scope: str = "run_once_entry_to_engine_exit") -> bool:
        """Bind the measured runner boundary, exposing uninstrumented time.

        The root window is NOT a stage and must never increase coverage.
        """
        try:
            a, b = float(started), float(finished)
            if not isfinite(a) or not isfinite(b) or b < a:
                raise ValueError("invalid runner window")
        except (TypeError, ValueError, OverflowError):
            self._invalid += 1
            return False
        if scope not in {"run_once_entry_to_engine_exit", "serial_tick_through_run_once"}:
            self._invalid += 1
            return False
        self._window = (a, b)
        self._scope = scope
        return True

    def snapshot(self) -> dict[str, Any]:
        """Account for overlaps and unknown gaps without inventing attribution."""
        spans = sorted(self._spans, key=lambda s: (s["started"], s["finished"]))
        scope = (self._scope if self._window is not None else "observed_stages_only")
        if not spans and self._window is None:
            return {
                "run_id": self.run_id, "spans": [], "span_count": 0,
                "observed_window_ms": 0.0, "covered_ms": 0.0,
                "unattributed_ms": 0.0, "overlap_ms": 0.0,
                "coverage_pct": None, "overflow": self._overflow,
                "invalid": self._invalid, "scope": scope,
            }
        first = self._window[0] if self._window else spans[0]["started"]
        last = self._window[1] if self._window else max(
            x["finished"] for x in spans)
        # The root is not a stage. Only real measured stage windows contribute.
        clipped = [
            (max(first, item["started"]), min(last, item["finished"]))
            for item in spans if item["attributed"]
            and item["finished"] >= first and item["started"] <= last
        ]
        clipped = [(a, b) for a, b in clipped if b >= a]
        union_sec = 0.0
        if clipped:
            union_start, union_end = clipped[0]
            for start, end in clipped[1:]:
                if start <= union_end:
                    union_end = max(union_end, end)
                else:
                    union_sec += union_end - union_start
                    union_start, union_end = start, end
            union_sec += union_end - union_start
        window_ms = max(0.0, (last - first) * 1000.0)
        covered_ms = union_sec * 1000.0
        inclusive_ms = sum((b - a) * 1000.0 for a, b in clipped)
        output_spans = [
            {
                "stage": span["stage"], "lane": span["lane"],
                "offset_ms": round((span["started"] - first) * 1000.0, 3),
                "duration_ms": span["duration_ms"],
                "outcome": span["outcome"],
                "attributed": span["attributed"],
            }
            for span in spans
        ]
        return {
            "run_id": self.run_id, "context": dict(self.context),
            "spans": output_spans,
            "span_count": len(spans),
            "attributed_span_count": sum(1 for s in spans if s["attributed"]),
            "observed_window_ms": round(window_ms, 3),
            "covered_ms": round(covered_ms, 3),
            "unattributed_ms": round(max(0.0, window_ms - covered_ms), 3),
            "overlap_ms": round(max(0.0, inclusive_ms - covered_ms), 3),
            "coverage_pct": round(100.0 * covered_ms / window_ms, 2)
                if window_ms > 0 else None,
            "overflow": self._overflow, "invalid": self._invalid,
            "scope": scope,
        }

    def emit(self, logger, *, marker: str = "[KR_CRITICAL_PATH][RUN]") -> None:
        """Local log only. Never a remote metrics write or broker permit."""
        if marker not in {"[KR_CRITICAL_PATH][RUN]", "[KR_CRITICAL_PATH][TICK]"}:
            raise ValueError("UNSUPPORTED_TRACE_MARKER")
        logger.info(
            marker + " %s",
            json.dumps(self.snapshot(), ensure_ascii=False, separators=(",", ":")),
        )


def tick_deadline_evidence(*, origin: float, deadline: float, serial_started: float,
                           observed_end: float, watchdog_call_started: float | None,
                           watchdog_timeout_sec: int, run_row_started: float | None,
                           run_row_finished: float | None, last_stage: str,
                           failure_kind: str | None) -> dict[str, Any]:
    """Separate observed boundaries from configured budgets; last stage is not cause."""
    def delta_ms(start, end):
        if start is None or end is None or not isfinite(start) or not isfinite(end):
            return None
        return round((end - start) * 1000.0, 3)

    return {
        "shared_budget_ms": delta_ms(origin, deadline),
        "serial_start_offset_ms": delta_ms(origin, serial_started),
        "serial_elapsed_ms": delta_ms(serial_started, observed_end),
        "watchdog_call_offset_ms": delta_ms(origin, watchdog_call_started),
        "watchdog_configured_ms": watchdog_timeout_sec * 1000,
        "watchdog_call_elapsed_ms": delta_ms(watchdog_call_started, observed_end),
        "shared_deadline_remaining_ms": delta_ms(observed_end, deadline),
        "run_row_start_offset_ms": delta_ms(origin, run_row_started),
        "run_row_write_ms": delta_ms(run_row_started, run_row_finished),
        "run_row_finish_offset_ms": delta_ms(origin, run_row_finished),
        "last_stage": str(last_stage)[:96],
        "failure_kind": failure_kind,
        "last_stage_cause_proven": False,
    }
