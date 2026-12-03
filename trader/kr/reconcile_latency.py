"""Read-only, bounded breakdown of KIS reconciliation apply time.

Never interprets a timing result as broker authority or healthy claims.
The row timer includes early-continue and unknown-source paths; its sum
describes serialized work, not an end-to-end fill settlement SLA.
"""
from __future__ import annotations

from math import ceil, isfinite
import time


def nearest_rank(samples: list[float], percentile: float) -> float | None:
    """Exact nearest-rank quantile; missing samples stay UNKNOWN."""
    if not samples or not 0 < percentile <= 1:
        return None
    values = sorted(x for x in samples if isfinite(x) and x >= 0)
    if not values:
        return None
    return round(values[max(0, ceil(percentile * len(values)) - 1)], 3)


class ReconcileLatency:
    def __init__(self, *, clock=None, max_samples: int = 512):
        self.clock = clock or time.monotonic
        self.max_samples = max(1, min(int(max_samples), 2048))
        self._row_started = None
        self.row_count = 0
        self.row_total_ms = 0.0
        self.row_max_ms = 0.0
        self._row_sample: list[float] = []
        self.source_lookup_count = 0
        self.source_lookup_total_ms = 0.0
        self.source_lookup_max_ms = 0.0
        self._source_sample: list[float] = []

    def new_row(self) -> None:
        """Close previous row, including paths that used 'continue'."""
        self.end_row()
        self._row_started = self.clock()

    def end_row(self) -> None:
        if self._row_started is None:
            return
        spent = max(0.0, (self.clock() - self._row_started) * 1000.0)
        self._row_started = None
        self.row_count += 1
        self.row_total_ms += spent
        self.row_max_ms = max(self.row_max_ms, spent)
        if len(self._row_sample) < self.max_samples:
            self._row_sample.append(spent)

    def source_lookup(self, started: float) -> None:
        spent = max(0.0, (self.clock() - started) * 1000.0)
        self.source_lookup_count += 1
        self.source_lookup_total_ms += spent
        self.source_lookup_max_ms = max(self.source_lookup_max_ms, spent)
        if len(self._source_sample) < self.max_samples:
            self._source_sample.append(spent)

    def snapshot(self) -> dict:
        self.end_row()
        return {
            "row_count": self.row_count,
            "row_sample_count": len(self._row_sample),
            "row_total_ms": round(self.row_total_ms, 3),
            "row_p50_ms": nearest_rank(self._row_sample, .50),
            "row_p95_ms": nearest_rank(self._row_sample, .95),
            "row_p99_ms": nearest_rank(self._row_sample, .99),
            "row_max_ms": round(self.row_max_ms, 3) if self.row_count else None,
            "source_lookup_count": self.source_lookup_count,
            "source_lookup_sample_count": len(self._source_sample),
            "source_lookup_total_ms": round(self.source_lookup_total_ms, 3),
            "source_lookup_p95_ms": nearest_rank(self._source_sample, .95),
            "source_lookup_max_ms": (
                round(self.source_lookup_max_ms, 3)
                if self.source_lookup_count else None
            ),
            "order_authorization": False,
        }
