"""Bounded memo for Stage4's repeat KIS cumulative-fill persistence.

Only a *successful* DB save of identical broker evidence may be reused.
Every worker restart or change in broker evidence forces a new write; a
periodic refresh protects against out-of-band DB changes. This memo never
caches the broker HTTP response and never acts as ACK/claim proof.
"""
from __future__ import annotations

import hashlib
from datetime import datetime
import json
import math
import time
from typing import Any, Callable


_VOLATILE = frozenset({"observed_at", "save_status"})


def _stable_value(value: Any, *, raw: bool = False) -> Any:
    if isinstance(value, dict):
        # The broker's raw payload is not a local timing record. Keep all
        # its fields even if a broker uses a name such as observed_at.
        return {str(k): _stable_value(v, raw=raw or str(k) == "raw")
                for k, v in sorted(value.items())
                if raw or str(k) not in _VOLATILE}
    if isinstance(value, (list, tuple)):
        return [_stable_value(v, raw=raw) for v in value]
    if isinstance(value, float) and not math.isfinite(value):
        # Never silently coerce non-finite evidence into apparently valid data.
        return {"nonfinite_float": str(value)}
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return str(value)


def _stable_fill(row: dict) -> Any:
    """Exclude exact local receive-clock duplicates from the native producer.

    get_fills_today stamps a single local observation into three top-level
    and three meta fields on EVERY successful broker GET. Those clocks are
    vital for latency telemetry, but not evidence of a changed broker fill.
    Require the exact known cumulative source and agreement of all clocks;
    unknown/contradictory fields are never broadly suppressed. Do not mutate
    original rows or drop any native order/execution time or raw payload.
    """
    if not isinstance(row, dict):
        return _stable_value(row)
    meta = row.get("meta")
    observed = row.get("observed_at")
    if (row.get("fill_evidence_type") == "KIS_ORDER_CUMULATIVE_ACTUAL"
            and isinstance(row.get("raw"), dict) and isinstance(meta, dict)
            and meta.get("source_endpoint") == "KIS_INQUIRE_CCNL"
            and meta.get("fill_evidence_type") == "KIS_ORDER_CUMULATIVE_ACTUAL"
            and row.get("broker_execution_time_status") == "UNKNOWN_KIS_ORDER_CUMULATIVE"
            and meta.get("broker_execution_time_status") == "UNKNOWN_KIS_ORDER_CUMULATIVE"
            and row.get("broker_executed_at") is None and meta.get("broker_executed_at") is None
            and isinstance(observed, str) and observed
            and all(record.get(key) == observed for record in (row, meta)
                    for key in ("observed_at", "broker_observed_at", "execution_received_at"))):
        try:
            clock = datetime.fromisoformat(observed.replace("Z", "+00:00"))
            if clock.tzinfo is not None and clock.utcoffset() is not None:
                local_fields = {"broker_observed_at", "execution_received_at"}
                stable = {k:v for k,v in row.items() if k not in local_fields}
                stable["meta"] = {k:v for k,v in meta.items() if k not in local_fields}
                return _stable_value(stable)
        except (ValueError, TypeError, OverflowError):
            pass
    return _stable_value(row)


def fills_digest(fills: list[dict]) -> str:
    """Digest the *multiset* of KIS cumulative rows, not their HTTP order.

    Broker query ordering is not immutable execution evidence. A reordered
    response with exactly the same rows must not trigger another expensive
    DB write. Keep duplicates (and all stable field values): a changed
    cumulative quantity, price, identity or added/removed row must invalidate
    the memo. Do not treat this digest as proof of a successful persistence.
    """
    canonical_rows = [
        json.dumps(_stable_fill(row), sort_keys=True, ensure_ascii=True,
                   separators=(",", ":"), allow_nan=False)
        for row in fills
    ]
    canonical_rows.sort()
    encoded = json.dumps(canonical_rows, separators=(",", ":"),
                         ensure_ascii=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class VerifiedFillPersistenceMemo:
    """Avoid repeated 10-20s identical writes, preserving fail-closed behavior."""

    def __init__(self, *, refresh_sec: float = 120.0,
                 clock: Callable[[], float] = time.monotonic) -> None:
        self.refresh_sec = max(1.0, float(refresh_sec))
        self.clock = clock
        self._digest: str | None = None
        self._saved_at: float | None = None
        self._owner: tuple | None = None
        self.terminal_witnesses: tuple = ()

    def bind_owner(self, owner: tuple) -> bool:
        """No memo or prior transaction proof crosses an account/generation."""
        changed = self._owner is not None and self._owner != owner
        if changed:
            self.invalidate()
        self._owner = owner
        return changed

    def matches_digest(self, digest: str) -> bool:
        return self._digest is not None and self._digest == digest

    def persist_reason(self, fills: list[dict], digest: str) -> str:
        if not fills:
            return "EMPTY_SOURCE"
        if self._digest is None or self._saved_at is None:
            return "START_OR_INVALIDATED"
        if self._digest != digest:
            return "BROKER_EVIDENCE_CHANGED"
        if self.clock() - self._saved_at >= self.refresh_sec:
            return "TTL_REVALIDATION"
        return "BOUNDED_MEMO_HIT"

    def should_persist(self, fills: list[dict]) -> bool:
        # Empty evidence is never memoized: reconciliation must still inspect it.
        if not fills or self._digest is None or self._saved_at is None:
            return True
        if self.clock() - self._saved_at >= self.refresh_sec:
            return True
        return fills_digest(fills) != self._digest

    def mark_persisted_digest(self, digest: str, *, status: str) -> None:
        """Remember the *pre-save* broker snapshot only after confirmed DB success.

        save_fills_with_result enriches input dictionaries with local order keys,
        strategy metadata and status. Hashing that mutated list would compare
        unlike objects on the next KIS fetch, defeating the safe write memo.
        """
        if str(status).upper() != "OK":
            self.invalidate()
            return
        if not isinstance(digest, str) or len(digest) != 64:
            raise ValueError("US_STAGE4_PRE_SAVE_DIGEST_INVALID")
        self._digest = digest
        self._saved_at = self.clock()
        self.terminal_witnesses = ()

    def mark_persisted(self, fills: list[dict], *, status: str) -> None:
        # Compatibility for clients whose fills are not mutated by persistence.
        self.mark_persisted_digest(fills_digest(fills), status=status)

    def invalidate(self) -> None:
        self._digest = None
        self._saved_at = None
        self.terminal_witnesses = ()
