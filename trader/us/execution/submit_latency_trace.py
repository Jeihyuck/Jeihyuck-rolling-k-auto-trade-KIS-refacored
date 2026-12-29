"""Process-local latency observations; no permission, broker or fill evidence.

Wall-clock observations and monotonic elapsed values have different roles.
The signed strategy evidence may refer to an evaluation snapshot's timestamp;
it is not the timestamp at which the strategy generated an actionable intent.
The caller binds only the exact accepted candidate key in the same tick.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
import math
import time
from typing import Any

logger = logging.getLogger(__name__)


def observe_stamp() -> tuple[float, str]:
    return time.monotonic(), datetime.now(timezone.utc).isoformat()


def remember_buy_ready(
    diagnostics: dict | None, *, intent: dict, candidate_ready,
    evidence_created, accepted_ready, evaluation_reference_at,
) -> None:
    """Transient evidence only, never insert into the durable intent/meta."""
    if diagnostics is None:
        return
    key = intent.get("client_order_key") or intent.get("order_key")
    symbol = str(intent.get("symbol") or "").strip().upper()
    if not key or not symbol:
        return
    samples = diagnostics.setdefault("_process_local_buy_ready_by_key", {})
    if not isinstance(samples, dict):
        return
    key = str(key)
    if key in samples:
        # Ambiguous same-key observations must not misattribute latency.
        samples[key] = None
    elif len(samples) < 128:
        samples[key] = {
            "symbol": symbol,
            "strategy_decision_ready": candidate_ready,
            "decision_evidence_created": evidence_created,
            "entry_candidate_accepted": accepted_ready,
            "evaluation_reference_at": evaluation_reference_at,
        }


_INTERVALS = (
    ("strategy_decision_ready", "route_started"),
    ("strategy_decision_ready", "broker_boundary"),
    ("strategy_decision_ready", "broker_ack_observed"),
    ("decision_evidence_created", "entry_candidate_accepted"),
    ("entry_candidate_accepted", "route_started"),
    ("route_started", "intent_persist_started"),
    ("intent_persist_started", "intent_persist_completed"),
    ("risk_gate_started", "risk_gate_passed"),
    ("risk_gate_passed", "claim_prepared"),
    ("claim_prepared", "submit_ready"),
    ("submit_ready", "pre_http_callback_started"),
    ("pre_http_callback_started", "claim_submitted"),
    ("claim_submitted", "broker_boundary"),
    ("submit_ready", "broker_boundary"),
    ("broker_boundary", "broker_call_returned"),
    ("broker_call_returned", "broker_ack_observed"),
    ("broker_ack_observed", "ack_db_saved"),
    ("ack_db_saved", "ack_journal_saved"),
)


def _valid_stamp(value: Any) -> bool:
    return (
        isinstance(value, (tuple, list)) and len(value) == 2
        and type(value[0]) in (float, int) and math.isfinite(value[0])
        and isinstance(value[1], str) and bool(value[1])
    )


class OrderRouteLatency:
    """In-process diagnostics: no serializable timestamp enters order authority."""
    def __init__(self):
        self.marks: dict[str, tuple[float, str]] = {}
        self.evaluation_reference_at: str | None = None
        self.boundary_source = "UNOBSERVED"
        self.mark("route_started")

    def mark(self, phase: str):
        value = observe_stamp()
        self.marks[phase] = value
        return value[0]

    def bind_buy(self, context, *, order_key, symbol):
        samples = getattr(context, "_buy_ready_by_order_key", None)
        record = samples.get(str(order_key)) if isinstance(samples, dict) and order_key else None
        if not isinstance(record, dict) or record.get("symbol") != str(symbol).strip().upper():
            return
        ready = record.get("strategy_decision_ready")
        created = record.get("decision_evidence_created")
        accepted = record.get("entry_candidate_accepted")
        route = self.marks["route_started"]
        if not (_valid_stamp(ready) and _valid_stamp(accepted) and ready[0] <= accepted[0] <= route[0]):
            return
        self.marks["strategy_decision_ready"] = tuple(ready)
        self.marks["entry_candidate_accepted"] = tuple(accepted)
        if _valid_stamp(created) and ready[0] <= created[0] <= accepted[0]:
            self.marks["decision_evidence_created"] = tuple(created)
        reference = record.get("evaluation_reference_at")
        self.evaluation_reference_at = reference if isinstance(reference, str) else None

    def payload(self):
        # Report observations as UTC and deltas as elapsed time. Never export
        # raw monotonic clock origins or invent durations for missing phases.
        intervals = {}
        for start, end in _INTERVALS:
            a, b = self.marks.get(start), self.marks.get(end)
            intervals[f"{start}_to_{end}_ms"] = (
                round((b[0] - a[0]) * 1000.0, 3)
                if _valid_stamp(a) and _valid_stamp(b) and a[0] <= b[0] else None
            )
        return {
            "evaluation_reference_at": self.evaluation_reference_at,
            "boundary_source": self.boundary_source,
            "observed_at_utc": {name: value[1] for name, value in self.marks.items()},
            "elapsed_ms": intervals,
        }

    def emit(self, *, symbol, side, attempt_id, outcome):
        # No DB, broker, key, account or response detail here. Logger failures
        # must not alter the order handling result.
        try:
            logger.info(
                "[US_ORDER][ROUTE_TIMING] symbol=%s side=%s attempt=%s outcome=%s evidence=%s",
                symbol, side, attempt_id, outcome,
                json.dumps(self.payload(), separators=(",", ":"), allow_nan=False),
            )
        except Exception:
            pass
