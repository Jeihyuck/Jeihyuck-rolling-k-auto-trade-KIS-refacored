"""Native minute monitor-to-canonical-evaluation observation timing.

The monitor time is process-local monotonic and supplied by the SERIAL runner.
A valid PB1 PREP wake must be independently authenticated by the existing
native event-scoping validator before this observation may be reported.
No order eligibility, quote, risk or broker authorization is ever inferred.
"""
from __future__ import annotations

import json
from math import isfinite


def validated_monitor_observation_delay_ms(
    *, verified_event_scope: bool, raw_wake: str | None,
    evaluated_monotonic: float, max_age_sec: float = 180.0,
) -> float | None:
    if not verified_event_scope or not raw_wake:
        return None
    try:
        envelope = json.loads(raw_wake)
        if not isinstance(envelope, dict):
            return None
        if (envelope.get("source") != "LOCKED_MINUTE_MONITOR"
                or envelope.get("is_order_authorization") is not False):
            return None
        observed = envelope.get("monitor_captured_monotonic")
        if isinstance(observed, bool):
            return None
        origin = float(observed)
        now = float(evaluated_monotonic)
        age = now - origin
        if (not all(isfinite(v) for v in (origin, now, age))
                or origin <= 0.0 or age < 0 or age > max_age_sec):
            return None
        return round(age * 1000.0, 3)
    except (TypeError, ValueError, OverflowError, AttributeError):
        return None
