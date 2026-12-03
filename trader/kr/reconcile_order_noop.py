"""Read-only, strict original KIS order-row equality for no-write replay.

Unlike a status-only dedupe, this checks original identity, active epochs,
exact confirmed KIS economics, and every persisted UPDATE column. It is safe
only for a *previously FILLED* terminal order with durable fill evidence.
The caller must still do source/epoch/claim/settlement checks. A race after
the read cannot roll back a newer order: no DB mutation occurs on this path.
"""
from __future__ import annotations

import json
from datetime import datetime
from math import isfinite
from typing import Any, Mapping


def _object(value: Any) -> dict | None:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, ValueError):
            return None
    return value if isinstance(value, dict) else None


def _positive_amount(value: Any) -> bool:
    try:
        val = float(value)
        return isfinite(val) and val > 0
    except (ValueError, TypeError, OverflowError):
        return False


def _same_timestamp(a: Any, b: Any) -> bool:
    if a is None or b is None:
        return a is b
    if not isinstance(a, datetime) or not isinstance(b, datetime):
        return False
    return a.tzinfo is not None and b.tzinfo is not None and a == b


def same_proven_filled_order(
    *, persisted: Mapping[str, Any], incoming: Mapping[str, Any],
) -> bool:
    """True means only 'avoid an identical terminal UPDATE', never 'no reconcile'."""
    try:
        if (str(persisted.get("status") or "").upper() != "FILLED"
                or str(incoming.get("status") or "").upper() != "FILLED"):
            return False
        old_response = _object(persisted.get("response_json"))
        new_response = _object(incoming.get("response_json"))
        old_request = _object(persisted.get("request_json"))
        new_request = _object(incoming.get("request_json"))
        if (not old_response or not new_response
                or old_request is None or new_request is None
                or old_response != new_response or old_request != new_request):
            return False
        # An old terminal status alone is NOT evidence of exact physical
        # execution. Both sides must retain the actual KIS economics/IDs.
        for evidence in (old_response, new_response):
            if (not _positive_amount(evidence.get("confirmed_fill_qty"))
                    or not _positive_amount(evidence.get("confirmed_fill_notional"))
                    or not isinstance(evidence.get("applied_broker_fill_ids"), list)
                    or not evidence["applied_broker_fill_ids"]):
                return False
        for field in (
            "env", "strategy", "sid", "mode", "code", "side", "market",
            "qty", "limit_price", "ord_type", "stage", "client_order_key",
            "kis_odno", "broker_order_id", "trading_epoch_id",
            "portfolio_epoch_id", "position_cycle_id",
        ):
            a, b = persisted.get(field), incoming.get(field)
            if a is None or b is None or str(a) != str(b):
                return False
        if not all(_same_timestamp(persisted.get(key), incoming.get(key))
                   for key in ("submitted_at", "acked_at")):
            return False
        return True
    except (ValueError, TypeError, KeyError, OverflowError, AttributeError):
        return False
