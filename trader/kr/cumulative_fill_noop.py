"""Conservative KR KIS cumulative-fill *row-level* no-write predicate.

Pure verification only.  It is not an order/claim authorization and cannot
skip source-order reconciliation, full settlement, unknown ACKs, or owner
checks.  A correction, missing persisted field, or identity mismatch requires
the original atomic upsert; never infer idempotence from quantity alone.
"""
from __future__ import annotations

import json
from decimal import Decimal, InvalidOperation
from typing import Any, Mapping


def _json_object(value: Any) -> dict | None:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (ValueError, TypeError):
            return None
    return value if isinstance(value, dict) else None


def identical_native_cumulative_fill(
    *, existing: Mapping[str, Any], incoming: Mapping[str, Any],
    update_keys: tuple[str, ...],
    existing_broker_notional: Decimal | None,
    incoming_broker_notional: Decimal | None,
) -> bool:
    """Prove every touched persisted field already equals the new evidence.

    Requires an exact positive KIS order-cumulative notional at the same
    quantity; a floating point price*qty approximation cannot prove a no-op.
    """
    try:
        if (not existing.get("fill_id") or not existing.get("broker_fill_id")
                or not incoming.get("broker_fill_id")
                or not existing.get("order_id") or not incoming.get("order_id")
                or any(existing.get(k) != incoming.get(k)
                       for k in ("order_id", "code", "side", "broker_fill_id",
                                 "qty", "price", "trading_epoch_id",
                                 "portfolio_epoch_id", "position_cycle_id"))
                or int(incoming["qty"]) <= 0
                or existing_broker_notional is None
                or incoming_broker_notional is None):
            return False
        old_amount = Decimal(existing_broker_notional)
        new_amount = Decimal(incoming_broker_notional)
        if (not old_amount.is_finite() or old_amount <= 0
                or old_amount != new_amount):
            return False
        # The original UPSERT updates these columns, so every one must match.
        # Physical Supabase raw_json is TEXT; fill_meta_json is JSONB.
        for key in update_keys:
            if key == "market":
                # Caller supplies the actual intended market rather than the
                # SQLAlchemy CASE expression used for optional enrichment.
                if existing.get(key) != incoming.get(key):
                    return False
            elif key in {"raw_json", "fill_meta_json"}:
                old_json = _json_object(existing.get(key))
                new_json = _json_object(incoming.get(key))
                if old_json is None or new_json is None or old_json != new_json:
                    return False
            elif existing.get(key) != incoming.get(key):
                return False
        return True
    except (ValueError, TypeError, KeyError, InvalidOperation, ArithmeticError):
        return False
