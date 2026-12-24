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


def _same_timestamp(a: Any, b: Any, *, sqlite: bool = False) -> bool:
    if a is None or b is None:
        return a is b
    if not isinstance(a, datetime) or not isinstance(b, datetime):
        return False
    if sqlite:
        # SQLite DateTime storage drops offsets; compare the stored wall
        # timestamp only on this isolated dialect, never for PostgreSQL.
        return a.replace(tzinfo=None) == b.replace(tzinfo=None)
    return a.tzinfo is not None and b.tzinfo is not None and a == b


def same_proven_filled_order(
    *, persisted: Mapping[str, Any], incoming: Mapping[str, Any], sqlite: bool = False,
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
        if not all(_same_timestamp(persisted.get(key), incoming.get(key), sqlite=sqlite)
                   for key in ("submitted_at", "acked_at")):
            return False
        return True
    except (ValueError, TypeError, KeyError, OverflowError, AttributeError):
        return False


def same_native_terminal_order_update(
    *, persisted: Mapping[str, Any], incoming: Mapping[str, Any], sqlite: bool = False,
) -> bool:
    """Exact CCLD replay: compare the fields the UPDATE can actually change.

    Broker execution price/type aliases are not the original immutable order
    limit/type, and those two columns are never assigned by reconciliation.
    Only allow this projection for a fully attributed, completely executed
    order with matching original broker economics. No settlement/claim skip.
    """
    from decimal import Decimal, InvalidOperation
    try:
        evidence = _object(incoming.get("response_json"))
        request = _object(incoming.get("request_json"))
        previous = _object(request.get("_reconcile_observation")) if request else None
        row = _object(previous.get("kis_row")) if previous else None
        if (not evidence or not row
                or evidence.get("broker_cumulative_evidence_type") != "KIS_ORDER_CUMULATIVE_EXECUTION"
                or not persisted.get("order_id") or not persisted.get("client_order_key")
                or str(evidence.get("source_order_id") or "") != str(persisted["order_id"])
                or evidence.get("source_client_order_key") != persisted["client_order_key"]
                or not str(row.get("odno") or "").strip().lstrip("0")
                or str(row["odno"]).strip().lstrip("0") != str(persisted.get("kis_odno") or "").strip().lstrip("0")
                or not row.get("pdno") or str(row["pdno"]).strip().zfill(6) != str(persisted.get("code") or "").strip().zfill(6)
                or {"01": "SELL", "02": "BUY"}.get(str(row.get("sll_buy_dvsn_cd") or ""))
                    != str(persisted.get("side") or "").upper()):
            return False
        quantity = Decimal(str(persisted["qty"]))
        amount = Decimal(str(evidence["confirmed_fill_notional"]))
        if not (quantity.is_finite() and quantity > 0 and quantity==quantity.to_integral_value()
                and amount.is_finite() and amount > 0
                and Decimal(str(evidence["confirmed_fill_qty"])) == quantity
                and Decimal(str(row["tot_ccld_qty"])) == quantity
                and Decimal(str(row["tot_ccld_amt"])) == amount):
            return False
        # Incoming broker aliases never replace these two columns. All
        # identity, actual mutable UPDATE values, and evidence still match
        # exactly under the existing conservative guard.
        projection = {**incoming, "limit_price": persisted.get("limit_price"),
                      "ord_type": persisted.get("ord_type")}
        return same_proven_filled_order(persisted=persisted, incoming=projection, sqlite=sqlite)
    except (InvalidOperation, TypeError, ValueError, KeyError, OverflowError, AttributeError):
        return False


_OBSERVATION_KEYS = {
    "_reconcile_observation", "_reconcile_observation_legacy",
    "_reconcile_observation_history",
}


def _observation_payload(value: Mapping[str, Any]) -> dict:
    return {key: val for key, val in value.items() if key not in _OBSERVATION_KEYS}


def merge_native_reconcile_observation(
    *, persisted: Mapping[str, Any], request: Mapping[str, Any],
    response: Any,
) -> dict | None:
    """Keep original intent and exact broker observations without self-copying.

    None means unproven source/echo: leave the legacy update path unchanged.
    No historical record is deleted. A legacy nested chain is archived verbatim
    at the same root depth only when a truly different observation arrives.
    """
    old = _object(persisted.get("request_json"))
    evidence = _object(response)
    broker = request.get("kis_row")
    if (not old or not evidence or not isinstance(broker, dict)
            or not str(broker.get("odno") or "").strip().lstrip("0")
            or not persisted.get("kis_odno")
            or str(broker["odno"]).strip().lstrip("0") != str(persisted["kis_odno"]).strip().lstrip("0")
            or not broker.get("pdno") or not persisted.get("code")
            or str(broker["pdno"]).strip().zfill(6) != str(persisted["code"]).strip().zfill(6)
            or {"01": "SELL", "02": "BUY"}.get(str(broker.get("sll_buy_dvsn_cd") or ""))
                != str(persisted.get("side") or "").upper()
            or not persisted.get("order_id") or not persisted.get("client_order_key")
            or str(evidence.get("source_order_id") or "") != str(persisted["order_id"])
            or evidence.get("source_client_order_key") != persisted["client_order_key"]):
        return None
    # Only discard an exact echo of a field already durably present. Unknown
    # or contradictory history must not be silently normalized away.
    if any(key in request and request[key] != old.get(key) for key in _OBSERVATION_KEYS):
        return None
    incoming = _observation_payload(request)
    previous = old.get("_reconcile_observation")
    if previous is not None and not isinstance(previous, dict):
        return None
    if previous is not None and _observation_payload(previous) == incoming:
        return dict(old)
    result = dict(old)
    if previous is not None:
        if any(key in previous for key in _OBSERVATION_KEYS):
            archived = result.get("_reconcile_observation_legacy")
            if archived is not None and archived != previous:
                return None
            result["_reconcile_observation_legacy"] = previous
        else:
            history = result.get("_reconcile_observation_history", [])
            if not isinstance(history, list):
                return None
            result["_reconcile_observation_history"] = [*history, previous]
    result["_reconcile_observation"] = incoming
    return result


def same_replayed_native_partial_sell(
    *, persisted: Mapping[str, Any], request: Mapping[str, Any], response: Any, qty: int,
) -> bool:
    """Match only a duplicate of the latest original priced order observation.

    Incoming request was built from the durable KIS-attributed source order.
    Re-wrapping its previous note would grow an identical JSON chain on every
    tick. Distinct evidence and existing audit history are never discarded.
    """
    try:
        old_request = _object(persisted.get("request_json"))
        old_response = _object(persisted.get("response_json"))
        new_response = _object(response)
        if (persisted.get("status") != "PARTIAL_FILLED" or not old_request
                or not new_response or old_response != new_response
                or new_response.get("broker_cumulative_evidence_type")
                != "KIS_ORDER_CUMULATIVE_EXECUTION"
                or str(new_response.get("source_order_id") or "") != str(persisted["order_id"])
                or not persisted.get("broker_order_id")
                or new_response.get("source_client_order_key") != persisted.get("client_order_key")
                or int(persisted["qty"]) != int(qty)
                or not 0 < int(new_response["confirmed_fill_qty"]) < int(qty)
                or not _positive_amount(new_response.get("confirmed_fill_notional"))
                or not _positive_amount(new_response.get("confirmed_fill_price"))
                or not new_response.get("applied_broker_fill_ids")
                or not isinstance(new_response["applied_broker_fill_ids"], list)):
            return False
        previous = _object(old_request.get("_reconcile_observation"))
        if (not previous or not isinstance(previous.get("kis_row"), dict)
                or previous != request.get("_reconcile_observation")):
            return False
        if any(key in request and request[key] != old_request.get(key) for key in _OBSERVATION_KEYS):
            return False
        return _observation_payload(previous) == _observation_payload(request)
    except (ValueError, TypeError, KeyError, OverflowError, AttributeError):
        return False


def same_partial_sell_update(
    *, persisted: Mapping[str, Any], incoming: Mapping[str, Any], sqlite: bool = False,
) -> bool:
    """Call only after exact native replay and existing provenance checks."""
    # Match all actual UPDATE values other than the purely write-time timestamp.
    fields = ("status", "kis_odno", "broker_order_id")
    if any(persisted.get(key) != incoming.get(key) for key in fields):
        return False
    for key in ("request_json", "response_json"):
        old = _object(persisted.get(key))
        if old is None or old != _object(incoming.get(key)):
            return False
    for key in ("submitted_at", "acked_at"):
        a, b = persisted.get(key), incoming.get(key)
        if (sqlite and isinstance(a, datetime) and a.tzinfo is None
                and isinstance(b, datetime) and b.tzinfo is not None):
            # SQLite's DateTime binder drops the offset, unlike PostgreSQL.
            if a != b.replace(tzinfo=None):
                return False
        elif not _same_timestamp(a, b):
            return False
    return True
