"""Exact normalized KIS order clocks for durable fill metadata (not execution)."""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

from trader.us.utils.kis_order_time import resolve_kis_us_order_datetime
from trader.us.utils.order_no import normalize_us_order_no

_SOURCE = "KIS_INQUIRE_CCNL_ORD_DT_ORD_TMD"
_PROOF = "KIS_CCLD_NORMALIZED_RAW_EXACT_V1"
_CLOCK_FIELDS = (
    "broker_order_at", "order_timestamp_utc", "order_timestamp_source",
    "order_timestamp_source_timezone", "broker_order_clock_provenance",
)


def _utc(value):
    if value in (None, ""):
        return None
    try:
        dt = value if isinstance(value, datetime) else datetime.fromisoformat(
            str(value).replace("Z", "+00:00"))
        if dt.tzinfo is None or dt.utcoffset() is None:
            return None
        return dt.astimezone(timezone.utc)
    except (ValueError, TypeError, OverflowError):
        return None


def _qty(value):
    if isinstance(value, bool) or value in (None, ""):
        return None
    try:
        number = Decimal(str(value))
        return int(number) if (number.is_finite() and number >= 0
                               and number == number.to_integral_value()) else None
    except (InvalidOperation, ValueError, TypeError, OverflowError):
        return None


def _raw_value(row: dict, lower: str, upper: str):
    """Conflicting original aliases are not exact evidence."""
    values = [str(row[k]).strip() for k in (lower, upper) if row.get(k) not in (None, "")]
    return values[0] if values and len(set(values)) == 1 else None


def normalized_kis_order_clock_patch(
    row: dict | None, *, trade_date: str, raw_order_no: str,
    canonical_order_no: str, symbol: str, side: str, requested_qty: int,
    filled_qty: int | None, evidence_type: str, observed_at=None,
) -> dict:
    """Materialize only a source-proven order clock on existing fill writes.

    Recompute the KIS KST wall clock against the US session date, including
    original domestic-date evidence; do not trust a provider-derived timestamp
    by itself. Source/identity/clock disagreement is diagnostic only: return no
    timestamp promotion, and leave the existing economic path untouched.
    """
    if not isinstance(row, dict) or evidence_type != "KIS_ORDER_CUMULATIVE_ACTUAL":
        return {}
    order_no = normalize_us_order_no(raw_order_no)
    requested, filled = _qty(requested_qty), _qty(filled_qty)
    original = row.get("raw")
    if (not isinstance(original, dict) or not order_no
            or normalize_us_order_no(canonical_order_no) != order_no
            or normalize_us_order_no(row.get("order_no")) != order_no
            or normalize_us_order_no(row.get("canonical_order_no")) != order_no
            or normalize_us_order_no(_raw_value(original, "odno", "ODNO")) != order_no
            or row.get("normalization_result") != "normalized"
            or row.get("broker_operation") != "ORDER"
            or row.get("order_timestamp_source") != _SOURCE
            or row.get("order_timestamp_source_timezone") != "Asia/Seoul"
            or row.get("order_timestamp_date_basis") != "US_TRADE_SESSION_DATE_KST_CLOCK"
            or str(row.get("us_trade_date") or "") != str(trade_date)
            or not symbol or str(row.get("symbol") or "").upper() != str(symbol).upper()
            or str(_raw_value(original, "pdno", "PDNO") or "").upper() != str(symbol).upper()
            or side not in {"BUY", "SELL"} or row.get("side") != side
            or _raw_value(original, "sll_buy_dvsn_cd", "SLL_BUY_DVSN_CD") != ("02" if side == "BUY" else "01")
            or requested is None or requested <= 0 or filled is None or not 0 < filled <= requested
            or row.get("requested_qty_present") is not True or row.get("filled_qty_present") is not True
            or _qty(row.get("requested_qty")) != requested or _qty(row.get("filled_qty")) != filled
            or _qty(_raw_value(original, "ft_ord_qty", "FT_ORD_QTY")) != requested
            or _qty(_raw_value(original, "ft_ccld_qty", "FT_CCLD_QTY")) != filled):
        return {}
    source_date = _raw_value(original, "ord_dt", "ORD_DT")
    source_time = _raw_value(original, "ord_tmd", "ORD_TMD")
    domestic_date = _raw_value(original, "dmst_ord_dt", "DMST_ORD_DT")
    if (not source_date or not source_time or not domestic_date
            or str(row.get("source_timestamp_date") or "") != source_date
            or str(row.get("source_timestamp_time") or "") != source_time):
        return {}
    try:
        clock = resolve_kis_us_order_datetime(
            source_date, source_time, domestic_date).astimezone(timezone.utc)
    except (ValueError, TypeError, OverflowError):
        return {}
    if (clock != _utc(row.get("submitted_at_utc"))
            or clock.astimezone(ZoneInfo("America/New_York")).date().isoformat() != str(trade_date)):
        return {}
    # Never turn an order clock into filled_at or broker_executed_at.
    result = {
        "broker_order_at": clock.isoformat(),
        "order_timestamp_utc": clock.isoformat(),
        "order_timestamp_source": _SOURCE,
        "order_timestamp_source_timezone": "Asia/Seoul",
        "broker_order_clock_provenance": _PROOF,
    }
    # This is an explicitly supplied local source observation, not a broker
    # execution, first-ever receipt or PostgreSQL commit timestamp. Keep
    # separate from the existing application-time broker_observed_at field.
    received = _utc(row.get("execution_received_at"))
    if received is not None and received >= clock:
        result["execution_received_at"] = received.isoformat()
    observation = _utc(observed_at)
    raw_observation = row.get("observed_at")
    if (observation is not None and observation >= clock
            and (raw_observation in (None, "") or _utc(raw_observation) == observation)):
        result["broker_source_observed_at"] = observation.isoformat()
    return result


def retain_original_broker_order_clock(source: dict, incoming: dict) -> dict:
    """Protect an established exact clock during an existing locked merge.

    Do not block economic persistence for a diagnostic disagreement: retain the
    original clock/source, preserve the incoming raw observation for audit, and
    mark the conflict. No new SQL, or replacement of signed strategy evidence.
    """
    if (source.get("broker_order_clock_provenance") != _PROOF
            and incoming.get("broker_order_clock_provenance") != _PROOF):
        return incoming
    previous = [source[k] for k in ("broker_order_at", "order_timestamp_utc")
                if source.get(k) not in (None, "")]
    current = [incoming[k] for k in ("broker_order_at", "order_timestamp_utc")
               if incoming.get(k) not in (None, "")]
    if not previous:
        return incoming
    previous_clocks = {_utc(v) for v in previous}
    current_clocks = {_utc(v) for v in current}
    conflict = bool(current and (None in previous_clocks or None in current_clocks
                                or len(previous_clocks | current_clocks) != 1))
    if not conflict and source.get("broker_order_clock_provenance") != _PROOF:
        return incoming
    result = dict(incoming)
    for field in _CLOCK_FIELDS:
        if field in source:
            result[field] = source[field]
        else:
            result.pop(field, None)
    if conflict:
        result["broker_order_clock_conflict"] = "RETAINED_ORIGINAL_CLOCK"
    elif source.get("broker_order_clock_conflict"):
        result["broker_order_clock_conflict"] = source["broker_order_clock_conflict"]
    return result
