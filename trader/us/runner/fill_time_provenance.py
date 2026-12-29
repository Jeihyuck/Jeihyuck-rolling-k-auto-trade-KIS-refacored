"""Read-only, source-labelled US fill clocks.

A cumulative broker order snapshot proves quantity, never execution time.
The order journal's legacy execution_timestamp may instead contain a local
observation. Never promote either to a native execution timestamp.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
from typing import Any

from trader.us.utils.order_no import normalize_us_order_no

_ORDER_CLOCK_SOURCE = "KIS_INQUIRE_CCNL_ORD_DT_ORD_TMD"
_ACTUAL = frozenset({
    "KIS_ORDER_CUMULATIVE_ACTUAL", "KIS_EXECUTION_ACTUAL",
    "KIS_FILLS_ACTUAL", "KIS_ACTUAL",
})


def _dict(value: Any) -> dict:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (ValueError, TypeError):
            return {}
        return value if isinstance(value, dict) else {}
    return {}


def _utc(value: Any) -> str | None:
    if value in (None, ""):
        return None
    try:
        dt = value if isinstance(value, datetime) else datetime.fromisoformat(
            str(value).replace("Z", "+00:00"))
        if dt.tzinfo is None or dt.utcoffset() is None:
            return None
        return dt.astimezone(timezone.utc).isoformat(timespec="microseconds")
    except (ValueError, TypeError, OverflowError):
        return None


def _unique_clock(values: list[Any]) -> tuple[str | None, bool]:
    """Missing is unknown; corrupt or contradictory clock evidence is conflict."""
    present = [value for value in values if value not in (None, "")]
    normalized = [_utc(value) for value in present]
    if any(value is None for value in normalized) or len(set(normalized)) > 1:
        return None, True
    return (normalized[0] if normalized else None), False


def _kinds(row: dict, meta: dict) -> set[str]:
    return {
        str(v).upper() for v in
        (row.get("fill_evidence_type"), meta.get("fill_evidence_type")) if v
    }


def _broker_order_clocks(row: dict, meta: dict) -> list[Any]:
    # Explicit KIS-normalized order clocks from the actual fill record.
    sources = {str(src) for src in
               (row.get("order_timestamp_source"), meta.get("order_timestamp_source")) if src}
    clocks = []
    if sources == {_ORDER_CLOCK_SOURCE}:
        clocks.extend((row.get("broker_order_at"), meta.get("broker_order_at"),
                       row.get("order_timestamp_utc"), meta.get("order_timestamp_utc")))
    # Durable broker-order observation stores a normalized raw row. It is
    # legitimate evidence of order time even though the legacy write omitted
    # a top-level broker_order_at (Dec 28 REGN shape). Require exact identity
    # and source date before using it.
    raw = _dict(meta.get("broker_raw_row"))
    order_no = normalize_us_order_no(row.get("order_no"))
    date = str(row.get("trade_date") or "")
    if (raw.get("order_timestamp_source") == _ORDER_CLOCK_SOURCE
            and raw.get("normalization_result") == "normalized"
            and order_no
            and normalize_us_order_no(raw.get("order_no")) == order_no
            and str(raw.get("symbol") or "").upper() == str(row.get("symbol") or "").upper()
            and str(raw.get("side") or "").upper() == str(row.get("side") or "").upper()
            and date and str(raw.get("us_trade_date") or "") == date):
        clocks.append(raw.get("submitted_at_utc"))
    return clocks


def describe_us_fill_clocks(rows: list[dict]) -> dict:
    """Describe matched authoritative fill rows without changing accounting.

    first_fill_observed_at, fill_persisted_at and reconciled_at are only used
    when the source explicitly names that clock. An earliest retained receipt
    is useful but not proof of the first-ever observation. Do not derive a
    PostgreSQL commit time from the observation, order ACK or report clock.
    """
    actual_rows = []
    for row in rows:
        meta = _dict(row.get("meta"))
        kinds = _kinds(row, meta)
        if (len(kinds) != 1 or not kinds <= _ACTUAL
                or row.get("accounting_active") is False
                or meta.get("accounting_active") is False
                or any(meta.get(k) for k in ("is_synthetic", "synthetic", "synthetic_fill"))
                or any(row.get(k) for k in ("is_synthetic", "synthetic", "synthetic_fill"))):
            continue
        actual_rows.append((row, meta, next(iter(kinds))))

    order_clocks = []
    receipts = []
    observations = []
    explicit = {k: [] for k in
                ("first_fill_observed_at", "fill_persisted_at", "reconciled_at")}
    executions: dict[str, str] = {}
    missing_native = False
    execution_conflict = False
    receipt_conflicts = observation_conflicts = False
    for row, meta, kind in actual_rows:
        order_clocks.extend(_broker_order_clocks(row, meta))
        receipt, receipt_conflict = _unique_clock(
            [row.get("execution_received_at"), meta.get("execution_received_at")])
        observation, observation_conflict = _unique_clock(
            [row.get("broker_observed_at"), meta.get("broker_observed_at")])
        receipt_conflicts |= receipt_conflict
        observation_conflicts |= observation_conflict
        if receipt and not receipt_conflict:
            receipts.append(receipt)
        if observation and not observation_conflict:
            observations.append(observation)
        for field in explicit:
            explicit[field].extend((row.get(field), meta.get(field)))

        # The cumulative endpoint and legacy generic filled_at cannot prove
        # execution time. A distinct native execution row must additionally
        # identify the execution and name its actual broker clock.
        ids = {str(v) for v in (row.get("broker_execution_id"),
                                 meta.get("broker_execution_id")) if v}
        statuses = {str(v).upper() for v in
                    (row.get("broker_execution_time_status"),
                     meta.get("broker_execution_time_status")) if v}
        native_time, conflict = _unique_clock(
            [row.get("broker_executed_at"), meta.get("broker_executed_at"),
             row.get("broker_execution_at"), meta.get("broker_execution_at")])
        if kind != "KIS_EXECUTION_ACTUAL":
            missing_native = True
            continue
        if conflict or len(ids) > 1:
            execution_conflict = True
            continue
        if (not native_time or len(ids) != 1
                or statuses - {"VERIFIED", "VERIFIED_NATIVE_KIS_EXECUTION",
                               "VERIFIED_KIS_EXECUTION"}):
            missing_native = True
            continue
        exec_id = next(iter(ids))
        if exec_id in executions and executions[exec_id] != native_time:
            execution_conflict = True
        executions[exec_id] = native_time

    order_at, order_conflict = _unique_clock(order_clocks)
    native_times = sorted(set(executions.values())) if not execution_conflict else []
    if execution_conflict:
        execution_quality = "CONFLICT"
    elif not native_times:
        execution_quality = "UNKNOWN"
    elif missing_native:
        execution_quality = "PARTIAL_NATIVE_EVIDENCE"
    elif len(native_times) > 1:
        execution_quality = "VERIFIED_MULTIPLE_NATIVE_EXECUTIONS"
    else:
        execution_quality = "VERIFIED_NATIVE_EXECUTION"
    # Per-order singular clock exists only when every retained active actual
    # row proves the same execution time. Multiple executions remain separate.
    executed_at = native_times[0] if execution_quality == "VERIFIED_NATIVE_EXECUTION" else None
    result = {
        "schema": "US_FILL_TIME_PROVENANCE_V1",
        "actual_evidence_rows": len(actual_rows),
        "broker_execution_at": executed_at,
        "native_execution_times": native_times,
        "broker_order_at": order_at,
        "earliest_retained_fill_receipt_at": min(receipts) if receipts and not receipt_conflicts else None,
        "latest_retained_broker_observation_at": max(observations) if observations and not observation_conflicts else None,
        "timestamp_quality": {
            "broker_execution_at": execution_quality,
            "broker_order_at": ("CONFLICT" if order_conflict else
                                "VERIFIED_ORDER_CLOCK" if order_at else "UNKNOWN"),
            "earliest_retained_fill_receipt_at": ("CONFLICT" if receipt_conflicts else
                                                   "LOCAL_RECEIPT" if receipts else "UNKNOWN"),
            "latest_retained_broker_observation_at": ("CONFLICT" if observation_conflicts else
                                                       "LOCAL_OBSERVATION" if observations else "UNKNOWN"),
        },
        "timestamp_source": {
            "broker_execution_at": "KIS_EXECUTION_ACTUAL" if native_times else None,
            "broker_order_at": _ORDER_CLOCK_SOURCE if order_at else None,
            "earliest_retained_fill_receipt_at": "execution_received_at" if receipts and not receipt_conflicts else None,
            "latest_retained_broker_observation_at": "broker_observed_at" if observations and not observation_conflicts else None,
        },
    }
    for field, values in explicit.items():
        stamp, conflict = _unique_clock(values)
        result[field] = stamp
        result["timestamp_quality"][field] = (
            "CONFLICT" if conflict else "RETAINED_EXPLICIT_CLOCK" if stamp else "UNKNOWN")
        result["timestamp_source"][field] = field if stamp else None
    return result


def publish_us_report_fill_clocks(report: dict) -> None:
    """Project the same proof on visible audit/PnL rows, never broker state.

    Missing or duplicate attempt identity leaves the execution clock UNKNOWN.
    The legacy timeline ordering hint remains explicitly separate for reporting
    FIFO; it is not the broker execution clock.
    """
    chain = _dict(report.get("order_chain_verification"))
    index: dict[tuple[str, str, str, str], list[dict]] = {}
    def identity(row):
        return tuple(str(row.get(key) or "") for key in
                     ("client_order_key", "submit_attempt_id", "symbol", "side"))
    for row in chain.get("orders") or []:
        if isinstance(row, dict) and all(identity(row)):
            index.setdefault(identity(row), []).append(row)
    pnl = _dict(report.get("trade_pnl_analysis"))
    for rows in (report.get("order_audit") or [], pnl.get("trade_details") or []):
        for row in rows:
            if not isinstance(row, dict):
                continue
            matches = index.get(identity(row), [])
            proof = (matches[0].get("fill_time_provenance") if len(matches) == 1 else None)
            if not isinstance(proof, dict):
                proof = describe_us_fill_clocks([])
            row["fill_time_provenance"] = proof
            row["filled_at"] = proof["broker_execution_at"]
