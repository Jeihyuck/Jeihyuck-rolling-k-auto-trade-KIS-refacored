"""Read-only review of archived KR close SELL settlement gaps.

An archive's quantities/status are observations, not independently verified
native broker evidence. This script never queries or mutates DB/KIS, and its
classification cannot authorize a recovery or override close settlement status.
"""
from __future__ import annotations

import argparse
from collections import Counter
import json
from pathlib import Path
from datetime import date
from typing import Any

MARKER = "[KR_CROSS_DAY_SELL][RESULT] "
CATEGORIES = (
    "PRE_ACCEPTANCE_TERMINATION_PROVEN",
    "BROKER_NONEXECUTION_PROVEN",
    "ACTUAL_EXECUTION_PROVEN",
    "EVIDENCE_INSUFFICIENT",
)


def _nonnegative(value: Any) -> int | None:
    # Reject booleans, floats and fractional text rather than truncating.
    if type(value) is int:
        return value if value >= 0 else None
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        return int(value)
    return None


def _valid_day(raw: Any) -> str | None:
    if not isinstance(raw, str):
        return None
    try:
        day = date.fromisoformat(raw)
    except ValueError:
        return None
    return day.isoformat() if day.isoformat() == raw else None


def _valid_broker_no(raw: Any) -> bool:
    text = str(raw or "")
    return bool(text.isascii() and text.isdecimal() and int(text) > 0)


def read_close_result(path: Path) -> dict:
    results = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if MARKER not in line:
            continue
        result = json.loads(line.split(MARKER, 1)[1])
        if not isinstance(result, dict):
            raise ValueError("KR_GAP_RESULT_NOT_OBJECT")
        results.append(result)
    if len(results) != 1:
        raise ValueError("KR_GAP_RESULT_NOT_UNIQUE")
    return results[0]


def review_close_result(result: dict) -> dict:
    """Classify every archived gap conservatively; do not infer original proof."""
    rows = result.get("close_remaining_gaps")
    count = _nonnegative(result.get("close_remaining_gap_count"))
    if not isinstance(rows, list) or count is None or len(rows) != count:
        raise ValueError("KR_GAP_COUNT_UNVERIFIED")
    if any(not isinstance(row, dict) for row in rows):
        raise ValueError("KR_GAP_ROW_INVALID")
    identities = [row.get("order_id") for row in rows]
    if (any(not isinstance(i, str) or not i.strip() for i in identities)
            or len(set(identities)) != count):
        raise ValueError("KR_GAP_ORDER_IDENTITIES_UNVERIFIED")

    cases = []
    for ordinal, row in enumerate(rows, 1):
        code = str(row.get("code") or "")
        status = str(row.get("order_status") or "").upper()
        requested = _nonnegative(row.get("requested_sell_qty"))
        durable = _nonnegative(row.get("durable_priced_sell_qty"))
        nonexecution = _nonnegative(row.get("broker_confirmed_nonexecution_qty"))
        broker_id = _valid_broker_no(row.get("kis_odno"))
        day = _valid_day(row.get("source_order_day"))
        reasons = ["ORIGINAL_NATIVE_ORDER_AND_ATTEMPT_PROOF_NOT_IN_ARCHIVE"]
        if not broker_id:
            reasons.append("ORIGINAL_BROKER_ORDER_ID_UNPROVEN")
        if day is None:
            reasons.append("ORIGINAL_TRADE_DAY_UNPROVEN")
        if not (len(code) == 6 and code.isascii() and code.isdecimal()):
            reasons.append("ORIGINAL_SYMBOL_UNPROVEN")
        if requested is None or requested == 0 or durable is None or nonexecution is None:
            reasons.append("ARCHIVED_QUANTITY_INVALID")
        elif durable + nonexecution > requested:
            reasons.append("ARCHIVED_QUANTITY_CONFLICT")
        if status in {"EXPIRED", "ERROR"}:
            reasons.append("LOCAL_TERMINAL_STATUS_IS_NOT_BROKER_PROOF")
        if row.get("db_position_closed") is True:
            reasons.append("CLOSED_POSITION_IS_NOT_ORDER_EXECUTION_PROOF")
        if durable not in (None, 0) or nonexecution not in (None, 0):
            reasons.append("ARCHIVED_ECONOMIC_TOTALS_REQUIRE_ORIGINAL_SCOPE_VALIDATION")
        if code == "122630" or row.get("recovery_owner") != "PB1":
            reasons.append("PB1_OWNER_UNPROVEN_OR_RESERVED")
        cases.append({
            "archive_row_number": ordinal,  # private original file can resolve the row
            "code": code if len(code) == 6 and code.isascii() and code.isdecimal() else None,
            "order_status": status if status in {"EXPIRED", "ERROR", "UNRESOLVED_ACK", "FILLED",
                "ACKED", "SUBMITTED", "CANCELLED", "RECONCILED", "RECONCILE_ERROR",
                "PARTIALLY_FILLED", "PARTIAL_FILLED", "RECONCILE_PENDING",
                "ACK_DB_FAILED_RECONCILE_REQUIRED", "FILLED_QTY_CONFIRMED_PRICE_UNRESOLVED"
            } else "OTHER_OR_UNKNOWN",
            "source_order_day": day,
            "requested_qty": requested,
            "reported_priced_qty": durable,
            "reported_nonexecution_qty": nonexecution,
            "broker_order_id_present": broker_id,
            "db_position_closed": row.get("db_position_closed") is True,
            "classification": "EVIDENCE_INSUFFICIENT",
            "reasons": reasons,
            "proposed_change": None,
            "recovery_authorized": False,
        })
    classes = Counter(case["classification"] for case in cases)
    return {
        "review_mode": "ARCHIVED_GAPS_ONLY",
        "archive_gap_count": count,
        "classification_counts": {name: classes[name] for name in CATEGORIES},
        "status_counts": dict(Counter(case["order_status"] for case in cases)),
        "symbol_counts": dict(Counter(case["code"] or "UNKNOWN" for case in cases)),
        "close_audit_execution_verified": result.get("close_audit_verified") is True,
        "day_close_verified": result.get("day_close_verified") is True,
        # Even a successful audit execution is not successful settlement.
        "settlement_reverified": False,
        "recovery_authorized": False,
        "required_original_evidence": {
            "PRE_ACCEPTANCE_TERMINATION_PROVEN": "Exact original attempt plus affirmative nonacceptance proof, no ACK or fill",
            "BROKER_NONEXECUTION_PROVEN": "Exact account/date/order native terminal zero-fill quantity and cancellation/rejection proof; complete pages",
            "ACTUAL_EXECUTION_PROVEN": "Exact account/date/order and paired native cumulative quantity and amount, or unique individual executions; complete pages",
        },
        "cases": cases,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("close_log", type=Path)
    args = parser.parse_args(argv)
    print(json.dumps(review_close_result(read_close_result(args.close_log)), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
