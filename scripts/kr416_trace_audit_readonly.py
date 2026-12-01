"""KR416 exact BUY intent -> DB ACK/fill readonly evidence audit.

Never calls KIS trading API or creates/retries orders. DB fill evidence cannot
replace the original KIS executed-order inquiry; OPERATION PASS requires both.
Usage: python scripts/kr416_trace_audit_readonly.py --trade-date YYYY-MM-DD
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, time, timedelta
import json
from typing import Any

from sqlalchemy import text

from trader.db import make_engine
from trader.kr.opening_bar_contract import KST


def _json_object(value: Any) -> dict:
    if isinstance(value, dict):
        return value
    try:
        parsed = json.loads(value or "")
        return parsed if isinstance(parsed, dict) else {}
    except (ValueError, TypeError):
        return {}


def classify_db_lifecycle(order: dict, fills: list[dict]) -> dict:
    """Exact three-key identity; no status-only or symbol-only fill inference."""
    identity = {
        "order_id": str(order.get("order_id") or ""),
        "client_order_key": str(order.get("client_order_key") or ""),
        "kis_odno": str(order.get("kis_odno") or ""),
        "code": str(order.get("code") or ""),
    }
    hint = _json_object(order.get("request_json")).get("kr416_wake_hint")
    if not isinstance(hint, dict) or hint.get("is_order_authorization") is not False:
        return {**identity, "status": "NO_NATIVE_MINUTE_TRACE",
                "broker_original_verified": False}
    if (hint.get("code") != identity["code"].removeprefix("A").zfill(6)
            or hint.get("link_type") != "WAKE_HINT_NOT_CAUSAL_PROOF"):
        return {**identity, "status": "TRACE_IDENTITY_CONFLICT",
                "broker_original_verified": False}
    exact = []
    conflicts = 0
    for fill in fills:
        if (str(fill.get("order_id") or "") != identity["order_id"]
                or str(fill.get("code") or "") != identity["code"]
                or str(fill.get("side") or "").upper() != "BUY"
                or str(fill.get("kis_odno") or "") != identity["kis_odno"]):
            conflicts += 1
            continue
        exact.append(fill)
    qty = 0
    invalid_qty = False
    try:
        requested = int(order.get("qty") or 0)
    except (ValueError, TypeError, OverflowError):
        requested = 0
    for row in exact:
        try:
            fill_qty = int(row.get("qty") or 0)
            if fill_qty <= 0:
                invalid_qty = True
            else:
                qty += fill_qty
        except (ValueError, TypeError, OverflowError):
            invalid_qty = True
    status = str(order.get("status") or "").upper()
    if (conflicts or invalid_qty or requested <= 0
            or not identity["order_id"] or not identity["client_order_key"]
            or str(order.get("side") or "").upper() != "BUY"
            or (status == "FILLED" and qty != requested)
            or qty > requested):
        state = "IMPLEMENTATION_EVIDENCE_MISMATCH"
    elif not identity["kis_odno"]:
        state = "BROKER_ACK_UNVERIFIED"
    elif qty == requested:
        state = "DB_FILLED_BROKER_ORIGINAL_UNVERIFIED"
    elif qty > 0:
        state = "DB_PARTIAL_FILL_BROKER_ORIGINAL_UNVERIFIED"
    elif status in {"ACKED", "ACCEPTED", "SUBMITTED", "OPEN", "PARTIAL",
                    "PARTIAL_FILLED", "UNRESOLVED_ACK"}:
        state = "ACK_PENDING_FILL"
    else:
        state = "NO_MATCHING_FILL"
    return {
        **identity, "bar_ts": hint.get("bar_ts"), "tier": hint.get("tier"),
        "status": state, "db_status": status, "ordered_qty": requested,
        "db_filled_qty": qty, "fill_rows": len(exact),
        "conflicting_fill_rows": conflicts,
        "broker_original_verified": False,
    }


def query_readonly(*, trade_date: date, engine=None) -> dict:
    """Always use a READ ONLY transaction; never update order or position state."""
    own_engine = engine is None
    db = engine or make_engine()
    start = datetime.combine(trade_date, time.min, tzinfo=KST)
    end = start + timedelta(days=1)
    try:
        with db.connect() as conn:
            conn.exec_driver_sql("SET TRANSACTION READ ONLY")
            orders = conn.execute(text("""
                SELECT order_id, client_order_key, kis_odno, code, side, strategy,
                       status, qty, request_json
                FROM orders
                WHERE env = 'practice' AND created_at >= :start AND created_at < :end
                  AND side = 'BUY'
                ORDER BY created_at ASC LIMIT 1000
            """), {"start": start, "end": end}).mappings().all()
            entries = []
            for row in orders:
                order = dict(row)
                if not isinstance(_json_object(order.get("request_json")).get("kr416_wake_hint"), dict):
                    continue
                fills = conn.execute(text("""
                    SELECT order_id, kis_odno, code, side, qty, price, filled_at
                    FROM fills WHERE env = 'practice' AND order_id = :oid
                """), {"oid": str(row["order_id"])}).mappings().all()
                entries.append(classify_db_lifecycle(order, list(map(dict, fills))))
        return {"trade_date": trade_date.isoformat(), "env": "practice",
                "read_only": True, "traced_orders": len(entries),
                "broker_original_verified": False,
                "operation_pass": False,
                "evidence": entries}
    finally:
        if own_engine:
            db.dispose()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--trade-date", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    report = query_readonly(trade_date=args.trade_date)
    print(json.dumps(report, ensure_ascii=False, sort_keys=True, default=str))
    # Audit is diagnostically useful but CANNOT certify a KIS original.
    return 2 if not report["traced_orders"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
