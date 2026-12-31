"""Pure mapping for broker-original source orders fetched in one scoped DB read.

Only the OrdersRepo query may supply rows. It must enforce account, active
trading epoch, ACTIVE portfolio epoch, strategy ownership, original date,
cycle identity and non-RECONCILE stage before building this index. Ambiguous
order identifiers map to None and are NEVER accepted as source authority.
"""
from __future__ import annotations

from datetime import date
from typing import Any


def canonical_order_no(value: object) -> str:
    raw = str(value or "").strip()
    return raw.zfill(10) if raw else ""


def index_scoped_source_rows(rows: list[dict], *, trade_date: date) -> dict[
    tuple[str, str, date, str], dict | None
]:
    """Keep every exact same-day (code, side, native ODNO) match or ambiguity."""
    result: dict[tuple[str, str, date, str], dict | None] = {}
    origin: dict[tuple[str, str, date, str], set[str]] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        code = str(row.get("code") or "").strip().removeprefix("A").zfill(6)
        side = str(row.get("side") or "").strip().upper()
        order_id = str(row.get("order_id") or "").strip()
        if (len(code) != 6 or not code.isascii() or not code.isdigit()
                or code == "000000" or side not in {"BUY", "SELL"}
                or not order_id):
            continue
        for raw_id in (row.get("kis_odno"), row.get("broker_order_id")):
            no = canonical_order_no(raw_id)
            if not no:
                continue
            key = (code, side, trade_date, no)
            if key not in origin:
                origin[key] = {order_id}
                result[key] = row
            elif order_id not in origin[key]:
                origin[key].add(order_id)
                result[key] = None
    return result
