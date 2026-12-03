"""Conservative, read-only reduction of KR416 locked NEW BUY work only.

The input codes must already have passed locked_new_entry_scan_codes.
No symbol is admitted by this filter; it only omits existing positive broker
holdings and confirmed pending BUY orders from expensive candidate computation.
Existing pre-submit owner, order and risk gates remain authoritative.
"""
from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Iterable


def _code(value: object) -> str:
    raw = str(value or "").strip()
    if raw.startswith("A") and len(raw) == 7:
        raw = raw[1:]
    return raw if len(raw) == 6 and raw.isascii() and raw.isdigit() else ""


def _positive_qty(value: object) -> bool:
    try:
        number = Decimal(str(value))
        return number.is_finite() and number > 0
    except (TypeError, InvalidOperation, ValueError):
        return False


def locked_new_buy_workset(
    locked_codes: Iterable[str], *,
    broker_holdings: Iterable[dict] | None,
    open_orders: Iterable[dict] | None,
    allow_add: bool = False,
) -> tuple[list[str], dict[str, str]]:
    """Return (remaining ordered codes, explicitly omitted reasons).

    Caller verifies PREP lock and account/epoch. Never infer absence from
    missing or broken broker evidence. In that case leave the code for the
    existing final admission gate. ADD must not inherit NEW BUY filtering.
    """
    canonical = list(locked_codes)
    if allow_add:
        return canonical, {}
    held: set[str] = set()
    for row in broker_holdings or ():
        if not isinstance(row, dict):
            continue
        code = _code(row.get("pdno") or row.get("stck_shrn_iscd") or row.get("code"))
        qty = row.get("hldg_qty")
        if qty is None:
            qty = row.get("qty")
        if code and _positive_qty(qty):
            held.add(code)
    pending: set[str] = set()
    for row in open_orders or ():
        if not isinstance(row, dict):
            continue
        code = _code(row.get("code") or row.get("pdno"))
        side = str(row.get("side") or "").upper()
        status = str(row.get("status") or "").upper()
        if (code and side == "BUY" and status in {"INTENT", "SUBMITTED",
                    "PENDING", "UNKNOWN", "ACCEPTED", "PARTIAL_FILLED"}):
            pending.add(code)
    remaining: list[str] = []
    omitted: dict[str, str] = {}
    for code in canonical:
        if code in held:
            omitted[code] = "HELD_BROKER_POSITIVE"
        elif code in pending:
            omitted[code] = "PENDING_BUY_RECORDED"
        else:
            remaining.append(code)
    return remaining, omitted
