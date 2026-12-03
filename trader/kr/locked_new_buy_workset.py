"""Conservative, read-only reduction of KR416 locked NEW BUY work only.

The input codes must already have passed locked_new_entry_scan_codes.
No symbol is admitted by this filter; it only omits existing positive broker
holdings and confirmed pending BUY orders from expensive candidate computation.
Existing pre-submit owner, order and risk gates remain authoritative.
"""
from __future__ import annotations

from decimal import Decimal, InvalidOperation
from datetime import datetime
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



def originally_attested_balance_fresh(
    *, snapshot: dict | None, freshness_proven: bool, now: datetime,
) -> bool:
    """Original KIS fetch timestamp must be present, not wrapper creation time.

    BrokerBalanceSnapshot.fetched_at is a construction timestamp and can
    be newer than the actual HTTP response. Never use it to suppress entry
    work. This is work reduction evidence only, not BUY authorization.
    """
    if (not freshness_proven or not isinstance(snapshot, dict)
            or not isinstance(snapshot.get("output1"), list)
            or not snapshot.get("output2")
            or snapshot.get("rt_cd") not in (None, "0", 0)
            or not isinstance(now, datetime) or now.tzinfo is None):
        return False
    try:
        original = datetime.fromisoformat(
            str(snapshot.get("_kr_verified_fresh_at_kst") or "")
        )
        if original.tzinfo is None:
            return False
        age = (now - original).total_seconds()
        return 0 <= age <= 20
    except (ValueError, TypeError, OverflowError):
        return False


def locked_new_buy_workset(
    locked_codes: Iterable[str], *,
    broker_holdings: Iterable[dict] | None,
    open_orders: Iterable[dict] | None,
    account_scope: str | None = None,
    trading_epoch_id: str | None = None,
    broker_holdings_verified: bool = False,
    allow_add: bool = False,
) -> tuple[list[str], dict[str, str]]:
    """Return (remaining ordered codes, explicitly omitted reasons).

    Caller verifies PREP lock and account/epoch. Positive KIS holdings
    need a separate source/freshness proof. Never infer absence from
    missing or broken broker evidence. In that case leave the code for the
    existing final admission gate. ADD must not inherit NEW BUY filtering.
    """
    canonical = list(locked_codes)
    if allow_add:
        return canonical, {}
    held: set[str] = set()
    # Only a source/freshness-verified KIS snapshot may remove a symbol
    # from new-BUY work. Cached/unknown evidence is not a skip permit.
    for row in (broker_holdings or ()) if broker_holdings_verified else ():
        if not isinstance(row, dict):
            continue
        code = _code(row.get("pdno") or row.get("stck_shrn_iscd") or row.get("code"))
        qty = row.get("hldg_qty")
        if qty is None:
            qty = row.get("qty")
        if code and _positive_qty(qty):
            held.add(code)
    pending: set[str] = set()
    # A same-day order from another account or an earlier epoch is not
    # valid evidence that this locked owner has a pending BUY. Unknown
    # scope means no work reduction: canonical final gates still decide.
    pending_scope_proven = bool(account_scope and trading_epoch_id)
    for row in open_orders or ():
        if not isinstance(row, dict):
            continue
        code = _code(row.get("code") or row.get("pdno"))
        side = str(row.get("side") or "").upper()
        status = str(row.get("status") or "").upper()
        if (pending_scope_proven and code and side == "BUY"
                and status in {"CREATED", "INTENT", "SUBMITTED",
                               "ACKED", "ACCEPTED", "PARTIAL_FILLED",
                               "UNRESOLVED_ACK", "PENDING", "UNKNOWN"}
                and str(row.get("account_id") or "") == account_scope
                and str(row.get("trading_epoch_id") or "") == trading_epoch_id):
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
