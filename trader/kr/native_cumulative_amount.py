"""Read-only exact KR practice cumulative evidence. No fill or order writes."""
from decimal import Decimal, InvalidOperation
from datetime import datetime
from hashlib import sha256
from zoneinfo import ZoneInfo
import json

KIND = "KIS_ORDER_CUMULATIVE_EXECUTION"
VERSION = "KR_NATIVE_CUMULATIVE_AMOUNT_V1"


def exact_decimal(value):
    if isinstance(value, bool):
        return None
    try:
        amount = Decimal(str(value))
        return amount if amount.is_finite() and amount >= 0 else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def exact_pair(row, requested):
    """Native KRW amount and quantity from the *same* broker snapshot."""
    qty = exact_decimal(row.get("tot_ccld_qty"))
    amount = exact_decimal(row.get("tot_ccld_amt"))
    limit = exact_decimal(requested)
    if (qty is None or amount is None or limit is None or qty <= 0
            or qty > limit or qty != qty.to_integral_value()
            or amount <= 0 or amount != amount.to_integral_value()
            or limit != limit.to_integral_value()):
        return None
    return int(qty), amount


def object_value(value):
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, ValueError):
            return {}
    return value if isinstance(value, dict) else {}


def native_cumulative_row(row):
    return (row.get("evidence_kind") == KIND
            or object_value(row.get("fill_meta_json")).get("evidence_kind") == KIND
            or str(row.get("broker_fill_id") or "").startswith("KR_KIS_CUM:")
            or str(row.get("trade_id") or "").startswith("KR_KIS_CUM:"))


def audit_native_sell_amount(order, rows, position, *, account):
    """One scoped original snapshot, no authority to rewrite economic values."""
    def pending(reason):
        return {"reason": reason, "rule_version": VERSION}
    if len(rows) != 1:
        return pending("NATIVE_CUMULATIVE_MIXED_OR_DUPLICATE")
    row = rows[0]
    if (order.get("env") != "practice" or order.get("strategy") != "pb1_pullback_close"
            or not account or "unknown" in account.split(":")
            or order.get("scope_account") != account):
        return pending("NATIVE_CUMULATIVE_SCOPE_UNVERIFIED")
    keys = ("order_id", "env", "code", "market", "side", "kis_odno",
            "trading_epoch_id", "portfolio_epoch_id", "position_cycle_id")
    if any(not str(order.get(k) or "") or str(order[k]) != str(row.get(k) or "") for k in keys):
        return pending("NATIVE_CUMULATIVE_SCOPE_UNVERIFIED")
    for k in ("env", "code", "trading_epoch_id", "portfolio_epoch_id", "position_cycle_id"):
        if str(order[k]) != str(position.get(k) or ""):
            return pending("NATIVE_CUMULATIVE_SCOPE_UNVERIFIED")
    code, odno = str(order["code"]), str(order["kis_odno"])
    if len(code) != 6 or not code.isascii() or not code.isdigit() or not odno.isascii() or not odno.isdigit():
        return pending("NATIVE_CUMULATIVE_IDENTITY_UNVERIFIED")
    try:
        timestamp = order.get("submitted_at") or order.get("created_at")
        if isinstance(timestamp, str):
            timestamp = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        if timestamp.tzinfo is None:
            # SQLAlchemy SQLite test DB stores UTC; actual PG timestamptz
            # is timezone-aware. Do not infer timezone on arbitrary input.
            return pending("NATIVE_CUMULATIVE_DATE_UNVERIFIED")
        day = timestamp.astimezone(ZoneInfo("Asia/Seoul")).strftime("%Y%m%d")
    except (TypeError, ValueError, AttributeError):
        return pending("NATIVE_CUMULATIVE_DATE_UNVERIFIED")
    expected = f"KR_KIS_CUM:{sha256(account.encode()).hexdigest()}:{day}:{odno}:{code}:SELL"
    meta = object_value(row.get("fill_meta_json"))
    raw = object_value(object_value(row.get("raw_json")).get("kis_response"))
    if (row.get("broker_fill_id") != expected or row.get("trade_id") != expected
            or meta.get("evidence_kind") != KIND
            or meta.get("fill_source") != "daily_ccld_order_cumulative"
            or raw.get("ord_dt") != day or raw.get("odno") != odno or raw.get("pdno") != code
            or raw.get("sll_buy_dvsn_cd") != "01"):
        return pending("NATIVE_CUMULATIVE_IDENTITY_UNVERIFIED")
    pair = exact_pair(raw, order.get("qty"))
    if pair is None:
        return pending("NATIVE_CUMULATIVE_AMOUNT_UNVERIFIED")
    qty, amount = pair
    ack = object_value(order.get("response_json"))
    if (qty != exact_decimal(row.get("qty")) or ack.get("broker_cumulative_evidence_type") != KIND
            or exact_decimal(ack.get("confirmed_fill_qty")) != qty
            or exact_decimal(ack.get("confirmed_fill_notional")) != amount):
        return pending("NATIVE_CUMULATIVE_WATERMARK_CONFLICT")
    scope_state = object_value(object_value(position.get("position_meta")).get("sell_execution_reconcile"))
    state = object_value(scope_state.get(str(order["order_id"])))
    applied = object_value(ack.get("broker_truth_sell_applied"))
    # Only compare existing proven watermarks, never infer realized net from
    # the display price or replace missing evidence with zero.
    if state:
        if exact_decimal(state.get("qty_accounted")) != qty or exact_decimal(state.get("pnl_accounted_qty")) != qty:
            return pending("NATIVE_CUMULATIVE_POSITION_QTY_CONFLICT")
        recorded = exact_decimal(state.get("pnl_accounted_notional"))
        if recorded != amount:
            return pending("NATIVE_CUMULATIVE_POSITION_AMOUNT_CONFLICT")
    elif not applied:
        return pending("NATIVE_CUMULATIVE_POSITION_WATERMARK_MISSING")
    fee, tax = exact_decimal(row.get("fee")), exact_decimal(row.get("tax"))
    if fee is None or tax is None:
        return pending("NATIVE_CUMULATIVE_COST_UNVERIFIED")
    if applied:
        if exact_decimal(applied.get("qty")) != qty or exact_decimal(applied.get("notional")) != amount:
            return pending("NATIVE_CUMULATIVE_POSITION_AMOUNT_CONFLICT")
        if exact_decimal(applied.get("fee")) != fee or exact_decimal(applied.get("tax")) != tax:
            return pending("NATIVE_CUMULATIVE_COST_CONFLICT")
    if not applied and (fee != 0 or tax != 0):
        return pending("NATIVE_CUMULATIVE_COST_UNVERIFIED")
    # The normal SELL writer's position metadata records gross P&L, fees
    # and taxes remain explicitly unverified; do not pretend otherwise.
    return {"reason": None, "rule_version": VERSION, "qty": qty, "notional": str(amount),
            "cost_status": "WATERMARK_MATCHED" if applied else "FEES_TAX_UNVERIFIED"}
