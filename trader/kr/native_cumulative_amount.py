"""Read-only exact KR practice cumulative evidence. No fill or order writes."""
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_HALF_UP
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


def legacy_buy_marker_bound(order, expected_id, qty, amount):
    """Only pre-existing canonical native BUY application can replace NULL marker.

    Callers must independently prove raw native row, scope and exact position
    application. This is not permission to link or apply any new quantity.
    """
    ack = object_value(order.get("response_json"))
    req = object_value(order.get("request_json"))
    if ("broker_cumulative_evidence_type" not in ack
            or ack["broker_cumulative_evidence_type"] is not None
            or order.get("env") != "practice" or order.get("strategy") != "pb1_pullback_close"
            or order.get("side") != "BUY" or req.get("strategy_owner") != "PB1"
            or not order.get("kis_odno") or order.get("broker_order_id") != order.get("kis_odno")
            or ack.get("applied_broker_fill_ids") != [expected_id]
            or exact_decimal(ack.get("confirmed_fill_qty")) != qty
            or exact_decimal(ack.get("confirmed_fill_notional")) != amount):
        return False
    derived = amount / Decimal(qty)
    confirmed_price = exact_decimal(ack.get("confirmed_fill_price"))
    return confirmed_price in (derived, Decimal(str(float(derived))))


def native_buy_display_proven(native, row, qty, amount):
    """Representation only, never an amount tolerance or source correction."""
    derived = amount / Decimal(qty)
    displayed = exact_decimal(native.get("avg_prvs"))
    price = exact_decimal(row.get("price"))
    if displayed is None or displayed <= 0 or price is None or price <= 0:
        return False
    try:
        display_unit = Decimal(1).scaleb(min(0, displayed.normalize().as_tuple().exponent))
        if displayed not in (derived.quantize(display_unit, rounding=ROUND_DOWN),
                             derived.quantize(display_unit, rounding=ROUND_HALF_UP)):
            return False
        if price in (displayed, derived, Decimal(str(float(derived)))):
            return True
        price_unit = Decimal(1).scaleb(min(0, price.normalize().as_tuple().exponent))
        # PostgreSQL REAL/decimal display can independently round the derived
        # average. Bound scale to KRW unit-or-finer, never coarse tens/hundreds.
        if price_unit > 1:
            return False
        return price in (derived.quantize(price_unit, rounding=ROUND_DOWN),
                         derived.quantize(price_unit, rounding=ROUND_HALF_UP))
    except (InvalidOperation, ValueError, OverflowError):
        return False


def native_cumulative_row(row):
    return (row.get("evidence_kind") == KIND
            or object_value(row.get("fill_meta_json")).get("evidence_kind") == KIND
            or str(row.get("broker_fill_id") or "").startswith("KR_KIS_CUM:")
            or str(row.get("trade_id") or "").startswith("KR_KIS_CUM:"))


def _legacy_native_sell_float_projection_matches(*, state, ack, raw, row, qty, amount, recorded, expected_id):
    """Recognize only the exact legacy gross proceeds float write, not a tolerance.

    PositionsRepo reconciles a provisional manual MTS price with the original
    native order and persists float(native_average) * cumulative_quantity.
    The resulting binary-float representation is not a second economic amount.
    All independent native order/fill/ACK identity checks precede this helper.
    """
    if (recorded is None
            or state.get("manual_mts_price_provisional") is not False
            or not isinstance(state.get("manual_mts_source"), str) or not state["manual_mts_source"]
            or state.get("manual_mts_source_superseded_by") != "KIS_ORIGINAL_ORDER_EXECUTION"
            or state.get("realized_pnl_status") != "CONFIRMED"
            or state.get("realized_pnl_value_basis") != "GROSS_EX_FEES_TAX"
            or state.get("realized_pnl_net_status") != "FEES_TAX_UNVERIFIED"
            or exact_decimal(state.get("confirmed_cumulative_qty")) != qty
            or ack.get("applied_broker_fill_ids") != [expected_id]
            or not native_buy_display_proven(native=raw, row=row, qty=qty, amount=amount)):
        return False
    try:
        derived = amount / Decimal(qty)
        native_float = float(derived)
        expected_price = Decimal(str(native_float))
        # Reproduce the persisted writer expression, not rounded stored
        # fill-display price or a generic amount epsilon. Reject ambiguity
        # large enough to affect even KRW-unit rounding.
        expected_notional = exact_decimal(native_float * qty)
        return (expected_notional is not None
                and exact_decimal(state.get("fill_price")) == expected_price
                and exact_decimal(ack.get("confirmed_fill_price")) == expected_price
                and 0 < abs(expected_notional - amount) < Decimal("0.5")
                and recorded == expected_notional)
    except (ValueError, OverflowError, InvalidOperation, ZeroDivisionError):
        return False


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
    position_amount_evidence = None
    if state:
        if exact_decimal(state.get("qty_accounted")) != qty or exact_decimal(state.get("pnl_accounted_qty")) != qty:
            return pending("NATIVE_CUMULATIVE_POSITION_QTY_CONFLICT")
        recorded = exact_decimal(state.get("pnl_accounted_notional"))
        if recorded != amount:
            if not _legacy_native_sell_float_projection_matches(
                    state=state, ack=ack, raw=raw, row=row, qty=qty,
                    amount=amount, recorded=recorded, expected_id=expected):
                return pending("NATIVE_CUMULATIVE_POSITION_AMOUNT_CONFLICT")
            position_amount_evidence = "EXACT_LEGACY_GROSS_FLOAT_PROJECTION"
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
    result = {"reason": None, "rule_version": VERSION, "qty": qty, "notional": str(amount),
              "cost_status": "WATERMARK_MATCHED" if applied else "FEES_TAX_UNVERIFIED"}
    if position_amount_evidence is not None:
        result["position_amount_evidence"] = position_amount_evidence
    return result
