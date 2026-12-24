"""Read-only KIS native economic-fill evidence, order-scoped and source-aware.

Does not equate ACK, RECONCILED status, submitted quantity or an order-time
proxy with an individual execution. The writer persists KIS cumulative snapshots
under one stable KR_KIS_CUM identity; individual IDs must come from the broker.
"""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_HALF_UP
from hashlib import sha256
from zoneinfo import ZoneInfo
from typing import Any, Mapping
import json

NATIVE_CUMULATIVE = "KIS_ORDER_CUMULATIVE_EXECUTION"
NATIVE_INDIVIDUAL = "KIS_INDIVIDUAL_EXECUTION"
SUPPORTED = frozenset((NATIVE_CUMULATIVE, NATIVE_INDIVIDUAL))


def _obj(value: Any) -> dict:
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, str):
        try:
            item = json.loads(value)
            return item if isinstance(item, dict) else {}
        except (ValueError, TypeError):
            pass
    return {}


def _positive_int(value: Any) -> int:
    if isinstance(value, bool):
        return 0
    try:
        number = Decimal(str(value))
        if not number.is_finite() or number <= 0 or number != number.to_integral_value():
            return 0
        return int(number)
    except (InvalidOperation, ValueError, TypeError):
        return 0


def _price(value: Any) -> bool:
    try:
        number = Decimal(str(value))
        return number.is_finite() and number > 0
    except (InvalidOperation, ValueError, TypeError):
        return False


def _odno(value: Any) -> str:
    s = str(value or "").strip()
    return s.lstrip("0") if s.isascii() and s.isdecimal() and int(s) > 0 else ""


def _scope_missing(order: Mapping[str, Any]) -> list[str]:
    needed = ("order_id", "env", "strategy", "market", "code",
              "trading_epoch_id", "portfolio_epoch_id", "position_cycle_id")
    missing = [key for key in needed if not str(order.get(key) or "").strip()]
    if not _odno(order.get("kis_odno")):
        missing.append("kis_odno")
    return missing


def _money(value: Any) -> Decimal | None:
    if isinstance(value, bool):
        return None
    try:
        amount = Decimal(str(value))
        return amount if amount.is_finite() and amount >= 0 else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def _exact_buy_audit_amount(order, row, native, *, verified_account, applied):
    """Only auditor-supplied current-account scope may use the exact pair.

    This is read-only proof of recorded economic quantity/amount. It cannot
    authorize historical recovery, reallocation or a price/cost correction.
    """
    if (order.get("env") != "practice" or order.get("strategy") != "pb1_pullback_close"
            or order.get("side") != "BUY" or not verified_account):
        return "CUMULATIVE_AUDIT_SCOPE_UNVERIFIED", None
    from trader.account_state import get_account_key
    if (verified_account != get_account_key(env="practice")
            or "unknown" in verified_account.split(":")):
        return "CUMULATIVE_AUDIT_SCOPE_UNVERIFIED", None
    code, odno = str(order.get("code") or ""), str(order.get("kis_odno") or "")
    if len(code) != 6 or not code.isascii() or not code.isdigit() or not _odno(odno):
        return "CUMULATIVE_AUDIT_SCOPE_UNVERIFIED", None
    try:
        at = order.get("submitted_at") or order.get("created_at")
        if isinstance(at, str):
            at = datetime.fromisoformat(at.replace("Z", "+00:00"))
        if at.tzinfo is None or at.utcoffset() is None:
            return "CUMULATIVE_AUDIT_DATE_UNVERIFIED", None
        day = at.astimezone(ZoneInfo("Asia/Seoul")).strftime("%Y%m%d")
    except (TypeError, ValueError, AttributeError):
        return "CUMULATIVE_AUDIT_DATE_UNVERIFIED", None
    proof = f"KR_KIS_CUM:{sha256(verified_account.encode()).hexdigest()}:{day}:{odno}:{code}:BUY"
    meta = _obj(row.get("fill_meta_json"))
    if (row.get("broker_fill_id") != proof or row.get("trade_id") != proof
            or meta.get("fill_source") != "daily_ccld_order_cumulative"
            or str(native.get("ord_dt") or "") != day
            or str(native.get("odno") or "") != odno
            or str(native.get("pdno") or "") != code
            or str(native.get("sll_buy_dvsn_cd") or "") != "02"):
        return "CUMULATIVE_AUDIT_NATIVE_IDENTITY_UNVERIFIED", None
    qty, amount = _positive_int(native.get("tot_ccld_qty")), _money(native.get("tot_ccld_amt"))
    if (not qty or qty != _positive_int(row.get("qty")) or qty > _positive_int(order.get("qty"))
            or amount is None or amount <= 0 or amount != amount.to_integral_value()):
        return "CUMULATIVE_AUDIT_AMOUNT_INVALID", None
    ack = _obj(order.get("response_json"))
    if (_positive_int(ack.get("confirmed_fill_qty")) != qty
            or _money(ack.get("confirmed_fill_notional")) != amount):
        return "CUMULATIVE_AUDIT_ORDER_WATERMARK_CONFLICT", None
    if ack.get("broker_cumulative_evidence_type") != NATIVE_CUMULATIVE:
        from trader.kr.native_cumulative_amount import legacy_buy_marker_bound, native_buy_display_proven
        if not legacy_buy_marker_bound(order, proof, qty, amount):
            return "CUMULATIVE_AUDIT_ORDER_WATERMARK_CONFLICT", None
        if not native_buy_display_proven(native, row, qty, amount):
            return "CUMULATIVE_AUDIT_DISPLAY_PRICE_UNVERIFIED", None
    # A broker total, not the displayed average, is the monetary authority.
    # Still require the stored price to be the documented broker display or
    # the exact derived average (binary float representation of that value).
    derived = amount / Decimal(qty)
    displayed = _money(native.get("avg_prvs"))
    price = _money(row.get("price"))
    if (ack.get("broker_cumulative_evidence_type") == NATIVE_CUMULATIVE
            and price not in (derived, Decimal(str(float(derived))))):
        try:
            unit = Decimal(1).scaleb(displayed.as_tuple().exponent)
            display_matches = (displayed > 0 and price == displayed
                               and displayed in (derived.quantize(unit, rounding=ROUND_DOWN),
                                                 derived.quantize(unit, rounding=ROUND_HALF_UP)))
        except (AttributeError, InvalidOperation, ValueError, OverflowError):
            display_matches = False
        if not display_matches:
            return "CUMULATIVE_AUDIT_DISPLAY_PRICE_UNVERIFIED", None
    applied = _obj(applied)
    if _positive_int(applied.get("qty")) != qty or _money(applied.get("notional")) != amount:
        return "CUMULATIVE_AUDIT_POSITION_WATERMARK_CONFLICT", None
    for cost in ("fee", "tax"):
        observed = _money(row.get(cost))
        if observed is None or _money(applied.get(cost)) != observed:
            return "CUMULATIVE_AUDIT_COST_WATERMARK_CONFLICT", None
    return None, amount


def summarize_native_order(order: Mapping[str, Any], rows: list[dict], *,
                           verified_audit_account: str | None = None,
                           applied_buy_watermark: Mapping[str, Any] | None = None) -> dict:
    """Prove quantity independently for ONE KIS order; never sum order qty.

    Quantity of an order-cumulative row is the latest observed watermark;
    individual trade rows are deduplicated by exact native trade id. Mixed
    sources and identity collisions remain unproven rather than double-counted.
    """
    issues: set[str] = set()
    missing = _scope_missing(order)
    if missing:
        issues.add("ORDER_SCOPE_INCOMPLETE:" + ",".join(sorted(missing)))
    if not str(order.get("side") or "") in ("BUY", "SELL"):
        issues.add("ORDER_SIDE_INVALID")
    requested = _positive_int(order.get("qty"))
    if not requested:
        issues.add("ORDER_REQUEST_QTY_INVALID")
    related = [row for row in rows
               if str(row.get("order_id") or "") == str(order.get("order_id") or "")
               and str(row.get("order_id") or "").strip()]
    cum: dict[str, list[dict]] = {}
    indiv: dict[str, dict] = {}
    time_quality = "NO_FILL"
    observed_time_quality: set[str] = set()
    fill_notional = Decimal("0")
    exact_audit_amount = None
    for row in related:
        bad = []
        for key in ("env", "code", "market", "side", "trading_epoch_id",
                    "portfolio_epoch_id", "position_cycle_id"):
            if not str(row.get(key) or "").strip():
                bad.append(key + ":MISSING")
            elif str(row.get(key)) != str(order.get(key)):
                bad.append(key + ":MISMATCH")
        if not _odno(row.get("kis_odno")) or _odno(row.get("kis_odno")) != _odno(order.get("kis_odno")):
            bad.append("kis_odno:MISMATCH_OR_MISSING")
        if bad:
            issues.add("FILL_IDENTITY_INVALID:" + ",".join(sorted(bad)))
            continue
        meta = _obj(row.get("fill_meta_json"))
        kind = str(meta.get("evidence_kind") or "")
        if kind not in SUPPORTED:
            issues.add("FILL_NATIVE_EVIDENCE_KIND_UNPROVEN")
            continue
        qty = _positive_int(row.get("qty"))
        if not qty or not _price(row.get("price")):
            issues.add("FILL_PRICE_OR_QTY_INVALID")
            continue
        if not row.get("filled_at"):
            issues.add("FILL_EXECUTION_TIME_MISSING")
            continue
        try:
            fill_notional += Decimal(str(row.get("price"))) * Decimal(qty)
        except (ValueError, TypeError, InvalidOperation):
            issues.add("FILL_NOTIONAL_INVALID")
            continue
        source = str(meta.get("filled_at_source") or meta.get("filled_at_confidence") or "")
        # Only a *validated* native economic fill may attest its timestamp.
        # A broker ACK, malformed or rejected fill must never upgrade the
        # time quality of an otherwise order-time-proxy-only execution.
        time_source_quality = (
            "NATIVE_EXECUTION_TIMESTAMP" if source == "KIS_EXECUTION_TIMESTAMP"
            else "ORDER_TIME_PROXY_OR_UNKNOWN"
        )
        if kind == NATIVE_CUMULATIVE:
            raw = _obj(row.get("raw_json"))
            native = _obj(raw.get("kis_response")) or raw
            source_qty = _positive_int(native.get("tot_ccld_qty"))
            source_amount = native.get("tot_ccld_amt")
            if not source_qty or not _price(source_amount):
                issues.add("CUMULATIVE_NATIVE_QTY_OR_NOTIONAL_MISSING")
                continue
            if source_qty != qty:
                issues.add("CUMULATIVE_QTY_CONFLICT_WITH_ORIGINAL_KIS")
                continue
            display_conflict = abs(Decimal(str(source_amount)) - Decimal(str(row.get("price"))) * Decimal(qty)) > Decimal("0.50")
            scoped_buy_audit = (verified_audit_account is not None
                                and order.get("env") == "practice"
                                and order.get("strategy") == "pb1_pullback_close"
                                and order.get("side") == "BUY")
            ack = _obj(order.get("response_json"))
            native_ack = ack.get("broker_cumulative_evidence_type") == NATIVE_CUMULATIVE
            legacy_null = ("broker_cumulative_evidence_type" in ack
                           and ack["broker_cumulative_evidence_type"] is None
                           and applied_buy_watermark)
            # Do not broadly recategorize legacy quantity-only proofs. The
            # exact lane is mandatory for a rounded-price exception or an
            # existing modern position watermark. A modern ACK disagreement
            # remains a conflict even when the displayed price happens to
            # multiply to the raw total.
            if scoped_buy_audit and (display_conflict or (native_ack and applied_buy_watermark) or legacy_null):
                if len(related) != 1:
                    issues.add("CUMULATIVE_AUDIT_MIXED_OR_DUPLICATE")
                    continue
                error, exact_audit_amount = _exact_buy_audit_amount(
                    order, row, native, verified_account=verified_audit_account,
                    applied=applied_buy_watermark,
                )
                if error:
                    issues.add(error)
                    continue
            elif scoped_buy_audit and native_ack:
                if (_positive_int(ack.get("confirmed_fill_qty")) != qty
                        or _money(ack.get("confirmed_fill_notional")) != _money(source_amount)):
                    issues.add("CUMULATIVE_AUDIT_ORDER_WATERMARK_CONFLICT")
                    continue
                if any(_money(row.get(cost)) not in (None, Decimal("0")) for cost in ("fee", "tax")):
                    issues.add("CUMULATIVE_AUDIT_COST_WATERMARK_CONFLICT")
                    continue
            elif display_conflict:
                issues.add("CUMULATIVE_NOTIONAL_CONFLICT_WITH_ORIGINAL_KIS")
                continue
            proof_id = str(row.get("broker_fill_id") or row.get("trade_id") or "")
            if not proof_id or not proof_id.startswith("KR_KIS_CUM:"):
                issues.add("CUMULATIVE_WATERMARK_KEY_MISSING")
                continue
            cum.setdefault(proof_id, []).append(row)
            observed_time_quality.add(time_source_quality)
        else:
            proof_id = str(row.get("broker_fill_id") or row.get("trade_id") or "")
            if not proof_id or proof_id.startswith("KR_KIS_CUM:"):
                issues.add("NATIVE_INDIVIDUAL_TRADE_ID_MISSING")
                continue
            old = indiv.get(proof_id)
            if old and (_positive_int(old.get("qty")) != qty
                        or str(old.get("price")) != str(row.get("price"))
                        or str(old.get("filled_at")) != str(row.get("filled_at"))):
                issues.add("CONFLICTING_BROKER_TRADE_ID")
                continue
            indiv[proof_id] = row
            observed_time_quality.add(time_source_quality)
    if "ORDER_TIME_PROXY_OR_UNKNOWN" in observed_time_quality:
        time_quality = "ORDER_TIME_PROXY_OR_UNKNOWN"
    elif "NATIVE_EXECUTION_TIMESTAMP" in observed_time_quality:
        time_quality = "NATIVE_EXECUTION_TIMESTAMP"
    if len(cum) > 1:
        issues.add("MULTIPLE_CUMULATIVE_PROOF_IDS_SAME_ORDER")
    for proof_rows in cum.values():
        if len(proof_rows) > 1 and all(x.get("created_at") for x in proof_rows):
            latest = max(proof_rows, key=lambda x: str(x.get("created_at")))
            if _positive_int(latest.get("qty")) != max(_positive_int(x.get("qty")) for x in proof_rows):
                issues.add("CUMULATIVE_WATERMARK_REGRESSION")
    if cum and indiv:
        issues.add("MIXED_CUMULATIVE_AND_INDIVIDUAL_FILL_PROOF")
    watermark = 0
    for proof_rows in cum.values():
        valid_qty = [_positive_int(x.get("qty")) for x in proof_rows]
        watermark = max(watermark, max(valid_qty, default=0))
        # A single cumulative proof identity can have watermark revisions.
        # A duplicated row is not a second execution. If two disagree on
        # the same recorded_at, evidence ordering must be investigated.
        by_time: dict[str, set[int]] = {}
        for row in proof_rows:
            ts = str(row.get("created_at") or row.get("updated_at") or "")
            if ts:
                by_time.setdefault(ts, set()).add(_positive_int(row.get("qty")))
        if any(len(v) > 1 for v in by_time.values()):
            issues.add("CONFLICTING_CUMULATIVE_WATERMARK_TIMESTAMP")
    cum_qty = watermark if len(cum) == 1 else 0
    individual_qty = sum(_positive_int(row.get("qty")) for row in indiv.values())
    qty = (cum_qty if cum else individual_qty) if not (cum and indiv) else None
    if any(x.startswith("ORDER_SCOPE_INCOMPLETE") or x.startswith("FILL_IDENTITY_INVALID") for x in issues):
        qty = None
    if ("CONFLICTING_BROKER_TRADE_ID" in issues or "MULTIPLE_CUMULATIVE_PROOF_IDS_SAME_ORDER" in issues
            or "CUMULATIVE_WATERMARK_REGRESSION" in issues
            or any(x.startswith("CUMULATIVE_") and x not in ("CUMULATIVE_WATERMARK_REGRESSION",)
                   for x in issues)):
        qty = None
    if qty is not None and requested and qty > requested:
        issues.add("KIS_FILL_EXCEEDS_ORDER_REQUEST")
        qty = None
    if qty is None:
        evidence_status = "CONFLICT"
    elif qty == 0:
        evidence_status = "UNPROVEN"
        issues.add("ORIGINAL_NATIVE_PRICED_FILL_NOT_FOUND")
    elif time_quality != "NATIVE_EXECUTION_TIMESTAMP":
        evidence_status = "ECONOMIC_PROOF_TIMESTAMP_PROXY"
    else:
        evidence_status = "ECONOMIC_AND_TIMESTAMP_PROVEN"
    return {
        "order_id": order.get("order_id"), "side": order.get("side"),
        "submitted_qty": requested, "proven_filled_qty": qty,
        "remaining_unfilled_qty": (requested - qty if qty is not None else None),
        "evidence_status": evidence_status, "time_quality": time_quality,
        "cumulative_watermark": cum_qty, "individual_unique_qty": individual_qty,
        "native_fill_rows": len(related),
        "native_exact_buy_notional": str(exact_audit_amount) if qty is not None and exact_audit_amount is not None else None,
        "native_amount_rule": "ORIGINAL_KIS_PAIR_ORDER_POSITION_WATERMARK_V1" if qty is not None and exact_audit_amount is not None else None,
        "issues": sorted(issues), "source": "STORED_KIS_EVIDENCE_NOT_FRESH_BROKER_CALL",
    }
