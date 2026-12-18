"""Isolated V4 candidate: one same-day, exact-scope query, never places orders."""
from collections.abc import Mapping
from datetime import date
from decimal import Decimal, InvalidOperation
from trader.kr.fill_evidence_inbox import native_economics, native_identity


def probe_partial_close(*, order, scope, day, stored_qty, stored_amount, query):
    if (not isinstance(day, date) or getattr(scope, "env", None) != "practice"
            or not isinstance(order, Mapping) or order.get("status") != "PARTIAL_FILLED"
            or order.get("side") != "SELL" or order.get("stage") != "CLOSE_POLICY"):
        return "NOT_ELIGIBLE", None
    try:
        ident = native_identity(order, scope, day)
        prior = Decimal(str(stored_amount))
        if (type(stored_qty) is not int or not 0 < stored_qty < ident["requested"]
                or not prior.is_finite() or prior <= 0):
            return "NOT_ELIGIBLE", None
    except (KeyError, AttributeError, TypeError, ValueError, InvalidOperation):
        return "NOT_ELIGIBLE", None
    try:
        date_arg = day.strftime("%Y%m%d")
        payload = query(start_date=date_arg, end_date=date_arg,
                        exact_symbol=ident["code"], exact_order_no=ident["odno"].zfill(10))
    except Exception:
        return "EVIDENCE_UNAVAILABLE", None
    if (not isinstance(payload, dict) or payload.get("rt_cd") != "0"
            or any(payload.get(k) for k in ("_diag_stub", "_stub", "_ccld_status", "_kis_disabled"))
            or not isinstance(payload.get("output1"), list)):
        return "EVIDENCE_UNAVAILABLE", None
    native = [(raw, native_economics(raw, ident)) for raw in payload["output1"]]
    exact = [(raw, economics) for raw, economics in native if economics is not None]
    if not exact:
        return "NO_POSITIVE_PROOF", None
    proof_by_qty = {}
    for _, (q, a) in exact:
        if q in proof_by_qty and proof_by_qty[q] != a:
            return "CONFLICT_OR_REGRESSION", None
        proof_by_qty[q] = a
    if stored_qty in proof_by_qty and proof_by_qty[stored_qty] != prior:
        return "CONFLICT_OR_REGRESSION", None
    proof_by_qty[stored_qty] = prior
    ordered = sorted(proof_by_qty.items())
    if any(b_amount <= a_amount for (_, a_amount), (_, b_amount) in zip(ordered, ordered[1:])):
        return "CONFLICT_OR_REGRESSION", None
    qty, amount = max((e for _, e in exact), key=lambda e: e[0])
    if qty == stored_qty and amount == prior:
        return "UNCHANGED_PENDING", None
    if qty <= stored_qty or amount <= prior:
        return "CONFLICT_OR_REGRESSION", None
    raw = next(row for row, e in exact if e == (qty, amount))
    return "POSITIVE_DELTA", {"scope": ident, "raw": raw, "delta_qty": qty - stored_qty,
                              "delta_amount": amount - prior}
