"""Read-only broker/ledger PREP exclusions for immutable KR STANDARD new entries.

Not a positive entry authorization: all final capital, quote, risk, strategy,
owner, order, position and execution checks run again at the canonical BUY.
An unavailable broker balance or durable order lookup FAILS CLOSED at PREP.
"""
from __future__ import annotations

from typing import Any

from trader.account_state import get_account_key
from trader.kr.entry_priority_queue import _code


def collect_prep_eligibility(*, env: str, account_scope: str,
                             engine: Any, kis: Any = None) -> dict:
    if env != "practice" or not account_scope.startswith("practice:"):
        return {"verified": False, "reason": "NON_PRACTICE_SCOPE"}
    try:
        from trader.kis_wrapper import KisAPI
        from trader.db.repos import OrdersRepo
        client = kis if kis is not None else KisAPI(kis_env="practice")
        if get_account_key(env="practice", kis=client) != account_scope:
            return {"verified": False, "reason": "BROKER_ACCOUNT_SCOPE_MISMATCH"}
        balance = client.inquire_balance_all()
        if (not isinstance(balance, dict)
                or balance.get("_stub") or balance.get("_diag_stub")
                or not isinstance(balance.get("output1"), list)
                or not balance.get("output2")):
            return {"verified": False, "reason": "BROKER_BALANCE_UNVERIFIED"}
        if (str(balance.get("rt_cd", "0")) != "0"
                or str(balance.get("ctx_area_fk100") or "").strip()
                or str(balance.get("ctx_area_nk100") or "").strip()):
            return {"verified": False, "reason": "BROKER_BALANCE_PAGINATION_OR_STATUS_UNVERIFIED"}
        summary = balance.get("output2")
        summary = summary[0] if isinstance(summary, list) and summary else summary
        if not isinstance(summary, dict) or not any(
            k in summary for k in ("dnca_tot_amt", "scts_evlu_amt",
                                   "pchs_amt_smtl_amt", "tot_evlu_amt")
        ):
            return {"verified": False, "reason": "BROKER_BALANCE_SUMMARY_UNVERIFIED"}
        held = set()
        for row in balance["output1"]:
            if not isinstance(row, dict):
                return {"verified": False, "reason": "BROKER_POSITION_BAD_ROW"}
            qty = row.get("hldg_qty")
            if qty is None:
                return {"verified": False, "reason": "BROKER_POSITION_QTY_UNVERIFIED"}
            quantity = int(str(qty).replace(",", ""))
            if quantity < 0:
                return {"verified": False, "reason": "BROKER_POSITION_QTY_INVALID"}
            if quantity > 0:
                code = _code(row.get("pdno") or row.get("code"))
                if not code:
                    return {"verified": False, "reason": "BROKER_POSITION_CODE_INVALID"}
                held.add(code)
        orders = OrdersRepo(engine).get_open_orders(
            "practice", side="BUY", include_stale=True, fail_open=False)
        if not isinstance(orders, list):
            return {"verified": False, "reason": "LEDGER_ORDERS_UNVERIFIED"}
        outstanding = set()
        for order in orders:
            if not isinstance(order, dict):
                return {"verified": False, "reason": "LEDGER_ORDER_BAD_ROW"}
            code = _code(order.get("code"))
            if not code:
                return {"verified": False, "reason": "LEDGER_ORDER_CODE_UNVERIFIED"}
            outstanding.add(code)
        return {
            "verified": True,
            "reason": "KIS_PRACTICE_BALANCE_AND_DURABLE_OPEN_BUY_READ",
            "excluded_codes": sorted(held | outstanding | {"122630"}),
            "held_codes": sorted(held),
            "open_buy_codes": sorted(outstanding),
            "account_scope_hash_only": True,
            "is_order_authorization": False,
        }
    except Exception as exc:
        return {"verified": False, "reason": "PREP_ELIGIBILITY_" + type(exc).__name__}
