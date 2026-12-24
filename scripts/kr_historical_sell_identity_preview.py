"""Offline original SELL identity preview; no DB writes or broker submission.

Input must be a separately exported, account-bound original order/attempt
and original-date archived broker pages/complete amendment-cancel history.
It does not infer an order ID from a matching symbol, time or quantity.
A positive candidate is NOT settlement authorization; existing canonical
recovery still has to revalidate the original source and exact economics.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
from zoneinfo import ZoneInfo
from typing import Any

KST = ZoneInfo("Asia/Seoul")


def _time(value: Any) -> datetime:
    dt = datetime.fromisoformat(str(value))
    if dt.tzinfo is None:
        raise ValueError("UNZONED_TIME")
    return dt.astimezone(KST)


def _number(value: Any) -> str:
    s = str(value or "").strip()
    if not s.isascii() or not s.isdecimal() or int(s) <= 0 or len(s)>10:
        raise ValueError("INVALID_BROKER_IDENTITY")
    return s.zfill(10)


def _qty(value: Any) -> int:
    n = Decimal(str(value))
    if not n.is_finite() or n != n.to_integral_value() or n < 0:
        raise ValueError("INVALID_QUANTITY")
    return int(n)


def _blocked(reason: str, **context: Any) -> dict:
    return {"state":"EVIDENCE_INSUFFICIENT","reason":reason,
            "recovery_authorized":False,"resend_authorized":False,
            "proposed_db_change":None, **context}


class _ArchivedPages:
    """Exact replay of locally exported pages; has no transport client."""
    def __init__(self, pages: list[dict], day: date):
        self.pages = pages
        self.day = day.strftime("%Y%m%d")
        self.index = 0

    def inquire_daily_ccld(self, *, start_date, end_date, ctx_area_fk100, ctx_area_nk100):
        if self.index >= len(self.pages):
            raise ValueError("ORIGINAL_PAGE_MISSING")
        page = self.pages[self.index]
        self.index += 1
        if (start_date != self.day or end_date != self.day
                or page.get("request_cursor") != [ctx_area_fk100,ctx_area_nk100]):
            raise ValueError("ORIGINAL_PAGE_REQUEST_MISMATCH")
        response = page["response"]
        if any(response.get(k) for k in ("_stub","_diag_stub","synthetic","_kis_disabled")):
            raise ValueError("ORIGINAL_PAGE_NOT_NATIVE")
        return response


def preview(bundle: dict) -> dict:
    """Candidate only; no order, ledger, claim, position or P&L mutation."""
    from trader.kr.runtime_integrity_20260929 import _daily_ccld_all_pages_for_date
    from trader.kr.fill_evidence_inbox import native_identity, native_economics
    from trader.kr.recovery_scope_20261104 import KRRecoveryScope
    from trader.kr.us_profit_stage_journal import verified_native_tp_cancellation

    try:
        order=bundle["original_order"]
        attempt=bundle["retained_ack"]
        archive=bundle["original_day_archive"]
        if (order.get("env")!="practice" or order.get("strategy")!="pb1_pullback_close"
                or order.get("side")!="SELL" or order.get("status")!="UNRESOLVED_ACK"
                or order.get("code")=="122630" or order.get("acked_at")):
            return _blocked("ORIGINAL_UNRESOLVED_PB1_SELL_REQUIRED")
        fields=("order_id","client_order_key","account_key","trading_epoch_id",
                "portfolio_epoch_id","position_cycle_id","strategy","code","side")
        if (attempt.get("source")!="ORIGINAL_SUBMIT_RECEIPT"
                or any(not order.get(key) or attempt.get(key)!=order[key] for key in fields)):
            return _blocked("ACK_LINKAGE_SCOPE_UNPROVEN")
        requested=_qty(order["qty"])
        if requested<=0 or _qty(attempt["qty"])!=requested:
            return _blocked("ACK_LINKAGE_QUANTITY_UNPROVEN")
        submitted=_time(order["submitted_at"])
        received=_time(attempt["received_at"])
        if (attempt.get("submitted_at")!=order["submitted_at"]
                or received<submitted or received.date()!=submitted.date()):
            return _blocked("ACK_LINKAGE_TIME_UNPROVEN")
        day=submitted.date()
        if (archive.get("account_key")!=order["account_key"]
                or archive.get("trading_epoch_id")!=order["trading_epoch_id"]
                or archive.get("trade_date")!=day.isoformat()
                or archive.get("order_amend_cancel_history_complete") is not True
                or not isinstance(archive.get("order_amend_cancel_history"),list)):
            return _blocked("ORIGINAL_DAY_ACCOUNT_OR_ORDER_HISTORY_UNPROVEN")
        response=attempt["response"]
        if (str(response.get("rt_cd"))!="0"
                or any(response.get(k) for k in ("_stub","_diag_stub","synthetic","_kis_disabled"))):
            return _blocked("ORIGINAL_ACK_NOT_SUCCESSFUL_NATIVE")
        odno=_number(response["output"]["ODNO"])
        if any(order.get(k) and _number(order[k])!=odno for k in ("kis_odno","broker_order_id")):
            return _blocked("CONFLICTING_STORED_BROKER_IDENTITY")
        # Match the order identity from the explicitly linked original ACK,
        # not from coincidental similarity in the broker history.
        reader=_ArchivedPages(archive["pages"],day)
        pages=_daily_ccld_all_pages_for_date(reader,day)
        if reader.index!=len(reader.pages) or pages.get("_sep29_complete") is not True:
            return _blocked("ORIGINAL_PAGINATION_UNPROVEN")
        matches=[r for r in pages["output1"] if str(r.get("odno") or "").zfill(10)==odno]
        if len(matches)!=1:
            return _blocked("ORIGINAL_BROKER_ORDER_NOT_UNIQUE")
        row=matches[0]
        kind={"MARKET":"01","LIMIT":"00"}.get(order.get("ord_type"))
        native_time=datetime.strptime(day.strftime("%Y%m%d")+str(row["ord_tmd"]),"%Y%m%d%H%M%S").replace(tzinfo=KST)
        # Source timestamp may include subsecond; native order time is seconds.
        if (kind is None or row.get("ord_dvsn_cd")!=kind
                or native_time<submitted.replace(microsecond=0) or native_time>received
                or row.get("pdno")!=order["code"] or row.get("sll_buy_dvsn_cd")!="01"
                or row.get("ord_dt")!=day.strftime("%Y%m%d") or _qty(row["ord_qty"])!=requested):
            return _blocked("ORIGINAL_BROKER_ORDER_SCOPE_TYPE_TIME_MISMATCH")
        # The initial preview does not resolve correction chains. Keep a
        # related amendment/cancel or ambiguous history fenced, unless there
        # is a single original terminal zero-fill witness (validated below).
        related=[]
        for h in archive["order_amend_cancel_history"]:
            if not isinstance(h,dict) or not h.get("original_order_no"):
                return _blocked("ORIGINAL_ORDER_HISTORY_ROW_UNPROVEN")
            if _number(h["original_order_no"])==odno:
                related.append(h)
        if related:
            return _blocked("ORIGINAL_ORDER_AMEND_CANCEL_REQUIRES_CHAIN_REVIEW")
        identity=native_identity({**order,"kis_odno":odno},
            KRRecoveryScope("practice",order["account_key"],order["trading_epoch_id"]),day)
        economics=native_economics(row,identity)
        if economics is None:
            zero=verified_native_tp_cancellation(row,code=order["code"],
                broker_odno=odno,trade_date=day,requested_qty=requested,filled_qty=0)
            if zero is None or any(row.get(k) for k in ("_stub","_diag_stub","synthetic","trade_id","ccld_no")):
                return _blocked("ORIGINAL_NATIVE_ECONOMICS_UNPROVEN")
            economics=(0,Decimal(0))
        qty,amount=economics
        remaining=_qty(row["rmn_qty"])
        if remaining!=0:
            return _blocked("ORIGINAL_ORDER_STILL_HAS_LIVE_REMAINDER",
                            native_confirmed_qty=qty)
        # Positive partial cancellations require their own canonical settlement
        # chain. Do not automatically treat a partial fill as full settlement.
        if 0<qty<requested:
            return _blocked("PARTIAL_EXECUTION_REQUIRES_ORIGINAL_TERMINAL_CHAIN",
                            native_confirmed_qty=qty)
        if qty==requested and (_qty(row["cncl_cfrm_qty"])!=0 or _qty(row["rjct_qty"])!=0):
            return _blocked("CONFLICTING_TERMINAL_QUANTITY_FIELDS")
        if qty==0 and verified_native_tp_cancellation(row,code=order["code"],
                broker_odno=odno,trade_date=day,requested_qty=requested,filled_qty=0) is None:
            return _blocked("ZERO_FILL_NOT_TERMINAL_PROVEN")
        return {
            "state":"ORIGINAL_IDENTITY_AND_NATIVE_ECONOMICS_CANDIDATE",
            "native_confirmed_qty":qty,"native_notional_krw":str(amount),
            "original_requested_qty":requested,"original_trade_date":day.isoformat(),
            "scope":"EXACT_ORIGINAL_ORDER_FROM_EXPORTED_EVIDENCE",
            "proposed_order":"REVIEW_ORIGINAL_IDENTITY_AND_ECONOMICS_WITH_CANONICAL_RECOVERY",
            "proposed_fill":None,"proposed_claim":None,"proposed_position":None,"proposed_pnl":None,
            "requires_original_canonical_source_revalidation":True,
            "recovery_authorized":False,"resend_authorized":False,"proposed_db_change":None,
        }
    except (KeyError,TypeError,ValueError,InvalidOperation,RuntimeError,AttributeError,OverflowError):
        return _blocked("EXPORTED_EVIDENCE_UNPROVEN")


def main(argv=None) -> int:
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("exported_evidence_bundle",type=Path)
    args=parser.parse_args(argv)
    print(json.dumps(preview(json.loads(args.exported_evidence_bundle.read_text(encoding="utf-8"))),
                     ensure_ascii=False,indent=2))
    return 0


if __name__=="__main__":
    raise SystemExit(main())
