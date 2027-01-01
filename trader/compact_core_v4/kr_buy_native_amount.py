"""Isolated native KR BUY receipt: exact original cumulative quantity/amount.

Follows dual-agent #486 native BUY evidence. The amount
comes from tot_ccld_amt, never the rounded avg_prvs display. Actual native
page authentication remains an adapter boundary, not something inferred here.
"""
from dataclasses import dataclass
from datetime import date, datetime
from zoneinfo import ZoneInfo
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_HALF_UP

from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import ExactKRCumulativeBuyObservation, SettlementConflict
from .buy_settlement_inbox import IsolatedBuySettlementInbox
from .kr_sell_native_amount import raw_rows_digest, _order_no, _exact_decimal, _capture_native_book, _CapturedNativeBook, _CapturedNativeRow
from .kr_ack_evidence import _qty


@dataclass(frozen=True)
class NativeKRBuyBook:
    account_scope: str
    trading_epoch_id: str
    original_date: date
    source: str
    verified: bool
    complete: bool
    query_id: str
    pages: int
    rows: tuple[dict,...]
    rows_sha256: str


def _capture_buy_record(book,broker_order_no):
    try:return _capture_native_book(book,NativeKRBuyBook).select(broker_order_no)
    except (ValueError,TypeError,KeyError,AttributeError,OverflowError) as exc:
        raise SettlementConflict("ISOLATED_KR_NATIVE_ORIGINAL_UNPROVEN") from exc


def native_kr_buy_observation(*, identity, symbol, attempt_id, client_key,
                              broker_order_no, requested_qty, book):
    """Pure original-book validation; does not prove a local ACK or apply money."""
    if not isinstance(attempt_id,str) or not attempt_id:
        raise SettlementConflict("ISOLATED_KR_NATIVE_ORIGINAL_UNPROVEN")
    record=_capture_buy_record(book,broker_order_no)
    return _native_kr_buy_observation_from_record(identity=identity,symbol=symbol,client_key=client_key,
        broker_order_no=broker_order_no,requested_qty=requested_qty,record=record)


def _native_kr_buy_observation_from_record(*,identity,symbol,client_key,broker_order_no,requested_qty,record):
    try:
        if type(record) is not _CapturedNativeRow:raise ValueError("private native book record")
        book=record.source
        if (not isinstance(identity,SemanticActionIdentity)
                or identity.env!="practice" or identity.market!="KR"
                or not ((identity.strategy_owner=="PB1" and symbol!="122630" and identity.action.upper().startswith("BUY_ENTRY:"))
                    or (identity.strategy_owner=="KR_INFINITE" and symbol=="122630"
                        and identity.action.startswith("BUY:KR_INFINITE:UNIT:") and identity.action_instance is None))
                or not isinstance(symbol,str) or len(symbol)!=6 or not symbol.isascii() or not symbol.isdecimal()
                or not isinstance(client_key,str) or not client_key
                or not isinstance(book,_CapturedNativeBook) or book.account_scope!=identity.account_id
                or book.trading_epoch_id!=identity.trading_epoch_id or type(identity.trade_date) is not date
                or book.original_date!=identity.trade_date or type(book.original_date) is not date
                or book.source!="kis_authenticated_order_book" or book.verified is not True or book.complete is not True
                or not isinstance(book.query_id,str) or not book.query_id or type(book.pages) is not int or book.pages<1
                or type(requested_qty) is not int or not 0<requested_qty<=2**31-1):
            raise ValueError("scope/source")
        odno=_order_no(broker_order_no)
        if odno!=broker_order_no:raise ValueError("canonical ACK number required")
        raw=record.raw()
        if _order_no(raw.get("odno"))!=odno:raise ValueError("original order identity")
        day=identity.trade_date.strftime("%Y%m%d")
        native_time=raw["ord_tmd"]
        if (raw.get("pdno")!=symbol or raw.get("ord_dt")!=day or raw.get("sll_buy_dvsn_cd")!="02"
                or not isinstance(native_time,str) or len(native_time)!=6 or not native_time.isascii() or not native_time.isdecimal()
                or raw.get("market")!="J"
                or any(raw.get(k) for k in ("ccld_no","trade_id","exec_id","_diag_stub","_stub","synthetic","is_synthetic","_kis_disabled"))):
            raise ValueError("native original identity")
        datetime.strptime(day+native_time,"%Y%m%d%H%M%S")
        ordered=_exact_decimal(raw["ord_qty"]);filled=_exact_decimal(raw["tot_ccld_qty"])
        amount=_exact_decimal(raw["tot_ccld_amt"]);display=_exact_decimal(raw["avg_prvs"])
        if (ordered!=requested_qty or not 0<filled<=ordered or filled!=filled.to_integral_value()
                or amount<=0 or amount!=amount.to_integral_value() or display<=0):
            raise ValueError("exact native economics")
        derived=amount/filled
        unit=Decimal(1).scaleb(min(0,display.normalize().as_tuple().exponent))
        if display not in (derived.quantize(unit,rounding=ROUND_DOWN),derived.quantize(unit,rounding=ROUND_HALF_UP)):
            raise ValueError("native displayed average incompatible with original amount")
        digest=raw_rows_digest((raw,))
        obs=ExactKRCumulativeBuyObservation("practice","KR",identity.account_id,identity.trading_epoch_id,
                identity.strategy_owner,identity.lifecycle_id,client_key,identity.trade_date,"KRX",odno,"BUY",
                requested_qty,int(filled),"KIS_ORDER_CUMULATIVE_ACTUAL",digest,"KRW",
                execution_price=amount/filled,cumulative_notional=amount)
    except (ValueError,TypeError,KeyError,InvalidOperation,OverflowError) as exc:
        raise SettlementConflict("ISOLATED_KR_NATIVE_ORIGINAL_UNPROVEN") from exc
    return obs


def linked_native_buy_book_proof(*,identity,symbol,obs,book):
    """Reverify the exact original book and supplied observation from one capture."""
    if not isinstance(obs,ExactKRCumulativeBuyObservation):
        raise SettlementConflict("ISOLATED_KR_NATIVE_ORIGINAL_UNPROVEN")
    record=_capture_buy_record(book,obs.broker_order_no)
    actual=_native_kr_buy_observation_from_record(identity=identity,symbol=symbol,client_key=obs.client_order_key,
        broker_order_no=obs.broker_order_no,requested_qty=obs.requested_qty,record=record)
    if actual!=obs:raise SettlementConflict("ISOLATED_KR_NATIVE_ORIGINAL_UNPROVEN")
    return _linked_native_buy_record_proof(identity=identity,symbol=symbol,obs=actual,record=record)


def _native_kr_buy_observation_and_proof(*,identity,symbol,attempt_id,client_key,broker_order_no,requested_qty,book):
    if not isinstance(attempt_id,str) or not attempt_id:
        raise SettlementConflict("ISOLATED_KR_NATIVE_ORIGINAL_UNPROVEN")
    record=_capture_buy_record(book,broker_order_no)
    obs=_native_kr_buy_observation_from_record(identity=identity,symbol=symbol,client_key=client_key,
        broker_order_no=broker_order_no,requested_qty=requested_qty,record=record)
    return obs,_linked_native_buy_record_proof(identity=identity,symbol=symbol,obs=obs,record=record)


def _linked_native_buy_record_proof(*,identity,symbol,obs,record):
    """Retain only the same selected exact raw row and complete source SHA."""
    book=record.source
    raw=record.raw()
    stable=dict(account=identity.account_id,epoch=identity.trading_epoch_id,date=identity.trade_date.isoformat(),
                symbol=symbol,broker_order_no=obs.broker_order_no,side="BUY",requested=obs.requested_qty,
                filled=obs.cumulative_qty,notional=str(int(obs.cumulative_notional)),row_digest=obs.evidence_digest)
    data=dict(stable=stable,row=dict(raw),source=book.source,query_id=book.query_id,pages=book.pages,
              book_rows_sha256=book.rows_sha256)
    return dict(data=data,digest=raw_rows_digest(data))


def verify_linked_native_buy_book(proof,*,identity,symbol,obs,ack,intent):
    """At both receive and drain check exact original ACK and economic row."""
    try:
        if not isinstance(obs,ExactKRCumulativeBuyObservation) or ack["native_receipt_digest"] is None:
            return False
        d=proof["data"];raw=d["row"];stamp=raw["ord_tmd"];day=identity.trade_date.strftime("%Y%m%d")
        submitted=datetime.fromisoformat(intent["submitted_at"]);received=datetime.fromisoformat(ack["native_received_at"])
        native_time=datetime.strptime(day+stamp,"%Y%m%d%H%M%S").replace(tzinfo=ZoneInfo("Asia/Seoul"))
        # Re-run the exact native observation decoder on the retained row.
        one=NativeKRBuyBook(identity.account_id,identity.trading_epoch_id,identity.trade_date,
            d["source"],True,True,d["query_id"],d["pages"],(raw,),raw_rows_digest((raw,)))
        decoded,one_proof=_native_kr_buy_observation_and_proof(identity=identity,symbol=symbol,attempt_id=intent["attempt_id"],
            client_key=intent["client_key"],broker_order_no=ack["broker_order_no"],requested_qty=intent["requested_qty"],book=one)
        expected=one_proof["data"]["stable"]
        filled=_qty(raw["tot_ccld_qty"]);remaining=_qty(raw["rmn_qty"]);cancelled=_qty(raw["cncl_cfrm_qty"]);rejected=_qty(raw["rjct_qty"])
        return (set(proof)=={"data","digest"} and set(d)=={"stable","row","source","query_id","pages","book_rows_sha256"}
                and proof["digest"]==raw_rows_digest(d) and d["stable"]==expected and decoded==obs
                and isinstance(d["book_rows_sha256"],str) and len(d["book_rows_sha256"])==64
                and all(x in "0123456789abcdef" for x in d["book_rows_sha256"])
                and intent["side"]=="BUY" and intent["order_type"]=="LIMIT" and raw["ord_dvsn_cd"]=="00"
                and _exact_decimal(raw["ord_unpr"])*1_000_000==intent["price_micros"]
                and submitted.replace(microsecond=0)<=native_time<=received
                and filled+remaining+cancelled+rejected==intent["requested_qty"])
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,SettlementConflict):
        return False


def receive_native_kr_buy(inbox, *, identity, symbol, attempt_id, client_key,
                           broker_order_no, requested_qty, book):
    """Native receipt requires the isolated inbox's durable matching ACK."""
    if not isinstance(inbox,IsolatedBuySettlementInbox):
        raise SettlementConflict("ISOLATED_KR_NATIVE_ORIGINAL_UNPROVEN")
    obs=native_kr_buy_observation(identity=identity,symbol=symbol,attempt_id=attempt_id,
        client_key=client_key,broker_order_no=broker_order_no,requested_qty=requested_qty,book=book)
    return inbox.receive(identity=identity,symbol=symbol,attempt_id=attempt_id,observation=obs,authoritative_fill=True)
