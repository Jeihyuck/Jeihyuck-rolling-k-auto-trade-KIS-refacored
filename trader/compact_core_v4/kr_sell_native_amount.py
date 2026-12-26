"""Isolated native KR SELL receipt: exact original cumulative quantity/amount.

Follows dual-agent #479 and fill_evidence_inbox.native_economics. The amount
comes from tot_ccld_amt, never the rounded avg_prvs display. Actual native
page authentication remains an adapter boundary, not something inferred here.
"""
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import json

from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import ExactKRCumulativeSellObservation, SettlementConflict
from .settlement_inbox import IsolatedSettlementInbox


def raw_rows_digest(rows):
    return sha256(json.dumps(rows,sort_keys=True,separators=(",",":"),allow_nan=False).encode()).hexdigest()


def _order_no(value):
    if not isinstance(value,str) or not value.isascii() or not value.isdecimal() or not 1<=len(value)<=10 or int(value)<=0:
        raise ValueError("native order number")
    return value.zfill(10)


def _exact_decimal(value):
    if type(value) not in (str,int):
        raise ValueError("native exact value")
    n=Decimal(str(value))
    if not n.is_finite() or n<0 or n>=Decimal("1e16"):raise ValueError("native decimal")
    return n


@dataclass(frozen=True)
class NativeKRSellBook:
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


def native_kr_book_proof(*,identity,symbol,obs,book):
    """Separate provenance from receipt identity; repeated books keep one receipt."""
    stable=dict(source="kis_authenticated_order_book",account=identity.account_id,
        epoch=identity.trading_epoch_id,date=identity.trade_date.isoformat(),
        symbol=symbol,broker_order_no=obs.broker_order_no,side="SELL",
        requested=obs.requested_qty,filled=obs.cumulative_qty,
        cumulative_notional=str(int(obs.cumulative_notional)),row_digest=obs.evidence_digest)
    data=dict(stable=stable,query_id=book.query_id,pages=book.pages,book_rows_sha256=book.rows_sha256)
    return dict(data=data,digest=raw_rows_digest(data))


def verify_native_kr_book_proof(proof,*,body):
    """Verify the durable exact-book witness without accepting caller-only fills."""
    try:
        data=proof["data"];stable=data["stable"];obs=body["observation"];ident=body["identity"]
        exact=dict(source="kis_authenticated_order_book",account=ident["account_id"],
                 epoch=ident["trading_epoch_id"],date=ident["trade_date"],
                 symbol=body["symbol"],broker_order_no=obs["broker_order_no"],side="SELL",
                 requested=obs["requested_qty"],filled=obs["cumulative_qty"],
                 cumulative_notional=obs["cumulative_notional"],row_digest=obs["evidence_digest"])
        return (set(proof)=={"data","digest"} and set(data)=={"stable","query_id","pages","book_rows_sha256"}
                and proof["digest"]==raw_rows_digest(data) and stable==exact
                and isinstance(data["query_id"],str) and bool(data["query_id"])
                and type(data["pages"]) is int and data["pages"]>=1
                and isinstance(data["book_rows_sha256"],str) and len(data["book_rows_sha256"])==64
                and all(x in "0123456789abcdef" for x in data["book_rows_sha256"]))
    except (ValueError,TypeError,KeyError,AttributeError):
        return False


def receive_native_kr_sell(inbox, *, identity, symbol, attempt_id, client_key,
                           broker_order_no, requested_qty, book):
    """Validate original source and receive exact amount through native inbox.

    Existing inbox requires a durable matching original ACK, reservation,
    account/epoch/owner/cycle and exact client key. No original ACK discovery,
    cancellation, position correction, KIS call, or real order authority.
    """
    try:
        if (not isinstance(inbox,IsolatedSettlementInbox) or not isinstance(identity,SemanticActionIdentity)
                or identity.env!="practice" or identity.market!="KR" or identity.strategy_owner!="PB1"
                or not isinstance(symbol,str) or len(symbol)!=6 or not symbol.isascii() or not symbol.isdecimal() or symbol=="122630"
                or any(not isinstance(x,str) or not x for x in (attempt_id,client_key))
                or not isinstance(book,NativeKRSellBook) or book.account_scope!=identity.account_id
                or book.trading_epoch_id!=identity.trading_epoch_id or type(identity.trade_date) is not date
                or book.original_date!=identity.trade_date or type(book.original_date) is not date
                or book.source!="kis_authenticated_order_book" or book.verified is not True or book.complete is not True
                or not isinstance(book.query_id,str) or not book.query_id or type(book.pages) is not int or book.pages<1
                or not isinstance(book.rows,tuple) or not all(isinstance(r,dict) for r in book.rows)
                or book.rows_sha256!=raw_rows_digest(book.rows)
                or type(requested_qty) is not int or not 0<requested_qty<=2**31-1):
            raise ValueError("scope/source")
        odno=_order_no(broker_order_no)
        if odno!=broker_order_no:raise ValueError("canonical ACK number required")
        matches=[r for r in book.rows if _order_no(r.get("odno"))==odno]
        if len(matches)!=1:raise ValueError("original order uniqueness")
        raw=matches[0]
        day=identity.trade_date.strftime("%Y%m%d")
        native_time=raw["ord_tmd"]
        if (raw.get("pdno")!=symbol or raw.get("ord_dt")!=day or raw.get("sll_buy_dvsn_cd")!="01"
                or not isinstance(native_time,str) or len(native_time)!=6 or not native_time.isascii() or not native_time.isdecimal()
                or raw.get("market")!="J"
                or any(raw.get(k) for k in ("ccld_no","trade_id","exec_id","_diag_stub","_stub","synthetic","is_synthetic","_kis_disabled"))):
            raise ValueError("native original identity")
        datetime.strptime(day+native_time,"%Y%m%d%H%M%S")
        ordered=_exact_decimal(raw["ord_qty"]);filled=_exact_decimal(raw["tot_ccld_qty"])
        amount=_exact_decimal(raw["tot_ccld_amt"]);display=_exact_decimal(raw["avg_prvs"])
        if (ordered!=requested_qty or not 0<filled<=ordered or filled!=filled.to_integral_value()
                or amount<=0 or amount!=amount.to_integral_value() or display<=0
                or abs(amount/filled-display)>max(Decimal("1"),display*Decimal("0.001"))):
            raise ValueError("exact native economics")
        digest=raw_rows_digest((raw,))
        obs=ExactKRCumulativeSellObservation("practice","KR",identity.account_id,identity.trading_epoch_id,
                identity.strategy_owner,identity.lifecycle_id,client_key,identity.trade_date,"KRX",odno,"SELL",
                requested_qty,int(filled),"KIS_ORDER_CUMULATIVE_ACTUAL",digest,"KRW",
                execution_price=amount/filled,cumulative_notional=amount)
    except (ValueError,TypeError,KeyError,InvalidOperation,OverflowError) as exc:
        raise SettlementConflict("ISOLATED_KR_NATIVE_ORIGINAL_UNPROVEN") from exc
    return inbox.receive(identity=identity,symbol=symbol,attempt_id=attempt_id,observation=obs,authoritative_fill=True,
        _native_kr_book_proof=native_kr_book_proof(identity=identity,symbol=symbol,obs=obs,book=book))
