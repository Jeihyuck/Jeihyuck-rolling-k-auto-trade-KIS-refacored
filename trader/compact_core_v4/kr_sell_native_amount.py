"""Isolated native KR SELL receipt: exact original cumulative quantity/amount.

Follows dual-agent #479 and fill_evidence_inbox.native_economics. The amount
comes from tot_ccld_amt, never the rounded avg_prvs display. Actual native
page authentication remains an adapter boundary, not something inferred here.
"""
from dataclasses import dataclass
from datetime import date, datetime
from zoneinfo import ZoneInfo
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import json

from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import ExactKRCumulativeSellObservation, SettlementConflict
from .settlement_inbox import IsolatedSettlementInbox


def _canonical_native_bytes(rows):
    return json.dumps(rows,sort_keys=True,separators=(",",":"),allow_nan=False).encode()


def raw_rows_digest(rows):
    return sha256(_canonical_native_bytes(rows)).hexdigest()


_NATIVE_JSON_SCALARS=(str,int,float,bool,type(None))


def _copy_native_value(value):
    """Copy only exact JSON values; no custom copy or conversion callbacks."""
    t=type(value)
    if t in _NATIVE_JSON_SCALARS:return value
    if t is dict:return _copy_native_object(value)
    if t is list:
        private=value.copy()
        for i,v in enumerate(private):
            if type(v) not in _NATIVE_JSON_SCALARS:private[i]=_copy_native_value(v)
        return private
    raise ValueError("unsupported native JSON value")


def _copy_native_object(value):
    if type(value) is not dict:raise ValueError("native JSON object")
    private=value.copy()
    for key,v in private.items():
        if type(key) is not str:raise ValueError("native JSON key")
        if type(v) not in _NATIVE_JSON_SCALARS:private[key]=_copy_native_value(v)
    return private


def _copy_native_rows(rows):
    if type(rows) is not tuple:raise ValueError("native book JSON rows")
    return tuple(_copy_native_object(row) for row in rows)


@dataclass(frozen=True)
class _CapturedNativeBook:
    account_scope: str
    trading_epoch_id: str
    original_date: date
    source: str
    verified: bool
    complete: bool
    query_id: str
    pages: int
    rows_sha256: str
    canonical: bytes


@dataclass(frozen=True)
class _CapturedNativeRow:
    source: _CapturedNativeBook
    canonical: bytes

    def raw(self):
        return json.loads(self.canonical)


class _NativeBookSelectionError(ValueError):
    pass


def _select_native_record(source,private_rows,broker_order_no):
    """Only the personally captured, deep-owned exact JSON tree is inspected."""
    matched=[r for r in private_rows if _order_no(r.get("odno"))==broker_order_no]
    if len(matched)!=1:raise ValueError("original order uniqueness")
    return _CapturedNativeRow(source,_canonical_native_bytes(matched[0]))


def _capture_native_book(book,expected_type,broker_order_no):
    """One privately owned source snapshot and exact SHA, no external row aliases.

    The transient built-in deep copy is never exposed or mutated after capture.
    Serialize immutable canonical bytes, verify the original whole-book SHA,
    select from that identical isolated tree, and return immutable row bytes
    only. No whole-book reparse or caller-owned row survives the call.
    """
    if not isinstance(book,expected_type):raise ValueError("native book type")
    try:
        meta=(book.account_scope,book.trading_epoch_id,book.original_date,book.source,
              book.verified,book.complete,book.query_id,book.pages,book.rows_sha256)
        if (any(type(meta[i]) is not str for i in (0,1,3,6,8))
                or type(meta[2]) is not date or type(meta[4]) is not bool or type(meta[5]) is not bool
                or type(meta[7]) is not int):raise ValueError("native book metadata")
        private_rows=_copy_native_rows(book.rows)
        canonical=_canonical_native_bytes(private_rows)
        if sha256(canonical).hexdigest()!=meta[-1]:raise ValueError("native book SHA")
        captured=_CapturedNativeBook(*meta,canonical)
    except (RuntimeError,TypeError,ValueError,OverflowError,AttributeError) as exc:
        raise ValueError("native book capture unproven") from exc
    try:return _select_native_record(captured,private_rows,broker_order_no)
    except (RuntimeError,TypeError,ValueError,KeyError,AttributeError,OverflowError) as exc:
        raise _NativeBookSelectionError("native book canonical record unproven") from exc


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


def native_kr_book_proof(*,identity,symbol,obs,book,raw=None):
    """Separate provenance from receipt identity; repeated books keep one receipt."""
    stable=dict(source="kis_authenticated_order_book",account=identity.account_id,
        epoch=identity.trading_epoch_id,date=identity.trade_date.isoformat(),
        symbol=symbol,broker_order_no=obs.broker_order_no,side="SELL",
        requested=obs.requested_qty,filled=obs.cumulative_qty,
        cumulative_notional=str(int(obs.cumulative_notional)),row_digest=obs.evidence_digest)
    data=dict(stable=stable,query_id=book.query_id,pages=book.pages,book_rows_sha256=book.rows_sha256)
    if raw is not None:data["row"]=dict(raw)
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
        native_kodex=(ident["strategy_owner"]=="KR_INFINITE" and body["symbol"]=="122630"
                      and ident["action"] in ("SELL:KR_INFINITE:INITIAL_EXIT","SELL:KR_INFINITE:FINAL_EXIT"))
        expected_fields={"stable","query_id","pages","book_rows_sha256"}|({"row"} if native_kodex else set())
        return (set(proof)=={"data","digest"} and set(data)==expected_fields
                and (not native_kodex or raw_rows_digest((data["row"],))==obs["evidence_digest"])
                and proof["digest"]==raw_rows_digest(data) and stable==exact
                and isinstance(data["query_id"],str) and bool(data["query_id"])
                and type(data["pages"]) is int and data["pages"]>=1
                and isinstance(data["book_rows_sha256"],str) and len(data["book_rows_sha256"])==64
                and all(x in "0123456789abcdef" for x in data["book_rows_sha256"]))
    except (ValueError,TypeError,KeyError,AttributeError):
        return False


def verify_kodex_original_sell(proof,*,body,ack,intent,obs):
    """Exact retained original row against the already-bound KODEX market order."""
    try:
        ident=body["identity"]
        if (not verify_native_kr_book_proof(proof,body=body) or not isinstance(obs,ExactKRCumulativeSellObservation)
                or not isinstance(ack["native_receipt_digest"],str) or len(ack["native_receipt_digest"])!=64
                or not isinstance(intent,dict) or intent["strategy_owner"]!="KR_INFINITE" or intent["symbol"]!="122630"
                or intent["action_key"]!=SemanticActionIdentity(**(ident|{"trade_date":date.fromisoformat(ident["trade_date"])})).action_key
                or intent["side"]!="SELL" or intent["order_type"]!="MARKET"
                or intent["attempt_id"]!=body["attempt_id"] or intent["client_key"]!=obs.client_order_key
                or intent["position_cycle_id"]!=obs.position_cycle_id
                or intent["requested_qty"]!=obs.requested_qty):
            return False
        raw=proof["data"]["row"]
        submitted=datetime.fromisoformat(intent["submitted_at"]);received=datetime.fromisoformat(ack["native_received_at"])
        day=obs.broker_trade_date.strftime("%Y%m%d")
        native_time=datetime.strptime(day+raw["ord_tmd"],"%Y%m%d%H%M%S").replace(tzinfo=ZoneInfo("Asia/Seoul"))
        ordered=_exact_decimal(raw["ord_qty"]);filled=_exact_decimal(raw["tot_ccld_qty"])
        amount=_exact_decimal(raw["tot_ccld_amt"]);display=_exact_decimal(raw["avg_prvs"])
        remain=_exact_decimal(raw["rmn_qty"]);cancelled=_exact_decimal(raw["cncl_cfrm_qty"]);rejected=_exact_decimal(raw["rjct_qty"])
        return (raw.get("pdno")=="122630" and raw.get("ord_dt")==day and raw.get("sll_buy_dvsn_cd")=="01"
                and raw.get("market")=="J" and raw.get("ord_dvsn_cd")=="01"
                and _order_no(raw["odno"])==obs.broker_order_no==ack["broker_order_no"]
                and submitted.replace(microsecond=0)<=native_time<=received
                and ordered==obs.requested_qty and filled==obs.cumulative_qty
                and all(x==x.to_integral_value() for x in (ordered,filled,remain,cancelled,rejected))
                and filled+remain+cancelled+rejected==ordered and amount==obs.cumulative_notional
                and abs(amount/filled-display)<=max(Decimal("1"),display*Decimal("0.001"))
                and not any(raw.get(k) for k in ("ccld_no","trade_id","exec_id","_diag_stub","_stub","synthetic","is_synthetic","_kis_disabled")))
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False


def receive_native_kr_sell(inbox, *, identity, symbol, attempt_id, client_key,
                           broker_order_no, requested_qty, book):
    """Validate original source and receive exact amount through native inbox."""
    try:
        record=_capture_native_book(book,NativeKRSellBook,broker_order_no)
    except (ValueError,TypeError,KeyError,OverflowError,AttributeError) as exc:
        raise SettlementConflict("ISOLATED_KR_NATIVE_ORIGINAL_UNPROVEN") from exc
    return _receive_native_kr_sell_record(inbox,identity=identity,symbol=symbol,attempt_id=attempt_id,
        client_key=client_key,broker_order_no=broker_order_no,requested_qty=requested_qty,record=record)


def _receive_native_kr_sell_record(inbox, *, identity, symbol, attempt_id, client_key,
                                   broker_order_no, requested_qty, record):
    """Private in-call record; wrapper and lower consume same immutable bytes."""
    try:
        if type(record) is not _CapturedNativeRow:raise ValueError("private native book record")
        book=record.source
        if (not isinstance(inbox,IsolatedSettlementInbox) or not isinstance(identity,SemanticActionIdentity)
                or identity.env!="practice" or identity.market!="KR"
                or not ((identity.strategy_owner=="PB1" and symbol!="122630") or
                    (identity.strategy_owner=="KR_INFINITE" and symbol=="122630" and identity.action in ("SELL:KR_INFINITE:INITIAL_EXIT","SELL:KR_INFINITE:FINAL_EXIT")))
                or not isinstance(symbol,str) or len(symbol)!=6 or not symbol.isascii() or not symbol.isdecimal()
                or any(not isinstance(x,str) or not x for x in (attempt_id,client_key))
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
        _native_kr_book_proof=native_kr_book_proof(identity=identity,symbol=symbol,obs=obs,book=book,
            raw=raw if identity.strategy_owner=="KR_INFINITE" else None))
