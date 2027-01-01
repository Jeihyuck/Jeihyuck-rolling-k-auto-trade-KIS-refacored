"""Isolated retained original KR PB1 SELL ACK evidence (#484).

No inferred broker order number, no transport, no economic authorization.
The actual native retained-receipt and complete-page authentication adapters
must still be integrated. These contracts are deliberately opt-in.
"""
from dataclasses import dataclass
from datetime import date,datetime,timezone
from decimal import Decimal,InvalidOperation
from hashlib import sha256
from zoneinfo import ZoneInfo
import json

KST=ZoneInfo("Asia/Seoul")


def _canonical_ack_bytes(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),allow_nan=False).encode()


def _digest(value):
    return sha256(_canonical_ack_bytes(value)).hexdigest()


_NATIVE_JSON_SCALARS=(str,int,float,bool,type(None))


def _copy_ack_json(value):
    """Exact private native JSON tree; never retain caller-owned mutable nodes."""
    typ=type(value)
    if typ in _NATIVE_JSON_SCALARS:return value
    if typ is dict:
        private=value.copy()
        for key,v in private.items():
            if type(key) is not str:raise ValueError("native proof key")
            if type(v) not in _NATIVE_JSON_SCALARS:private[key]=_copy_ack_json(v)
        return private
    if typ is list:
        private=value.copy()
        for i,v in enumerate(private):
            if type(v) not in _NATIVE_JSON_SCALARS:private[i]=_copy_ack_json(v)
        return private
    raise ValueError("unsupported native proof JSON")


def _capture_verified_native_rows(rows,expected_sha):
    """Verify complete original canonical source bytes before any row identity."""
    try:
        if type(rows) is not tuple or type(expected_sha) is not str or not all(type(r) is dict for r in rows):
            raise ValueError("native proof rows")
        private=tuple(_copy_ack_json(row) for row in rows)
        canonical=_canonical_ack_bytes(private)
        if sha256(canonical).hexdigest()!=expected_sha:raise ValueError("native proof SHA")
        # Private tree and exact bytes are one source representation; the
        # tree is only read by the local historical verifier, never returned
        # as a durable or caller-supplied proof.
        return private
    except (RuntimeError,ValueError,TypeError,AttributeError,OverflowError) as exc:
        raise ValueError("complete original source required") from exc


def _clock(value):
    if not isinstance(value,datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("native timestamp required")
    return value.astimezone(timezone.utc).isoformat()


def _qty(value):
    if type(value) not in (str,int):raise ValueError("invalid quantity representation")
    qty=Decimal(str(value))
    if not qty.is_finite() or not 0<=qty<=2**31-1 or qty!=qty.to_integral_value():
        raise ValueError("integer quantity required")
    return int(qty)


def _no(value):
    if not isinstance(value,str) or not value.isascii() or not value.isdecimal() or not 1<=len(value)<=10 or int(value)<=0:
        raise ValueError("canonical broker identity required")
    return value.zfill(10)


@dataclass(frozen=True)
class KRSubmitIntent:
    portfolio_epoch_id: str
    order_type: str
    submitted_at: datetime

    def freeze(self,*,identity,symbol,attempt_id,client_key,requested_qty):
        stamp=_clock(self.submitted_at)
        if (identity.env!="practice" or identity.market!="KR"
                or not ((identity.strategy_owner=="PB1" and symbol!="122630")
                        or (identity.strategy_owner=="KR_INFINITE" and symbol=="122630"
                            and identity.action in ("SELL:KR_INFINITE:INITIAL_EXIT","SELL:KR_INFINITE:FINAL_EXIT") and identity.action_instance is None and self.order_type=="MARKET"))
                or type(identity.trade_date) is not date or self.submitted_at.astimezone(KST).date()!=identity.trade_date
                or not isinstance(symbol,str) or len(symbol)!=6 or not symbol.isascii() or not symbol.isdecimal()
                or not isinstance(self.portfolio_epoch_id,str) or not self.portfolio_epoch_id
                or self.order_type not in ("MARKET","LIMIT") or not isinstance(attempt_id,str) or not attempt_id
                or not isinstance(client_key,str) or not client_key or type(requested_qty) is not int or requested_qty<=0):
            raise ValueError("KR native intent scope required")
        return dict(env="practice",market="KR",side="SELL",strategy_owner=identity.strategy_owner,
                    account_scope=identity.account_id,trading_epoch_id=identity.trading_epoch_id,
                    portfolio_epoch_id=self.portfolio_epoch_id,position_cycle_id=identity.lifecycle_id,
                    action_key=identity.action_key,attempt_id=attempt_id,client_key=client_key,
                    symbol=symbol,requested_qty=requested_qty,trade_date=identity.trade_date.isoformat(),
                    order_type=self.order_type,submitted_at=stamp)


@dataclass(frozen=True)
class KRBuyOrderWitness:
    portfolio_epoch_id: str
    order_type: str
    authoritative: bool

    def freeze(self, *, identity, symbol, attempt_id, client_key, requested_qty,
               price_micros, evidence, event_id, event_digest, cash_snapshot_id,
               custody_snapshot_id, quote_deadline):
        if (self.authoritative is not True or self.order_type!="LIMIT"
                or not isinstance(self.portfolio_epoch_id,str) or not self.portfolio_epoch_id
                or identity.env!="practice" or identity.market!="KR" or identity.strategy_owner!="PB1"
                or identity.action_instance is not None or not identity.action.startswith("BUY_ENTRY:")
                or not isinstance(symbol,str) or len(symbol)!=6 or not symbol.isascii() or not symbol.isdecimal()
                or symbol=="122630" or type(requested_qty) is not int or not 0<requested_qty<=2**31-1
                or type(price_micros) is not int or price_micros<=0 or price_micros%1_000_000
                or any(not isinstance(v,str) or not v for v in (attempt_id,client_key,cash_snapshot_id,custody_snapshot_id))
                or any(not isinstance(v,str) or len(v)!=64 or any(c not in "0123456789abcdef" for c in v)
                       for v in (evidence,event_id,event_digest))):
            raise ValueError("verified KR limit BUY order required")
        return dict(env="practice",market="KR",side="BUY",strategy_owner="PB1",
            account_scope=identity.account_id,trading_epoch_id=identity.trading_epoch_id,
            portfolio_epoch_id=self.portfolio_epoch_id,position_cycle_id=identity.lifecycle_id,
            action_key=identity.action_key,attempt_id=attempt_id,client_key=client_key,
            symbol=symbol,requested_qty=requested_qty,trade_date=identity.trade_date.isoformat(),
            order_type=self.order_type,price_micros=price_micros,evidence=evidence,event_id=event_id,
            event_digest=event_digest,cash_snapshot_id=cash_snapshot_id,custody_snapshot_id=custody_snapshot_id,
            quote_deadline=_clock(quote_deadline))


def freeze_buy_intent(proof, *, identity, symbol, attempt_id, client_key, requested_qty, submitted_at):
    expected=KRBuyOrderWitness(proof["portfolio_epoch_id"],proof["order_type"],True).freeze(
        identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key,requested_qty=requested_qty,
        price_micros=proof["price_micros"],evidence=proof["evidence"],event_id=proof["event_id"],
        event_digest=proof["event_digest"],cash_snapshot_id=proof["cash_snapshot_id"],
        custody_snapshot_id=proof["custody_snapshot_id"],quote_deadline=datetime.fromisoformat(proof["quote_deadline"]))
    stamp=_clock(submitted_at)
    if (proof!=expected or submitted_at.astimezone(KST).date()!=identity.trade_date
            or submitted_at>datetime.fromisoformat(expected["quote_deadline"])):
        raise ValueError("KR BUY intent mismatch or expired")
    return dict(expected,submitted_at=stamp)


@dataclass(frozen=True)
class RetainedKRAck:
    source: str
    authoritative: bool
    intent: dict
    dispatch_token_digest: str
    received_at: datetime
    response: dict


@dataclass(frozen=True)
class KRHistoricalAckBundle:
    receipt: RetainedKRAck
    book: object
    amendment_history_complete: bool
    amendment_history: tuple[dict,...]
    amendment_history_sha256: str


def amendment_history_digest(rows):
    return _digest(rows)


@dataclass(frozen=True)
class VerifiedKRAck:
    intent: dict
    dispatch_token_digest: str
    broker_order_no: str
    proof_digest: str
    receipt_digest: str
    received_at: str


@dataclass(frozen=True)
class _CapturedAck:
    source: str
    authoritative: bool
    dispatch_token_digest: str
    received: str
    canonical: bytes

    def private(self):
        captured=json.loads(self.canonical)
        return RetainedKRAck(self.source,self.authoritative,captured["intent"],self.dispatch_token_digest,
                            datetime.fromisoformat(self.received),captured["response"])


def _capture_original_ack(receipt):
    """One local supplied-response snapshot, not independent KIS authentication."""
    if not isinstance(receipt,RetainedKRAck):raise ValueError("retained original ACK required")
    try:
        source,authoritative,token,received=(receipt.source,receipt.authoritative,
            receipt.dispatch_token_digest,_clock(receipt.received_at))
        if type(source) is not str or type(authoritative) is not bool or type(token) is not str:
            raise ValueError("native ACK metadata")
        intent,response=receipt.intent,receipt.response
        if type(intent) is not dict or type(response) is not dict:raise ValueError("original submit linkage required")
        canonical=_canonical_ack_bytes(_copy_ack_json({"intent":intent,"response":response}))
        return _CapturedAck(source,authoritative,token,received,canonical)
    except (RuntimeError,ValueError,TypeError,AttributeError,OverflowError) as exc:
        raise ValueError("original submit receipt unproven") from exc


def verify_original_ack(*,identity,symbol,attempt_id,client_key,receipt,side="SELL"):
    """Exact submit receipt alone proves ACK identity, never any fill."""
    verified,_=_verify_captured_ack(identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key,
                                   captured=_capture_original_ack(receipt),side=side)
    return verified


def _verify_captured_ack(*,identity,symbol,attempt_id,client_key,captured,side="SELL"):
    # Both original and historical digest derive from this one private receipt.
    a=captured.private()
    submitted=datetime.fromisoformat(a.intent["submitted_at"])
    received=captured.received
    if side=="BUY" and identity.strategy_owner=="KR_INFINITE":
        from .kr_infinite_add import validate_infinite_buy_intent
        expected=validate_infinite_buy_intent(a.intent,identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key)
    elif side=="BUY":
        expected=freeze_buy_intent({k:v for k,v in a.intent.items() if k!="submitted_at"},
            identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key,
            requested_qty=a.intent["requested_qty"],submitted_at=submitted)
    elif side=="SELL":
        expected=KRSubmitIntent(a.intent["portfolio_epoch_id"],a.intent["order_type"],submitted).freeze(
            identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key,requested_qty=a.intent["requested_qty"])
    else:raise ValueError("native ACK side unproven")
    if (a.intent!=expected or a.source!="ORIGINAL_SUBMIT_RECEIPT" or a.authoritative is not True
            or not isinstance(a.dispatch_token_digest,str) or len(a.dispatch_token_digest)!=64
            or any(c not in "0123456789abcdef" for c in a.dispatch_token_digest)
            or a.received_at<submitted or a.received_at.astimezone(KST).date()!=identity.trade_date
            or not isinstance(a.response,dict) or str(a.response.get("rt_cd"))!="0"
            or any(a.response.get(k) for k in ("_stub","_diag_stub","synthetic","is_synthetic","_kis_disabled"))):
        raise ValueError("original submit receipt unproven")
    output=a.response["output"]
    if not isinstance(output,dict) or any(output.get(k) for k in ("_stub","_diag_stub","synthetic","is_synthetic","_kis_disabled")):
        raise ValueError("original ACK output unproven")
    odno=_no(output["ODNO"])
    digest=_digest(dict(intent=expected,dispatch_token_digest=a.dispatch_token_digest,
                        received_at=received,response=a.response))
    return VerifiedKRAck(expected,a.dispatch_token_digest,odno,digest,digest,received),a


def verify_retained_ack(*,identity,symbol,attempt_id,client_key,bundle):
    """Historical lost-ACK recovery additionally requires full terminal book."""
    from .kr_sell_native_amount import NativeKRSellBook,_exact_decimal
    if not isinstance(bundle,KRHistoricalAckBundle) or identity.strategy_owner!="PB1":raise ValueError("retained original ACK required")
    b=bundle.book
    ack,a=_verify_captured_ack(identity=identity,symbol=symbol,attempt_id=attempt_id,client_key=client_key,
                               captured=_capture_original_ack(bundle.receipt))
    expected=ack.intent;received=ack.received_at;odno=ack.broker_order_no
    submitted=datetime.fromisoformat(expected["submitted_at"])
    if not isinstance(b,NativeKRSellBook):raise ValueError("complete original source required")
    meta=(b.account_scope,b.trading_epoch_id,b.original_date,b.source,b.verified,b.complete,b.query_id,b.pages,b.rows_sha256)
    amendment_complete,amendment_sha=bundle.amendment_history_complete,bundle.amendment_history_sha256
    if (meta[0]!=identity.account_id or meta[1]!=identity.trading_epoch_id
            or meta[2]!=identity.trade_date or meta[3]!="kis_authenticated_order_book"
            or meta[4] is not True or meta[5] is not True or not isinstance(meta[6],str) or not meta[6]
            or type(meta[7]) is not int or meta[7]<1 or amendment_complete is not True):
        raise ValueError("complete original source required")
    rows=_capture_verified_native_rows(b.rows,meta[8])
    history=_capture_verified_native_rows(bundle.amendment_history,amendment_sha)
    matches=[r for r in rows if _no(r.get("odno"))==odno]
    if len(matches)!=1:raise ValueError("original order not unique")
    for h in history:
        if not isinstance(h,dict) or _no(h.get("original_order_no"))==odno:
            raise ValueError("amendment/cancel chain review required")
    raw=matches[0];day=identity.trade_date.strftime("%Y%m%d")
    stamp=raw["ord_tmd"]
    if not isinstance(stamp,str) or len(stamp)!=6 or not stamp.isascii() or not stamp.isdecimal():
        raise ValueError("native order time unproven")
    native_time=datetime.strptime(day+stamp,"%Y%m%d%H%M%S").replace(tzinfo=KST)
    kind={"MARKET":"01","LIMIT":"00"}[expected["order_type"]]
    qty=_qty(raw["tot_ccld_qty"]);amount=_exact_decimal(raw["tot_ccld_amt"]);avg=_exact_decimal(raw["avg_prvs"])
    # Only an original full terminal positive fill in this narrow slice.
    # Partial, zero-fill, reject and correction chains require separate proof.
    if (raw.get("pdno")!=symbol or raw.get("ord_dt")!=day or raw.get("sll_buy_dvsn_cd")!="01"
            or raw.get("ord_dvsn_cd")!=kind or raw.get("market")!="J"
            or not submitted.replace(microsecond=0)<=native_time<=a.received_at
            or _qty(raw["ord_qty"])!=expected["requested_qty"] or qty!=expected["requested_qty"]
            or _qty(raw["rmn_qty"])!=0 or _qty(raw["cncl_cfrm_qty"])!=0 or _qty(raw["rjct_qty"])!=0
            or amount<=0 or amount!=amount.to_integral_value() or avg<=0
            or abs(amount/qty-avg)>max(Decimal("1"),avg*Decimal("0.001"))
            or any(raw.get(k) for k in ("ccld_no","trade_id","exec_id","_stub","_diag_stub","synthetic","is_synthetic","_kis_disabled"))):
        raise ValueError("original order identity or terminal economics unproven")
    digest=_digest(dict(intent=expected,dispatch_token_digest=a.dispatch_token_digest,received_at=received,
                        response=a.response,original_row=raw))
    return VerifiedKRAck(expected,a.dispatch_token_digest,odno,digest,ack.receipt_digest,received)
