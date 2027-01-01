"""Optional forward-only minute HTTP observation metadata.

This is a diagnostic receipt, not a native bar, market/owner verification,
historical rebuild, order permission or persisted audit ledger. The ordinal
belongs to one local capture instance/thread, never to the exchange or the
chronological minute sequence. Raw body/row contents and credentials are not
retained or logged; row digests describe parsed native JSON, not raw HTTP bytes.
"""
from dataclasses import dataclass
from datetime import datetime,date,timezone
from decimal import Decimal,InvalidOperation
from hashlib import sha256
from math import isfinite
from threading import RLock,current_thread
from time import monotonic_ns
import json
from uuid import uuid4,UUID
from weakref import ref

_KR_ENDPOINT="/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice"
_US_ENDPOINT="/uapi/overseas-price/v1/quotations/inquire-time-itemchartprice"
_MAX_ROW_BYTES=8192
_MAX_ROWS_RESPONSE=512
_MAX_FIELDS=64
_MAX_VALUE_CHARS=4096


def _aware(v):
    return isinstance(v,datetime) and v.tzinfo is not None and v.utcoffset() is not None


def _hex(v):
    return type(v) is str and len(v)==64 and all(c in "0123456789abcdef" for c in v)


def _native_clock(row,market,day):
    d=row.get("stck_bsop_date" if market=="KR" else "xymd")
    t=row.get("stck_cntg_hour" if market=="KR" else "xhms")
    if (type(d) is not str or len(d)!=8 or not d.isascii() or not d.isdigit()
            or type(t) is not str or len(t)!=6 or not t.isascii() or not t.isdigit()):
        return None
    try:
        at=datetime.strptime(d+t,"%Y%m%d%H%M%S")
    except ValueError:return None
    return (d,t) if at.date()==day and at.second==0 else None

def _native_shape(row,market):
    names=("stck_oprc","stck_hgpr","stck_lwpr","stck_prpr","cntg_vol") if market=="KR" else ("open","high","low","last","evol")
    try:
        values=[row[k] for k in names]
        if any(type(v) not in (str,int,float) for v in values):return False
        o,h,l,c,v=(Decimal(str(x)) for x in values)
        return (all(x.is_finite() for x in (o,h,l,c,v)) and 0<l<=min(o,c)<=max(o,c)<=h
                and v>=0 and v==v.to_integral_value() and (market!="KR" or v>0))
    except (KeyError,InvalidOperation,TypeError,ValueError,ArithmeticError):return False


def _response_id_valid(market,value):
    if type(value) is not str:return False
    try:
        v=UUID(value)
        return v.version==4 and (v.hex if market=="KR" else str(v))==value
    except (ValueError,AttributeError,TypeError):return False


def _row_digest(row):
    # Bound hostile input before serialization; no raw data in the receipt.
    if type(row) is not dict or not 1<=len(row)<=_MAX_FIELDS:return None
    chars=0
    for k,v in row.items():
        if type(k) is not str or len(k)>128:return None
        chars+=len(k)
        if type(v) is str:
            if len(v)>_MAX_VALUE_CHARS:return None
            chars+=len(v)
        elif type(v) is int:
            if v.bit_length()>128:return None
        elif type(v) is float:
            if not isfinite(v):return None
        elif v is not None and type(v) is not bool:return None
        if chars>_MAX_ROW_BYTES:return None
    raw=json.dumps(row,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False).encode()
    return (sha256(raw).hexdigest(),len(raw)) if len(raw)<=_MAX_ROW_BYTES else None


@dataclass(frozen=True,slots=True)
class MinuteCaptureRow:
    raw_index:int
    native_day:str
    native_time:str
    parsed_row_sha256:str
    raw_symbol_proven:bool


@dataclass(frozen=True,slots=True)
class MinuteCaptureReceipt:
    capture_id:str
    local_receipt_ordinal:int
    market:str
    source:str
    scope_digest:str
    symbol:str
    exchange:str
    trading_date:date
    requested_cursor:str
    native_response_id_sha256:str
    received_utc:datetime
    local_received_monotonic_ns:int
    client_requested_utc:datetime|None
    client_observed_utc:datetime|None
    rows:tuple[MinuteCaptureRow,...]
    all_raw_symbols_proven:bool
    scope_authenticated:bool=False
    current_source_authority:bool=False
    order_authority:bool=False


@dataclass(frozen=True,slots=True)
class MinuteCaptureSnapshot:
    capture_id:str
    last_status:str
    last_arrival_ordinal:int
    latest_observation:MinuteCaptureReceipt|None
    observations:tuple[MinuteCaptureReceipt,...]


class _MinuteTransportStamp:
    """Private one-attempt transport association, discarded after use."""
    __slots__=("capture","nonce","cursor","deadline_ns","request","response","parsed","ordinal","received","mono","used")
    def __init__(self,capture,cursor,deadline_ns):
        self.capture=capture;self.nonce=object();self.cursor=cursor;self.deadline_ns=deadline_ns
        self.request=None;self.response=None;self.parsed=None;self.ordinal=None;self.received=None;self.mono=None;self.used=False

    def arrive(self,response):
        # Called immediately after the existing GET transport returns;
        # default calls never create or invoke a stamp.
        c=self.capture
        if current_thread() is not c._owner or self.used or self.response is not None:return
        try:
            wall=datetime.now(timezone.utc);mono=monotonic_ns()
            with c._lock:
                if c._active is not self.nonce or self.request is None:return
                if (not _aware(wall) or type(mono) is not int or mono<0
                        or c._last_mono is not None and mono<c._last_mono
                        or c._last_wall is not None and wall<c._last_wall):
                    c._deny(self,"CLOCK_UNPROVEN");return
                c._last_mono=mono;c._last_wall=wall
                c._ordinal+=1
                self.ordinal=c._ordinal;self.received=wall;self.mono=mono;self.response=response
                c._status="ARRIVAL_UNQUALIFIED"
        except Exception:
            c._deny(self,"CLOCK_UNPROVEN")

    def parsed_response(self,response,data):
        # US returns parsed data rather than the response object. Associate
        # exact data identity only after the existing successful _get checks.
        if (current_thread() is self.capture._owner and self.capture._active is self.nonce
                and not self.used and response is self.response and self.parsed is None):
            self.parsed=data


class NativeMinuteCapture:
    """Single diagnostic capture instance, bounded and owner-thread-local.

    Scope is an opaque caller-supplied digest, NOT independent account or
    native source authorization. No raw JSON, order credentials, I/O or
    retroactive store reconstruction. Snapshots are immutable, not current
    evidence; a new owner attempt invalidates latest_observation.
    """
    def __init__(self,*,market,symbol,exchange,trading_date,scope_digest,
                 max_attempts=4,max_rows=512,max_bytes=1_048_576,deadline_monotonic_ns=None):
        if (market not in ("KR","US") or type(symbol) is not str or not symbol
                or (market=="KR" and (len(symbol)!=6 or not symbol.isascii() or not symbol.isdigit() or exchange!="KRX"))
                or (market=="US" and (exchange not in ("NASDAQ","NYSE","AMEX") or len(symbol)>16
                    or symbol!=symbol.upper() or not all(c.isascii() and (c.isalnum() or c in ".-") for c in symbol)))
                or type(trading_date) is not date or not _hex(scope_digest)
                or type(max_attempts) is not int or not 1<=max_attempts<=16
                or type(max_rows) is not int or not 1<=max_rows<=4096
                or type(max_bytes) is not int or not 1<=max_bytes<=1_048_576
                or deadline_monotonic_ns is not None and (type(deadline_monotonic_ns) is not int or deadline_monotonic_ns<0)):
            raise ValueError("bounded local minute diagnostic context required")
        self._market=market;self._symbol=symbol;self._exchange=exchange
        self._day=trading_date;self._scope=scope_digest;self._id=uuid4().hex
        self._owner=current_thread();self._lock=RLock();self._client_ref=None
        self._attempt_cap=max_attempts;self._row_cap=max_rows;self._byte_cap=max_bytes;self._deadline_ns=deadline_monotonic_ns
        self._attempts=0;self._ordinal=0;self._rows=0;self._bytes=0
        self._last_mono=None;self._last_wall=None
        self._active=None;self._seen=set();self._records=();self._latest=None;self._status="NO_OBSERVATION"

    def snapshot(self):
        with self._lock:
            return MinuteCaptureSnapshot(self._id,self._status,self._ordinal,self._latest,self._records)

    def _invalidate(self,client,market):
        # At actual public source call entry (before original validation or
        # token/rate/header work). No stale good diagnostic survives a failed
        # new same-thread request. A different thread cannot mutate this capture.
        if current_thread() is not self._owner:return
        with self._lock:
            self._latest=None;self._active=None;self._status="SOURCE_REQUEST_UNQUALIFIED"
            if market!=self._market:
                self._status="REQUEST_SCOPE_UNPROVEN";return
            if self._client_ref is None:
                try:self._client_ref=ref(client)
                except TypeError:self._status="CLIENT_INSTANCE_UNPROVEN"
            elif self._client_ref() is not client:
                self._status="CLIENT_INSTANCE_UNPROVEN"

    def _begin(self,*,client,market,symbol,exchange,env,cursor,deadline_ns=None):
        if current_thread() is not self._owner:return None
        with self._lock:
            self._latest=None;self._active=None
            if self._client_ref is None or self._client_ref() is not client:
                self._status="CLIENT_INSTANCE_UNPROVEN";return None
            if ((market,symbol,exchange)!=(self._market,self._symbol,self._exchange) or env!="practice"
                    or type(cursor) is not str
                    or (market=="KR" and (len(cursor)!=6 or not cursor.isascii() or not cursor.isdigit()))
                    or (market=="US" and cursor and (len(cursor)!=14 or not cursor.isascii() or not cursor.isdigit()))
                    or deadline_ns is not None and (type(deadline_ns) is not int or deadline_ns<0)):
                self._status="REQUEST_SCOPE_UNPROVEN";return None
            if self._attempts>=self._attempt_cap:
                self._status="CAPTURE_CAPACITY";return None
            self._attempts+=1;self._status="AWAITING_NATIVE_RETURN"
            if self._deadline_ns is not None:deadline_ns=self._deadline_ns if deadline_ns is None else min(deadline_ns,self._deadline_ns)
            stamp=_MinuteTransportStamp(self,cursor,deadline_ns)
            # Store only an opaque nonce; the transient client-local stamp,
            # response and parsed object never become capture-owned history.
            self._active=stamp.nonce;return stamp

    def _deny(self,stamp,status):
        with self._lock:
            if current_thread() is self._owner and self._active is stamp.nonce:
                self._active=None;self._latest=None;self._status=status

    def _record(self,stamp,*,response,rows,response_id,client_requested=None,client_observed=None):
        # Explicitly called only after the original client accepts its
        # response. An object identity association is not broker authority.
        if current_thread() is not self._owner or type(stamp) is not _MinuteTransportStamp or stamp.capture is not self:return
        try:
            with self._lock:
                if self._active is not stamp.nonce or stamp.used:return
                stamp.used=True
                exact=stamp.parsed is response if self._market=="US" else stamp.response is response
                if (not exact or stamp.ordinal is None or not _aware(stamp.received)
                        or type(stamp.mono) is not int or stamp.response is None):
                    self._deny(stamp,"TRANSPORT_UNPROVEN");return
                if type(getattr(stamp.response,"status_code",None)) is not int or stamp.response.status_code!=200:
                    self._deny(stamp,"HTTP_STATUS_UNPROVEN");return
                if not _response_id_valid(self._market,response_id):
                    self._deny(stamp,"RESPONSE_ID_UNPROVEN");return
                rid=sha256(response_id.encode()).hexdigest()
                if rid in self._seen:
                    self._deny(stamp,"RESPONSE_REPLAY");return
                self._seen.add(rid)
                if (self._market=="US" and (not _aware(client_requested) or not _aware(client_observed)
                        or not client_requested<=stamp.received<=client_observed)
                        or self._market=="KR" and (client_requested is not None or client_observed is not None)):
                    self._deny(stamp,"CLOCK_UNPROVEN");return
                checked=monotonic_ns()
                if type(checked) is not int or checked<stamp.mono:
                    self._deny(stamp,"CLOCK_UNPROVEN");return
                if stamp.deadline_ns is not None and checked>stamp.deadline_ns:
                    self._deny(stamp,"CAPTURE_LATE");return
                if (type(rows) is not list or not rows or len(rows)>_MAX_ROWS_RESPONSE
                        or self._rows+len(rows)>self._row_cap):
                    self._deny(stamp,"CAPTURE_CAPACITY_OR_EMPTY");return
                captured=[];size=0;native_times=set()
                fields=("pdno","stck_shrn_iscd") if self._market=="KR" else ("symb","symbol")
                for index,row in enumerate(rows):
                    digest=_row_digest(row)
                    if digest is None or not _native_shape(row,self._market):
                        self._deny(stamp,"ROW_UNPROVEN");return
                    clock=_native_clock(row,self._market,self._day)
                    if clock is None:
                        self._deny(stamp,"NATIVE_CLOCK_UNPROVEN");return
                    if clock in native_times:
                        self._deny(stamp,"DUPLICATE_NATIVE_MINUTE");return
                    native_times.add(clock)
                    supplied=[row[k] for k in fields if k in row]
                    if any(type(v) is not str or v!=self._symbol for v in supplied):
                        self._deny(stamp,"ROW_SCOPE_UNPROVEN");return
                    h,length=digest;size+=length
                    if self._bytes+size>self._byte_cap:
                        self._deny(stamp,"CAPTURE_CAPACITY");return
                    captured.append(MinuteCaptureRow(index,clock[0],clock[1],h,bool(supplied)))
                final_clock=monotonic_ns()
                if type(final_clock) is not int or final_clock<checked:
                    self._deny(stamp,"CLOCK_UNPROVEN");return
                if stamp.deadline_ns is not None and final_clock>stamp.deadline_ns:
                    self._deny(stamp,"CAPTURE_LATE");return
                receipt=MinuteCaptureReceipt(self._id,stamp.ordinal,self._market,
                    "KIS_FHKST03010200" if self._market=="KR" else "KIS_OVERSEAS_1M",
                    self._scope,self._symbol,self._exchange,self._day,stamp.cursor,rid,stamp.received,stamp.mono,
                    client_requested,client_observed,tuple(captured),all(r.raw_symbol_proven for r in captured))
                self._rows+=len(captured);self._bytes+=size;self._records+= (receipt,)
                self._active=None;self._latest=receipt
                self._status="DIAGNOSTIC_CAPTURED" if receipt.all_raw_symbols_proven else "REQUEST_SCOPE_ONLY"
        except Exception:
            self._deny(stamp,"CAPTURE_UNAVAILABLE")
        finally:
            stamp.response=None;stamp.parsed=None


def minute_capture_deadline(seconds):
    if seconds is None:return None
    if type(seconds) not in (int,float) or not isfinite(seconds) or seconds<0:return -1
    try:return int(seconds*1_000_000_000)
    except (OverflowError,ValueError):return -1


def begin_minute_capture(capture,**context):
    """Exact type only. Invalid optional context cannot affect source I/O."""
    if type(capture) is not NativeMinuteCapture:return None
    try:return capture._begin(**context)
    except Exception:return None


def invalidate_minute_capture(capture,*,client,market):
    if type(capture) is NativeMinuteCapture:
        capture._invalidate(client,market)


def _request_fields(stamp,*,client,method,path,params,headers):
    c=stamp.capture
    if (current_thread() is not c._owner or c._client_ref is None or c._client_ref() is not client
            or c._active is not stamp.nonce or method!="GET" or type(params) is not dict or type(headers) is not dict):
        return None
    if c._market=="US":
        if path!=_US_ENDPOINT or headers.get("tr_id")!="HHDFS76950200":return None
        names=("SYMB","EXCD","NMIN","KEYB","PINC","NEXT","NREC")
        values=tuple(params.get(k) for k in names)
        expected=(c._symbol,{"NASDAQ":"NAS","NYSE":"NYS","AMEX":"AMS"}[c._exchange],"1",stamp.cursor,
                  "1" if stamp.cursor else "0","1" if stamp.cursor else "")
        if (any(type(v) is not str for v in values) or values[:6]!=expected or not values[6].isascii()
                or not values[6].isdigit() or len(values[6])>3 or not 1<=int(values[6])<=120):return None
        return values
    if path!=_KR_ENDPOINT or headers.get("tr_id")!="FHKST03010200":return None
    names=("fid_input_iscd","fid_cond_mrkt_div_code","fid_input_hour_1","fid_pw_data_incu_yn","fid_etc_cls_code")
    values=tuple(params.get(k) for k in names)
    return values if all(type(v) is str for v in values) and values==(c._symbol,"J",stamp.cursor,"Y","") else None


def check_minute_request(stamp,**request):
    if type(stamp) is not _MinuteTransportStamp:return
    value=_request_fields(stamp,**request)
    if value is None or stamp.request is not None:
        stamp.capture._deny(stamp,"REQUEST_CONTEXT_UNPROVEN");return
    stamp.request=value


def stamp_minute_transport(stamp,*,response,**request):
    if type(stamp) is not _MinuteTransportStamp:return
    # Clock at transport return before further context parsing. A changed
    # request can retain no usable receipt even though transport returned.
    stamp.arrive(response)
    if stamp.request is None or _request_fields(stamp,**request)!=stamp.request:
        stamp.capture._deny(stamp,"REQUEST_CONTEXT_UNPROVEN")

def bind_minute_parsed_response(stamp,response,data):
    if type(stamp) is _MinuteTransportStamp and stamp.capture._market=="US":
        stamp.parsed_response(response,data)


def record_minute_capture(stamp,**proof):
    if type(stamp) is _MinuteTransportStamp:
        stamp.capture._record(stamp,**proof)
