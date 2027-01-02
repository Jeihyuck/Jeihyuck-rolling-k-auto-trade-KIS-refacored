"""Isolated optional KR TP1 prior completed KRX daily source prototype.

Same read-only native DAILY_CHART endpoint as KR V3 runner, but request its
original/unadjusted price variant; generic runner/DB caches cannot be upgraded.
Official endpoint-specific KIS example:
https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/inquire_daily_itemchartprice/inquire_daily_itemchartprice.py

No automatic caller, strategy activation, DB writer, order or source
authentication. One process-local, predeclared source owner can attempt each
symbol at PREP/session boot only. Protection evaluation only reads immutable
qualified evidence; it never calls KIS. Real owner lease, official exchange
calendar and corporate-action/share-unit authority must still be supplied and
bound to the same operating source. The isolated fixture uses fake HTTP and
explicit synthetic calendar/basis proof.
"""
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal
from hashlib import sha256
import json
import os
from threading import Lock, RLock
from zoneinfo import ZoneInfo
from typing import Mapping

from .decision_events import Scope
from .kr_selective_tp1_review import KRPriorDailyHigh

_KST=ZoneInfo("Asia/Seoul")
_BASE="https://openapivts.koreainvestment.com:29443"
_PATH="/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice"
_TR="FHKST03010100"
_PHASES=frozenset(("PREP","SESSION_BOOT"))
_ACTION_KEYS=("flng_cls_code","prtt_rate","mod_yn","revl_issu_reas")
_PRICE_KEYS=("stck_oprc","stck_hgpr","stck_lwpr","stck_clpr")
_PREV_KEYS=("stck_prdy_oprc","stck_prdy_hgpr","stck_prdy_lwpr","stck_prdy_clpr")
_MAX_BODY=128*1024


def _digest(data):
    return sha256(json.dumps(data,sort_keys=True,separators=(",",":"),allow_nan=False).encode("utf-8")).hexdigest()


def _hash(value, size=64):
    return isinstance(value,str) and len(value)==size and all(c in "0123456789abcdef" for c in value)


def _clock(x):
    return isinstance(x,datetime) and x.tzinfo is not None and x.utcoffset() is not None


def _symbol(x):
    return (isinstance(x,str) and len(x)==6 and x.isascii() and x.isdecimal()
            and x!="122630")


def _uint_string(x):
    if type(x) is not str or not 0<len(x)<=18 or not x.isascii() or not x.isdecimal():
        raise ValueError("KR_TP1_SOURCE_NATIVE_INTEGER_UNPROVEN")
    n=int(x)
    if n<=0:raise ValueError("KR_TP1_SOURCE_NATIVE_INTEGER_UNPROVEN")
    return n


def _exact_scope(scope):
    return (scope.market,sha256(scope.account.encode()).hexdigest(),scope.epoch,scope.trading_date.isoformat())


def _unit(x):
    return type(x) is tuple and len(x)==2 and all(type(k) is int and k>0 for k in x)


@dataclass(frozen=True)
class KRTP1DayBasis:
    """Externally authoritative calendar and no-share-unit-change proof.

    This validates the typed witness and binds the raw chart response to the
    supplied unit/action data. A digest and booleans here are not a real
    corporate-action feed or calendar entitlement. A producer unable to
    prove them supplies no witness (legacy TP1 policy).
    """
    scope:Scope
    symbol:str
    prior_trade_date:date
    completed_session_close_at:datetime
    calendar_digest:str
    calendar_verified:bool
    prior_share_unit:tuple[int,int]       # face value, listed shares
    current_share_unit:tuple[int,int]
    prior_action_fields:tuple[str,str,str,str]
    basis_authority_digest:str
    no_unit_or_corporate_change_verified:bool

    def valid(self,scope,symbol):
        return (isinstance(self.scope,Scope) and self.scope==scope and scope.market=="KR"
                and self.symbol==symbol and _symbol(symbol)
                and type(self.prior_trade_date) is date and self.prior_trade_date<scope.trading_date
                and _clock(self.completed_session_close_at)
                and self.completed_session_close_at.astimezone(_KST).date()==self.prior_trade_date
                and self.calendar_verified is True and _hash(self.calendar_digest)
                and self.no_unit_or_corporate_change_verified is True and _hash(self.basis_authority_digest)
                and _unit(self.prior_share_unit) and _unit(self.current_share_unit)
                and self.prior_share_unit==self.current_share_unit
                and type(self.prior_action_fields) is tuple and len(self.prior_action_fields)==len(_ACTION_KEYS)
                and all(type(v) is str and len(v)<=32 and v.isascii() for v in self.prior_action_fields))

    def digest(self):
        return _digest(dict(kind="KR_TP1_KRX_ORIGINAL_SAME_UNIT_V1",scope=_exact_scope(self.scope),
            symbol=self.symbol,prior_trade_date=self.prior_trade_date.isoformat(),
            completed_session_close_at=self.completed_session_close_at.isoformat(),
            calendar_digest=self.calendar_digest,calendar_verified=self.calendar_verified,
            prior_share_unit=self.prior_share_unit,current_share_unit=self.current_share_unit,
            prior_action_fields=self.prior_action_fields,basis_authority_digest=self.basis_authority_digest,
            no_unit_or_corporate_change_verified=self.no_unit_or_corporate_change_verified))


def _parse_unique_pairs(pairs):
    d={}
    for k,v in pairs:
        if k in d:raise ValueError("KR_TP1_SOURCE_DUPLICATE_JSON_KEY")
        d[k]=v
    return d


def _bad_constant(_):
    raise ValueError("KR_TP1_SOURCE_INVALID_JSON_CONSTANT")


@dataclass(frozen=True)
class _Captured:
    basis:KRTP1DayBasis
    owner_generation:str
    request_id:str
    request_params:tuple
    observed_at:datetime
    raw_sha:str
    raw_body:bytes=field(repr=False)
    prior:KRPriorDailyHigh


def _raw_response(response,*,scope,basis,symbol,request,started,observed,generation):
    ymd=basis.prior_trade_date.strftime("%Y%m%d")
    exact_request=dict(fid_cond_mrkt_div_code="J",fid_input_iscd=symbol,fid_input_date_1=ymd,
        fid_input_date_2=ymd,fid_org_adj_prc="1",fid_period_div_code="D")
    if type(request) is not dict or request!=exact_request:
        raise ValueError("KR_TP1_SOURCE_ORIGINAL_REQUEST_UNPROVEN")
    if (response.status_code != 200 or not _clock(started) or not _clock(observed)
            or not basis.completed_session_close_at<=started<=observed
            or started.astimezone(_KST).date()!=scope.trading_date
            or observed.astimezone(_KST).date()!=scope.trading_date):
        raise ValueError("KR_TP1_SOURCE_HTTP_OR_CLOCK_UNPROVEN")
    rid=getattr(response,"_nullim_http_request_id",None)
    if not _hash(rid,32):raise ValueError("KR_TP1_SOURCE_NATIVE_ID_UNPROVEN")
    body=getattr(response,"content",None)
    if type(body) is not bytes or not 0<len(body)<=_MAX_BODY:
        raise ValueError("KR_TP1_SOURCE_RAW_BODY_UNPROVEN")
    headers=getattr(response,"headers",None)
    if not isinstance(headers,Mapping):
        raise ValueError("KR_TP1_SOURCE_RESPONSE_HEADER_UNPROVEN")
    continuations=[v for k,v in headers.items() if isinstance(k,str) and k.lower()=="tr_cont"]
    if len(continuations)>1 or (continuations and continuations[0] not in ("","D","E")):
        raise ValueError("KR_TP1_SOURCE_CONTINUATION")
    payload=json.loads(body.decode("utf-8"),object_pairs_hook=_parse_unique_pairs,parse_constant=_bad_constant)
    if (type(payload) is not dict or payload.get("rt_cd")!="0"
            or payload.get("_diag_stub") or payload.get("_kis_disabled")
            or any(str(payload.get(k) or "").strip() for k in
                   ("ctx_area_fk100","ctx_area_nk100","CTX_AREA_FK100","CTX_AREA_NK100"))):
        raise ValueError("KR_TP1_SOURCE_BROKER_RESULT_UNPROVEN")
    header=payload.get("output1");rows=payload.get("output2")
    if (type(header) is not dict or header.get("stck_shrn_iscd")!=symbol
            or type(rows) is not list or not 1<=len(rows)<=100):
        raise ValueError("KR_TP1_SOURCE_SYMBOL_OR_ROWS_UNPROVEN")
    dated=[]
    for row in rows:
        if type(row) is not dict:raise ValueError("KR_TP1_SOURCE_ROW_UNPROVEN")
        d=row.get("stck_bsop_date")
        if d=="":
            if any(row.get(k) not in (None,"") for k in _PRICE_KEYS):
                raise ValueError("KR_TP1_SOURCE_UNDATED_PRICE")
            continue
        if d!=basis.prior_trade_date.strftime("%Y%m%d"):
            raise ValueError("KR_TP1_SOURCE_EXACT_PRIOR_DATE_UNPROVEN")
        dated.append(row)
    if len(dated)!=1:raise ValueError("KR_TP1_SOURCE_DUPLICATE_OR_MISSING_DAY")
    raw=dated[0]
    prices=tuple(_uint_string(raw.get(k)) for k in _PRICE_KEYS)
    op,hi,lo,cl=prices
    if not lo<=op<=hi or not lo<=cl<=hi:
        raise ValueError("KR_TP1_SOURCE_MALFORMED_OHLC")
    if tuple(_uint_string(header.get(k)) for k in _PREV_KEYS)!=prices:
        raise ValueError("KR_TP1_SOURCE_HEADER_PRIOR_PRICE_CONFLICT")
    if tuple(_uint_string(header.get(k)) for k in ("stck_fcam","lstn_stcn"))!=basis.current_share_unit:
        raise ValueError("KR_TP1_SOURCE_CURRENT_SHARE_UNIT_CONFLICT")
    # Field meanings are not guessed from a magic "0"/"N". The separate
    # basis authority must attest the exact original action metadata.
    if any(type(raw.get(k)) is not str for k in _ACTION_KEYS) or tuple(raw[k] for k in _ACTION_KEYS)!=basis.prior_action_fields:
        raise ValueError("KR_TP1_SOURCE_ACTION_BASIS_CONFLICT")
    raw_sha=sha256(body).hexdigest()
    params=tuple(sorted(request.items()))
    basis_digest=basis.digest()
    commitment=_digest(dict(kind="KR_TP1_NATIVE_PRIOR_ORIGINAL_V1",scope=_exact_scope(scope),
        symbol=symbol,owner_generation=generation,request_id=rid,path=_PATH,tr_id=_TR,
        request=params,body_sha=raw_sha,observed_at=observed.isoformat(),prior_date=basis.prior_trade_date.isoformat(),
        calendar=basis.calendar_digest,price_basis=basis_digest,ohlc=prices))
    proof=KRPriorDailyHigh(scope,symbol,basis.prior_trade_date,basis.completed_session_close_at,
        observed,Decimal(hi),"KIS",True,commitment,basis.calendar_digest,basis_digest)
    return _Captured(basis,generation,rid,params,observed,raw_sha,body,proof)


class IsolatedKRTP1PriorSource:
    """Only local isolated owner; no live/protection runtime starts this source."""
    def __init__(self,*,kis,scope,owner,generation,allowed_symbols,clock=None):
        from trader import kis_wrapper as kw
        if (type(kis) is not kw.KisAPI or not isinstance(scope,Scope) or scope.market!="KR"
                or owner is None or not isinstance(generation,str) or not generation.strip()
                or type(allowed_symbols) is not frozenset or not 1<=len(allowed_symbols)<=64
                or any(not _symbol(s) for s in allowed_symbols)
                or (clock is not None and not callable(clock))):
            raise ValueError("KR_TP1_SOURCE_LOCAL_OWNER_UNPROVEN")
        self._kis=kis;self._scope=scope;self._owner=owner;self._generation=generation
        self._allowed=allowed_symbols;self._clock=clock or (lambda: datetime.now(timezone.utc))
        self._lock=RLock();self._capture_lock=Lock();self._active=True;self._attempted=set();self._captured={}
        self._invalid=set();self._seen_ids=set()

    def _account_ok(self):
        from trader import kis_wrapper as kw
        k=self._kis
        a=getattr(k,"CANO",None);p=getattr(k,"ACNT_PRDT_CD",None)
        return (type(k) is kw.KisAPI and getattr(k,"env",None)=="practice"
                and os.getenv("KIS_ENV")=="practice" and kw.API_BASE_URL==_BASE
                and isinstance(a,str) and 1<=len(a)<=16 and a.isascii() and a.isdecimal()
                and isinstance(p,str) and len(p)==2 and p.isascii() and p.isdecimal()
                and self._scope.account==f"practice:{a}:{p}"
                and getattr(k._safe_request,"__func__",None) is kw.KisAPI._safe_request
                and kw.kis_http_enabled())

    def capture(self,*,owner,phase,basis):
        """Worker-side one attempt per declared symbol; never on protection tick."""
        # Only one source worker may enter the KIS request at once. A
        # protection reader never acquires this lock.
        if not self._capture_lock.acquire(blocking=False):return "KR_TP1_SOURCE_WORKER_BUSY"
        try:
            return self._capture_owned(owner=owner,phase=phase,basis=basis)
        finally:
            self._capture_lock.release()

    def _capture_owned(self,*,owner,phase,basis):
        from trader import kis_wrapper as kw
        if (owner is not self._owner or phase not in _PHASES
                or not isinstance(basis,KRTP1DayBasis) or basis.symbol not in self._allowed
                or not basis.valid(self._scope,basis.symbol) or not self._account_ok()):
            return "KR_TP1_SOURCE_INPUT_UNPROVEN"
        symbol=basis.symbol
        with self._lock:
            if not self._active or symbol in self._invalid:return "KR_TP1_SOURCE_OWNER_STOPPED"
            if symbol in self._attempted:return "KR_TP1_SOURCE_ALREADY_ATTEMPTED"
            self._attempted.add(symbol)
        try:
            start=self._clock()
            if (not _clock(start) or start.astimezone(_KST).date()!=self._scope.trading_date
                    or start<basis.completed_session_close_at):
                return "KR_TP1_SOURCE_PRE_CLOSE_OR_WRONG_DAY"
            choices=kw._pick_tr("practice","DAILY_CHART")
            if not choices or choices[0]!=_TR:return "KR_TP1_SOURCE_TR_UNPROVEN"
            ymd=basis.prior_trade_date.strftime("%Y%m%d")
            params=dict(fid_cond_mrkt_div_code="J",fid_input_iscd=symbol,fid_input_date_1=ymd,
                        fid_input_date_2=ymd,fid_org_adj_prc="1",fid_period_div_code="D")
            headers=self._kis._headers(_TR)
            if not isinstance(headers,Mapping) or headers.get("tr_id")!=_TR:
                return "KR_TP1_SOURCE_REQUEST_HEADER_UNPROVEN"
            # No DB/cache helper, no alternate TR or nested retry. The existing
            # _safe_request still applies its local/global limiter.
            expected_request=dict(params)
            if not self._account_ok():return "KR_TP1_SOURCE_ACCOUNT_CHANGED"
            response=self._kis._safe_request("GET",_BASE+_PATH,headers=headers,params=params,
                         timeout=(2.5,6.0),endpoint="inquire_daily_chart",kr_read_attempt_cap=1)
            observed=self._clock()
            if params!=expected_request:return "KR_TP1_SOURCE_REQUEST_MUTATED"
            captured=_raw_response(response,scope=self._scope,basis=basis,symbol=symbol,request=expected_request,
                                   started=start,observed=observed,generation=self._generation)
        except (ValueError,TypeError,ArithmeticError,AttributeError,KeyError,UnicodeError) as e:
            # Do not return raw source text or account/headers.
            msg=str(e)
            return msg if msg.startswith("KR_TP1_SOURCE_") and msg.isascii() and len(msg)<80 else "KR_TP1_SOURCE_RAW_UNPROVEN"
        except Exception:
            return "KR_TP1_SOURCE_HTTP_UNAVAILABLE"
        with self._lock:
            if (not self._active or symbol in self._invalid or not self._account_ok()
                    or captured.request_id in self._seen_ids):
                return "KR_TP1_SOURCE_OWNER_OR_RECEIPT_UNPROVEN"
            self._seen_ids.add(captured.request_id)
            self._captured[symbol]=captured
        return "KR_TP1_SOURCE_CAPTURED"

    def read(self,*,owner,scope,symbol,basis,now):
        """No transport, generic cache, DB or fallback upgrade in this method."""
        if (owner is not self._owner or scope!=self._scope or symbol not in self._allowed
                or not isinstance(basis,KRTP1DayBasis) or not _clock(now)
                or now.astimezone(_KST).date()!=scope.trading_date or not self._account_ok()):
            return None
        with self._lock:
            record=self._captured.get(symbol)
            if (not self._active or symbol in self._invalid or record is None
                    or record.basis!=basis or record.owner_generation!=self._generation
                    or record.observed_at>now or record.prior.price_basis_digest!=basis.digest()):
                return None
            return record.prior

    def invalidate(self,*,owner,symbol):
        """Existing source proof becomes unusable; no implicit refetch or upgrade."""
        if owner is not self._owner or symbol not in self._allowed:return False
        with self._lock:
            self._invalid.add(symbol);self._captured.pop(symbol,None)
        return True

    def stop(self,owner):
        if owner is not self._owner:return False
        with self._lock:
            self._active=False;self._captured.clear()
        return True
