"""Validation-only prior completed US session projection from retained native daily GET.

No HTTP, DB, ATR, policy activation, or order here. A PREP source owner must
supply exact original response/request captures BEFORE history dedupe and
independently retained commitments. The existing history fetch can erase
conflicting duplicate dates; no fresh receipt time is invented for a cache hit.
An isolated fixture asserts source ownership/adjustment facts; neither the
digest nor these booleans prove real authenticated KIS or corporate actions.
"""
from dataclasses import dataclass
from datetime import date,datetime,timedelta
from decimal import Decimal
from hashlib import sha256
import json,re
from zoneinfo import ZoneInfo
from trader.us.market_calendar import (previous_completed_us_session,regular_close_time_for_date,
    us_calendar_load_error,us_calendar_supported_years,is_us_trading_day)
from trader.us.symbols import get_quote_exchange_code
from trader.us.data_provider import normalize_daily_row
from trader.us.execution.kis_us_registry import get_tr_info,KIS_VTS_BASE_URL
from .decision_events import Scope
from .us_tp1_policy_review import PriorDaily

SCHEMA="US_TP1_PRIOR_COMPLETED_NATIVE_V1"
RAW_BASIS="RAW_KIS_MODP0"
NY=ZoneInfo("America/New_York")
DATES=("xymd","date","stck_bsop_date","bas_dt","trad_dvsn")
PRICES=(("high","ovrs_nmix_hgpr","stck_hgpr"),("low","ovrs_nmix_lwpr","stck_lwpr"),
        ("clos","close","stck_clpr","ovrs_nmix_prpr","prpr","last","price"))

def _body(x):return json.dumps(x,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False)
def _sha(x):return sha256(x.encode("utf-8")).hexdigest()
def _digest(x):return type(x) is str and re.fullmatch("[0-9a-f]{64}",x) is not None
def _id(x):return type(x) is str and bool(x) and x==x.strip() and x.upper() not in ("NONE","NULL","UNKNOWN","NA")
def _aware(x):return isinstance(x,datetime) and x.tzinfo is not None and x.utcoffset() is not None
def _scope(s):return [s.market,s.account,s.epoch,s.trading_date.isoformat()]
def _symbol(x):return type(x) is str and x!="TQQQ" and re.fullmatch("[A-Z0-9][A-Z0-9.-]{0,15}",x) is not None
def _day(x):
    if type(x) is not str or not re.fullmatch("[0-9]{8}|[0-9]{4}-[0-9]{2}-[0-9]{2}",x):raise ValueError("native date")
    return datetime.strptime(x.replace("-",""),"%Y%m%d").date()
def _row_day(row):
    if type(row) is not dict or "xymd" not in row:raise ValueError("native xymd")
    d=_day(row["xymd"])
    if any(_day(row[k])!=d for k in DATES[1:] if row.get(k) not in (None,"")):raise ValueError("date aliases")
    return d
def _number(x):
    if type(x) is not str or not re.fullmatch("[0-9]{1,12}(?:\\.[0-9]{1,8})?",x):raise ValueError("native decimal")
    d=Decimal(x)
    if not d.is_finite() or d<=0:raise ValueError("nonpositive")
    return d
def _row_prices(row):
    values=[]
    for keys in PRICES:
        d=_number(row[keys[0]])
        if any(_number(row[k])!=d for k in keys[1:] if row.get(k) not in (None,"")):raise ValueError("price aliases")
        values.append(d)
    h,l,c=values
    # Use original parser as a parity check; retain exact native decimals.
    n=normalize_daily_row(row)
    if not 0<l<=c<=h or h==l or tuple(Decimal(str(n[k])) for k in ("high","low","close"))!=(h,l,c):raise ValueError("OHLC")
    return h,l,c

@dataclass(frozen=True)
class NativeDailyPage:
    scope:Scope
    symbol:str
    exchange:str
    owner_digest:str
    request_id:str
    captured_at:datetime
    request_body:str
    response_body:str
    digest:str

    def computed_digest(self):
        return _sha(_body(dict(schema=SCHEMA,scope=_scope(self.scope),symbol=self.symbol,exchange=self.exchange,
            owner_digest=self.owner_digest,request_id=self.request_id,captured_at=self.captured_at.isoformat(),
            request_body=self.request_body,response_body=self.response_body)))

def freeze_captured_page(*,scope,symbol,exchange,owner_digest,request_id,captured_at,url,tr_id,params,raw_response):
    """Use only original source-bound response at a real capture callback."""
    if (not isinstance(scope,Scope) or scope.market!="US" or not _symbol(symbol)
            or exchange not in ("NASDAQ","NYSE","AMEX") or not _digest(owner_digest)
            or not _id(request_id) or not _aware(captured_at) or type(params) is not dict
            or type(raw_response) is not dict):raise ValueError("unproven source envelope")
    request_body=_body(dict(url=url,tr_id=tr_id,params=params))
    response_body=_body(raw_response)
    if len(response_body)>2_000_000:raise ValueError("bounded native page")
    p=NativeDailyPage(scope,symbol,exchange,owner_digest,request_id,captured_at,request_body,response_body,"")
    from dataclasses import replace
    return replace(p,digest=p.computed_digest())

@dataclass(frozen=True)
class AdjustmentWitness:
    scope:Scope
    symbol:str
    prior_date:date
    raw_daily_basis:str
    entry_price_basis:str
    quote_price_basis:str
    continuity_proven:bool
    basis_identity:str
    source_digest:str
    observed_at:datetime
    def digest(self):
        return _sha(_body(dict(schema=SCHEMA,scope=_scope(self.scope),symbol=self.symbol,
            prior_date=self.prior_date.isoformat(),raw_daily_basis=self.raw_daily_basis,
            entry_price_basis=self.entry_price_basis,quote_price_basis=self.quote_price_basis,
            continuity_proven=self.continuity_proven,basis_identity=self.basis_identity,
            source_digest=self.source_digest,observed_at=self.observed_at.isoformat())))

@dataclass(frozen=True)
class PriorDailyFeature:
    scope:Scope
    symbol:str
    exchange:str
    owner_digest:str
    original_pages:tuple
    prior_date:date
    prior_close_at:datetime
    captured_at:datetime
    original_row_digest:str
    basis_identity:str
    basis_commitment:str
    high:Decimal
    low:Decimal
    close:Decimal
    digest:str
    def computed_digest(self):
        return _sha(_body(dict(schema=SCHEMA,scope=_scope(self.scope),symbol=self.symbol,exchange=self.exchange,
            owner_digest=self.owner_digest,original_pages=self.original_pages,prior_date=self.prior_date.isoformat(),
            prior_close_at=self.prior_close_at.isoformat(),captured_at=self.captured_at.isoformat(),
            original_row_digest=self.original_row_digest,basis_identity=self.basis_identity,basis_commitment=self.basis_commitment,
            high=str(self.high),low=str(self.low),close=str(self.close),source="KIS_DAILY_VERIFIED",raw_basis=RAW_BASIS)))

def _calendar(scope):
    if us_calendar_load_error() or scope.trading_date.year not in us_calendar_supported_years() or not is_us_trading_day(scope.trading_date):raise ValueError("calendar")
    day=previous_completed_us_session(scope.trading_date)
    if day.year not in us_calendar_supported_years() or not is_us_trading_day(day):raise ValueError("prior day calendar unsupported")
    return day,datetime.combine(day,regular_close_time_for_date(day),NY)

def project_original_prior(*,scope,symbol,exchange,expected_owner_digest,pages,expected_page_digests,
                           native_history_rows,native_page_count,native_required_bars,native_max_pages,source_run_complete,verified_original_source,
                           basis,expected_basis_digest,now):
    """One PREP projection, never call native history or storage here."""
    try:
        if (not isinstance(scope,Scope) or scope.market!="US" or not _symbol(symbol) or exchange not in ("NASDAQ","NYSE","AMEX")
                or not _digest(expected_owner_digest) or source_run_complete is not True or verified_original_source is not True
                or not _aware(now) or type(pages) is not tuple or not 1<=len(pages)<=6
                or type(native_page_count) is not int or native_page_count!=len(pages)
                or type(native_required_bars) is not int or not 1<=native_required_bars<=260
                or type(native_max_pages) is not int or not len(pages)<=native_max_pages<=6
                or type(expected_page_digests) is not tuple or len(expected_page_digests)!=len(pages)
                or len(set(expected_page_digests))!=len(pages) or type(native_history_rows) is not list
                or not 1<=len(native_history_rows)<=500):return None
        day,official_close=_calendar(scope)
        if (type(basis) is not AdjustmentWitness or basis.scope!=scope or basis.symbol!=symbol or basis.prior_date!=day
                or (basis.raw_daily_basis,basis.entry_price_basis,basis.quote_price_basis)!=(RAW_BASIS,)*3
                or basis.continuity_proven is not True or not _digest(basis.basis_identity) or not _digest(basis.source_digest)
                or not _aware(basis.observed_at) or not official_close<=basis.observed_at<=now
                or now-basis.observed_at>timedelta(hours=24) or not _digest(expected_basis_digest)
                or basis.digest()!=expected_basis_digest):return None
        tr=get_tr_info("us_daily_price")
        next_day=day;last_time=None;request_ids=set();found=[];returned_projection={}
        for ordinal,(p,expected) in enumerate(zip(pages,expected_page_digests),1):
            if (type(p) is not NativeDailyPage or p.scope!=scope or p.symbol!=symbol or p.exchange!=exchange
                    or p.owner_digest!=expected_owner_digest or not _id(p.request_id) or p.request_id in request_ids
                    or not _digest(expected) or p.digest!=expected or p.computed_digest()!=expected
                    or not _aware(p.captured_at) or not official_close<=p.captured_at<=now
                    or now-p.captured_at>timedelta(hours=24)
                    or last_time is not None and p.captured_at<last_time):return None
            request_ids.add(p.request_id);last_time=p.captured_at
            req=json.loads(p.request_body);raw=json.loads(p.response_body)
            if _body(req)!=p.request_body or _body(raw)!=p.response_body:return None
            expected_request=dict(url=KIS_VTS_BASE_URL+tr["path"],tr_id=tr["tr_id"],params=dict(AUTH="",
                EXCD=get_quote_exchange_code(exchange),SYMB=symbol,GUBN="0",BYMD=next_day.strftime("%Y%m%d"),MODP="0"))
            if req!=expected_request or type(raw) is not dict or raw.get("rt_cd")!="0":return None
            rows=raw.get("output2")
            if type(rows) is not list or not 1<=len(rows)<=500:return None
            dates=[]
            for row in rows:
                d=_row_day(row);dates.append(d)
                if d>next_day or not is_us_trading_day(d):return None
                if d==day:found.append((p,row))
            # Native pages advance backwards based on returned dates. A
            # complete multi-page read cannot silently reintroduce later OHLC.
            used=rows[:native_required_bars]
            used_dates=[_row_day(r) for r in used]
            for d,r in zip(used_dates,used):returned_projection[d]=r
            if ordinal<len(pages) and len(returned_projection)>=native_required_bars:return None
            next_day=min(used_dates)-timedelta(days=1)
        if len(found)!=1:return None
        actual_projection=[returned_projection[d] for d in sorted(returned_projection)][-native_required_bars:]
        if _body(actual_projection)!=_body(native_history_rows):return None
        p,row=found[0];h,l,c=_row_prices(row)
        # Same raw original row must survive the *actual* history return.
        returned=[r for r in native_history_rows if _row_day(r)==day]
        if len(returned)!=1 or _body(returned[0])!=_body(row):return None
        f=PriorDailyFeature(scope,symbol,exchange,expected_owner_digest,expected_page_digests,day,official_close,
            p.captured_at,_sha(_body(row)),basis.basis_identity,expected_basis_digest,h,l,c,"")
        from dataclasses import replace
        return replace(f,digest=f.computed_digest())
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,OverflowError):return None

def read_prior_feature(*,feature,scope,symbol,exchange,expected_owner_digest,expected_feature_digest,
                       expected_basis_identity,now):
    """Small immutable evidence read only; no raw-page scan, DB or API."""
    try:
        f=feature
        if (type(f) is not PriorDailyFeature or f.scope!=scope or f.symbol!=symbol or f.exchange!=exchange
                or f.owner_digest!=expected_owner_digest or f.basis_identity!=expected_basis_identity
                or not _digest(expected_feature_digest) or f.digest!=expected_feature_digest
                or f.computed_digest()!=expected_feature_digest or not _aware(now)
                or now.astimezone(NY).date()!=scope.trading_date
                or not timedelta(0)<=now-f.captured_at<=timedelta(hours=24)):return None
        return PriorDaily(symbol,f.prior_date,f.high,f.low,f.close,"KIS_US_DAILY",True,f.basis_identity,
                         f.digest,f.captured_at),f.prior_close_at
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,OverflowError):return None
