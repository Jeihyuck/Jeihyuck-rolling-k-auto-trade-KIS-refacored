"""Fixture-only exact capture of original KR V3 completed daily adapter.
Actual native KisAPI._safe_request runs against fake HTTP; original MODP0
runner source remains unchanged. Explicit KRX-session witness is synthetic
fixture metadata anchored to official year-end schedule, not live authority.
No TP1 prior-high upgrade, order, real KIS or per-protection GET.
"""
from dataclasses import dataclass
from datetime import date,datetime,timedelta
from decimal import Decimal
from hashlib import sha256
import json
from zoneinfo import ZoneInfo
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.kr_pb1_native_proposal import KRRunnerDailyProof,kr_proof_digest
from trader.kr import us_v3_runner_active as runner

KST=ZoneInfo("Asia/Seoul")
BASE="https://openapivts.koreainvestment.com:29443"
PATH="/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice"
TR="FHKST03010100"
CALENDAR_NOTICE="https://kind.krx.co.kr/external/2026/12/17/000119/20261216003059/99303.htm"
KIND="KR_V3_COMPLETED_NATIVE_FUTURE_FIXTURE_V1"

def dump(v):return json.dumps(v,sort_keys=True,separators=(",",":"),allow_nan=False,ensure_ascii=True)
def digest(v):return sha256(dump(v).encode()).hexdigest()
def require(v):
    if not v:raise ValueError("fixture original runner daily source unproven")
def sha(v,n=64):return type(v) is str and len(v)==n and all(x in "0123456789abcdef" for x in v)
def aware(v):return isinstance(v,datetime) and v.tzinfo is not None and v.utcoffset() is not None
def uint(v):
    require(type(v) is str and v.isascii() and v.isdecimal() and 0<int(v)<10**12)
    return int(v)
def unique(pairs):
    result={}
    for k,v in pairs:
        require(k not in result);result[k]=v
    return result

def exact_fixture_completed_dates():
    out=[];d=date(2026,12,28)
    while len(out)<35:
        if d.weekday()<5 and d!=date(2026,12,25):out.append(d)
        d-=timedelta(days=1)
    return tuple(sorted(out))

@dataclass(frozen=True)
class FixtureSessionCalendar:
    scope:Scope
    entry_date:date
    completed_dates:tuple[date,...]
    post_entry_date:date
    post_entry_close:datetime
    official_notice:str
    def valid(self):
        # Explicit deterministic fixture session calendar (no real calendar
        # entitlement or corporate-action authentication). 12/28 and 12/29
        # are actual KRX year-end trading session dates per official notice.
        return (type(self.scope) is Scope and self.scope.market=="KR" and self.scope.trading_date==date(2026,12,29)
            and self.entry_date==date(2026,12,24) and self.post_entry_date==date(2026,12,28)
            and self.entry_date<self.post_entry_date<self.scope.trading_date
            and aware(self.post_entry_close) and self.post_entry_close.astimezone(KST).date()==self.post_entry_date
            and self.post_entry_close.astimezone(KST).strftime("%H%M%S")=="153000"
            and self.official_notice==CALENDAR_NOTICE and type(self.completed_dates) is tuple
            and self.completed_dates==exact_fixture_completed_dates() and self.completed_dates[-1]==self.post_entry_date
            and self.entry_date in self.completed_dates and all(type(x) is date and x<self.scope.trading_date and x.weekday()<5
                and x!=date(2026,12,25) for x in self.completed_dates))
    def payload(self):
        return dict(fixture_only=True,official_notice=self.official_notice,
            scope=dict(market="KR",account=sha256(self.scope.account.encode()).hexdigest(),epoch=self.scope.epoch,day=self.scope.trading_date.isoformat()),
            entry=self.entry_date.isoformat(),completed_dates=[x.isoformat() for x in self.completed_dates],
            post_entry=self.post_entry_date.isoformat(),post_entry_close=self.post_entry_close.isoformat())

@dataclass(frozen=True)
class FutureRunnerSource:
    calendar:FixtureSessionCalendar
    symbol:str
    cycle:str
    started:datetime
    observed:datetime
    request_id:str
    request_json:str
    raw_body:bytes
    raw_digest:str
    response_header:str
    proof:KRRunnerDailyProof
    def payload(self):
        return dict(kind=KIND,fixture_only=True,actual_source_authenticated=False,calendar=self.calendar.payload(),
            symbol=self.symbol,cycle=self.cycle,started=self.started.isoformat(),observed=self.observed.isoformat(),
            request_id=self.request_id,request_json=self.request_json,raw_digest=self.raw_digest,
            response_header=self.response_header,native_runner_daily_digest=self.proof.digest)
    @property
    def sha256(self):return digest(self.payload())

def expected_request(scope,symbol):
    return dict(fid_cond_mrkt_div_code="J",fid_input_iscd=symbol,
        fid_input_date_1=(scope.trading_date-timedelta(days=120)).strftime("%Y%m%d"),
        fid_input_date_2=scope.trading_date.strftime("%Y%m%d"),fid_org_adj_prc="0",fid_period_div_code="D")

def parse_original_rows(raw_body,*,calendar,symbol):
    require(type(raw_body) is bytes and 0<len(raw_body)<=128*1024 and calendar.valid())
    p=json.loads(raw_body.decode("utf-8"),object_pairs_hook=unique,
        parse_constant=lambda _:(_ for _ in ()).throw(ValueError("nonfinite original native JSON")))
    require(type(p) is dict and p.get("rt_cd")=="0" and not p.get("_diag_stub") and not p.get("_kis_disabled")
        and not any(str(p.get(k) or "").strip() for k in ("ctx_area_fk100","ctx_area_nk100","CTX_AREA_FK100","CTX_AREA_NK100"))
        and type(p.get("output1")) is dict and p["output1"].get("stck_shrn_iscd")==symbol
        and type(p.get("output2")) is list and 1<=len(p["output2"])<=100)
    rows=[];dates=set();forming=0
    for row in p["output2"]:
        require(type(row) is dict and not any(row.get(k) for k in ("_diag_stub","_kis_disabled","synthetic","is_synthetic")))
        raw=row["stck_bsop_date"]
        require(type(raw) is str and len(raw)==8 and raw.isascii() and raw.isdecimal())
        d=datetime.strptime(raw,"%Y%m%d").date();require(d not in dates and d<=calendar.scope.trading_date);dates.add(d)
        hi,lo,cl,op=(uint(row[k]) for k in ("stck_hgpr","stck_lwpr","stck_clpr","stck_oprc"))
        require(lo<=cl<=hi and lo<=op<=hi)
        if d==calendar.scope.trading_date:
            forming+=1;continue
        require(d in calendar.completed_dates)
        rows.append(dict(date=d.isoformat(),high=float(hi),low=float(lo),close=float(cl)))
    require(forming<=1 and {date.fromisoformat(r["date"]) for r in rows}==set(calendar.completed_dates)
        and max(r["date"] for r in rows)==calendar.post_entry_date.isoformat())
    return tuple(rows)

def verify_source(source,*,scope,symbol,cycle,entry_date):
    try:
        require(type(source) is FutureRunnerSource and source.calendar.valid() and source.calendar.scope==scope
            and source.calendar.entry_date==entry_date and source.symbol==symbol and source.cycle==cycle
            and scope.market=="KR" and aware(source.started) and aware(source.observed)
            and source.calendar.post_entry_close<source.started<=source.observed
            and source.started.astimezone(KST).date()==source.observed.astimezone(KST).date()==scope.trading_date
            and source.observed-source.started<=timedelta(seconds=10) and sha(source.request_id,32)
            and source.request_json==dump(expected_request(scope,symbol))
            and source.response_header in ("","D","E") and sha(source.raw_digest)
            and sha256(source.raw_body).hexdigest()==source.raw_digest)
        bars=parse_original_rows(source.raw_body,calendar=source.calendar,symbol=symbol)
        require(type(source.proof) is KRRunnerDailyProof and source.proof.valid(scope,symbol,cycle)
            and source.proof.source=="kis" and source.proof.rows==bars and source.proof.digest==kr_proof_digest(bars))
        return True
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,UnicodeDecodeError):return False

def capture_future_runner(kis,*,scope,symbol,cycle,calendar,clock,api_module):
    """Original direct adapter, one fake native request, exact independent raw capture.
    Reject pre-existing runner cache rather than assuming it is current source.
    """
    require(type(calendar) is FixtureSessionCalendar and calendar.valid() and calendar.scope==scope
        and type(symbol) is str and symbol.isascii() and symbol.isdecimal() and len(symbol)==6 and symbol!="122630"
        and callable(clock) and kis.env=="practice" and scope.account=="practice:"+str(kis.CANO)+":"+str(kis.ACNT_PRDT_CD)
        and kis._safe_request.__func__ is api_module.KisAPI._safe_request
        and api_module.API_BASE_URL==BASE)
    cache_key=(str(kis.CANO),symbol,scope.trading_date.isoformat())
    require(cache_key not in runner._NATIVE_CACHE)
    started=clock();records=[]
    original=kis._safe_request
    def observed(*a,**kw):
        result=original(*a,**kw)
        # Freeze the actual response and request fields at original native
        # return, before the older adapter consumes another .json() call.
        # Later object mutation cannot change this captured raw provenance.
        observed_at=clock();body=getattr(result,"content",None)
        headers=getattr(result,"headers",{})
        records.append(dict(args=tuple(a),request_json=dump(kw["params"]),tr=kw["headers"].get("tr_id"),
            timeout=tuple(kw["timeout"]),status=result.status_code,request_id=getattr(result,"_nullim_http_request_id",None),
            body=bytes(body) if type(body) is bytes else None,cont=tuple(v for k,v in headers.items() if str(k).lower()=="tr_cont"),
            observed=observed_at))
        return result
    from unittest.mock import patch
    try:
        with patch.object(kis,"_safe_request",side_effect=observed):
            bars,src=runner.load_kr_kis_native_completed_daily(kis=kis,code=symbol,today=scope.trading_date)
        require(src=="kis" and type(bars) is list and len(records)==1)
        rec=records[0];cont=rec["cont"];body=rec["body"]
        require(rec["args"]==("GET",BASE+PATH) and rec["tr"]==TR and rec["request_json"]==dump(expected_request(scope,symbol))
            and rec["timeout"]==(2.5,6.0) and rec["status"]==200 and type(body) is bytes
            and sha(rec["request_id"],32) and len(cont)<=1 and (not cont or cont[0] in ("","D","E")))
        exact=parse_original_rows(body,calendar=calendar,symbol=symbol)
        require(tuple(bars)==exact)
        proof=KRRunnerDailyProof(scope,symbol,cycle,"kis",exact,kr_proof_digest(exact),True)
        source=FutureRunnerSource(calendar,symbol,cycle,started,rec["observed"],rec["request_id"],rec["request_json"],
            body,sha256(body).hexdigest(),cont[0] if cont else "",proof)
        require(verify_source(source,scope=scope,symbol=symbol,cycle=cycle,entry_date=calendar.entry_date))
        return source
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,UnicodeDecodeError):
        # Invalid independently observed source must not remain a usable
        # cache entry in this isolated fixture only; existing original
        # cache/default product code unchanged.
        runner._NATIVE_CACHE.pop(cache_key,None)
        return None
