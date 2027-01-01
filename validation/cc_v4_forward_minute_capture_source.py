"""Validation-only original client GET-return receipt capture.

All inputs are synthetic native-shaped fake HTTP responses, historical native
dates, real local arrival clocks. No live source/auth/transport/order. Raw
arrays are frozen only in this isolated fixture before original parsing; no
product capture hook, no authoritative current source, no row clock rewriting.
"""
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime,timezone,timedelta
from decimal import Decimal,InvalidOperation
from hashlib import sha256
from pathlib import Path
from time import monotonic_ns,sleep
from types import SimpleNamespace
from unittest.mock import patch
from zoneinfo import ZoneInfo
import copy,json,os
import requests
from trader.us.execution.kis_us_client import KisUSClient,KisUSClientError
from trader import kis_wrapper as kw
from trader.us.entry_timing.opportunity import normalize_bars
from trader.kr.opening_bar_contract import clean_completed_bars

ROOT=Path(os.environ["CAPTURE_TREE"]).resolve();ARM=os.environ["CAPTURE_ARM"];N=int(os.environ["CC_V4_MINUTE_LOAD"])
assert Path(kw.__file__).resolve().is_relative_to(ROOT)
assert Path(__import__("trader.us.execution.kis_us_client",fromlist=["KisUSClient"]).__file__).resolve().is_relative_to(ROOT)
assert not any(os.getenv(k) for k in ("KIS_APP_KEY","KIS_APP_SECRET","KIS_US_APP_KEY","KIS_US_APP_SECRET","CANO","CANO_US"))
DAY="2026-12-24"
def dump(v):return json.dumps(v,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False)
def hashed(v):return sha256(dump(v).encode()).hexdigest()
def utcnow():return datetime.now(timezone.utc)
def source_at(market,row):
    z=ZoneInfo("Asia/Seoul" if market=="KR" else "America/New_York")
    if not isinstance(row,dict):return None
    d=row.get("stck_bsop_date" if market=="KR" else "xymd")
    t=row.get("stck_cntg_hour" if market=="KR" else "xhms")
    if type(d) is not str or type(t) is not str or len(d)!=8 or len(t)!=6 or not d.isascii() or not t.isascii() or not d.isdigit() or not t.isdigit():return None
    try:return datetime.strptime(d+t,"%Y%m%d%H%M%S").replace(tzinfo=z)
    except ValueError:return None
def raw(market,minute):
    if market=="KR":return dict(stck_bsop_date="20261224",stck_cntg_hour=f"09{minute:02d}00",stck_prpr="10010",
             cntg_vol="120",stck_oprc="10000",stck_hgpr="10020",stck_lwpr="9990")
    return dict(xymd="20261224",xhms=f"09{minute:02d}00",open="100",high="102",low="99",last="100.50",evol="150",eamt="15075")
def row_shape(market,row,symbol):
    at=source_at(market,row)
    if at is None or at.date().isoformat()!=DAY or at.second:return False
    # Broker rows do not always repeat symbol. Any explicit conflicting
    # native field is ineligible; absent field leaves REQUEST_SCOPE_ONLY.
    fields=("pdno","stck_shrn_iscd") if market=="KR" else ("symb","symbol")
    if any(k in row and row[k]!=symbol for k in fields):return False
    names=("stck_oprc","stck_hgpr","stck_lwpr","stck_prpr","cntg_vol") if market=="KR" else ("open","high","low","last","evol")
    try:o,h,l,c,v=(Decimal(str(row[k])) for k in names)
    except (KeyError,InvalidOperation,ValueError,TypeError):return False
    return all(x.is_finite() for x in (o,h,l,c,v)) and 0<l<=min(o,c)<=max(o,c)<=h and v>=0 and v==v.to_integral_value() and (market!="KR" or v>0)

@dataclass(frozen=True)
class RawRow:
    index:int
    local_ordinal:int
    native_exchange_at:str|None
    raw_json:str
    digest:str
@dataclass(frozen=True)
class Arrival:
    wire_order:int
    market:str
    symbol:str
    exchange:str
    requested_cursor:str
    receipt_utc:str
    receipt_mono_ns:int
    raw_body_digest:str
    rows:tuple[RawRow,...]
    status:int
    response_code:str
@dataclass(frozen=True)
class ShapeEvidence:
    arrival:Arrival
    native_receipt_id:str
    original_client_observed_utc:str|None
    request_scoped_only:bool
    broker_authenticated:bool=False
    order_authority:bool=False
class Capture:
    def __init__(self):self.arrivals=[];self.ordinal=0;self.qualified={};self.last_mono=0
    def at_return(self,market,symbol,exchange,cursor,body,status):
        # This runs at the fake transport return, BEFORE actual client
        # transforms the raw response. Local ordinals are arrival order,
        # not exchange/WS sequence, and never assigned to old store rows.
        now=utcnow();mono=monotonic_ns();assert mono>=self.last_mono;self.last_mono=mono
        rows=[]
        for index,row in enumerate(body.get("output2") if isinstance(body.get("output2"),list) else []):
            self.ordinal+=1;at=source_at(market,row)
            raw_json=dump(row)
            rows.append(RawRow(index,self.ordinal,at.isoformat() if at is not None else None,raw_json,sha256(raw_json.encode()).hexdigest()))
        a=Arrival(len(self.arrivals)+1,market,symbol,exchange,cursor,now.isoformat(),mono,hashed(body),tuple(rows),
                   status,str(body.get("rt_cd") or ""))
        self.arrivals.append(a);return a
    def qualify(self,a,rid,observed,deadline):
        # Shape-only, fixture capture. No source attestation from a caller's
        # hash; admission requires original successful client method and exact
        # matching response in the test harness. A production hook is absent.
        if (not isinstance(rid,str) or not rid or rid in self.qualified or a.status!=200 or a.response_code!="0"
                or not a.rows or a.receipt_mono_ns>deadline
                or any(not row_shape(a.market,json.loads(r.raw_json),a.symbol) for r in a.rows)):return None
        times=[r.native_exchange_at for r in a.rows]
        if len(set(times))!=len(times):return None # duplicate/conflict raw minute retained, never resolves it
        v=ShapeEvidence(a,rid,observed,True);self.qualified[rid]=v;return v
class FakeResponse:
    def __init__(self,body,meta):
        self.body=body;self.headers=meta;self.status_code=200;self.text=dump(body);self.url="https://fixture.invalid"
    def raise_for_status(self):return None
    def json(self):return copy.deepcopy(self.body)

def expected_payload(market,kind,first=True):
    minutes=[35,34,33] if first else [32,31,30]
    rows=[raw(market,i) for i in minutes]
    if kind=="duplicate":rows.append(copy.deepcopy(rows[0]))
    elif kind=="conflict":
        r=copy.deepcopy(rows[0]);r["stck_prpr" if market=="KR" else "last"]="10011" if market=="KR" else "100.60";rows.append(r)
    elif kind=="foreign":rows[0]["pdno" if market=="KR" else "symb"]="FOREIGN"
    elif kind=="day":rows[0]["stck_bsop_date" if market=="KR" else "xymd"]="20261223"
    elif kind=="clock":rows[0]["stck_cntg_hour" if market=="KR" else "xhms"]="999999"
    elif kind=="malformed":rows[0].pop("stck_hgpr" if market=="KR" else "high")
    elif kind=="empty":rows=[]
    elif kind=="reject":return dict(rt_cd="1",msg1="fixture rejected",output2=rows)
    return dict(rt_cd="0",output2=rows)

def run(market):
    cap=Capture();calls=[];transport=[];out=[];limits=[];invalid_outcomes={}
    if market=="US":
        api=object.__new__(KisUSClient);api._offline=False;api._tick_context=None;api._stage_deadline=None
        api._base_url="https://fixture.invalid";api.stats=defaultdict(int);api.stats["by_api"]={}
        api._build_headers=lambda tr_id:{"tr_id":tr_id}
        api._apply_rate_limit=lambda *a,**kw_:limits.append("data")
    else:
        api=object.__new__(kw.KisAPI);api.env="practice";api.CANO="fixture-not-account";api.ACNT_PRDT_CD="fixture"
        api._safe_attempts=1;api._safe_max_seconds=18.;api._safe_backoff_base=1.;api._safe_backoff_cap=1.
        api._limiter=SimpleNamespace(wait=lambda *a,**kw_:limits.append("intraday"))
        api._rate_limit_safe_enabled=lambda:False;api._wait_for_http_gap=lambda *a,**kw_:None
        api._wait_before_data_request=lambda *a,**kw_:None
        api._headers=lambda tr_id:{"tr_id":tr_id}
        api.refresh_token=lambda *a,**kw_:(_ for _ in ()).throw(AssertionError("auth prohibited"))
        api._reset_session=lambda *a,**kw_:(_ for _ in ()).throw(AssertionError("unexpected reset"))
    ctx={}
    def fake_transport(method,url,*,headers,params,timeout,**kw_):
        assert method=="GET" and url.endswith("/quotations/inquire-time-itemchartprice")
        assert set(headers).issubset({"tr_id","tr_cont","accept","Connection"})
        symbol=ctx["symbol"];cursor=ctx["cursor"];kind=ctx["kind"]
        if market=="US":
            assert headers["tr_id"]=="HHDFS76950200" and params["SYMB"]==symbol and params["EXCD"]=="NAS"
            assert params["KEYB"]==cursor and (params["PINC"],params["NEXT"])==(("1","1") if cursor else ("0",""))
        else:
            assert headers["tr_id"]=="FHKST03010200" and params["fid_input_iscd"]==symbol and params["fid_input_hour_1"]==cursor
        assert timeout
        calls.append((symbol,cursor,kind))
        body=expected_payload(market,kind,ctx["first"])
        if kind=="late":sleep(.03)
        resp=FakeResponse(body,{"tr_cont":"M" if market=="US" and ctx["first"] else ""})
        a=cap.at_return(market,symbol,"NASDAQ" if market=="US" else "KRX",cursor,body,resp.status_code)
        transport.append((a,resp));return resp
    def get_us(url,*,headers,params,timeout,**kw_):return fake_transport("GET",url,headers=headers,params=params,timeout=timeout,**kw_)
    def deny(*a,**kw_):raise AssertionError("no auth/order/other network")
    gate=SimpleNamespace(acquire=lambda **kw_:0.,set_global_cooldown=lambda *a,**kw_:None)
    def invoke(symbol,kind,first,cursor):
        before=len(calls);ctx.update(symbol=symbol,cursor=cursor,kind=kind,first=first)
        accepted=len(cap.qualified);started=utcnow();deadline=monotonic_ns()+(5_000_000 if kind=="late" else 5_000_000_000)
        if market=="US":
            try:result=api.get_us_intraday_1m_page(symbol,"NASDAQ",before_key=cursor)
            except KisUSClientError:result=None
        else:
            try:result=api.get_intraday_candles_today(symbol,start_hhmm=cursor,attempts=1)
            except (RuntimeError,kw.KisTemporaryError,kw.KisPermanentError,kw.DataEmptyError):result=None
        ended=utcnow();assert len(calls)==before+1
        a,response=transport[-1];wall=datetime.fromisoformat(a.receipt_utc)
        assert started<=wall<=ended and a.raw_body_digest==hashed(response.body)
        original_id=None;obs=None
        if result is not None:
            if market=="US":
                original_id=result["observation_id"];obs=datetime.fromtimestamp(result["observed_epoch"],tz=timezone.utc)
                assert result["requested_at"]<=wall<=obs<=ended
                assert [dump(row) for row in result["rows"]]==[r.raw_json for r in a.rows]
            else:
                original_id=getattr(response,"_nullim_http_request_id",None)
                assert len(original_id)==32 and all(x["_kis_http_observation_id"]==original_id for x in result)
                assert [x["time"] for x in result]==sorted(x["time"] for x in result)
                assert all("observed_at" not in x and "local_sequence" not in x and "raw_index" not in x for x in result)
        v=cap.qualify(a,original_id,obs.isoformat() if obs else None,deadline)
        valid=kind=="valid"
        assert (v is not None)==valid,(market,kind)
        assert len(cap.qualified)==accepted+int(valid)
        if not valid:invalid_outcomes[kind]="RETURNED_NATIVE" if result is not None else "ORIGINAL_REJECTED"
        if v is not None:
            assert not v.broker_authenticated and not v.order_authority and v.request_scoped_only
            assert cap.qualify(a,original_id,v.original_client_observed_utc,deadline) is None # same response replay never reassigns
            assert len(cap.qualified)==accepted+1
            out.append(v)
        return v,result
    from contextlib import ExitStack
    with ExitStack() as stack:
        stack.enter_context(patch.object(requests,"get",side_effect=get_us if market=="US" else deny))
        stack.enter_context(patch.object(requests,"post",side_effect=deny))
        stack.enter_context(patch.object(requests.sessions.Session,"request",side_effect=deny))
        if market=="KR":
            api.session=SimpleNamespace(request=fake_transport)
            for name,val in (("get_kis_gate",lambda:gate),("_breaker_check",lambda *a,**kw_:(False,None)),
                    ("_breaker_record_success",lambda *a,**kw_:None),("_breaker_record_temp_failure",lambda *a,**kw_:None)):
                stack.enter_context(patch.object(kw,name,val))
            stack.enter_context(patch.dict(os.environ,{"FORCE_HTTP":"1","DIAG_KIS_CALLS_ENABLED":"1","KR_SHARED_HTTP_BUDGET_ENABLED":"0","KR_KIS_NATIVE_HTTP_AUDIT":"0"}))
        for i in range(N):
            symbol=("USR"+str(i).zfill(2)) if market=="US" else str(100000+i)
            a,result=invoke(symbol,"valid",True,"" if market=="US" else "093600")
            # Actual client continuation based on original native oldest row,
            # not a fabricated cursor. KR source API uses explicit time anchor.
            cursor=result["next_key"] if market=="US" else "093200"
            if market=="US":assert cursor=="20261224093200"
            b,_=invoke(symbol,"valid",False,cursor)
            assert a.arrival.wire_order<b.arrival.wire_order and a.arrival.receipt_mono_ns<=b.arrival.receipt_mono_ns
            all_rows=list(a.arrival.rows+b.arrival.rows)
            assert [r.local_ordinal for r in all_rows]==sorted(r.local_ordinal for r in all_rows)
            native_sorted=sorted(all_rows,key=lambda r:r.native_exchange_at)
            assert [r.local_ordinal for r in native_sorted]!=sorted(r.local_ordinal for r in native_sorted)
            assert len({r.native_exchange_at for r in all_rows})==6
            if market=="US":
                # Source parser legitimately normalizes historical fixture day
                # at simulated exchange boundary. This is NOT capture wall.
                merged=normalize_bars([json.loads(r.raw_json) for r in all_rows],trade_date=DAY,
                    now_et=datetime(2026,12,24,9,37,tzinfo=ZoneInfo("America/New_York")))
                assert len(merged)==6 and [x["time_et"] for x in merged]==[r.native_exchange_at for r in native_sorted]
            else:
                assert [r.native_exchange_at[-14:-6] for r in a.arrival.rows]==["09:35:00","09:34:00","09:33:00"]
        symbol="USR00" if market=="US" else "100000"
        for kind in ("duplicate","conflict","foreign","day","clock","malformed","empty","reject","late"):
            invoke(symbol,kind,True,"" if market=="US" else "093600")
    assert len(calls)==2*N+9 and len(cap.qualified)==2*N and len(out)==2*N
    assert len(limits)==len(calls)
    # Raw JSON frozen before original parser, never emitted in log; only
    # synthetic aggregate proof and opaque checksum.
    assert all(r.digest==sha256(r.raw_json.encode()).hexdigest() for a in cap.arrivals for r in a.rows)
    return dict(market=market,n=N,actual_fake_gets=len(calls),shape_only_receipts=len(out),raw_rows=sum(len(a.rows) for a in cap.arrivals),
                denied9=True,invalid_original_outcomes=invalid_outcomes,raw_order_preserved=True,chronological_local_sequence_compatible=False,
                original_client_per_row_receipt_clock_available=False,original_client_per_row_sequence_available=False,
                us_page_observed_available=market=="US",kr_response_id_available=market=="KR",broker_authenticated=False,
                order_auth=False,current_source_authority=False,extra_gets=0)
for market in ("KR","US"):
    result=run(market);print("NATIVE_FORWARD_CAPTURE_SOURCE",dict(arm=ARM,**result),flush=True)
