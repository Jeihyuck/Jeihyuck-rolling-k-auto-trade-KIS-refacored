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
from time import monotonic_ns,sleep,perf_counter_ns,thread_time_ns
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
PRODUCT_ARM=os.environ["PRODUCT_ARM"]
if PRODUCT_ARM!="old":
    from trader.native_minute_capture import NativeMinuteCapture
    import trader.native_minute_capture as product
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

def expected_payload(market,kind,first=True,symbol=None):
    minutes=[35,34,33] if first else [32,31,30]
    rows=[raw(market,i) for i in minutes]
    if kind=="performance":
        rows=[]
        for i in reversed(range(120 if market=="US" else 30)):
            r=raw(market,30);at=datetime(2026,12,24,9,30)+timedelta(minutes=i)
            r["stck_cntg_hour" if market=="KR" else "xhms"]=at.strftime("%H%M%S");rows.append(r)
    if kind=="oversize":rows[0]["unknown_fixture_field"]="x"*9000
    if kind=="ticker":
        for r in rows:r["pdno" if market=="KR" else "symb"]=symbol
    if kind=="duplicate":rows.append(copy.deepcopy(rows[0]))
    elif kind=="conflict":
        r=copy.deepcopy(rows[0]);r["stck_prpr" if market=="KR" else "last"]="10011" if market=="KR" else "100.60";rows.append(r)
    elif kind=="foreign":rows[0]["pdno" if market=="KR" else "symb"]="FOREIGN"
    elif kind=="day":rows[0]["stck_bsop_date" if market=="KR" else "xymd"]="20261223"
    elif kind=="clock":rows[0]["stck_cntg_hour" if market=="KR" else "xhms"]="999999"
    elif kind=="clock_type":rows[0]["stck_cntg_hour" if market=="KR" else "xhms"]=93500
    elif kind=="malformed":rows[0].pop("stck_hgpr" if market=="KR" else "high")
    elif kind=="empty":rows=[]
    elif kind=="reject":return dict(rt_cd="1",msg1="fixture rejected",output2=rows)
    return dict(rt_cd="0",output2=rows)

def run(market):
    cap=Capture();calls=[];transport=[];out=[];limits=[];invalid_outcomes={};timings=[];product_by_symbol={};source_kwargs=[];product_controls={};source_outputs=[];disabled_probes=[]
    if market=="US":
        api=object.__new__(KisUSClient);api._env="practice";api._offline=False;api._tick_context=None;api._stage_deadline=None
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
        body=expected_payload(market,kind,ctx["first"],symbol)
        if kind=="late":sleep(.03)
        resp=FakeResponse(body,{"tr_cont":"M" if market=="US" and ctx["first"] else ""})
        if kind=="redirect":resp.status_code=302
        a=cap.at_return(market,symbol,"NASDAQ" if market=="US" else "KRX",cursor,body,resp.status_code)
        transport.append((a,resp))
        if kind=="request_change":params["SYMB" if market=="US" else "fid_input_iscd"]="CHANGED"
        return resp
    def get_us(url,*,headers,params,timeout,**kw_):return fake_transport("GET",url,headers=headers,params=params,timeout=timeout,**kw_)
    def deny(*a,**kw_):raise AssertionError("no auth/order/other network")
    gate=SimpleNamespace(acquire=lambda **kw_:0.,set_global_cooldown=lambda *a,**kw_:None)
    def new_capture(symbol,**kw_):
        return NativeMinuteCapture(market=market,symbol=symbol,exchange="NASDAQ" if market=="US" else "KRX",
            trading_date=datetime.fromisoformat(DAY).date(),scope_digest=sha256(b"opaque-fixture-only").hexdigest(),**kw_)
    def invoke(symbol,kind,first,cursor,override=None,control=None):
        before=len(calls);ctx.update(symbol=symbol,cursor=cursor,kind=kind,first=first)
        accepted=len(cap.qualified);started=utcnow();deadline=monotonic_ns()+(5_000_000 if kind=="late" else 5_000_000_000)
        pc=None
        if PRODUCT_ARM=="opt":
            if override is not None:pc=override
            elif kind=="valid" and control is None:
                if symbol not in product_by_symbol:product_by_symbol[symbol]=new_capture(symbol)
                pc=product_by_symbol[symbol]
            else:pc=new_capture(symbol,deadline_monotonic_ns=deadline if kind=="late" else None)
        is_product=PRODUCT_ARM=="opt" and type(pc) is NativeMinuteCapture
        old_count=len(pc.snapshot().observations) if is_product else 0
        kwargs={"minute_capture":pc} if PRODUCT_ARM=="opt" else {}
        t0=perf_counter_ns();cpu0=thread_time_ns()
        if market=="US":
            try:result=api.get_us_intraday_1m_page(symbol,"NASDAQ",before_key=cursor,**kwargs)
            except KisUSClientError:result=None
        else:
            try:result=api.get_intraday_candles_today(symbol,start_hhmm=cursor,attempts=1,**kwargs)
            except (RuntimeError,kw.KisTemporaryError,kw.KisPermanentError,kw.DataEmptyError):result=None
        elapsed=(perf_counter_ns()-t0)/1e6;cpu=(thread_time_ns()-cpu0)/1e6
        if kind=="performance":timings.append((elapsed,cpu))
        ended=utcnow();assert len(calls)==before+1
        a,response=transport[-1];wall=datetime.fromisoformat(a.receipt_utc)
        assert started<=wall<=ended and a.raw_body_digest==hashed(response.body)
        original_id=None;obs=None
        if result is not None:
            if market=="US":
                original_id=result["observation_id"];obs=datetime.fromtimestamp(result["observed_epoch"],tz=timezone.utc)
                assert result["requested_at"]<=wall<=obs<=ended
                assert set(result)=={"rows","next_key","requested_at","observed_epoch","observation_id"}
                assert [dump(row) for row in result["rows"]]==[r.raw_json for r in a.rows]
            else:
                original_id=getattr(response,"_nullim_http_request_id",None)
                assert len(original_id)==32 and all(x["_kis_http_observation_id"]==original_id for x in result)
                assert [x["time"] for x in result]==sorted(x["time"] for x in result)
                assert all("observed_at" not in x and "local_sequence" not in x and "raw_index" not in x for x in result)
        if market=="US":normalized=None if result is None else dict(rows=result["rows"],next_key=result["next_key"])
        else:normalized=None if result is None else [{k:v for k,v in row.items() if k!="_kis_http_observation_id"} for row in result]
        source_outputs.append(hashed(normalized))
        v=cap.qualify(a,original_id,obs.isoformat() if obs else None,deadline)
        valid=kind in ("valid","performance","ticker","oversize","request_change") and control!="id_replay"
        assert (v is not None)==valid,(market,kind,control)
        assert len(cap.qualified)==accepted+int(valid)
        if not valid:invalid_outcomes[kind]="RETURNED_NATIVE" if result is not None else "ORIGINAL_REJECTED"
        if v is not None:
            assert not v.broker_authenticated and not v.order_authority and v.request_scoped_only
            assert cap.qualify(a,original_id,v.original_client_observed_utc,deadline) is None
            assert len(cap.qualified)==accepted+1
            out.append(v)
        if pc is not None and not is_product:
            assert source_kwargs[-1] is False
            product_controls[control]="IGNORED_WRONG_TYPE"
        if is_product:
            snap=pc.snapshot()
            expected_record=valid and control not in ("owner","attempt_cap","row_cap","byte_cap","scope","clock_failure","capture_failure","oversize","clock_regression","client_reuse","request_change")
            if expected_record:
                assert source_kwargs[-1] is True
                assert len(snap.observations)==old_count+1 and snap.latest_observation==snap.observations[-1]
                rec=snap.latest_observation
                assert rec.local_receipt_ordinal==snap.last_arrival_ordinal
                assert rec.native_response_id_sha256==sha256(original_id.encode()).hexdigest()
                assert rec.symbol==symbol and rec.requested_cursor==cursor and rec.market==market
                assert rec.received_utc>=wall and rec.received_utc<=ended
                assert rec.local_received_monotonic_ns>=a.receipt_mono_ns
                if market=="US":
                    assert rec.client_requested_utc==result["requested_at"] and rec.client_observed_utc==obs
                    assert rec.client_requested_utc<=rec.received_utc<=rec.client_observed_utc
                else:
                    assert rec.client_requested_utc is None and rec.client_observed_utc is None
                assert len(rec.rows)==len(a.rows)
                for x,y in zip(rec.rows,a.rows):
                    assert x.raw_index==y.index and x.parsed_row_sha256==y.digest
                    native=datetime.fromisoformat(y.native_exchange_at)
                    assert x.native_day==native.strftime("%Y%m%d") and x.native_time==native.strftime("%H%M%S")
                    assert not hasattr(x,"raw_json")
                assert not rec.scope_authenticated and not rec.current_source_authority and not rec.order_authority
                assert rec.all_raw_symbols_proven==(kind=="ticker")
                assert snap.last_status==("DIAGNOSTIC_CAPTURED" if kind=="ticker" else "REQUEST_SCOPE_ONLY")
            else:
                assert len(snap.observations)==old_count
                if control!="owner":assert snap.latest_observation is None
            if control:
                product_controls[control]=snap.last_status
            elif not valid:
                product_controls[kind]=snap.last_status
        return v,result
    from contextlib import ExitStack
    source_name="_get" if market=="US" else "_safe_request"
    actual_source=getattr(api,source_name)
    def wrapper(*a,**kw_):
        source_kwargs.append("_minute_capture_stamp" in kw_)
        return actual_source(*a,**kw_)
    setattr(api,source_name,wrapper)
    with ExitStack() as stack:
        if PRODUCT_ARM=="default":
            for name in ("invalidate_minute_capture","begin_minute_capture","check_minute_request","stamp_minute_transport","bind_minute_parsed_response","record_minute_capture","minute_capture_deadline","monotonic_ns"):
                disabled_probes.append(stack.enter_context(patch.object(product,name,side_effect=AssertionError("disabled capture work"))))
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
        cursor="" if market=="US" else "093600"
        for kind in ("duplicate","conflict","foreign","day","clock","malformed","empty","reject","late"):
            invoke(symbol,kind,True,cursor)
        assert len(calls)==2*N+9 and len(cap.qualified)==2*N and len(out)==2*N
        base=dict(actual_fake_gets=len(calls),shape_only_receipts=len(out),raw_rows=sum(len(a.rows) for a in cap.arrivals),
                    invalid_original_outcomes=dict(invalid_outcomes),source_outputs_sha256=hashed(source_outputs),denied9=True)
        if PRODUCT_ARM=="opt":
            assert all(len(x.snapshot().observations)==2 for x in product_by_symbol.values())
            assert all(x.snapshot().last_arrival_ordinal==2 for x in product_by_symbol.values())
            assert product_controls==dict(duplicate="DUPLICATE_NATIVE_MINUTE",conflict="DUPLICATE_NATIVE_MINUTE",foreign="ROW_SCOPE_UNPROVEN",
                day="NATIVE_CLOCK_UNPROVEN",clock="NATIVE_CLOCK_UNPROVEN",malformed="ROW_UNPROVEN",
                empty="CAPTURE_CAPACITY_OR_EMPTY" if market=="US" else "ARRIVAL_UNQUALIFIED",reject="ARRIVAL_UNQUALIFIED",late="CAPTURE_LATE"),product_controls
        # Measured same original method and complete-sized fake native page.
        # Capture object construction excluded: actual source return capture
        # measured, external transport stub common to all paired arms.
        perf_start=len(calls)
        for i in range(N):
            s=("USR"+str(i).zfill(2)) if market=="US" else str(100000+i)
            for _ in range(5):
                invoke(s,"performance",True,"" if market=="US" else "113000")
        assert len(calls)-perf_start==5*N and len(timings)==5*N
        perf_outputs=hashed(source_outputs[perf_start:])
        perf_counts=dict(calls=5*N,rows_per_page=120 if market=="US" else 30,outputs_sha256=perf_outputs)
        controls_start=len(calls)
        if PRODUCT_ARM=="opt":
            from concurrent.futures import ThreadPoolExecutor
            from uuid import UUID
            c=new_capture(symbol,max_attempts=1)
            invoke(symbol,"valid",True,cursor,override=c,control="attempt_cap_first")
            invoke(symbol,"valid",True,cursor,override=c,control="attempt_cap")
            assert c.snapshot().latest_observation is None and len(c.snapshot().observations)==1
            assert c.snapshot().last_arrival_ordinal==1
            invoke(symbol,"valid",True,cursor,override=new_capture(symbol,max_rows=2),control="row_cap")
            invoke(symbol,"valid",True,cursor,override=new_capture(symbol,max_bytes=1),control="byte_cap")
            invoke(symbol,"valid",True,cursor,override=new_capture("FOREIGN" if market=="US" else "999999"),control="scope")
            invoke(symbol,"valid",True,cursor,override=object(),control="wrong_type")
            c=new_capture(symbol)
            invoke(symbol,"valid",True,cursor,override=c,control="owner_first")
            before=c.snapshot()
            with ThreadPoolExecutor(max_workers=1) as pool:
                pool.submit(invoke,symbol,"valid",True,cursor,c,"owner").result(timeout=5)
            assert c.snapshot()==before and not c.snapshot().latest_observation.current_source_authority
            with patch.object(product,"monotonic_ns",side_effect=RuntimeError("fixture clock unavailable")):
                invoke(symbol,"valid",True,cursor,override=new_capture(symbol),control="clock_failure")
            with patch.object(product,"record_minute_capture",side_effect=RuntimeError("fixture record unavailable")):
                invoke(symbol,"valid",True,cursor,override=new_capture(symbol),control="capture_failure")
            invoke(symbol,"oversize",True,cursor,override=new_capture(symbol),control="oversize")
            invoke(symbol,"ticker",True,cursor,override=new_capture(symbol),control="ticker")
            c=new_capture(symbol)
            fixed=UUID("12345678-1234-4abc-8abc-1234567890ab")
            with patch("uuid.uuid4",return_value=fixed):
                invoke(symbol,"valid",True,cursor,override=c,control="id_replay_first")
                invoke(symbol,"valid",True,cursor,override=c,control="id_replay")
            assert c.snapshot().last_arrival_ordinal==2 and len(c.snapshot().observations)==1
            # Same original response but wrong selected request context at
            # return, HTTP302 and non-string native clock cannot qualify.
            invoke(symbol,"request_change",True,cursor,override=new_capture(symbol),control="request_change")
            invoke(symbol,"redirect",True,cursor,override=new_capture(symbol),control="redirect")
            invoke(symbol,"clock_type",True,cursor,override=new_capture(symbol),control="clock_type")
            # UTC regression at capture stamp, after a prior valid arrival.
            c=new_capture(symbol)
            invoke(symbol,"valid",True,cursor,override=c,control="clock_regression_first")
            older=c.snapshot().latest_observation.received_utc-timedelta(seconds=1)
            class RegressedClock(datetime):
                @classmethod
                def now(cls,tz=None):return cls.fromtimestamp(older.timestamp(),tz=tz)
            with patch.object(product,"datetime",RegressedClock):
                invoke(symbol,"valid",True,cursor,override=c,control="clock_regression")
            # Same owner thread, different original client instance.
            c=new_capture(symbol)
            invoke(symbol,"valid",True,cursor,override=c,control="client_first")
            original_api=api
            other=object.__new__(type(api));other.__dict__.update(api.__dict__)
            other.__dict__.pop(source_name,None)
            other_source=getattr(other,source_name)
            def other_wrapper(*a,**kw_):
                source_kwargs.append("_minute_capture_stamp" in kw_)
                return other_source(*a,**kw_)
            setattr(other,source_name,other_wrapper)
            api=other
            try:invoke(symbol,"valid",True,cursor,override=c,control="client_reuse")
            finally:api=original_api
            # Prior valid observation then original early errors, before GET.
            # No stale latest, new ordinal, or extra fake request.
            def early_failure(label,action):
                c=new_capture(symbol)
                invoke(symbol,"valid",True,cursor,override=c,control=label+"_first")
                before=c.snapshot();count=len(calls)
                try:action(c)
                except (RuntimeError,ValueError):pass
                else:raise AssertionError("expected original early failure")
                after=c.snapshot()
                assert len(calls)==count and after.latest_observation is None and after.observations==before.observations
                assert after.last_arrival_ordinal==before.last_arrival_ordinal and after.last_status=="SOURCE_REQUEST_UNQUALIFIED"
                product_controls[label]=after.last_status
            def header_failure(c):
                name="_build_headers" if market=="US" else "_headers"
                with patch.object(api,name,side_effect=RuntimeError("fixture header failure")):
                    if market=="US":api.get_us_intraday_1m_page(symbol,"NASDAQ",minute_capture=c)
                    else:api.get_intraday_candles_today(symbol,start_hhmm=cursor,attempts=1,minute_capture=c)
            early_failure("header_early",header_failure)
            if market=="US":
                def offline_failure(c):
                    with patch.object(api,"_offline",True):api.get_us_intraday_1m_page(symbol,"NASDAQ",minute_capture=c)
                early_failure("offline_or_limiter_early",offline_failure)
                def bad_cursor(c):api.get_us_intraday_1m_page(symbol,"NASDAQ",before_key="invalid",minute_capture=c)
                early_failure("cursor_or_symbol_early",bad_cursor)
            else:
                def limiter_failure(c):
                    with patch.object(api._limiter,"wait",side_effect=RuntimeError("fixture limiter failure")):
                        api.get_intraday_candles_today(symbol,start_hhmm=cursor,attempts=1,minute_capture=c)
                early_failure("offline_or_limiter_early",limiter_failure)
                def bad_symbol(c):
                    try:api.get_intraday_candles_today(None,start_hhmm=cursor,attempts=1,minute_capture=c)
                    except AttributeError as exc:raise RuntimeError("original bad symbol") from exc
                early_failure("cursor_or_symbol_early",bad_symbol)
            assert len(calls)-controls_start==24
            want=dict(attempt_cap="CAPTURE_CAPACITY",row_cap="CAPTURE_CAPACITY_OR_EMPTY",byte_cap="CAPTURE_CAPACITY",
                scope="REQUEST_SCOPE_UNPROVEN",wrong_type="IGNORED_WRONG_TYPE",owner="REQUEST_SCOPE_ONLY",
                clock_failure="CLOCK_UNPROVEN",capture_failure="ARRIVAL_UNQUALIFIED",oversize="ROW_UNPROVEN",
                ticker="DIAGNOSTIC_CAPTURED",id_replay="RESPONSE_REPLAY",request_change="REQUEST_CONTEXT_UNPROVEN",
                redirect="HTTP_STATUS_UNPROVEN" if market=="US" else "ARRIVAL_UNQUALIFIED",clock_type="NATIVE_CLOCK_UNPROVEN",
                clock_regression="CLOCK_UNPROVEN",client_reuse="CLIENT_INSTANCE_UNPROVEN",
                header_early="SOURCE_REQUEST_UNQUALIFIED",offline_or_limiter_early="SOURCE_REQUEST_UNQUALIFIED",
                cursor_or_symbol_early="SOURCE_REQUEST_UNQUALIFIED")
            for k,value in want.items():assert product_controls[k]==value,(k,product_controls)
        else:
            assert len(calls)==controls_start and not any(source_kwargs)
            for probe in disabled_probes:probe.assert_not_called()
    assert len(source_kwargs)==len(calls)
    assert len(limits)==len(calls)+(1 if PRODUCT_ARM=="opt" and market=="KR" else 0) # original limiter before header failure
    assert all(r.digest==sha256(r.raw_json.encode()).hexdigest() for a in cap.arrivals for r in a.rows)
    return dict(market=market,n=N,base=base,performance=perf_counts,timing=timings,
                product_controls=product_controls,actual_total_fake_gets=len(calls),extra_gets=0,
                order_authority=False,current_source_authority=False)
for market in ("KR","US"):
    result=run(market);print("NATIVE_FORWARD_CAPTURE_PRODUCT",dict(arm=PRODUCT_ARM,**result),flush=True)
