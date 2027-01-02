"""Isolated actual original KR observer source/notification workload, no order/auth."""
from contextlib import ExitStack
from copy import deepcopy
from datetime import datetime,timedelta,timezone
import hashlib,json,logging,os,time,threading,sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from trader import kis_wrapper as kw
from trader.kr import kis_shared_http_budget as shared, opening_bar_contract as ob
from trader.kr import entry_priority_queue as eq,locked_minute_events as events
from trader.account_state import get_account_key
from trader.marketdata import kr_ws_shared
from scripts import kr_opening_observer as obs
ARM=os.environ["KR_SOURCE_ARM"]
if ARM=="fixed":
    from trader.kr import native_minute_receipt as receipt
DAY="2026-12-24";NATIVE_DAY="20261224";ACCOUNT="practice:00000000:01"
OPEN=datetime(2026,12,24,9,0,tzinfo=ob.KST)
ROOT=Path(os.environ["KR_SOURCE_ROOT"]);N=int(os.environ["KR_SOURCE_HOLDS"])
BASE=os.environ["KR_SOURCE_BASE"]
logging.disable(logging.CRITICAL)

def row(i):
    p=(40 if i<30 else 34 if i==30 else 33 if i==31 else 20+i%8)*1000
    return dict(stck_bsop_date=NATIVE_DAY,stck_cntg_hour=(OPEN+timedelta(minutes=i)).strftime("%H%M%S"),
        stck_prpr=str(p),cntg_vol=str(100 if i<30 else 180),stck_oprc=str(p),stck_hgpr=str(p+100),stck_lwpr=str(p-1000))

class Source:
    def __init__(self):
        self.start=time.monotonic()
        self.base=OPEN+timedelta(minutes=38,seconds=5)
        self.trace=[];self.ids=set()
        self.api=object.__new__(kw.KisAPI);a=self.api
        a.env="practice";a.CANO="00000000";a.ACNT_PRDT_CD="01"
        a._safe_attempts=1;a._safe_max_seconds=18.;a._safe_backoff_base=1.2;a._safe_backoff_cap=8.
        a._limiter=SimpleNamespace(wait=lambda *x,**k:None)
        a._headers=lambda tr:{"tr_id":tr}
        a._rate_limit_safe_enabled=lambda:False
        a._wait_for_http_gap=lambda *x,**k:None;a._wait_before_data_request=lambda *x,**k:None
        a._concurrency_sem=threading.Semaphore(1)
        a.session=SimpleNamespace(request=self.get)
        # Explicit original native quote parser, no legacy WS/cache IO. Observer
        # invokes its real get_kr_observer_quote and the one native quote branch.
        a.get_price_snapshot=lambda code,market="J":a.get_price_quote(code,attempts=1,retry_cap=1,native_rest_only=True)
        assert get_account_key(env="practice",kis=a)==get_account_key(env="practice")==ACCOUNT
    def clock(self):return self.base+timedelta(seconds=time.monotonic()-self.start)
    def sample(self):return self.clock().astimezone(timezone.utc),time.monotonic_ns()
    def get(self,method,url,**kwargs):
        assert method=="GET"
        p=kwargs["params"];code=p["fid_input_iscd"];assert code in wanted and p["fid_cond_mrkt_div_code"]=="J"
        if url.endswith("/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice"):
            hour=p["fid_input_hour_1"]
            eligible=[row(i) for i in range(39) if int(row(i)["stck_cntg_hour"])<=int(hour)]
            rows=eligible[-30:]
            body=dict(rt_cd="0",output2=rows)
            self.trace.append(("minute",code,hour[:4],len(rows)))
        elif url.endswith("/uapi/domestic-stock/v1/quotations/inquire-price"):
            body=dict(rt_cd="0",output=dict(stck_bsop_date=NATIVE_DAY,stck_cntg_hour=self.clock().strftime("%H%M%S"),
                stck_prpr="25000",bidp1="24990",askp1="25010",wghn_avrg_stck_prc="19000",acml_vol="12345"))
            self.trace.append(("price",code,"J",1))
        else:raise AssertionError("unexpected native fake endpoint")
        raw=json.dumps(body,sort_keys=True,separators=(",",":")).encode("utf-8")
        return SimpleNamespace(status_code=200,text=raw.decode(),content=raw,headers={},json=lambda:json.loads(raw),raise_for_status=lambda:None)

class ModuleClock:
    def __init__(self,source):self.source=source
    def time(self):return self.source.clock().timestamp()
    def __getattr__(self,key):return getattr(time,key)

def prep():
    out=ROOT/"runtime"/"kr"/"watchlist"/DAY;out.mkdir(parents=True,exist_ok=True)
    rows=[]
    for i in range(30):
        c=f"{10000+i:06d}"
        rows.append(dict(code=c,rank_final30=i+1,entry_style_selected="ENTRY_PULLBACK" if i<N+8 else "",
            pullback_score=100-i if i<N+8 else 0))
    (out/"final30_scored.json").write_text(json.dumps(rows,sort_keys=True))
    (out/"prep_contract.json").write_text(json.dumps(dict(trade_date=DAY,env="practice",market="KR",contract_ok=True,trade_can_proceed=True,
        final30_rows=30,as_of="2026-12-23",expected_as_of="2026-12-23",contract_hash="fixture-prep",prep_run_id="fixture-run")))
    held=[x["code"] for x in rows[:N]]
    expected=[x["code"] for x in rows[N:N+8]]
    result=eq.publish_prep_collection(date=DAY,account_scope=ACCOUNT,now=OPEN-timedelta(minutes=5),prep_run_id="fixture-run",
        eligibility_proof=dict(verified=True,is_order_authorization=False,excluded_codes=held,reason="SYNTHETIC_ISOLATED_HELD_ROSTER"))
    assert result["hot"]+result["warm"]==expected,result
    lock=eq.load_prep_collection(date=DAY,account_scope=ACCOUNT,now=OPEN+timedelta(minutes=38))
    assert lock["hot"]+lock["warm"]==expected and lock["is_order_authorization"] is False
    return expected,lock

def run(source,seen):
    start=len(source.trace);wall=time.perf_counter_ns();cpu=time.process_time_ns()
    actual=obs.run_once(kis=source.api,codes=wanted,observed_at=source.clock(),sleep_between=0,
        refresh_clock=source.clock,observation_styles=lock["observation_styles"])
    assert actual["completed"]==8 and actual["unknown"]==0 and actual["coverage_ok"]==8 and actual["vwap_unverified"]==0,actual
    notice=events.read_new_verified_events(date=DAY,account_scope=ACCOUNT,now=source.clock(),seen=seen)
    expected_keys=set(wanted)
    assert len(notice)==8 and {x["code"] for x in notice}==expected_keys,notice
    results=[]
    for e in notice:
        code=e["code"]
        p=ob.load_opening_proof(env="practice",account_scope=ACCOUNT,code=code,now=source.clock())
        assert p and p["sha256"]==e["proof_sha256"] and len(p["bars"]) in (29,38) and not p["source_conflicts"]
        assert e["is_order_authorization"] is False and e["trading_epoch_id"]==lock["epoch"]
        if ARM=="fixed":assert p["receipt_scope_sha256_v2"] and len(p["receipt_observation_highwater_v2"])==len(p["bars"])
        inputs=dict(env="practice",account_scope=ACCOUNT,code=code,now=source.clock(),style="ENTRY_PULLBACK",
            setup_ok=True,trigger_ok=True,pivot=40000,order_price=25000)
        with patch.dict(os.environ,{"KR_PB1_ENTRY_OPPORTUNITY_POLICY":"LEGACY_V1"}):
            a=ob.evaluate_proof_for_candidate(**inputs)
        assert a["state"]=="READY_SHADOW" and a["not_order_authorization"] is True,a
        with patch.dict(os.environ,{"KR_PB1_ENTRY_OPPORTUNITY_POLICY":"US_ALIGNED_V2"}):
            b=ob.evaluate_proof_for_candidate(**inputs)
        assert b["not_order_authorization"] is True,b
        seen[code]=e["bar_ts"]+"|"+e["proof_sha256"]
        # Ignore observation-age/time/digest fields; exact original economic bars
        # and source-independent verdict states/reasons/maximum price retained.
        results.append(dict(code=code,tier=e["tier"],bar_ts=e["bar_ts"],epoch=e["trading_epoch_id"],
            bars=p["bars"],vwap=p["vwap"],legacy=[a.get(k) for k in ("state","reason","max_entry_price")],
            active=[b.get(k) for k in ("state","reason","max_entry_price")]))
    wall=(time.perf_counter_ns()-wall)/1e6;cpu=(time.process_time_ns()-cpu)/1e6
    trace=source.trace[start:]
    d=hashlib.sha256(json.dumps(results,sort_keys=True,separators=(",",":")).encode()).hexdigest()
    return dict(wall=wall,cpu=cpu,trace=trace,digest=d,states=[(x["legacy"][0],x["active"][0]) for x in results])

if __name__=="__main__":
    ROOT.mkdir(parents=True,exist_ok=True)
    source=Source()
    gate=SimpleNamespace(acquire=lambda **k:0.0,set_global_cooldown=lambda *a,**k:None,wait_until_allowed=lambda *a,**k:True)
    with ExitStack() as st:
        st.enter_context(patch.dict(os.environ,{"KIS_DATA_RETRY_MAX":"1","PB1_KIS_RATE_LIMIT_SAFE":"0","STRATEGY_MODE":"",
            "DIAG_KIS_CALLS_ENABLED":"1","FORCE_HTTP":"1","KR_PB1_OBSERVER_ONLY":"0","KR_KIS_NATIVE_HTTP_AUDIT":"1",
            "KR_PB1_ENTRY_OPPORTUNITY_POLICY":"US_ALIGNED_V2","KR_LOCKED_PREP_UNIVERSE_ENABLED":"1","KR_CODE_PIN_SHA":BASE,
            "KR_WS_SHARED_QUOTE_ENABLED":"0","KR_OPENING_INTELLIGENCE_ENABLED":"1","KR_PB1_ADAPTIVE_ENTRY_V3_ENABLED":"1"},clear=False))
        st.enter_context(patch.object(kw,"get_kis_gate",lambda:gate))
        st.enter_context(patch.object(kw,"_breaker_check",lambda *a,**k:(False,None)))
        st.enter_context(patch.object(kw,"_breaker_record_temp_failure",lambda *a,**k:None))
        st.enter_context(patch.object(kw,"_breaker_record_success",lambda *a,**k:None))
        st.enter_context(patch.object(kw,"kis_http_allowed",lambda *a,**k:True))
        st.enter_context(patch.object(shared,"enabled",lambda *a,**k:False))
        st.enter_context(patch.object(kr_ws_shared,"enabled",lambda *a,**k:False))
        st.enter_context(patch.object(kw,"time",ModuleClock(source)))
        st.enter_context(patch.object(obs,"now_kst",source.clock))
        st.enter_context(patch.object(eq,"repo_root",lambda:ROOT))
        st.enter_context(patch.object(eq,"_verified_active_epoch",lambda **k:"fixture-current-epoch"))
        st.enter_context(patch.object(ob,"runtime_path",lambda *parts:ROOT.joinpath(*parts)))
        if ARM=="fixed":st.enter_context(patch.object(receipt,"_clock_now",source.sample))
        wanted,lock=prep()
        # Only the candidate source sampling is measured, after exact PREP
        # creation and before any order. The actual lock/event reader is used.
        seen={}
        cold=run(source,seen);warm=run(source,seen)
        assert len(cold["trace"]) in (16,24) and len(warm["trace"])==16,(cold["trace"],warm["trace"])
        print("KR_MINUTE_OBSERVER_PAIR "+json.dumps(dict(arm=ARM,holds=N,cold=cold,warm=warm,auth=False,orders=0,
            hot=len(lock["hot"]),warm_count=len(lock["warm"]),epoch_source="synthetic_fixture"),sort_keys=True))
