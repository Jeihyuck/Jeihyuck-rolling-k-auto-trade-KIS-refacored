"""Actual #401 source baseline only. Identical synthetic native KR WS frame
to each original client; one bounded fake REST book via original _safe_request.
No KIS authentication, DB, sizing, candidate / order authority or product edits."""
import asyncio,copy,hashlib,json,os,re,sys,time
from contextlib import ExitStack
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from zoneinfo import ZoneInfo
import requests
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["DRY_RUN"]=="1" and os.environ["ALLOW_REAL_ORDER"]=="0"
KST=ZoneInfo("Asia/Seoul");DAY=date(2026,11,26);NOW=datetime(2026,11,26,10,42,22,tzinfo=KST)
CODE="251970";MODE=sys.argv[1];OUT=Path(sys.argv[2]);assert OUT.resolve().is_relative_to(Path(os.environ["RUNNER_TEMP"]).resolve())
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn","sqlite3.connect"}:raise RuntimeError("no external transport/process/DB")
sys.addaudithook(guard)
def canon(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False)
def digest(x):return hashlib.sha256(canon(x).encode()).hexdigest()
def ack(symbol):return canon({"header":{"tr_id":"H0STCNT0","tr_key":symbol},"body":{"rt_cd":"0","msg1":""}})
def frame(code,bid,ask):
    f=[code,"104221","80100","2","100","0.14","79900","79900","80400","79800",str(ask),str(bid),"25","123456"]+["0"]*32
    f[33]="20261126";assert len(f)==46
    return "0|H0STCNT0|1|"+"^".join(f)
def body(**row):
    r=dict(stck_shrn_iscd=CODE,stck_bsop_date="20261126",aspr_acpt_hour="104222",bidp1="80100",askp1="80200");r.update(row)
    return dict(rt_cd="0",output1=r,output2={"antc_cnpr":"99999"})
CASES=(
 ("valid-both-missing",CODE,"practice",0,0,body(),.2,None,"READY",1),
 ("valid-ask-missing",CODE,"practice",80100,0,body(),.2,None,"READY",1),
 ("valid-bid-missing",CODE,"practice",0,80200,body(),.2,None,"READY",1),
 ("complete-native",CODE,"practice",80100,80200,None,0,None,"READY",0),
 ("crossed-book",CODE,"practice",0,0,body(bidp1="80300"),.2,None,"UNKNOWN",1),
 ("missing-ask",CODE,"practice",0,0,body(askp1=None),.2,None,"UNKNOWN",1),
 ("missing-native-clock",CODE,"practice",0,0,body(aspr_acpt_hour=None),.2,None,"UNKNOWN",1),
 ("old-native-clock",CODE,"practice",0,0,body(aspr_acpt_hour="104200"),.2,None,"UNKNOWN",1),
 ("future-native-clock",CODE,"practice",0,0,body(aspr_acpt_hour="104230"),.2,None,"UNKNOWN",1),
 ("foreign-symbol",CODE,"practice",0,0,body(pdno="012750"),.2,None,"UNKNOWN",1),
 ("foreign-day",CODE,"practice",0,0,body(stck_bsop_date="20261125"),.2,None,"UNKNOWN",1),
 ("bad-value",CODE,"practice",0,0,body(askp1="NaN"),.2,None,"UNKNOWN",1),
 ("native-reject",CODE,"practice",0,0,dict(rt_cd="1",output1=body()["output1"]),.2,None,"UNKNOWN",1),
 ("slow-book",CODE,"practice",0,0,body(),2.6,None,"UNKNOWN",1),
 ("expired-price-during-book",CODE,"practice",0,0,body(),5.2,None,"UNKNOWN",1),
 ("spread-policy",CODE,"practice",0,0,body(bidp1="79800",askp1="80200"),.2,None,"WAIT",1),
 ("above-cap",CODE,"practice",0,0,body(askp1="80350"),.2,None,"WAIT",1),
 ("budget-insufficient",CODE,"practice",0,0,None,0,1.0,"UNKNOWN",0),
 ("kodeX-excluded","122630","practice",0,0,None,0,None,"UNKNOWN",0),
 ("real-excluded",CODE,"real",0,0,None,0,None,"UNKNOWN",0),
)
def deny(*a,**k):raise AssertionError("no live transport/order/authorization")
class FakeResponse:
    def __init__(self,raw):
        self.body=copy.deepcopy(raw);self.headers={};self.status_code=200;self.text=canon(raw);self.url="https://fixture.invalid"
    def json(self):return copy.deepcopy(self.body)
    def raise_for_status(self):return None

def da():
    from trader import kis_wrapper as kw
    from trader.marketdata.kis_ws_price import KisWebSocketPriceService
    from trader.kr.entry_opportunity_v2 import validate_live_quote
    from trader.kr.executable_quote import valid_book_supplement,complete_book
    results=[];seen=set();supersession=None
    for name,code,env,bid,ask,raw,delay,budget,expected,n in CASES:
        ws=KisWebSocketPriceService();ws._connection_generation="fixture-local-da-generation"
        ws._ensure_started=lambda:None # no transport thread; actual original parser/lookup retained
        current=[NOW];actual=[];lower=[]
        api=object.__new__(kw.KisAPI);api.env=env;api.CANO="fixture";api.ACNT_PRDT_CD="fixture"
        api._safe_attempts=1;api._safe_max_seconds=18.;api._safe_backoff_base=1.;api._safe_backoff_cap=1.
        api._limiter=SimpleNamespace(wait=lambda *a,**k:None)
        api._rate_limit_safe_enabled=lambda:False;api._wait_for_http_gap=lambda *a,**k:None
        api._wait_before_data_request=lambda *a,**k:None
        api._headers=lambda tr:{"tr_id":tr}
        api.refresh_token=deny;api._reset_session=deny;api.get_price_quote=deny
        if budget is not None:api._kr_stage_deadline=time.monotonic()+budget
        def fake(method,url,*,headers,params,timeout,**kwarg):
            assert raw is not None and method=="GET" and url.endswith("/quotations/inquire-asking-price-exp-ccn")
            assert headers["tr_id"]=="VHKST01010200" and params=={"fid_cond_mrkt_div_code":"J","fid_input_iscd":code}
            assert len(actual)==0
            r=FakeResponse(raw);current[0]+=timedelta(seconds=delay)
            actual.append((r,current[0],datetime.now(timezone.utc),time.monotonic_ns(),dict(params),headers["tr_id"],timeout));return r
        api.session=SimpleNamespace(request=fake)
        original=api._safe_request
        def wrap(*a,**k):
            lower.append((a,k));assert len(lower)==1 and k["timeout"]==(0.8,1.2) and k["kr_read_attempt_cap"]==1 and k["endpoint"]=="inquire-asking-price-exp-ccn"
            return original(*a,**k)
        api._safe_request=wrap
        native=frame(code,bid,ask)
        with ExitStack() as stack:
            for fn in ("get","post"):stack.enter_context(patch.object(requests,fn,side_effect=deny))
            stack.enter_context(patch.object(requests.sessions.Session,"request",side_effect=deny))
            gate=SimpleNamespace(acquire=lambda **k:0.,set_global_cooldown=lambda *a,**k:None)
            for k,v in (("get_kis_gate",lambda:gate),("_breaker_check",lambda *a,**k:(False,None)),("_breaker_record_success",lambda *a,**k:None),("_breaker_record_temp_failure",lambda *a,**k:None),("get_kis_ws_price_service",lambda:ws)):
                stack.enter_context(patch.object(kw,k,v))
            stack.enter_context(patch.dict(os.environ,{"FORCE_HTTP":"1","DIAG_KIS_CALLS_ENABLED":"1","KR_SHARED_HTTP_BUDGET_ENABLED":"0","KR_KIS_NATIVE_HTTP_AUDIT":"0","KR_WS_SHARED_QUOTE_ENABLED":"1","KIS_WS_PRICE_ENABLED":"1"}))
            stack.enter_context(patch.object(kw.time,"time",lambda:current[0].timestamp()))
            # Existing service message/ACK/parser and fresh market snapshot, not
            # caller-crafted post-parse quote. Local context is synthetic.
            ws._kr_generation_sent.add(("H0STCNT0",code))
            asyncio.run(ws._handle_message(None,ack(code)))
            assert ("H0STCNT0",code) in ws._broker_subscriptions_acked
            asyncio.run(ws._handle_message(None,native))
            price=api.get_price_snapshot(code)
            assert price["source"]=="KIS_WEBSOCKET" and price["source_identity"]=="KIS_WS_PARSED_SYMBOL"
            assert price["last"]==80100 and price["received_at"]==NOW.timestamp() and price["stck_cntg_hour"]=="104221" and price["stck_bsop_date"]=="20261126"
            assert price["acml_vol"]==123456 and price["wghn_avrg_stck_prc"]==79900
            assert price["bid"]==(bid or None) and price["ask"]==(ask or None)
            timing=dict(state="READY_SHADOW",entry_policy="US_ALIGNED_V2",latest_bar_ts=(NOW-timedelta(seconds=142)).isoformat(),reference_price=80100,max_entry_price=80300)
            order_price=80350 if name=="above-cap" else 80200
            before=validate_live_quote(code=code,timing=timing,quote=price,now=NOW,order_price=order_price)
            q=api.get_kr_entry_executable_quote(code)
            decision_at=current[0]
            after=validate_live_quote(code=code,timing=timing,quote=q,now=decision_at,order_price=order_price)
            assert after["state"]==expected,(name,after,q)
            assert len(actual)==len(lower)==n,(name,len(actual),len(lower))
            assert q["received_at"]==price["received_at"] and q["last"]==price["last"] and q["acml_vol"]==price["acml_vol"] and q["stck_cntg_hour"]==price["stck_cntg_hour"]
            response_id=None
            if n:
                r,when,host,mono,params,tr,timeout=actual[0]
                response_id=getattr(r,"_nullim_http_request_id",None)
                assert type(response_id) is str and re.fullmatch("[0-9a-f]{12}4[0-9a-f]{3}[89ab][0-9a-f]{15}",response_id) and response_id not in seen
                seen.add(response_id);assert mono>0 and host.tzinfo is timezone.utc
            if name.startswith("valid-") or name in ("spread-policy","above-cap"):
                assert not complete_book(price) and complete_book(q) and q["book_received_at"]==current[0].timestamp()
                assert q["book_request_started_at"]==NOW.timestamp() and q["book_native_clock"]=="104222"
                assert q["book_native_timestamp"]==NOW.timestamp() and q["book_received_at"]!=q["received_at"]
                assert q["book_source"]=="KIS_REST_ORDERBOOK_OUTPUT1" and q["book_requested_symbol"]==code
                assert valid_book_supplement(q,code,now=current[0].timestamp())
                # Real existing pair cache; zero second native GET.
                second=api.get_kr_entry_executable_quote(code);assert second==q and len(actual)==1
                expired=validate_live_quote(code=code,timing=timing,quote=q,now=NOW+timedelta(seconds=6),order_price=80200)
                assert not valid_book_supplement(q,code,now=(NOW+timedelta(seconds=6)).timestamp()) and expired["state"]=="UNKNOWN"
                assert validate_live_quote(code=code,timing=timing,quote=q,now=current[0],order_price=80000)["state"]=="WAIT"
                if name=="valid-both-missing":
                    newer_native=native.replace("^80100^2^","^80050^2^",1)
                    assert newer_native!=native
                    current[0]+=timedelta(seconds=.1)
                    asyncio.run(ws._handle_message(None,newer_native))
                    newer=api.get_price_snapshot(code)
                    assert newer["last"]==80050 and newer["received_at"]>price["received_at"] and newer["stck_cntg_hour"]==price["stck_cntg_hour"]
                    cached=api.get_kr_entry_executable_quote(code)
                    assert cached==q and cached["last"]==80100 and valid_book_supplement(cached,code,now=current[0].timestamp()) and len(actual)==1
                    supersession=dict(newer_last=newer["last"],cached_last=cached["last"],old_price_received=cached["received_at"],new_price_received=newer["received_at"],book_received=cached["book_received_at"],additional_gets=0,valid_original_ttl=True)

            elif name!="complete-native":
                assert "book_source" not in q and not complete_book(q)
            else:assert before["state"]=="READY" and "book_source" not in q
            if name.startswith("valid-"):assert before["state"]=="UNKNOWN"
            results.append(dict(name=name,code=code,env=env,frame=native,frame_sha=digest(native),price=price,quote=q,decision_now=decision_at.isoformat(),before=before["state"],after=after["state"],reason=after["reason"],fake_gets=n,original_response_id=response_id,book_payload_sha=digest(raw) if raw is not None else None))
    assert supersession is not None
    print("KR401_DA_CACHE_SUPERSESSION "+canon(supersession))
    OUT.write_text(canon(results),encoding="utf8")
    print("KR401_DA "+canon(dict(cases=len(results),fake_gets=sum(x["fake_gets"] for x in results),ready=sum(x["after"]=="READY" for x in results),source="actual original DA parsed WS/selected book GET",synthetic=True,order_authority=False,rows=[(x["name"],x["before"],x["after"],x["fake_gets"],x["reason"]) for x in results])))

def v4():
    from trader.compact_core_v4.decision_events import Scope,DecisionEvent,EventKind,Lane
    from trader.compact_core_v4.completed_bars import CompletedBar,BarWindow
    from trader.compact_core_v4.decision_inputs import BoundDecisionInput
    from trader.compact_core_v4.durable_decision_inbox import DurableDecisionClaim
    from trader.compact_core_v4.native_ws_ingress import NativeWSIngress,NativeSubscription
    from trader.compact_core_v4.ws_owner import WSOwner,WSPhase,ScopedWSOwner
    from trader.compact_core_v4.kr_ws_volume import read_existing_kr_trade,native_volume_proof
    from trader.compact_core_v4.buy_decision_handoff import IsolatedBuyDecisionHandoff
    rows=json.loads(OUT.read_text());assert len(rows)==len(CASES)
    compared=[];fence_count=0
    for r,case in zip(rows,CASES):
        name,code,env,bid,ask,raw,delay,budget,expected,n=case
        assert r["name"]==name and r["frame"]==frame(code,bid,ask) and r["frame_sha"]==digest(r["frame"]) and r["after"]==expected
        # Dedicated/real are separate original DA exclusion controls, never call
        # this ordinary PB1 advisory for them.
        if name in ("kodeX-excluded","real-excluded"):continue
        scope=Scope("KR","synthetic-practice-scope",DAY,"fixture-epoch")
        gate=ScopedWSOwner();owner=WSOwner(scope,"synthetic-local-owner","fixture-v4-generation",1)
        flags=dict(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
        assert gate.acquire(owner,**flags)
        i=NativeWSIngress(gate,owner,[NativeSubscription(code)])
        assert i.ingest(owner,r["frame"],received_at=NOW).status=="NO_VERIFIED_TRADE"
        assert i.record_sent(owner,"H0STCNT0",code)
        assert i.ingest(owner,ack(code),received_at=NOW).status=="ACK"
        q,=i.ingest(owner,r["frame"],received_at=NOW).quotes
        assert q.last==Decimal(str(r["price"]["last"])) and q.event.observed_at==NOW and q.event.source_at==NOW-timedelta(seconds=1)
        assert q.native_weighted_average==Decimal("79900") and q.native_cumulative_volume==Decimal("123456")
        assert q.bid==(Decimal(bid) if bid else None) and q.ask==(Decimal(ask) if ask else None)
        now=datetime.fromisoformat(r["decision_now"])
        args=dict(now=now,max_source_age=timedelta(seconds=5),max_observed_age=timedelta(seconds=5))
        read=gate.read(scope,code,**args,require_two_sided=True)
        volume=read_existing_kr_trade(gate,scope,code,now=now,max_age=timedelta(seconds=5),require_vwap=True)
        if name=="complete-native":assert read==q==volume and q.has_two_sided_quote
        else:assert read is None and not q.has_two_sided_quote
        # Actual source proof independently distinguishes old/stale from
        # available last/native VWAP (no independent daily volume supplied).
        vq,proof=native_volume_proof(gate,scope,code,now=now,max_age=timedelta(seconds=5),bars=[],entry_style="ENTRY_PULLBACK",daily_source="synthetic-daily",trigger_ok=True)
        assert vq==volume and proof["confirmation_state"]=="UNKNOWN"
        assert (vq is None)==(name=="expired-price-during-book")
        # Actual current entry guard, typed synthetic non-durable claim
        # only. No constructor/DB/reservation/authority can be reached.
        barstart=NOW.replace(second=0)-timedelta(minutes=3)
        e=DecisionEvent(scope,code,EventKind.MINUTE_COMPLETED,"synthetic-bar","fixture-bar",1,barstart+timedelta(minutes=1),barstart+timedelta(minutes=1,seconds=1))
        bar=CompletedBar(e,barstart,Decimal("80100"),Decimal("80200"),Decimal("80000"),Decimal("80100"),100)
        window=BarWindow((),(bar,),1,100,None,False,False)
        claim=DurableDecisionClaim(scope,Lane.ENTRY,1,"synthetic-advisory-id","synthetic-token",BoundDecisionInput(Lane.ENTRY,e,bar=bar,window=window))
        out=IsolatedBuyDecisionHandoff.reserve_kr_ws_verified_advisory(SimpleNamespace(_reserve_kr_native_advisory=deny),
            claim,gate=gate,bars=[],now=now,style="ENTRY_PULLBACK",max_quote_age=timedelta(seconds=5),daily_source="synthetic-daily",verified_daily_source=True,
            pivot=None,trigger_ok=True,setup_ok=True,policy_witness="fixture-no-authority",attempt_id="none")
        expected_guard="KR_WS_VOLUME_PROOF_NOT_VERIFIED" if name=="complete-native" else "KR_WS_NATIVE_PROOF_UNPROVEN"
        assert out.status==expected_guard,(name,out,proof)
        assert gate.retire(owner,verified_disconnect=True)
        assert gate.read(scope,code,**args,require_two_sided=False) is None
        assert not i.ingest(owner,r["frame"],received_at=NOW).quotes;fence_count+=1
        compared.append(dict(case=name,source=q.event.source_at.isoformat(),observed=q.event.observed_at.isoformat(),da_readiness=r["after"],v4_two_sided=read is not None,v4_trade_available=volume is not None,actual_guard=out.status,volume_confirmation=proof["confirmation_state"],volume_reason=proof["failure_reason"]))
    assert sum(x["da_readiness"]=="READY" and not x["v4_two_sided"] for x in compared)==3
    assert sum(x["v4_two_sided"] for x in compared)==1
    print("KR401_V4 "+canon(dict(compared=len(compared),old_owner_fences=fence_count,availability_gap=3,current_two_sided=1,no_scope_bypass=True,no_fabricated_bid_ask=True,rows=compared,synthetic=True,order_authority=False,db=False)))
if MODE=="da":da()
elif MODE=="v4":v4()
else:raise AssertionError(MODE)
