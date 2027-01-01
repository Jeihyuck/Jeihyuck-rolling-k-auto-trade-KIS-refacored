"""Actual DA206e route→native callback→fake HTTP, disposable PostgreSQL only.
Synthetic checked-in 34 native-shaped bars, explicit quotes and simulated clock.
No real HTTP, no operations, no changes to original product or fixtures.
"""
import copy, hashlib, importlib.util, json, os, statistics, time, uuid
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from decimal import Decimal
from zoneinfo import ZoneInfo
import pytest
import requests
from sqlalchemy import event, text
from tests.us.test_us_postgres_integration_real import amgn_pg_engine
from tests.us import test_us_buy_preclaim_fastpath_20261230 as fixture
from tests.us.test_us_route_order_claim_boundary import _native_kis_client
from tests.us import test_us_price_aware_opening_entry_20261029 as raw_fixture
from trader.us.entry_timing import opportunity as op
from trader.us.execution.tick_context import TickExecutionContext
from trader.us import config as cfg

assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
assert os.environ["PBCORE_TEST_POSTGRES_URL"]=="postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/us_ci"
ARM=os.environ["DA_CHASE_ARM"];assert ARM in ("old","fixed")
DAY=raw_fixture.DAY
NOW=datetime(2026,10,28,10,5,tzinfo=ZoneInfo("America/New_York"))
T=dict(min_opening_bars=30,min_rr=1.5,max_stop_distance=.025,max_spread=.003,max_chase=.008)
OLD_PATH=Path(os.environ["DA_CHASE_ORIGINAL_PATH"])
spec=importlib.util.spec_from_file_location("immutable_da_original_op",OLD_PATH)
old=importlib.util.module_from_spec(spec);spec.loader.exec_module(old)
def canon(x):return json.dumps(x,sort_keys=True,separators=(",",":"),default=str,allow_nan=False)
def mark(name,x):print(name+" "+canon(x),flush=True)
def dayquote(kind):
    if kind=="cross":return raw_fixture.sample_quote(96.26,96.21,96.26)
    if kind=="pullback":return raw_fixture.sample_quote()
    return raw_fixture.sample_quote(96.20,96.15,96.20)
def decision(module,kind):
    family="ENTRY_PULLBACK" if kind=="pullback" else "ENTRY_BREAKOUT"
    q=dayquote(kind);prep={} if kind=="pullback" else {"breakout_pivot_price":95.5,"timing_target_reference":100}
    d=module.evaluate_price_opportunity(style=family,trade_date=DAY,now_et=NOW,
        verified_bars=module.normalize_bars(raw_fixture.sample_native_rows(),trade_date=DAY,now_et=NOW),quote=q,prep=prep,**T)
    assert d["state"]=="READY",d
    requested=round(q["last"]*1.005,4) if kind=="cross" else 96.26 if kind=="safe" else 96.05
    price,reason=module.select_us_executable_buy_price(requested_limit=requested,raw_cap=d["max_entry_price"],
        fresh_ask=q["ask"],stop_reference=d["structural_stop_reference"],target_reference=d["structural_target_reference"],
        min_rr=1.5,max_stop_distance=.025)
    assert reason=="EXECUTABLE_PRICE_VALID",(price,reason,d)
    return family,d,float(price)
def make(kind,module,*,suffix=""):
    family,d,price=decision(module,kind)
    intent=fixture.intent_for(("AMGN","NASDAQ",2,price),suffix)
    intent["entry_style_selected"]=family;intent["entry_reason"]=family
    # The actual producer signs only its exact ENTRY family placeholder;
    # the actual router must bind the canonical final cycle in the PG txn.
    intent["position_lifecycle_id"]="ENTRY:US_STANDARD:AMGN"
    intent["meta"]["position_lifecycle_id"]="ENTRY:US_STANDARD:AMGN"
    intent.pop("position_cycle_id",None);intent["meta"].pop("position_cycle_id",None)
    intent["meta"]["entry_style_selected"]=family
    # Original actual producer signing API; only original synthetic raw
    # evidence and exact router-scope fixture fields are supplied.
    module.attach_opportunity_proof(intent,d,mode="ENFORCE",decision_epoch=NOW.timestamp())
    return intent
def fresh(kind,*,stale=False,future=False):
    q=dayquote(kind)
    if kind=="cross":q=raw_fixture.sample_quote(96.35,96.30,96.35)
    return dict(last=q["last"],bid=q["bid"],ask=q["ask"],
        received_at=NOW.timestamp()+(12 if future else -6 if stale else -1))
def rows(engine,table):
    with engine.connect() as conn:return [dict(r) for r in conn.execute(text(f"SELECT * FROM {table}")).mappings()]
def setup(engine,monkeypatch,tmp_path):
    from trader.us import market_calendar
    from trader.us.execution import order_router
    from trader.marketdata import us_ws_collector
    native_guard=cfg.assert_us_paper_order_allowed
    monkeypatch.setattr(fixture,"DAY",DAY);monkeypatch.setattr(fixture,"NOW",NOW)
    router,repos,worker=fixture.setup_route(engine,monkeypatch)
    for key,value in {"US_ENTRY_OPPORTUNITY_MODE":"ENFORCE","US_ENTRY_OPPORTUNITY_APPROVED":"1",
            "US_WS_COLLECTOR_ENABLED":"1","US_KIS_ORDER_ALLOWED":"1","US_SHARED_KIS_LIMITER_ENABLED":"0",
            "US_KIS_GLOBAL_RATE_GOVERNOR":"0"}.items():monkeypatch.setenv(key,value)
    # Match the actual previous native-client integration fixture. The
    # original risk/claim/outbox/authority remains intact in PG.
    posts=[];client=_native_kis_client(monkeypatch,posts)
    monkeypatch.setattr(cfg,"assert_us_paper_order_allowed",native_guard)
    for key,value in dict(TRADING_REGION="US",KIS_ENV="practice",
            US_PAPER_TRADING_ENABLED=True,US_LIVE_TRADING_ENABLED=True,
            DISABLE_REAL_TRADING=True,DRY_RUN=False).items():monkeypatch.setattr(cfg,key,value)
    # exact synthetic source clock, never monkeypatch monotonic/perf timing
    class Clock:
        def __getattr__(self,k):return getattr(time,k)
        def time(self):return NOW.timestamp()
    monkeypatch.setattr(router,"time",Clock())
    monkeypatch.setattr(market_calendar,"now_ny",lambda:NOW)
    monkeypatch.setattr(client,"get_us_balance",lambda **kw:{"rt_cd":"0","output1":[],"output2":{},
        "balance_complete":True,"balance_authoritative":True})
    monkeypatch.setattr(client,"get_us_orderable_cash",lambda *a,**kw: {"orderable_cash":"100000"})
    # no requests session access or GET; only exact native fake POST
    class Response:
        status_code=200
        def raise_for_status(self):pass
        def json(self):return {"rt_cd":"0","order_no":f"CHASE-CI-{len(posts)}","output":{"ODNO":f"CHASE-CI-{len(posts)}"}}
    def post(url,**kw):
        assert url.endswith("/uapi/overseas-stock/v1/trading/order") and isinstance(kw.get("json"),dict)
        posts.append(copy.deepcopy(kw["json"]));return Response()
    monkeypatch.setattr(requests,"post",post)
    monkeypatch.setattr(requests,"get",lambda *a,**kw:pytest.fail("unexpected GET"))
    monkeypatch.setattr(requests,"request",lambda *a,**kw:pytest.fail("unexpected HTTP"))
    state={"quote":fresh("safe"),"ws":0}
    def ws(symbol,exchange,**kw):
        assert symbol=="AMGN" and str(exchange).upper() in ("NASDAQ","NASD","NAS")
        assert kw==dict(env="practice",max_age_sec=5,timeout_sec=.12),kw
        state["ws"]+=1;return copy.deepcopy(state["quote"])
    monkeypatch.setattr(us_ws_collector,"get_quote",ws)
    counts={"sql":0,"checkout":0}
    @event.listens_for(engine,"before_cursor_execute")
    def sql(*a,**kw):counts["sql"]+=1
    @event.listens_for(engine,"checkout")
    def checkout(*a,**kw):counts["checkout"]+=1
    def reset(name):
        fixture.reset(engine,monkeypatch,router,worker,tmp_path/name)
        posts.clear();state["ws"]=0
        counts.update(sql=0,checkout=0)
    def route(intent):
        context=TickExecutionContext(DAY,"am","ci-chase-run",1,
            f"tick-{intent['client_order_key']}",deadline=time.monotonic()+90)
        before=time.perf_counter_ns()
        result=router.route_order(intent,kis_client=client,context=context,
            allowed_symbols={"AMGN"},current_position_symbols=set(),
            total_portfolio_usd=200000,available_cash_usd=100000,now=NOW)
        return result,(time.perf_counter_ns()-before)/1e6
    return router,repos,worker,client,posts,state,counts,reset,route

def check_result(engine,result,posts,state,*,allow):
    status=result["status"]
    if allow:
        assert status=="ACK",result
        assert len(posts)==1 and state["ws"]==1,(posts,state,result)
        assert posts[0]["OVRS_ORD_UNPR"]==f"{result['intent']['limit_price']:.2f}"
        assert len(rows(engine,"us_orders"))==1
        order=rows(engine,"us_orders")[0]
        assert order["symbol"]=="AMGN" and int(order["qty_requested"])==2
    else:
        assert status=="BROKER_SUBMIT_PRE_IO_FAILED",result
        assert not posts and state["ws"]==1,(posts,state,result)
        assert result["broker_submit"] is False
        assert not rows(engine,"us_orders")
        ev=rows(engine,"us_order_events")
        assert any(x["event_type"]=="BROKER_SUBMIT_ABORTED_PRE_IO" for x in ev),ev
        assert not any(x["event_type"]=="BROKER_ACK_RECEIVED" for x in ev),ev
    assert not rows(engine,"us_fills")
    return status

def test_exact_native_route_boundary(amgn_pg_engine,monkeypatch,tmp_path):
    engine=amgn_pg_engine
    *_,posts,state,counts,reset,route=setup(engine,monkeypatch,tmp_path)
    cases=[]
    # Actual old signed crossing payload vs the currently imported shared helper,
    # and fresh same-function within-chase permit and old unrelated family.
    for name,kind,producer,stale,allow in (
        ("original_cross","cross",old,False,ARM=="old"),
        ("new_cross_moved","cross",op,False,ARM=="old"),
        ("new_cross_cent","cross",op,False,True),
        ("fresh_safe","safe",op,False,True),
        ("fresh_pullback","pullback",op,False,True),
        ("stale_safe","safe",op,True,False),
    ):
        reset(name);state["quote"]=fresh(kind,stale=stale)
        if name=="new_cross_cent":state["quote"]=dict(last=96.26,bid=96.21,ask=96.26,received_at=NOW.timestamp()-1)
        intent=make(kind,producer,suffix=name)
        original_proof=copy.deepcopy(intent["meta"]["us_entry_opportunity_v1"])
        result,ms=route(intent);status=check_result(engine,result,posts,state,allow=allow)
        persisted=rows(engine,"us_order_intents");assert len(persisted)==1,persisted
        actual=persisted[0]["meta"]["us_entry_opportunity_v1"]
        assert actual["evidence_sha256"]==original_proof["evidence_sha256"]
        assert actual["facts"]==original_proof["facts"] and actual["max_entry_price"]==original_proof["max_entry_price"]
        cases.append(dict(case=name,status=status,posts=len(posts),ws=state["ws"],ms=ms,limit=intent["limit_price"],
            proof_unchanged=True,intent_status=persisted[0]["status"],abort=result.get("execution_integrity_error"),
            fresh_required=result.get("fresh_signal_required")))
    mark("DA_CHASE_NATIVE_ROUTE",dict(arm=ARM,cases=cases,real_orders=0))

def test_exact_native_restart_pending_and_ack(amgn_pg_engine,monkeypatch,tmp_path):
    from trader.execution_claims import DurableExecutionClaimRepo
    from trader.us.db.execution_claim_schema import us_execution_claims,us_execution_attempts
    engine=amgn_pg_engine
    router,repos,worker,client,posts,state,counts,reset,route=setup(engine,monkeypatch,tmp_path)
    # A genuine interrupted pre-callback claim, then reconstructed repository
    # and exact persisted payload. No synthetic release or terminalization.
    reset("pending");state["quote"]=fresh("cross")
    intent=make("cross",old,suffix="pending")
    saved_limit=intent["limit_price"];before=copy.deepcopy(intent["meta"]["us_entry_opportunity_v1"])
    original_rate=client._apply_rate_limit
    def stop(*a,**kw):raise KeyboardInterrupt("synthetic process stop before callback")
    monkeypatch.setattr(client,"_apply_rate_limit",stop)
    with pytest.raises(KeyboardInterrupt):route(intent)
    monkeypatch.setattr(client,"_apply_rate_limit",original_rate)
    assert not posts and state["ws"]==0 and not rows(engine,"us_orders")
    durable=rows(engine,"us_order_intents");assert len(durable)==1,durable
    stored=durable[0];assert stored["status"]=="PENDING",stored
    assert stored["meta"]["us_entry_opportunity_v1"]["evidence_sha256"]==before["evidence_sha256"]
    assert stored["meta"]["us_entry_opportunity_v1"]["facts"]==before["facts"]
    # Recreate durable repo and process-local router caches. Exact DB meta
    # becomes replay input; no repair or evidence reassignment is performed.
    engine.dispose()
    restarted=DurableExecutionClaimRepo(engine,us_execution_claims,us_execution_attempts)
    monkeypatch.setattr(repos,"_execution_claim_repo",lambda:restarted)
    monkeypatch.setattr(repos,"claim_execution_action",restarted.acquire)
    monkeypatch.setattr(repos,"record_execution_action_observation",restarted.record_observation)
    monkeypatch.setattr(repos,"release_execution_action_before_submit",restarted.release_before_submit)
    for k in ("_SENT_ORDER_KEYS","_BLOCKED_INTENT_KEYS","_CASH_EXHAUSTED_TICKS","_CASH_UNAVAILABLE_TICKS"):monkeypatch.setattr(router,k,set())
    replay=copy.deepcopy(intent);replay["meta"]=copy.deepcopy(stored["meta"])
    for key in ("env","broker_account_hash","trading_epoch_id","portfolio_epoch_id","position_cycle_id","position_lifecycle_id","submit_attempt_id"):
        replay[key]=stored["meta"][key]
    replay["limit_price"]=saved_limit
    result,ms=route(replay)
    assert result["status"]!="ACK" and not posts and not rows(engine,"us_orders") and not rows(engine,"us_fills"),result
    durable2=rows(engine,"us_order_intents")
    assert len(durable2)==1 and durable2[0]["meta"]["us_entry_opportunity_v1"]["evidence_sha256"]==before["evidence_sha256"]
    assert durable2[0]["meta"]["us_entry_opportunity_v1"]["facts"]==before["facts"]
    mark("DA_CHASE_PENDING_REOPEN",dict(arm=ARM,initial="PENDING",reopened=result["status"],posts=0,ms=ms,
        original_signed_unchanged=True,repo_pool_recreated=True,real_orders=0))
    # Independent fresh safe ACK and actual original duplicate fences after
    # recreated repository, not a test-only broker dedupe.
    reset("ack");state["quote"]=fresh("safe");i=make("safe",op,suffix="ack")
    result,_=route(i);check_result(engine,result,posts,state,allow=True)
    persisted=rows(engine,"us_order_intents")[0]["meta"]["us_entry_opportunity_v1"]
    engine.dispose();restarted=DurableExecutionClaimRepo(engine,us_execution_claims,us_execution_attempts)
    monkeypatch.setattr(repos,"_execution_claim_repo",lambda:restarted)
    monkeypatch.setattr(repos,"claim_execution_action",restarted.acquire)
    monkeypatch.setattr(repos,"record_execution_action_observation",restarted.record_observation)
    monkeypatch.setattr(repos,"release_execution_action_before_submit",restarted.release_before_submit)
    for k in ("_SENT_ORDER_KEYS","_BLOCKED_INTENT_KEYS","_CASH_EXHAUSTED_TICKS","_CASH_UNAVAILABLE_TICKS"):monkeypatch.setattr(router,k,set())
    duplicate,_=route(copy.deepcopy(result["intent"]))
    assert duplicate["status"]!="ACK" and len(posts)==1 and len(rows(engine,"us_orders"))==1,duplicate
    assert rows(engine,"us_order_intents")[0]["meta"]["us_entry_opportunity_v1"]==persisted
    mark("DA_CHASE_ACK_REOPEN",dict(arm=ARM,reopened=duplicate["status"],fake_posts=1,dup=0,archive_unchanged=True,real_orders=0))

def test_style_relabel_probe(amgn_pg_engine,monkeypatch,tmp_path):
    engine=amgn_pg_engine
    *_,posts,state,counts,reset,route=setup(engine,monkeypatch,tmp_path)
    reset("relabel");state["quote"]=fresh("cross")
    intent=make("cross",old,suffix="relabel")
    original=copy.deepcopy(intent["meta"]["us_entry_opportunity_v1"])
    intent["entry_style_selected"]="ENTRY_VCP";intent["meta"]["entry_style_selected"]="ENTRY_VCP";intent["entry_reason"]="ENTRY_VCP"
    # Actual router chooses VCP exclusion from mutable intent; do not assume
    # this necessarily reaches native HTTP if another unchanged gate denies.
    r,ms=route(intent)
    assert intent["meta"]["us_entry_opportunity_v1"]==original
    mark("DA_CHASE_STYLE_RELABEL",dict(arm=ARM,status=r["status"],fake_posts=len(posts),ws=state["ws"],ms=ms,
        original_signed_family=original["entry_family"],selected_style="ENTRY_VCP",real_orders=0))
    assert len(posts)<=1

def test_same_function_route_elapsed(amgn_pg_engine,monkeypatch,tmp_path):
    engine=amgn_pg_engine
    *_,posts,state,counts,reset,route=setup(engine,monkeypatch,tmp_path)
    samples=[]
    for i in range(12):
        reset(f"perf-{i}");state["quote"]=fresh("safe")
        intent=make("safe",op,suffix=f"perf-{i}")
        result,ms=route(intent);sample=dict(index=i,ms=ms,sql=counts["sql"],checkout=counts["checkout"],
            ws=state["ws"],posts=len(posts))
        check_result(engine,result,posts,state,allow=True)
        assert result["intent"]["limit_price"]==96.26,result
        samples.append(sample)
    retained=samples[2:];values=sorted(x["ms"] for x in retained)
    mark("DA_CHASE_ROUTE_PERF",dict(arm=ARM,raw=samples,warmups=2,retained=len(retained),mean_ms=statistics.mean(values),
        p50_ms=statistics.median(values),p95_ms=values[-1],max_ms=values[-1],synthetic=True,real_orders=0))
