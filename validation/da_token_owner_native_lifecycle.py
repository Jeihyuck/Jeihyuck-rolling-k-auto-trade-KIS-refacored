"""Controlled same-account actual DA native router sibling protective SELL.
Uses already checked-in synthetic BUY shape GD from original preclaim fixture,
AMGN original 34-minute synthetic timing fixture, actual signed BUY→fill→
position source→exit engine. No live source/real order/WSL operation.
"""
import copy,os,threading,time,statistics
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
import pytest,requests
from sqlalchemy import text
import da_us_breakout_native_route as prior
from tests.us.test_us_postgres_integration_real import amgn_pg_engine
from tests.us.test_us_route_order_claim_boundary import _native_kis_client
from trader.us import config as cfg
from trader.us.execution.tick_context import TickExecutionContext
from trader.us.pb1.us_exit_position_resolver import enrich_us_positions_for_exit
from trader.us.pb1.us_exit_engine import generate_exit_intents
from trader.us.original_buy_lineage import load_verified_us_original_buy_scope
from trader.us.entry_exit_contract import verify_us_entry_exit_contract
from trader.us.data_provider import normalize_us_balance
from trader.marketdata import us_ws_collector
from tests.us.test_us_preclaim_scoped_worker_and_atomic_sell_20261231 import real_worker_setup
ARM=os.environ["DA_CHASE_ARM"];assert ARM in ("old","fixed")
from trader.us.execution import kis_us_client as token_module
from trader.us.execution.kis_us_registry import get_tr_info as exact_registry, TOKEN_PATH
from pathlib import Path
from hashlib import sha1
module_path=Path(token_module.__file__).resolve()
assert module_path==Path(os.environ["DA_EXACT_TREE"]).resolve()/"trader/us/execution/kis_us_client.py",module_path
module_raw=module_path.read_bytes()
assert sha1(("blob "+str(len(module_raw))+chr(0)).encode()+module_raw).hexdigest()==("eb5e015fbeb40570a34afa7f9152f97280985a76" if ARM=="old" else "bd96ee150b8f6fd25c3153f9a620e64d01e41e02")

def reset_auth(m,tmp):
    d=tmp/"private-token-scope";d.mkdir(mode=0o700)
    m.chdir(d)
    m.setattr(token_module,"_TOKEN_CACHE",{"access_token":None,"expires_at":None} if ARM=="old" else {})
    m.setenv("US_BALANCE_EXCHANGES","NASD,NYSE,AMEX")

def restore_client(m,c,key="fixture-key-A",secret="fixture-secret-A"):
    m.setattr(c,"_app_key",key);m.setattr(c,"_app_secret",secret)
    m.setattr(c,"_base_url","https://broker.invalid")
    m.setattr(c,"_cano","fixture");m.setattr(c,"_acnt_prdt_cd","00")
    m.setattr(c,"_offline",False)
    for name in ("_build_headers","get_us_balance","get_us_orderable_cash"):
        m.setattr(c,name,getattr(token_module.KisUSClient,name).__get__(c,token_module.KisUSClient))
    m.setattr(token_module,"get_tr_info",exact_registry)

@pytest.mark.parametrize("rep",range(6))
def test_native_same_account_sell_receipt_rollback_while_buy_waits(amgn_pg_engine,monkeypatch,tmp_path,rep):
    engine=amgn_pg_engine
    # Reuse the exact existing real Stage4 worker proof fixture. Only its
    # test-broker isinstance substitution is restored to actual native client.
    from trader.us.execution import order_router as route_module
    actual_native_type=route_module.NativeKisUSClient
    refresh_holder={}
    def route_setup(e,m):
        router,repos,status,refresh=real_worker_setup(e,m)
        m.setattr(router,"NativeKisUSClient",actual_native_type)
        refresh_holder["refresh"]=refresh
        return router,repos,status
    monkeypatch.setattr(prior.fixture,"setup_route",route_setup)
    router,repos,worker,sell_client,unused,state,counts,reset,_=prior.setup(engine,monkeypatch,tmp_path)
    reset("overlap");refresh_holder["refresh"]()
    reset_auth(monkeypatch,tmp_path)
    # The original synthetic 5-order shape fixture defines GD, NYSE, 8,
    # price382.69. This is a new controlled account, not historic market data.
    shape=prior.fixture.SHAPES[0];assert shape==("GD","NYSE",8,382.69)
    symbol,exchange,qty,price=shape;low=round(price*.8,2)
    original_guard=cfg.assert_us_paper_order_allowed
    buy_client=_native_kis_client(monkeypatch,[])
    monkeypatch.setattr(cfg,"assert_us_paper_order_allowed",original_guard)
    for c in (sell_client,buy_client):restore_client(monkeypatch,c)
    lock=threading.Lock();posts=[];held={"qty":0,"amgn":0};transport={"token":0,"balance":0,"cash":0,"mismatch":0};native_tr={}
    class Response:
        status_code=200
        def __init__(self,data,cont="D"):self.data=data;self.headers={"tr_cont":cont}
        def raise_for_status(self):pass
        def json(self):return copy.deepcopy(self.data)
    def authorized(headers):
        assert headers["appkey"]=="fixture-key-A" and headers["appsecret"]=="fixture-secret-A"
        assert headers["authorization"]=="Bearer fixture-token-A"
    def post(url,**kw):
        if url=="https://broker.invalid"+TOKEN_PATH:
            raw=kw["json"];assert raw=={"grant_type":"client_credentials","appkey":"fixture-key-A","appsecret":"fixture-secret-A"}
            with lock:transport["token"]+=1
            return Response({"access_token":"fixture-token-A"})
        assert url=="https://broker.invalid/uapi/overseas-stock/v1/trading/order"
        raw=kw["json"];assert raw["PDNO"] in (symbol,"AMGN");authorized(kw["headers"])
        tr=kw["headers"]["tr_id"]
        side="SELL" if tr==exact_registry("us_sell_order")["tr_id"] else "BUY"
        assert tr==exact_registry("us_sell_order" if side=="SELL" else "us_buy_order")["tr_id"]
        with lock:
            no=f"000009{len(posts)+1:04d}"
            posts.append(dict(symbol=raw["PDNO"],side=side,qty=int(raw["ORD_QTY"]),price=raw["OVRS_ORD_UNPR"],order_no=no,tr=tr))
            native_tr[side]=tr
        return Response({"rt_cd":"0","order_no":no,"output":{"ODNO":no}})
    def get(url,*,headers,params,timeout):
        authorized(headers)
        assert params["CANO"]=="fixture" and params["ACNT_PRDT_CD"]=="00"
        with lock:
            if url=="https://broker.invalid"+exact_registry("us_balance")["path"]:
                assert headers["tr_id"]=="VTTS3012R"
                v=params["OVRS_EXCG_CD"];assert v in ("NASD","NYSE","AMEX")
                assert params["CTX_AREA_FK200"]==params["CTX_AREA_NK200"]==""
                transport["balance"]+=1
                output=[]
                if v=="NYSE" and held["qty"]:output.append({"ovrs_pdno":symbol,"ovrs_excg_cd":"NYSE","ovrs_cblc_qty":str(held["qty"]),"ord_psbl_qty":str(held["qty"]),"pchs_avg_pric":str(price),"now_pric2":str(low)})
                if v=="NASD" and held["amgn"]:output.append({"ovrs_pdno":"AMGN","ovrs_excg_cd":"NASD","ovrs_cblc_qty":str(held["amgn"]),"ord_psbl_qty":str(held["amgn"]),"pchs_avg_pric":"96.26"})
                return Response({"rt_cd":"0","output1":output,"output2":{}})
            assert url=="https://broker.invalid"+exact_registry("us_orderable_cash")["path"]
            assert headers["tr_id"]==exact_registry("us_orderable_cash")["tr_id"]
            assert params["ITEM_CD"] in (symbol,"AMGN")
            transport["cash"]+=1
            return Response({"rt_cd":"0","output":{"orderable_cash":"100000"}})
    monkeypatch.setattr(requests,"post",post);monkeypatch.setattr(requests,"get",get)
    monkeypatch.setattr(requests.sessions.Session,"request",lambda *a,**kw:pytest.fail("unexpected HTTP"))
    whole_start=time.perf_counter_ns()
    def route(intent,client,holding_symbols):
        context=TickExecutionContext(prior.DAY,"am","ci-chase-overlap",1,
            f"tick-{intent['client_order_key']}",deadline=time.monotonic()+90)
        before=time.perf_counter_ns()
        r=router.route_order(intent,kis_client=client,context=context,
            allowed_symbols={"AMGN",symbol},current_position_symbols=holding_symbols,
            current_position_count=len(holding_symbols),total_portfolio_usd=200000,
            available_cash_usd=100000,now=prior.NOW)
        return r,(time.perf_counter_ns()-before)/1e6
    # Initial genuine native fake BUY from original router shape in original
    # preclaim fixture SHADOW policy. No manual fabricated claims/positions.
    monkeypatch.setenv("US_ENTRY_OPPORTUNITY_MODE","SHADOW")
    original=prior.fixture.intent_for(shape,"initial-held")
    r,seed_ms=route(original,sell_client,set())
    assert r["status"]=="ACK" and len(posts)==1,r
    seed_order=prior.rows(engine,"us_orders")[0];key=seed_order["client_order_key"]
    assert seed_order["symbol"]==symbol and seed_order["side"]=="BUY" and seed_order["qty_requested"]==qty
    signed=seed_order["meta"]["entry_exit_contract"];assert verify_us_entry_exit_contract(signed)
    def observe(order,n,avg):
        return repos.mark_order_filled_by_reconcile(order_no=order["order_no"],client_order_key=order["client_order_key"],
            symbol=order["symbol"],side=order["side"],filled_qty=n,requested_qty=order["qty_requested"],
            cumulative_filled_qty=n,avg_price_usd=avg,trade_date=prior.DAY,
            evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL",source="fills_by_order_no",
            meta={**order["meta"],"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL","cumulative_filled_qty":n})
    for n in (2,qty,qty):
        receipt=observe(seed_order,n,price);assert receipt["status"]=="OK",receipt
    with lock:held["qty"]=qty
    proof=load_verified_us_original_buy_scope(symbol=symbol,trade_date=prior.DAY,qty=qty,
        identity={"env":"practice","account_id":prior.fixture.ACCOUNT,"trading_epoch_id":prior.fixture.EPOCH,"strategy_owner":"US_STANDARD"})
    assert proof is not None
    cycle=proof["position_cycle_id"];assert cycle==seed_order["position_cycle_id"]
    assert repos.save_position_snapshot([{"symbol":symbol,"exchange":exchange,"qty":qty,"avg_cost":price,"current_px":low,
        "balance_source":"kis_balance_authoritative","meta":{}}],trade_date=prior.DAY,
        balance_fetch_status="OK",balance_parse_status="OK",authoritative_positions=True,preserve_previous_positions=False)==1
    lifecycle=repos.save_us_position_lifecycle_atomic(symbol,prior.DAY,dict(
        lifecycle_id=cycle,position_cycle_id=cycle,portfolio_epoch_id=proof["portfolio_epoch_id"],
        trading_epoch_id=proof["trading_epoch_id"],account_id=proof["account_id"],strategy_owner=proof["strategy_owner"],
        env=proof["env"],is_open=True,opened_trade_date=prior.DAY,
        opened_at=proof.get("filled_at") or prior.NOW.isoformat(),
        opened_at_source="confirmed_buy_fill" if proof.get("filled_at") is not None else "first_authoritative_position_observation_execution_time_unknown",
        high_watermark=price,entry_policy={"entry_exit_contract":signed,"entry_exit_contract_sha256":signed["sha256"],
            "entry_exit_contract_version":signed["version"]}))
    assert lifecycle["position_cycle_id"]==cycle
    loaded=repos.load_us_positions_by_symbols([symbol],as_of=prior.DAY)
    resolved,_=enrich_us_positions_for_exit(list(loaded.values()),trade_date=prior.DAY,env="practice")
    assert len(resolved)==1
    h=resolved[0];h["resolved_current_price"]=low;h["orderable_qty"]=qty;h["holding_qty"]=qty;h["sellable_qty"]=qty
    h["entry_exit_contract"]=h["meta"]["entry_exit_contract"]
    assert h["entry_exit_contract"]["sha256"]==signed["sha256"]
    intents=generate_exit_intents([],prepared_snapshots=[h],now=prior.NOW,include_trend_time=False)
    sells=[x for x in intents if x.get("side")=="SELL"];assert len(sells)==1,intents
    sell=sells[0];assert sell["position_lifecycle_id"]==cycle and sell["source_entry_contract_sha256"]==signed["sha256"]
    for field,expected in (("position_cycle_id",cycle),("portfolio_epoch_id",proof["portfolio_epoch_id"]),("trading_epoch_id",proof["trading_epoch_id"])):
        assert sell[field]==expected and sell["meta"][field]==expected
    sell["trade_date"]=prior.DAY;sell.setdefault("exchange",exchange)
    for k in ("holding_qty","orderable_qty","sellable_qty","available_qty"):sell.setdefault(k,qty)
    # Normal common BREAKOUT path exact prior source. Block only its real
    # bounded WS callback seam to measure concurrent sibling protection.
    monkeypatch.setenv("US_ENTRY_OPPORTUNITY_MODE","ENFORCE")
    buy=prior.make("safe",prior.op,suffix="concurrent-safe")
    entered=threading.Event();release=threading.Event()
    def ws(sym,exc,**kw):
        assert sym=="AMGN" and kw==dict(env="practice",max_age_sec=5,timeout_sec=.12)
        entered.set();assert release.wait(15),"overlap harness deadline"
        return prior.fresh("safe")
    monkeypatch.setattr(us_ws_collector,"get_quote",ws)
    timings={}
    with ThreadPoolExecutor(max_workers=1) as pool:
        future=pool.submit(route,buy,buy_client,{symbol})
        try:
            assert entered.wait(10),"actual BUY never reached native timing callback"
            assert not future.done() and len(posts)==1,posts
            start=time.perf_counter_ns()
            sold,sell_ms=route(sell,sell_client,{symbol});assert sold["status"]=="ACK",sold
            assert len(posts)==2 and posts[-1]["symbol"]==symbol and not future.done(),posts
            so=[x for x in prior.rows(engine,"us_orders") if x["side"]=="SELL"][0]
            assert so["meta"]["source_entry_contract_sha256"]==signed["sha256"] and so["position_cycle_id"]==cycle
            # Actual same-transaction fill/canonical claim rollback injected
            # at the original known fault seam, not an authority bypass.
            original_record=repos.record_execution_action_observation_by_key
            def injected(*a,**kw):
                assert kw.get("_conn") is not None
                raise RuntimeError("controlled_claim_failure_after_fill_write")
            monkeypatch.setattr(repos,"record_execution_action_observation_by_key",injected)
            try:failed=observe(so,1,low)
            finally:monkeypatch.setattr(repos,"record_execution_action_observation_by_key",original_record)
            assert failed["status"]=="RECONCILE_UPDATE_FAILED" and failed["entry_fence"] is True and failed["retry_order"] is False,failed
            after=[x for x in prior.rows(engine,"us_orders") if x["side"]=="SELL"][0]
            assert after["status"]=="ACK" and after["qty_filled"]==0
            assert not [x for x in prior.rows(engine,"us_fills") if x["side"]=="SELL"]
            for n in (1,so["qty_requested"],so["qty_requested"]):
                receipt=observe(so,n,low);assert receipt["status"]=="OK",receipt
            with lock:held["qty"]=qty-so["qty_requested"]
            assert so["qty_requested"]==qty and held["qty"]==0
            assert not future.done() and len(posts)==2,posts
            timings["sell_ms"]=sell_ms
            timings["sell_and_receipts_ms"]=(time.perf_counter_ns()-start)/1e6
        finally:release.set()
        bought,buy_ms=future.result(timeout=20)
    assert bought["status"]=="ACK" and len(posts)==3 and posts[-1]["symbol"]=="AMGN",bought
    actual_buy=[v for v in prior.rows(engine,"us_orders") if v["symbol"]=="AMGN"][0]
    for n in (1,actual_buy["qty_requested"],actual_buy["qty_requested"]):
        receipt=observe(actual_buy,n,float(actual_buy.get("limit_price_usd") or 96.26));assert receipt["status"]=="OK",receipt
    with lock:held["amgn"]=actual_buy["qty_requested"]
    final_raw=sell_client.get_us_balance(force_refresh=True)
    final_norm=normalize_us_balance(final_raw)
    assert final_raw["balance_complete"] is True and [(x["symbol"],x["qty"],x["orderable_qty"]) for x in final_norm["positions"]]==[("AMGN",2,2)]
    final_cash=sell_client.get_us_orderable_cash(symbol="AMGN",exchange="NASDAQ",price=96.26)
    assert final_cash["output"]["orderable_cash"]=="100000"
    order_rows=prior.rows(engine,"us_orders");fills=prior.rows(engine,"us_fills")
    assert sorted((r["symbol"],r["side"],r["status"],r["qty_filled"]) for r in order_rows)==[
        ("AMGN","BUY","FILLED",2),(symbol,"BUY","FILLED",qty),(symbol,"SELL","FILLED",qty)]
    assert len(fills)==3 and {(r["symbol"],r["side"],r["qty"]) for r in fills}=={("AMGN","BUY",2),(symbol,"BUY",qty),(symbol,"SELL",qty)},fills
    assert transport["token"]==1 and transport["balance"]>=6 and transport["cash"]>=3
    assert len(posts)==3 and len({p["order_no"] for p in posts})==3
    claims=prior.rows(engine,"us_execution_claims");attempts=prior.rows(engine,"us_execution_attempts")
    assert len(claims)==3 and all(x["action_state"]=="SATISFIED" for x in claims)
    assert len(attempts)==3 and all(x["attempt_state"]=="FILLED" and x["authoritative"] is True for x in attempts)
    prior.mark("DA_TOKEN_OWNER_NATIVE_LIFECYCLE",dict(arm=ARM,rep=rep,whole_ms=(time.perf_counter_ns()-whole_start)/1e6,
        holding_symbol=symbol,actual_native_fake_posts=len(posts),transport=transport,posts=posts,
        buy_seed_ms=seed_ms,buy_wait_route_ms=buy_ms,**timings,protective_sell_and_fill_completed_before_buy_release=True,
        exact_claim_failure_rollback=True,partial_full_replay_no_duplicate=True,real_orders=0,
        signed_original_contract=True,final_holdings=[("AMGN",2,2)],cash="100000",broker_authenticated=False,
        synthetic_source=True,scope="one actual prior BUY-backed holding + independent candidate"))
def test_different_credentials_actual_native_get(monkeypatch,tmp_path):
    reset_auth(monkeypatch,tmp_path)
    from trader.us.execution.kis_us_client import KisUSClient
    a=KisUSClient(env="practice",offline=True);b=KisUSClient(env="practice",offline=True)
    for c,key in ((a,"A"),(b,"B")):
        monkeypatch.setattr(c,"_assert_not_offline",lambda *_:None)
        monkeypatch.setattr(c,"_apply_rate_limit",lambda *a,**kw:None)
        monkeypatch.setattr(c,"_stage_max_attempts",1)
        restore_client(monkeypatch,c,"fixture-key-"+key,"fixture-secret-"+key)
    counts={"token":0,"gets":0,"mismatch":0}
    class Response:
        status_code=200
        headers={"tr_cont":"D"}
        def __init__(self,d):self.d=d
        def raise_for_status(self):pass
        def json(self):return copy.deepcopy(self.d)
    def post(url,**kw):
        assert url=="https://broker.invalid"+TOKEN_PATH
        key=kw["json"]["appkey"][-1];assert kw["json"]["appsecret"]=="fixture-secret-"+key
        counts["token"]+=1;return Response({"access_token":"fixture-token-"+key})
    def get(url,*,headers,params,timeout):
        assert url=="https://broker.invalid"+exact_registry("us_balance")["path"]
        key=headers["appkey"][-1];counts["gets"]+=1
        if headers["authorization"]!="Bearer fixture-token-"+key:
            counts["mismatch"]+=1;raise ValueError("synthetic credential-owner mismatch")
        return Response({"rt_cd":"0","output1":[],"output2":{}})
    monkeypatch.setattr(requests,"post",post);monkeypatch.setattr(requests,"get",get)
    monkeypatch.setattr(requests.sessions.Session,"request",lambda *a,**kw:pytest.fail("unexpected HTTP"))
    assert a.get_us_balance(force_refresh=True)["balance_complete"] is True
    second=b.get_us_balance(force_refresh=True)
    assert (second["balance_complete"],counts)==((False,{"token":1,"gets":6,"mismatch":3}) if ARM=="old" else (True,{"token":2,"gets":6,"mismatch":0}))
    prior.mark("DA_TOKEN_OWNER_NATIVE_MISMATCH",dict(arm=ARM,**counts,second_complete=second["balance_complete"],real_orders=0,broker_authenticated=False))
