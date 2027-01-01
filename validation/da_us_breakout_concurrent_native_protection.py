"""Controlled same-account actual DA native router sibling protective SELL.
Uses already checked-in synthetic BUY shape GD from original preclaim fixture,
AMGN original 34-minute synthetic timing fixture, actual signed BUY→fill→
position source→exit engine. No live source/real order/WSL operation.
"""
import copy,os,threading,time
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
def test_native_same_account_sell_receipt_rollback_while_buy_waits(amgn_pg_engine,monkeypatch,tmp_path):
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
    # The original synthetic 5-order shape fixture defines GD, NYSE, 8,
    # price382.69. This is a new controlled account, not historic market data.
    shape=prior.fixture.SHAPES[0];assert shape==("GD","NYSE",8,382.69)
    symbol,exchange,qty,price=shape;low=round(price*.8,2)
    original_guard=cfg.assert_us_paper_order_allowed
    buy_client=_native_kis_client(monkeypatch,[])
    monkeypatch.setattr(cfg,"assert_us_paper_order_allowed",original_guard)
    monkeypatch.setattr(buy_client,"get_us_orderable_cash",lambda *a,**kw:{"orderable_cash":"100000"})
    lock=threading.Lock();posts=[];held={"qty":0}
    class Response:
        status_code=200
        def __init__(self,no):self.no=no
        def raise_for_status(self):pass
        def json(self):return {"rt_cd":"0","order_no":self.no,"output":{"ODNO":self.no}}
    def post(url,**kw):
        assert url.endswith("/uapi/overseas-stock/v1/trading/order")
        raw=kw["json"];assert raw["PDNO"] in (symbol,"AMGN")
        with lock:
            no=f"000009{len(posts)+1:04d}"
            posts.append(dict(symbol=raw["PDNO"],qty=int(raw["ORD_QTY"]),price=raw["OVRS_ORD_UNPR"],order_no=no))
        return Response(no)
    monkeypatch.setattr(requests,"post",post)
    def native_balance(**kw):
        assert kw.get("force_refresh") is True
        with lock:n=held["qty"]
        output=[] if not n else [{"ovrs_pdno":symbol,"ovrs_excg_cd":"NYSE","ovrs_cblc_qty":str(n),
            "ord_psbl_qty":str(n),"pchs_avg_pric":str(price),"now_pric2":str(low)}]
        return {"rt_cd":"0","output1":output,"output2":{},"balance_complete":True,"balance_authoritative":True}
    for c in (sell_client,buy_client):
        monkeypatch.setattr(c,"get_us_balance",native_balance)
        monkeypatch.setattr(c,"get_balance",lambda **kw:normalize_us_balance(native_balance(**kw)),raising=False)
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
    order_rows=prior.rows(engine,"us_orders");fills=prior.rows(engine,"us_fills")
    assert sorted((r["symbol"],r["side"],r["status"],r["qty_filled"]) for r in order_rows)==[
        ("AMGN","BUY","ACK",0),(symbol,"BUY","FILLED",qty),(symbol,"SELL","FILLED",qty)]
    assert len(fills)==2 and {(r["symbol"],r["side"],r["qty"]) for r in fills}=={(symbol,"BUY",qty),(symbol,"SELL",qty)},fills
    prior.mark("DA_CHASE_CONCURRENT_NATIVE_PROTECTIVE",dict(arm=ARM,holding_symbol=symbol,actual_native_fake_posts=len(posts),
        buy_seed_ms=seed_ms,buy_wait_route_ms=buy_ms,**timings,protective_sell_and_fill_completed_before_buy_release=True,
        exact_claim_failure_rollback=True,partial_full_replay_no_duplicate=True,real_orders=0,
        synthetic_source=True,scope="one actual prior BUY-backed holding + one independent candidate; separate 5/10/15 cohort"))
