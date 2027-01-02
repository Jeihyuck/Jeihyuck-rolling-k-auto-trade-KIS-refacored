"""Validation-only DA206e native balance orderable conflict through actual PG
claim/outbox + signed BUY lineage + original hard-stop route + fake native POST.
No external HTTP, actual broker truth, operating data, or target adverse fill.
"""
import copy,json,time,os
from decimal import Decimal
import pytest,requests
from sqlalchemy import text,event
import da_us_breakout_native_route as prior
from tests.us.test_us_postgres_integration_real import amgn_pg_engine
from tests.us.test_us_preclaim_scoped_worker_and_atomic_sell_20261231 import real_worker_setup
from trader.us.execution.tick_context import TickExecutionContext
from trader.us.pb1.us_exit_position_resolver import enrich_us_positions_for_exit
from trader.us.pb1.us_exit_engine import generate_exit_intents
from trader.us.original_buy_lineage import load_verified_us_original_buy_scope
from trader.us.entry_exit_contract import verify_us_entry_exit_contract
from trader.us.execution import kis_us_client as km

def test_native_orderable_contradiction_actual_route(amgn_pg_engine,monkeypatch,tmp_path):
    engine=amgn_pg_engine
    from trader.us.execution import order_router as route_module
    actual_native=route_module.NativeKisUSClient
    native_tr_info=km.get_tr_info
    native_balance=km.KisUSClient.get_us_balance
    refresh_holder={}
    def route_setup(e,m):
        router,repos,worker,refresh=real_worker_setup(e,m)
        m.setattr(router,"NativeKisUSClient",actual_native)
        refresh_holder["refresh"]=refresh
        return router,repos,worker
    monkeypatch.setattr(prior.fixture,"setup_route",route_setup)
    router,repos,worker,client,unused,state,counts,reset,_=prior.setup(engine,monkeypatch,tmp_path)
    # Restore actual original native GET and original operation->TR lookup
    # after checked-in synthetic native client construction. Only HTTP/credentials
    # and the original fixture's account/source/risk settings remain simulated.
    monkeypatch.setattr(km,"get_tr_info",native_tr_info)
    monkeypatch.setattr(client,"get_us_balance",native_balance.__get__(client,type(client)))
    monkeypatch.setattr(client,"_cano","00000000");monkeypatch.setattr(client,"_acnt_prdt_cd","01")
    monkeypatch.setattr(client,"_base_url","https://synthetic.invalid")
    monkeypatch.setenv("US_BALANCE_EXCHANGES","NASD,NYSE,AMEX")
    monkeypatch.setenv("US_ENTRY_OPPORTUNITY_MODE","SHADOW")
    target,sibling=prior.fixture.SHAPES[:2]
    assert target==("GD","NYSE",8,382.69) and sibling==("APP","NASDAQ",6,495.44)
    assert not callable(getattr(client,"get_balance",None))
    known={x[0]:x for x in (target,sibling)}
    allsymbols=set(known)
    held={};posts=[];gets=[];mode="clean";stage="seed"
    row_observations=[]
    def rawrow(shape,orderable):
        s,ex,q,p=shape
        row={"ovrs_pdno":s,"ovrs_excg_cd":"NASD" if ex=="NASDAQ" else ex,
             "ovrs_cblc_qty":str(q),"pchs_avg_pric":str(p),"now_pric2":str(round(p*.8,2))}
        if orderable is not None:row["ord_psbl_qty"]=str(orderable)
        return row
    class Response:
        status_code=200
        def __init__(self,body):self.body=body;self.headers={"tr_cont":"D"}
        def raise_for_status(self):pass
        def json(self):return copy.deepcopy(self.body)
    def get(url,**kw):
        assert url=="https://synthetic.invalid/uapi/overseas-stock/v1/trading/inquire-balance",url
        params=kw["params"];ex=params["OVRS_EXCG_CD"]
        assert ex in ("NASD","NYSE","AMEX")
        assert params["CANO"]=="00000000" and params["ACNT_PRDT_CD"]=="01" and params["TR_CRCY_CD"]=="USD"
        assert params["CTX_AREA_FK200"]==params["CTX_AREA_NK200"]==""
        rows=[]
        for sym in sorted(held):
            shape=known[sym]
            wanted="NASD" if shape[1]=="NASDAQ" else shape[1]
            if ex!=wanted:continue
            if stage=="sell" and sym==target[0]:
                if mode=="conflict-high-first":rows.extend([rawrow(shape,8),rawrow(shape,2)])
                elif mode=="conflict-low-first":rows.extend([rawrow(shape,2),rawrow(shape,8)])
                elif mode=="missing-orderable":rows.append(rawrow(shape,None))
                elif mode=="invalid-orderable":rows.append(rawrow(shape,"unproven"))
                elif mode=="alias-conflict":rows.append(rawrow(shape,8)|{"sll_psbl_qty":"2"})
                elif mode=="coherent":rows.extend([rawrow(shape,8),rawrow(shape,8)])
                else:raise AssertionError(mode)
            else:rows.append(rawrow(shape,shape[2]))
        gets.append((stage,ex))
        if stage=="sell":row_observations.extend(copy.deepcopy(rows))
        return Response({"rt_cd":"0","output1":rows,"output2":{}})
    def post(url,**kw):
        assert url=="https://synthetic.invalid/uapi/overseas-stock/v1/trading/order",url
        raw=kw["json"];assert raw["PDNO"] in known
        no=f"000009{len(posts)+1:04d}"
        posts.append(dict(stage=stage,symbol=raw["PDNO"],qty=int(raw["ORD_QTY"]),price=raw["OVRS_ORD_UNPR"],order_no=no))
        return Response({"rt_cd":"0","order_no":no,"output":{"ODNO":no}})
    monkeypatch.setattr(requests,"get",get);monkeypatch.setattr(requests,"post",post)
    def context(key):return TickExecutionContext(prior.DAY,"am","ci-native-balance-orderable",1,key,deadline=time.monotonic()+90)
    def route(intent,ctx,holding_symbols):
        refresh_holder["refresh"]()
        start=time.perf_counter_ns()
        result=router.route_order(copy.deepcopy(intent),kis_client=client,context=ctx,
            allowed_symbols=allsymbols,current_position_symbols=set(holding_symbols),
            current_position_count=len(holding_symbols),total_portfolio_usd=200000,
            available_cash_usd=100000,now=prior.NOW)
        return result,(time.perf_counter_ns()-start)/1e6
    def observe(order,n,avg):
        return repos.mark_order_filled_by_reconcile(order_no=order["order_no"],client_order_key=order["client_order_key"],
            symbol=order["symbol"],side=order["side"],filled_qty=n,requested_qty=order["qty_requested"],
            cumulative_filled_qty=n,avg_price_usd=avg,trade_date=prior.DAY,
            evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL",source="fills_by_order_no",
            meta={**order["meta"],"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL","cumulative_filled_qty":n})
    for mode in ("coherent",):
        reset(mode);stage="seed";posts.clear();gets.clear();held.clear();row_observations.clear()
        # Original reset omits current risk/lifecycle state. Prove exact
        # disposable fixture DB+role, inspect all rows, clear only this
        # known test account epoch and two original fixture symbols, and
        # require zero before generating this mode's actual fresh BUYs.
        assert engine.url.host in {"localhost","127.0.0.1"} and engine.url.database=="us_ci_amgn_original_buy_proof"
        with engine.begin() as db:
            name,role=db.execute(text("SELECT current_database(),current_user")).one()
            assert (name,role)==("us_ci_amgn_original_buy_proof","postgres")
            exists=db.execute(text("SELECT to_regclass('us_position_risk_state')")).scalar_one()
            previous_risk=[]
            if exists is not None:
                previous_risk=db.execute(text("SELECT trading_epoch_id,symbol FROM us_position_risk_state")).all()
                assert all(x[0]==prior.fixture.EPOCH and x[1] in allsymbols for x in previous_risk),previous_risk
                db.execute(text("DELETE FROM us_position_risk_state WHERE trading_epoch_id=:epoch AND symbol IN (:target,:sibling)"),
                           {"epoch":prior.fixture.EPOCH,"target":target[0],"sibling":sibling[0]})
                assert db.execute(text("SELECT count(*) FROM us_position_risk_state")).scalar_one()==0
        client._response_cache.clear()
        # Genuine prior BUY-backed positions, same original native callback
        # and Stage4 proof for both; no hand-inserted claims or fills.
        for shape in (target,sibling):
            sym,ex,qty,price=shape
            r,ms=route(prior.fixture.intent_for(shape,mode),context("seed-"+sym),held)
            assert r["status"]=="ACK",r
            order=next(x for x in prior.rows(engine,"us_orders") if x["symbol"]==sym and x["side"]=="BUY")
            assert order["qty_requested"]==qty and verify_us_entry_exit_contract(order["meta"]["entry_exit_contract"])
            for n in (1,qty,qty):
                receipt=observe(order,n,price);assert receipt["status"]=="OK",receipt
            held[sym]=qty
        assert len(posts)==2
        current=[{"symbol":sym,"exchange":shape[1],"qty":shape[2],"avg_cost":shape[3],"current_px":round(shape[3]*.8,2),
                  "balance_source":"kis_balance_authoritative","meta":{}} for sym,shape in known.items()]
        assert repos.save_position_snapshot(current,trade_date=prior.DAY,balance_fetch_status="OK",balance_parse_status="OK",
            authoritative_positions=True,preserve_previous_positions=False)==2
        for shape in (target,sibling):
            sym,ex,qty,price=shape
            order=next(x for x in prior.rows(engine,"us_orders") if x["symbol"]==sym and x["side"]=="BUY")
            signed=order["meta"]["entry_exit_contract"]
            proof=load_verified_us_original_buy_scope(symbol=sym,trade_date=prior.DAY,qty=qty,
                identity={"env":"practice","account_id":prior.fixture.ACCOUNT,"trading_epoch_id":prior.fixture.EPOCH,"strategy_owner":"US_STANDARD"})
            assert proof is not None;cycle=proof["position_cycle_id"];assert cycle==order["position_cycle_id"]
            lifecycle=repos.save_us_position_lifecycle_atomic(sym,prior.DAY,dict(
                lifecycle_id=cycle,position_cycle_id=cycle,portfolio_epoch_id=proof["portfolio_epoch_id"],
                trading_epoch_id=proof["trading_epoch_id"],account_id=proof["account_id"],strategy_owner=proof["strategy_owner"],
                env=proof["env"],is_open=True,opened_trade_date=prior.DAY,
                opened_at=proof.get("filled_at") or prior.NOW.isoformat(),
                opened_at_source="confirmed_buy_fill" if proof.get("filled_at") is not None else "first_authoritative_position_observation_execution_time_unknown",
                high_watermark=price,entry_policy={"entry_exit_contract":signed,"entry_exit_contract_sha256":signed["sha256"],
                    "entry_exit_contract_version":signed["version"]}))
            assert lifecycle["position_cycle_id"]==cycle
        loaded=repos.load_us_positions_by_symbols(list(known),as_of=prior.DAY)
        resolved,_=enrich_us_positions_for_exit(list(loaded.values()),trade_date=prior.DAY,env="practice")
        assert {p["symbol"] for p in resolved}==allsymbols
        for h in resolved:
            sh=known[h["symbol"]];h["resolved_current_price"]=round(sh[3]*.8,2)
            h["orderable_qty"]=h["holding_qty"]=h["sellable_qty"]=sh[2]
            h["entry_exit_contract"]=h["meta"]["entry_exit_contract"]
        intents=generate_exit_intents([],prepared_snapshots=resolved,now=prior.NOW,include_trend_time=False)
        sells={x["symbol"]:x for x in intents if x.get("side")=="SELL"}
        assert set(sells)==allsymbols,intents
        for sym,sell in sells.items():
            kill=known[sym];sell["trade_date"]=prior.DAY;sell.setdefault("exchange",kill[1])
            for k in ("holding_qty","orderable_qty","sellable_qty","available_qty"):sell.setdefault(k,kill[2])
            assert sell["qty"]==kill[2]
        stage="sell";ctx=context("sell-"+mode)
        before=len(gets);fake_before=len(posts);buy_econ=prior.rows(engine,"us_fills");assert len(buy_econ)==2
        # Shared current source first target and then healthy sibling. The
        # original SELL pre-routing context is reused without forced extra GET.
        rt,tm=route(sells[target[0]],ctx,held)
        target_posts=[p for p in posts[fake_before:] if p["symbol"]==target[0]]
        assert len(target_posts)<=1
        snapshot=ctx.sell_balance_snapshot;assert isinstance(snapshot,dict)
        pos={p["symbol"]:p for p in snapshot["positions"]}
        expected={"coherent":8,"conflict-high-first":8,"conflict-low-first":2,
                  "missing-orderable":8,"invalid-orderable":8,"alias-conflict":8}[mode]
        assert pos[target[0]]["orderable_qty"]==expected and pos[sibling[0]]["orderable_qty"]==6
        assert len(gets)-before==3
        # Important: zero adverse target application, even if old route has
        # obtained a fake ACK. Do not pretend actual broker fill or true qty.
        assert sorted(map(prior.canon,prior.rows(engine,"us_fills")))==sorted(map(prior.canon,buy_econ))
        rs,sm=route(sells[sibling[0]],ctx,held)
        assert len(gets)-before==3
        sibling_posts=[p for p in posts[fake_before:] if p["symbol"]==sibling[0]]
        assert rs["status"]=="ACK" and len(sibling_posts)==1 and sibling_posts[0]["qty"]==6,rs
        so=next(x for x in prior.rows(engine,"us_orders") if x["symbol"]==sibling[0] and x["side"]=="SELL")
        for q in (1,6,6):
            receipt=observe(so,q,round(sibling[3]*.8,2));assert receipt["status"]=="OK",receipt
        final=prior.rows(engine,"us_fills")
        assert len(final)==3 and [(x["symbol"],x["side"],x["qty"]) for x in final if x["side"]=="SELL"]==[(sibling[0],"SELL",6)]
        target_order=[x for x in prior.rows(engine,"us_orders") if x["symbol"]==target[0] and x["side"]=="SELL"]
        assert all(x["qty_filled"]==0 for x in target_order)
        if mode in ("coherent","conflict-high-first","missing-orderable","invalid-orderable","alias-conflict"):
            assert rt["status"]=="ACK" and len(target_posts)==1 and target_posts[0]["qty"]==expected,rt
        elif target_posts:
            assert target_posts[0]["qty"]==expected and rt["status"]=="ACK",rt
        prior.mark("DA_NATIVE_ORDERABLE_ROUTE_BASELINE",dict(mode=mode,holding=8,requested=8,generic_orderable=expected,
            target_result=rt.get("status"),target_reason=rt.get("reason"),target_fake_qty=target_posts[0]["qty"] if target_posts else None,
            sibling_fake_qty=6,sibling_ledger=6,target_economic_applied=0,source_gets=len(gets)-before,actual_same_context=True,
            raw_rows=row_observations,target_ms=tm,sibling_ms=sm,real_orders=0,synthetic_source=True,synthetic_stage4_ready_witness=True,
            position_risk_state_cleared=True,previous_risk_rows=len(previous_risk),original_exit_policy_mode="LEGACY_V2"))
        # Validation-only deliberate mutation of a KNOWN isolated local
        # already-ACKed intent, NEVER route it again. This tests the old
        # generic helpers, not a no-send certificate.
        key=rt["intent"]["client_order_key"]
        def row():
            return next(x for x in prior.rows(engine,"us_order_intents") if x["client_order_key"]==key)
        before_intent=row()
        assert before_intent["status"]=="SENT" and target_order[0]["status"]=="ACK"
        previous_attempt=before_intent["meta"]["submit_attempt_id"]
        assert previous_attempt==rt["intent"]["submit_attempt_id"]
        snapshots=lambda:{t:sorted(map(prior.canon,prior.rows(engine,t))) for t in
            ("us_orders","us_fills","us_execution_claims","us_execution_attempts","us_order_events",
             "us_execution_account_reservations","us_position_risk_state")}
        before_economics=snapshots();before_fake=len(posts)
        incoming=copy.deepcopy(rt["intent"])
        alternate="00000000-0000-4000-8000-000000000001"
        assert alternate!=previous_attempt
        incoming["submit_attempt_id"]=alternate;incoming["meta"]["submit_attempt_id"]=alternate
        inserts=[]
        def insert_trace(conn,cursor,stmt,params,context,many):
            if "INSERT INTO US_ORDER_INTENTS" in stmt.upper():inserts.append(cursor.rowcount)
        event.listen(engine,"after_cursor_execute",insert_trace)
        try:duplicate_result=repos.save_order_intent(incoming,trade_date=prior.DAY)
        finally:event.remove(engine,"after_cursor_execute",insert_trace)
        assert duplicate_result is True and inserts==[0] and row()==before_intent
        assert snapshots()==before_economics
        failed=[]
        def fail_update(conn,cursor,stmt,params,context,many):
            if "UPDATE US_ORDER_INTENTS SET STATUS='BLOCKED'" in stmt.upper():
                failed.append(True);raise RuntimeError("controlled disposable generic intent update fault")
        event.listen(engine,"before_cursor_execute",fail_update)
        try:failed_return=repos.mark_order_intent_blocked(key,reason="isolated-no-send-probe-fault")
        finally:event.remove(engine,"before_cursor_execute",fail_update)
        assert failed==[True] and failed_return is None and row()==before_intent and snapshots()==before_economics
        actual_return=repos.mark_order_intent_blocked(key,reason="isolated-deliberate-acked-overwrite")
        after=row()
        assert actual_return is None and after=={**before_intent,"status":"BLOCKED"}
        assert snapshots()==before_economics and len(posts)==before_fake
        # Never call route/recover/retry after this deliberate disposable
        # mutation; original native ACK+claim+economic evidence retained.
        prior.mark("DA_ORDINARY_INTENT_OWNERSHIP_BASELINE",dict(
            initial_status=before_intent["status"],duplicate_save_result=duplicate_result,duplicate_insert_rowcount=inserts[0],
            original_attempt_unchanged=after["meta"]["submit_attempt_id"]==previous_attempt,
            failed_update_swallowed=failed_return is None and len(failed)==1,after_failed_status=before_intent["status"],
            generic_overwrite_status=after["status"],native_ack_status=target_order[0]["status"],
            unchanged_orders_claims_economics=True,no_post_after_mutation=True,isolated_synthetic=True,real_orders=0))
