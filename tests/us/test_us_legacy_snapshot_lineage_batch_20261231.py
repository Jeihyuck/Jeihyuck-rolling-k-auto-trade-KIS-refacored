"""Native PostgreSQL authoritative balance-snapshot legacy proof replay.

The dedicated disposable service runs the same repository/migration fixture
as the normal US PG regression. No broker connectivity or order execution.
"""
from __future__ import annotations
import ast
from copy import deepcopy
import hashlib
import os
import random
import statistics
import subprocess
import time
from unittest.mock import patch

import pytest
import sqlalchemy as sa
from tests.us.test_us_postgres_integration_real import pg_engine
from trader.us.db import repos
from trader.us.entry_exit_contract import build_us_entry_exit_contract
from trader.us.execution import us_legacy_nine_active_sell as legacy

pytestmark=pytest.mark.skipif(
    os.getenv("US_LEGACY_SNAPSHOT_TEST_PG")!="1",
    reason="dedicated isolated legacy-snapshot PostgreSQL benchmark")
ACCOUNT="practice:legacy-snapshot-fixture"
EPOCH="legacy-snapshot-batch-fixture"
BASE="4b21e46253ae6ef0b6160c1f997172de3c5c6120"
TD="2026-12-30"; BUY_DAY="2026-11-05"; SELL_DAY="2026-11-07"
SYMS=["DHR","TMO","AAPL","MSFT","PG","AMZN","GOOGL","NVDA","AMD","KO","JPM","MA","V","REGN","COST"]
LEGACY=SYMS[:2]


def base_reader():
    source=subprocess.check_output(["git","show",BASE+":trader/us/execution/us_legacy_nine_active_sell.py"],text=True)
    node=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef) and n.name=="verified_legacy_snapshot_context")
    namespace=dict(vars(legacy))
    exec(compile(ast.Module(body=[node],type_ignores=[]),"<operating-snapshot-lineage>", "exec"),namespace)
    return namespace[node.name]


def contract(sym):
    return build_us_entry_exit_contract({
        "symbol":sym,"strategy_owner":"US_STANDARD","sleeve_id":"US_STANDARD",
        "book":"SWING_BOOK","horizon":"SWING_CARRY","exit_policy":"US_SWING_DEFAULT",
        "entry_strategy":"us_pb1","entry_signal_type":"pullback",
        "entry_style_selected":"ENTRY_PULLBACK","reasons":["ENTRY_PULLBACK"],
        "score_breakdown":{"pullback":0.8},"filters_passed":["score","risk"]})


def life(sym):return "historical-runtime-lifecycle-original-"+sym


def setup(pg_engine):
    # The native PG fixture already executes production US migrations. The
    # standalone fixture lacks the trading epoch DDL and env column from the
    # real deployment; add only those exact columns in this disposable DB.
    with pg_engine.begin() as c:
        c.exec_driver_sql("""
            CREATE TABLE IF NOT EXISTS trading_epochs(
              trading_epoch_id TEXT PRIMARY KEY,env TEXT NOT NULL,account_id TEXT NOT NULL,
              status TEXT NOT NULL,reason TEXT NOT NULL,started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
              ended_at TIMESTAMPTZ,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())
        """)
        c.exec_driver_sql("CREATE UNIQUE INDEX IF NOT EXISTS uq_trading_epochs_active ON trading_epochs(env,account_id) WHERE status='ACTIVE'")
        c.execute(sa.text("INSERT INTO trading_epochs(trading_epoch_id,env,account_id,status,reason) VALUES (:e,'practice',:a,'ACTIVE','ISOLATED_FIXTURE')"),{"e":EPOCH,"a":ACCOUNT})
        c.exec_driver_sql("ALTER TABLE us_orders ADD COLUMN IF NOT EXISTS env TEXT NOT NULL DEFAULT 'practice'")
        repos._ensure_us_position_risk_state_table(c)
        for s in LEGACY:
            con=contract(s);digest=con["sha256"];original=life(s)
            buy={"strategy_owner":"US_STANDARD","entry_exit_contract":con,
                 "entry_exit_contract_sha256":digest,"position_lifecycle_id":"ENTRY:US_STANDARD:"+s}
            sell={"strategy_owner":"US_STANDARD","position_lifecycle_id":original,
                  "fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL"}
            for side,qty,no,day,meta in (("BUY",5,"11",BUY_DAY,buy),("SELL",1,"22",SELL_DAY,sell)):
                q={"s":s,"side":side,"qty":qty,"day":day,"no":no+str(LEGACY.index(s)+1).zfill(3),"key":s+side,"e":EPOCH,
                   "meta":repos._json_param(meta)}
                c.execute(sa.text("""
                    INSERT INTO us_orders(trade_date,client_order_key,symbol,exchange,side,qty_requested,qty_filled,
                        avg_price_usd,order_no,status,env,dry_run,meta,trading_epoch_id)
                    VALUES (:day,:key,:s,'NYSE',:side,:qty,:qty,100,:no,'FILLED','practice',FALSE,CAST(:meta AS jsonb),:e)
                """),q)
                q["fill_meta"]=repos._json_param({**meta,"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL","is_synthetic":False})
                c.execute(sa.text("""
                    INSERT INTO us_fills(trade_date,symbol,exchange,side,qty,price_usd,order_no,client_order_key,
                        filled_at,meta,trading_epoch_id,fill_idempotency_key)
                    VALUES (:day,:s,'NYSE',:side,:qty,100,:no,:key,NOW(),CAST(:fill_meta AS jsonb),:e,:key)
                """),q)
            row={"lifecycle_id":original,"is_open":True,"env":"practice","strategy_owner":"US_STANDARD",
                 "trading_epoch_id":EPOCH,"account_id":ACCOUNT,"opened_trade_date":BUY_DAY,
                 "opened_at":BUY_DAY+"T15:00:00+00:00","opened_at_source":"confirmed_buy_fill",
                 "last_seen_qty":5,"high_watermark":110.0,"high_watermark_at":BUY_DAY+"T16:00:00+00:00",
                 "entry_policy":{"entry_exit_contract_sha256":digest}}
            c.execute(sa.text("""
                INSERT INTO us_position_risk_state(trading_epoch_id,trade_date,symbol,state)
                VALUES (:e,:day,:s,CAST(:state AS jsonb))
            """),{"e":EPOCH,"day":BUY_DAY,"s":s,"state":repos._json_param({"lifecycle":row})})
            c.execute(sa.text("""
                INSERT INTO us_profit_capture_lifecycle(trading_epoch_id,trade_date,symbol,position_lifecycle_id,stage,
                    stage_status,requested_qty,cumulative_filled_qty)
                VALUES (:e,:day,:s,:life,'tp1','DONE',1,1)
            """),{"e":EPOCH,"day":SELL_DAY,"s":s,"life":original})


def seed_balance(e):
    # Original persisted balance preceded the actual partial SELL. New native
    # balance qty4 is authoritative; the complete original fill chain is net4.
    with e.begin() as c:
        c.execute(sa.text("DELETE FROM us_positions WHERE trading_epoch_id=:e"),{"e":EPOCH})
        for s in LEGACY:
            con=contract(s)
            meta={"strategy_owner":"US_STANDARD","entry_exit_contract":con,
                  "entry_exit_contract_sha256":con["sha256"],"position_lifecycle_id":life(s)}
            c.execute(sa.text("""
                INSERT INTO us_positions(as_of,symbol,exchange,qty,avg_cost,current_px,meta,trading_epoch_id)
                VALUES (:day,:s,'NYSE',5,100,103,CAST(:meta AS jsonb),:e)
            """),{"e":EPOCH,"day":BUY_DAY,"s":s,"meta":repos._json_param(meta)})


def durable(e):
    with e.connect() as c:
        rows=[dict(r) for r in c.execute(sa.text("""
            SELECT as_of,symbol,exchange,qty,avg_cost,current_px,unrealized_pnl_usd,
                   account_id,portfolio_epoch_id,position_cycle_id,meta
            FROM us_positions WHERE trading_epoch_id=:e ORDER BY as_of,symbol
        """),{"e":EPOCH}).mappings()]
        orders=c.execute(sa.text("""
            SELECT symbol,side,qty_requested,qty_filled,status,client_order_key,meta
              FROM us_orders WHERE trading_epoch_id=:e ORDER BY symbol,side
        """),{"e":EPOCH}).all()
        fills=c.execute(sa.text("""
            SELECT symbol,side,qty,price_usd,client_order_key,meta FROM us_fills
            WHERE trading_epoch_id=:e ORDER BY symbol,side
        """),{"e":EPOCH}).all()
        stages=c.execute(sa.text("""
            SELECT symbol,stage,stage_status,cumulative_filled_qty FROM us_profit_capture_lifecycle
            WHERE trading_epoch_id=:e ORDER BY symbol,stage
        """),{"e":EPOCH}).all()
    return rows,orders,fills,stages


def run_snapshot(e,reader,n,*,delay=0):
    positions=[{"symbol":s,"exchange":"NYSE","qty":4,"avg_cost":100.0,
                "current_px":104.0,"orderable_qty":4,"meta":{}} for s in SYMS[:n]]
    calls={"sql":0,"checkout":0}
    def cur(*_):
        calls["sql"]+=1
        if delay:time.sleep(delay/1000)
    def chk(*_):calls["checkout"]+=1
    sa.event.listen(e,"before_cursor_execute",cur);sa.event.listen(e,"checkout",chk)
    try:
        with patch.object(legacy,"verified_legacy_snapshot_context",reader):
            start=time.perf_counter()
            result=repos.save_position_snapshot(positions,trade_date=TD,balance_fetch_status="OK",
                    balance_parse_status="OK",authoritative_positions=True,preserve_previous_positions=True)
            elapsed=(time.perf_counter()-start)*1000
    finally:
        sa.event.remove(e,"before_cursor_execute",cur);sa.event.remove(e,"checkout",chk)
    assert result==n
    for p in positions[:2]:
        assert p.get("lineage_identity_status")=="VERIFIED_LEGACY_ORIGINAL",p
        assert p["position_lifecycle_id"]==life(p["symbol"])
        assert p["entry_exit_contract_sha256"]==contract(p["symbol"])["sha256"]
        assert not p.get("portfolio_epoch_id") and not p.get("position_cycle_id")
    return positions,durable(e),calls,elapsed


def stat(v):
    v=sorted(v)
    return {"mean_ms":statistics.mean(v),"p50_ms":statistics.median(v),
            "p95_ms":v[(95*len(v)+99)//100-1],"max_ms":max(v)}


def test_native_authoritative_legacy_snapshot_same_input_actual_elapsed(pg_engine,monkeypatch):
    assert os.getenv("PBCORE_TEST_POSTGRES_URL")=="postgresql+psycopg://fixture:fixture@127.0.0.1:55440/us_legacy_snapshot"
    monkeypatch.setenv("WSL_RUN_MARKET","US");monkeypatch.setenv("KIS_ENV","practice")
    monkeypatch.setenv("STRATEGY_ENV","practice")
    monkeypatch.setattr("trader.account_state.get_account_key",lambda **_:ACCOUNT)
    monkeypatch.setattr("trader.account_state.resolve_env_name",lambda *a,**kw:"practice")
    setup(pg_engine)
    readers={"baseline":base_reader(),"candidate":legacy.verified_legacy_snapshot_context}
    # Two original legacy positions, with additional raw broker observations
    # without lineage proof; all are handled by the actual snapshot caller.
    # No fake of new/carried/legacy routing or durable UPSERTs.
    for n in (5,10,15):
        for delay,repeats in ((0,30),(2,20),(20,10)):
            rng=random.Random(19+n+delay)
            orders=[list(readers),list(reversed(readers))]*(repeats//2);rng.shuffle(orders)
            samples={k:[] for k in readers};deltas=[]
            for repeat,order in enumerate([list(readers)]+orders):
                pair={}
                for name in order:
                    seed_balance(pg_engine)
                    before=durable(pg_engine)[1:]
                    pair[name]=run_snapshot(pg_engine,readers[name],n,delay=delay)
                    assert pair[name][1][1:]==before
                    if repeat:samples[name].append(pair[name][-1])
                a,b=pair["baseline"],pair["candidate"]
                assert a[:2]==b[:2]
                assert a[2]["checkout"]==b[2]["checkout"]
                assert a[2]["sql"]-b[2]["sql"]>=12
                if repeat:deltas.append(b[-1]-a[-1])
            print("US_LEGACY_AUTHORITATIVE_NATIVE_SNAPSHOT",{
                "holdings":n,"legacy_with_original_proof":2,"unscoped_other_observations":n-2,
                "repeats":repeats,"delay_per_sql_ms":delay,
                "counts":{"baseline":a[2],"candidate":b[2]},
                "baseline":stat(samples["baseline"]),"candidate":stat(samples["candidate"]),
                "paired_candidate_wins":sum(d<0 for d in deltas),"paired_median_delta_ms":statistics.median(deltas)})
    # No proof caching between independent observations. Native qty changes
    # and conflicting source digest remain fail-closed after a valid snapshot.
    seed_balance(pg_engine)
    with pg_engine.connect() as c:
        for reader in readers.values():
            kwargs={"trade_date":TD,"active_epoch":EPOCH}
            assert reader(c,position={"symbol":"DHR","qty":4},**kwargs)
            assert reader(c,position={"symbol":"DHR","qty":3},**kwargs) is None
            assert reader(c,position={"symbol":"DHR","qty":4,"entry_exit_contract_sha256":"foreign"},**kwargs) is None
            assert reader(c,position={"symbol":"DHR","qty":4,"meta":{"entry_exit_contract_sha256":"foreign"}},**kwargs) is None
        assert legacy.verified_legacy_snapshot_context(c,position={"symbol":"DHR","qty":None},trade_date=TD,active_epoch=EPOCH) is None
    with pg_engine.begin() as c:
        c.execute(sa.text("UPDATE us_fills SET qty=2 WHERE trading_epoch_id=:e AND symbol='DHR' AND side='SELL'"),{"e":EPOCH})
    with pg_engine.connect() as c:
        for reader in readers.values():
            assert reader(c,position={"symbol":"DHR","qty":4},trade_date=TD,active_epoch=EPOCH) is None
