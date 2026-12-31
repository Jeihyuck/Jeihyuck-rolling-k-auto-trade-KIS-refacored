"""Native preclaim scope and canonical SELL atomic proof on isolated PG only.

Broker is the existing fake native route fixture; all original BUY evidence,
claim/outbox/lease/reservation/SELL economics are persisted in disposable PG.
No KIS, operating credentials, production DB, or external orders.
"""
from datetime import datetime, timezone
from pathlib import Path
import json
import os
import random
import statistics
import time
import uuid

import pytest
from sqlalchemy import event, inspect, text

from tests.us.test_us_postgres_integration_real import (
    amgn_pg_engine, test_pg_eight_families_actual_buy_route_to_overnight_protective_sell as eight_family,
)
from tests.us.test_us_buy_preclaim_fastpath_20261230 import (
    setup_route, reset, route, FakeBroker, SHAPES, ACCOUNT, ACCOUNT_HASH, EPOCH,
)

pytestmark=pytest.mark.skipif(not os.getenv("PBCORE_TEST_POSTGRES_URL"),
                             reason="dedicated isolated localhost CI postgres")
WORKER_SCOPE_FLAG="US_STAGE4_PRECLAIM_SCOPE_FROM_WORKER"
SELL_SCOPE_FLAG="US_PRACTICE_STANDARD_SELL_ATOMIC_PRECLAIM_SCOPE"

def stats(xs):
    v=sorted(xs)
    return dict(n=len(v),mean=statistics.mean(v),p50=statistics.median(v),
                p95=v[(95*len(v)+99)//100-1],max=max(v))

def real_worker_setup(e,m):
    from trader.us.db import repos
    from trader.us.execution import authoritative_reconcile_worker as worker_module
    actual_reader=worker_module.read_worker_health
    actual_epoch=repos._active_us_epoch
    actual_scope_epoch=repos._us_state_epoch_id
    router,repos,status=setup_route(e,m)
    # Restore real epoch reads rather than benchmark a stub that cannot
    # expose the duplicated scope checkout we are removing.
    m.setattr(repos,"_active_us_epoch",actual_epoch)
    m.setattr(repos,"_us_state_epoch_id",actual_scope_epoch)
    m.setattr(router,"NativeKisUSClient",FakeBroker)
    generation=str(uuid.uuid4())
    for key,val in {
        "US_STAGE4_PROCESS_PROOF_REQUIRED":"1","US_STAGE4_WORKER_PID":str(os.getpid()),
        "US_STAGE4_WORKER_START_TICKS":worker_module.stage4_process_start_ticks(os.getpid()),
        "US_STAGE4_EXPECTED_GENERATION":generation,"US_STAGE4_WORKER_ALIVE":"1",
        "US_STAGE4_WRITER_AUTHORIZED":"1","US_PROTECTIVE_STOP_LEDGER_MODE":"ENFORCE",
    }.items():m.setenv(key,val)
    m.setattr(worker_module,"read_worker_health",actual_reader)
    with e.begin() as c:
        c.exec_driver_sql("""
            CREATE TABLE IF NOT EXISTS us_stage4_reconcile_health (
              env TEXT NOT NULL, account_fingerprint TEXT NOT NULL,
              trading_epoch_id TEXT NOT NULL, evidence_at TIMESTAMPTZ,
              worker_state TEXT NOT NULL, reconcile_status TEXT,
              replay_status TEXT, pending_count INTEGER, unresolved_count INTEGER,
              filled_rows INTEGER, writer_generation UUID,
              PRIMARY KEY (env,account_fingerprint,trading_epoch_id))
        """)
    def refresh_health():
        with e.begin() as c:
            c.exec_driver_sql("TRUNCATE us_stage4_reconcile_health")
            c.execute(text("""
                INSERT INTO us_stage4_reconcile_health VALUES
                ('practice',:fp,:ep,NOW(),'READY','OK','NO_ACTIVE_CLAIMS',0,0,5,CAST(:gen AS uuid))
            """),{"fp":ACCOUNT_HASH,"ep":EPOCH,"gen":generation})
    def reader(**kwargs):
        status["calls"]+=1
        return actual_reader(**kwargs)
    m.setattr(worker_module,"read_worker_health",reader)
    return router,repos,status,refresh_health

@pytest.mark.skipif(os.getenv("US_SCOPED_PRECLAIM_PERF")!="1",reason="mandatory dedicated same-input benchmark")
def test_same_input_real_worker_native_full_buy_route_scope_fusion(amgn_pg_engine,monkeypatch,tmp_path,caplog):
    e=amgn_pg_engine
    router,repos,worker,refresh=real_worker_setup(e,monkeypatch)
    caplog.set_level("INFO",logger="trader.us.execution.submit_latency_trace")
    counts={"sql":0,"checkout":0}
    def sql(*_):counts["sql"]+=1
    def checkout(*_):counts["checkout"]+=1
    event.listen(e,"before_cursor_execute",sql);event.listen(e.pool,"checkout",checkout)
    try:
        rng=random.Random(816)
        orders=[["0","1"],["1","0"]]*3;rng.shuffle(orders)
        results={"0":[],"1":[]}
        for n,arms in enumerate([["0","1"]]+orders):
            pair={}
            for arm in arms:
                monkeypatch.setenv(WORKER_SCOPE_FLAG,arm)
                reset(e,monkeypatch,router,worker,tmp_path/f"{n}-{arm}")
                refresh()
                broker=FakeBroker(worker,counts)
                samples=[]
                for shape in SHAPES:
                    counts.update(sql=0,checkout=0);worker["calls"]=0
                    result,sample=route(router,broker,shape,caplog=caplog,timing=True)
                    assert result["intent"]["qty"]==shape[2]
                    samples.append(sample)
                assert broker.posts==SHAPES
                pair[arm]=samples
                if n:results[arm].extend(samples)
            for base,candidate in zip(pair["0"],pair["1"]):
                assert base["worker_reads_before_boundary"]==candidate["worker_reads_before_boundary"]==4
                assert base["sql_before_boundary"]-candidate["sql_before_boundary"]==2
                assert base["checkouts_before_boundary"]-candidate["checkouts_before_boundary"]==1
        print("US_STAGE4_SCOPE_FULL_BUY_REAL_PG",{
            arm:{k:stats([r[k] for r in rows]) for k in rows[0]}
            for arm,rows in results.items()})
    finally:
        event.remove(e,"before_cursor_execute",sql);event.remove(e.pool,"checkout",checkout)

@pytest.mark.parametrize("fault",["scope_missing","scope_foreign","wrong_epoch"])
def test_scoped_worker_cannot_grant_foreign_or_missing_account_authority(
    amgn_pg_engine,monkeypatch,tmp_path,caplog,fault,
):
    from trader.us.execution import authoritative_reconcile_worker as wm
    e=amgn_pg_engine
    router,repos,status,refresh=real_worker_setup(e,monkeypatch)
    reset(e,monkeypatch,router,status,tmp_path/fault);refresh()
    actual=wm.read_worker_health
    def reader(**kwargs):
        proof=actual(**kwargs)
        if kwargs.get("include_scope"):
            if fault=="scope_missing":proof.pop("reservation_scope")
            elif fault=="scope_foreign":proof["reservation_scope"]["account_id"]="other"
            else:proof["reservation_scope"]["trading_epoch_id"]="other"
        return proof
    monkeypatch.setattr(wm,"read_worker_health",reader)
    monkeypatch.setenv(WORKER_SCOPE_FLAG,"1")
    broker=FakeBroker(status)
    result=route(router,broker,SHAPES[0],caplog=caplog)
    assert result["status"]=="ORDER_DISABLED_DURABLE_LEDGER_UNAVAILABLE",result
    assert result.get("broker_submit") is False and not broker.posts
    with e.connect() as c:
        assert c.execute(text("SELECT COUNT(*) FROM us_execution_claims")).scalar_one()==0
        assert c.execute(text("SELECT COUNT(*) FROM us_execution_account_reservations")).scalar_one()==0

def clear_disposable_db(e):
    assert e.url.host in ("localhost","127.0.0.1")
    assert e.url.database=="us_ci_amgn_original_buy_proof"
    tables=inspect(e).get_table_names(schema="public")
    prep=e.dialect.identifier_preparer
    if tables:
        with e.begin() as c:
            c.exec_driver_sql("TRUNCATE "+",".join("public."+prep.quote(t) for t in tables)
                              +" RESTART IDENTITY CASCADE")

def actual_sell_case(e,m,tmp_path,caplog,arm,*,fault=None):
    """Use existing actual BUY→native fill→snapshot→overnight SELL fixture.
    Capture full SELL route elapsed/phase/SQL and assert same connection for
    original-source verification and atomic outbox in the candidate only.
    """
    tmp_path.mkdir(parents=True,exist_ok=True)
    from trader.us.execution import order_router as router, recovery_identity
    from trader.us.pb1 import us_exit_engine
    from trader.us.db import repos
    m.setenv(SELL_SCOPE_FLAG,arm)
    m.setenv(WORKER_SCOPE_FLAG,"0")
    original_route=router.route_order
    original_bind=recovery_identity.bind_existing_standard_order_buy_source
    original_append=repos.append_us_order_event
    binds=[];outbox=[];sample={}
    ready={};boundary=[]
    actual_generate=us_exit_engine.generate_exit_intents
    actual_mark=router.OrderRouteLatency.mark
    counts={"sql":0,"checkout":0};active=[False]
    def generate(*args,**kwargs):
        intents=actual_generate(*args,**kwargs)
        sells=[i for i in intents if i.get("side")=="SELL"]
        if len(sells)==1:
            ready.update(intent=sells[0],mono=time.monotonic())
        return intents
    def mark(trace,phase):
        observed=actual_mark(trace,phase)
        if active[0] and phase=="broker_boundary":
            boundary.append(observed)
        return observed
    def sql(*_):
        if active[0]:counts["sql"]+=1
    def checkout(*_):
        if active[0]:counts["checkout"]+=1
    def bind(intent,**kwargs):
        if str(intent.get("side") or "").upper()=="SELL":
            binds.append(kwargs["conn"])
            if fault=="changed_source" and len(binds)==2:
                # Independent external correction after first proof, before
                # the final real source verifier; only in disposable fixture.
                with e.begin() as c:
                    c.exec_driver_sql("UPDATE us_orders SET qty_filled=0 "
                                      "WHERE client_order_key='ci-eight-original-buy'")
        return original_bind(intent,**kwargs)
    def append(evt,*args,**kwargs):
        if evt.get("event_type")=="BROKER_CLAIM_PREPARED" and evt.get("side")=="SELL":
            outbox.append(kwargs.get("_conn"))
            if fault=="outbox_failure":
                raise RuntimeError("fixture atomic outbox failure")
        return original_append(evt,*args,**kwargs)
    class ExpectedNoNativeOrder(Exception):pass
    def wrapped(intent,*args,**kwargs):
        if str(intent.get("side") or "").upper()!="SELL":
            return original_route(intent,*args,**kwargs)
        counts.update(sql=0,checkout=0);active[0]=True
        t0=time.perf_counter()
        try:result=original_route(intent,*args,**kwargs)
        finally:active[0]=False
        sample["route_s"]=time.perf_counter()-t0
        sample.update(counts)
        if fault:
            assert result["status"]=="ORDER_DISABLED_DURABLE_LEDGER_UNAVAILABLE",result
            assert result.get("broker_submit") is False
            assert len(kwargs["kis_client"].posts)==1
            with e.connect() as c:
                assert c.execute(text("SELECT COUNT(*) FROM us_execution_account_reservations WHERE side='SELL'")).scalar_one()==0
                assert c.execute(text("SELECT COUNT(*) FROM us_orders WHERE side='SELL'")).scalar_one()==0
                assert c.execute(text("""
                    SELECT COUNT(*) FROM us_order_events WHERE side='SELL'
                    AND event_type='BROKER_CLAIM_PREPARED'
                """)).scalar_one()==0
                # The original BUY claim is the only durable action after
                # rollback; no orphaned new SELL claim or account hold.
                assert c.execute(text("SELECT COUNT(*) FROM us_execution_claims")).scalar_one()==1
                assert c.execute(text("SELECT COUNT(*) FROM us_execution_authority_leases WHERE expires_at>NOW()")).scalar_one()==0
                if fault=="changed_source":
                    assert c.execute(text("SELECT qty_filled FROM us_orders WHERE client_order_key='ci-eight-original-buy'")).scalar_one()==0
            raise ExpectedNoNativeOrder()
        assert result["status"]=="ACK",result
        assert ready.get("intent") is intent and len(boundary)==1
        assert boundary[0]>=ready["mono"]
        # Test-local actual producer return -> actual router callback seam.
        # Never replace a missing production trace timestamp with a fake zero.
        sample["exit_engine_return_to_adapter_boundary_ms"]=(boundary[0]-ready["mono"])*1000
        assert len(binds)==2 and len(outbox)==1
        assert (binds[-1] is outbox[0]) == (arm=="1")
        rows=[r.getMessage().split(" evidence=",1)[1] for r in caplog.records
              if "side=SELL" in r.getMessage() and "outcome=ACK_JOURNAL_SAVED evidence=" in r.getMessage()]
        if rows:
            points=json.loads(rows[-1])["elapsed_ms"]
            for key in ("risk_gate_passed_to_claim_prepared_ms","claim_prepared_to_submit_ready_ms",
                        "submit_ready_to_broker_boundary_ms","strategy_decision_ready_to_broker_boundary_ms"):
                if isinstance(points.get(key),(float,int)):
                    sample[key]=points[key]
        return result
    m.setattr(router,"route_order",wrapped)
    m.setattr(router.OrderRouteLatency,"mark",mark)
    m.setattr(us_exit_engine,"generate_exit_intents",generate)
    m.setattr(recovery_identity,"bind_existing_standard_order_buy_source",bind)
    m.setattr(repos,"append_us_order_event",append)
    event.listen(e,"before_cursor_execute",sql);event.listen(e.pool,"checkout",checkout)
    try:
        if fault:
            with pytest.raises(ExpectedNoNativeOrder):
                eight_family(e,m,tmp_path,"ENTRY_PULLBACK","V3_ACTIVE_PRACTICE",True,None)
        else:
            eight_family(e,m,tmp_path,"ENTRY_PULLBACK","V3_ACTIVE_PRACTICE",True,None)
    finally:
        event.remove(e,"before_cursor_execute",sql);event.remove(e.pool,"checkout",checkout)
    return sample

@pytest.mark.skipif(os.getenv("US_SCOPED_PRECLAIM_PERF")!="1",reason="mandatory dedicated full lifecycle benchmark")
def test_full_canonical_sell_route_same_economics_and_atomic_scope(amgn_pg_engine,monkeypatch,tmp_path,caplog):
    e=amgn_pg_engine
    caplog.set_level("INFO",logger="trader.us.execution.submit_latency_trace")
    rng=random.Random(816);orders=[["0","1"],["1","0"]]*3;rng.shuffle(orders)
    results={"0":[],"1":[]}
    for n,order in enumerate([["0","1"]]+orders):
        for arm in order:
            clear_disposable_db(e);caplog.clear()
            with monkeypatch.context() as m:
                result=actual_sell_case(e,m,tmp_path/f"{n}-{arm}",caplog,arm)
            if n:results[arm].append(result)
    print("US_SELL_ATOMIC_PRECLAIM_FULL_ROUTE_REAL_PG",{
        arm:{k:stats([r[k] for r in rows if k in r]) for k in rows[0]}
        for arm,rows in results.items()})

@pytest.mark.parametrize("fault",["changed_source","outbox_failure"])
def test_atomic_sell_preclaim_rollback_no_native_order(amgn_pg_engine,monkeypatch,tmp_path,caplog,fault):
    caplog.set_level("INFO",logger="trader.us.execution.submit_latency_trace")
    actual_sell_case(amgn_pg_engine,monkeypatch,tmp_path,caplog,"1",fault=fault)
