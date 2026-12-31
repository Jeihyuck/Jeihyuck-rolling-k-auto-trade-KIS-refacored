"""Exact fresh Stage4 proof, native pre-HTTP callback + isolated PostgreSQL.
No broker credentials, production DB, network to KIS, or real order.
"""
from __future__ import annotations

import ast
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import os
import random
import statistics
import subprocess
import time
from types import SimpleNamespace
import uuid
from unittest.mock import patch

import pytest
import requests
import sqlalchemy as sa
from trader.us.db import repos
from trader.us.execution import authoritative_reconcile_worker as worker
from trader.us.execution import order_router, kis_us_client as native


ACCOUNT="practice:stage4-fixture"
EPOCH="fixture-epoch"
FP=hashlib.sha256(ACCOUNT.encode()).hexdigest()
GEN=str(uuid.uuid4())
TD="2026-12-30"
BASE="4b21e46253ae6ef0b6160c1f997172de3c5c6120"


@contextmanager
def isolated_db():
    if os.getenv("US_STAGE4_HEALTH_TEST_PG")!="1":
        pytest.skip("isolated PostgreSQL test not enabled")
    url="postgresql+psycopg://fixture:fixture@127.0.0.1:55439/us_stage4_health"
    schema="stage4_health_"+uuid.uuid4().hex[:16]
    admin=sa.create_engine(url)
    with admin.begin() as c: c.exec_driver_sql(f"CREATE SCHEMA {schema}")
    e=sa.create_engine(url,connect_args={"options":f"-c search_path={schema}"},pool_size=2,max_overflow=0)
    env={"WSL_RUN_MARKET":"US","KIS_ENV":"practice","STRATEGY_ENV":"practice",
         "US_RECONCILE_WORKER_MODE":"WORKER","US_STAGE4_PROCESS_PROOF_REQUIRED":"1",
         "US_STAGE4_WORKER_PID":str(os.getpid()),"US_STAGE4_WORKER_START_TICKS":worker.stage4_process_start_ticks(os.getpid()),
         "US_STAGE4_WORKER_ALIVE":"1","US_STAGE4_EXPECTED_GENERATION":GEN,
         "US_STAGE4_WRITER_AUTHORIZED":"1","US_PROTECTIVE_STOP_LEDGER_MODE":"ENFORCE",
         "US_ACCOUNT_RESERVATION_MODE":"ENFORCE","DRY_RUN":"1"}
    try:
        with patch.dict(os.environ,env),patch.object(repos,"_get_engine_or_none",return_value=e),\
             patch("trader.account_state.get_account_key",return_value=ACCOUNT),\
             patch("trader.account_state.resolve_env_name",return_value="practice"):
            with e.begin() as c:
                c.exec_driver_sql("""
                    CREATE TABLE trading_epochs (
                      trading_epoch_id TEXT PRIMARY KEY, env TEXT NOT NULL,
                      account_id TEXT NOT NULL, status TEXT NOT NULL,
                      started_at TIMESTAMPTZ NOT NULL, created_at TIMESTAMPTZ NOT NULL)
                """)
                c.exec_driver_sql("CREATE UNIQUE INDEX fixture_one_active ON trading_epochs(env,account_id) WHERE status='ACTIVE'")
                c.execute(sa.text("INSERT INTO trading_epochs VALUES (:ep,'practice',:account,'ACTIVE',NOW(),NOW())"),{"ep":EPOCH,"account":ACCOUNT})
                c.exec_driver_sql("""
                    CREATE TABLE us_stage4_reconcile_health (
                      env TEXT NOT NULL, account_fingerprint TEXT NOT NULL,
                      trading_epoch_id TEXT NOT NULL, evidence_at TIMESTAMPTZ,
                      worker_state TEXT NOT NULL, reconcile_status TEXT,
                      replay_status TEXT, pending_count INTEGER, unresolved_count INTEGER,
                      filled_rows INTEGER, writer_generation UUID,
                      PRIMARY KEY (env, account_fingerprint, trading_epoch_id))
                """)
                c.execute(sa.text("""
                    INSERT INTO us_stage4_reconcile_health
                    VALUES ('practice',:fp,:ep,NOW(),'READY','OK','NO_ACTIVE_CLAIMS',0,0,5,CAST(:gen AS uuid))
                """),{"fp":FP,"ep":EPOCH,"gen":GEN})
            yield e
    finally:
        e.dispose()
        with admin.begin() as c:c.exec_driver_sql(f"DROP SCHEMA {schema} CASCADE")
        admin.dispose()


def baseline_reader():
    source=subprocess.check_output(["git","show",BASE+":trader/us/execution/authoritative_reconcile_worker.py"],text=True)
    node=next(n for n in ast.parse(source).body if isinstance(n,ast.FunctionDef) and n.name=="read_worker_health")
    ns=dict(vars(worker))
    exec(compile(ast.Module(body=[node],type_ignores=[]),"<operating-worker-health>","exec"),ns)
    return ns[node.name]


def fresh(e):
    with e.begin() as c:
        c.execute(sa.text("""
            UPDATE us_stage4_reconcile_health
            SET evidence_at=NOW(),worker_state='READY',reconcile_status='OK',
                replay_status='NO_ACTIVE_CLAIMS',writer_generation=CAST(:generation AS uuid)
            WHERE env='practice' AND account_fingerprint=:fp AND trading_epoch_id=:ep
        """),{"generation":GEN,"fp":FP,"ep":EPOCH})


def mutate(e, fault, phase):
    with e.begin() as c:
        if fault=="stale":
            c.exec_driver_sql("UPDATE us_stage4_reconcile_health SET evidence_at=NOW()-INTERVAL '31 seconds'")
        elif fault=="future":
            c.exec_driver_sql("UPDATE us_stage4_reconcile_health SET evidence_at=NOW()+INTERVAL '10 seconds'")
        elif fault=="not_ready":
            c.exec_driver_sql("UPDATE us_stage4_reconcile_health SET worker_state='STARTING'")
        elif fault=="wrong_generation":
            c.execute(sa.text("UPDATE us_stage4_reconcile_health SET writer_generation=CAST(:gen AS uuid)"),{"gen":str(uuid.uuid4())})
        elif fault=="bad_replay":
            c.exec_driver_sql("UPDATE us_stage4_reconcile_health SET replay_status='FAIL'")
        elif fault=="epoch_changed":
            c.exec_driver_sql("UPDATE trading_epochs SET status='ENDED'")
            c.execute(sa.text("INSERT INTO trading_epochs VALUES ('next','practice',:a,'ACTIVE',NOW(),NOW())"),{"a":ACCOUNT})
        else: raise AssertionError((fault,phase))


def callback_once(e,reader,*,fault=None,stage="reservation",sql_delay_ms=0,checkout_delay_ms=0):
    calls={"sql":0,"checkout":0,"health":0,"posts":0}; events=[]
    def count(*_):
        calls["sql"]+=1
        if sql_delay_ms:time.sleep(sql_delay_ms/1000)
    def checkout(*_):
        calls["checkout"]+=1
        if checkout_delay_ms:time.sleep(checkout_delay_ms/1000)
    def read(**kw):
        calls["health"]+=1
        return reader(**kw)
    def reserve(**kw):
        events.append("reservation")
        if stage=="reservation" and fault:mutate(e,fault,stage)
    def verify(**kw):
        events.append("claim")
        if stage=="claim" and fault:mutate(e,fault,stage)
        return True
    client=native.KisUSClient.__new__(native.KisUSClient)
    client._env="practice";client._base_url="https://broker.invalid"
    client._before_order_http=None;client._tick_context=None;client.stats={}
    client._assert_not_offline=lambda *_:None
    client._apply_rate_limit=lambda *_a,**_kw:None
    client._request_budget=lambda *_a,**_kw:10.0
    class Response:
        def raise_for_status(self):pass
        def json(self):return {"rt_cd":"0","output":{"ODNO":"0000000001"}}
    def post(*_a,**_kw):
        calls["posts"]+=1;events.append("fake_HTTP");return Response()
    now=datetime.now(timezone.utc)
    intent={"symbol":"PG","side":"SELL","trade_date":TD,"client_order_key":"US_PC_fixture_tp1",
            "position_lifecycle_id":"fixture-life","limit_price":104.0,
            "meta":{"profit_capture_stage":"tp1","position_lifecycle_id":"fixture-life",
                    "execution_action_key":"fixture-claim","tp_pending_deferred_to_claim":True,
                    "broker_avg_price":"100","tp_threshold_fraction":".03",
                    "last_profit_capture_at":now.isoformat()}}
    def verify_before_http():
        return order_router._assert_tp_post_quote_submit_authority(
            intent,{"_quote_asof_epoch":time.time(),"_quote_source":"KIS_LIVE","_quote_quality":"FRESH",
                    "output":{"last":104}},account_env="practice",
            context=SimpleNamespace(broker_submit_allowed=lambda:True),
            account_authority=SimpleNamespace(assert_reserved_submit_authority=reserve),
            attempt_id="fixture-attempt",client_order_key=intent["client_order_key"],
            strategy_owner="US_STANDARD",symbol="PG",side="SELL",qty=2,
            max_decision_age_sec=90,worker_health_reader=read,
            practice_quote_evidence=True,practice_live_grace=True)
    client.set_before_order_http(verify_before_http)
    sa.event.listen(e,"before_cursor_execute",count)
    sa.event.listen(e,"checkout",checkout)
    try:
        with patch.object(repos,"verify_us_tp_claim_stage_at_http_boundary",side_effect=verify),\
             patch.object(requests,"post",side_effect=post),\
             patch.object(native,"record_kis_http_call",return_value=None):
            start=time.perf_counter()
            error=None
            try:client._post("/uapi/overseas-stock/v1/trading/order",{},{"ORD_QTY":"2"})
            except native.KisUSPreSubmitError as exc:error=str(exc)
            elapsed=(time.perf_counter()-start)*1000
    finally:
        sa.event.remove(e,"before_cursor_execute",count);sa.event.remove(e,"checkout",checkout)
        client.clear_before_order_http()
    return calls,events,error,elapsed


def stats(values):
    v=sorted(values)
    return {"mean_ms":statistics.mean(v),"p50_ms":statistics.median(v),
            "p95_ms":v[(95*len(v)+99)//100-1],"max_ms":max(v)}


def test_actual_native_tp_pre_http_health_parity_and_elapsed():
    with isolated_db() as e:
        readers={"baseline":baseline_reader(),"candidate":worker.read_worker_health}
        for delay,checkout_delay,repeats in ((0,0,30),(2,1,20),(20,5,10)):
            rng=random.Random(271+delay)
            orders=[list(readers),list(reversed(readers))]*(repeats//2);rng.shuffle(orders)
            samples={k:[] for k in readers};deltas=[]
            for repeat,order in enumerate([list(readers)]+orders):
                pair={}
                for name in order:
                    fresh(e)
                    pair[name]=callback_once(e,readers[name],sql_delay_ms=delay,checkout_delay_ms=checkout_delay)
                    if repeat:samples[name].append(pair[name][-1])
                a,b=pair["baseline"],pair["candidate"]
                assert a[1:3]==b[1:3]==(["reservation","claim","fake_HTTP"],None)
                assert a[0]["health"]==b[0]["health"]==3
                assert a[0]["posts"]==b[0]["posts"]==1
                assert a[0]["sql"]-b[0]["sql"]==3 and a[0]["checkout"]-b[0]["checkout"]==3
                if repeat:deltas.append(b[-1]-a[-1])
            print("US_STAGE4_FUSED_NATIVE_PRE_HTTP",{"repeats":repeats,"sql_delay_ms":delay,
                  "checkout_delay_ms":checkout_delay,
                  "baseline":stats(samples["baseline"]),"candidate":stats(samples["candidate"]),
                  "baseline_counts":a[0],"candidate_counts":b[0],
                  "paired_candidate_wins":sum(x<0 for x in deltas),"paired_delta_median_ms":statistics.median(deltas)})


@pytest.mark.parametrize("fault",["stale","future","not_ready","wrong_generation","bad_replay","epoch_changed"])
@pytest.mark.parametrize("phase",["reservation","claim"])
def test_each_fresh_boundary_still_fences_before_any_http(fault,phase):
    with isolated_db() as e:
        for reader in (baseline_reader(),worker.read_worker_health):
            fresh(e)
            result=callback_once(e,reader,fault=fault,stage=phase)
            assert result[0]["posts"]==0
            assert result[0]["health"]==(2 if phase=="reservation" else 3)
            assert "US_STAGE4_WRITER_FENCED_BEFORE_HTTP" in result[2]
            if fault=="epoch_changed":
                with e.begin() as c:
                    c.exec_driver_sql("DELETE FROM trading_epochs WHERE trading_epoch_id='next'")
                    c.exec_driver_sql("UPDATE trading_epochs SET status='ACTIVE'")


def test_wrong_pid_birth_and_unknown_or_ambiguous_epoch_never_pass():
    with isolated_db() as e:
        for reader in (baseline_reader(),worker.read_worker_health):
            with patch.dict(os.environ,{"US_STAGE4_WORKER_START_TICKS":"not-current"}):
                with pytest.raises(RuntimeError,match="PROCESS_DEAD"):
                    reader()
        with e.begin() as c:c.exec_driver_sql("UPDATE trading_epochs SET status='ENDED'")
        for reader in (baseline_reader(),worker.read_worker_health):
            with pytest.raises(RuntimeError,match="ACTIVE_TRADING_EPOCH_MISSING"):
                reader()
        with e.begin() as c:
            c.exec_driver_sql("DROP INDEX fixture_one_active")
            c.exec_driver_sql("UPDATE trading_epochs SET status='ACTIVE'")
            c.execute(sa.text("INSERT INTO trading_epochs VALUES ('conflict','practice',:a,'ACTIVE',NOW(),NOW())"),{"a":ACCOUNT})
        for reader in (baseline_reader(),worker.read_worker_health):
            with pytest.raises(RuntimeError,match="ACTIVE_TRADING_EPOCH_MULTIPLE_ACTIVE"):
                reader()


def test_no_foreign_account_or_ended_epoch_health_reuse():
    with isolated_db() as e:
        with e.begin() as c:
            c.execute(sa.text("UPDATE us_stage4_reconcile_health SET account_fingerprint='foreign-hash'"))
        for reader in (baseline_reader(),worker.read_worker_health):
            with pytest.raises(RuntimeError,match="US_STAGE4_WRITER_NOT_READY"):
                reader()


def test_scoped_worker_read_provides_only_same_native_snapshot_scope():
    with isolated_db() as e:
        fresh(e)
        proof=worker.read_worker_health(include_scope=True)
        assert proof.pop("reservation_scope")=={
            "env":"practice","account_id":FP,"trading_epoch_id":EPOCH,"market":"US"}
        assert proof==worker.read_worker_health()
        with patch.dict(os.environ,{"US_STAGE4_PROCESS_PROOF_REQUIRED":"0"}):
            with pytest.raises(RuntimeError,match="SCOPED_PROOF_UNAVAILABLE"):
                worker.read_worker_health(include_scope=True)
