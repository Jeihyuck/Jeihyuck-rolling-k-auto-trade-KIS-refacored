"""Native TP boundary, actual isolated PostgreSQL and fake HTTP only.

This tests the production TP proof and account/Stage4 callbacks. It is NOT a
full Tick or measured KIS/Supabase remote latency benchmark.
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
from trader.us.execution import kis_us_client as native, order_router
from trader.us.execution import authoritative_reconcile_worker as worker
from trader.us.execution.account_authority import AccountExecutionAuthority

ACCOUNT = "practice:tp-proof-fixture"
EPOCH = "fixture-tp-epoch"
HASH = hashlib.sha256(ACCOUNT.encode()).hexdigest()
GEN = str(uuid.uuid4())
TD = "2026-12-30"
BASE = "87bf05be6927d6790a25814e849f77b12ce9920f"

@contextmanager
def isolated_db(holdings=15):
    if os.getenv("US_TP_HTTP_PROOF_TEST_PG") != "1":
        pytest.skip("dedicated isolated PostgreSQL test only")
    # Never accept an external DB URL; service is dedicated disposable CI PG.
    url = "postgresql+psycopg://fixture:fixture@127.0.0.1:55438/tp_http_proof"
    schema = "tp_http_proof_" + uuid.uuid4().hex[:16]
    admin = sa.create_engine(url)
    with admin.begin() as c:
        c.exec_driver_sql(f"CREATE SCHEMA {schema}")
    e = sa.create_engine(url, connect_args={"options": f"-c search_path={schema}"},
                         pool_size=4, max_overflow=0)
    env = {"WSL_RUN_MARKET": "US", "KIS_ENV": "practice", "STRATEGY_ENV": "practice",
           "US_RECONCILE_WORKER_MODE": "WORKER", "US_STAGE4_PROCESS_PROOF_REQUIRED": "1",
           "US_STAGE4_WORKER_PID": str(os.getpid()),
           "US_STAGE4_WORKER_START_TICKS": worker.stage4_process_start_ticks(os.getpid()),
           "US_STAGE4_WORKER_ALIVE": "1", "US_STAGE4_EXPECTED_GENERATION": GEN,
           "US_STAGE4_WRITER_AUTHORIZED": "1", "US_PROTECTIVE_STOP_LEDGER_MODE": "ENFORCE",
           "US_ACCOUNT_RESERVATION_MODE": "ENFORCE", "US_TP_HTTP_FRESH_PROOF_JOIN": "1",
           "DRY_RUN": "1", "ALLOW_REAL_ORDER": "0", "KIS_HTTP_BLOCK": "1"}
    try:
        with patch.dict(os.environ, env), patch.object(repos, "_get_engine_or_none", return_value=e), \
             patch("trader.account_state.get_account_key", return_value=ACCOUNT), \
             patch("trader.account_state.resolve_env_name", return_value="practice"):
            with e.begin() as c:
                c.exec_driver_sql("""
                    CREATE TABLE trading_epochs (
                      trading_epoch_id TEXT PRIMARY KEY, env TEXT NOT NULL,
                      account_id TEXT NOT NULL, status TEXT NOT NULL,
                      started_at TIMESTAMPTZ NOT NULL, created_at TIMESTAMPTZ NOT NULL);
                    CREATE UNIQUE INDEX one_active ON trading_epochs(env,account_id) WHERE status='ACTIVE';
                    CREATE TABLE us_stage4_reconcile_health (
                      env TEXT NOT NULL, account_fingerprint TEXT NOT NULL,
                      trading_epoch_id TEXT NOT NULL, evidence_at TIMESTAMPTZ,
                      worker_state TEXT NOT NULL, reconcile_status TEXT,
                      replay_status TEXT, pending_count INTEGER, unresolved_count INTEGER,
                      filled_rows INTEGER, writer_generation UUID,
                      PRIMARY KEY (env,account_fingerprint,trading_epoch_id));
                    CREATE TABLE us_execution_claims (
                      action_key TEXT PRIMARY KEY, action TEXT NOT NULL, target_qty INTEGER,
                      filled_qty_before_attempt INTEGER, lifecycle_id TEXT,
                      action_state TEXT, active_attempt_id TEXT, trade_date TEXT,
                      trading_epoch_id TEXT, env TEXT, account_id TEXT, market TEXT,
                      strategy_owner TEXT);
                    CREATE TABLE us_execution_attempts (
                      attempt_id TEXT PRIMARY KEY, action_key TEXT NOT NULL, attempt_no INTEGER,
                      attempt_state TEXT, client_order_key TEXT, requested_qty INTEGER,
                      cumulative_filled_qty INTEGER, authoritative BOOLEAN);
                    CREATE INDEX all_attempts ON us_execution_attempts(action_key,attempt_no);
                    CREATE TABLE us_execution_account_reservations (
                      action_key TEXT PRIMARY KEY, env TEXT, account_fingerprint TEXT,
                      trading_epoch_id TEXT, state TEXT, strategy_owner TEXT, symbol TEXT,
                      side TEXT, requested_qty INTEGER);
                    CREATE TABLE us_profit_capture_lifecycle (
                      trade_date TEXT, symbol TEXT, position_lifecycle_id TEXT,
                      stage TEXT, trading_epoch_id TEXT, stage_status TEXT,
                      client_order_key TEXT, cumulative_filled_qty INTEGER, requested_qty INTEGER,
                      PRIMARY KEY(trade_date,symbol,position_lifecycle_id,stage,trading_epoch_id));
                    CREATE TABLE us_orders (trade_date TEXT, client_order_key TEXT,
                           trading_epoch_id TEXT, symbol TEXT, side TEXT, status TEXT,
                           order_no TEXT, qty_requested INTEGER, qty_filled INTEGER, meta JSONB,
                           PRIMARY KEY(trade_date,client_order_key,trading_epoch_id));
                    CREATE TABLE us_order_events (
                      event_type TEXT, submit_attempt_id TEXT,
                      canonical_broker_order_no TEXT, raw_broker_order_no TEXT,
                      cumulative_filled_qty INTEGER, payload JSONB,
                      trade_date TEXT, client_order_key TEXT, trading_epoch_id TEXT,
                      symbol TEXT, side TEXT, profit_capture_stage TEXT);
                    CREATE INDEX event_scope_idx ON us_order_events(trade_date,client_order_key,trading_epoch_id);
                    CREATE TABLE us_order_intents (
                      trade_date TEXT, client_order_key TEXT, symbol TEXT, side TEXT,
                      trading_epoch_id TEXT, meta JSONB);
                """)
                c.execute(sa.text("INSERT INTO trading_epochs VALUES (:ep,'practice',:a,'ACTIVE',NOW(),NOW())"),
                          {"ep": EPOCH, "a": ACCOUNT})
                c.execute(sa.text("""
                    INSERT INTO us_stage4_reconcile_health VALUES
                    ('practice',:fp,:ep,NOW(),'READY','OK','NO_ACTIVE_CLAIMS',0,0,5,CAST(:gen AS uuid))
                """), {"fp": HASH, "ep": EPOCH, "gen": GEN})
                for i in range(holdings):
                    p = ids(i)
                    c.execute(sa.text("""
                        INSERT INTO us_execution_claims VALUES
                        (:action,'tp1',2,0,:cycle,'IN_FLIGHT',:attempt,:td,:epoch,
                         'practice',:fp,'US','US_STANDARD')
                    """), p)
                    c.execute(sa.text("""
                        INSERT INTO us_execution_attempts VALUES
                        (:attempt,:action,1,'CREATED',:key,2,NULL,FALSE)
                    """), p)
                    c.execute(sa.text("""
                        INSERT INTO us_execution_account_reservations VALUES
                        (:attempt,'practice',:fp,:epoch,'RESERVED','US_STANDARD',:sym,'SELL',2)
                    """), p)
                    c.execute(sa.text("""
                        INSERT INTO us_profit_capture_lifecycle VALUES
                        (:td,:sym,:cycle,'tp1',:epoch,'PENDING',:key,0,2)
                    """), p)
                    c.execute(sa.text("""
                        INSERT INTO us_order_events VALUES
                        ('BROKER_CLAIM_PREPARED',:attempt,NULL,NULL,0,'{}',:td,:key,:epoch,:sym,'SELL','tp1'),
                        ('BROKER_SUBMIT_STARTED',:attempt,NULL,NULL,0,'{}',:td,:key,:epoch,:sym,'SELL','tp1'),
                        ('JOURNAL_REPLAY_UNRESOLVED',:attempt,NULL,NULL,0,'{"broker_status":"NO_MATCH"}',
                         :td,:key,:epoch,:sym,'SELL','tp1')
                    """), p)
            yield e
    finally:
        e.dispose()
        with admin.begin() as c:
            c.exec_driver_sql(f"DROP SCHEMA {schema} CASCADE")
        admin.dispose()

def ids(i):
    return dict(action=f"action-{i}", cycle=f"cycle-{i}", attempt=f"attempt-{i}",
                key=f"US_PC_fixture-{i}_tp1", td=TD, epoch=EPOCH, fp=HASH,
                sym=f"FIX{i}")

def pf(i):
    p = ids(i)
    return dict(trade_date=p["td"], symbol=p["sym"], stage="tp1",
                position_lifecycle_id=p["cycle"], client_order_key=p["key"],
                attempt_id=p["attempt"], action_key=p["action"])

def baseline_verifier():
    original = subprocess.check_output(["git","show",BASE+":trader/us/db/repos.py"], text=True)
    node = next(n for n in ast.parse(original).body
                if isinstance(n, ast.FunctionDef) and n.name == "verify_us_tp_claim_stage_at_http_boundary")
    ns = dict(vars(repos))
    exec(compile(ast.Module([node], type_ignores=[]), "<operating-tp-proof>", "exec"), ns)
    return ns[node.name]

def healthy(e):
    with e.begin() as c:
        c.exec_driver_sql("UPDATE us_stage4_reconcile_health SET evidence_at=NOW()")
        c.exec_driver_sql("UPDATE us_execution_attempts SET attempt_state='CREATED'")

def native_route_batch(e, proof, count):
    """Actual native _post with production stage/worker/reservation gates.

    CREATED and SUBMITTED are tested at exact boundary. The test advances
    the synthetic attempt via SQL instead of simulating the whole router's
    claim-acquisition/outbox/settlement path; timing is this subpath only.
    """
    calls = dict(sql=0, checkout=0, posts=0, proof=0)
    def count_sql(*_): calls["sql"] += 1
    def checkout(*_): calls["checkout"] += 1
    def check(**kw):
        calls["proof"] += 1
        return proof(**kw)
    def post(url, **kw):
        assert url.startswith("https://broker.invalid/")
        calls["posts"] += 1
        class R:
            def raise_for_status(self): pass
            def json(self): return {"rt_cd":"0","output":{"ODNO":"fixture"}}
        return R()
    auth = AccountExecutionAuthority(e, env="practice", account_fingerprint=HASH,
                                     trading_epoch_id=EPOCH)
    client = native.KisUSClient.__new__(native.KisUSClient)
    client._env = "practice"
    client._base_url = "https://broker.invalid"
    client._before_order_http = None
    client._tick_context = None
    client.stats = {}
    client._assert_not_offline = lambda *_: None
    client._apply_rate_limit = lambda *_a, **_kw: None
    client._request_budget = lambda *_a, **_kw: 10.
    sa.event.listen(e, "before_cursor_execute", count_sql)
    sa.event.listen(e, "checkout", checkout)
    timings = []
    try:
        with patch.object(repos, "verify_us_tp_claim_stage_at_http_boundary", side_effect=check), \
             patch.object(requests, "post", side_effect=post), \
             patch.object(requests, "get", side_effect=AssertionError("KIS network forbidden")), \
             patch.object(native, "record_kis_http_call", return_value=None):
            for i in range(count):
                p = ids(i)
                intent = dict(symbol=p["sym"], side="SELL", trade_date=TD,
                              client_order_key=p["key"], position_lifecycle_id=p["cycle"],
                              limit_price=104.,
                              meta=dict(profit_capture_stage="tp1", position_lifecycle_id=p["cycle"],
                                        execution_action_key=p["action"], tp_pending_deferred_to_claim=True,
                                        broker_avg_price="100", tp_threshold_fraction=".03",
                                        last_profit_capture_at=datetime.now(timezone.utc).isoformat()))
                quote = {"_quote_asof_epoch": time.time(), "_quote_source":"KIS_LIVE",
                         "_quote_quality":"FRESH", "output":{"last":104}}
                def callback():
                    order_router._assert_tp_post_quote_submit_authority(
                        intent, quote, account_env="practice",
                        context=SimpleNamespace(broker_submit_allowed=lambda: True),
                        account_authority=auth, attempt_id=p["attempt"], client_order_key=p["key"],
                        strategy_owner="US_STANDARD", symbol=p["sym"], side="SELL", qty=2,
                        max_decision_age_sec=90, practice_live_grace=True, practice_quote_evidence=True)
                    # Synthetic exact durable transition. No KIS I/O or lock
                    # spanning the native callback/transport boundary.
                    with e.begin() as c:
                        c.execute(sa.text("UPDATE us_execution_attempts SET attempt_state='SUBMITTED' "
                                          "WHERE attempt_id=:attempt AND attempt_state='CREATED'"), p)
                    auth.assert_submitted_http_authority(
                        attempt_id=p["attempt"],client_order_key=p["key"],
                        strategy_owner="US_STANDARD",symbol=p["sym"],side="SELL",qty=2)
                    assert worker.read_worker_health()["reconcile_status"] == "OK"
                    assert check(**pf(i))
                    assert order_router._tp_live_quote_threshold_proven(
                        intent,quote,now_epoch=time.time(),practice_live_grace=True)[0]
                client.set_before_order_http(callback)
                t0 = time.perf_counter()
                client._post("/uapi/overseas-stock/v1/trading/order", {}, {"ORD_QTY":"2"})
                timings.append(1000*(time.perf_counter()-t0))
                client.clear_before_order_http()
    finally:
        sa.event.remove(e, "before_cursor_execute", count_sql)
        sa.event.remove(e, "checkout", checkout)
        client.clear_before_order_http()
    return calls, sum(timings)

def stats(xs):
    s = sorted(xs)
    return dict(mean=statistics.mean(s),p50=statistics.median(s),
                p95=s[(len(s)*95+99)//100-1],max=max(s))

@pytest.mark.parametrize("holdings",[5,10,15])
def test_actual_pre_http_batch_native_pg_parity_and_performance(holdings):
    with isolated_db(holdings) as e:
        proofs={"base":baseline_verifier(), "candidate":repos.verify_us_tp_claim_stage_at_http_boundary}
        rng=random.Random(42+holdings)
        orders=[list(proofs),list(reversed(proofs))]*15
        rng.shuffle(orders)
        times={k:[] for k in proofs}
        for repeat, order in enumerate([list(proofs)]+orders):
            pair={}
            for name in order:
                healthy(e)
                pair[name]=native_route_batch(e,proofs[name],holdings)
                if repeat:
                    times[name].append(pair[name][1])
            a,b=pair["base"][0],pair["candidate"][0]
            assert a["posts"] == b["posts"] == holdings
            assert a["proof"] == b["proof"] == 2*holdings
            assert a["checkout"]-b["checkout"] == 2*holdings
            assert a["sql"]-b["sql"] == 6*holdings
        print("TP_NATIVE_PG_BATCH", {"holdings":holdings,"pairs":30,
             "base":stats(times["base"]),"candidate":stats(times["candidate"]),
             "base_counts":a,"candidate_counts":b,
             "wins":sum(x<y for x,y in zip(times["candidate"],times["base"]))})

@pytest.mark.parametrize("fault",["wrong_stage","wrong_attempt","wrong_owner","wrong_qty","already_sent",
                                 "foreign_event","ack_event","fill_event","no_events","no_submit",
                                 "unknown_replay","partial_unknown","epoch_ended","ambiguous_epoch"])
def test_no_authorization_for_uncertain_or_conflicting_proof(fault):
    with isolated_db(1) as e:
        p=ids(0)
        with e.begin() as c:
            if fault=="wrong_stage":
                c.exec_driver_sql("UPDATE us_profit_capture_lifecycle SET stage_status='DONE'")
            elif fault=="wrong_attempt":
                c.exec_driver_sql("UPDATE us_execution_claims SET active_attempt_id='other'")
            elif fault=="wrong_owner":
                c.exec_driver_sql("UPDATE us_execution_claims SET strategy_owner='TQQQ_INFINITE'")
            elif fault=="wrong_qty":
                c.exec_driver_sql("UPDATE us_profit_capture_lifecycle SET requested_qty=3")
            elif fault=="already_sent":
                c.execute(sa.text("INSERT INTO us_orders(trade_date,client_order_key,trading_epoch_id) "
                                  "VALUES (:td,:key,:epoch)"),p)
            elif fault=="foreign_event":
                c.exec_driver_sql("UPDATE us_order_events SET submit_attempt_id='other'")
            elif fault=="ack_event":
                c.exec_driver_sql("UPDATE us_order_events SET event_type='BROKER_ACK_RECEIVED'")
            elif fault=="fill_event":
                c.exec_driver_sql("UPDATE us_order_events SET cumulative_filled_qty=1")
            elif fault=="no_events":
                c.exec_driver_sql("DELETE FROM us_order_events")
            elif fault=="no_submit":
                c.exec_driver_sql("DELETE FROM us_order_events WHERE event_type='BROKER_SUBMIT_STARTED'")
            elif fault=="unknown_replay":
                c.exec_driver_sql("UPDATE us_order_events SET payload='{}' WHERE event_type='JOURNAL_REPLAY_UNRESOLVED'")
            elif fault=="partial_unknown":
                c.exec_driver_sql("UPDATE us_profit_capture_lifecycle SET cumulative_filled_qty=1,requested_qty=3")
            elif fault=="epoch_ended":
                c.exec_driver_sql("UPDATE trading_epochs SET status='ENDED'")
            elif fault=="ambiguous_epoch":
                c.exec_driver_sql("DROP INDEX one_active")
                c.execute(sa.text("INSERT INTO trading_epochs VALUES ('second','practice',:a,'ACTIVE',NOW(),NOW())"),
                          {"a":ACCOUNT})
        for proof in (baseline_verifier(),repos.verify_us_tp_claim_stage_at_http_boundary):
            try: result=proof(**pf(0))
            except RuntimeError:
                assert fault in {"epoch_ended","ambiguous_epoch"}
            else:
                assert result is False, fault

def test_epoch_changed_after_stage_and_claim_lock_is_denied():
    with isolated_db(1) as e:
        flipped=[False]
        def flip_after_claim(conn,cursor,statement,parameters,context,executemany):
            if "FROM us_execution_claims c" in statement and "FOR UPDATE OF c" in statement and not flipped[0]:
                flipped[0]=True
                with e.begin() as other:
                    other.exec_driver_sql("UPDATE trading_epochs SET status='ENDED'")
                    other.execute(sa.text("INSERT INTO trading_epochs VALUES ('next','practice',:a,'ACTIVE',NOW(),NOW())"),
                                  {"a":ACCOUNT})
        sa.event.listen(e,"after_cursor_execute",flip_after_claim)
        try:
            assert repos.verify_us_tp_claim_stage_at_http_boundary(**pf(0)) is False
        finally:
            sa.event.remove(e,"after_cursor_execute",flip_after_claim)
        assert flipped[0]


@pytest.mark.parametrize("native,side,owner,required", [
    (True,"SELL","US_STANDARD",True),
    (True,"BUY","TQQQ_INFINITE",True),
    (False,"BUY","US_STANDARD",True),
    (True,"BUY","US_STANDARD",False),
])
def test_coverage_final_gate_does_not_change_other_policy_paths(native,side,owner,required):
    def unavailable():
        raise AssertionError("unrelated policy must not read US_STANDARD BUY coverage")
    context=SimpleNamespace(require_protection_coverage=required,protection_buy_allowed=unavailable)
    order_router._assert_native_standard_buy_protection_boundary(
        native_kis=native,context=context,side=side,strategy_owner=owner)
