"""Exact production BUY router + disposable PostgreSQL + fake broker/worker.

Only the implementation flag compares the original separate transaction /
reservation SELECTs with the equivalent default-on path. The real risk,
identity, claim, reservation, callback checks and ACK DB/journal remain in
both arms. Timing uses real perf_counter and SQLAlchemy hooks; synthetic
input, not a replay of original market quotes or actual broker latency.
"""
from datetime import datetime, timezone
from pathlib import Path
import hashlib
import json
import math
import os
import statistics
import time

import pytest
from sqlalchemy import event, text

from tests.us.test_us_postgres_integration_real import (
    amgn_pg_engine, _enable_mock_practice_router_permissions,
)

pytestmark = pytest.mark.skipif(not os.getenv("PBCORE_TEST_POSTGRES_URL"),
                               reason="disposable PostgreSQL CI only")
DAY = "2026-12-29"
NOW = datetime(2026, 12, 29, 15, 5, tzinfo=timezone.utc)
EPOCH = "e3d79991-73aa-425d-971b-cbb80c7e9c10"
PORTFOLIO = "f6f8b13e-10d9-481f-8f0d-8987be0946c0"
ACCOUNT = "practice:offline-preclaim-perf"
ACCOUNT_HASH = hashlib.sha256(ACCOUNT.encode()).hexdigest()
FLAG = "US_PRACTICE_STANDARD_BUY_PRECLAIM_FASTPATH"
# Order-shaped anonymized fixture from supplied five successful BUY sizes
# and limit prices. No account credentials or raw log records.
SHAPES = [
    ("GD", "NYSE", 8, 382.69), ("APP", "NASDAQ", 6, 495.44),
    ("ZS", "NASDAQ", 10, 295.23), ("LSCC", "NASDAQ", 18, 179.25),
    ("PANW", "NASDAQ", 3, 508.43),
]


def setup_route(engine, monkeypatch):
    from trader import account_state
    from trader.db.schema import schema_for_engine
    from trader.execution_claims import DurableExecutionClaimRepo
    from trader.us import config as us_cfg
    from trader.us.db import repos
    from trader.us.db.execution_claim_schema import us_execution_claims, us_execution_attempts
    from trader.us.execution import order_router, authoritative_reconcile_worker
    _enable_mock_practice_router_permissions(monkeypatch)
    for key, value in {
        "WSL_RUN_MARKET":"US", "US_SWING_EXIT_MODE":"LEGACY_V2",
        "US_SWING_V3_DEPLOY_APPROVED":"0",
        "US_ACCOUNT_RESERVATION_MODE":"ENFORCE", "US_ATOMIC_CLAIM_OUTBOX_ENABLED":"1",
        "US_RECONCILE_WORKER_MODE":"WORKER", "US_STAGE4_EXIT_ONLY_ACTIVE":"0",
        "US_ENTRY_OPPORTUNITY_MODE":"SHADOW", "US_PORTFOLIO_GUARD_ACTIVE":"0",
        "US_PORTFOLIO_GUARD_REENTRY_GUARD_ENABLED":"0",
        # Test portfolio/cash accepts the observed share shapes. This is
        # fixture data, never a production risk limit change.
        "US_MAX_ORDER_USD":"5000", "US_MAX_DAILY_NOTIONAL_USD":"20000",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(repos, "_active_us_epoch", lambda *_a, **_kw:EPOCH)
    monkeypatch.setattr(repos, "_us_state_epoch_id", lambda *_a, **_kw:EPOCH)
    monkeypatch.setattr(account_state, "get_account_key", lambda **_kw:ACCOUNT)
    monkeypatch.setattr(order_router,"resolve_dry_run_for_us_order",lambda:False)
    monkeypatch.setattr(us_cfg,"assert_us_paper_order_allowed",lambda:None)
    claim_repo = DurableExecutionClaimRepo(engine,us_execution_claims,us_execution_attempts)
    monkeypatch.setattr(repos,"_execution_claim_repo",lambda:claim_repo)
    monkeypatch.setattr(repos,"claim_execution_action",claim_repo.acquire)
    monkeypatch.setattr(repos,"record_execution_action_observation",claim_repo.record_observation)
    monkeypatch.setattr(repos,"release_execution_action_before_submit",claim_repo.release_before_submit)
    worker={"valid":True,"calls":0}
    def read_worker(**_kwargs):
        worker["calls"]+=1
        if not worker["valid"]:
            raise RuntimeError("US_STAGE4_WRITER_STALE")
        return {"reconcile_status":"OK","replay_status":"NO_ACTIVE_CLAIMS"}
    monkeypatch.setattr(authoritative_reconcile_worker,"read_worker_health",read_worker)
    schema=schema_for_engine(engine)
    schema.trading_epochs.create(engine,checkfirst=True)
    schema.portfolio_epochs.create(engine,checkfirst=True)
    with engine.begin() as conn:
        conn.exec_driver_sql(Path("migrations/0056_us_execution_authority_reservations.sql").read_text())
    return order_router, repos, worker


def reset(engine, monkeypatch, router, worker, journal_path):
    # Only the explicitly disposable DB created by amgn_pg_engine is touched.
    assert engine.url.host in {"localhost","127.0.0.1"}
    assert engine.url.database=="us_ci_amgn_original_buy_proof"
    with engine.begin() as conn:
        conn.execute(text("""
          TRUNCATE us_orders, us_fills, us_order_intents, us_order_events,
            us_profit_capture_lifecycle, us_positions, us_execution_attempts,
            us_execution_claims,us_execution_account_reservations,
            us_execution_authority_leases,portfolio_epochs,trading_epochs
          RESTART IDENTITY CASCADE
        """))
        conn.execute(text("""
          INSERT INTO trading_epochs(trading_epoch_id,env,account_id,status,reason)
          VALUES (:epoch,'practice',:account,'ACTIVE','CI_PRECLAIM')
        """),{"epoch":EPOCH,"account":ACCOUNT})
        conn.execute(text("""
          INSERT INTO portfolio_epochs(portfolio_epoch_id,trading_epoch_id,env,account_id,
            sid,mode,strategy,status,reason)
          VALUES (:portfolio,:epoch,'practice',:account,0,0,'US_STANDARD','ACTIVE','CI_PRECLAIM')
        """),{"portfolio":PORTFOLIO,"epoch":EPOCH,"account":ACCOUNT})
    monkeypatch.setenv("US_ORDER_JOURNAL_DIR",str(journal_path))
    for k in ("_SENT_ORDER_KEYS","_BLOCKED_INTENT_KEYS","_CASH_EXHAUSTED_TICKS","_CASH_UNAVAILABLE_TICKS"):
        monkeypatch.setattr(router,k,set())
    worker.update(valid=True,calls=0)


def intent_for(shape, suffix=""):
    symbol,exchange,qty,price=shape
    cycle=hashlib.sha256("|".join((ACCOUNT_HASH,EPOCH,PORTFOLIO,
        "US_STANDARD",symbol,DAY,"NEW_POSITION_BUY")).encode()).hexdigest()[:32]
    meta={"strategy_owner":"US_STANDARD","position_action":"NEW_POSITION_BUY",
        "broker_account_hash":ACCOUNT_HASH,"trading_epoch_id":EPOCH,
        "portfolio_epoch_id":PORTFOLIO,"position_cycle_id":cycle,
        "position_lifecycle_id":cycle,"entry_style_selected":"ENTRY_PULLBACK",
        "theme_cluster":"OTHER","classification_source":"CI_FINAL30_OFFLINE",
        "position_state":"NEW"}
    return {"trade_date":DAY,"client_order_key":f"ci-preclaim-{symbol}{suffix}",
        "symbol":symbol,"exchange":exchange,"side":"BUY","qty":qty,"limit_price":price,
        "notional_usd":qty*price,"strategy_owner":"US_STANDARD","sleeve_id":"US_STANDARD",
        "strategy":"us_pb1","strategy_name":"us_pb1","strategy_version":"offline-preclaim-v1",
        "entry_style_selected":"ENTRY_PULLBACK","position_action":"NEW_POSITION_BUY",
        "entry_reason":"ENTRY_PULLBACK","book":"SWING_BOOK","horizon":"SWING_CARRY",
        "theme_cluster":"OTHER","classification_source":"CI_FINAL30_OFFLINE",
        "position_state":"NEW","position_lifecycle_id":cycle,"position_cycle_id":cycle,
        "portfolio_epoch_id":PORTFOLIO,"trading_epoch_id":EPOCH,
        "broker_account_hash":ACCOUNT_HASH,"meta":meta}


class FakeBroker:
    """No HTTP. Invoke the actual router's callback at the fake I/O seam."""
    def __init__(self, worker, counts=None):
        self.worker=worker
        self.counts=counts
        self.callback=None
        self.posts=[]
        self.mode="ack"
        self.boundary=None

    def get_orderable_cash(self, **_kwargs):
        return 100000.0

    def get_us_balance(self, *, force_refresh=False):
        assert force_refresh is True
        return {"rt_cd":"0","output1":[],"output2":{},
                "balance_complete":True,"balance_authoritative":True}

    def set_before_order_http(self, callback):
        self.callback=callback

    def clear_before_order_http(self):
        self.callback=None

    def place_us_buy_order(self, sym, exchange, qty, price):
        assert callable(self.callback)
        if self.mode=="pre_io":
            self.worker["valid"]=False
        self.callback()
        self.boundary=dict(self.counts or {})
        self.boundary["wall"]=time.perf_counter()
        self.posts.append((sym,exchange,qty,price))
        if self.mode=="post_io":
            raise TimeoutError("fake accepted order; response lost")
        return {"ok":True,"order_no":f"CI-PRECLAIM-{len(self.posts)}"}


def route(router, broker, shape, *, caplog, suffix="", timing=False,
          protection_required=False, protection_reader=None):
    from trader.us.execution.tick_context import TickExecutionContext
    from trader.us.execution.submit_latency_trace import observe_stamp, remember_buy_ready
    intent=intent_for(shape,suffix)
    context=TickExecutionContext(DAY,"am","ci-preclaim-run",1,
        f"tick-{shape[0]}{suffix}",deadline=time.monotonic()+90)
    if protection_required:
        context.require_protection_coverage = True
        if protection_reader is not None:
            context.protection_buy_allowed = protection_reader
    stamp=observe_stamp()
    diagnostics={}
    remember_buy_ready(diagnostics,intent=intent,candidate_ready=stamp,
        evidence_created=stamp,accepted_ready=stamp,
        evaluation_reference_at=NOW.isoformat())
    context._buy_ready_by_order_key=diagnostics["_process_local_buy_ready_by_key"]
    caplog.clear()
    before=time.perf_counter()
    result=router.route_order(intent,kis_client=broker,context=context,
        allowed_symbols={s[0] for s in SHAPES},current_position_symbols=set(),
        total_portfolio_usd=200000,available_cash_usd=100000,now=NOW)
    elapsed=time.perf_counter()-before
    if not timing:
        return result
    lines=[r.getMessage() for r in caplog.records if
        "outcome=ACK_JOURNAL_SAVED evidence=" in r.getMessage()]
    assert result["status"]=="ACK",result
    assert len(lines)==1
    payload=json.loads(lines[0].split(" evidence=",1)[1])
    marks=payload["elapsed_ms"]
    assert payload["boundary_source"]=="NATIVE_KIS_PRE_HTTP_CALLBACK"
    return result,{"route_s":elapsed,
        "ready_to_boundary_s":marks["strategy_decision_ready_to_broker_boundary_ms"]/1000,
        "risk_to_claim_s":marks["risk_gate_passed_to_claim_prepared_ms"]/1000,
        "submit_to_boundary_s":marks["submit_ready_to_broker_boundary_ms"]/1000,
        "route_to_boundary_s":broker.boundary["wall"]-before,
        "sql_before_boundary":broker.boundary["sql"],
        "checkouts_before_boundary":broker.boundary["checkout"],
        "worker_reads_before_boundary":broker.worker["calls"]}


def stats(values):
    values=sorted(values)
    return {"n":len(values),"mean":round(statistics.mean(values),6),
        "p50":round(statistics.median(values),6),
        "p95":round(values[math.ceil(.95*len(values))-1],6),"max":round(values[-1],6)}


def test_actual_buy_route_faults_keep_native_authority_and_unknown_fenced(
    amgn_pg_engine,monkeypatch,tmp_path,caplog,
):
    engine=amgn_pg_engine
    router,repos,worker=setup_route(engine,monkeypatch)
    monkeypatch.setattr(router,"NativeKisUSClient",FakeBroker)
    caplog.set_level("INFO",logger="trader.us.execution.submit_latency_trace")
    for enabled in ("0","1"):
        monkeypatch.setenv(FLAG,enabled)
        for fault in ("pre_io","post_io","ack_db"):
            reset(engine,monkeypatch,router,worker,tmp_path/f"{enabled}-{fault}")
            broker=FakeBroker(worker)
            broker.mode=fault
            if fault=="ack_db":
                with monkeypatch.context() as context:
                    def fail_ack(*_args,**_kwargs):
                        raise RuntimeError("synthetic_ack_db_failure")
                    context.setattr(repos,"save_order_ack",fail_ack)
                    result=route(router,broker,SHAPES[0],caplog=caplog)
            else:
                result=route(router,broker,SHAPES[0],caplog=caplog)
            expected={"pre_io":"BROKER_SUBMIT_PRE_IO_FAILED",
                "post_io":"BROKER_SUBMIT_RESULT_UNKNOWN","ack_db":"ACK_DB_FAILED"}[fault]
            assert result["status"]==expected,result
            assert len(broker.posts)==(0 if fault=="pre_io" else 1)
            if fault=="pre_io":
                assert result["broker_submit"] is False
                with engine.connect() as conn:
                    assert conn.execute(text("""SELECT COUNT(*) FROM us_order_events
                       WHERE event_type='BROKER_SUBMIT_ABORTED_PRE_IO'""")).scalar_one()==1
            else:
                assert result["retry_order"] is False and result["requires_reconcile"] is True
                broker.mode="ack";worker["valid"]=True
                again=route(router,broker,SHAPES[0],caplog=caplog,suffix="-duplicate")
                assert again["status"]!="ACK",again
                assert len(broker.posts)==1
                with engine.connect() as conn:
                    assert conn.execute(text("""SELECT COUNT(*) FROM
                       us_execution_account_reservations
                       WHERE state IN ('RESERVED','UNCERTAIN')""")).scalar_one()==1


@pytest.mark.skipif(os.getenv("US_PRECLAIM_PERF_BENCHMARK")!="1",
                    reason="real same-host benchmark runs in dedicated CI")
def test_actual_buy_route_repeated_same_host_timing(
    amgn_pg_engine,monkeypatch,tmp_path,caplog,
):
    engine=amgn_pg_engine
    router,repos,worker=setup_route(engine,monkeypatch)
    monkeypatch.setattr(router,"NativeKisUSClient",FakeBroker)
    caplog.set_level("INFO",logger="trader.us.execution.submit_latency_trace")
    counts={"sql":0,"checkout":0}
    delay={"sql":0.0,"checkout":0.0}
    def before_sql(*_args):
        counts["sql"]+=1
        if delay["sql"]:
            time.sleep(delay["sql"])
    def checkout(*_args):
        counts["checkout"]+=1
        if delay["checkout"]:
            time.sleep(delay["checkout"])
    event.listen(engine,"before_cursor_execute",before_sql)
    event.listen(engine.pool,"checkout",checkout)
    try:
        for model,sql_delay,checkout_delay in (
            ("localhost",0.0,0.0),("injected_wait",.020,.020),
        ):
            delay.update(sql=sql_delay,checkout=checkout_delay)
            arms={"0":[],"1":[]}
            # One warm-up per arm, then three paired repetitions with
            # reversed arm ordering to mitigate host/cache drift.
            for repeat in range(4):
                for enabled in (("0","1") if repeat%2==0 else ("1","0")):
                    monkeypatch.setenv(FLAG,enabled)
                    reset(engine,monkeypatch,router,worker,tmp_path/f"{model}-{repeat}-{enabled}")
                    broker=FakeBroker(worker,counts)
                    for shape in SHAPES:
                        counts.update(sql=0,checkout=0)
                        worker["calls"]=0
                        result,sample=route(router,broker,shape,caplog=caplog,timing=True)
                        assert result["intent"]["qty"]==shape[2]
                        if repeat>0:
                            arms[enabled].append(sample)
                    assert broker.posts==SHAPES
                    with engine.connect() as conn:
                        assert conn.execute(text("SELECT count(*) FROM us_orders WHERE side='BUY' AND status='ACK'")).scalar_one()==5
                        assert conn.execute(text("SELECT count(*) FROM us_execution_account_reservations WHERE state='RESERVED'")).scalar_one()==5
                        assert conn.execute(text("SELECT count(*) FROM us_order_events WHERE event_type='BROKER_CLAIM_PREPARED'")).scalar_one()==5
            keys=tuple(arms["0"][0])
            summary={("baseline" if arm=="0" else "candidate"):
                {k:stats([r[k] for r in rows]) for k in keys}
                for arm,rows in arms.items()}
            assert len(arms["0"])==len(arms["1"])==15
            # Check actual native route, not a standalone SQL query count:
            # each accepted BUY retains all four worker health callbacks.
            assert all(s["worker_reads_before_boundary"]==4 for rows in arms.values() for s in rows)
            assert sum(r["sql_before_boundary"] for r in arms["0"])-sum(r["sql_before_boundary"] for r in arms["1"])==15
            assert sum(r["checkouts_before_boundary"] for r in arms["0"])-sum(r["checkouts_before_boundary"] for r in arms["1"])==15
            print("US_BUY_PRECLAIM_BENCHMARK "+json.dumps({
                "model":model,"sql_delay_s":sql_delay,"checkout_delay_s":checkout_delay,
                "failure_count":0,"repeats":3,"orders_per_repeat":5,
                "synthetic_candidate_ready_at_route_call":True,
                "synthetic_worker_health":True,"fake_broker":True,"results":summary,
            },sort_keys=True),flush=True)
    finally:
        event.remove(engine,"before_cursor_execute",before_sql)
        event.remove(engine.pool,"checkout",checkout)


@pytest.mark.parametrize("fault",["valid","required_missing","required_false","required_error","late_expiry"])
def test_scheduled_standard_buy_requires_current_protection_at_real_router_boundary(
    amgn_pg_engine, monkeypatch, tmp_path, caplog, fault,
):
    engine = amgn_pg_engine
    router, repos, worker = setup_route(engine, monkeypatch)
    caplog.set_level("INFO", logger="trader.us.execution.submit_latency_trace")
    coverage = {"valid": fault != "required_false", "calls": 0}
    def protection():
        coverage["calls"] += 1
        if fault == "required_error":
            raise RuntimeError("fixture missing current coverage source")
        return coverage["valid"]
    class CoverageBroker(FakeBroker):
        def place_us_buy_order(self, sym, exchange, qty, price):
            # This is precisely the native callback after the simulated
            # authorization/rate wait, not an early entry decision.
            if fault == "late_expiry":
                coverage["valid"] = False
            return super().place_us_buy_order(sym, exchange, qty, price)
    monkeypatch.setattr(router, "NativeKisUSClient", CoverageBroker)
    reset(engine, monkeypatch, router, worker, tmp_path/fault)
    broker=CoverageBroker(worker)
    result=route(router, broker, SHAPES[0], caplog=caplog,
                 protection_required=True,
                 protection_reader=None if fault=="required_missing" else protection)
    if fault=="valid":
        assert result["status"]=="ACK",result
        assert broker.posts==[SHAPES[0]]
        assert coverage["calls"]==1
    else:
        assert result["status"]=="BROKER_SUBMIT_PRE_IO_FAILED",result
        assert result.get("broker_submit") is False and not broker.posts
        assert "US_PROTECTION_COVERAGE_FENCED_BEFORE_HTTP" in result.get("execution_integrity_error","")
        with engine.connect() as conn:
            assert conn.execute(text("""
              SELECT COUNT(*) FROM us_order_events
              WHERE event_type='BROKER_SUBMIT_ABORTED_PRE_IO'
            """)).scalar_one()==1
            assert conn.execute(text("SELECT COUNT(*) FROM us_orders")).scalar_one()==0
        assert coverage["calls"]==(0 if fault=="required_missing" else 1)
