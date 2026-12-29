"""Practice reservation discovery: verified PostgreSQL, no KIS HTTP."""
from datetime import date
import hashlib
import math
import os
from pathlib import Path
import statistics
import time

import pytest
from sqlalchemy import event, text

from tests.us.test_us_postgres_integration_real import (
    amgn_pg_engine,
    test_account_reservation_only_terminalizes_after_exact_tqqq_broker_proof as exercise_cancel,
    test_fenced_reservation_worker_releases_only_proven_pre_http_aborts as exercise_abandon,
)

FLAG = "US_STAGE4_RESERVATION_SNAPSHOT_FASTPATH"
DAY = "2026-12-29"
ACCOUNT = hashlib.sha256(b"offline-stage4-reservation-snapshot").hexdigest()
EPOCH = "stage4-current"
pytestmark = pytest.mark.skipif(not os.getenv("PBCORE_TEST_POSTGRES_URL"),
                               reason="disposable PostgreSQL only")


@pytest.mark.parametrize("enabled", ["0", "1"])
def test_both_readers_preserve_original_broker_terminal_proof(amgn_pg_engine, monkeypatch, enabled):
    # Existing exact native cumulative cancel replay, real durable claims,
    # original broker order identity, and idempotent terminalization.
    monkeypatch.setenv(FLAG, enabled)
    exercise_cancel(amgn_pg_engine, monkeypatch)


@pytest.mark.parametrize("enabled", ["0", "1"])
def test_both_readers_preserve_pre_io_abort_and_previous_epoch(amgn_pg_engine, monkeypatch, enabled):
    monkeypatch.setenv(FLAG, enabled)
    exercise_abandon(amgn_pg_engine, monkeypatch)


def setup(engine, monkeypatch):
    from trader.us.db import repos
    assert engine.url.host in {"localhost", "127.0.0.1"}
    assert engine.url.database == "us_ci_amgn_original_buy_proof"
    with engine.begin() as conn:
        conn.exec_driver_sql(Path("migrations/0056_us_execution_authority_reservations.sql").read_text())
    scope = {"env":"practice", "account_id": ACCOUNT,
             "market":"US", "trading_epoch_id": EPOCH}
    monkeypatch.setenv("US_ACCOUNT_RESERVATION_MODE", "ENFORCE")
    monkeypatch.setattr(repos, "_us_execution_claim_scope", lambda: scope)
    return scope


def create_reserved(engine, *, epoch, index, state, authoritative=False,
                    account=ACCOUNT):
    from trader.execution_claims import DurableExecutionClaimRepo
    from trader.execution_state import SemanticActionIdentity
    from trader.us.db.execution_claim_schema import us_execution_claims, us_execution_attempts
    from trader.us.execution.account_authority import AccountExecutionAuthority
    auth=AccountExecutionAuthority(engine, env="practice",
        account_fingerprint=account, trading_epoch_id=epoch)
    ledger=DurableExecutionClaimRepo(engine, us_execution_claims, us_execution_attempts)
    aid=f"snapshot-{index}"
    owner="US_STANDARD"
    identity=SemanticActionIdentity(env="practice",account_id=account,
        market="US",trading_epoch_id=epoch,strategy_owner=owner,
        lifecycle_id=aid,action="BUY",trade_date=date(2026,12,29))
    lease=auth.acquire_lease(holder_id="synthetic-router")
    with engine.begin() as conn:
        assert ledger.acquire(identity,attempt_id=aid,requested_qty=2,
            client_order_key=aid,_conn=conn).acquired
        auth.reserve(lease=lease,action_key=aid,strategy_owner=owner,
            symbol=f"CI{index}",side="BUY",qty=2,price_usd="100",
            broker_cash_usd="100000",_conn=conn)
    if state == "ABANDONED_PRE_SUBMIT":
        ledger.release_before_submit(identity,attempt_id=aid)
    else:
        # Fake native outcome, exact durable ledger code: ACK is not fill,
        # and partial filled still owns the attempt. Neither releases cash.
        ledger.record_observation(identity,attempt_id=aid,state=state,
           cumulative_filled_qty=1 if state=="PARTIALLY_FILLED" else None,
           authoritative=authoritative)
    auth.release_lease(lease=lease)
    return aid


def snapshot_states(engine):
    with engine.connect() as conn:
        return dict(conn.execute(text(
            "SELECT action_key,state FROM us_execution_account_reservations"
        )).all())


def test_fresh_snapshot_holds_ack_partial_unknown_and_observes_new_abort(amgn_pg_engine, monkeypatch):
    from trader.us.execution.reservation_reconcile_worker import reconcile_proven_reservations_once, _read_candidate_snapshot
    engine=amgn_pg_engine
    scope=setup(engine,monkeypatch)
    ack=create_reserved(engine,epoch=EPOCH,index="ack",state="ACKED")
    partial=create_reserved(engine,epoch="previous-epoch",index="partial",
                            state="PARTIALLY_FILLED",authoritative=True)
    unknown=create_reserved(engine,epoch="previous-epoch",index="unknown",state="UNRESOLVED")
    early=create_reserved(engine,epoch="previous-epoch",index="abort",state="ABANDONED_PRE_SUBMIT")
    foreign=create_reserved(engine,epoch="previous-epoch",index="foreign",
                           state="ABANDONED_PRE_SUBMIT",account=hashlib.sha256(b"foreign-account").hexdigest())
    n, rows=_read_candidate_snapshot(engine,scope,DAY,50)
    assert n==2 and set(rows)=={EPOCH,"previous-epoch"}
    assert [r["attempt_id"] for r in rows["previous-epoch"]]==[early]
    first=reconcile_proven_reservations_once(env="practice",trade_date=DAY)
    assert first["released"]==1 and first["attempted"]==1
    assert snapshot_states(engine)=={ack:"RESERVED",partial:"RESERVED",unknown:"RESERVED",
                                      early:"RELEASED",foreign:"RESERVED"}
    later=create_reserved(engine,epoch=EPOCH,index="late",state="ABANDONED_PRE_SUBMIT")
    second=reconcile_proven_reservations_once(env="practice",trade_date=DAY)
    assert second["released"]==1 and snapshot_states(engine)[later]=="RELEASED"
    # Restart/no-op: no memo is required; exact same durable evidence is safe.
    assert reconcile_proven_reservations_once(env="practice",trade_date=DAY)["attempted"]==0


def test_nine_epoch_cap_remains_fail_closed(amgn_pg_engine, monkeypatch):
    from trader.us.execution.reservation_reconcile_worker import reconcile_proven_reservations_once
    engine=amgn_pg_engine
    setup(engine,monkeypatch)
    for i in range(9):
        create_reserved(engine,epoch=f"epoch-{i}",index=i,state="ABANDONED_PRE_SUBMIT")
    before=snapshot_states(engine)
    for enabled in ("0","1"):
        monkeypatch.setenv(FLAG,enabled)
        r=reconcile_proven_reservations_once(env="practice",trade_date=DAY)
        assert r["unresolved"]==1 and r["incomplete_epoch_scan"] is True
        assert r["attempted"]==0 and snapshot_states(engine)==before


def stats(a):
    a=sorted(a)
    return dict(n=len(a),mean=round(statistics.mean(a),6),
        p50=round(statistics.median(a),6),p95=round(a[math.ceil(.95*len(a))-1],6),
        max=round(a[-1],6))


@pytest.mark.skipif(os.getenv("US_STAGE4_RESERVATION_BENCHMARK")!="1",
                    reason="same-host timing only in dedicated PostgreSQL CI")
def test_same_host_real_worker_timing(amgn_pg_engine, monkeypatch):
    import json
    from trader.us.execution.reservation_reconcile_worker import reconcile_proven_reservations_once
    engine=amgn_pg_engine
    setup(engine,monkeypatch)
    # Typical no-terminal candidate sweep, with one durable native-ACK-shaped
    # hold and a previous epoch partial. Neither may be released.
    create_reserved(engine,epoch=EPOCH,index="ack",state="ACKED")
    create_reserved(engine,epoch="previous-epoch",index="partial",state="PARTIALLY_FILLED",authoritative=True)
    before=snapshot_states(engine)
    counts={"sql":0,"checkout":0}
    delay={"seconds":0.0}
    def before_sql(*_):
        counts["sql"]+=1
        if delay["seconds"]:time.sleep(delay["seconds"])
    def checkout(*_):
        counts["checkout"]+=1
        if delay["seconds"]:time.sleep(delay["seconds"])
    event.listen(engine,"before_cursor_execute",before_sql)
    event.listen(engine.pool,"checkout",checkout)
    try:
        for model,t in (("localhost",0.0),("injected_wait",0.02)):
            delay["seconds"]=t
            arms={"0":[],"1":[]}
            reference=None
            for i in range(6):
                for enabled in (("0","1") if i%2==0 else ("1","0")):
                    monkeypatch.setenv(FLAG,enabled)
                    counts.update(sql=0,checkout=0)
                    start=time.perf_counter()
                    r=reconcile_proven_reservations_once(env="practice",trade_date=DAY)
                    elapsed=time.perf_counter()-start
                    if reference is None:reference=r
                    assert r==reference and r["epoch_count"]==2 and r["attempted"]==0
                    if i:arms[enabled].append({"elapsed_s":elapsed,**counts})
            assert all(x["sql"]==5 and x["checkout"]==3 for x in arms["0"])
            assert all(x["sql"]==1 and x["checkout"]==1 for x in arms["1"])
            print("US_STAGE4_RESERVATION_BENCHMARK "+json.dumps({
                "model":model,"injected_each_sql_checkout_s":t,"failures":0,
                "baseline":{k:stats([r[k] for r in arms["0"]]) for k in arms["0"][0]},
                "candidate":{k:stats([r[k] for r in arms["1"]]) for k in arms["1"][0]},
            },sort_keys=True),flush=True)
        assert snapshot_states(engine)==before
    finally:
        event.remove(engine,"before_cursor_execute",before_sql)
        event.remove(engine.pool,"checkout",checkout)
