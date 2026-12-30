"""Real disposable PostgreSQL journal tests: single writer, immutable scope, restart."""

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from types import SimpleNamespace
from uuid import uuid4

import pytest
import sqlalchemy as sa

import trader.kr.historical_recovery_journal as journal
from trader.db.schema import schema_for_engine


@pytest.fixture
def pg_lane(monkeypatch):
    url = os.getenv("PBCORE_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("Disposable PostgreSQL URL not available")
    engine = sa.create_engine(url, future=True)
    schema_for_engine(engine).metadata.create_all(engine)
    account = "practice:test:" + uuid4().hex
    scope = SimpleNamespace(env="practice", account_key=account, trading_epoch_id="epoch-" + uuid4().hex)
    monkeypatch.setattr(journal, "resolve_kr_recovery_scope", lambda **_: scope)
    # Prove the journal stays enabled even without an explicit environment flag.
    monkeypatch.delenv("KR_HISTORICAL_RECOVERY_ONCE_ENABLED", raising=False)
    monkeypatch.setenv("KIS_ENV", "practice")
    yield engine, scope
    engine.dispose()


def _select(engine, *, day=date(2026, 11, 6)):
    return journal.choose_historical_lane(
        engine=engine, kis=object(), env="practice",
        strategy="pb1_pullback_close", trading_date=day,
    )


def _success():
    return dict(
        ok=True, historical_recovery_executed=True,
        historical_repair_fastpath=False,
        unresolved_broker_activity=False,
        holdings_error=None, guard_reason=None,
        frozen_contract_invariant_violations=0,
        current_only_fresh_broker_proven=True,
        execution_claim_health={
            "available": True, "unresolved_execution_actions": 0,
            "unresolved_source_date_current": 0,
            "unresolved_source_date_prior": 0,
            "unresolved_source_date_other_or_unknown": 0,
        },
    )


def test_single_owner_then_durable_complete_after_restart(pg_lane):
    engine, scope = pg_lane
    first = _select(engine)
    assert first.mode == "FULL" and first.fencing_token
    assert _select(engine).mode == "CURRENT_ONLY"
    assert journal.record_historical_result(engine=engine, lane=first, result=_success())
    assert _select(engine).mode == "CURRENT_ONLY"
    # An old nonce is fenced even after the exact broker evidence is recorded.
    assert not journal.record_historical_result(engine=engine, lane=first, result=_success())
    scope.trading_epoch_id = "changed"  # New generation must bootstrap again.
    assert _select(engine).mode == "FULL"


def test_unverified_full_result_requires_fresh_current_buy_proof(pg_lane):
    engine, _ = pg_lane
    first = _select(engine)
    assert first.mode == "FULL"
    assert not journal.record_historical_result(
        engine=engine, lane=first, result={"ok": True, "historical_repair_fastpath": False},
    )
    assert _select(engine).mode == "CURRENT_ONLY"


def test_concurrent_journal_claims_only_one_full_recovery(pg_lane):
    engine, _ = pg_lane
    with ThreadPoolExecutor(max_workers=5) as pool:
        modes = list(pool.map(lambda _: _select(engine).mode, range(5)))
    assert modes.count("FULL") == 1
    assert modes.count("CURRENT_ONLY") == 4


def test_independent_am_and_close_only_one_each(pg_lane):
    engine, _ = pg_lane
    am = _select(engine)
    assert am.mode == "FULL"
    close = journal.choose_historical_lane(
        engine=engine, kis=object(), env="practice",
        strategy="pb1_pullback_close", trading_date=date(2026, 11, 6),
        lane_name="CLOSE",
    )
    assert close.mode == "FULL"
    assert am.job_key != close.job_key
    assert journal.record_historical_result(engine=engine, lane=am, result=_success())
    assert journal.record_historical_result(engine=engine, lane=close, result=_success())
    assert _select(engine).mode == "CURRENT_ONLY"
    assert journal.choose_historical_lane(
        engine=engine, kis=object(), env="practice",
        strategy="pb1_pullback_close", trading_date=date(2026, 11, 6),
        lane_name="CLOSE",
    ).mode == "CURRENT_ONLY"


def test_close_failed_does_not_mark_completed(pg_lane):
    engine, _ = pg_lane
    close = journal.choose_historical_lane(
        engine=engine, kis=object(), env="practice",
        strategy="pb1_pullback_close", trading_date=date(2026, 11, 6),
        lane_name="CLOSE",
    )
    assert close.mode == "FULL"
    assert not journal.record_historical_result(
        engine=engine, lane=close,
        result={"ok": True, "historical_repair_fastpath": False},
    )
    assert journal.choose_historical_lane(
        engine=engine, kis=object(), env="practice",
        strategy="pb1_pullback_close", trading_date=date(2026, 11, 6),
        lane_name="CLOSE",
    ).mode == "CURRENT_ONLY"


def test_durably_journaled_prior_debt_does_not_prove_historical_complete(pg_lane):
    from trader.kr.historical_recovery_journal import current_tick_reconcile_proves_buy_safe
    engine, _ = pg_lane
    lane = _select(engine)
    assert lane.mode == "FULL"
    proof = _success()
    proof["execution_claim_health"] = {
        **proof["execution_claim_health"],
        "unresolved_execution_actions": 1,
        "unresolved_source_date_prior": 1,
    }
    assert not journal.record_historical_result(
        engine=engine, lane=lane, result=proof
    )
    assert proof["historical_debt_only_recorded"] is True
    assert _select(engine).mode == "CURRENT_ONLY"
    assert current_tick_reconcile_proves_buy_safe(
        lane=lane, result=proof, durable_record_ok=False,
    )


def test_undated_claim_does_not_license_buy_after_failed_historical_recovery(pg_lane):
    from trader.kr.historical_recovery_journal import current_tick_reconcile_proves_buy_safe
    engine, _ = pg_lane
    lane = _select(engine)
    proof = _success()
    proof["execution_claim_health"] = {
        **proof["execution_claim_health"],
        "unresolved_execution_actions": 1,
        "unresolved_source_date_other_or_unknown": 1,
    }
    assert not journal.record_historical_result(engine=engine, lane=lane, result=proof)
    assert not proof.get("historical_debt_only_recorded")
    assert not current_tick_reconcile_proves_buy_safe(
        lane=lane, result=proof, durable_record_ok=False,
    )


def test_same_input_82_current_only_claims_skip_conflict_insert(pg_lane, monkeypatch, capsys):
    from statistics import median
    from time import perf_counter
    engine, _ = pg_lane
    first = _select(engine)
    assert journal.record_historical_result(engine=engine, lane=first, result=_success())
    table = schema_for_engine(engine).job_checkpoints
    def checkpoint():
        with engine.connect() as conn:
            return tuple(conn.execute(sa.select(table.c.payload, table.c.updated_ts).where(table.c.job_key == first.job_key)).one())
    original = checkpoint()
    counts = {}
    times = {}
    for flag in ("0", "1"):
        monkeypatch.setenv("KR_HIST_RECOVERY_LOCK_FIRST_ENABLED", flag)
        statements = []
        elapsed = []
        def observe(conn, cursor, statement, *args):
            if "job_checkpoints" in statement.lower():
                statements.append(statement.strip().split()[0].upper())
        sa.event.listen(engine, "before_cursor_execute", observe)
        try:
            for _ in range(82):
                start = perf_counter()
                lane = _select(engine)
                elapsed.append((perf_counter() - start) * 1000)
                assert lane.mode == "CURRENT_ONLY" and lane.job_key == first.job_key
                assert lane.reason == "FULL_RECOVERY_DURABLY_PROVEN"
                assert lane.fencing_token is None
        finally:
            sa.event.remove(engine, "before_cursor_execute", observe)
        counts[flag] = (statements.count("INSERT"), statements.count("SELECT"), statements.count("UPDATE"))
        times[flag] = (round(sum(elapsed)/len(elapsed),3), round(median(elapsed),3), round(sorted(elapsed)[77],3),round(max(elapsed),3))
        assert checkpoint() == original
    assert counts["0"] == (82, 82, 0)
    assert counts["1"] == (0, 82, 0)
    with capsys.disabled():
        print("KR_HIST_RECOVERY_82_CLAIMS scoped_sql_insert_select_update=", counts, "mean_p50_p95_max_ms=", times)

def test_close_reason_partition_exact_token_and_mixed_debt(pg_lane):
    engine, _ = pg_lane
    day = date(2026,12,30)
    close = journal.choose_historical_lane(engine=engine,kis=object(),env="practice",
        strategy="pb1_pullback_close",trading_date=day,lane_name="CLOSE")
    other = _select(engine,day=day)
    table = schema_for_engine(engine).job_checkpoints
    def snapshot(lane):
        with engine.connect() as conn:
            return tuple(conn.execute(sa.select(table.c.payload,table.c.updated_ts)
                .where(table.c.job_key==lane.job_key)).one())
    original_other=snapshot(other)
    first=snapshot(close)
    result=_success()
    result["execution_claim_health"].update(unresolved_execution_actions=4,
        unresolved_source_date_current=1,unresolved_source_date_prior=3,execution_claim_conflicts=6)
    result["broker_activity_evidence"]=dict(open_orders_state="COMPLETE",unresolved_ack_count=1,
        unproven_owner_count=1,ownership_conflict_count=0)
    assert not journal.record_historical_result(engine=engine,
        lane=journal.RecoveryLane("FULL",close.job_key,"wrong"),result=result)
    assert snapshot(close)==first
    assert not journal.record_historical_result(engine=engine,lane=close,result=result)
    final=snapshot(close)
    assert final[0]["status"]=="UNRESOLVED"
    assert final[0]["recovery_reason_partition"]["unresolved_claims"]==dict(total=4,current=1,prior=3,other_or_unknown=0)
    assert final[0]["recovery_reason_partition"]["token_guard"]=="MATCHED"
    assert not result["historical_debt_only_recorded"]
    assert not journal.record_historical_result(engine=engine,lane=close,result=_success())
    assert snapshot(close)==final
    assert snapshot(other)==original_other
