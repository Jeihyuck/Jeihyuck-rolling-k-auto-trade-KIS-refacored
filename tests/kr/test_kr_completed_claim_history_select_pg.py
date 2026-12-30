"""PostgreSQL exact completed KR-SELL history replay, fake broker only."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import date
import json
import os
from statistics import mean, median
from math import ceil
from time import perf_counter, sleep
from uuid import uuid4

import pytest
import sqlalchemy as sa

from trader.execution_claims import DurableExecutionClaimRepo, build_execution_claim_tables
from trader.execution_state import SemanticActionIdentity
from tests.kr.execution_claim_fixtures import create_schema_with_active_test_epoch
from tests.kr import test_kr_v4_native_reconcile_perf_regression as native

FLAG = "KR_RECONCILE_COMPLETED_CLAIM_HISTORY_SELECT"


@contextmanager
def _database():
    raw = os.getenv("PBCORE_TEST_POSTGRES_URL")
    if not raw:
        pytest.skip("disposable PostgreSQL not configured")
    url = sa.engine.make_url(raw)
    assert url.get_backend_name() == "postgresql"
    # Never create/drop a remote or operating database.
    assert url.host in {"localhost", "127.0.0.1", "::1"}
    assert url.database == "kr_claim_ci" or (
        os.getenv("GITHUB_ACTIONS") == "true" and url.database == "kr_ci"
    )
    admin = sa.create_engine(url, isolation_level="AUTOCOMMIT")
    name = "kr_claim_replay_" + uuid4().hex
    with admin.connect() as conn:
        conn.exec_driver_sql('CREATE DATABASE "' + name + '"')
    engine = sa.create_engine(url.set(database=name), future=True)
    try:
        yield engine
    finally:
        engine.dispose()
        with admin.connect() as conn:
            conn.exec_driver_sql('DROP DATABASE "' + name + '"')
        admin.dispose()


def _measure(samples):
    ordered = sorted(samples)
    return dict(n=len(ordered), mean=mean(ordered), p50=median(ordered),
                p95=ordered[ceil(.95 * len(ordered)) - 1], max=ordered[-1])


@pytest.mark.parametrize("controlled_sql_delay_ms", [0, 5])
def test_native_full_reconcile_equal_economics_and_roundtrips(monkeypatch, controlled_sql_delay_ms):
    # Same four native orders as existing actual reconcile_today regression.
    # Independent DB per arm prevents old fixtures modifying later runs.
    monkeypatch.setenv("KR_RECONCILE_COMPLETED_CLAIM_NOOP", "1")
    native_reconcile = native.reconcile_today
    outputs = {"0": [], "1": []}
    # Five paired repeated fixtures, alternate order on the same job host.
    for trial in range(5):
        pair = {}
        for flag in (("0", "1") if trial % 2 == 0 else ("1", "0")):
            monkeypatch.setenv(FLAG, flag)
            with _database() as engine:
                create_schema_with_active_test_epoch(engine)
                monkeypatch.setattr(native, "_db", lambda: engine)
                events = Counter()
                samples = []
                active = False
                def track(conn, cursor, statement, parameters, context, many):
                    if not active:
                        return
                    events["sql"] += 1
                    if controlled_sql_delay_ms:
                        sleep(controlled_sql_delay_ms/1000)
                    sql = statement.lower().lstrip()
                    if sql.startswith("select") and "execution_attempts" in sql:
                        events["attempt_select"] += 1
                    if sql.startswith("select") and ("execution_claims" in sql or "execution_attempts" in sql):
                        events["claim_or_attempt_select"] += 1
                    if sql.startswith("select") and "_kr_attempt_history" in sql:
                        events["compacted"] += 1
                    if sql.startswith("update") and ("execution_claims" in sql or "execution_attempts" in sql):
                        events["claim_write"] += 1
                sa.event.listen(engine, "before_cursor_execute", track)
                def wrapper(**kwargs):
                    nonlocal active
                    events.clear()
                    t0 = perf_counter()
                    active = True
                    try:
                        result = native_reconcile(**kwargs)
                    finally:
                        active = False
                    samples.append((1000*(perf_counter()-t0), dict(events), result["fills"]))
                    return result
                monkeypatch.setattr(native, "reconcile_today", wrapper)
                result = native._scenario(monkeypatch, 4, True)
                assert len(samples) == 7  # first write/warmup, five repeat, changed evidence
                assert all(row[2] == 0 for row in samples[1:6])
                pair[flag] = (result, samples)
                outputs[flag].extend(samples[1:6])
        old, new = pair["0"], pair["1"]
        assert old[0][3:] == new[0][3:]
        assert old[0][1][2] == new[0][1][2] == [(True, 0)]*5
        for a, b in zip(old[1][1:6], new[1][1:6]):
            assert a[1]["sql"] - b[1]["sql"] == 8
            assert a[1]["claim_or_attempt_select"] - b[1]["claim_or_attempt_select"] == 8
            assert a[1]["attempt_select"] - b[1]["attempt_select"] == 8
            assert b[1]["compacted"] == 4
            assert a[1].get("claim_write", 0) == b[1].get("claim_write", 0) == 0
    print("KR_NATIVE_CCLD_CLAIM_REPLAY=" + json.dumps({
        "controlled_sql_delay_ms":controlled_sql_delay_ms,
        "arms": {
            f: {"wall_ms": _measure([v[0] for v in x]),
                "wall_samples_ms": [v[0] for v in x],
                "per_repeat": [v[1] for v in x]}
            for f, x in outputs.items()}}, sort_keys=True))


def _identity(label):
    return SemanticActionIdentity(env="practice", market="KR", account_id="synthetic",
        trading_epoch_id="synthetic", strategy_owner="PB1", lifecycle_id=label,
        action="SELL:TP1", trade_date=date(2026,12,30))


def _snapshot(engine, actions, attempts, identity):
    with engine.connect() as conn:
        action = dict(conn.execute(sa.select(actions).where(actions.c.action_key == identity.action_key)).mappings().one())
        history = [dict(r) for r in conn.execute(sa.select(attempts).where(attempts.c.action_key == identity.action_key).order_by(attempts.c.attempt_no)).mappings()]
    for row in [action, *history]:
        for key in ("updated_at", "created_at", "action_key", "lifecycle_id", "attempt_id", "active_attempt_id"):
            row.pop(key, None)
    return action, history


def test_history_and_concurrent_exact_terminal_replays(monkeypatch):
    monkeypatch.setenv("KR_RECONCILE_COMPLETED_CLAIM_NOOP", "1")
    results = {}
    with _database() as engine:
        metadata = sa.MetaData()
        actions, attempts = build_execution_claim_tables(metadata, "execution_claims", "execution_attempts")
        metadata.create_all(engine)
        for flag in ("0", "1"):
            monkeypatch.setenv(FLAG, flag)
            repo = DurableExecutionClaimRepo(engine, actions, attempts)
            one, multi = _identity("single-"+flag), _identity("multi-"+flag)
            aid, first, later = "a-"+flag, "b-"+flag, "c-"+flag
            assert repo.acquire(one, attempt_id=aid, requested_qty=10).acquired
            snap = repo.record_observation(one, attempt_id=aid, state="FILLED", cumulative_filled_qty=10, authoritative=True)
            assert snap.action_state == "SATISFIED"
            with engine.connect() as conn:
                before = conn.execute(sa.select(actions.c.updated_at).where(actions.c.action_key == one.action_key)).scalar_one()
            def replay(_):
                return DurableExecutionClaimRepo(engine, actions, attempts).record_observation(one, attempt_id=aid,
                    state="FILLED", cumulative_filled_qty=10, authoritative=True)
            with ThreadPoolExecutor(max_workers=4) as pool:
                after = list(pool.map(replay, range(8)))
            assert all(v == snap for v in after)
            with engine.connect() as conn:
                assert conn.execute(sa.select(actions.c.updated_at).where(actions.c.action_key == one.action_key)).scalar_one() == before
            assert repo.acquire(multi, attempt_id=first, requested_qty=10).acquired
            p = repo.record_observation(multi, attempt_id=first, state="CANCELLED",
                                        cumulative_filled_qty=4, authoritative=True)
            assert p.remaining_target_qty == 6
            assert repo.acquire(multi, attempt_id=later, requested_qty=6, fresh_validation=True).acquired
            pending = repo.record_observation(multi, attempt_id=later, state="PARTIALLY_FILLED", cumulative_filled_qty=2, authoritative=True)
            assert pending.active_attempt_id == later and pending.cumulative_filled_qty == 6
            final = repo.record_observation(multi, attempt_id=later, state="FILLED", cumulative_filled_qty=6, authoritative=True)
            assert final.action_state == "SATISFIED" and final.cumulative_filled_qty == 10
            assert repo.record_observation(multi, attempt_id=later, state="FILLED",
                                           cumulative_filled_qty=6, authoritative=True) == final
            # A superseded original attempt can still carry a real late fill:
            # the canonical overfill/uncertain fence must remain active.
            conflict = repo.record_observation(multi, attempt_id=first, state="FILLED",
                                               cumulative_filled_qty=5, authoritative=True)
            assert conflict.action_state == "UNCERTAIN" and conflict.cumulative_filled_qty == 11
            assert conflict.remaining_target_qty is None
            results[flag] = (_snapshot(engine, actions, attempts, one), _snapshot(engine, actions, attempts, multi))
    assert results["0"] == results["1"]
