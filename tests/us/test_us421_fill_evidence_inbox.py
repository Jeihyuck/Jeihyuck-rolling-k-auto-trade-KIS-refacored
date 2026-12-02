"""V3.0 P14/P18 durability: authenticated cumulative broker evidence, not ACK."""
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from trader.us.execution.fill_evidence_inbox import (
    connect_inbox, drain_verified_snapshots, enqueue_verified_snapshot,
    evidence_digest, identity_key, inbox_path, pending_evidence_count,
    read_only_inbox_health, has_pending_evidence,
)
from trader.us.execution.independent_fill_collector import (
    collector_should_run, require_reader_scope, start_fill_evidence_collector,
)

NY = ZoneInfo("America/New_York")
DAY = "2026-12-01"
SCOPE = identity_key(env="practice", account_id="verified-account",
                     epoch_id="verified-epoch", trade_date=DAY)


def fill(*, qty=2, side="BUY", order="12345", at="2026-12-01T15:00:00+00:00"):
    return {
        "symbol": "CME", "exchange": "NASD", "side": side,
        "order_no": order, "order_no_norm": order,
        "qty": qty, "cumulative_filled_qty": qty,
        "price": 100.0, "avg_price_usd": 100.0,
        "fill_evidence_type": "KIS_ORDER_CUMULATIVE_ACTUAL",
        "broker_executed_at": None, "filled_at": None,
        "order_timestamp_utc": at, "execution_received_at": at,
        "observed_at": at,
        "meta": {"fill_evidence_type": "KIS_ORDER_CUMULATIVE_ACTUAL",
                 "broker_execution_time_status": "UNKNOWN_KIS_ORDER_CUMULATIVE",
                 "is_synthetic": False},
    }


def test_scope_is_day_account_epoch_bound(tmp_path):
    p1 = inbox_path(env="practice", account_id="verified-account",
                    epoch_id="verified-epoch", trade_date=DAY, base=tmp_path)
    p2 = inbox_path(env="practice", account_id="verified-account",
                    epoch_id="second-epoch", trade_date=DAY, base=tmp_path)
    assert p1 != p2
    assert p1.is_absolute()
    assert require_reader_scope(env="practice", account_id="verified-account",
                                epoch_id="verified-epoch", trade_date=DAY,
                                expected_scope=SCOPE) == SCOPE
    with pytest.raises(RuntimeError, match="IDENTITY_CHANGED"):
        require_reader_scope(env="practice", account_id="verified-account",
                             epoch_id="second-epoch", trade_date=DAY,
                             expected_scope=SCOPE)
    with pytest.raises(ValueError, match="UNVERIFIED_SCOPE"):
        identity_key(env="live", account_id="a", epoch_id="b", trade_date=DAY)


def test_durable_evidence_survives_process_restart_before_settlement(tmp_path):
    path = tmp_path / "proof.sqlite3"
    db = connect_inbox(path)
    sample = [fill()]
    result = enqueue_verified_snapshot(db, scope_key=SCOPE, fills=sample)
    assert result["inserted"] == 1
    assert pending_evidence_count(db) == 1
    assert (path.stat().st_mode & 0o777) == 0o600
    db.close()
    observed = []
    db2 = connect_inbox(path)
    try:
        out = drain_verified_snapshots(
            db2, scope_key=SCOPE,
            persist=lambda rows: (
                observed.extend(rows) or {"status": "OK"}
            ),
        )
        assert out["status"] == "OK" and out["settled"] == 1 and out["remaining"] == 0
        assert out["receipt_to_commit"]["metric"] == "FIRST_DURABLE_KIS_RECEIPT_TO_PG_COMMIT_RETURN"
        assert out["receipt_to_commit"]["count"] == 1
        assert out["receipt_to_commit"]["p95_ms"] >= 0
        assert out["receipt_to_commit"]["broker_execution_to_commit"].startswith("UNKNOWN")
        assert observed[0]["filled_at"] is None
        assert observed[0]["broker_executed_at"] is None
        assert observed[0]["execution_received_at"]
        assert observed[0]["meta"]["broker_execution_time_status"] == "UNKNOWN_KIS_ORDER_CUMULATIVE"
        assert pending_evidence_count(db2) == 0
        assert drain_verified_snapshots(
            db2, scope_key=SCOPE, persist=lambda _: pytest.fail("DOUBLE_COMMIT")
        )["settled"] == 0
    finally:
        db2.close()


def test_duplicate_receipts_and_http_order_do_not_double_settle(tmp_path):
    db = connect_inbox(tmp_path / "proof.sqlite3")
    try:
        a, b = fill(), fill(qty=1, order="777")
        first = enqueue_verified_snapshot(db, scope_key=SCOPE, fills=[a, b])
        retry = enqueue_verified_snapshot(
            db, scope_key=SCOPE, fills=[b, {**a, "observed_at": "2026-12-01T15:00:59+00:00",
                                      "execution_received_at": "2026-12-01T15:00:59+00:00"}],
        )
        assert first["digest"] == retry["digest"]
        assert retry["inserted"] == 0
        assert pending_evidence_count(db) == 1
        seen = []
        result = drain_verified_snapshots(
            db, scope_key=SCOPE,
            persist=lambda rows: (seen.append(rows) or {"status": "OK"}),
        )
        assert result["settled"] == 1
        assert len(seen) == 1
    finally:
        db.close()


def test_partial_fill_cumulative_qty_change_creates_new_proof(tmp_path):
    db = connect_inbox(tmp_path / "proof.sqlite3")
    try:
        enqueue_verified_snapshot(db, scope_key=SCOPE, fills=[fill(qty=1)])
        enqueue_verified_snapshot(db, scope_key=SCOPE, fills=[fill(qty=2)])
        assert pending_evidence_count(db) == 2
        snapshots = []
        drain_verified_snapshots(
            db, scope_key=SCOPE,
            persist=lambda rows: (snapshots.append(rows) or {"status": "OK"}),
        )
        assert sorted(x[0]["qty"] for x in snapshots) == [1, 2]
    finally:
        db.close()


def test_pg_failure_or_non_ok_result_never_commits_evidence(tmp_path):
    path = tmp_path / "proof.sqlite3"
    db = connect_inbox(path)
    enqueue_verified_snapshot(db, scope_key=SCOPE, fills=[fill()])
    result = drain_verified_snapshots(
        db, scope_key=SCOPE, persist=lambda _: {"status": "ERROR"}
    )
    assert result["status"] == "SETTLEMENT_UNVERIFIED"
    assert pending_evidence_count(db) == 1
    def fail(_):
        raise ConnectionError("simulated postgres rollback")
    with pytest.raises(ConnectionError):
        drain_verified_snapshots(db, scope_key=SCOPE, persist=fail)
    assert pending_evidence_count(db) == 1
    db.close()
    after_restart = connect_inbox(path)
    try:
        assert drain_verified_snapshots(
            after_restart, scope_key=SCOPE,
            persist=lambda _: {"status": "OK"},
        )["settled"] == 1
        assert pending_evidence_count(after_restart) == 0
    finally:
        after_restart.close()


def test_wrong_scope_or_mutated_evidence_is_never_settled(tmp_path):
    db = connect_inbox(tmp_path / "proof.sqlite3")
    try:
        r = enqueue_verified_snapshot(db, scope_key=SCOPE, fills=[fill()])
        other_scope = identity_key(env="practice", account_id="other",
                                   epoch_id="verified-epoch", trade_date=DAY)
        with pytest.raises(RuntimeError, match="FOREIGN_SCOPE"):
            drain_verified_snapshots(db, scope_key=other_scope,
                                     persist=lambda _: pytest.fail("WRONG_SCOPE_SETTLEMENT"))
        db.execute("UPDATE broker_evidence SET payload='[]' WHERE digest=?", (r["digest"],))
        db.commit()
        with pytest.raises(ValueError, match="TAMPERED"):
            drain_verified_snapshots(db, scope_key=SCOPE,
                                     persist=lambda _: pytest.fail("TAMPERED_SETTLEMENT"))
        assert pending_evidence_count(db) == 1
    finally:
        db.close()


@pytest.mark.parametrize("bad", [
    [{"symbol": "CME", "side": "BUY", "qty": 1, "price": 100}],
    [{**fill(), "fill_evidence_type": "SYNTHETIC"}],
    [{**fill(), "meta": {"fill_evidence_type": "KIS_ORDER_CUMULATIVE_ACTUAL",
                          "is_synthetic": True}}],
    [{**fill(), "qty": 0, "cumulative_filled_qty": 0}],
    [{**fill(), "order_no": "", "order_no_norm": ""}],
    [{**fill(), "side": "UNKNOWN"}],
])
def test_no_synthetic_or_unverified_proof_may_enter_durable_inbox(tmp_path, bad):
    db = connect_inbox(tmp_path / "proof.sqlite3")
    try:
        with pytest.raises(ValueError):
            enqueue_verified_snapshot(db, scope_key=SCOPE, fills=bad)
        assert pending_evidence_count(db) == 0
    finally:
        db.close()


def test_no_proof_is_created_from_empty_broker_snapshot(tmp_path):
    db = connect_inbox(tmp_path / "proof.sqlite3")
    try:
        assert enqueue_verified_snapshot(db, scope_key=SCOPE, fills=[])["inserted"] == 0
        assert pending_evidence_count(db) == 0
    finally:
        db.close()


def test_reader_lifetime_respects_actual_nyse_date_and_close():
    assert collector_should_run(env="practice", trade_date=DAY,
                                now=datetime(2026, 12, 1, 9, 30, tzinfo=NY))
    assert not collector_should_run(env="practice", trade_date=DAY,
                                    now=datetime(2026, 12, 1, 16, 0, tzinfo=NY))
    assert not collector_should_run(env="practice", trade_date=DAY,
                                    now=datetime(2026, 12, 2, 9, 30, tzinfo=NY))
    assert not collector_should_run(env="live", trade_date=DAY,
                                    now=datetime(2026, 12, 1, 10, 0, tzinfo=NY))
    # NYSE shortened 13:00 EST close on the day after Thanksgiving.
    assert not collector_should_run(
        env="practice", trade_date="2026-11-27",
        now=datetime(2026, 11, 27, 13, 0, tzinfo=NY),
    )


def test_child_receiver_has_no_order_permission_and_is_os_detached(monkeypatch, tmp_path):
    import trader.us.execution.independent_fill_collector as runner
    import trader.us.db.repos as repos
    monkeypatch.setenv("US_FILL_EVIDENCE_COLLECTOR_ENABLED", "1")
    monkeypatch.setenv("US_SHARED_KIS_LIMITER_ENABLED", "1")
    monkeypatch.setenv("US_RECONCILE_WORKER_MODE", "WORKER")
    monkeypatch.setattr(runner, "_PROJECT_ROOT", tmp_path)
    monkeypatch.setattr(repos, "_us_execution_claim_scope",
                        lambda: {"account_id": "verified-account", "trading_epoch_id": "verified-epoch"})
    calls = []
    class FakeChild:
        pid = 78901
    def fake_popen(args, **kwargs):
        calls.append((args, kwargs))
        return FakeChild()
    monkeypatch.setattr(runner.subprocess, "Popen", fake_popen)
    child = start_fill_evidence_collector(trade_date=DAY)
    assert child.pid == 78901
    _, kwargs = calls[0]
    assert kwargs["start_new_session"] is True
    assert kwargs["env"]["ALLOW_REAL_ORDER"] == "0"
    assert kwargs["env"]["US_ORDER_ARMED"] == "0"
    assert kwargs["env"]["US_KIS_ORDER_ALLOWED"] == "0"
    assert kwargs["env"]["US_FILL_EVIDENCE_READER_ONLY"] == "1"
    assert "US_FILL_COLLECTOR" not in kwargs["env"].get("US_RECONCILE_WORKER_MODE", "")


def test_no_collector_spawn_when_mode_or_limiter_not_verified(monkeypatch):
    monkeypatch.setenv("US_RECONCILE_WORKER_MODE", "LEGACY")
    monkeypatch.setenv("US_SHARED_KIS_LIMITER_ENABLED", "1")
    assert start_fill_evidence_collector(trade_date=DAY) is None
    monkeypatch.setenv("US_RECONCILE_WORKER_MODE", "WORKER")
    monkeypatch.setenv("US_SHARED_KIS_LIMITER_ENABLED", "0")
    assert start_fill_evidence_collector(trade_date=DAY) is None


def test_stage4_first_drains_inbox_then_does_authoritative_broker_reconcile(
    monkeypatch, tmp_path,
):
    """Full Stage4 public integration function, not only an AST/source check."""
    import trader.us.execution.fill_evidence_inbox as inbox
    import trader.us.execution.fills as fills_mod
    import trader.us.db.repos as repos
    import trader.us.execution.order_journal as journal
    import trader.us.execution.reconcile as reconcile
    import trader.us.execution.reservation_reconcile_worker as reservations
    import trader.us.runner.trade_tick_runner as tick
    from trader.us.execution.authoritative_reconcile_worker import run_reconcile_once

    path = tmp_path / "real-spooled.sqlite3"
    db = connect_inbox(path)
    enqueue_verified_snapshot(db, scope_key=SCOPE, fills=[fill()])
    db.close()
    monkeypatch.setattr(inbox, "inbox_path", lambda **kw: path)
    calls = []

    def save(rows, *, trade_date):
        calls.append(("persist", len(rows)))
        return {"status": "OK"}

    def broker_get(*, provider, signal_only, trade_date):
        calls.append(("get_fills_today", trade_date))
        return {"status": "OK", "fills": []}

    def replay(*args, **kwargs):
        calls.append(("replay", 1))
        return {"status": "OK", "unresolved_count": 0}

    monkeypatch.setattr(repos, "save_fills_with_result", save)
    monkeypatch.setattr(fills_mod, "get_fills_today", broker_get)
    monkeypatch.setattr(journal, "replay_order_journal", replay)
    monkeypatch.setattr(reconcile, "reconcile_ack_orders_with_balance",
                        lambda **kw: {"status": "OK", "pending_count": 0, "unresolved_count": 0})
    monkeypatch.setattr(reservations, "reconcile_proven_reservations_once",
                        lambda **kw: {"status": "OK", "unresolved": 0})
    monkeypatch.setattr(tick, "_mark_trend_stages_from_records", lambda *a, **kw: None)
    monkeypatch.setattr(tick, "_mark_soft_stop_stages_from_records", lambda *a, **kw: None)

    scope = {"env": "practice", "account_id": "verified-account",
             "trading_epoch_id": "verified-epoch"}
    result = run_reconcile_once(
        provider=object(), trade_date=DAY, session_run_id="test-session",
        writer_generation="generation", conn=object(), scope=scope,
    )
    assert result["reconcile_status"] == "OK"
    assert calls[0] == ("persist", 1)
    assert calls.index(("persist", 1)) < calls.index(("get_fills_today", DAY))
    assert calls.index(("get_fills_today", DAY)) < calls.index(("replay", 1))
    check = connect_inbox(path)
    try:
        assert pending_evidence_count(check) == 0
    finally:
        check.close()


def test_close_readonly_health_distinguishes_missing_pending_and_committed(tmp_path):
    def health():
        return read_only_inbox_health(
            env="practice", account_id="verified-account",
            epoch_id="verified-epoch", trade_date=DAY, base=tmp_path,
        )
    assert health()["status"] == "NOT_PRESENT"
    assert health()["pending"] is None
    path = inbox_path(
        env="practice", account_id="verified-account",
        epoch_id="verified-epoch", trade_date=DAY, base=tmp_path,
    )
    db = connect_inbox(path)
    try:
        enqueue_verified_snapshot(db, scope_key=SCOPE, fills=[fill()])
        active = health()
        assert active["status"] == "PENDING_SETTLEMENT"
        assert active["pending"] == 1 and active["committed"] == 0
        assert drain_verified_snapshots(
            db, scope_key=SCOPE, persist=lambda _: {"status": "OK"},
        )["settled"] == 1
        complete = health()
        assert complete["status"] == "OK"
        assert complete["pending"] == 0 and complete["committed"] == 1
        assert complete["receipt_to_commit"]["p95_ms"] >= 0
    finally:
        db.close()


def test_close_health_rejects_foreign_scope_record(tmp_path):
    path = inbox_path(
        env="practice", account_id="verified-account",
        epoch_id="verified-epoch", trade_date=DAY, base=tmp_path,
    )
    db = connect_inbox(path)
    try:
        enqueue_verified_snapshot(db, scope_key=SCOPE, fills=[fill()])
        db.execute("UPDATE broker_evidence SET identity_key='another-scope'")
        db.commit()
        observed = read_only_inbox_health(
            env="practice", account_id="verified-account",
            epoch_id="verified-epoch", trade_date=DAY, base=tmp_path,
        )
        assert observed["status"] == "FOREIGN_SCOPE"
        assert observed["pending"] is None
    finally:
        db.close()


def test_single_writer_wakes_on_proof_without_inventing_ack_or_db_settlement(tmp_path):
    path = tmp_path / "spooled.sqlite3"
    assert not has_pending_evidence(path, scope_key=SCOPE)
    assert not path.exists()  # wake query cannot create fictitious evidence
    db = connect_inbox(path)
    try:
        enqueue_verified_snapshot(db, scope_key=SCOPE, fills=[fill()])
        assert has_pending_evidence(path, scope_key=SCOPE)
        foreign = identity_key(env="practice", account_id="other",
                               epoch_id="verified-epoch", trade_date=DAY)
        assert not has_pending_evidence(path, scope_key=foreign)
        assert drain_verified_snapshots(
            db, scope_key=SCOPE, persist=lambda _: {"status": "OK"}
        )["settled"] == 1
        assert not has_pending_evidence(path, scope_key=SCOPE)
    finally:
        db.close()


def test_stage4_real_parent_pid_required_for_single_writer_restart():
    from trader.us.execution.authoritative_reconcile_worker import session_parent_alive
    assert session_parent_alive(expected_pid=9001, observed_ppid=9001)
    assert not session_parent_alive(expected_pid=9001, observed_ppid=1)
    assert not session_parent_alive(expected_pid=9001, observed_ppid=9002)
    assert not session_parent_alive(expected_pid=0, observed_ppid=9001)


def test_us_trade_session_passes_parent_pid_to_existing_stage4_child():
    from pathlib import Path
    # The single writer's existing Stage4 path, not a second economic daemon,
    # must have an authoritative parent process identity before it holds lock.
    root = Path(__file__).resolve().parents[2]
    src = (root / "trader/us/runner/trade_session_runner.py").read_text()
    assert '"--parent-pid", str(os.getpid())' in src
    assert '"--session-run-id", session_run_id' in src
