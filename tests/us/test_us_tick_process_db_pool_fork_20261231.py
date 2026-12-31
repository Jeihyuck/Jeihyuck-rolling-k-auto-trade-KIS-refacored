"""Real local PostgreSQL TLS regression for the US Tick fork boundary."""
from __future__ import annotations

import multiprocessing as mp
import os
import time
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from trader.db import engine as db_engine
from trader.us.runner.tick_process import TickProcessTimeout, run_tick_in_process

PG = "postgresql+psycopg://fixture:fixture@127.0.0.1:55438/us_fork?sslmode=require"
requires_pg = pytest.mark.skipif(
    os.getenv("US_FORK_POOL_TEST_PG") != "1" or "fork" not in mp.get_all_start_methods(),
    reason="isolated TLS PostgreSQL fork fixture only",
)


def _child_read(ready, parent_done, child_done, backend, ssl, tick_cancellation_event=None):
    with db_engine.get_engine().begin() as conn:
        backend.value = conn.execute(text("SELECT pg_backend_pid()")).scalar_one()
        ssl.value = int(conn.execute(text(
            "SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid()"
        )).scalar_one())
        ready.set()
        if not parent_done.wait(4):
            raise RuntimeError("parent did not probe")
        # The parent may be inside its own open transaction right now.
        result = conn.execute(text("SELECT 123")).scalar_one()
        child_done.set()
    return {"status": "OK", "value": result}


def _child_stall(ready, backend, tick_cancellation_event=None):
    with db_engine.get_engine().begin() as conn:
        backend.value = conn.execute(text("SELECT pg_backend_pid()")).scalar_one()
        ready.set()
        while True:
            time.sleep(0.01)


@pytest.fixture
def pg(monkeypatch):
    monkeypatch.setenv("PBCORE_DB_URL", PG)
    monkeypatch.setattr(db_engine, "_engine_instance", None)
    monkeypatch.setenv("DB_POOL_SIZE", "1")
    monkeypatch.setenv("DB_MAX_OVERFLOW", "0")
    engine = db_engine.get_engine()
    try:
        with engine.connect() as conn:
            warm = conn.execute(text("SELECT pg_backend_pid()")).scalar_one()
            assert conn.execute(text(
                "SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid()"
            )).scalar_one()
        yield engine, warm
    finally:
        engine.dispose()


@requires_pg
def test_native_parent_health_probe_and_forked_tick_do_not_share_tls_connection(pg):
    engine, warm = pg
    ctx = mp.get_context("fork")
    ready, parent_done, child_done = (ctx.Event() for _ in range(3))
    backend, ssl = ctx.Value("i", 0), ctx.Value("i", 0)
    parent = {}
    started = time.monotonic()

    def parent_probe():
        if parent or not ready.is_set():
            return
        try:
            # This is the same process/pool/checkout pattern as the actual
            # Stage4 health probe. Keep its transaction open while the child
            # reads, so accidental cross-process reuse cannot pass unnoticed.
            with engine.begin() as conn:
                parent["pid"] = conn.execute(text("SELECT pg_backend_pid()")).scalar_one()
                conn.execute(text("CREATE TEMP TABLE fork_parent_marker(v int) ON COMMIT DROP"))
                conn.execute(text("INSERT INTO fork_parent_marker VALUES (456)"))
                parent_done.set()
                parent["child_finished"] = child_done.wait(4)
                parent["value"] = conn.execute(text("SELECT v FROM fork_parent_marker")).scalar_one()
        except Exception as exc:
            parent["error"] = type(exc).__name__
        finally:
            parent_done.set()

    try:
        result = run_tick_in_process(
            _child_read, kwargs=dict(ready=ready, parent_done=parent_done,
                                     child_done=child_done, backend=backend, ssl=ssl),
            timeout_sec=10, terminate_grace_sec=.2, mp_context=ctx,
            observe_while_running=parent_probe,
        ).result
    except TickProcessTimeout:
        # Old inherited TLS stream can stall or lose its protocol. Candidate
        # MUST complete normally; the baseline must still prove shared PID.
        result = {"status": "TIMEOUT"}
    print(f"fork_tls elapsed_ms={(time.monotonic()-started)*1000:.2f} "
          f"ssl={ssl.value} child_reused_parent_backend={backend.value == warm} "
          f"parent_status={parent.get('error', 'OK')} child_status={result.get('status')}")
    assert ready.is_set() and ssl.value == 1 and backend.value > 0
    if os.getenv("US_FORK_POOL_EXPECT_UNSAFE") == "1":
        # This opt-in is used ONLY against the unmodified historical tree.
        assert backend.value == warm
        assert (parent.get("error") or result["status"] != "OK"
                or parent.get("pid") == backend.value)
        return
    assert result == {"status": "OK", "value": 123}
    assert parent == {"pid": warm, "child_finished": True, "value": 456}
    assert backend.value != warm
    with engine.connect() as conn:
        assert conn.execute(text("SELECT pg_backend_pid()")).scalar_one() == warm
        assert conn.execute(text("SELECT 789")).scalar_one() == 789


@requires_pg
def test_child_timeout_keeps_parent_tls_pool_and_fail_closed_submit_truth(pg):
    engine, warm = pg
    ctx = mp.get_context("fork")
    ready, backend = ctx.Event(), ctx.Value("i", 0)
    parent = []

    def parent_probe():
        if ready.is_set() and not parent:
            with engine.connect() as conn:
                parent.append(conn.execute(text("SELECT pg_backend_pid()")).scalar_one())

    with pytest.raises(TickProcessTimeout) as caught:
        run_tick_in_process(_child_stall, kwargs=dict(ready=ready, backend=backend),
                            timeout_sec=2, terminate_grace_sec=.1, mp_context=ctx,
                            observe_while_running=parent_probe)
    assert ready.is_set() and backend.value != warm and parent == [warm]
    assert caught.value.result["broker_submission_truth"] == "UNVERIFIED"
    assert not caught.value.result["process_alive"]
    with engine.connect() as conn:
        assert conn.execute(text("SELECT pg_backend_pid()")).scalar_one() == warm


def test_detach_does_not_connect_or_close_parent_pool(monkeypatch):
    calls = []
    monkeypatch.setattr(db_engine, "_engine_instance", None)
    monkeypatch.setattr(db_engine, "make_engine",
                        lambda: pytest.fail("no engine must remain no engine"))
    db_engine.detach_inherited_pool_for_tick_child()
    fake = SimpleNamespace(dispose=lambda **kw: calls.append(kw))
    monkeypatch.setattr(db_engine, "_engine_instance", fake)
    db_engine.detach_inherited_pool_for_tick_child()
    assert calls == [{"close": False}]
    assert db_engine.get_engine() is fake
