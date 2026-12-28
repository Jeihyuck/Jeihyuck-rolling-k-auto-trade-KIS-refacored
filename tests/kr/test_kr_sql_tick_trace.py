"""KR SQL trace tests use isolated SQLite only. No real broker/DB URL."""
import ast
import json
from pathlib import Path
from threading import Thread
from time import monotonic
from unittest.mock import patch

from unittest import TestCase
import sqlalchemy as sa
from sqlalchemy import event
from sqlalchemy.pool import QueuePool
from trader.kr.sql_tick_trace import KRTickSQLTrace


def _engine():
    return sa.create_engine("sqlite://",poolclass=QueuePool,
        connect_args={"check_same_thread":False})


def test_real_pool_execute_error_dispose_and_exact_detach():
    engine=_engine()
    original=engine.pool
    trace=KRTickSQLTrace(engine,origin=monotonic())
    try:
        with trace:
            registrations=list(trace.attached)
            with engine.connect() as conn:
                assert conn.scalar(sa.text("SELECT :private_bind"),{"private_bind":"private_payload"})=="private_payload"
                with TestCase().assertRaises(sa.exc.OperationalError):
                    conn.execute(sa.text("SELECT * FROM private_missing_table"))
            engine.dispose()  # existing retry can recreate pool
            with engine.connect() as conn:
                assert conn.scalar(sa.text("SELECT 1"))==1
        result=trace.snapshot()
        assert result["enabled"] and not result["stage_attributed"]
        assert not result["checkout_wait_before_event_proven"]
        assert result["counts"]["cursor_start"]==3
        assert result["counts"]["cursor_error"]==1
        assert result["counts"]["do_connect_to_pool_connect_start"]==2
        assert result["counts"]["do_connect_to_pool_connect_end"]==2
        assert result["counts"]["checkout_hold_start"]==result["counts"]["checkout_hold_end"]==2
        assert result["cursor_sql_type_counts"]=={"SELECT":3}
        assert result["unfinished_sampled_starts"]==0 and result["detach_errors"]==0
        assert all(x[1]>=0 and x[2]>=0 for x in result["samples"])
        assert "private_payload" not in json.dumps(result)
        assert "private_bind" not in json.dumps(result)
        assert "private_missing_table" not in json.dumps(result)
        for target,name,callback in registrations:
            assert not event.contains(target,name,callback)
        assert len(original.dispatch.checkout)==len(engine.pool.dispatch.checkout)==0
        with engine.connect() as conn:
            conn.execute(sa.text("SELECT 2"))
        assert result==trace.snapshot()
    finally:
        engine.dispose()


def test_owner_thread_only_timeout_and_disabled():
    engine=_engine()
    class TickTimeoutError(RuntimeError):pass
    trace=KRTickSQLTrace(engine,origin=monotonic())
    try:
        def unrelated():
            with engine.connect() as conn:
                conn.execute(sa.text("SELECT 2"))
        with TestCase().assertRaises(TickTimeoutError):
            with trace:
                thread=Thread(target=unrelated)
                thread.start();thread.join()
                with engine.connect() as conn:conn.execute(sa.text("SELECT 3"))
                raise TickTimeoutError("simulated hard timeout")
        result=trace.snapshot()
        assert result["counts"]["cursor_start"]==1
        assert result["non_owner_events_ignored"]>0
        assert not trace.active and not trace.attached
        assert result["detach_errors"]==0
        with KRTickSQLTrace(engine,origin=monotonic()) as callback_timeout:
            def alarm():
                raise TickTimeoutError("inside observer")
            with TestCase().assertRaises(TickTimeoutError):
                callback_timeout._safe(alarm)()
        assert callback_timeout.snapshot()["recording_errors"]==0
        with KRTickSQLTrace(engine,origin=monotonic(),enabled=False) as disabled:
            with engine.connect() as conn:conn.execute(sa.text("SELECT 4"))
        assert disabled.snapshot()["counts"]=={} and not disabled.snapshot()["enabled"]
    finally:
        engine.dispose()


def test_sample_cap_retains_counts_and_setup_failure_does_not_change_sql():
    engine=_engine()
    try:
        with KRTickSQLTrace(engine,origin=monotonic(),max_samples=1) as trace:
            with engine.connect() as conn:
                for _ in range(5):
                    conn.execute(sa.text("SELECT 1"))
        result=trace.snapshot()
        assert len(result["samples"])<=1 and result["dropped_starts"]>0
        assert result["counts"]["cursor_start"]==5
        real=event.listen
        calls=[]
        def failing(target,name,callback):
            calls.append((target,name,callback))
            if len(calls)>1:raise RuntimeError("instrumentation registration failed")
            return real(target,name,callback)
        with patch("trader.kr.sql_tick_trace.event.listen",side_effect=failing):
            with KRTickSQLTrace(engine,origin=monotonic()) as failed:
                with engine.connect() as conn:
                    assert conn.scalar(sa.text("SELECT 1"))==1
        assert not failed.snapshot()["enabled"]
        assert failed.snapshot()["setup_error_type"]=="RuntimeError"
        assert not event.contains(*calls[0])
    finally:
        engine.dispose()


def test_runner_existing_hard_timeout_is_inside_trace_scope_and_same_root_context():
    source=(Path(__file__).resolve().parents[2]/"trader"/"pb1_runner.py").read_text()
    tree=ast.parse(source)
    scoped=[]
    for node in ast.walk(tree):
        if isinstance(node,ast.With) and any(isinstance(i.context_expr,ast.Name)
                and i.context_expr.id=="_kr_sql_timing" for i in node.items):
            scoped.append(node)
    assert len(scoped)==1
    assert any(isinstance(n,ast.Call) and isinstance(n.func,ast.Name)
               and n.func.id=="_run_once_with_hard_timeout" for n in ast.walk(scoped[0]))
    # Trace evidence is serialized in the existing tick root, not a separate
    # run id or falsely stage-attributed timer.
    assert '_kr_tick_trace.context["sql_timing"] = _kr_sql_timing.snapshot()' in source
    assert 'KR_PB1_SQL_TICK_TRACE_ENABLED", "1"' in source
