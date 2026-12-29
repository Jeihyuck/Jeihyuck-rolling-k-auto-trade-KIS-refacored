"""KR practice PB1 transaction guards: native PostgreSQL only, no broker."""
from __future__ import annotations

import os
import statistics
import time
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import sqlalchemy as sa

from trader.db.engine import make_engine
from trader.db.transaction_guards import (
    KR_PB1_LOCAL_GUCS_SQL, kr_practice_tick_guard_batch_enabled,
)
from trader.kr.sql_tick_trace import KRTickSQLTrace, _sql_type

ENV = {"WSL_RUN_MARKET":"KR", "KIS_ENV":"practice", "STRATEGY_ENV":"practice",
       "MODE":"trade", "DRY_RUN":"0", "KR_TICK_ORIGIN_MONOTONIC":"12345.5",
       "KR_PB1_DB_GUC_BATCH_ENABLED":"1", "DB_POOL_SIZE":"1",
       "DB_MAX_OVERFLOW":"0", "DB_POOL_TIMEOUT":"5",
       "DB_LOCK_TIMEOUT_MS":"7000", "DB_STATEMENT_TIMEOUT_MS":"22000",
       "DB_IDLE_IN_TX_SESSION_TIMEOUT_MS":"25000"}
OLD_SQL = ("SET LOCAL lock_timeout = '5s'", "SET LOCAL statement_timeout = '15s'",
           "SET LOCAL idle_in_transaction_session_timeout = '15s'")
CURRENT = ("SELECT current_setting('lock_timeout'), current_setting('statement_timeout'), "
           "current_setting('idle_in_transaction_session_timeout')")
LOCAL = ("5s","15s","15s")
SESSION = ("7s","22s","25s")


def _fixture_url():
    # Exact disposable fixture URIs only. No arbitrary DB_URL can enter tests.
    if os.getenv("KR_TX_GUARD_TEST_PG") == "1":
        return "postgresql+psycopg://fixture:fixture@127.0.0.1:55435/kr_guard?sslmode=disable"
    if os.getenv("PBCORE_TEST_POSTGRES_URL") == (
            "postgresql+psycopg2://postgres:postgres@localhost:5432/kr_ci"):
        return "postgresql+psycopg://postgres:postgres@127.0.0.1:5432/kr_ci?sslmode=disable"
    pytest.skip("isolated PostgreSQL test fixture not enabled")


def test_exact_guard_scope_and_sql_diagnostic_classification():
    dialect = SimpleNamespace(name="postgresql", driver="psycopg")
    with patch.dict(os.environ,ENV):
        assert kr_practice_tick_guard_batch_enabled(dialect)
        for k,v in (("WSL_RUN_MARKET","US"),("KIS_ENV","real"),("STRATEGY_ENV","real"),
                    ("MODE","prep"),("DRY_RUN","1"),("KR_TICK_ORIGIN_MONOTONIC",""),
                    ("KR_TICK_ORIGIN_MONOTONIC","nan"),("KR_TICK_ORIGIN_MONOTONIC","inf"),
                    ("KR_TICK_ORIGIN_MONOTONIC","-1"),("KR_PB1_DB_GUC_BATCH_ENABLED","0")):
            with patch.dict(os.environ,{k:v}):
                assert not kr_practice_tick_guard_batch_enabled(dialect)
        assert not kr_practice_tick_guard_batch_enabled(SimpleNamespace(name="sqlite",driver="pysqlite"))
        assert not kr_practice_tick_guard_batch_enabled(SimpleNamespace(name="postgresql",driver="psycopg2"))
    assert _sql_type(KR_PB1_LOCAL_GUCS_SQL) == "SET"
    assert _sql_type("SELECT pg_catalog.set_config('lock_timeout','1s',true)") == "SELECT"
    assert all(_sql_type(s)=="SET" for s in OLD_SQL)


def _raw_session_guards(engine):
    raw = engine.raw_connection()
    try:
        cur = raw.cursor()
        try:
            cur.execute(CURRENT)
            return tuple(cur.fetchone())
        finally:
            cur.close()
            raw.rollback()
    finally:
        raw.close()


def _guards(conn):
    return tuple(conn.exec_driver_sql(CURRENT).one())


def _timings(values):
    a=sorted(values)
    return {"mean_ms":statistics.mean(a), "p50_ms":statistics.median(a),
            "p95_ms":a[(95*len(a)+99)//100-1], "max_ms":max(a)}


def test_native_pg_begin_hook_same_local_values_commit_rollback_and_roundtrips():
    url=_fixture_url()
    with patch.dict(os.environ,{**ENV,"PBCORE_DB_URL":url}):
        e=make_engine()
        try:
            assert _raw_session_guards(e)==SESSION
            for flag in ("0","1"):
                with patch.dict(os.environ,{"KR_PB1_DB_GUC_BATCH_ENABLED":flag}):
                    for action in ("commit","rollback"):
                        with e.connect() as c:
                            tx=c.begin()
                            assert _guards(c)==LOCAL
                            # Existing guarded read path's overrides retain precedence.
                            c.exec_driver_sql("SET LOCAL lock_timeout = '333ms'")
                            c.exec_driver_sql("SET LOCAL statement_timeout = '1234ms'")
                            assert _guards(c)==("333ms","1234ms","15s")
                            getattr(tx,action)()
                        assert _raw_session_guards(e)==SESSION
                    # New trace sees each guard execution, not fake business SELECTs.
                    with KRTickSQLTrace(e,origin=time.monotonic()) as trace:
                        with e.begin() as c:
                            assert c.exec_driver_sql("SELECT 1").scalar_one()==1
                    expected=3 if flag=="0" else 1
                    assert trace.snapshot()["cursor_sql_type_counts"]=={"SET":expected,"SELECT":1}
            # Exactly the same installed Engine; only environment toggle changes.
            records=[]
            for flag in ("0","1"):
                guard_count=[0]; biz_count=[0]; times=[]
                def count(conn,cursor,stmt,params,context,executemany):
                    if stmt in OLD_SQL or stmt==KR_PB1_LOCAL_GUCS_SQL:
                        guard_count[0]+=1
                        time.sleep(.001)  # fixed synthetic per-guard delay
                    elif stmt=="SELECT 1":
                        biz_count[0]+=1
                sa.event.listen(e,"before_cursor_execute",count)
                try:
                    with patch.dict(os.environ,{"KR_PB1_DB_GUC_BATCH_ENABLED":flag}):
                        for _ in range(120):
                            start=time.perf_counter()
                            with e.begin() as c:
                                assert c.exec_driver_sql("SELECT 1").scalar_one()==1
                            times.append((time.perf_counter()-start)*1000)
                finally:
                    sa.event.remove(e,"before_cursor_execute",count)
                records.append((guard_count[0],biz_count[0],_timings(times)))
            assert records[0][:2]==(360,120) and records[1][:2]==(120,120)
            print("KR_PB1_GUCS_REAL_PG_SYNTHETIC_DELAY_1MS baseline",records[0],
                  "batch",records[1])
            # Non-target scope is a genuine old-hook execution on same PG engine.
            for k,v in (("WSL_RUN_MARKET","US"),("KIS_ENV","real"),("MODE","prep"),
                        ("KR_TICK_ORIGIN_MONOTONIC","")):
                with patch.dict(os.environ,{k:v}):
                    with KRTickSQLTrace(e,origin=time.monotonic()) as trace:
                        with e.begin() as c:
                            assert _guards(c)==LOCAL
                    assert trace.snapshot()["cursor_sql_type_counts"]=={"SET":3,"SELECT":1}
        finally:
            e.dispose()


def test_native_pg_statement_and_lock_deadlines_and_aborted_guard_rollback():
    url=_fixture_url()
    with patch.dict(os.environ,{**ENV,"PBCORE_DB_URL":url}):
        e=make_engine();blocking=sa.create_engine(url)
        try:
            for flag in ("0","1"):
                with patch.dict(os.environ,{"KR_PB1_DB_GUC_BATCH_ENABLED":flag}):
                    with e.connect() as c:
                        with pytest.raises(sa.exc.DBAPIError) as err:
                            with c.begin():
                                assert _guards(c)==LOCAL
                                c.exec_driver_sql("SET LOCAL statement_timeout = '50ms'")
                                c.exec_driver_sql("SELECT pg_sleep(0.2)")
                        assert err.value.orig.sqlstate=="57014"
                    assert _raw_session_guards(e)==SESSION
                    with blocking.begin() as other:
                        other.exec_driver_sql("SELECT pg_advisory_xact_lock(2630091229)")
                        with e.connect() as c:
                            with pytest.raises(sa.exc.DBAPIError) as err:
                                with c.begin():
                                    c.exec_driver_sql("SET LOCAL lock_timeout = '50ms'")
                                    c.exec_driver_sql("SELECT pg_advisory_xact_lock(2630091229)")
                            assert err.value.orig.sqlstate=="55P03"
                    assert _raw_session_guards(e)==SESSION
            # Force the actual native batched guard query to fail inside the PG
            # transaction. It must not execute business SQL or same-tx fallback.
            seen=[]
            def poison(conn,cursor,stmt,params,context,executemany):
                seen.append(stmt)
                if stmt==KR_PB1_LOCAL_GUCS_SQL:
                    stmt="SELECT pg_catalog.set_config('lock_timeout','bad-timeout',true)"
                return stmt,params
            sa.event.listen(e,"before_cursor_execute",poison,retval=True)
            try:
                with pytest.raises(sa.exc.DBAPIError):
                    with e.begin() as c:
                        c.exec_driver_sql("SELECT 1")
            finally:
                sa.event.remove(e,"before_cursor_execute",poison)
            assert seen==[KR_PB1_LOCAL_GUCS_SQL]
            assert _raw_session_guards(e)==SESSION
            with e.begin() as c:
                assert _guards(c)==LOCAL
        finally:
            blocking.dispose();e.dispose()
