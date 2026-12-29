"""Exact bounded KR OHLCV replay (synthetic data, no broker or production DB)."""
from datetime import date, timedelta
import os
import statistics
import time
from types import SimpleNamespace
from unittest.mock import patch

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
from trader.db import price_daily_batch as mod

ENV = {"KIS_ENV": "practice", "STRATEGY_ENV": "practice", "WSL_RUN_MARKET": "KR",
       "MODE": "trade", "KR_PB1_OHLCV_BATCH_UPSERT_ENABLED": "1"}


def create_fixture(engine):
    md = sa.MetaData()
    t = sa.Table("kr_ohlcv_batch_fixture", md,
                 sa.Column("market", sa.String, primary_key=True),
                 sa.Column("code", sa.String, primary_key=True),
                 sa.Column("date", sa.Date, primary_key=True),
                 *[sa.Column(k, sa.Numeric) for k in mod._COLUMNS],
                 sa.Column("source", sa.String, nullable=False))
    md.create_all(engine)
    return t


def batches():
    # Synthetic 29 responses, 21 distinct codes, 100 rows each; eight repeat.
    return [(f"{i % 21 + 1:06d}", [
        {"date": date(2026, 1, 1) + timedelta(days=j),
         "open": 100+j, "high": 102+j, "low": 98+j, "close": 101+j+i/100,
         "volume": 10000+j, "value": None if j % 3 == 0 else 100000+j}
        for j in range(100)]) for i in range(29)]


def replay(engine, t, batched, *, native=False):
    with engine.begin() as c:
        c.execute(t.delete())
    n = [0]
    timings = []
    def counted(conn, cursor, sql, params, ctx, em):
        if sql.lstrip().upper().startswith("INSERT"):
            n[0] += 1
            # Fixed synthetic roundtrip, not operating PostgreSQL latency.
            time.sleep(.001)
    sa.event.listen(engine, "before_cursor_execute", counted)
    try:
        for code, cs in batches():
            p = mod._batch_payloads(cs, "KOSPI", code)
            assert p and len(p) == 100
            start = time.perf_counter()
            if native:
                from trader.db.repos import upsert_price_daily
                with patch("trader.db.repos.schema_for_engine",
                           return_value=SimpleNamespace(price_daily=t)), \
                     patch("trader.db.schema.schema_for_engine",
                           return_value=SimpleNamespace(price_daily=t)), \
                     patch.dict(os.environ, ENV):
                    if batched:
                        mod.upsert_kr_practice_pb1_daily(
                            engine, cs, "KOSPI", code, injected_engine=engine, kis_env="practice")
                    else:
                        upsert_price_daily(engine, cs, "KOSPI", code)
            else:
                with engine.begin() as conn:
                    if batched:
                        conn.execute(mod._batch_statement(t, p))
                    else:
                        for row in p:
                            conn.execute(pg_insert(t).values(**row).on_conflict_do_update(
                                index_elements=mod._KEYS,
                                set_={k: v for k, v in row.items() if k not in mod._KEYS}))
            timings.append((time.perf_counter() - start) * 1000)
    finally:
        sa.event.remove(engine, "before_cursor_execute", counted)
    with engine.connect() as c:
        rows = c.execute(t.select().order_by(t.c.market,t.c.code,t.c.date)).all()
    print("KR_OHLCV_BATCH_SYNTHETIC fixed_delay_ms=1",
          {"native_pg": native, "batch": batched, "statements": n[0], "rows": len(rows),
           "mean_ms": statistics.mean(timings), "p50_ms": statistics.median(timings),
           "p95_ms": sorted(timings)[27], "max_ms": max(timings)})
    return n[0], rows


def test_sqlite_statement_replay_same_economics_reduces_roundtrips():
    engine = sa.create_engine("sqlite://")
    try:
        t = create_fixture(engine)
        a, old = replay(engine, t, False)
        b, new = replay(engine, t, True)
        assert a == 2900 and b == 29
        assert old == new and len(new) == 2100
    finally:
        engine.dispose()


def test_decline_ambiguous_duplicate_and_invalid_inputs():
    assert mod._batch_payloads(
        [{"date":"20260102"}, {"date":"2026-01-02"}], "KOSPI","000001") is None
    assert mod._batch_payloads([{"date":"20260102","open":float("nan")}], "KOSPI","000001") is None
    assert mod._batch_payloads([{"date":"20260230"}], "KOSPI","000001") is None
    assert mod._batch_payloads([{"date":"20260102"}]*261, "KOSPI","000001") is None
    assert mod._batch_payloads([{"date":"20260102"}], "OTHER","000001") is None
    assert mod._batch_payloads([{"date":"20260102","close":None}], "KOSDAQ","000001")[0]["close"] is None


def test_real_postgres_exact_repository_path_and_fallback():
    # Two exact disposable localhost CI fixtures only. Never accept DB_URL
    # or an arbitrary URI. The three broad KR jobs enforce zero skipped tests
    # and already provision kr_ci using this exact test-only marker.
    if os.getenv("KR_OHLCV_BATCH_TEST_PG") == "1":
        url = "postgresql+psycopg://fixture:fixture@127.0.0.1:55434/kr_ohlcv_batch"
    elif os.getenv("PBCORE_TEST_POSTGRES_URL") == (
            "postgresql+psycopg2://postgres:postgres@localhost:5432/kr_ci"):
        url = "postgresql+psycopg://postgres:postgres@127.0.0.1:5432/kr_ci"
    else:
        import pytest
        pytest.skip("isolated CI PostgreSQL fixture not enabled")
    e = sa.create_engine(url)
    try:
        t = create_fixture(e)
        a, old = replay(e, t, False, native=True)
        b, new = replay(e, t, True, native=True)
        assert (a,b) == (2900,29) and old == new and len(new)==2100
        from trader.db.repos import upsert_price_daily
        with patch.dict(os.environ, ENV), \
             patch("trader.db.repos.schema_for_engine", return_value=SimpleNamespace(price_daily=t)), \
             patch("trader.db.schema.schema_for_engine", return_value=SimpleNamespace(price_daily=t)), \
             patch("trader.db.repos.upsert_price_daily", wraps=upsert_price_daily) as legacy:
            # Actual KIS fallback string dates must also bind through PG.
            raw = [{"date":"20260302","open":10,"close":12},
                   {"date":"2026-03-03","open":13,"close":15}]
            mod.upsert_kr_practice_pb1_daily(e,raw,"KOSPI","000022",injected_engine=e,kis_env="practice")
            legacy.assert_not_called()
            with e.connect() as c:
                assert c.execute(sa.select(t.c.close).where(t.c.code=="000022").order_by(t.c.date)).scalars().all() == [12,15]
            # Duplicate exact canonical date: use old sequential last-witness path.
            cs=[{"date":"20260102","close":777},{"date":"2026-01-02","close":888}]
            mod.upsert_kr_practice_pb1_daily(e,cs,"KOSPI","000001",injected_engine=e,kis_env="practice")
            legacy.assert_called_once_with(e,cs,"KOSPI","000001")
            with e.connect() as c:
                assert c.scalar(sa.select(t.c.close).where(
                    t.c.market=="KOSPI",t.c.code=="000001",t.c.date==date(2026,1,2))) == 888
            assert not mod.kr_practice_pb1_daily_batch_enabled(
                e,injected_engine=e,kis_env="real",code="000001")
            assert not mod.kr_practice_pb1_daily_batch_enabled(
                e,injected_engine=e,kis_env="practice",code="122630")
            with patch.dict(os.environ, {"KR_PB1_OHLCV_BATCH_UPSERT_ENABLED":"0"}):
                assert not mod.kr_practice_pb1_daily_batch_enabled(
                    e,injected_engine=e,kis_env="practice",code="000001")
    finally:
        e.dispose()
