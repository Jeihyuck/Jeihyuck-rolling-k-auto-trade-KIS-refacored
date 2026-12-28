"""KR practice PB1 OHLCV: share the existing engine, not connections or data."""
import ast
from datetime import date, datetime, timedelta, timezone
import logging
import os
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import sqlalchemy as sa
from sqlalchemy.pool import QueuePool
from trader.data import ohlcv_provider as mod


NOW = datetime(2026, 1, 5, 10, 0, tzinfo=timezone(timedelta(hours=9)))
ROWS = [
    {"date": NOW.date() - timedelta(days=20-i), "open": 100+i,
     "high": 102+i, "low": 98+i, "close": 101+i, "volume": 10000+i}
    for i in range(20)
]


def db_factory(counts, engines):
    def make():
        counts["engines"] += 1
        engine = sa.create_engine("sqlite://", poolclass=QueuePool, pool_size=5, max_overflow=10)
        engines.append(engine)
        @sa.event.listens_for(engine, "connect")
        def connect(dbapi_connection, connection_record):
            counts["physical"] += 1
        @sa.event.listens_for(engine, "checkout")
        def checkout(dbapi_connection, connection_record, connection_proxy):
            counts["checkouts"] += 1
        return engine
    return make


def replay(pool_reuse):
    counts = {"engines": 0, "physical": 0, "checkouts": 0, "reads": 0}
    engines = []
    make = db_factory(counts, engines)
    shared = make() if pool_reuse else None
    kis = MagicMock()
    def read(db, symbol, start, end):
        counts["reads"] += 1
        with db.connect() as conn:
            assert conn.scalar(sa.text("SELECT 1")) == 1
        return ROWS
    try:
        with patch.object(mod, "make_engine", side_effect=make), \
                patch.object(mod, "load_price_daily", side_effect=read), \
                patch.object(mod, "now_kst", return_value=NOW), \
                patch.object(mod, "daily_cache", MagicMock(get=MagicMock(return_value=None))), \
                patch.dict(os.environ, {"MODE": "trade", "TRADE_SKIP_KIS_DAILY_REFRESH": "1"}):
            provider = (mod.KISOHLCVProvider(kis, db_engine=shared)
                        if shared is not None else mod.KISOHLCVProvider(kis))
            results = [provider.get_ohlcv(f"{i:06d}", 20, usage_context="trade")
                       for i in range(1, 31)]
            assert all(not r.df.empty and r.meta["source"] == "db" for r in results)
            kis.get_daily_candles.assert_not_called()
            return counts, results
    finally:
        for engine in engines:
            engine.dispose()


def test_distinct_30_cold_symbols_share_one_pool_exact_same_results():
    original, old_rows = replay(False)
    shared, new_rows = replay(True)
    assert original == {"engines":30, "physical":30, "checkouts":30, "reads":30}
    assert shared == {"engines":1, "physical":1, "checkouts":30, "reads":30}
    for old, new in zip(old_rows, new_rows):
        pd.testing.assert_frame_equal(old.df, new.df)
        assert old.meta == new.meta
    print("KR_OHLCV_POOL_FIXTURE", original, shared)


def test_injected_pool_keeps_blocked_fallback_and_same_pool_upsert():
    shared = sa.create_engine("sqlite://", poolclass=QueuePool)
    kis = MagicMock()
    writes = []
    reads = []
    def load(engine, *args):
        reads.append(engine)
        return []
    def upsert(engine, *args):
        writes.append(engine)
        with engine.begin() as conn:
            assert conn.scalar(sa.text("SELECT 1")) == 1
    try:
        with patch.object(mod, "make_engine", side_effect=AssertionError("unexpected independent pool")), \
                patch.object(mod, "load_price_daily", side_effect=load), \
                patch.object(mod, "upsert_price_daily", side_effect=upsert), \
                patch.object(mod, "now_kst", return_value=NOW), \
                patch.object(mod, "is_diag_mode", return_value=False), \
                patch.object(mod, "daily_cache", MagicMock(get=MagicMock(return_value=None))), \
                patch.object(mod, "get_kis_gate", return_value=SimpleNamespace(allow=lambda *_: True)), \
                patch.dict(os.environ, {"MODE":"trade", "OHLCV_PREFETCH_ONLY":"0",
                    "TRADE_SKIP_KIS_DAILY_REFRESH":"0", "PB1_ALLOW_KIS_DAILY_FALLBACK_IN_TRADE":"1"}):
            provider = mod.KISOHLCVProvider(kis, db_engine=shared)
            blocked = provider.get_ohlcv("000001", 120, usage_context="trade", allow_long_fetch=False)
            assert blocked.df.empty and blocked.meta["long_fetch_blocked"] == 1
            kis.get_daily_candles.assert_not_called()
            kis.get_daily_candles.return_value = ROWS
            fetched = provider.get_ohlcv("000002",20,usage_context="trade")
            assert fetched.meta["source"] == "kis" and not fetched.df.empty
            assert reads == [shared, shared] and writes == [shared]
    finally:
        shared.dispose()


def _production_provider_selection():
    """Compile actual constructor selection only; no full PB1 runtime initialization."""
    source = (Path(__file__).resolve().parents[2] / "trader" / "pb1_engine.py").read_text()
    module = ast.parse(source)
    cls = next(x for x in module.body if isinstance(x, ast.ClassDef) and x.name=="PB1Engine")
    init = next(x for x in cls.body if isinstance(x, ast.FunctionDef) and x.name=="__init__")
    i = next(i for i,x in enumerate(init.body) if isinstance(x, ast.Assign)
             and any(isinstance(t,ast.Name) and t.id=="providers" for t in x.targets))
    j = next(j for j,x in enumerate(init.body[i:],i) if isinstance(x, ast.Assign)
             and any(isinstance(t,ast.Attribute) and t.attr=="ohlcv_provider" for t in x.targets))
    return compile(ast.Module(body=init.body[i:j+1],type_ignores=[]), "<PB1 provider selection>", "exec")


def test_production_constructor_selects_common_pg_engine_only_and_rollback():
    code = _production_provider_selection()
    # An actual Engine, but no network; stub dialect name ONLY for constructor
    # selection proof. Provider read/checkout fixture uses SQLite normally.
    engine = sa.create_engine("sqlite://", poolclass=QueuePool)
    repo = SimpleNamespace(engine=engine)
    owner = SimpleNamespace(engine=engine, env="practice", dry_run=False,
        STRATEGY_NAME="pb1_pullback_close", universe_repo=repo, orders_repo=repo,
        fills_repo=repo, positions_repo=repo, ledger_repo=repo)
    def selected():
        with patch.object(engine.dialect, "name", "postgresql"):
            exec(code, {"self":owner, "kis":object(), "env":owner.env,
                "sa":sa, "os":os, "logger":logging.getLogger(__name__),
                "KISOHLCVProvider":mod.KISOHLCVProvider, "KRXOHLCVProvider":lambda:object(),
                "ChainOHLCVProvider":lambda providers, **kw: providers})
        return owner.ohlcv_provider[0]._db_engine
    try:
        with patch.dict(os.environ, {"KR_PB1_OHLCV_REUSE_DB_ENGINE":"1"}):
            assert selected() is engine
            owner.env = "real"
            assert selected() is None
            owner.env = "practice"
            owner.dry_run = True
            assert selected() is None
            owner.dry_run = False
            owner.fills_repo = SimpleNamespace(engine=object())
            assert selected() is None
            owner.fills_repo = repo
            owner.engine = object()
            assert selected() is None
            owner.engine = engine
        with patch.dict(os.environ, {"KR_PB1_OHLCV_REUSE_DB_ENGINE":"0"}):
            assert selected() is None
    finally:
        engine.dispose()

def test_injected_engine_type_must_be_exact_engine_not_connection():
    engine = sa.create_engine("sqlite://", poolclass=QueuePool)
    try:
        with engine.connect() as connection:
            for bad in (object(), connection):
                try:
                    mod.KISOHLCVProvider(object(), db_engine=bad)
                except TypeError as exc:
                    assert str(exc) == "OHLCV_DB_ENGINE_TYPE_UNVERIFIED"
                else:
                    raise AssertionError("unsafe borrowed connection or non-engine")
    finally:
        engine.dispose()
