"""Narrow KR PB1 KIS daily-cache writer using one exact native PG upsert.

No row is dropped or inferred from cached values. Other inputs retain the
canonical legacy per-row writer. This module does not authorize orders.
"""
from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
import logging
import math
import os
import re
import time

from sqlalchemy.engine import Engine
from sqlalchemy.dialects.postgresql import insert as pg_insert

logger = logging.getLogger(__name__)

# KIS daily fallback requests max(days, 260); bound the SQL parameter count.
_MAX_ROWS = 260
_COLUMNS = ("open", "high", "low", "close", "volume", "value")
_KEYS = ("market", "code", "date")


def kr_practice_pb1_daily_batch_enabled(engine, *, injected_engine, kis_env, code):
    """Only the caller's existing proven shared PostgreSQL Engine in KR practice."""
    return bool(
        isinstance(engine, Engine)
        and engine is injected_engine
        and engine.dialect.name == "postgresql"
        and str(kis_env or "").lower() == "practice"
        and (os.getenv("KIS_ENV") or "").lower() == "practice"
        and (os.getenv("STRATEGY_ENV") or "").lower() == "practice"
        and (os.getenv("WSL_RUN_MARKET") or "").upper() == "KR"
        and (os.getenv("MODE") or "").lower() == "trade"
        and os.getenv("KR_PB1_OHLCV_BATCH_UPSERT_ENABLED", "1") == "1"
        and isinstance(code, str) and re.fullmatch(r"[0-9]{6}", code)
        and code != "122630"  # independent KODEX KIS path is unchanged
    )


def _native_date(value):
    # PostgreSQL DATE accepts both native formats. Match their economic keys
    # before batching; a duplicate across formats would otherwise produce
    # a cardinality violation in a multi-row ON CONFLICT statement.
    if type(value) is date:
        return value
    if isinstance(value, str):
        if re.fullmatch(r"[0-9]{8}", value):
            return datetime.strptime(value, "%Y%m%d").date()
        if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
            return date.fromisoformat(value)
    raise ValueError("native date format unproven")


def _batch_payloads(candles, market, code):
    """Exact same payloads as upsert_price_daily_conn, or decline batching."""
    if (not isinstance(candles, list) or not 1 <= len(candles) <= _MAX_ROWS
            or market not in ("KOSPI", "KOSDAQ")):
        return None
    payloads, dates = [], set()
    try:
        for candle in candles:
            if type(candle) is not dict:
                return None
            key = _native_date(candle["date"])
            if key in dates:
                return None  # keep sequential last-witness semantics
            dates.add(key)
            values = {k: candle.get(k) for k in _COLUMNS}
            if any(v is not None and (
                    type(v) not in (int, float, Decimal) or not math.isfinite(v)
                    ) for v in values.values()):
                return None
            # Preserve incoming payload types (including optional None)
            # and source exactly; no rounding or equality-based omission.
            payloads.append({"market": market, "code": code, "date": candle["date"],
                             **values, "source": "KIS"})
    except (KeyError, ValueError, TypeError, OverflowError):
        return None
    return payloads


def _batch_statement(table, payloads):
    inserted = pg_insert(table).values(payloads)
    return inserted.on_conflict_do_update(index_elements=list(_KEYS),
        set_={k: inserted.excluded[k] for k in (*_COLUMNS, "source")})


def upsert_kr_practice_pb1_daily(engine, candles, market, code, *, injected_engine, kis_env):
    """Single PG statement per bounded proof, same transaction/retry semantics."""
    from trader.db.repos import upsert_price_daily
    from trader.db.schema import schema_for_engine
    from trader.db.retry import run_with_db_retry
    if not kr_practice_pb1_daily_batch_enabled(
            engine, injected_engine=injected_engine, kis_env=kis_env, code=code):
        return upsert_price_daily(engine, candles, market, code)
    payloads = _batch_payloads(candles, market, code)
    if payloads is None:
        return upsert_price_daily(engine, candles, market, code)

    def _op():
        with engine.begin() as conn:
            table = schema_for_engine(conn.engine).price_daily
            conn.execute(_batch_statement(table, payloads))

    started = time.monotonic()
    # The original writer has the same one-transaction and retry operation.
    # Keep all native economics, including corrections and null values.
    run_with_db_retry(engine, fn=_op, operation="upsert_price_daily", max_attempts=5)
    logger.info("[KR_OHLCV_DB_BATCH][UPSERT] rows=%d statements_per_attempt=1 elapsed_ms=%.3f",
                len(payloads), (time.monotonic() - started) * 1000.0)
