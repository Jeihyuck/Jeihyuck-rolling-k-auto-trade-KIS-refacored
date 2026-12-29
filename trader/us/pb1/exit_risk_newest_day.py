"""Exact newest-date projection for the US protective exit resolver only.

Each invocation observes a fresh PostgreSQL statement. The lifecycle
reconciliation loader is deliberately NOT shortened: it has different
history semantics. No state or account authority is cached here.
"""
from __future__ import annotations

import json
import logging
import os

from sqlalchemy import text

logger = logging.getLogger(__name__)


def newest_day_requested():
    return (
        os.getenv("WSL_RUN_MARKET", "").upper() == "US"
        and os.getenv("KIS_ENV", "").lower() == "practice"
        and os.getenv("STRATEGY_ENV", "").lower() == "practice"
        and os.getenv("US_ORDER_ARMED", "0").lower() in {"1", "true", "yes", "on"}
        and os.getenv("US_EXIT_RISK_NEWEST_DAY_ENABLED", "1") == "1"
    )


def load_exit_risk_candidates(symbols, trade_date, identities):
    """Return (candidate lists, narrowly projected symbols), or None.

    Preserve the original 2,000-row bound before proving any projection.
    A symbol can project all newest-day rows only if at least one of those
    rows contains a canonical match (a subset of the caller's exact Python
    matcher). Keep all same-day ties, including malformed/foreign rows.
    If no proof exists, return the original bounded history in the same
    statement, never a separately timed older-state query.
    """
    if not newest_day_requested():
        return None
    from trader.us.db import repos
    engine = repos._get_engine_or_none()
    if engine is None or getattr(getattr(engine, "dialect", None), "name", None) != "postgresql":
        return None
    if not identities:
        return None
    try:
        with engine.begin() as conn:
            repos._ensure_us_position_risk_state_table(conn)
            rows = conn.execute(text("""
                WITH ranked AS (
                    SELECT trading_epoch_id, trade_date, symbol, soft_stop_breach_count,
                           first_soft_stop_seen_at, last_soft_stop_seen_at,
                           lowest_price_since_breach, last_price, last_pnl_pct,
                           state, updated_at,
                           ROW_NUMBER() OVER (
                               PARTITION BY symbol
                               ORDER BY trade_date DESC, updated_at DESC
                           ) AS candidate_rank,
                           MAX(trade_date) OVER (PARTITION BY symbol) AS top_date
                    FROM us_position_risk_state
                    WHERE symbol = ANY(:symbols) AND trade_date <= :trade_date
                ), bounded AS (
                    SELECT *, CAST(:identities AS jsonb) -> symbol AS identity
                    FROM ranked WHERE candidate_rank <= 2000
                ), proof AS (
                    SELECT *, BOOL_OR(
                        trade_date = top_date
                        AND identity IS NOT NULL
                        AND trading_epoch_id = identity ->> 'trading_epoch_id'
                        AND jsonb_typeof(state -> 'lifecycle') = 'object'
                        AND jsonb_typeof(state -> 'lifecycle' -> 'env') = 'string'
                        AND jsonb_typeof(state -> 'lifecycle' -> 'account_id') = 'string'
                        AND jsonb_typeof(state -> 'lifecycle' -> 'strategy_owner') = 'string'
                        AND jsonb_typeof(state -> 'lifecycle' -> 'lifecycle_id') = 'string'
                        AND state -> 'lifecycle' ->> 'env' = identity ->> 'env'
                        AND state -> 'lifecycle' ->> 'account_id' = identity ->> 'account_id'
                        AND state -> 'lifecycle' ->> 'strategy_owner' = identity ->> 'strategy_owner'
                        AND state -> 'lifecycle' ->> 'lifecycle_id' = identity ->> 'position_lifecycle_id'
                    ) OVER (PARTITION BY symbol) IS TRUE AS narrowed
                    FROM bounded
                )
                SELECT trading_epoch_id, trade_date, symbol, soft_stop_breach_count,
                       first_soft_stop_seen_at, last_soft_stop_seen_at,
                       lowest_price_since_breach, last_price, last_pnl_pct,
                       state, updated_at, narrowed
                FROM proof WHERE NOT narrowed OR trade_date = top_date
                ORDER BY symbol, candidate_rank
            """), {"symbols": symbols, "trade_date": str(trade_date),
                   "identities": json.dumps(identities)}).mappings().all()
        grouped = {sym: [] for sym in symbols}
        narrowed = set()
        for row in rows:
            value = dict(row)
            if value.pop("narrowed"):
                narrowed.add(value["symbol"])
            grouped[value["symbol"]].append(value)
        logger.info("[US_EXIT_RESOLVER][NEWEST_RISK_CANDIDATES] symbols=%d rows=%d narrowed=%d",
                    len(symbols), len(rows), len(narrowed))
        return grouped, narrowed
    except Exception as exc:
        logger.warning("[US_EXIT_RESOLVER][NEWEST_RISK_FALLBACK] error_type=%s", type(exc).__name__)
        return None
