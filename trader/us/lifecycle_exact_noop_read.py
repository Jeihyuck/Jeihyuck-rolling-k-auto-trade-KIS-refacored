"""Fresh one-statement current-epoch risk proof for lifecycle no-op only."""
from __future__ import annotations

import logging
import os
from sqlalchemy import text

logger = logging.getLogger(__name__)


def read_exact_same_day_lifecycle(symbol, trade_date, identity):
    # This is not order authority and does not replace any lifecycle writer.
    # For every unsupported/changed row use the original scope and row reads.
    if not (
        os.getenv("WSL_RUN_MARKET", "").upper() == "US"
        and os.getenv("KIS_ENV", "").lower() == "practice"
        and os.getenv("STRATEGY_ENV", "").lower() == "practice"
        and os.getenv("US_ORDER_ARMED", "0").lower() in {"1", "true", "yes", "on"}
        and os.getenv("US_LIFECYCLE_EXACT_NOOP_READ_ENABLED", "1") == "1"
        and identity.get("env") == "practice"
        and identity.get("strategy_owner") == "US_STANDARD"
        and identity.get("account_id")
        and identity.get("account_id") != "CONFLICTING_POSITION_ACCOUNT_SCOPE"
        and identity.get("trading_epoch_id")
        and identity.get("portfolio_epoch_id")
        and identity.get("position_lifecycle_id")
        and identity.get("position_cycle_id") == identity.get("position_lifecycle_id")
    ):
        return None
    try:
        from trader.account_state import get_account_key, resolve_env_name
        from trader.us.db import repos
        raw_account = get_account_key(env="practice")
        if resolve_env_name() != "practice" or raw_account != identity["account_id"]:
            return None
        engine = repos._get_engine_or_none()
        if engine is None or getattr(getattr(engine, "dialect", None), "name", None) != "postgresql":
            return None
        with engine.begin() as conn:
            repos._ensure_us_position_risk_state_table(conn)
            row = conn.execute(text("""
                WITH active_scope AS (
                    SELECT COUNT(*) AS active_count, MIN(trading_epoch_id) AS epoch_id
                    FROM (
                        SELECT trading_epoch_id FROM trading_epochs
                        WHERE env='practice' AND account_id=:account AND status='ACTIVE'
                        LIMIT 2
                    ) AS active
                )
                SELECT risk.*
                FROM active_scope AS scope
                JOIN LATERAL (
                    SELECT trading_epoch_id, trade_date, symbol, soft_stop_breach_count,
                           first_soft_stop_seen_at, last_soft_stop_seen_at,
                           lowest_price_since_breach, last_price, last_pnl_pct,
                           state, updated_at
                    FROM us_position_risk_state
                    WHERE trading_epoch_id=scope.epoch_id AND symbol=:symbol
                      AND trade_date=:trade_date
                ) AS risk ON scope.active_count=1 AND scope.epoch_id=:expected_epoch
            """), {"account":raw_account,"expected_epoch":identity["trading_epoch_id"],
                   "symbol":symbol,"trade_date":str(trade_date)}).mappings().one_or_none()
        # Today's exact row is also the latest possible row under the original
        # on-or-before trade date rule; absence must still search prior days.
        return dict(row) if row else None
    except Exception as exc:
        logger.warning("[US_POSITION][LIFECYCLE][EXACT_READ_FALLBACK] error_type=%s", type(exc).__name__)
        return None
