"""Practice-only exact same-day trend leaf persistence.

Use the current batch-loaded row only with an atomic optimistic predicate.
A changed row is never overwritten: continue through the existing fresh
legacy save path. No decision, lifecycle or risk counter is cached across
ticks. Order routing still owns fresh broker/quantity checks.
"""
from __future__ import annotations

import logging
import os
from sqlalchemy import text

logger = logging.getLogger(__name__)


def _scope_enabled() -> bool:
    return (
        os.getenv("WSL_RUN_MARKET", "").upper() == "US"
        and os.getenv("KIS_ENV", "").lower() == "practice"
        and os.getenv("STRATEGY_ENV", "").lower() == "practice"
        and os.getenv("US_ORDER_ARMED", "0").lower() in {"1", "true", "yes", "on"}
        and os.getenv("US_TREND_EXACT_ROW_SAVE_ENABLED", "1") == "1"
    )


def _stage_key(key: str) -> bool:
    return key.startswith(("trend_trim_", "trend_exit_", "time_stop_trim_", "time_stop_exit_")) and key.endswith(
        ("_pending", "_done", "_order_key", "_trade_date", "_at", "_qty", "_filled_qty")
    )


def try_save_exact_trend_leaf(*, symbol: str, trade_date: str, trend: dict,
                              lifecycle_id: str | None, preloaded_latest_risk: dict | None) -> dict | None:
    """Return committed trend, or None (before mutation / exact row changed).

    After an attempted UPDATE or commit error, fail closed by propagating the
    error; never blindly retry a potentially committed operation. Non-target,
    uncertain and mismatched input keeps the old authoritative save path.
    """
    if not _scope_enabled() or not isinstance(preloaded_latest_risk, dict) or not lifecycle_id:
        return None
    from trader.us.db import repos
    from trader.account_state import get_account_key

    from trader.us.strategy_ownership import is_standard_symbol
    sym = str(symbol or "").upper().strip()
    if not sym or not is_standard_symbol(sym):
        return None
    row = preloaded_latest_risk
    state = row.get("state")
    if (not sym or str(row.get("symbol") or "").upper() != sym
            or str(row.get("trade_date") or "") != str(trade_date)
            or not row.get("updated_at") or not isinstance(state, dict)):
        return None
    life, old_trend = state.get("lifecycle"), state.get("trend")
    expected = str(lifecycle_id)
    if not isinstance(life, dict) or not isinstance(old_trend, dict):
        return None
    epoch = str(row.get("trading_epoch_id") or "")
    if (not epoch or life.get("env") != "practice" or life.get("strategy_owner") != "US_STANDARD"
            or life.get("is_open") is not True or str(life.get("trading_epoch_id") or "") != epoch
            or str(life.get("lifecycle_id") or "") != expected
            or str(life.get("position_cycle_id") or "") != expected
            or not life.get("portfolio_epoch_id") or not life.get("account_id")
            or str(old_trend.get("lifecycle_id") or "") != expected
            or str(trend.get("lifecycle_id") or "") != expected):
        return None
    if (old_trend.get("updated_at") and trend.get("updated_at")
            and str(old_trend["updated_at"]) > str(trend["updated_at"])):
        return None
    try:
        if get_account_key(env="practice") != life["account_id"]:
            return None
    except Exception:
        return None
    engine = repos._get_engine_or_none()
    if engine is None or engine.dialect.name != "postgresql":
        return None
    # This duplicates the legacy stage-field precedence on the exact same
    # live row. The predicate below includes all persisted JSON and the row
    # timestamp, so a new fill, stage, qty/HWM or other change invalidates it.
    merged = dict(trend)
    merged.update({k: v for k, v in old_trend.items() if _stage_key(k)})
    with engine.begin() as conn:
        # The existing batch load already proved this table; recheck active
        # epoch in the very transaction that modifies just the trend leaf.
        # If the schema disappears, fail closed rather than recreate it.
        if str(repos._active_us_epoch(conn, required=True) or "") != epoch:
            return None
        result = conn.execute(text("""
            UPDATE us_position_risk_state AS target
               SET state = jsonb_set(target.state, '{trend}', CAST(:trend AS jsonb), true),
                   updated_at = NOW()
             WHERE target.trading_epoch_id = :epoch
               AND target.trade_date = :td
               AND target.symbol = :symbol
               AND target.updated_at = CAST(:expected_at AS timestamptz)
               AND target.state = CAST(:expected_state AS jsonb)
            RETURNING target.state->'trend' AS trend
        """), {
            "trend": repos._json_param(merged), "epoch": epoch, "td": trade_date,
            "symbol": sym, "expected_at": str(row["updated_at"]),
            "expected_state": repos._json_param(state),
        }).mappings().first()
        if result is None:
            return None
        saved = result["trend"]
        if not isinstance(saved, dict):
            raise RuntimeError("US_TREND_EXACT_ROW_READBACK_INVALID")
    logger.info("[US_POSITION][TREND_STATE_EXACT_SAVE] symbol=%s trade_date=%s outcome=COMMITTED", sym, trade_date)
    return saved
