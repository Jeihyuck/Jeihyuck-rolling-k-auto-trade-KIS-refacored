"""Exact transaction-local timeout guard statement for KR PB1 practice ticks.

The canonical Engine's begin hook remains authoritative. This only changes
the round trips needed to establish the same three PostgreSQL GUCs.
"""
from __future__ import annotations

import math
import os

KR_PB1_LOCAL_GUCS_SQL = (
    "SELECT pg_catalog.set_config('lock_timeout', '5s', true), "
    "pg_catalog.set_config('statement_timeout', '15s', true), "
    "pg_catalog.set_config('idle_in_transaction_session_timeout', '15s', true)"
)


def kr_practice_tick_guard_batch_enabled(dialect) -> bool:
    """Require the exact existing KR practice trade and active PB1 tick scope."""
    if (
        getattr(dialect, "name", None) != "postgresql"
        or getattr(dialect, "driver", None) != "psycopg"
        or os.getenv("WSL_RUN_MARKET", "").strip().upper() != "KR"
        or os.getenv("KIS_ENV", "").strip().lower() != "practice"
        or os.getenv("STRATEGY_ENV", "").strip().lower() != "practice"
        or os.getenv("MODE", "").strip().lower() != "trade"
        or os.getenv("DRY_RUN", "") != "0"
        or os.getenv("KR_PB1_DB_GUC_BATCH_ENABLED", "1") != "1"
    ):
        return False
    # pb1_runner owns this existing marker from entry until finally. Outside
    # that boundary, all other engine callers keep their original statements.
    try:
        origin = float(os.getenv("KR_TICK_ORIGIN_MONOTONIC", ""))
        return math.isfinite(origin) and origin > 0
    except (TypeError, ValueError, OverflowError):
        return False
