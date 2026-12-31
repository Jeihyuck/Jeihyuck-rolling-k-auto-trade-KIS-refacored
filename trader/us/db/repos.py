# -*- coding: utf-8 -*-
"""US DB Repository Functions.

us_* 테이블에 대한 CRUD 함수 모음.
기준 schema: migrations/0038_us_agent_tables.sql

절대 금지:
- 한국장 테이블(orders, positions, fills, runs, watchlist) 접근 금지
- trader.db.repos import 금지
- psycopg2 직접 사용 금지 → SQLAlchemy text() + get_engine() 사용
"""
from __future__ import annotations

import hashlib
from contextlib import contextmanager
from contextvars import ContextVar
from copy import deepcopy
from decimal import Decimal, InvalidOperation
import json
import logging
import math
import os
import time
from datetime import date, datetime, timezone
from dataclasses import dataclass
from typing import Any
from trader.us.utils.order_no import normalize_us_order_no

logger = logging.getLogger(__name__)


class FillAccountingInvariantError(RuntimeError):
    def __init__(self, payload: dict):
        super().__init__(str(payload))
        self.payload = payload


try:
    import sqlalchemy as sa
    from sqlalchemy import text
    from trader.db.engine import get_engine as _get_engine_impl
    _SQLALCHEMY_AVAILABLE = True
except ImportError:  # pragma: no cover
    _SQLALCHEMY_AVAILABLE = False  # type: ignore[assignment]
    def text(s: str, **kw):  # type: ignore[no-redef]
        raise RuntimeError("sqlalchemy not available")
    def _get_engine_impl():  # type: ignore[no-redef]
        raise RuntimeError("sqlalchemy not available")


_MARK_FILLED_BY_RECONCILE_SQL = """
    UPDATE us_fills
    SET
      qty = CAST(:qty AS integer),
      price_usd = CAST(:price AS numeric),
      client_order_key = CAST(:cok AS text),
      avg_cost_at_sell = COALESCE(CAST(:avg_cost_at_sell AS numeric), avg_cost_at_sell),
      realized_pnl_usd = COALESCE(CAST(:realized_pnl_usd AS numeric), realized_pnl_usd),
      realized_pnl_pct = COALESCE(CAST(:realized_pnl_pct AS numeric), realized_pnl_pct),
      meta = COALESCE(meta, '{}'::jsonb) || jsonb_build_object(
        'cumulative_filled_qty', CAST(:qty AS integer),
        'remaining_qty', CAST(:remaining AS integer),
        'requested_qty', CAST(:requested AS integer),
        'observed_at', CAST(:ts AS text),
        'cost_basis_price_usd', COALESCE(CAST(:avg_cost_at_sell AS numeric), NULL),
        'realized_pnl_usd', COALESCE(CAST(:realized_pnl_usd AS numeric), NULL),
        'realized_pnl_pct', COALESCE(CAST(:realized_pnl_pct AS numeric), NULL)
      )
    WHERE trade_date = CAST(:td AS date)
      AND order_no = CAST(:order_no AS text)
      AND symbol = CAST(:symbol AS text)
      AND side = CAST(:side AS text)
      AND (
        :trading_epoch_id IS NULL
        OR trading_epoch_id = CAST(:trading_epoch_id AS text)
      )
      AND NOT COALESCE(
        (meta->>'is_synthetic')::boolean,
        (meta->>'synthetic')::boolean,
        (meta->>'synthetic_fill')::boolean,
        false
      )
      AND COALESCE(meta->>'fill_evidence_type', '') IN (
        'KIS_ORDER_CUMULATIVE_ACTUAL',
        'KIS_ORDER_DETAIL_ACTUAL'
      )
"""


def _us_fills_has_realized_pnl_columns(conn: Any) -> bool:
    """Whether optional migration-0044 realized-PnL columns exist."""
    try:
        result = conn.execute(text("""
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema='public' AND table_name='us_fills'
              AND column_name IN ('avg_cost_at_sell','realized_pnl_usd','realized_pnl_pct')
        """))
        mappings = getattr(result, "mappings", None)
        if callable(mappings):
            rows = mappings().all()
            names = {str(row.get("column_name") or "") for row in rows}
        else:
            fetchall = getattr(result, "fetchall", None)
            rows = fetchall() if callable(fetchall) else []
            names = {str(row[0]) for row in rows if row}
        return {"avg_cost_at_sell","realized_pnl_usd","realized_pnl_pct"} <= names
    except Exception as exc:
        logger.warning("[US_FILLS][PNL_SCHEMA_CHECK_WARN] %s", exc)
        return False


def _mark_filled_by_reconcile_stmt(*, epoch_scoped: bool = True,
                                   include_pnl_columns: bool = False):
    """Build the typed actual-fill update used by PostgreSQL reconciliation.

    psycopg3 must not receive JSONB object values as ``unknown`` parameters:
    PostgreSQL cannot infer their type in ``jsonb_build_object``.  Keep both SQL
    casts and SQLAlchemy bind types because this statement is executed through
    different SQLAlchemy/psycopg3 versions in production and repair jobs.
    """
    sql = _MARK_FILLED_BY_RECONCILE_SQL
    if not include_pnl_columns:
        sql = sql.replace(
            "      avg_cost_at_sell = COALESCE(CAST(:avg_cost_at_sell AS numeric), avg_cost_at_sell),\n"
            "      realized_pnl_usd = COALESCE(CAST(:realized_pnl_usd AS numeric), realized_pnl_usd),\n"
            "      realized_pnl_pct = COALESCE(CAST(:realized_pnl_pct AS numeric), realized_pnl_pct),\n",
            "",
        )
    if not epoch_scoped:
        sql = sql.replace(
            """      AND (
        :trading_epoch_id IS NULL
        OR trading_epoch_id = CAST(:trading_epoch_id AS text)
      )
""",
            "",
        )
    stmt = sa.text(sql)
    bindparams = [
        sa.bindparam("qty", type_=sa.Integer()),
        sa.bindparam("price", type_=sa.Numeric()),
        sa.bindparam("cok", type_=sa.String()),
        sa.bindparam("remaining", type_=sa.Integer()),
        sa.bindparam("requested", type_=sa.Integer()),
        sa.bindparam("ts", type_=sa.String()),
        sa.bindparam("avg_cost_at_sell", value=None, type_=sa.Numeric()),
        sa.bindparam("realized_pnl_usd", value=None, type_=sa.Numeric()),
        sa.bindparam("realized_pnl_pct", value=None, type_=sa.Numeric()),
        sa.bindparam("td", type_=sa.Date()),
        sa.bindparam("order_no", type_=sa.String()),
        sa.bindparam("symbol", type_=sa.String()),
        sa.bindparam("side", type_=sa.String()),
    ]
    if epoch_scoped:
        bindparams.append(sa.bindparam("trading_epoch_id", type_=sa.String()))
    return stmt.bindparams(*bindparams)

# ---------------------------------------------------------------------------
# In-memory fallback store (offline / test 환경)
# ---------------------------------------------------------------------------

_MEM_WATCHLIST: list[dict] = []
_MEM_INTENTS: list[dict] = []
_MEM_ORDERS: list[dict] = []
_MEM_FILLS: list[dict] = []
_MEM_POSITIONS: list[dict] = []
_MEM_RECONCILE_LOGS: list[dict] = []
_MEM_RISK_STATE: dict[tuple[str, str], dict] = {}
_MEM_PROFIT_CAPTURE_STATE: dict[tuple[str, str], dict] = {}
_LAST_SAVE_FILLS_ERROR: str | None = None


def has_same_day_exit(symbol: str, trade_date: str, exit_family: str,
                      lifecycle_id: str | None = None) -> bool:
    """Return whether durable journal evidence contains an ACK/fill for this exit family."""
    from trader.us.execution.order_journal import load_order_events
    wanted_symbol = str(symbol or "").upper()
    wanted_family = str(exit_family or "").upper()
    for event in load_order_events(str(trade_date)):
        if str(event.get("event_type") or "") not in {
            "BROKER_ACK_RECEIVED", "BROKER_ACK_RECOVERED", "ORDER_PARTIALLY_FILLED", "ORDER_FILLED"
        }:
            continue
        if str(event.get("side") or "").upper() != "SELL" or str(event.get("symbol") or "").upper() != wanted_symbol:
            continue
        meta = event.get("meta") if isinstance(event.get("meta"), dict) else {}
        family = str(meta.get("exit_family") or meta.get("reason") or "").upper()
        if family != wanted_family:
            continue
        event_lifecycle = str(event.get("position_lifecycle_id") or meta.get("position_lifecycle_id") or "")
        if lifecycle_id and event_lifecycle and event_lifecycle != str(lifecycle_id):
            continue
        return True
    return False



_US_DAILY_METRIC_FIELDS = (
    "ma20", "ma50", "ma150", "ma200", "ma200_slope",
    "rs_20d", "rs_60d", "rs_120d", "trend_score",
    "daily_bar_count", "daily_metrics_as_of", "daily_metrics_source", "daily_history_quality",
    # Entry-decision provenance must survive Final30 -> locked DB -> live BUY.
    # Keep this aligned with trader.us.entry_exit_contract._PROVENANCE_FIELDS.
    "entry_reason", "entry_style_selected", "entry_style_raw", "entry_style", "entry_component",
    "entry_signal_type", "selected_reason",
    "breakout_score", "pullback_score", "momentum_score", "vcp_score",
    "agent_a_score", "agent_b_score", "rank_final30", "score_final",
    "reason_json", "reasons", "filters_passed", "score_breakdown",
    "explanation_quality", "theme_cluster", "sector", "industry",
    "market_state", "rotation_regime", "market_regime",
    # Independent signal proof: never rely on a PREP-only transient dict.
    "independent_entry_contract_v1", "pullback_pass", "pullback_completed_close", "momentum_pass", "standalone_momentum_score",
    "breakout_pass", "breakout_pivot_price", "entry_signal_proof_source",
    "vcp_pass", "trend_template_pass", "pivot_price",
    "vcp_evidence", "vcp_evidence_source", "vcp_evidence_status",
        "vcp_daily_avg_volume20", "vcp_live_breakout_verified",
        "vcp_live_volume", "vcp_live_quote_source",
        "independent_eligible_entry_styles", "independent_arbitration_mode",
        "independent_proof_status", "vcp_setup_armed_before_breakout",
)

def _merge_us_daily_metrics_meta(row: dict) -> dict:
    meta = dict(row.get("meta") or {}) if isinstance(row.get("meta"), dict) else {}
    for field in _US_DAILY_METRIC_FIELDS:
        if row.get(field) is not None:
            meta[field] = row.get(field)
    return meta


def canonical_actual_execution_key(
    *,
    trade_date: str,
    order_no: str,
    symbol: str,
    side: str,
    broker_execution_id: str | None = None,
    execution_sequence: str | int | None = None,
    execution_timestamp: str | None = None,
    qty: int,
    price: float,
    raw: Any | None = None,
) -> str:
    base = f"{trade_date}|{str(symbol).upper()}|{str(side).upper()}|{normalize_us_order_no(order_no)}"
    if broker_execution_id not in (None, ""):
        return f"{base}|exec={broker_execution_id}"
    if execution_sequence not in (None, ""):
        return f"{base}|seq={execution_sequence}"
    if execution_timestamp not in (None, ""):
        return f"{base}|ts={execution_timestamp}|qty={int(qty or 0)}|price={float(price or 0.0)}"
    if raw is not None:
        digest = hashlib.sha256(json.dumps(raw, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()[:24]
        return f"{base}|raw={digest}"
    return f"{base}|qty={int(qty or 0)}|price={float(price or 0.0)}"




def canonical_kis_order_cumulative_key(*, trade_date: str, order_no: str, symbol: str, side: str) -> str:
    return f"{trade_date}|{str(symbol).upper()}|{str(side).upper()}|{normalize_us_order_no(order_no)}|KIS_ORDER_CUMULATIVE_ACTUAL"


def _fill_evidence_type(fill: dict) -> str:
    meta = fill.get("meta") if isinstance(fill.get("meta"), dict) else {}
    return str(meta.get("fill_evidence_type") or fill.get("fill_evidence_type") or "")


def _is_kis_order_cumulative_evidence(evidence: str) -> bool:
    return evidence in {"KIS_ORDER_CUMULATIVE_ACTUAL", "KIS_ORDER_DETAIL_ACTUAL"}


def _is_kis_execution_evidence(evidence: str) -> bool:
    return evidence in {"KIS_EXECUTION_ACTUAL", "KIS_ACTUAL"}


def _is_actual_evidence(evidence: str) -> bool:
    return _is_kis_order_cumulative_evidence(evidence) or _is_kis_execution_evidence(evidence)


def _fill_execution_identity(fill: dict, trade_date: str | None = None) -> str:
    meta = fill.get("meta") if isinstance(fill.get("meta"), dict) else {}
    evidence = _fill_evidence_type(fill)
    order_no = str(fill.get("order_no") or "")
    if _is_kis_order_cumulative_evidence(evidence):
        return canonical_kis_order_cumulative_key(
            trade_date=str(trade_date or fill.get("trade_date") or ""),
            order_no=order_no,
            symbol=str(fill.get("symbol") or "").upper(),
            side=str(fill.get("side") or "").upper(),
        )
    if _is_kis_execution_evidence(evidence):
        return canonical_actual_execution_key(
            trade_date=str(trade_date or fill.get("trade_date") or ""),
            order_no=order_no,
            symbol=str(fill.get("symbol") or "").upper(),
            side=str(fill.get("side") or "").upper(),
            broker_execution_id=fill.get("broker_execution_id") or meta.get("broker_execution_id"),
            execution_sequence=fill.get("execution_sequence") or meta.get("execution_sequence"),
            execution_timestamp=fill.get("execution_timestamp") or meta.get("execution_timestamp"),
            qty=int(fill.get("qty", 0) or 0),
            price=float(fill.get("price_usd") or fill.get("price") or 0.0),
            raw=fill.get("raw") or meta.get("raw"),
        )
    cumulative = fill.get("cumulative_filled_qty") or meta.get("cumulative_filled_qty")
    if cumulative not in (None, ""):
        return f"evidence={evidence}|cumulative={int(cumulative or 0)}"
    price_usd = float(fill.get("price_usd") or fill.get("price") or 0.0)
    if not meta and not evidence:
        return f"{int(fill.get('qty', 0) or 0)}|{price_usd}"
    return f"legacy_delta={int(fill.get('qty', 0) or 0)}|price={price_usd}"

def _us_fill_idempotency_key(fill: dict, trade_date: str) -> tuple:
    ident = _fill_execution_identity(fill, trade_date)
    meta = fill.get("meta") if isinstance(fill.get("meta"), dict) else {}
    if _is_actual_evidence(_fill_evidence_type(fill)):
        return (ident,)
    return (
        trade_date,
        str(fill.get("symbol") or "").strip().upper(),
        str(fill.get("side") or "").strip().upper(),
        str(fill.get("order_no") or ""),
        str(fill.get("client_order_key") or ""),
        ident,
    )


def _us_fill_idempotency_key_text(fill: dict, trade_date: str) -> str:
    if fill.get("_fill_idempotency_key_override"):
        return str(fill["_fill_idempotency_key_override"])
    meta_scope = _parse_json_meta(fill.get("meta"))
    account_scope = str(fill.get("broker_account_hash") or meta_scope.get("broker_account_hash") or "")
    epoch_scope = str(fill.get("trading_epoch_id") or meta_scope.get("trading_epoch_id") or "")
    portfolio_scope = str(fill.get("portfolio_epoch_id") or meta_scope.get("portfolio_epoch_id") or "")
    cycle_scope = str(fill.get("position_cycle_id") or meta_scope.get("position_cycle_id") or "")
    if portfolio_scope and not all((account_scope,epoch_scope,cycle_scope)):
        raise RuntimeError("US_FILL_ORIGINAL_SCOPE_INCOMPLETE")
    scope_prefix = (
        "|".join((account_scope,epoch_scope,portfolio_scope,cycle_scope)) + "|"
        if portfolio_scope else ""
    )
    order_no = str(fill.get("order_no") or "")
    client_order_key = str(fill.get("client_order_key") or "")
    symbol = str(fill.get("symbol") or "").strip().upper()
    side = str(fill.get("side") or "").strip().upper()
    ident = _fill_execution_identity(fill, trade_date)
    meta = fill.get("meta") if isinstance(fill.get("meta"), dict) else {}
    if _is_actual_evidence(_fill_evidence_type(fill)):
        return scope_prefix + ident
    return scope_prefix + f"{trade_date}|{symbol}|{side}|{order_no}|{client_order_key}|{ident}"


def reset_memory_stores() -> None:
    """테스트용 메모리 스토어 초기화."""
    global _MEM_WATCHLIST, _MEM_INTENTS, _MEM_ORDERS, _MEM_FILLS, _MEM_POSITIONS, _MEM_RECONCILE_LOGS, _MEM_RISK_STATE
    _MEM_WATCHLIST = []
    _MEM_INTENTS = []
    _MEM_ORDERS = []
    _MEM_FILLS = []
    _MEM_POSITIONS = []
    _MEM_RECONCILE_LOGS = []
    _MEM_RISK_STATE = {}
    _MEM_PROFIT_CAPTURE_STATE.clear()
    try:
        from trader.us.db.price_daily_repo import reset_us_daily_memory
        reset_us_daily_memory()
    except Exception:
        pass


def _has_db_url() -> bool:
    return bool(os.getenv("PBCORE_DB_URL"))


def _get_engine_or_none():
    """SQLAlchemy engine 반환. PBCORE_DB_URL 없거나 연결 실패 시 None."""
    if not _has_db_url():
        return None
    try:
        return _get_engine_impl()
    except Exception as exc:
        logger.warning("[US_DB][WARN] DB engine init failed: %s", exc)
        return None


def _execution_claim_repo():
    engine = _get_engine_or_none()
    if engine is None:
        raise RuntimeError("US_EXECUTION_CLAIM_DB_UNAVAILABLE")
    from trader.execution_claims import DurableExecutionClaimRepo
    from trader.us.db.execution_claim_schema import us_execution_claims, us_execution_attempts
    return DurableExecutionClaimRepo(engine, us_execution_claims, us_execution_attempts)


def claim_execution_action(identity: Any, *, attempt_id: str, requested_qty: int,
                           fresh_validation: bool = False,
                           client_order_key: str | None = None,
                           _conn: Any = None):
    return _execution_claim_repo().acquire(
        identity, attempt_id=attempt_id, requested_qty=requested_qty,
        fresh_validation=fresh_validation, client_order_key=client_order_key,
        _conn=_conn,
    )


def record_execution_action_observation(identity: Any, *, attempt_id: str, state: str,
                                        cumulative_filled_qty: int | None,
                                        authoritative: bool, _conn: Any = None,
                                        _verified_us_terminal_sell_scope: Any = None,
                                        _native_us_tp_pre_io: dict | None = None):
    if _native_us_tp_pre_io is not None and _verified_us_terminal_sell_scope is not None:
        raise ValueError("US_CLAIM_MUTUALLY_EXCLUSIVE_OBSERVATION_PROOFS")
    optional_scope = ({"_verified_us_terminal_sell_scope":_verified_us_terminal_sell_scope}
                      if _verified_us_terminal_sell_scope is not None else {})
    if _native_us_tp_pre_io is not None:
        optional_scope["_native_us_tp_pre_io"] = _native_us_tp_pre_io
    return _execution_claim_repo().record_observation(
        identity, attempt_id=attempt_id, state=state,
        cumulative_filled_qty=cumulative_filled_qty,
        authoritative=authoritative, _conn=_conn, **optional_scope,
    )



def record_execution_action_observation_by_key(action_key: str, *, attempt_id: str, state: str,
                                              cumulative_filled_qty: int | None,
                                              authoritative: bool, _conn: Any = None,
                                              _verified_us_terminal_sell_scope: Any = None):
    optional_scope = ({"_verified_us_terminal_sell_scope":_verified_us_terminal_sell_scope}
                      if _verified_us_terminal_sell_scope is not None else {})
    return record_execution_action_observation(
        action_key, attempt_id=attempt_id, state=state,
        cumulative_filled_qty=cumulative_filled_qty,
        authoritative=authoritative, _conn=_conn, **optional_scope,
    )


def record_execution_action_observation_for_client_order_key(
    client_order_key: str, *, state: str, cumulative_filled_qty: int | None,
    authoritative: bool,
):
    repo = _execution_claim_repo()
    attempt = repo.find_attempt_for_client_order_key(
        client_order_key, **_us_execution_claim_scope(),
    )
    if attempt is None:
        raise LookupError(f"execution claim attempt not found for client order key {client_order_key}")
    action_key, attempt_id = attempt
    return repo.record_observation(
        action_key, attempt_id=attempt_id, state=state,
        cumulative_filled_qty=cumulative_filled_qty,
        authoritative=authoritative,
    )


def release_execution_action_before_submit(identity: Any, *, attempt_id: str) -> None:
    _execution_claim_repo().release_before_submit(identity, attempt_id=attempt_id)


def inspect_us_execution_claim_remainder(*, action_key: str, trade_date: str,
                                         env: str = "practice") -> dict:
    """Read only exact account/epoch/action Claim evidence after a quantity fence.

    This never releases/reclaims a Claim or infers KIS order terminal truth.
    A DB failure raises; a missing row is NOT proof that resubmission is safe.
    """
    scope = _us_execution_claim_scope()
    if (env != "practice" or scope.get("env") != "practice"
            or not scope.get("account_id") or not scope.get("trading_epoch_id")
            or not str(action_key or "").strip() or not str(trade_date or "").strip()):
        raise RuntimeError("US_CLAIM_REMAINDER_SCOPE_UNVERIFIED")
    engine = _get_engine_or_none()
    if engine is None:
        raise RuntimeError("US_CLAIM_REMAINDER_DB_UNAVAILABLE")
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT action_state, target_qty, cumulative_filled_qty,
                   remaining_target_qty, active_attempt_id
              FROM us_execution_claims
             WHERE action_key=:action_key AND trade_date=:trade_date
               AND env=:env AND account_id=:account AND market='US'
               AND trading_epoch_id=:epoch
        """), {
            "action_key": str(action_key).strip(),
            "trade_date": str(trade_date).strip(),
            "env": scope["env"], "account": scope["account_id"],
            "epoch": scope["trading_epoch_id"],
        }).mappings().all()
        # Historical attempt states explain a pre-submit abort followed by a
        # valid same-target retry. They do NOT prove current broker terminality
        # and can never authorize resubmission on their own.
        history = []
        if len(row) == 1:
            history = conn.execute(text("""
                SELECT attempt_no,requested_qty,cumulative_filled_qty,
                       attempt_state,authoritative,created_at
                FROM us_execution_attempts
                WHERE action_key=:action_key
                ORDER BY attempt_no DESC
                LIMIT 5
            """), {"action_key": str(action_key).strip()}).mappings().all()
    if len(row) != 1:
        return {"status": "UNVERIFIED", "reason": "exact_claim_not_unique"}
    result = dict(row[0])
    return {
        "status": "VERIFIED",
        "action_state": str(result.get("action_state") or ""),
        "target_qty": result.get("target_qty"),
        "remaining_target_qty": result.get("remaining_target_qty"),
        "cumulative_filled_qty": result.get("cumulative_filled_qty"),
        "active_attempt_exists": bool(result.get("active_attempt_id")),
        "recent_attempts": [
            {"attempt_no": rec.get("attempt_no"),
             "requested_qty": rec.get("requested_qty"),
             "cumulative_filled_qty": rec.get("cumulative_filled_qty"),
             "attempt_state": str(rec.get("attempt_state") or ""),
             "authoritative": bool(rec.get("authoritative")),
             "created_at": str(rec.get("created_at") or "")}
            for rec in reversed(history)
        ],
        "broker_terminal_verified": False,
        "automatic_retry_authorized": False,
    }


def load_execution_claim_health() -> dict[str, int]:
    return _execution_claim_repo().health(**_us_execution_claim_scope())


def load_execution_claim_origin_diagnostics(trade_date: str) -> dict[str, int]:
    """Additional read-only source-date diagnostics; never clears a claim."""
    return _execution_claim_repo().health(
        trade_date=trade_date, **_us_execution_claim_scope()
    )


def _us_execution_claim_scope() -> dict[str, str]:
    from trader.account_state import get_account_key, resolve_env_name

    env = resolve_env_name()
    account_id = hashlib.sha256(get_account_key(env=env).encode("utf-8")).hexdigest()
    return {
        "env": env,
        "account_id": account_id,
        "market": "US",
        "trading_epoch_id": _us_state_epoch_id(),
    }


def load_active_execution_claim_attempts() -> list[dict]:
    return _execution_claim_repo().active_attempts(**_us_execution_claim_scope())


def count_us_terminal_order_claim_mismatches(*, trade_date: str, env: str) -> int:
    """Read-only exact claim/order mismatches for shadow diagnostics.

    The query is account/epoch/environment scoped and cannot mutate broker
    orders, journal, positions, fills, or execution claims. Missing identity
    fails closed: zero means a *successful* check, never a DB error.
    """
    scope = _us_execution_claim_scope()
    if (str(env).lower() != "practice"
            or scope["env"] != "practice"
            or not scope["account_id"]
            or not scope["trading_epoch_id"]):
        raise RuntimeError("shadow_claim_scope_missing_or_nonpractice")
    engine = _get_engine_or_none()
    if engine is None:
        raise RuntimeError("shadow_claim_db_unavailable")
    with engine.connect() as conn:
        count = conn.execute(text("""
            SELECT COUNT(*)
            FROM us_orders AS o
            JOIN us_execution_claims AS c
              ON c.action_key = o.meta->>'execution_action_key'
             AND c.active_attempt_id = o.meta->>'submit_attempt_id'
             AND c.trade_date = o.trade_date
             AND c.env = o.env
             AND c.trading_epoch_id = o.trading_epoch_id
            WHERE o.trade_date = :trade_date
              AND o.env = :env
              AND o.trading_epoch_id = :epoch
              AND o.status IN ('CANCELLED', 'FILLED', 'REJECTED', 'EXPIRED')
              AND c.account_id = :account
              AND c.market = 'US'
              AND c.action_state IN ('UNCERTAIN', 'IN_FLIGHT')
        """), {
            "trade_date": trade_date, "env": scope["env"],
            "epoch": scope["trading_epoch_id"],
            "account": scope["account_id"],
        }).scalar_one()
    return int(count)


def load_broker_recovery_health(trade_date: str) -> dict[str, int | bool]:
    """Expose unresolved and unattributed broker truth in close/report health."""
    from trader.us.execution.order_journal import load_order_events

    fills = load_today_fills(trade_date)
    orders = load_us_daily_orders_for_report(trade_date) or []
    events = load_order_events(trade_date)
    journal_available = events is not None
    if events is None:
        events = []
    unattributed = [
        fill for fill in fills
        if _parse_json_meta(fill.get("meta")).get("attribution_status") == "UNATTRIBUTED"
    ]
    successful_rebounds = sum(
        str(event.get("event_type") or "") == "BROKER_ACK_RECOVERED"
        and _parse_json_meta(event.get("meta")).get("broker_recovery_status") == "REBOUND"
        for event in events
    )
    from trader.us.execution.order_journal import proven_unsent_attempts
    unsent_attempts = proven_unsent_attempts(events)
    failed_attempts: dict[tuple[str, str], bool] = {}
    failure_events = {
        "JOURNAL_REPLAY_UNRESOLVED",
        "JOURNAL_REPLAY_FAILED",
        "BROKER_FILL_ATTRIBUTION_FAILED",
    }
    resolution_events = {
        "JOURNAL_REPLAY_FILL_CONFIRMED",
        "ORDER_PARTIALLY_FILLED",
        "ORDER_FILLED",
        "ORDER_REJECTED",
        "ORDER_CANCELLED",
    }
    for event in events:
        event_type = str(event.get("event_type") or "")
        meta = _parse_json_meta(event.get("meta"))
        is_rebound = (
            event_type == "BROKER_ACK_RECOVERED"
            and meta.get("broker_recovery_status") == "REBOUND"
        )
        if event_type not in failure_events and event_type not in resolution_events and not is_rebound:
            continue
        attempt_key = (
            str(event.get("client_order_key") or ""),
            str(event.get("submit_attempt_id") or ""),
        )
        if not any(attempt_key):
            attempt_key = ("", str(event.get("event_id") or id(event)))
        if attempt_key in unsent_attempts:
            continue
        failed_attempts[attempt_key] = event_type in failure_events
    failed_rebounds = sum(failed_attempts.values()) + len(unattributed)
    cumulative_fill_qty_by_key: dict[str, int] = {}
    individual_execution_qty_by_key: dict[str, int] = {}
    individual_execution_ids_by_key: dict[str, set[str]] = {}
    for fill in fills:
        meta = _parse_json_meta(fill.get("meta"))
        if meta.get("attribution_status") == "UNATTRIBUTED":
            continue
        key = str(fill.get("client_order_key") or fill.get("order_no") or "")
        if not key:
            continue
        evidence = str(meta.get("fill_evidence_type") or fill.get("fill_evidence_type") or "")
        if _is_kis_execution_evidence(evidence):
            execution_id = str(
                fill.get("fill_idempotency_key")
                or meta.get("fill_idempotency_key")
                or _fill_execution_identity(fill, trade_date)
            )
            seen = individual_execution_ids_by_key.setdefault(key, set())
            if execution_id not in seen:
                seen.add(execution_id)
                individual_execution_qty_by_key[key] = (
                    individual_execution_qty_by_key.get(key, 0) + int(fill.get("qty") or 0)
                )
            continue
        cumulative = int(
            meta.get("cumulative_filled_qty")
            or fill.get("cumulative_filled_qty")
            or fill.get("qty")
            or 0
        )
        cumulative_fill_qty_by_key[key] = max(
            cumulative_fill_qty_by_key.get(key, 0), cumulative,
        )
    fill_qty_by_key = {
        key: individual_execution_qty_by_key.get(key, cumulative_fill_qty_by_key.get(key, 0))
        for key in cumulative_fill_qty_by_key.keys() | individual_execution_qty_by_key.keys()
    }
    cumulative_mismatches = sum(
        int(order.get("qty_filled") or 0) > 0
        and fill_qty_by_key.get(str(order.get("client_order_key") or ""), 0) != int(order.get("qty_filled") or 0)
        for order in orders
    )
    order_meta_by_key = {
        str(order.get("client_order_key") or ""): _parse_json_meta(order.get("meta"))
        for order in orders
    }
    missing_sell_cost_basis_keys = set()
    for fill in fills:
        fill_meta = _parse_json_meta(fill.get("meta"))
        evidence = str(fill_meta.get("fill_evidence_type") or fill.get("fill_evidence_type") or "")
        if (
            str(fill.get("side") or "").upper() != "SELL"
            or not _is_actual_evidence(evidence)
            or int(fill.get("qty") or fill_meta.get("cumulative_filled_qty") or 0) <= 0
        ):
            continue
        client_key = str(fill.get("client_order_key") or "")
        lineage = {**order_meta_by_key.get(client_key, {}), **fill_meta}
        has_cost_basis = False
        for field in ("broker_avg_price", "avg_cost", "cost_basis_price_usd", "entry_price"):
            try:
                value = float(lineage.get(field))
            except (TypeError, ValueError):
                continue
            if math.isfinite(value) and value > 0:
                has_cost_basis = True
                break
        if not has_cost_basis:
            missing_sell_cost_basis_keys.add(client_key or str(fill.get("order_no") or "UNKNOWN"))
    stale_pending_exit_stage_count = 0
    closed_lifecycle_open_state_count = 0
    positions = load_positions(as_of=trade_date, include_epoch_mismatches=True)
    order_key_by_number = {
        str(order.get("order_no") or "").strip(): str(order.get("client_order_key") or "")
        for order in orders
        if str(order.get("order_no") or "").strip()
    }
    actual_fill_qty_by_key: dict[str, int] = {}
    for fill in fills:
        fill_meta = _parse_json_meta(fill.get("meta"))
        evidence = str(fill_meta.get("fill_evidence_type") or fill.get("fill_evidence_type") or "")
        if str(fill.get("side") or "").upper() != "SELL" or not _is_actual_evidence(evidence):
            continue
        key = str(fill.get("client_order_key") or "").strip()
        if not key:
            key = order_key_by_number.get(str(fill.get("order_no") or "").strip(), "")
        if not key:
            continue
        try:
            quantity = int(
                fill_meta.get("cumulative_filled_qty")
                or fill.get("cumulative_filled_qty")
                or fill.get("qty")
                or 0
            )
        except (TypeError, ValueError, OverflowError):
            quantity = 0
        actual_fill_qty_by_key[key] = max(actual_fill_qty_by_key.get(key, 0), quantity)

    for position in positions:
        symbol = str(position.get("symbol") or "").strip().upper()
        if not symbol:
            continue
        position_meta = _parse_json_meta(position.get("meta"))
        risk_row = load_latest_us_position_risk_state(symbol, trade_date) or {}
        risk_state = _parse_json_meta(risk_row.get("state"))
        lifecycle = _parse_json_meta(risk_state.get("lifecycle") or position_meta.get("lifecycle"))
        lifecycle_open = (
            lifecycle.get("is_open")
            if "is_open" in lifecycle
            else position_meta.get("lifecycle_is_open")
        )
        try:
            holding_qty = int(position.get("qty") or position.get("holding_qty") or 0)
        except (TypeError, ValueError, OverflowError):
            holding_qty = 0
        if lifecycle_open is False and holding_qty > 0:
            closed_lifecycle_open_state_count += 1

        lifecycle_id = str(
            position.get("position_lifecycle_id")
            or position_meta.get("position_lifecycle_id")
            or ""
        ).strip()
        if lifecycle_id:
            stage_state = load_us_profit_capture_state(
                trade_date, [symbol], {symbol: lifecycle_id}
            ).get(symbol, {})
            stage_meta = _parse_json_meta(stage_state.get("meta"))
            for stage in ("tp1", "tp2", "tp3"):
                if not stage_state.get(f"{stage}_pending"):
                    continue
                try:
                    target_qty = int(stage_meta.get(f"{stage}_qty") or 0)
                except (TypeError, ValueError, OverflowError):
                    target_qty = 0
                raw_order_keys = stage_meta.get(f"{stage}_order_keys") or []
                order_keys = (
                    [raw_order_keys]
                    if isinstance(raw_order_keys, str)
                    else list(raw_order_keys)
                    if isinstance(raw_order_keys, (list, tuple, set))
                    else []
                )
                latest_key = stage_state.get(f"{stage}_order_key")
                if latest_key:
                    order_keys.append(latest_key)
                distinct_order_keys = {
                    str(key or "").strip() for key in order_keys if str(key or "").strip()
                }
                actual_stage_filled_qty = sum(
                    actual_fill_qty_by_key.get(key, 0) for key in distinct_order_keys
                )
                try:
                    persisted_stage_filled_qty = int(
                        stage_meta.get(f"{stage}_filled_qty") or 0
                    )
                except (TypeError, ValueError, OverflowError):
                    persisted_stage_filled_qty = 0
                if (
                    target_qty > 0
                    and actual_stage_filled_qty >= target_qty
                    and persisted_stage_filled_qty < target_qty
                ):
                    stale_pending_exit_stage_count += 1

        trend = _parse_json_meta(risk_state.get("trend"))
        for stage in ("trend_trim", "trend_exit", "time_stop_trim", "time_stop_exit"):
            if not trend.get(f"{stage}_pending"):
                continue
            order_key = str(trend.get(f"{stage}_order_key") or "").strip()
            order = next(
                (
                    candidate for candidate in orders
                    if str(candidate.get("client_order_key") or "").strip() == order_key
                ),
                {},
            )
            try:
                target_qty = int(
                    order.get("qty")
                    or order.get("qty_requested")
                    or order.get("qty_filled")
                    or 0
                )
            except (TypeError, ValueError, OverflowError):
                target_qty = 0
            if (
                order_key
                and target_qty > 0
                and actual_fill_qty_by_key.get(order_key, 0) >= target_qty
            ):
                stale_pending_exit_stage_count += 1
    claim_health_available = True
    try:
        claim_health = load_execution_claim_health()
        unresolved_actions = int(claim_health.get("unresolved_execution_actions", 0))
        duplicate_detections = int(claim_health.get("execution_claim_conflicts", 0))
    except Exception:
        unresolved_actions = 0
        duplicate_detections = 0
        claim_health_available = False
    origin_breakdown_available = False
    origin_health: dict = {}
    if claim_health_available:
        try:
            origin_health = load_execution_claim_origin_diagnostics(trade_date)
            # The aggregate totals must agree within a consistent snapshot.
            # A concurrent order update may race the two read-only queries;
            # in that case flag the detail as unavailable, never clear totals.
            if (int(origin_health.get("unresolved_execution_actions", -1))
                    == unresolved_actions
                    and int(origin_health.get("execution_claim_conflicts", -1))
                    == duplicate_detections):
                origin_breakdown_available = True
        except Exception as exc:
            logger.warning(
                "[US_CLOSE][CLAIM_ORIGIN_DIAGNOSTICS_UNAVAILABLE] error_type=%s",
                type(exc).__name__,
            )
    return {
        "available": journal_available and claim_health_available,
        "journal_available": journal_available,
        "execution_claim_health_available": claim_health_available,
        "recovery_health_error_count": int(not journal_available) + int(not claim_health_available),
        "unresolved_execution_actions": unresolved_actions,
        "unattributed_broker_fills": len(unattributed),
        "broker_fill_rebound_success_count": successful_rebounds,
        "broker_fill_rebound_failure_count": failed_rebounds,
        "duplicate_semantic_submit_detection_count": duplicate_detections,
        # Source trade date of claim, NOT occurrence date of a conflict.
        # Null means this optional diagnostic was not proven; the original
        # global unresolved/conflict totals remain fatal and unchanged.
        "execution_claim_source_date_breakdown_available": origin_breakdown_available,
        **{
            name: int(origin_health.get(name, 0)) if origin_breakdown_available else None
            for name in (
                "unresolved_source_date_current",
                "unresolved_source_date_prior",
                "unresolved_source_date_other_or_unknown",
                "claim_conflicts_source_date_current",
                "claim_conflicts_source_date_prior",
                "claim_conflicts_source_date_other_or_unknown",
            )
        },
        "broker_local_cumulative_fill_mismatch_count": cumulative_mismatches,
        "filled_sell_missing_cost_basis_count": len(missing_sell_cost_basis_keys),
        "stale_pending_exit_stage_after_fill_count": stale_pending_exit_stage_count,
        "closed_lifecycle_open_state_count": closed_lifecycle_open_state_count,
    }


def _epoch_enforced() -> bool:
    from trader.db.trading_epoch import trading_epoch_enforced
    return trading_epoch_enforced()


def _active_us_epoch(bind: Any | None = None, *, required: bool | None = None) -> str | None:
    """Resolve the current account generation without importing KR repositories."""
    if required is None:
        required = _epoch_enforced()
    try:
        from trader.account_state import get_account_key, resolve_env_name
        from trader.db.trading_epoch import active_trading_epoch_id
        env = resolve_env_name()
        account_id = get_account_key(env=env)
        target = bind or _get_engine_or_none()
        if target is None:
            if required:
                raise RuntimeError("ACTIVE_TRADING_EPOCH_DB_UNAVAILABLE")
            return None
        return active_trading_epoch_id(
            target, env=env, account_id=account_id, required=bool(required)
        )
    except Exception:
        if required:
            raise
        return None


def _us_state_epoch_id(bind: Any | None = None) -> str:
    return str(_active_us_epoch(bind) or "legacy-unscoped-0052")


def _assert_us_order_epoch(order: dict, active_epoch_id: str | None) -> str | None:
    order_epoch = order.get("trading_epoch_id")
    if active_epoch_id is not None and str(order_epoch or "") != str(active_epoch_id):
        raise RuntimeError(
            f"US_ORDER_TRADING_EPOCH_MISMATCH order_epoch={order_epoch!r} active_epoch={active_epoch_id!r}"
        )
    return str(order_epoch) if order_epoch not in (None, "") else None


def _json_param(val: Any) -> str:
    """JSONB 파라미터를 JSON 문자열로 직렬화."""
    return json.dumps(val or {}, ensure_ascii=False, default=str)


def _today() -> str:
    return date.today().isoformat()


# ---------------------------------------------------------------------------
# Watchlist
# ---------------------------------------------------------------------------

def save_us_watchlist(entries: list[dict], trade_date: str | None = None) -> int:
    """us_watchlist 저장. schema: trade_date, symbol, exchange, strategy, score, meta"""
    td = trade_date or _today()
    engine = _get_engine_or_none()
    if engine is None:
        for e in entries:
            _MEM_WATCHLIST.append({**e, "trade_date": td})
        logger.info("[US_WATCHLIST][SAVE] count=%d (in-memory)", len(entries))
        return len(entries)
    count = 0
    try:
        with engine.begin() as conn:
            for e in entries:
                conn.execute(
                    text("""
                        INSERT INTO us_watchlist (trade_date, symbol, exchange, strategy, score, meta)
                        VALUES (:td, :symbol, :exchange, :strategy, :score, CAST(:meta AS jsonb))
                        ON CONFLICT (trade_date, symbol, strategy) DO UPDATE
                            SET score=EXCLUDED.score, meta=EXCLUDED.meta
                    """),
                    {
                        "td": td,
                        "symbol": e.get("symbol"),
                        "exchange": e.get("exchange", "NASDAQ"),
                        "strategy": e.get("strategy", "us_pb1"),
                        "score": e.get("score"),
                        "meta": _json_param(_merge_us_daily_metrics_meta(e)),
                    },
                )
                count += 1
    except Exception as exc:
        logger.error("[US_WATCHLIST][ERROR] %s", exc)
    logger.info("[US_WATCHLIST][SAVE] count=%d (db)", count)
    return count


# ---------------------------------------------------------------------------
# Order Intents
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# US_STANDARD BUY re-evaluation (practice ENFORCE): fail-closed proof of UNSENT
# ---------------------------------------------------------------------------

def _us_standard_buy_retry_evidence(
    prior_intents: list[dict],
    *,
    broker_order_present: bool,
    attempts_by_key: dict[str, list[dict]],
) -> tuple[bool, str]:
    """Only an *authoritatively proven pre-HTTP abort* may get a fresh key.

    No submitted/unknown attempt, absent evidence, or broker order can be
    promoted into another BUY simply by changing a client_order_key.
    """
    if broker_order_present:
        return False, "US_BUY_RETRY_BROKER_ORDER_EXISTS"
    if not prior_intents:
        return True, "FIRST_DECISION"
    for prior in prior_intents:
        key = str(prior.get("client_order_key") or "")
        attempts = attempts_by_key.get(key) or []
        if not key or not attempts:
            return False, "US_BUY_RETRY_PREVIOUS_ATTEMPT_UNVERIFIED"
        if any(
            str(a.get("attempt_state") or "") != "ABANDONED_PRE_SUBMIT"
            or a.get("authoritative") is not True
            for a in attempts
        ):
            return False, "US_BUY_RETRY_PREVIOUS_ATTEMPT_UNVERIFIED"
    return True, "ALL_PRIOR_ATTEMPTS_PROVEN_UNSENT"


def resolve_us_standard_new_buy_key(
    *, symbol: str, trade_date: str, base_key: str, decision_id: str,
) -> dict:
    """Resolve an immutable BUY decision identity, never mutate old contracts.

    This function only executes for approved practice live-clock timing.
    It reads the complete symbol/day/epoch ledger, rather than using only
    us_orders keys: an unsent intent exists in us_order_intents but not orders.
    """
    from hashlib import sha256
    symbol = str(symbol or "").strip().upper()
    if not symbol or not trade_date or not base_key or not decision_id:
        return {"allowed": False, "reason": "US_BUY_RETRY_IDENTITY_MISSING"}
    engine = _get_engine_or_none()
    if engine is None:
        return {"allowed": False, "reason": "US_BUY_RETRY_LEDGER_UNAVAILABLE"}
    try:
        with engine.begin() as conn:
            epoch_id = _active_us_epoch(conn)
            if not epoch_id:
                return {"allowed": False, "reason": "US_BUY_RETRY_EPOCH_UNVERIFIED"}
            params = {"td": trade_date, "symbol": symbol, "epoch": str(epoch_id)}
            # Rows are locked during the evidence read, but cross-process
            # submission protection still belongs to the canonical claim and
            # account reservation gate after this lookup.
            prior_intents = [
                dict(row) for row in conn.execute(text("""
                    SELECT client_order_key, status FROM us_order_intents
                    WHERE trade_date=:td AND UPPER(symbol)=:symbol AND UPPER(side)='BUY'
                      AND trading_epoch_id=:epoch
                    FOR UPDATE
                """), params).mappings().all()
            ]
            order_present = conn.execute(text("""
                SELECT 1 FROM us_orders
                WHERE trade_date=:td AND UPPER(symbol)=:symbol AND UPPER(side)='BUY'
                  AND trading_epoch_id=:epoch
                LIMIT 1
            """), params).first() is not None
            attempts_by_key: dict[str, list[dict]] = {}
            for prior in prior_intents:
                key = str(prior["client_order_key"])
                attempts_by_key[key] = [
                    dict(row) for row in conn.execute(text("""
                        SELECT attempt_state, authoritative
                        FROM us_execution_attempts WHERE client_order_key=:cok
                    """), {"cok": key}).mappings().all()
                ]
            allowed, reason = _us_standard_buy_retry_evidence(
                prior_intents, broker_order_present=order_present,
                attempts_by_key=attempts_by_key,
            )
            if not allowed:
                return {"allowed": False, "reason": reason}
            if not prior_intents:
                return {"allowed": True, "key": base_key, "reason": reason}
            # A fresh independent signal after an authoritative pre-submit
            # abort needs its own signed provenance and immutable DB row.
            retry_key = sha256(
                f"US_STANDARD|{symbol}|{trade_date}|{decision_id}".encode()
            ).hexdigest()[:24]
            known_keys = {str(row["client_order_key"]) for row in prior_intents}
            if retry_key in known_keys or retry_key == base_key:
                return {"allowed": False, "reason": "US_BUY_RETRY_DECISION_ALREADY_SEEN"}
            return {"allowed": True, "key": retry_key, "reason": reason}
    except Exception as exc:
        logger.error("[US_ENTRY][SAFE_RETRY_CHECK_FAILED] symbol=%s type=%s", symbol, type(exc).__name__)
        return {"allowed": False, "reason": "US_BUY_RETRY_LEDGER_UNAVAILABLE"}


def save_order_intent(intent: dict, trade_date: str | None = None) -> bool:
    """us_order_intents 저장. schema: trade_date, client_order_key, symbol, exchange,
    side, qty, limit_price_usd, notional_usd, strategy, status, meta"""
    td = trade_date or _today()
    from trader.us.execution.order_identity import assert_same_identity, valid_identity
    if not valid_identity(intent.get("client_order_key")):
        logger.critical("[US_INTEGRITY][INVALID_ORDER_IDENTITY] store=us_order_intents")
        return False
    intent = dict(intent)
    intent_meta = _parse_json_meta(intent.get("meta"))
    standard_buy = bool(
        str(intent.get("side") or "BUY").upper() == "BUY"
        and str(intent.get("strategy_owner") or intent_meta.get("strategy_owner") or "US_STANDARD").upper() != "TQQQ_INFINITE"
    )
    if standard_buy:
        policy_contract = _ensure_us_entry_policy_contract(intent_meta, intent)
        intent_meta.update(policy_contract)
        intent["meta"] = intent_meta
        # The original BUY intent is the earliest durable, immutable source
        # of the sell-management contract.  A digest string alone is not a
        # contract and cannot later reconstruct v2/v3 thresholds.
        from trader.us.entry_exit_contract import verify_us_entry_exit_contract
        frozen = intent_meta.get("entry_exit_contract")
        if (
            not isinstance(frozen, dict)
            or not verify_us_entry_exit_contract(frozen)
            or intent_meta.get("entry_exit_contract_sha256") != frozen.get("sha256")
            or intent_meta.get("entry_exit_contract_version") != frozen.get("version")
        ):
            logger.critical("[US_INTENT][BUY_CONTRACT_NOT_DURABLE] key=%s", intent.get("client_order_key"))
            return False
    engine = _get_engine_or_none()
    if engine is None:
        for existing in _MEM_INTENTS:
            if existing.get("client_order_key") == intent.get("client_order_key"):
                assert_same_identity(existing, {**intent, "trade_date": td})
                if standard_buy:
                    existing_meta = _parse_json_meta(existing.get("meta"))
                    if existing_meta.get("entry_policy_contract_sha256") != intent_meta.get("entry_policy_contract_sha256"):
                        logger.critical("[US_INTEGRITY][BUY_POLICY_CONTRACT_MISMATCH] key=%s", intent.get("client_order_key"))
                        return False
                    if (
                        existing_meta.get("entry_exit_contract_sha256") != intent_meta.get("entry_exit_contract_sha256")
                        or existing_meta.get("entry_exit_contract") != intent_meta.get("entry_exit_contract")
                    ):
                        logger.critical("[US_INTEGRITY][BUY_ENTRY_EXIT_CONTRACT_MISMATCH] key=%s", intent.get("client_order_key"))
                        return False
                return True
        _MEM_INTENTS.append({**intent, "trade_date": td, "status": "PENDING"})
        return True
    try:
        with engine.begin() as conn:
            trading_epoch_id = _active_us_epoch(conn)
            existing_result = conn.execute(
                text("SELECT * FROM us_order_intents WHERE client_order_key=:cok FOR UPDATE"),
                {"cok": intent.get("client_order_key")},
            )
            existing_row = existing_result.fetchone()
            existing_intent = (
                dict(existing_row._mapping)
                if existing_row is not None and hasattr(existing_row, "_mapping")
                else (dict(existing_row) if existing_row is not None else None)
            )
            incoming_identity = {
                **intent,
                "trade_date": td,
                "trading_epoch_id": trading_epoch_id,
                "meta": {**intent_meta, "trading_epoch_id": trading_epoch_id} if trading_epoch_id else intent_meta,
            }
            if existing_intent:
                assert_same_identity(dict(existing_intent), incoming_identity)
                if intent.get("portfolio_epoch_id"):
                    from trader.us.execution.recovery_identity import assert_recovery_scope
                    assert_recovery_scope(
                        existing_intent, intent,
                        original_meta=_parse_json_meta(existing_intent.get("meta")),
                        current_meta=intent_meta,
                    )
            intent_meta_to_store = {
                **intent_meta,
                **{field: intent.get(field) for field in (
                    "strategy_owner", "strategy_name", "strategy_version", "sleeve_id"
                ) if intent.get(field) is not None},
                "env": str(intent.get("env") or os.getenv("KIS_ENV") or os.getenv("STRATEGY_ENV") or "unknown").lower(),
            }
            params = {
                "td": td,
                "cok": intent.get("client_order_key"),
                "symbol": intent.get("symbol"),
                "exchange": intent.get("exchange", "NASDAQ"),
                "side": intent.get("side", "BUY"),
                "qty": int(intent.get("qty", 0)),
                "limit_price_usd": intent.get("limit_price_usd") or intent.get("limit_price"),
                "notional_usd": intent.get("notional_usd"),
                "strategy": intent.get("strategy", "us_pb1"),
                "status": "PENDING",
            }
            if trading_epoch_id:
                intent_meta_to_store["trading_epoch_id"] = trading_epoch_id
                params["trading_epoch_id"] = trading_epoch_id
                sql = """
                    INSERT INTO us_order_intents
                        (trade_date, client_order_key, symbol, exchange, side, qty,
                         limit_price_usd, notional_usd, strategy, status, trading_epoch_id, meta)
                    VALUES (:td, :cok, :symbol, :exchange, :side, :qty,
                            :limit_price_usd, :notional_usd, :strategy, :status, :trading_epoch_id,
                            CAST(:meta AS jsonb))
                    ON CONFLICT (client_order_key) DO NOTHING
                """
            else:
                sql = """
                    INSERT INTO us_order_intents
                        (trade_date, client_order_key, symbol, exchange, side, qty,
                         limit_price_usd, notional_usd, strategy, status, meta)
                    VALUES (:td, :cok, :symbol, :exchange, :side, :qty,
                            :limit_price_usd, :notional_usd, :strategy, :status,
                            CAST(:meta AS jsonb))
                    ON CONFLICT (client_order_key) DO NOTHING
                """
            if intent.get("portfolio_epoch_id"):
                # A pre-migration WSL process must FAIL CLOSED instead of
                # silently persisting a narrower historical identity.
                from trader.us.execution.recovery_identity import USRecoveryIdentityError
                scope_hash = str(intent.get("broker_account_hash") or "")
                portfolio = str(intent.get("portfolio_epoch_id") or "")
                cycle = str(intent.get("position_cycle_id") or "")
                supplied_epoch = str(intent.get("trading_epoch_id") or "")
                if not all((scope_hash, portfolio, cycle, trading_epoch_id)) or supplied_epoch != str(trading_epoch_id):
                    raise USRecoveryIdentityError("US_INTENT_RECOVERY_SCOPE_UNVERIFIED")
                if not sql.count("trading_epoch_id, meta)")==1:
                    raise USRecoveryIdentityError("US_INTENT_EPOCH_REQUIRED")
                sql = sql.replace(
                    "trading_epoch_id, meta)",
                    "trading_epoch_id, account_id, portfolio_epoch_id, position_cycle_id, meta)",
                ).replace(
                    ":trading_epoch_id,\n                            CAST(:meta",
                    ":trading_epoch_id, :account_id, :portfolio_epoch_id, :position_cycle_id,\n                            CAST(:meta",
                )
                params.update({
                    "account_id": scope_hash, "portfolio_epoch_id": portfolio,
                    "position_cycle_id": cycle,
                })
                intent_meta_to_store.update({
                    "broker_account_hash": scope_hash,
                    "portfolio_epoch_id": portfolio, "position_cycle_id": cycle,
                    "position_lifecycle_id": cycle,
                })
            # P0 BUY original identity: the native armed US path must
            # persist the exact Claim-scoped account hash in the first
            # durable intent, not solely in later attempt/outbox rows.
            # Historical NULL fields stay immutable; no backfill here.
            native_buy_scope = None
            if (
                str(intent.get("side") or "BUY").upper() == "BUY"
                and os.getenv("WSL_RUN_MARKET", "").upper() == "US"
                and os.getenv("KIS_ENV", "").strip().lower() == "practice"
                and os.getenv("US_ORDER_ARMED", "0").strip().lower()
                    in {"1", "true", "yes", "on"}
            ):
                native_buy_scope = _us_execution_claim_scope()
                if (
                    native_buy_scope.get("env") != "practice"
                    or native_buy_scope.get("market") != "US"
                    or str(native_buy_scope.get("trading_epoch_id") or "")
                        != str(trading_epoch_id or "")
                    or not native_buy_scope.get("account_id")
                    or not trading_epoch_id
                ):
                    raise RuntimeError("US_BUY_INTENT_CLAIM_SCOPE_NOT_VERIFIED")
                account_hash = str(native_buy_scope["account_id"])
                supplied = str(
                    intent.get("broker_account_hash")
                    or intent_meta_to_store.get("broker_account_hash") or ""
                )
                if supplied and supplied != account_hash:
                    raise RuntimeError("US_BUY_INTENT_ACCOUNT_SCOPE_CONFLICT")
                if "account_id" in params:
                    if str(params["account_id"]) != account_hash:
                        raise RuntimeError("US_BUY_INTENT_ACCOUNT_ID_CONFLICT")
                else:
                    if sql.count("trading_epoch_id, meta)") != 1:
                        raise RuntimeError("US_BUY_INTENT_EPOCH_INSERT_UNVERIFIED")
                    sql = sql.replace(
                        "trading_epoch_id, meta)",
                        "trading_epoch_id, account_id, meta)",
                    ).replace(
                        ":trading_epoch_id,\n                            CAST(:meta",
                        ":trading_epoch_id, :account_id,\n                            CAST(:meta",
                    )
                    params["account_id"] = account_hash
                intent_meta_to_store["broker_account_hash"] = account_hash
            params["meta"] = _json_param(intent_meta_to_store)
            conn.execute(text(sql), params)
            if native_buy_scope is not None:
                stored_account = conn.execute(text("""
                    SELECT account_id FROM us_order_intents
                     WHERE client_order_key=:cok AND trade_date=:td
                       AND symbol=:symbol AND side='BUY'
                       AND trading_epoch_id=:epoch
                """), {
                    "cok": intent.get("client_order_key"), "td": td,
                    "symbol": intent.get("symbol"), "epoch": trading_epoch_id,
                }).scalar_one_or_none()
                if str(stored_account or "") != str(native_buy_scope["account_id"]):
                    raise RuntimeError("US_BUY_INTENT_ACCOUNT_NOT_DURABLE_ROLLBACK")
            if standard_buy:
                persisted = conn.execute(
                    text("SELECT meta FROM us_order_intents WHERE client_order_key=:cok"),
                    {"cok": intent.get("client_order_key")},
                ).mappings().first()
                persisted_meta = _parse_json_meta((persisted or {}).get("meta"))
                if persisted_meta.get("entry_policy_contract_sha256") != intent_meta.get("entry_policy_contract_sha256"):
                    raise ValueError("US_BUY_POLICY_CONTRACT_PERSISTENCE_MISMATCH")
                if (
                    persisted_meta.get("entry_exit_contract_sha256") != intent_meta.get("entry_exit_contract_sha256")
                    or persisted_meta.get("entry_exit_contract_version") != intent_meta.get("entry_exit_contract_version")
                    or persisted_meta.get("entry_exit_contract") != intent_meta.get("entry_exit_contract")
                    or not verify_us_entry_exit_contract(persisted_meta.get("entry_exit_contract"))
                ):
                    raise ValueError("US_BUY_ENTRY_EXIT_CONTRACT_PERSISTENCE_MISMATCH")
                for attr in ("strategy_owner", "strategy_name", "strategy_version", "sleeve_id"):
                    original = intent_meta_to_store.get(attr)
                    if original not in (None, "") and persisted_meta.get(attr) != original:
                        raise ValueError("US_BUY_STRATEGY_ATTRIBUTION_PERSISTENCE_MISMATCH")
        return True
    except Exception as exc:
        logger.error("[US_INTENT][SAVE][ERROR] %s", exc)
        return False


def finalize_us_buy_intent_pre_submit(intent: dict, *, trade_date: str) -> bool:
    """Freeze the executable BUY quantity while the original intent is PRE_IO.

    The initial BUY intent stores the immutable V2/V3 sell contract before
    risk/cash checks.  Risk caps or fresh KIS orderable cash may subsequently
    *reduce* the executable quantity.  Leaving the original qty in the intent
    makes original intent/order/native-fill strict identity checks fail.

    This is a one-way, in-transaction PENDING amendment to execution economics,
    NOT a replacement of BUY strategy, contract, account or cycle.  Never
    amend once a claim/attempt or us_orders row might imply broker POST.
    """
    from trader.us.execution.order_identity import valid_identity
    from trader.us.entry_exit_contract import verify_us_entry_exit_contract

    key = str(intent.get("client_order_key") or "")
    sym = str(intent.get("symbol") or "").upper()
    side = str(intent.get("side") or "").upper()
    final_qty = intent.get("qty")
    px = intent.get("limit_price") or intent.get("limit_price_usd") or intent.get("order_price")
    try:
        if (
            not valid_identity(key) or not sym or side != "BUY"
            or type(final_qty) is not int or final_qty <= 0
            or not trade_date
        ):
            return False
        executable_notional = float(intent.get("notional_usd") or 0)
        if not (0 < executable_notional < 1e12):
            return False
    except (TypeError, ValueError, OverflowError):
        return False
    supplied_meta = _parse_json_meta(intent.get("meta"))
    owner = str(intent.get("strategy_owner") or supplied_meta.get("strategy_owner") or "").upper()
    if owner not in {"US_STANDARD", "TQQQ_INFINITE"}:
        return False
    original_contract = supplied_meta.get("entry_exit_contract")
    if owner == "US_STANDARD" and (
        not isinstance(original_contract, dict)
        or not verify_us_entry_exit_contract(original_contract)
        or str(supplied_meta.get("entry_exit_contract_sha256") or "") != original_contract["sha256"]
    ):
        return False

    def acceptable(row: dict) -> bool:
        meta = _parse_json_meta(row.get("meta"))
        previous = meta.get("execution_qty_finalization")
        previous = previous if isinstance(previous, dict) else {}
        try:
            current_qty = int(row["qty"])
        except (KeyError, TypeError, ValueError, OverflowError):
            return False
        row_date = str(row.get("trade_date") or "")[:10]
        if (
            row_date != str(trade_date)[:10]
            or str(row.get("symbol") or "").upper() != sym
            or str(row.get("side") or "").upper() != "BUY"
            or str(row.get("status") or "").upper() != "PENDING"
            or final_qty > current_qty
            or str(meta.get("strategy_owner") or "").upper() != owner
            or (previous and int(previous.get("final_qty") or 0) != final_qty)
        ):
            return False
        if owner == "US_STANDARD" and (
            meta.get("entry_exit_contract") != original_contract
            or meta.get("entry_exit_contract_sha256") != original_contract["sha256"]
        ):
            return False
        return True

    engine = _get_engine_or_none()
    if engine is None:
        matches = [row for row in _MEM_INTENTS if row.get("client_order_key") == key]
        if len(matches) != 1 or not acceptable(matches[0]):
            return False
        row = matches[0]
        row_meta = _parse_json_meta(row.get("meta"))
        origin_qty = int(row_meta.get("execution_qty_finalization", {}).get("original_qty") or row["qty"])
        row["qty"] = final_qty
        row["notional_usd"] = executable_notional
        row_meta["execution_qty_finalization"] = {
            "original_qty": origin_qty,
            "final_qty": final_qty,
            "reason": "PRE_HTTP_RISK_OR_CASH_RESIZE",
        }
        row["meta"] = row_meta
        return True

    try:
        with engine.begin() as conn:
            active_epoch = _active_us_epoch(conn)
            raw = conn.execute(text("""
                SELECT trade_date,client_order_key,symbol,side,qty,notional_usd,
                       status,trading_epoch_id,meta
                  FROM us_order_intents WHERE client_order_key=:key FOR UPDATE
            """), {"key": key}).mappings().all()
            if len(raw) != 1:
                raise RuntimeError("US_BUY_FINALIZE_INTENT_NOT_UNIQUE")
            row = dict(raw[0])
            if (
                not acceptable(row)
                or (active_epoch and str(row.get("trading_epoch_id") or "") != str(active_epoch))
            ):
                raise RuntimeError("US_BUY_FINALIZE_SCOPE_OR_CONTRACT_MISMATCH")
            # Absolute proof that the broker boundary was not approached.
            # Even a PRE_IO attempt is a durable claim which must not be
            # silently rewritten by a later tick or duplicate invocation.
            attempt_count = conn.execute(text("""
                SELECT
                  (SELECT COUNT(*) FROM us_execution_attempts
                    WHERE client_order_key=:key)
                  + (SELECT COUNT(*) FROM us_orders
                    WHERE client_order_key=:key)
            """), {"key": key}).scalar()
            if attempt_count is None or int(attempt_count) != 0:
                raise RuntimeError("US_BUY_FINALIZE_ATTEMPT_ALREADY_EXISTS")
            persisted = _parse_json_meta(row.get("meta"))
            previous = persisted.get("execution_qty_finalization")
            original_qty = (
                int(previous["original_qty"])
                if isinstance(previous, dict) and previous.get("original_qty") is not None
                else int(row["qty"])
            )
            details = {
                "original_qty": original_qty, "final_qty": final_qty,
                "reason": "PRE_HTTP_RISK_OR_CASH_RESIZE",
            }
            result = conn.execute(text("""
                UPDATE us_order_intents
                   SET qty=:final_qty,notional_usd=:notional,
                       meta=jsonb_set(COALESCE(meta, '{}'::jsonb),
                           '{execution_qty_finalization}', CAST(:details AS jsonb), true)
                 WHERE client_order_key=:key AND status='PENDING'
                   AND trade_date=:td AND symbol=:symbol AND side='BUY'
                   AND qty>=:final_qty
                   AND trading_epoch_id IS NOT DISTINCT FROM :epoch
                 RETURNING qty, notional_usd,
                     meta->>'entry_exit_contract_sha256' AS original_contract_sha
            """), {
                "key": key, "final_qty": final_qty, "notional": executable_notional,
                "details": _json_param(details), "td": trade_date, "symbol": sym,
                "epoch": row.get("trading_epoch_id"),
            }).mappings().first()
            if not result or int(result["qty"]) != final_qty:
                raise RuntimeError("US_BUY_FINALIZE_DB_READBACK_FAILED")
            if owner == "US_STANDARD" and (
                str(result.get("original_contract_sha") or "") != original_contract["sha256"]
            ):
                raise RuntimeError("US_BUY_FINALIZE_ORIGINAL_CONTRACT_CHANGED")
        return True
    except Exception as exc:
        logger.error("[US_BUY][PRE_HTTP_QTY_FINALIZE][FENCED] symbol=%s error=%s", sym, type(exc).__name__)
        return False


def load_open_order_intents(trade_date: str | None = None) -> list[dict]:
    td = trade_date or _today()
    engine = _get_engine_or_none()
    if engine is None:
        return [i for i in _MEM_INTENTS if i.get("trade_date") == td and i.get("status") == "PENDING"]
    try:
        with engine.begin() as conn:
            trading_epoch_id = _active_us_epoch(conn)
            sql = "SELECT * FROM us_order_intents WHERE trade_date=:td AND status='PENDING'"
            params = {"td": td}
            if trading_epoch_id:
                sql += " AND trading_epoch_id=:trading_epoch_id"
                params["trading_epoch_id"] = trading_epoch_id
            rows = conn.execute(text(sql), params)
            return [dict(r._mapping) for r in rows]
    except Exception as exc:
        logger.error("[US_INTENT][LOAD][ERROR] %s", exc)
        return []



def close_proven_unsent_us_buy_intent(
    *, client_order_key: str, attempt_id: str, trade_date: str,
    failure_code: str,
) -> bool:
    """Terminalize only the SAME authenticated, durably proven pre-I/O BUY.

    Claim release precedes this call; if that or the journal write failed,
    keep PENDING and fail closed. Old ACK/OPEN/fill evidence wins, never
    transition a submitted attempt to BLOCKED. No broker I/O or tick replay.
    """
    import re
    key, attempt, day = (str(client_order_key or "").strip(),
                         str(attempt_id or "").strip(),
                         str(trade_date or "").strip())
    if (not key or not attempt or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day)
            or not re.fullmatch(r"[A-Z0-9_]{1,100}", str(failure_code or ""))):
        return False
    engine = _get_engine_or_none()
    if engine is None:
        return False
    try:
        with engine.begin() as conn:
            epoch = _active_us_epoch(conn, required=True)
            params = {"key": key, "attempt": attempt, "day": day, "epoch": epoch}
            intent_row = conn.execute(text("""
                SELECT status, meta FROM us_order_intents
                WHERE client_order_key=:key AND trade_date=CAST(:day AS date)
                  AND trading_epoch_id=:epoch AND UPPER(side)='BUY'
                  FOR UPDATE
            """), params).mappings().first()
            if not intent_row:
                return False
            meta = _parse_json_meta(intent_row["meta"])
            if str(meta.get("submit_attempt_id") or "") != attempt:
                return False
            a = conn.execute(text("""
                SELECT action_key, attempt_state, authoritative
                FROM us_execution_attempts
                WHERE client_order_key=:key AND attempt_id=:attempt
                FOR UPDATE
            """), params).mappings().first()
            if (not a or a["attempt_state"] != "ABANDONED_PRE_SUBMIT"
                    or a["authoritative"] is not True):
                return False
            claim = conn.execute(text("""
                SELECT action_state, active_attempt_id FROM us_execution_claims
                WHERE action_key=:action FOR UPDATE
            """), {"action": a["action_key"]}).mappings().first()
            if (not claim or claim["active_attempt_id"] is not None
                    or claim["action_state"] in {"IN_FLIGHT", "UNCERTAIN"}):
                return False
            events = {
                str(r[0]) for r in conn.execute(text("""
                    SELECT event_type FROM us_order_events
                    WHERE trade_date=CAST(:day AS date) AND trading_epoch_id=:epoch
                      AND client_order_key=:key AND submit_attempt_id=:attempt
                """), params).all()
            }
            from trader.us.execution.order_journal import _BROKER_POSSIBLE, _PRE_IO_ABORTS
            if not events.intersection(_PRE_IO_ABORTS) or events.intersection(_BROKER_POSSIBLE):
                return False
            if conn.execute(text("""
                SELECT 1 FROM us_orders
                WHERE client_order_key=:key AND trade_date=CAST(:day AS date)
                LIMIT 1
            """), params).first() is not None:
                return False
            if str(intent_row["status"]).upper() == "BLOCKED":
                return (meta.get("pre_io_abort_attempt_id") == attempt)
            if str(intent_row["status"]).upper() != "PENDING":
                return False
            result = conn.execute(text("""
                UPDATE us_order_intents SET status='BLOCKED',
                    meta=COALESCE(meta, '{}'::jsonb) || CAST(:patch AS jsonb)
                WHERE client_order_key=:key AND trade_date=CAST(:day AS date)
                  AND trading_epoch_id=:epoch AND status='PENDING'
            """), {**params, "patch": _json_param({
                "pre_io_abort_attempt_id": attempt,
                "pre_io_abort_code": failure_code,
                "pre_io_abort_stage": "BEFORE_KIS_HTTP",
            })})
            return result.rowcount == 1
    except Exception as exc:
        logger.error("[US_INTENT][PROVEN_UNSENT_CLOSE_FAILED] error_type=%s",
                     type(exc).__name__)
        return False


def mark_order_intent_sent(client_order_key: str) -> None:
    engine = _get_engine_or_none()
    if engine is None:
        for i in _MEM_INTENTS:
            if i.get("client_order_key") == client_order_key:
                i["status"] = "SENT"
        return
    try:
        with engine.begin() as conn:
            trading_epoch_id = _active_us_epoch(conn)
            sql = "UPDATE us_order_intents SET status='SENT' WHERE client_order_key=:cok"
            params = {"cok": client_order_key}
            if trading_epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = trading_epoch_id
            conn.execute(text(sql), params)
    except Exception as exc:
        logger.error("[US_INTENT][MARK_SENT][ERROR] %s", exc)


def mark_order_intent_blocked(client_order_key: str, reason: str = "") -> None:
    engine = _get_engine_or_none()
    if engine is None:
        for i in _MEM_INTENTS:
            if i.get("client_order_key") == client_order_key:
                i["status"] = "BLOCKED"
                i["block_reason"] = reason
        return
    try:
        with engine.begin() as conn:
            trading_epoch_id = _active_us_epoch(conn)
            sql = "UPDATE us_order_intents SET status='BLOCKED' WHERE client_order_key=:cok"
            params = {"cok": client_order_key}
            if trading_epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = trading_epoch_id
            conn.execute(text(sql), params)
    except Exception as exc:
        logger.error("[US_INTENT][MARK_BLOCKED][ERROR] %s", exc)


def mark_order_intent_rejected(client_order_key: str, reason: str = "") -> None:
    engine = _get_engine_or_none()
    if engine is None:
        for i in _MEM_INTENTS:
            if i.get("client_order_key") == client_order_key:
                i["status"] = "REJECTED"
                i["reject_reason"] = reason
        return
    try:
        with engine.begin() as conn:
            trading_epoch_id = _active_us_epoch(conn)
            sql = "UPDATE us_order_intents SET status='REJECTED' WHERE client_order_key=:cok"
            params = {"cok": client_order_key}
            if trading_epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = trading_epoch_id
            conn.execute(text(sql), params)
    except Exception as exc:
        logger.error("[US_INTENT][MARK_REJECTED][ERROR] %s", exc)


def mark_order_intent_dry_run(client_order_key: str) -> None:
    """Mark order intent as DRY_RUN (not SENT, to distinguish from real orders)."""
    engine = _get_engine_or_none()
    if engine is None:
        for i in _MEM_INTENTS:
            if i.get("client_order_key") == client_order_key:
                i["status"] = "DRY_RUN"
        return
    try:
        with engine.begin() as conn:
            trading_epoch_id = _active_us_epoch(conn)
            sql = "UPDATE us_order_intents SET status='DRY_RUN' WHERE client_order_key=:cok"
            params = {"cok": client_order_key}
            if trading_epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = trading_epoch_id
            conn.execute(text(sql), params)
    except Exception as exc:
        logger.error("[US_INTENT][MARK_DRY_RUN][ERROR] %s", exc)


# ---------------------------------------------------------------------------
# Orders — schema: trade_date, client_order_key, symbol, exchange, side,
#                  qty_requested, qty_filled, avg_price_usd, order_no,
#                  status, dry_run, committed_notional_usd, env, meta
# 금지 컬럼: qty, order_type, limit_price_usd, notional_usd, raw_response
# ---------------------------------------------------------------------------

def _upsert_order(conn: Any, td: str, row: dict) -> None:
    from trader.us.execution.order_identity import assert_same_identity, require_identity
    require_identity(row.get("client_order_key"))
    trading_epoch_id = row.get("trading_epoch_id") or _active_us_epoch(conn)
    order_scope_meta = _parse_json_meta(row.get("meta"))
    portfolio_epoch_id = str(order_scope_meta.get("portfolio_epoch_id") or row.get("portfolio_epoch_id") or "")
    position_cycle_id = str(order_scope_meta.get("position_cycle_id") or row.get("position_cycle_id") or "")
    account_hash = str(order_scope_meta.get("broker_account_hash") or row.get("account_id") or "")
    scoped = bool(portfolio_epoch_id)
    if scoped and not (account_hash and position_cycle_id and trading_epoch_id
                       and str(order_scope_meta.get("trading_epoch_id") or trading_epoch_id) == str(trading_epoch_id)):
        raise RuntimeError("US_ORDER_ORIGINAL_PORTFOLIO_SCOPE_UNVERIFIED")
    incoming_identity = {**row, "trade_date": td, "trading_epoch_id": trading_epoch_id}
    existing = conn.execute(text("SELECT * FROM us_orders WHERE client_order_key=:cok FOR UPDATE"), {"cok": row["client_order_key"]}).fetchone()
    if existing:
        assert_same_identity(dict(existing._mapping), incoming_identity)
        if scoped:
            from trader.us.execution.recovery_identity import assert_recovery_scope
            assert_recovery_scope(
                dict(existing._mapping),
                {**row, "trading_epoch_id": trading_epoch_id,
                 "portfolio_epoch_id": portfolio_epoch_id,
                 "position_cycle_id": position_cycle_id,
                 "broker_account_hash": account_hash},
                original_meta=_parse_json_meta(existing._mapping.get("meta")),
                current_meta=order_scope_meta,
            )
    order_no = str(row.get("order_no") or "").strip()
    if order_no:
        broker_sql = """SELECT * FROM us_orders
                        WHERE trade_date=:td AND order_no=:ono AND env=:env
                          AND trading_epoch_id IS NOT DISTINCT FROM :epoch"""
        broker_params = {"td": td, "ono": order_no, "env": row.get("env"),
                         "epoch": trading_epoch_id}
        if scoped:
            broker_sql += " AND account_id=:account_hash"
            broker_params["account_hash"] = account_hash
        broker_existing = conn.execute(
            text(broker_sql + " FOR UPDATE"), broker_params,
        ).fetchone()
        if broker_existing:
            assert_same_identity(dict(broker_existing._mapping), incoming_identity)
    params = {
        "td": td,
        "cok": row["client_order_key"],
        "symbol": row["symbol"],
        "exchange": row.get("exchange", "NASDAQ"),
        "side": row["side"],
        "qty_requested": row["qty_requested"],
        "qty_filled": row.get("qty_filled", 0),
        "avg_price_usd": row.get("avg_price_usd"),
        "order_no": row.get("order_no", ""),
        "status": row["status"],
        "dry_run": bool(row.get("dry_run", False)),
        "committed_notional_usd": row.get("committed_notional_usd"),
        "env": row.get("env"),
    }
    order_meta = _parse_json_meta(row.get("meta"))
    if trading_epoch_id:
        order_meta["trading_epoch_id"] = trading_epoch_id
        params["trading_epoch_id"] = trading_epoch_id
        sql = """
            INSERT INTO us_orders
                (trade_date, client_order_key, symbol, exchange, side,
                 qty_requested, qty_filled, avg_price_usd, order_no,
                 status, dry_run, committed_notional_usd, env, trading_epoch_id, meta)
            VALUES (:td, :cok, :symbol, :exchange, :side,
                    :qty_requested, :qty_filled, :avg_price_usd, :order_no,
                    :status, :dry_run, :committed_notional_usd, :env, :trading_epoch_id, CAST(:meta AS jsonb))
            ON CONFLICT (client_order_key) DO UPDATE
                SET qty_filled    =GREATEST(us_orders.qty_filled, EXCLUDED.qty_filled),
                    avg_price_usd =EXCLUDED.avg_price_usd,
                    order_no      =EXCLUDED.order_no,
                    status        =CASE
                        WHEN us_orders.status IN ('FILLED','CANCELLED','REJECTED','EXPIRED')
                             AND EXCLUDED.status NOT IN ('FILLED','CANCELLED','REJECTED','EXPIRED') THEN us_orders.status
                        WHEN us_orders.status='PARTIALLY_FILLED' AND EXCLUDED.status IN ('ACK','OPEN') THEN us_orders.status
                        ELSE EXCLUDED.status END,
                    dry_run       =EXCLUDED.dry_run,
                    committed_notional_usd=COALESCE(us_orders.committed_notional_usd, EXCLUDED.committed_notional_usd),
                    env           =COALESCE(NULLIF(us_orders.env, ''), EXCLUDED.env),
                    trading_epoch_id=us_orders.trading_epoch_id,
                    meta          =COALESCE(us_orders.meta, '{}'::jsonb) || EXCLUDED.meta,
                    updated_at    =NOW()
        """
    else:
        sql = """
            INSERT INTO us_orders
                (trade_date, client_order_key, symbol, exchange, side,
                 qty_requested, qty_filled, avg_price_usd, order_no,
                 status, dry_run, committed_notional_usd, env, meta)
            VALUES (:td, :cok, :symbol, :exchange, :side,
                    :qty_requested, :qty_filled, :avg_price_usd, :order_no,
                    :status, :dry_run, :committed_notional_usd, :env, CAST(:meta AS jsonb))
            ON CONFLICT (client_order_key) DO UPDATE
                SET qty_filled    =GREATEST(us_orders.qty_filled, EXCLUDED.qty_filled),
                    avg_price_usd =EXCLUDED.avg_price_usd,
                    order_no      =EXCLUDED.order_no,
                    status        =CASE
                        WHEN us_orders.status IN ('FILLED','CANCELLED','REJECTED','EXPIRED')
                             AND EXCLUDED.status NOT IN ('FILLED','CANCELLED','REJECTED','EXPIRED') THEN us_orders.status
                        WHEN us_orders.status='PARTIALLY_FILLED' AND EXCLUDED.status IN ('ACK','OPEN') THEN us_orders.status
                        ELSE EXCLUDED.status END,
                    dry_run       =EXCLUDED.dry_run,
                    committed_notional_usd=COALESCE(us_orders.committed_notional_usd, EXCLUDED.committed_notional_usd),
                    env           =COALESCE(NULLIF(us_orders.env, ''), EXCLUDED.env),
                    meta          =COALESCE(us_orders.meta, '{}'::jsonb) || EXCLUDED.meta,
                    updated_at    =NOW()
        """
    if scoped:
        # New orders MUST persist exact physical columns, never a weaker
        # meta-only fallback or a borrowed old position cycle.
        if not trading_epoch_id or "trading_epoch_id, meta)" not in sql:
            raise RuntimeError("US_ORDER_MIGRATION_0062_REQUIRED")
        sql = sql.replace(
            "trading_epoch_id, meta)",
            "trading_epoch_id, account_id, portfolio_epoch_id, position_cycle_id, meta)",
        ).replace(
            ":trading_epoch_id, CAST(:meta",
            ":trading_epoch_id, :account_id, :portfolio_epoch_id, :position_cycle_id, CAST(:meta",
        )
        params.update({
            "account_id": account_hash,
            "portfolio_epoch_id": portfolio_epoch_id,
            "position_cycle_id": position_cycle_id,
        })
        order_meta.update({
            "broker_account_hash": account_hash,
            "portfolio_epoch_id": portfolio_epoch_id,
            "position_cycle_id": position_cycle_id,
            "position_lifecycle_id": position_cycle_id,
        })
    params["meta"] = _json_param(order_meta)
    conn.execute(text(sql), params)


def append_us_order_event(event: dict, *, _conn: Any = None) -> bool:
    """Idempotently persist the authoritative order lifecycle event."""
    engine = _get_engine_or_none()
    if engine is None:
        if _conn is not None:
            raise RuntimeError("US_EXECUTION_EVENT_DB_UNAVAILABLE")
        return False
    if _conn is None:
        try:
            with engine.begin() as conn:
                return append_us_order_event(event, _conn=conn)
        except Exception as exc:
            logger.error("[US_ORDER_EVENT][DB_APPEND_FAILED] %s", exc)
            return False
    # Caller-owned transaction: failure MUST rollback Claim and DB outbox.
    conn = _conn
    active_epoch = _active_us_epoch(conn)
    payload = _parse_json_meta(event.get("payload") or {})
    params = {**event}
    original_epoch = str(event.get("trading_epoch_id") or payload.get("trading_epoch_id") or "")
    event_type = str(event.get("event_type") or "")
    if original_epoch and active_epoch and original_epoch != str(active_epoch):
        # Read-only historical evidence retains its SOURCE epoch. It is never
        # used as current order execution authority.
        if not event_type.startswith("JOURNAL_REPLAY_"):
            raise RuntimeError("US_ORDER_EVENT_ORIGINAL_TRADING_EPOCH_MISMATCH")
    trading_epoch_id = original_epoch or active_epoch
    if trading_epoch_id:
        payload["trading_epoch_id"] = trading_epoch_id
        params["trading_epoch_id"] = trading_epoch_id
        sql = """
            INSERT INTO us_order_events
            (event_id,trade_date,event_type,event_timestamp,session,session_run_id,tick_id,trading_epoch_id,
             client_order_key,submit_attempt_id,symbol,side,requested_qty,
             raw_broker_order_no,canonical_broker_order_no,position_lifecycle_id,
             profit_capture_stage,cumulative_filled_qty,payload,idempotency_key)
            VALUES (CAST(:event_id AS uuid),CAST(:trade_date AS date),:event_type,CAST(:event_timestamp AS timestamptz),
             :session,:session_run_id,:tick_id,:trading_epoch_id,:client_order_key,:submit_attempt_id,:symbol,:side,:requested_qty,
             :raw_broker_order_no,:canonical_broker_order_no,:position_lifecycle_id,
             :profit_capture_stage,:cumulative_filled_qty,CAST(:payload AS jsonb),:idempotency_key)
            ON CONFLICT (idempotency_key) DO NOTHING
        """
    else:
        sql = """
            INSERT INTO us_order_events
            (event_id,trade_date,event_type,event_timestamp,session,session_run_id,tick_id,
             client_order_key,submit_attempt_id,symbol,side,requested_qty,
             raw_broker_order_no,canonical_broker_order_no,position_lifecycle_id,
             profit_capture_stage,cumulative_filled_qty,payload,idempotency_key)
            VALUES (CAST(:event_id AS uuid),CAST(:trade_date AS date),:event_type,CAST(:event_timestamp AS timestamptz),
             :session,:session_run_id,:tick_id,:client_order_key,:submit_attempt_id,:symbol,:side,:requested_qty,
             :raw_broker_order_no,:canonical_broker_order_no,:position_lifecycle_id,
             :profit_capture_stage,:cumulative_filled_qty,CAST(:payload AS jsonb),:idempotency_key)
            ON CONFLICT (idempotency_key) DO NOTHING
        """
    portfolio_epoch_id = str(event.get("portfolio_epoch_id") or payload.get("portfolio_epoch_id") or "")
    if portfolio_epoch_id:
        account_hash = str(event.get("broker_account_hash") or payload.get("broker_account_hash") or "")
        position_cycle_id = str(event.get("position_cycle_id") or payload.get("position_cycle_id") or "")
        if not all((trading_epoch_id, account_hash, position_cycle_id)):
            raise RuntimeError("US_ORDER_EVENT_ORIGINAL_SCOPE_UNVERIFIED")
        if "trading_epoch_id,\n" not in sql:
            raise RuntimeError("US_ORDER_EVENT_MIGRATION_0062_REQUIRED")
        sql = sql.replace(
            "session_run_id,tick_id,trading_epoch_id,\n",
            "session_run_id,tick_id,trading_epoch_id,account_id,portfolio_epoch_id,position_cycle_id,\n",
        ).replace(
            ":tick_id,:trading_epoch_id,:client_order_key",
            ":tick_id,:trading_epoch_id,:account_id,:portfolio_epoch_id,:position_cycle_id,:client_order_key",
        )
        params.update({
            "account_id": account_hash,
            "portfolio_epoch_id": portfolio_epoch_id,
            "position_cycle_id": position_cycle_id,
        })
        payload.update({
            "broker_account_hash": account_hash,
            "portfolio_epoch_id": portfolio_epoch_id,
            "position_cycle_id": position_cycle_id,
        })
    params["payload"] = _json_param(payload)
    conn.execute(text(sql), params)
    return True


def load_us_order_events(trade_date: str, session_run_id: str | None = None) -> list[dict] | None:
    engine = _get_engine_or_none()
    if engine is None:
        return None
    sql = "SELECT *, event_timestamp AS timestamp, raw_broker_order_no AS broker_order_no FROM us_order_events WHERE trade_date=:td"
    params = {"td": trade_date}
    epoch_id = _active_us_epoch(engine)
    if epoch_id:
        sql += " AND trading_epoch_id=:epoch_id"
        params["epoch_id"] = epoch_id
    if session_run_id:
        sql += " AND session_run_id=:session_run_id"
        params["session_run_id"] = session_run_id
    sql += " ORDER BY event_timestamp,event_id"
    try:
        with engine.connect() as conn:
            rows = conn.execute(text(sql), params).mappings().all()
        result = []
        for row in rows:
            item = dict(row)
            payload = _parse_json_meta(item.pop("payload", {}))
            # Preserve original typed SQL identity separately: historical JSON
            # metadata may contain conflicting values, and must never erase
            # the proof columns used for exact BUY ACK recovery.
            durable_identity = {k: item.get(k) for k in (
                "event_type", "trade_date", "client_order_key", "submit_attempt_id",
                "symbol", "side", "requested_qty", "account_id", "trading_epoch_id",
                "portfolio_epoch_id", "position_cycle_id", "position_lifecycle_id",
                "canonical_broker_order_no", "raw_broker_order_no",
            ) if item.get(k) is not None}
            item.update(payload)
            item["_durable_order_event_identity"] = durable_identity
            item["timestamp"] = str(item.get("timestamp") or "")
            result.append(item)
        return result
    except Exception as exc:
        logger.error("[US_ORDER_EVENT][DB_LOAD_FAILED] %s", exc)
        raise


def save_order_ack(order_result: dict, trade_date: str | None = None) -> bool:
    """us_orders ACK 저장."""
    td = trade_date or _today()
    from trader.us.execution.order_identity import valid_identity, assert_same_identity
    if not valid_identity(order_result.get("client_order_key")):
        logger.critical("[US_INTEGRITY][INVALID_ORDER_IDENTITY] store=us_orders_ack")
        return False
    # Preserve the provider's display/audit value while storing its stable
    # identity beside it.  This works on existing schemas (meta is JSONB).
    order_result = dict(order_result)
    raw_order_no = str(order_result.get("order_no") or "").strip()
    order_result["meta"] = {
        **_parse_json_meta(order_result.get("meta")),
        "order_no_raw": raw_order_no,
        "order_no_norm": normalize_us_order_no(raw_order_no),
    }
    if order_result["meta"].get("profit_capture_stage"):
        required = ("profit_capture_stage", "position_lifecycle_id", "broker_avg_price",
                    "tp_threshold_fraction", "return_rate_at_decision")
        missing = [field for field in required if order_result["meta"].get(field) in (None, "")]
        if missing or not order_result.get("client_order_key") or int(order_result.get("qty_requested") or 0) <= 0:
            logger.error("[US_ORDER_ACK][TP_META_INVALID] missing=%s", missing)
            return False
    engine = _get_engine_or_none()
    if engine is None:
        for existing in _MEM_ORDERS:
            if existing.get("client_order_key") == order_result.get("client_order_key"):
                assert_same_identity(existing, {**order_result, "trade_date": td})
                merged_meta = {**_parse_json_meta(existing.get("meta")), **_parse_json_meta(order_result.get("meta"))}
                protected = str(existing.get("status") or "").upper() in {"OPEN","PARTIALLY_FILLED","FILLED","CANCELLED","REJECTED","EXPIRED"}
                incoming = {**order_result, "trade_date": td, "meta": merged_meta}
                if protected:
                    incoming["status"] = existing.get("status")
                    incoming["qty_filled"] = max(int(existing.get("qty_filled") or 0), int(order_result.get("qty_filled") or 0))
                existing.update(incoming)
                return True
        _MEM_ORDERS.append({
            **order_result, "trade_date": td,
            "status": order_result.get("status", "ACK"),
            "qty_requested": int(order_result.get("qty_requested") or order_result.get("qty", 0)),
            "qty_filled": int(order_result.get("qty_filled", 0)),
            "dry_run": False,
        })
        return True
    try:
        row = {
            "client_order_key": order_result.get("client_order_key", ""),
            "symbol": order_result.get("symbol", ""),
            "exchange": order_result.get("exchange", "NASDAQ"),
            "side": order_result.get("side", "BUY"),
            "qty_requested": int(order_result.get("qty_requested") or order_result.get("qty", 0)),
            "qty_filled": int(order_result.get("qty_filled", 0)),
            "avg_price_usd": order_result.get("avg_price_usd"),
            "order_no": order_result.get("order_no", ""),
            "status": order_result.get("status", "ACK"),
            "dry_run": False,
            "committed_notional_usd": order_result.get("committed_notional_usd") or order_result.get("notional_usd"),
            "env": str(order_result.get("env") or os.getenv("KIS_ENV") or os.getenv("STRATEGY_ENV") or "unknown").lower(),
            "meta": order_result.get("meta") or {},
        }
        with engine.begin() as conn:
            _upsert_order(conn, td, row)
        return True
    except Exception as exc:
        logger.error("[US_ORDER_ACK][SAVE][ERROR] %s", exc)
        return False


def apply_broker_order_observation(*, trade_date: str, client_order_key: str,
        raw_order_no: str, canonical_order_no: str, symbol: str, side: str,
        requested_qty: int, filled_qty: int | None, remaining_qty: int | None,
        broker_status: str, evidence_type: str, observed_at: str | None = None,
        raw_row: dict | None = None, broker_open_qty: int | None = None) -> dict:
    """Atomically apply broker truth, then emit the canonical lifecycle event."""
    td, key = str(trade_date), str(client_order_key)
    status = str(broker_status or "").upper().replace("CANCELED", "CANCELLED")
    if status == "ACK_PENDING": status = "ACK"
    allowed = {"ACK", "OPEN", "PARTIALLY_FILLED", "FILLED", "REJECTED", "CANCELLED", "EXPIRED"}
    if status not in allowed:
        return {"status": "BROKER_OBSERVATION_QUARANTINED", "broker_status": status}
    filled_qty_value = None if filled_qty is None else int(filled_qty)
    if (raw_row or {}).get("filled_qty_present") is False:
        if status in {"FILLED", "PARTIALLY_FILLED"}:
            return {"status": "PENDING", "reason": "broker_filled_quantity_missing",
                    "requires_reconcile": True, "retry_order": False, "entry_fence": True}
        filled_qty_value = None
    if filled_qty_value is None and (raw_row or {}).get("filled_qty_present") is not False:
        for name in ("filled_qty", "qty_filled", "tot_ccld_qty", "ft_ccld_qty", "ccld_qty"):
            raw_filled = (raw_row or {}).get(name)
            if raw_filled not in (None, ""):
                try:
                    parsed = float(raw_filled)
                    if math.isfinite(parsed) and parsed >= 0 and parsed.is_integer():
                        filled_qty_value = int(parsed)
                except (TypeError, ValueError, OverflowError):
                    pass
                break
    if filled_qty_value is not None and (
        filled_qty_value < 0 or filled_qty_value > int(requested_qty)
    ):
        return {"status":"BROKER_OBSERVATION_QUARANTINED","reason":"cumulative_filled_qty_out_of_range"}
    broker_reported_status = status

    # Any fill-bearing broker observation that carries its own requested
    # quantity must agree with the durable local order identity.  This guard is
    # intentionally broader than CANCELLED handling because ACK reconciliation
    # can normalize a positive broker row to FILLED before it reaches here.
    broker_requested_raw = None
    for key_name in ("requested_qty", "qty_requested", "qty", "ord_qty", "ft_ord_qty", "ORD_QTY"):
        candidate = (raw_row or {}).get(key_name)
        if candidate not in (None, ""):
            broker_requested_raw = candidate
            break
    broker_requested_qty = None
    broker_requested_valid = broker_requested_raw in (None, "")
    if (raw_row or {}).get("requested_qty_present") is False:
        broker_requested_raw = None
        broker_requested_valid = False
    if broker_requested_raw not in (None, ""):
        try:
            broker_requested_num = float(broker_requested_raw)
            if math.isfinite(broker_requested_num) and broker_requested_num >= 0 and broker_requested_num.is_integer():
                broker_requested_qty = int(broker_requested_num)
                broker_requested_valid = True
        except (TypeError, ValueError):
            broker_requested_valid = False
    broker_remaining_raw = broker_open_qty
    if broker_remaining_raw is None:
        broker_remaining_raw = next(
        (
            (raw_row or {}).get(name)
            for name in ("broker_open_qty", "remaining_qty", "rmn_qty", "ord_remn_qty", "nccs_qty")
            if (raw_row or {}).get(name) not in (None, "")
        ),
        None,
        )
    if (
        (raw_row or {}).get("remaining_qty_present") is False
        or (raw_row or {}).get("broker_open_qty_present") is False
    ):
        broker_remaining_raw = None
    broker_remaining_qty = None
    if broker_remaining_raw is not None:
        try:
            broker_remaining_num = float(broker_remaining_raw)
            if (
                math.isfinite(broker_remaining_num)
                and broker_remaining_num >= 0
                and broker_remaining_num.is_integer()
            ):
                broker_remaining_qty = int(broker_remaining_num)
        except (TypeError, ValueError):
            pass

    fill_bearing_status = (
        status in {"PARTIALLY_FILLED", "FILLED", "CANCELLED"}
        and filled_qty_value is not None
        and filled_qty_value > 0
    )
    if fill_bearing_status and not broker_requested_valid:
        return {"status": "BROKER_OBSERVATION_QUARANTINED",
                "reason": "broker_requested_quantity_missing", "requires_reconcile": True,
                "retry_order": False, "entry_fence": True}
    if fill_bearing_status and broker_requested_raw not in (None, ""):
        if not broker_requested_valid or broker_requested_qty != int(requested_qty):
            mismatch_reason = (
                "cancel_full_fill_requested_qty_mismatch"
                if (
                    broker_reported_status == "CANCELLED"
                    and filled_qty_value == int(requested_qty)
                    and int(remaining_qty) == 0
                )
                else "fill_requested_qty_mismatch"
            )
            return {
                "status": "BROKER_OBSERVATION_QUARANTINED",
                "reason": mismatch_reason,
                "local_requested_qty": int(requested_qty),
                "broker_requested_qty": broker_requested_qty,
                "broker_requested_raw": broker_requested_raw,
                "broker_reported_status": broker_reported_status,
                "retry_order": False,
                "entry_fence": True,
            }

    if (
        status == "CANCELLED"
        and int(requested_qty) > 0
        and filled_qty_value == int(requested_qty)
        and int(remaining_qty) == 0
    ):
        # Cancel/fill race normalization requires strong broker request
        # identity even when the upstream reconciler already classifies the
        # economic result as a full fill.
        if broker_requested_qty != int(requested_qty):
            return {
                "status": "BROKER_OBSERVATION_QUARANTINED",
                "reason": "cancel_full_fill_requested_qty_mismatch",
                "local_requested_qty": int(requested_qty),
                "broker_requested_qty": broker_requested_qty,
                "retry_order": False,
                "entry_fence": True,
            }
        # The entire broker-requested quantity executed before the cancel won
        # the race.  Durable order state, lifecycle event, and return value all
        # describe the terminal economic state: FILLED.
        status = "FILLED"
    action_remaining_qty = (
        None if remaining_qty is None else int(remaining_qty)
    )
    if status == "CANCELLED" and (
        filled_qty_value is None
        or action_remaining_qty != int(requested_qty) - filled_qty_value
    ):
        action_remaining_qty = None
    meta_patch = {"order_no_raw": str(raw_order_no), "order_no_norm": str(canonical_order_no),
                  "remaining_qty": action_remaining_qty,
                  "semantic_action_remaining_qty": action_remaining_qty,
                  "broker_open_qty": broker_remaining_qty,
                  "broker_observed_at": observed_at,
                  "broker_raw_row": raw_row or {}, "fill_evidence_type": evidence_type,
                  "filled_quantity_status": "UNKNOWN" if filled_qty_value is None else "KNOWN"}
    if broker_reported_status != status:
        meta_patch["broker_reported_status"] = broker_reported_status
        meta_patch["terminal_status_normalized_from"] = broker_reported_status
    engine = _get_engine_or_none()
    if engine is None:
        identity_rows = [o for o in _MEM_ORDERS if str(o.get("trade_date")) == td and str(o.get("client_order_key")) == key]
        if len(identity_rows) != 1: return {"status": "ORDER_IDENTITY_NOT_UNIQUE"}
        order_meta = {**_parse_json_meta(identity_rows[0].get("meta")), **meta_patch}
        old_status=str(identity_rows[0].get("status") or "ACK").upper()
        old_filled=int(identity_rows[0].get("qty_filled") or 0)
        old_avg_price=float(identity_rows[0].get("avg_price_usd") or 0)
    else:
        with engine.connect() as conn:
            active_epoch_id = _active_us_epoch(conn)
            epoch_clause = " AND trading_epoch_id=:epoch_id" if active_epoch_id else ""
            epoch_params = {"epoch_id": active_epoch_id} if active_epoch_id else {}
            identity_row = conn.execute(
                text("SELECT meta,trading_epoch_id,exchange,order_no,symbol,side,qty_requested,client_order_key FROM us_orders WHERE trade_date=:td AND client_order_key=:key" + epoch_clause),
                {"td": td, "key": key, **epoch_params},
            ).mappings().first()
            state_row = conn.execute(
                text("SELECT status,qty_filled,avg_price_usd,trading_epoch_id FROM us_orders WHERE trade_date=:td AND client_order_key=:key" + epoch_clause),
                {"td": td, "key": key, **epoch_params},
            ).mappings().first()
        if not identity_row:
            return {"status": "ORDER_NOT_FOUND"}
        _assert_us_order_epoch(dict(identity_row), active_epoch_id)
        order_meta = {**_parse_json_meta(identity_row.get("meta")), **meta_patch}
        old_status="ACK"; old_filled=0; old_avg_price=0.0
        if state_row:
            _assert_us_order_epoch(dict(state_row), active_epoch_id)
            old_status=str(state_row.get("status") or "ACK").upper()
            old_filled=int(state_row.get("qty_filled") or 0)
            old_avg_price=float(state_row.get("avg_price_usd") or 0)
    # Materialize the exact original broker ORDER clock only when a
    # fill-bearing normalized KIS row proves it. Observation/reconcile times
    # and native execution time remain separate. No additional database read.
    if status in {"FILLED", "PARTIALLY_FILLED"} and filled_qty_value:
        from trader.us.execution.broker_clock_provenance import (
            normalized_kis_order_clock_patch, retain_original_broker_order_clock,
        )
        clock_patch = normalized_kis_order_clock_patch(
            raw_row, trade_date=td, raw_order_no=raw_order_no,
            canonical_order_no=canonical_order_no, symbol=symbol, side=side,
            requested_qty=requested_qty, filled_qty=filled_qty_value,
            evidence_type=evidence_type, observed_at=observed_at,
        )
        if clock_patch:
            meta_patch = retain_original_broker_order_clock(
                order_meta, {**meta_patch, **clock_patch},
            )
            order_meta = {**order_meta, **meta_patch}
    terminal={"FILLED","CANCELLED","REJECTED","EXPIRED"}
    cancel_full_fill_correction = bool(
        old_status == "CANCELLED"
        and broker_reported_status == "CANCELLED"
        and status == "FILLED"
        and broker_requested_valid
        and broker_requested_qty == int(requested_qty)
        and filled_qty_value == int(requested_qty)
        and int(remaining_qty) == 0
    )
    terminal_status_conflict = (
        old_status in terminal
        and status != old_status
        and not cancel_full_fill_correction
    )
    stale = terminal_status_conflict or (
        old_status == "PARTIALLY_FILLED" and status in {"ACK", "OPEN"}
    ) or (filled_qty_value is not None and filled_qty_value < old_filled)
    if stale:
        return {"status":"OK","order_status":old_status,"observation_ignored":"ORDER_OBSERVATION_IGNORED_STALE"}
    if (
        status in {"PARTIALLY_FILLED", "FILLED", "CANCELLED"}
        and filled_qty_value is not None
        and filled_qty_value > 0
    ):
        # A cancellation may arrive as the first durable broker observation
        # after one or more executions.  Persist cumulative fill truth first,
        # then apply the terminal CANCELLED status below.  Never manufacture a
        # zero-price actual fill: if this observation introduces new filled
        # quantity it must also carry a usable execution price.
        try:
            observed_fill_price = float(
                (raw_row or {}).get("avg_price")
                or (raw_row or {}).get("avg_price_usd")
                or 0
            )
        except (TypeError, ValueError):
            observed_fill_price = 0.0
        fill_price = observed_fill_price
        fill_price_source = "broker_observation"
        if not (math.isfinite(fill_price) and fill_price > 0):
            persisted_evidence = _active_fill_cumulatives_for_order(
                trade_date=td, order_no=raw_order_no, client_order_key=key,
                symbol=symbol, side=side,
            )
            if (
                old_filled >= filled_qty_value
                and int(persisted_evidence.get("actual", 0)) >= filled_qty_value
                and math.isfinite(old_avg_price)
                and old_avg_price > 0
            ):
                # No new cumulative quantity is being introduced; reuse the
                # already-persisted actual order average price only for an
                # idempotent replay.  Any observation that introduces new
                # filled quantity must carry a finite positive broker price.
                fill_price = old_avg_price
                fill_price_source = "persisted_order_avg_price"
            else:
                return {
                    "status": "PENDING",
                    "reason": (
                        "cancel_partial_fill_price_missing"
                        if status == "CANCELLED"
                        else "broker_fill_price_missing"
                    ),
                    "requires_reconcile": True,
                    "retry_order": False,
                    "entry_fence": True,
                    "observed_filled_qty": filled_qty_value,
                    "persisted_filled_qty": old_filled,
                }
        settlement_atomic_applied = False

        def _legacy_fill_apply():
            return mark_order_filled_by_reconcile(
                order_no=raw_order_no, client_order_key=key, symbol=symbol, side=side,
                filled_qty=filled_qty_value, requested_qty=requested_qty,
                cumulative_filled_qty=filled_qty_value,
                avg_price_usd=fill_price,
                source="broker_order_observation", evidence_type=evidence_type,
                trade_date=td, meta={**meta_patch, "fill_price_source": fill_price_source},
            )

        result = None
        if (
            engine is not None
            and evidence_type in {"KIS_ORDER_CUMULATIVE_ACTUAL", "KIS_TERMINAL_CANCEL"}
            and filled_qty_value > 0
        ):
            try:
                from trader.settlement.us_cutover import (
                    build_us_broker_observation,
                    load_us_runtime_release,
                    route_us_settlement,
                )

                settlement_order = {
                    "env": order_meta.get("env") or os.getenv("KIS_ENV") or "practice",
                    "trading_epoch_id": (
                        identity_row.get("trading_epoch_id")
                        if engine is not None and identity_row is not None
                        else order_meta.get("trading_epoch_id")
                    ),
                    "strategy_owner": order_meta.get("strategy_owner"),
                    "position_lifecycle_id": (
                        order_meta.get("position_lifecycle_id")
                        or order_meta.get("position_cycle_id")
                    ),
                    "client_order_key": key,
                    "qty_requested": int(requested_qty),
                    "exchange": (
                        (identity_row.get("exchange") if identity_row is not None else None)
                        or order_meta.get("exchange")
                        or (raw_row or {}).get("exchange")
                        or "NASDAQ"
                    ),
                    "order_no": raw_order_no,
                    "symbol": symbol,
                    "side": side,
                    "meta": order_meta,
                }
                observation = build_us_broker_observation(
                    order=settlement_order,
                    trade_date=td,
                    cumulative_qty=filled_qty_value,
                    broker_fill_price=fill_price,
                    evidence_digest=(
                        f"kis-order-cumulative:{evidence_type}:{td}:{canonical_order_no}:"
                        f"{filled_qty_value}:{fill_price}"
                    ),
                )
                release = load_us_runtime_release(engine, observation)
                atomic_result: dict[str, Any] = {}

                def _atomic_fill_apply(conn, _obs, _decision):
                    applied = mark_order_filled_by_reconcile(
                        order_no=raw_order_no,
                        client_order_key=key,
                        symbol=symbol,
                        side=side,
                        filled_qty=filled_qty_value,
                        requested_qty=requested_qty,
                        cumulative_filled_qty=filled_qty_value,
                        avg_price_usd=fill_price,
                        source="broker_order_observation",
                        evidence_type=evidence_type,
                        trade_date=td,
                        meta={**meta_patch, "fill_price_source": fill_price_source},
                        _conn=conn,
                        _skip_claim_update=False,
                    )
                    if not isinstance(applied, dict) or applied.get("status") != "OK":
                        raise RuntimeError(
                            "US_ATOMIC_ECONOMIC_APPLY_FAILED:"
                            + str((applied or {}).get("status") if isinstance(applied, dict) else applied)
                        )
                    atomic_result["value"] = applied

                routed = route_us_settlement(
                    engine=engine,
                    observation=observation,
                    release=release,
                    apply_atomic_economic_delta=_atomic_fill_apply,
                    apply_legacy=_legacy_fill_apply,
                )
                if routed.mode == "ATOMIC_SETTLEMENT":
                    settlement_atomic_applied = True
                    result = atomic_result.get("value") or {
                        "status": "OK",
                        "order_status": (
                            "FILLED"
                            if filled_qty_value >= int(requested_qty)
                            else "PARTIALLY_FILLED"
                        ),
                        "settlement_replay": True,
                    }
                else:
                    result = routed.legacy_result
                logger.info(
                    "[SETTLEMENT_CUTOVER][US] symbol=%s owner=%s mode=%s cumulative=%s",
                    symbol,
                    observation.strategy_owner,
                    routed.mode,
                    filled_qty_value,
                )
            except Exception as exc:
                # Fail closed on activation/provenance errors.  When activation
                # is not requested, the runtime release resolves to LEGACY
                # above; reaching this path means the cutover contract itself
                # could not be trusted.
                if os.getenv("NULLIM_US_SETTLEMENT_ACTIVATE", "0").strip() == "1":
                    logger.exception(
                        "[SETTLEMENT_CUTOVER][US][BLOCKED] symbol=%s err=%s",
                        symbol, exc,
                    )
                    return {
                        "status": "SETTLEMENT_CUTOVER_BLOCKED",
                        "error": str(exc),
                        "requires_reconcile": True,
                        "retry_order": False,
                        "entry_fence": True,
                    }
                logger.warning(
                    "[SETTLEMENT_CUTOVER][US][LEGACY_FALLBACK] symbol=%s err=%s",
                    symbol, exc,
                )
                result = _legacy_fill_apply()
        else:
            result = _legacy_fill_apply()

        if not isinstance(result, dict) or result.get("status") != "OK":
            return result if isinstance(result, dict) else {
                "status": "RECONCILE_UPDATE_FAILED", "error": str(result)
            }
    # KIS-confirmed no-fill cancel must never commit to us_orders without
    # terminalizing its exact Execution Claim in the SAME SQL transaction.
    atomic_cancel_claim_applied = False
    atomic_tp_stage_applied = False
    if status not in {"PARTIALLY_FILLED", "FILLED"}:
        if engine is None:
            matches = [o for o in _MEM_ORDERS if str(o.get("trade_date")) == td and str(o.get("client_order_key")) == key]
            if len(matches) != 1: return {"status": "ORDER_IDENTITY_NOT_UNIQUE"}
            order = matches[0]
            from trader.us.execution.order_identity import assert_same_identity
            assert_same_identity(order, {"trade_date": td, "symbol": symbol, "side": side,
                                         "exchange": order.get("exchange"), "meta": order.get("meta")})
            if not (str(order.get("status") or "").upper() == "FILLED" and status == "CANCELLED"):
                order["status"] = status
            order["qty_filled"] = max(
                int(order.get("qty_filled") or 0),
                old_filled if filled_qty_value is None else filled_qty_value,
            )
            order["order_no"] = order.get("order_no") or raw_order_no
            order["meta"] = {**_parse_json_meta(order.get("meta")), **meta_patch}
            order_meta = order["meta"]
        else:
            try:
                with engine.begin() as conn:
                    active_epoch_id = _active_us_epoch(conn)
                    epoch_clause = " AND trading_epoch_id=:epoch_id" if active_epoch_id else ""
                    epoch_params = {"epoch_id": active_epoch_id} if active_epoch_id else {}
                    row = conn.execute(
                        text("SELECT meta,trading_epoch_id FROM us_orders WHERE trade_date=:td AND client_order_key=:key" + epoch_clause + " FOR UPDATE"),
                        {"td": td, "key": key, **epoch_params},
                    ).mappings().first()
                    if not row:
                        return {"status": "ORDER_NOT_FOUND"}
                    _assert_us_order_epoch(dict(row), active_epoch_id)
                    order_meta = {**_parse_json_meta(row.get("meta")), **meta_patch}
                    result = conn.execute(text("""UPDATE us_orders SET status=CASE
                        WHEN status IN ('FILLED','CANCELLED','REJECTED','EXPIRED') AND status<>:status THEN status
                        WHEN status='PARTIALLY_FILLED' AND :status IN ('ACK','OPEN') THEN status
                        ELSE :status END,
                        qty_filled=GREATEST(qty_filled,:filled),
                        order_no=COALESCE(NULLIF(order_no,''),:ono), meta=meta || CAST(:meta AS jsonb), updated_at=NOW()
                        WHERE trade_date=:td AND client_order_key=:key""" + epoch_clause),
                        {"status": status, "filled": old_filled if filled_qty_value is None else filled_qty_value,
                         "ono": raw_order_no, "meta": _json_param(order_meta),
                         "td": td, "key": key, **epoch_params})
                    if int(result.rowcount or 0) != 1:
                        return {"status": "ORDER_NOT_FOUND"}
                    # Same DB transaction: never persist CANCELLED when the
                    # exact durable Claim remains UNCERTAIN due to a write
                    # error. All other (including partial-fill) observations
                    # retain the existing settlement handling.
                    _cancel_claim_key = str(order_meta.get("execution_action_key") or "")
                    _cancel_attempt_id = str(order_meta.get("submit_attempt_id") or "")
                    _cancel_zero_fill_proven = (
                        status == "CANCELLED"
                        and filled_qty_value == 0
                        and broker_remaining_qty == 0
                        and action_remaining_qty == int(requested_qty)
                        and broker_requested_valid
                        and broker_requested_qty == int(requested_qty)
                        and (raw_row or {}).get("filled_qty_present") is True
                        and any(
                            (raw_row or {}).get(_name) not in (None, "")
                            for _name in ("filled_qty", "qty_filled", "tot_ccld_qty", "ft_ccld_qty", "ccld_qty")
                        )
                        and (raw_row or {}).get("remaining_qty_present") is True
                        and bool(_cancel_claim_key and _cancel_attempt_id)
                    )
                    # A TQQQ order may partly execute before its TTL cancel.
                    # The economic fill is already persisted above; the
                    # remaining broker order is now zero, while the strategy
                    # still needs requested_qty - filled_qty shares.  Mark the
                    # original Attempt terminal in this same cancellation
                    # transaction, not merely PARTIALLY_FILLED with an eternal
                    # active Claim.  Never extend this owner-specific terminal
                    # rule to unrelated PB1/US_STANDARD strategies.
                    _tqqq_partial_cancel_proven = (
                        status == "CANCELLED"
                        and str(key).startswith("TQQQ_INF_V3:")
                        and 0 < (filled_qty_value or 0) < int(requested_qty)
                        and broker_remaining_qty == 0
                        and action_remaining_qty == int(requested_qty) - int(filled_qty_value)
                        and broker_requested_valid
                        and broker_requested_qty == int(requested_qty)
                        and (raw_row or {}).get("filled_qty_present") is True
                        and (raw_row or {}).get("remaining_qty_present") is True
                        and bool(_cancel_claim_key and _cancel_attempt_id)
                    )
                    # US_STANDARD TP has a different owner and original
                    # signed BUY contract from TQQQ Infinite. Apply its native
                    # KIS partial-cancel terminalization only when the exact
                    # *same-day*, same-cycle TP stage is already reserved
                    # by this original SELL key and all broker quantities
                    # are explicitly certified. Never borrow the TQQQ TTL rule.
                    _standard_tp_stage = str(order_meta.get("profit_capture_stage") or "").lower()
                    _standard_tp_cycle = str(order_meta.get("position_lifecycle_id") or "").strip()
                    _standard_tp_candidate = bool(
                        status == "CANCELLED" and side.upper() == "SELL"
                        and str(order_meta.get("strategy_owner") or "").upper() == "US_STANDARD"
                        and order_meta.get("tp_pending_deferred_to_claim") is True
                        and _standard_tp_stage in {"tp1", "tp2", "tp3"}
                        and _standard_tp_cycle and active_epoch_id
                        and 0 < (filled_qty_value or 0) < int(requested_qty)
                        and broker_remaining_qty == 0
                        and action_remaining_qty == int(requested_qty) - int(filled_qty_value)
                        and broker_requested_valid
                        and broker_requested_qty == int(requested_qty)
                        and _is_kis_order_cumulative_evidence(evidence_type)
                        and (raw_row or {}).get("filled_qty_present") is True
                        and (raw_row or {}).get("remaining_qty_present") is True
                        and bool(_cancel_claim_key and _cancel_attempt_id)
                    )
                    _standard_tp_partial_cancel_proven = False
                    if _standard_tp_candidate:
                        _standard_tp_row = conn.execute(text("""
                            SELECT stage_status, requested_qty, cumulative_filled_qty, state
                              FROM us_profit_capture_lifecycle
                             WHERE trade_date=:td AND symbol=:sym AND stage=:stage
                               AND position_lifecycle_id=:cycle
                               AND client_order_key=:key AND trading_epoch_id=:epoch
                             FOR UPDATE
                        """), {
                            "td": td, "sym": str(symbol).upper(),
                            "stage": _standard_tp_stage,
                            "cycle": _standard_tp_cycle, "key": key,
                            "epoch": str(active_epoch_id),
                        }).mappings().one_or_none()
                        if _standard_tp_row:
                            _stage_state = _parse_json_meta(_standard_tp_row.get("state"))
                            _stage_meta = _parse_json_meta(_stage_state.get("meta"))
                            _fills = _stage_meta.get(f"{_standard_tp_stage}_fills_by_order_key") or {}
                            _already_this_order = int(_fills.get(key) or 0) if isinstance(_fills, dict) else -1
                            _stage_filled = int(_standard_tp_row["cumulative_filled_qty"] or 0)
                            _before_this_order = _stage_filled - _already_this_order
                            _standard_tp_partial_cancel_proven = bool(
                                str(_standard_tp_row["stage_status"]) == "PENDING"
                                and 0 <= _already_this_order <= int(filled_qty_value)
                                and _before_this_order >= 0
                                and _before_this_order + int(requested_qty)
                                    == int(_standard_tp_row["requested_qty"] or 0)
                            )
                    if (_cancel_zero_fill_proven or _tqqq_partial_cancel_proven
                            or _standard_tp_partial_cancel_proven):
                        _cancel_snapshot = record_execution_action_observation_by_key(
                            _cancel_claim_key,
                            attempt_id=_cancel_attempt_id,
                            state="CANCELLED",
                            cumulative_filled_qty=int(filled_qty_value),
                            authoritative=True,
                            _conn=conn,
                        )
                        _valid_terminal = (
                            {"PARTIALLY_SATISFIED"}
                            if (_tqqq_partial_cancel_proven
                                or _standard_tp_partial_cancel_proven)
                            else {"RETRYABLE", "PARTIALLY_SATISFIED", "SATISFIED"}
                        )
                        if _cancel_snapshot.action_state not in _valid_terminal:
                            raise RuntimeError("cancel_claim_terminal_state_not_confirmed")
                        if _standard_tp_partial_cancel_proven:
                            # TP stage, original SELL order and Claim either
                            # commit together or all roll back. An ACK/unknown
                            # cannot be mistaken for terminal authority.
                            from trader.us.profit_capture import sync_profit_capture_stage_from_order
                            sync_profit_capture_stage_from_order(
                                trade_date=td, symbol=symbol,
                                position_lifecycle_id=_standard_tp_cycle,
                                order_meta=order_meta, client_order_key=key,
                                broker_order_no=raw_order_no,
                                profit_capture_stage=_standard_tp_stage,
                                order_status=status, evidence_type=evidence_type,
                                filled_qty=filled_qty_value,
                                requested_qty=requested_qty, _conn=conn,
                            )
                            atomic_tp_stage_applied = True
                        atomic_cancel_claim_applied = True
            except Exception as _cancel_atomic_exc:
                logger.exception(
                    "[US_RECONCILE][CANCEL_ATOMIC_ROLLBACK] order=%s symbol=%s",
                    raw_order_no, symbol,
                )
                return {
                    "status": "RECONCILE_UPDATE_FAILED",
                    "reason": "cancel_order_claim_atomic_rollback",
                    "requires_reconcile": True,
                    "retry_order": False,
                    "entry_fence": True,
                }
        if (
            side.upper() == "SELL"
            and order_meta.get("profit_capture_stage")
            and filled_qty_value is not None
            and not atomic_tp_stage_applied
        ):
            from trader.us.profit_capture import sync_profit_capture_stage_from_order
            sync_profit_capture_stage_from_order(trade_date=td, symbol=symbol,
                position_lifecycle_id=str(order_meta.get("position_lifecycle_id") or ""),
                order_meta=order_meta,
                client_order_key=key, broker_order_no=raw_order_no,
                profit_capture_stage=str(order_meta.get("profit_capture_stage")),
                order_status=status, evidence_type=evidence_type, filled_qty=filled_qty_value,
                requested_qty=requested_qty)
    from trader.us.execution.order_journal import append_order_event
    event_type = {"ACK": "BROKER_ACK_RECOVERED", "OPEN": "ORDER_OPEN",
                  "PARTIALLY_FILLED": "ORDER_PARTIALLY_FILLED", "FILLED": "ORDER_FILLED",
                  "REJECTED": "ORDER_REJECTED", "CANCELLED": "ORDER_CANCELLED",
                  "EXPIRED": "ORDER_EXPIRED"}[status]
    append_order_event(event_type, {"trade_date": td, "client_order_key": key,
        "submit_attempt_id": order_meta.get("submit_attempt_id"), "symbol": symbol,
        "side": side, "qty": requested_qty, "meta": order_meta},
        broker_order_no=raw_order_no, broker_status=status)
    claim_update_error = None
    action_key = str(order_meta.get("execution_action_key") or "")
    attempt_id = str(order_meta.get("submit_attempt_id") or "")
    broker_fill_raw = next(
        (
            (raw_row or {}).get(name)
            for name in ("filled_qty", "qty_filled", "tot_ccld_qty", "ft_ccld_qty", "ccld_qty")
            if (raw_row or {}).get(name) not in (None, "")
        ),
        None,
    )
    if (raw_row or {}).get("filled_qty_present") is False:
        broker_fill_raw = None
    observation_qty = filled_qty_value if broker_fill_raw is not None else None
    authoritative = status in {"FILLED", "PARTIALLY_FILLED"} and (
        _is_kis_order_cumulative_evidence(evidence_type)
        and observation_qty is not None and observation_qty > 0
    )
    authoritative = authoritative or (status == "REJECTED" and (
        broker_requested_valid
        and broker_requested_qty == int(requested_qty)
        and broker_fill_raw is not None
        and observation_qty == 0
    ))
    if status == "CANCELLED":
        authoritative = bool(
            broker_requested_valid
            and broker_requested_qty == int(requested_qty)
            and broker_fill_raw is not None
            and observation_qty is not None
            and broker_remaining_qty == 0
            and action_remaining_qty == int(requested_qty) - observation_qty
        )
    if action_key and attempt_id and not locals().get("settlement_atomic_applied", False) and not atomic_cancel_claim_applied:
        claim_state = {
            "ACK": "ACKED",
            "OPEN": "ACKED",
            "PARTIALLY_FILLED": "PARTIALLY_FILLED",
            "FILLED": "FILLED",
            "REJECTED": "REJECTED_EXPLICIT" if authoritative else "UNRESOLVED",
            "CANCELLED": "CANCELLED",
            "EXPIRED": "UNRESOLVED",
        }[status]
        if claim_state == "REJECTED_EXPLICIT":
            observation_qty = 0
        try:
            record_execution_action_observation_by_key(
                action_key, attempt_id=attempt_id, state=claim_state,
                cumulative_filled_qty=observation_qty,
                authoritative=authoritative,
            )
        except Exception as exc:
            claim_update_error = str(exc)
            logger.exception(
                "[US_ORDER][EXECUTION_CLAIM][RECONCILE_UPDATE_FAILED] action_key=%s status=%s",
                action_key, status,
            )
    result = {"status": "OK", "order_status": status}
    result["authoritative"] = bool(authoritative)
    if status == "CANCELLED":
        result["semantic_action_remaining_qty"] = action_remaining_qty
        result["broker_open_qty"] = broker_remaining_qty
    if status == "CANCELLED" and not authoritative:
        result.update({
            "filled_quantity_status": "UNKNOWN" if observation_qty is None else "KNOWN",
            "requires_reconcile": True,
            "retry_order": False,
        })
    if status == "REJECTED" and not authoritative:
        result.update({
            "filled_quantity_status": "UNKNOWN" if observation_qty is None else "KNOWN",
            "requires_reconcile": True,
            "retry_order": False,
        })
    if status == "EXPIRED":
        # The legacy claim contract deliberately does not terminalize expiry
        # from an order-status row. Do not advertise a clean recovery while
        # its execution attempt still requires original-date fill proof.
        result.update({"requires_reconcile": True, "retry_order": False,
                       "reason": "expired_execution_claim_requires_proof"})
    if claim_update_error:
        result.update({
            "execution_claim_update_error": claim_update_error,
            "requires_reconcile": True,
            "retry_order": False,
        })
    return result


def save_order_reject(order_result: dict, trade_date: str | None = None) -> bool:
    """us_orders REJECT 저장."""
    td = trade_date or _today()
    from trader.us.execution.order_identity import valid_identity
    if not valid_identity(order_result.get("client_order_key")):
        return False
    engine = _get_engine_or_none()
    if engine is None:
        _MEM_ORDERS.append({
            **order_result, "trade_date": td, "status": "REJECTED",
            "qty_requested": int(order_result.get("qty_requested") or order_result.get("qty", 0)),
            "qty_filled": 0, "dry_run": False,
        })
        return True
    try:
        row = {
            "client_order_key": order_result.get("client_order_key", ""),
            "symbol": order_result.get("symbol", ""),
            "exchange": order_result.get("exchange", "NASDAQ"),
            "side": order_result.get("side", "BUY"),
            "qty_requested": int(order_result.get("qty_requested") or order_result.get("qty", 0)),
            "qty_filled": 0,
            "avg_price_usd": None,
            "order_no": "",
            "status": "REJECTED",
            "dry_run": False,
            "committed_notional_usd": order_result.get("committed_notional_usd") or order_result.get("notional_usd"),
            "env": str(order_result.get("env") or os.getenv("KIS_ENV") or os.getenv("STRATEGY_ENV") or "unknown").lower(),
            "meta": {"reason": order_result.get("reason", ""), **(order_result.get("meta") or {})},
        }
        with engine.begin() as conn:
            _upsert_order(conn, td, row)
        return True
    except Exception as exc:
        logger.error("[US_ORDER_REJECT][SAVE][ERROR] %s", exc)
        return False


def save_dry_run_order(intent: dict, trade_date: str | None = None) -> bool:
    """us_orders DRY_RUN 저장. status='DRY_RUN', dry_run=True."""
    td = trade_date or _today()
    from trader.us.execution.order_identity import valid_identity
    if not valid_identity(intent.get("client_order_key")):
        return False
    engine = _get_engine_or_none()
    if engine is None:
        _MEM_ORDERS.append({
            **intent, "trade_date": td, "status": "DRY_RUN",
            "qty_requested": int(intent.get("qty", 0)),
            "qty_filled": 0, "dry_run": True,
        })
        return True
    try:
        row = {
            "client_order_key": intent.get("client_order_key", ""),
            "symbol": intent.get("symbol", ""),
            "exchange": intent.get("exchange", "NASDAQ"),
            "side": intent.get("side", "BUY"),
            "qty_requested": int(intent.get("qty", 0)),
            "qty_filled": 0,
            "avg_price_usd": intent.get("limit_price_usd") or intent.get("limit_price"),
            "order_no": "",
            "status": "DRY_RUN",
            "dry_run": True,
            "committed_notional_usd": intent.get("committed_notional_usd") or intent.get("notional_usd"),
            "env": str(intent.get("env") or os.getenv("KIS_ENV") or os.getenv("STRATEGY_ENV") or "unknown").lower(),
            "meta": intent.get("meta") or {},
        }
        with engine.begin() as conn:
            _upsert_order(conn, td, row)
        return True
    except Exception as exc:
        logger.error("[US_DRY_RUN_ORDER][SAVE][ERROR] %s", exc)
        return False


# ---------------------------------------------------------------------------
# Per-position intraday risk state — symbol-agnostic US soft-stop state
# ---------------------------------------------------------------------------

def _risk_state_key(symbol: str, trade_date: str) -> tuple[str, str]:
    return (str(trade_date), str(symbol or "").strip().upper())


def _normalize_risk_state(symbol: str, trade_date: str, state: dict | None) -> dict:
    raw = dict(state or {})
    now_iso = raw.get("updated_at") or datetime.now(timezone.utc).isoformat()
    nested_state = dict(raw.get("state") or {})
    for extra_key in ("stale_broker_mismatch", "broker_position_mismatch", "sell_blocked_for_day", "reason"):
        if extra_key in raw:
            nested_state[extra_key] = raw.get(extra_key)
    normalized = {
        "trade_date": trade_date,
        "symbol": str(symbol or "").strip().upper(),
        "soft_stop_breach_count": int(raw.get("soft_stop_breach_count") or 0),
        "first_soft_stop_seen_at": raw.get("first_soft_stop_seen_at"),
        "last_soft_stop_seen_at": raw.get("last_soft_stop_seen_at"),
        "lowest_price_since_breach": raw.get("lowest_price_since_breach"),
        "last_price": raw.get("last_price"),
        "last_pnl_pct": raw.get("last_pnl_pct"),
        "updated_at": now_iso,
        "state": nested_state,
    }
    for extra_key in ("stale_broker_mismatch", "broker_position_mismatch", "sell_blocked_for_day", "reason"):
        if extra_key in nested_state:
            normalized[extra_key] = nested_state.get(extra_key)
    return normalized


def _ensure_us_position_risk_state_table(conn) -> None:
    """Avoid one redundant CREATE TABLE round trip for every risk/HWM read.

    A successful schema check is cached only on the *physical pooled DBAPI
    connection*, never across different account/engine connections or process
    restarts. CI and explicit operator schema checks still perform the DDL
    every time. Any failed DDL must never set the ready bit. Missing tables
    after a schema change fail in the normal read/write path, not fail open.
    """
    info = getattr(conn, "info", None)
    cache_ok = (
        isinstance(info, dict)
        and not os.getenv("PBCORE_TEST_POSTGRES_URL")
        and os.getenv("US_RISK_STATE_FORCE_SCHEMA_DDL", "0") != "1"
    )
    ready_key = "us_position_risk_state_schema_ready_v3"
    if cache_ok and info.get(ready_key) is True:
        return
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS us_position_risk_state (
            trading_epoch_id TEXT NOT NULL,
            trade_date DATE NOT NULL,
            symbol TEXT NOT NULL,
            soft_stop_breach_count INTEGER NOT NULL DEFAULT 0,
            first_soft_stop_seen_at TIMESTAMPTZ,
            last_soft_stop_seen_at TIMESTAMPTZ,
            lowest_price_since_breach NUMERIC,
            last_price NUMERIC,
            last_pnl_pct NUMERIC,
            state JSONB DEFAULT '{}'::jsonb,
            updated_at TIMESTAMPTZ DEFAULT NOW(),
            PRIMARY KEY (trading_epoch_id, trade_date, symbol)
        )
    """))
    if cache_ok:
        info[ready_key] = True


def load_us_position_risk_state(symbol: str, trade_date: str) -> dict:
    """Load per-symbol US intraday risk state; never raises into trading loop."""
    key = _risk_state_key(symbol, trade_date)
    engine = _get_engine_or_none()
    if engine is None:
        return dict(_MEM_RISK_STATE.get(key, {}))
    try:
        with engine.begin() as conn:
            _ensure_us_position_risk_state_table(conn)
            epoch_id = _us_state_epoch_id(conn)
            row = conn.execute(
                text("""
                    SELECT trading_epoch_id, trade_date, symbol, soft_stop_breach_count,
                           first_soft_stop_seen_at, last_soft_stop_seen_at,
                           lowest_price_since_breach, last_price, last_pnl_pct,
                           state, updated_at
                    FROM us_position_risk_state
                    WHERE trading_epoch_id=:epoch_id
                      AND trade_date = :td AND symbol = :symbol
                """),
                {"epoch_id": epoch_id, "td": trade_date, "symbol": key[1]},
            ).mappings().first()
            return dict(row) if row else {}
    except Exception as exc:
        logger.warning("[US_RISK_STATE][LOAD_WARN] symbol=%s trade_date=%s err=%s", key[1], trade_date, exc)
        return dict(_MEM_RISK_STATE.get(key, {}))



def load_latest_us_position_risk_state(symbol: str, on_or_before_trade_date: str) -> dict:
    """Load most recent per-symbol risk state on or before trade_date."""
    key_symbol = str(symbol or "").strip().upper()
    td = str(on_or_before_trade_date)
    engine = _get_engine_or_none()
    if engine is None:
        candidates = [v for (d, sym), v in _MEM_RISK_STATE.items() if sym == key_symbol and str(d) <= td]
        candidates.sort(key=lambda r: (str(r.get("trade_date") or ""), str(r.get("updated_at") or "")), reverse=True)
        return dict(candidates[0]) if candidates else {}
    try:
        with engine.begin() as conn:
            _ensure_us_position_risk_state_table(conn)
            epoch_id = _us_state_epoch_id(conn)
            row = conn.execute(text("""
                SELECT trading_epoch_id, trade_date, symbol, soft_stop_breach_count,
                       first_soft_stop_seen_at, last_soft_stop_seen_at,
                       lowest_price_since_breach, last_price, last_pnl_pct,
                       state, updated_at
                FROM us_position_risk_state
                WHERE trading_epoch_id=:epoch_id
                  AND symbol = :symbol AND trade_date <= :trade_date
                ORDER BY trade_date DESC, updated_at DESC
                LIMIT 1
            """), {"epoch_id": epoch_id, "symbol": key_symbol, "trade_date": td}).mappings().first()
            return dict(row) if row else {}
    except Exception as exc:
        logger.warning("[US_RISK_STATE][LOAD_LATEST_WARN] symbol=%s trade_date=%s err=%s", key_symbol, td, exc)
        candidates = [v for (d, sym), v in _MEM_RISK_STATE.items() if sym == key_symbol and str(d) <= td]
        candidates.sort(key=lambda r: (str(r.get("trade_date") or ""), str(r.get("updated_at") or "")), reverse=True)
        return dict(candidates[0]) if candidates else {}



def load_latest_us_position_risk_states(
    symbols: list[str], on_or_before_trade_date: str,
) -> dict[str, dict]:
    """One epoch-scoped query for immutable latest risk snapshots.

    Failure is explicit: callers must fall back to per-symbol reads, never
    treat an unavailable DB as proof of empty/closed lifecycle state.
    """
    symbols = sorted({str(s or "").strip().upper() for s in symbols if str(s or "").strip()})
    if not symbols:
        return {}
    td = str(on_or_before_trade_date)
    engine = _get_engine_or_none()
    if engine is None:
        return {sym: load_latest_us_position_risk_state(sym, td) for sym in symbols}
    try:
        with engine.begin() as conn:
            _ensure_us_position_risk_state_table(conn)
            epoch_id = _us_state_epoch_id(conn)
            rows = conn.execute(text("""
                SELECT DISTINCT ON (symbol)
                    trading_epoch_id, trade_date, symbol, soft_stop_breach_count,
                    first_soft_stop_seen_at, last_soft_stop_seen_at,
                    lowest_price_since_breach, last_price, last_pnl_pct,
                    state, updated_at
                FROM us_position_risk_state
                WHERE trading_epoch_id=:epoch_id
                  AND symbol = ANY(:symbols) AND trade_date <= :trade_date
                ORDER BY symbol, trade_date DESC, updated_at DESC
            """), {"epoch_id": epoch_id, "symbols": symbols,
                   "trade_date": td}).mappings().all()
        return {str(row["symbol"]).upper(): dict(row) for row in rows}
    except Exception as exc:
        logger.warning("[US_RISK_STATE][BATCH_LOAD_WARN] symbols=%d err=%s action=fallback_per_symbol",
                       len(symbols), exc)
        return {sym: load_latest_us_position_risk_state(sym, td) for sym in symbols}



def load_us_position_risk_state_candidates_batch(
    symbols: list[str], on_or_before_trade_date: str,
) -> dict[str, list[dict]]:
    """Batch the *same* bounded history used by exact lifecycle resolution.

    Each symbol still sees at most 2000 rows, newest first, across historical
    epochs. The caller MUST apply its existing account/epoch/owner/lifecycle
    identity filter; this loader does not infer that the newest row is safe.
    A failed batch query falls back to the original per-symbol read path.
    """
    symbols = sorted({str(s or "").strip().upper() for s in symbols if str(s or "").strip()})
    if not symbols:
        return {}
    td = str(on_or_before_trade_date)
    started = time.monotonic()
    engine = _get_engine_or_none()
    if engine is None:
        return {sym: load_us_position_risk_state_candidates(sym, td) for sym in symbols}
    try:
        with engine.begin() as conn:
            _ensure_us_position_risk_state_table(conn)
            rows = conn.execute(text("""
                SELECT trading_epoch_id, trade_date, symbol, soft_stop_breach_count,
                       first_soft_stop_seen_at, last_soft_stop_seen_at,
                       lowest_price_since_breach, last_price, last_pnl_pct,
                       state, updated_at
                FROM (
                    SELECT trading_epoch_id, trade_date, symbol, soft_stop_breach_count,
                           first_soft_stop_seen_at, last_soft_stop_seen_at,
                           lowest_price_since_breach, last_price, last_pnl_pct,
                           state, updated_at,
                           ROW_NUMBER() OVER (
                               PARTITION BY symbol
                               ORDER BY trade_date DESC, updated_at DESC
                           ) AS candidate_rank
                    FROM us_position_risk_state
                    WHERE symbol = ANY(:symbols) AND trade_date <= :trade_date
                ) ranked
                WHERE candidate_rank <= 2000
                ORDER BY symbol, candidate_rank
            """), {"symbols": symbols, "trade_date": td}).mappings().all()
        grouped: dict[str, list[dict]] = {sym: [] for sym in symbols}
        for row in rows:
            symbol = str(row["symbol"]).upper()
            if symbol in grouped:
                grouped[symbol].append(dict(row))
        logger.info(
            "[US_RISK_STATE][BATCH_CANDIDATES] symbols=%d rows=%d queries=1 elapsed_ms=%.2f",
            len(symbols), len(rows), (time.monotonic() - started) * 1000.0,
        )
        return grouped
    except Exception as exc:
        logger.warning(
            "[US_RISK_STATE][BATCH_CANDIDATES_WARN] symbols=%d err=%s elapsed_ms=%.2f action=per_symbol_fallback",
            len(symbols), exc, (time.monotonic() - started) * 1000.0,
        )
        return {sym: load_us_position_risk_state_candidates(sym, td) for sym in symbols}


def load_us_position_risk_state_candidates(
    symbol: str, on_or_before_trade_date: str,
) -> list[dict]:
    """Return bounded risk-state candidates for exact lifecycle selection."""
    key_symbol = str(symbol or "").strip().upper()
    td = str(on_or_before_trade_date)
    engine = _get_engine_or_none()
    if engine is None:
        candidates = [
            dict(value) for (day, sym), value in _MEM_RISK_STATE.items()
            if sym == key_symbol and str(day) <= td
        ]
        return sorted(
            candidates,
            key=lambda row: (str(row.get("trade_date") or ""), str(row.get("updated_at") or "")),
            reverse=True,
        )
    try:
        with engine.begin() as conn:
            _ensure_us_position_risk_state_table(conn)
            rows = conn.execute(text("""
                SELECT trading_epoch_id, trade_date, symbol, soft_stop_breach_count,
                       first_soft_stop_seen_at, last_soft_stop_seen_at,
                       lowest_price_since_breach, last_price, last_pnl_pct,
                       state, updated_at
                FROM us_position_risk_state
                WHERE symbol=:symbol AND trade_date<=:trade_date
                ORDER BY trade_date DESC, updated_at DESC
                LIMIT 2000
            """), {"symbol": key_symbol, "trade_date": td}).mappings().all()
        return [dict(row) for row in rows]
    except Exception as exc:
        logger.warning("[US_RISK_STATE][CANDIDATES_WARN] symbol=%s err=%s", key_symbol, exc)
        return []


def load_latest_open_us_position_lifecycles(on_or_before_trade_date: str) -> dict[str, dict]:
    """Return latest open lifecycle per symbol on or before trade_date."""
    td = str(on_or_before_trade_date)
    out: dict[str, dict] = {}
    engine = _get_engine_or_none()
    if engine is None:
        latest: dict[str, dict] = {}
        for (d, sym), row in _MEM_RISK_STATE.items():
            if str(d) <= td and (sym not in latest or (str(d), str(row.get("updated_at") or "")) > (str(latest[sym].get("trade_date") or ""), str(latest[sym].get("updated_at") or ""))):
                latest[sym] = row
        for sym, row in latest.items():
            lifecycle = ((row.get("state") or {}).get("lifecycle") or {}) if isinstance(row.get("state"), dict) else {}
            if lifecycle.get("is_open") is True:
                out[sym] = dict(lifecycle)
        return out
    try:
        with engine.begin() as conn:
            _ensure_us_position_risk_state_table(conn)
            epoch_id = _us_state_epoch_id(conn)
            rows = conn.execute(text("""
                SELECT DISTINCT ON (symbol) trading_epoch_id, trade_date, symbol, state, updated_at
                FROM us_position_risk_state
                WHERE trading_epoch_id=:epoch_id AND trade_date <= :trade_date
                ORDER BY symbol, trade_date DESC, updated_at DESC
            """), {"epoch_id": epoch_id, "trade_date": td}).mappings()
            for row in rows:
                st = row.get("state") or {}
                lifecycle = (st.get("lifecycle") or {}) if isinstance(st, dict) else {}
                if lifecycle.get("is_open") is True:
                    out[str(row.get("symbol") or "").upper()] = dict(lifecycle)
            return out
    except Exception as exc:
        logger.warning("[US_RISK_STATE][LOAD_OPEN_LIFECYCLES_WARN] trade_date=%s err=%s", td, exc)
        return {}


def save_us_position_lifecycle_atomic(symbol: str, trade_date: str, lifecycle: dict) -> dict:
    """Atomic scoped lifecycle leaf update; preserve unrelated risk state.

    Same lifecycle high-watermark is monotonic; a closed lifecycle cannot be
    reopened by a stale tick. Another owner/account/lifecycle never takes over
    an existing same-day row. A new lifecycle after confirmed re-entry is
    allowed only in a new date row or after explicit reconciliation elsewhere.
    """
    sym = str(symbol or "").strip().upper()
    data = dict(lifecycle or {})
    fields = {
        "life_id": str(data.get("lifecycle_id") or ""),
        "owner": str(data.get("strategy_owner") or "").upper(),
        "account": str(data.get("account_id") or ""),
        "env": str(data.get("env") or "").lower(),
        "epoch": str(data.get("trading_epoch_id") or ""),
    }
    if not sym or not trade_date or not all(fields.values()):
        raise ValueError("US_LIFECYCLE_IDENTITY_REQUIRED")
    high = float(data.get("high_watermark") or 0.0)
    confirmed_reentry = int(data.get("opened_at_source") == "confirmed_buy_fill"
                            and bool(data.get("opened_at")))
    engine = _get_engine_or_none()
    if engine is None:
        key = _risk_state_key(sym, trade_date)
        old = dict(_MEM_RISK_STATE.get(key) or {})
        state = dict(old.get("state") or {})
        prior = dict(state.get("lifecycle") or {})
        prior_id = str(prior.get("lifecycle_id") or "")
        new_cycle = bool(prior_id and prior_id != fields["life_id"])
        same_scope = all(str(prior.get(key) or "") in ("", fields[field])
            for key, field in (
                ("strategy_owner", "owner"), ("account_id", "account"),
                ("env", "env"),
            )
        )
        confirmed_new_cycle = (
            new_cycle and same_scope and prior.get("is_open") is False
            and data.get("opened_at_source") == "confirmed_buy_fill"
            and bool(prior.get("closed_at")) and bool(data.get("opened_at"))
            and str(data["opened_at"]) > str(prior["closed_at"])
        )
        if prior and (not same_scope or (new_cycle and not confirmed_new_cycle)):
            raise RuntimeError("US_LIFECYCLE_IDENTITY_CONFLICT")
        combined = (dict(data) if confirmed_new_cycle else {**prior, **data})
        if not confirmed_new_cycle:
            for immutable_field in ("opened_at", "opened_trade_date", "entry_policy"):
                if prior.get(immutable_field):
                    combined[immutable_field] = prior[immutable_field]
            from trader.us.position_contract_provenance import carry_entry_policy
            combined["entry_policy"] = carry_entry_policy(
                dict(combined.get("entry_policy") or {}),
                dict(data.get("entry_policy") or {}),
            )
            prior_high = float(prior.get("high_watermark") or 0)
            combined["high_watermark"] = max(high, prior_high)
            # A delayed writer must never attach its lower price's timestamp
            # or provenance to the already-persisted higher peak.
            if prior_high > high or (prior_high == high and prior.get("high_watermark_at")):
                for field in ("high_watermark_at", "high_watermark_source"):
                    combined[field] = prior.get(field)
            if prior.get("is_open") is False:
                combined["is_open"] = False
        state["lifecycle"] = combined
        old["state"] = state
        if confirmed_new_cycle:
            old.update({
                "soft_stop_breach_count": 0,
                "first_soft_stop_seen_at": None,
                "last_soft_stop_seen_at": None,
                "lowest_price_since_breach": None,
            })
        # Mirror the PostgreSQL row epoch column in the no-engine store;
        # absent epoch is never accepted as proof for no-op persistence.
        normalized = _normalize_risk_state(sym, trade_date, old)
        normalized["trading_epoch_id"] = fields["epoch"]
        _MEM_RISK_STATE[key] = normalized
        return combined

    with engine.begin() as conn:
        _ensure_us_position_risk_state_table(conn)
        if str(_us_state_epoch_id(conn) or "") != fields["epoch"]:
            raise RuntimeError("US_LIFECYCLE_EPOCH_MISMATCH")
        # Lock and independently validate a narrow derived-policy correction.
        # The normal immutable-policy branch below remains unchanged.
        from trader.us.position_contract_provenance import restore_null_elided_policy
        repair_entry_policy = 0
        candidate_policy = dict(data.get("entry_policy") or {})
        if candidate_policy.get("entry_exit_contract"):
            prior_row = conn.execute(text("""
                SELECT state->'lifecycle' AS lifecycle FROM us_position_risk_state
                WHERE trading_epoch_id=:epoch AND trade_date=:td AND symbol=:sym
                FOR UPDATE
            """), {**fields, "td": trade_date, "sym": sym}).mappings().first()
            prior = dict((prior_row or {}).get("lifecycle") or {})
            if all(str(prior.get(k) or "") == fields[v] for k, v in (
                ("lifecycle_id", "life_id"), ("strategy_owner", "owner"),
                ("account_id", "account"), ("env", "env"),
                ("trading_epoch_id", "epoch"),
            )):
                restored = restore_null_elided_policy(
                    dict(prior.get("entry_policy") or {}), candidate_policy,
                )
                if restored is not None:
                    data["entry_policy"] = restored
                    repair_entry_policy = 1
        result = conn.execute(text("""
            INSERT INTO us_position_risk_state
                (trading_epoch_id, trade_date, symbol, state, updated_at)
            VALUES (:epoch, :td, :sym,
                    jsonb_build_object('lifecycle', CAST(:data AS jsonb)), NOW())
            ON CONFLICT (trading_epoch_id, trade_date, symbol)
            DO UPDATE SET
                soft_stop_breach_count = CASE
                    WHEN us_position_risk_state.state->'lifecycle'->>'lifecycle_id'
                         IS DISTINCT FROM :life_id THEN 0
                    ELSE us_position_risk_state.soft_stop_breach_count END,
                first_soft_stop_seen_at = CASE
                    WHEN us_position_risk_state.state->'lifecycle'->>'lifecycle_id'
                         IS DISTINCT FROM :life_id THEN NULL
                    ELSE us_position_risk_state.first_soft_stop_seen_at END,
                last_soft_stop_seen_at = CASE
                    WHEN us_position_risk_state.state->'lifecycle'->>'lifecycle_id'
                         IS DISTINCT FROM :life_id THEN NULL
                    ELSE us_position_risk_state.last_soft_stop_seen_at END,
                lowest_price_since_breach = CASE
                    WHEN us_position_risk_state.state->'lifecycle'->>'lifecycle_id'
                         IS DISTINCT FROM :life_id THEN NULL
                    ELSE us_position_risk_state.lowest_price_since_breach END,
                state = jsonb_set(
                    COALESCE(us_position_risk_state.state, '{}'::jsonb),
                    '{lifecycle}',
                    CASE WHEN us_position_risk_state.state->'lifecycle'
                                   ->>'lifecycle_id' IS DISTINCT FROM :life_id
                         THEN '{}'::jsonb
                         ELSE COALESCE(us_position_risk_state.state->'lifecycle',
                                       '{}'::jsonb)
                    END
                    || CAST(:data AS jsonb)
                    || jsonb_build_object(
                        'high_watermark',
                        CASE WHEN us_position_risk_state.state->'lifecycle'
                                        ->>'lifecycle_id' IS DISTINCT FROM :life_id
                             THEN CAST(:high AS numeric)
                             ELSE GREATEST(
                                CASE WHEN COALESCE(us_position_risk_state.state->'lifecycle'
                                                  ->>'high_watermark', '') ~ '^[0-9]+([.][0-9]+)?$'
                                     THEN (us_position_risk_state.state->'lifecycle'
                                           ->>'high_watermark')::numeric
                                     ELSE 0 END,
                                CAST(:high AS numeric)
                             ) END,
                        -- Peak price, time and source form one proof.
                        'high_watermark_at',
                        CASE WHEN us_position_risk_state.state->'lifecycle'->>'lifecycle_id' = :life_id
                              AND ((CASE WHEN COALESCE(us_position_risk_state.state->'lifecycle'->>'high_watermark','') ~ '^[0-9]+([.][0-9]+)?$'
                                       THEN (us_position_risk_state.state->'lifecycle'->>'high_watermark')::numeric
                                       ELSE 0 END) > CAST(:high AS numeric)
                                   OR ((CASE WHEN COALESCE(us_position_risk_state.state->'lifecycle'->>'high_watermark','') ~ '^[0-9]+([.][0-9]+)?$'
                                       THEN (us_position_risk_state.state->'lifecycle'->>'high_watermark')::numeric
                                       ELSE 0 END) = CAST(:high AS numeric)
                                       AND NULLIF(us_position_risk_state.state->'lifecycle'->>'high_watermark_at','') IS NOT NULL))
                             THEN us_position_risk_state.state->'lifecycle'->'high_watermark_at'
                             ELSE CAST(:data AS jsonb)->'high_watermark_at' END,
                        'high_watermark_source',
                        CASE WHEN us_position_risk_state.state->'lifecycle'->>'lifecycle_id' = :life_id
                              AND ((CASE WHEN COALESCE(us_position_risk_state.state->'lifecycle'->>'high_watermark','') ~ '^[0-9]+([.][0-9]+)?$'
                                       THEN (us_position_risk_state.state->'lifecycle'->>'high_watermark')::numeric
                                       ELSE 0 END) > CAST(:high AS numeric)
                                   OR ((CASE WHEN COALESCE(us_position_risk_state.state->'lifecycle'->>'high_watermark','') ~ '^[0-9]+([.][0-9]+)?$'
                                       THEN (us_position_risk_state.state->'lifecycle'->>'high_watermark')::numeric
                                       ELSE 0 END) = CAST(:high AS numeric)
                                       AND NULLIF(us_position_risk_state.state->'lifecycle'->>'high_watermark_at','') IS NOT NULL))
                             THEN us_position_risk_state.state->'lifecycle'->'high_watermark_source'
                             ELSE CAST(:data AS jsonb)->'high_watermark_source' END,
                        'is_open',
                        CASE WHEN us_position_risk_state.state->'lifecycle'
                                            ->>'lifecycle_id' IS DISTINCT FROM :life_id
                             THEN COALESCE(CAST(:data AS jsonb)->'is_open', 'true'::jsonb)
                             WHEN us_position_risk_state.state->'lifecycle'->'is_open'
                                            = 'false'::jsonb
                             THEN 'false'::jsonb
                             ELSE COALESCE(CAST(:data AS jsonb)->'is_open',
                                           'true'::jsonb)
                        END,
                        -- Entry provenance never becomes more recent just
                        -- because a later worker copied a stale snapshot.
                        'opened_at',
                        COALESCE(
                            CASE WHEN us_position_risk_state.state->'lifecycle'
                                            ->>'lifecycle_id' = :life_id
                                 THEN us_position_risk_state.state->'lifecycle'->'opened_at'
                                 ELSE NULL END,
                            CAST(:data AS jsonb)->'opened_at'
                        ),
                        'opened_trade_date',
                        COALESCE(
                            CASE WHEN us_position_risk_state.state->'lifecycle'
                                            ->>'lifecycle_id' = :life_id
                                 THEN us_position_risk_state.state->'lifecycle'->'opened_trade_date'
                                 ELSE NULL END,
                            CAST(:data AS jsonb)->'opened_trade_date'
                        ),
                        'entry_policy',
                        CASE WHEN :repair_entry_policy = 1
                             THEN CAST(:data AS jsonb)->'entry_policy'
                             WHEN us_position_risk_state.state->'lifecycle'
                                          ->>'lifecycle_id' = :life_id
                              AND COALESCE(
                               us_position_risk_state.state->'lifecycle'->'entry_policy',
                               '{}'::jsonb
                             ) <> '{}'::jsonb
                             THEN us_position_risk_state.state->'lifecycle'->'entry_policy'
                             ELSE COALESCE(CAST(:data AS jsonb)->'entry_policy',
                                           '{}'::jsonb)
                        END
                    ), true
                ),
                updated_at = NOW()
            WHERE (
                COALESCE(us_position_risk_state.state->'lifecycle'->>'lifecycle_id', '')
                    IN ('', :life_id)
                OR (
                    CAST(:confirmed_reentry AS integer) = 1
                    AND us_position_risk_state.state->'lifecycle'->'is_open' = 'false'::jsonb
                    AND COALESCE(us_position_risk_state.state->'lifecycle'->>'closed_at', '') <> ''
                    AND CAST(us_position_risk_state.state->'lifecycle'->>'closed_at' AS timestamptz)
                        < CAST(:opened_at AS timestamptz)
                )
              )
              AND COALESCE(us_position_risk_state.state->'lifecycle'->>'strategy_owner', '')
                    IN ('', :owner)
              AND COALESCE(us_position_risk_state.state->'lifecycle'->>'account_id', '')
                    IN ('', :account)
              AND COALESCE(us_position_risk_state.state->'lifecycle'->>'env', '')
                    IN ('', :env)
            RETURNING state->'lifecycle' AS lifecycle
        """), {
            **fields, "td": trade_date, "sym": sym,
            "data": _json_param(data), "high": high,
            "confirmed_reentry": confirmed_reentry,
            "repair_entry_policy": repair_entry_policy,
            "opened_at": data.get("opened_at") or "1970-01-01T00:00:00+00:00",
        }).mappings().first()
        if not result or not isinstance(result.get("lifecycle"), dict):
            raise RuntimeError("US_LIFECYCLE_IDENTITY_CONFLICT")
        return dict(result["lifecycle"])



def save_us_soft_stop_execution(
    symbol: str, trade_date: str, *, lifecycle: dict, execution: dict,
) -> bool:
    """Project a confirmed soft stop to its still-open standard holding only.

    The holding check and leaf write share one UPDATE: a concurrent close or
    re-entry cannot turn an earlier read into permission to write. There is no
    insert or memory fallback; this projection never owns fills or positions.
    """
    life_id = str(lifecycle.get("lifecycle_id") or "")
    epoch = str(lifecycle.get("trading_epoch_id") or "")
    account = str(lifecycle.get("account_id") or "")
    env = str(lifecycle.get("env") or "")
    owner = str(lifecycle.get("strategy_owner") or lifecycle.get("sleeve_id") or "")
    if (not all((life_id, epoch, account, env)) or owner != "US_STANDARD"
            or epoch == "legacy-unscoped-0052"
            or lifecycle.get("is_open") is not True
            or str(execution.get("position_lifecycle_id") or "") != life_id):
        return False
    engine = _get_engine_or_none()
    if engine is None:
        return False
    try:
        with engine.begin() as conn:
            if str(_active_us_epoch(conn, required=True) or "") != epoch:
                return False
            result = conn.execute(text("""
                UPDATE us_position_risk_state
                SET state = jsonb_set(state, '{soft_stop_execution}', CAST(:execution AS jsonb)),
                    updated_at = NOW()
                WHERE trading_epoch_id = :epoch AND trade_date = :td AND symbol = :symbol
                  AND state->'lifecycle'->>'lifecycle_id' = :life_id
                  AND state->'lifecycle'->>'trading_epoch_id' = :epoch
                  AND state->'lifecycle'->>'account_id' = :account
                  AND state->'lifecycle'->>'env' = :env
                  AND COALESCE(state->'lifecycle'->>'strategy_owner',
                               state->'lifecycle'->>'sleeve_id') = 'US_STANDARD'
                  AND state->'lifecycle'->'is_open' = 'true'::jsonb
                  AND NOT (COALESCE(state->'soft_stop_execution'->>'position_lifecycle_id', '') = :life_id
                           AND COALESCE(state->'soft_stop_execution'->'soft_stop_triggered_today', 'false'::jsonb)
                               = 'true'::jsonb)
            """), {
                "epoch": epoch, "td": trade_date, "symbol": _risk_state_key(symbol, trade_date)[1],
                "life_id": life_id, "account": account, "env": env,
                "execution": _json_param(execution),
            })
            updated = result.rowcount == 1
        return updated
    except Exception as exc:
        logger.warning("[US_EXIT][SOFT_STOP_STATE][GUARDED_SAVE_WARN] symbol=%s trade_date=%s err=%s",
                       symbol, trade_date, exc)
        return False


def save_us_position_risk_state(
    symbol: str,
    trade_date: str,
    state: dict,
    *,
    require_durable: bool = False,
) -> bool:
    """Upsert per-symbol US intraday risk state.

    When require_durable is true, memory fallback is never authoritative:
    a missing/unavailable PostgreSQL engine or a write failure returns False
    without caching the attempted state.
    """
    key = _risk_state_key(symbol, trade_date)
    normalized = _normalize_risk_state(key[1], trade_date, state)
    engine = _get_engine_or_none()
    if engine is None:
        if require_durable:
            logger.error(
                "[US_RISK_STATE][DURABLE_SAVE_UNAVAILABLE] symbol=%s trade_date=%s",
                key[1], trade_date,
            )
            return False
        _MEM_RISK_STATE[key] = normalized
        return True
    try:
        with engine.begin() as conn:
            _ensure_us_position_risk_state_table(conn)
            epoch_id = _us_state_epoch_id(conn)
            conn.execute(
                text("""
                    INSERT INTO us_position_risk_state (
                        trading_epoch_id, trade_date, symbol, soft_stop_breach_count,
                        first_soft_stop_seen_at, last_soft_stop_seen_at,
                        lowest_price_since_breach, last_price, last_pnl_pct,
                        state, updated_at
                    )
                    VALUES (
                        :epoch_id, :td, :symbol, :soft_stop_breach_count,
                        :first_soft_stop_seen_at, :last_soft_stop_seen_at,
                        :lowest_price_since_breach, :last_price, :last_pnl_pct,
                        CAST(:state AS jsonb), NOW()
                    )
                    ON CONFLICT (trading_epoch_id, trade_date, symbol) DO UPDATE SET
                        soft_stop_breach_count = EXCLUDED.soft_stop_breach_count,
                        first_soft_stop_seen_at = EXCLUDED.first_soft_stop_seen_at,
                        last_soft_stop_seen_at = EXCLUDED.last_soft_stop_seen_at,
                        lowest_price_since_breach = EXCLUDED.lowest_price_since_breach,
                        last_price = EXCLUDED.last_price,
                        last_pnl_pct = EXCLUDED.last_pnl_pct,
                        -- A stale soft-stop / trend snapshot cannot replace
                        -- a newer authoritative lifecycle. Preserve its leaf.
                        state = (COALESCE(us_position_risk_state.state, '{}'::jsonb)
                                 || EXCLUDED.state)
                              || CASE WHEN COALESCE(us_position_risk_state.state, '{}'::jsonb)
                                                ? 'lifecycle'
                                      THEN jsonb_build_object(
                                          'lifecycle', us_position_risk_state.state->'lifecycle')
                                      ELSE '{}'::jsonb END,
                        updated_at = NOW()
                """),
                {
                    "epoch_id": epoch_id,
                    "td": trade_date,
                    "symbol": key[1],
                    "soft_stop_breach_count": normalized["soft_stop_breach_count"],
                    "first_soft_stop_seen_at": normalized["first_soft_stop_seen_at"],
                    "last_soft_stop_seen_at": normalized["last_soft_stop_seen_at"],
                    "lowest_price_since_breach": normalized["lowest_price_since_breach"],
                    "last_price": normalized["last_price"],
                    "last_pnl_pct": normalized["last_pnl_pct"],
                    "state": _json_param(normalized["state"]),
                },
            )
        return True
    except Exception as exc:
        logger.warning("[US_RISK_STATE][SAVE_WARN] symbol=%s trade_date=%s err=%s", key[1], trade_date, exc)
        if require_durable:
            return False
        _MEM_RISK_STATE[key] = normalized
        return False




def _normalize_profit_capture_state(trade_date: str, symbol: str, state: dict | None,
                                    position_lifecycle_id: str = "LEGACY") -> dict:
    raw = dict(state or {})
    meta = dict(raw.get("meta") or {})
    # Historical rows may contain state nested back into meta on every reconcile.
    # Flatten that accidental recursion once on read so repeated updates are size-stable.
    _depth = 0
    while isinstance(meta.get("meta"), dict) and _depth < 32:
        nested = dict(meta.pop("meta") or {})
        nested.update(meta)
        meta = nested
        _depth += 1
    out = {
        "trade_date": str(trade_date),
        "symbol": str(symbol or "").strip().upper(),
        "position_lifecycle_id": str(raw.get("position_lifecycle_id") or position_lifecycle_id),
        "tp1_done": bool(raw.get("tp1_done") or meta.get("tp1_done")),
        "tp2_done": bool(raw.get("tp2_done") or meta.get("tp2_done")),
        "tp3_done": bool(raw.get("tp3_done") or meta.get("tp3_done")),
        # An explicit False from the current SQL stage_status must win over
        # stale nested state JSON. The old `raw or meta` resurrected PENDING
        # after a verified PRE_HTTP abort and stranded the protective SELL.
        "tp1_pending": bool(raw["tp1_pending"] if "tp1_pending" in raw else meta.get("tp1_pending"))
                       and not bool(raw.get("tp1_done") or meta.get("tp1_done")),
        "tp2_pending": bool(raw["tp2_pending"] if "tp2_pending" in raw else meta.get("tp2_pending"))
                       and not bool(raw.get("tp2_done") or meta.get("tp2_done")),
        "tp3_pending": bool(raw["tp3_pending"] if "tp3_pending" in raw else meta.get("tp3_pending"))
                       and not bool(raw.get("tp3_done") or meta.get("tp3_done")),
        "tp1_order_key": raw.get("tp1_order_key") or meta.get("tp1_order_key"),
        "tp2_order_key": raw.get("tp2_order_key") or meta.get("tp2_order_key"),
        "tp3_order_key": raw.get("tp3_order_key") or meta.get("tp3_order_key"),
        # Keep broker ACK identity visible on reads so a late abort cannot
        # silently erase an already-acknowledged TP stage.
        "tp1_broker_order_no": raw.get("tp1_broker_order_no") or meta.get("tp1_broker_order_no"),
        "tp2_broker_order_no": raw.get("tp2_broker_order_no") or meta.get("tp2_broker_order_no"),
        "tp3_broker_order_no": raw.get("tp3_broker_order_no") or meta.get("tp3_broker_order_no"),
        "tp1_at": raw.get("tp1_at") or meta.get("tp1_at"),
        "tp2_at": raw.get("tp2_at") or meta.get("tp2_at"),
        "tp3_at": raw.get("tp3_at") or meta.get("tp3_at"),
        "last_profit_capture_at": raw.get("last_profit_capture_at") or meta.get("last_profit_capture_at"),
        "meta": meta,
    }
    return out


def _profit_capture_state_from_rows(lifecycle: str, rows) -> dict:
    state = {"position_lifecycle_id": lifecycle, "meta": {}}
    for row in rows:
        stage = str(row["stage"])
        status = str(row["stage_status"])
        state[f"{stage}_pending"] = status == "PENDING"
        state[f"{stage}_done"] = status == "DONE"
        state[f"{stage}_order_key"] = row.get("client_order_key")
        state[f"{stage}_broker_order_no"] = row.get("raw_broker_order_no")
        state["meta"].update(_parse_json_meta(row.get("state")))
    return state


def _read_profit_capture_batch(engine, trade_date: str, scope: dict[str, str]):
    """One exact active-epoch snapshot for independent protective evaluations.

    Return None only when there is no active epoch (legacy singleton path).
    A query error must propagate, never become an empty set of TP stages.
    """
    pairs = [(sym, life) for sym, life in scope.items() if life != "LEGACY"]
    with engine.connect() as conn:
        epoch_id = _active_us_epoch(conn)
        if not epoch_id:
            return None
        params = {"td": trade_date, "epoch_id": epoch_id}
        predicates = []
        for idx, (sym, life) in enumerate(pairs):
            params[f"s{idx}"] = sym
            params[f"l{idx}"] = life
            predicates.append(f"(p.symbol=:s{idx} AND p.position_lifecycle_id=:l{idx})")
        # Explicit pairs, not independent IN lists (which admit cross-cycle
        # rows). Rank within each symbol/lifecycle/stage, then preserve the
        # legacy ascending stage order for metadata reduction.
        sql = """SELECT symbol,position_lifecycle_id,stage,stage_status,
                    client_order_key,raw_broker_order_no,cumulative_filled_qty,
                    state,updated_at,trade_date
                 FROM (
                    SELECT p.*, ROW_NUMBER() OVER (
                        PARTITION BY p.symbol,p.position_lifecycle_id,p.stage
                        ORDER BY p.trade_date DESC,p.updated_at DESC
                    ) AS stage_rank
                    FROM us_profit_capture_lifecycle p
                    WHERE p.trade_date<=:td AND p.trading_epoch_id=:epoch_id
                      AND (""" + " OR ".join(predicates) + """)
                 ) ranked
                 WHERE stage_rank=1
                 ORDER BY symbol,position_lifecycle_id,stage"""
        rows = conn.execute(text(sql), params).mappings().all()
    grouped = {pair: [] for pair in pairs}
    for row in rows:
        pair = (str(row["symbol"]), str(row["position_lifecycle_id"]))
        if pair not in grouped:
            raise RuntimeError("US_PROFIT_CAPTURE_BATCH_SCOPE_MISMATCH")
        grouped[pair].append(row)
    return {
        sym: _normalize_profit_capture_state(
            trade_date, sym, _profit_capture_state_from_rows(life, grouped.get((sym, life), [])), life,
        )
        for sym, life in scope.items()
    }


def load_us_profit_capture_state(trade_date: str, symbols: list[str],
                                 lifecycle_by_symbol: dict[str, str] | None = None,
                                 _conn: Any = None) -> dict[str, dict]:
    """Load TP1/TP2/TP3 state for the current position lifecycle.

    TP completion belongs to a position lifecycle, not to a trading date. Rows
    remain date-stamped for audit, while the latest state for each stage is
    carried forward across restarts and following sessions.
    """
    out: dict[str, dict] = {}
    engine = _get_engine_or_none()
    # Multi-symbol reads from the standard protective evaluator can share
    # one read-consistent snapshot. Keep transaction-bound writer calls,
    # single-symbol recovery and non-practice behavior unchanged.
    scope = {}
    for symbol in symbols or []:
        sym = str(symbol or "").strip().upper()
        if sym:
            scope[sym] = str((lifecycle_by_symbol or {}).get(sym) or "LEGACY")
    if (engine is not None and _conn is None
            and os.getenv("KIS_ENV", "").strip().lower() == "practice"
            and os.getenv("US_PROFIT_CAPTURE_BATCH_READ", "1") == "1"
            and 2 <= sum(life != "LEGACY" for life in scope.values()) <= 128):
        result = _read_profit_capture_batch(engine, trade_date, scope)
        if result is not None:
            return result
    for symbol in symbols or []:
        sym = str(symbol or "").strip().upper()
        if not sym:
            continue
        lifecycle = str((lifecycle_by_symbol or {}).get(sym) or "LEGACY")
        if lifecycle == "LEGACY":
            out[sym] = _normalize_profit_capture_state(trade_date, sym, {}, lifecycle)
            continue
        mem_rows = sorted(
            (
                (td, value) for (td, stored_sym, stored_lifecycle), value in _MEM_PROFIT_CAPTURE_STATE.items()
                if stored_sym == sym and stored_lifecycle == lifecycle and str(td) <= str(trade_date)
            ),
            key=lambda item: item[0],
        )
        state: dict[str, Any] = {"position_lifecycle_id": lifecycle, "meta": {}}
        for _, value in mem_rows:
            candidate = dict(value or {})
            state["meta"].update(dict(candidate.get("meta") or {}))
            for stage_name in ("tp1", "tp2", "tp3"):
                if candidate.get(f"{stage_name}_done"):
                    state[f"{stage_name}_done"] = True
                    state[f"{stage_name}_pending"] = False
                elif not state.get(f"{stage_name}_done") and f"{stage_name}_pending" in candidate:
                    state[f"{stage_name}_pending"] = bool(candidate.get(f"{stage_name}_pending"))
                for suffix in ("order_key", "at", "broker_order_no"):
                    key = f"{stage_name}_{suffix}"
                    if candidate.get(key):
                        state[key] = candidate[key]
        if engine is not None:
            def _read_profit_capture(conn):
                epoch_id = _active_us_epoch(conn)
                sql = """SELECT DISTINCT ON (stage)
                    stage,stage_status,client_order_key,raw_broker_order_no,
                    cumulative_filled_qty,state,updated_at,trade_date
                    FROM us_profit_capture_lifecycle
                    WHERE trade_date<=:td AND symbol=:symbol AND position_lifecycle_id=:lifecycle"""
                params = {"td": trade_date,"symbol":sym,"lifecycle":lifecycle}
                if epoch_id:
                    sql += " AND trading_epoch_id=:epoch_id"
                    params["epoch_id"] = epoch_id
                sql += " ORDER BY stage,trade_date DESC,updated_at DESC"
                return conn.execute(text(sql), params).mappings().all()
            if _conn is not None:
                rows = _read_profit_capture(_conn)
            else:
                with engine.connect() as conn:
                    rows = _read_profit_capture(conn)
            state = _profit_capture_state_from_rows(lifecycle, rows)
        if state and str(state.get("position_lifecycle_id") or "LEGACY") != lifecycle:
            state = {}
        out[sym] = _normalize_profit_capture_state(trade_date, sym, state, lifecycle)
    return out


def mark_us_profit_capture_stage(
    trade_date: str,
    symbol: str,
    stage: str,
    order_key: str | None = None,
    qty: int | None = None,
    notional_usd: float | None = None,
    status: str = "PENDING",
    position_lifecycle_id: str = "",
    broker_order_no: str | None = None,
    filled_qty: int | None = None,
    evidence_type: str | None = None,
    _conn: Any = None,
) -> None:
    """Persist a profit-capture stage as PENDING/ACK/DONE to block duplicates."""
    sym = str(symbol or "").strip().upper()
    td = str(trade_date)
    if not sym:
        return
    stg = str(stage or "").lower().replace("_done", "")
    if stg not in {"tp1", "tp2", "tp3"}:
        return
    lifecycle = str(position_lifecycle_id or "").strip()
    if not lifecycle:
        return
    existing = load_us_profit_capture_state(
        td, [sym], {sym: lifecycle}, _conn=_conn
    ).get(sym, {})
    now_iso = datetime.now(timezone.utc).isoformat()
    status_upper = str(status or "PENDING").upper()
    evidence_upper = str(evidence_type or "").upper()
    try:
        from trader.us.profit_capture import BROKER_TERMINAL_EVIDENCE
    except Exception:
        BROKER_TERMINAL_EVIDENCE = set()
    meta = dict(existing.get("meta") or {})
    if qty is not None:
        meta[f"{stg}_qty"] = max(int(meta.get(f"{stg}_qty") or 0), int(qty))
    if order_key:
        order_keys = list(meta.get(f"{stg}_order_keys") or [])
        if order_key not in order_keys:
            order_keys.append(order_key)
        meta[f"{stg}_order_keys"] = order_keys
    if filled_qty is not None and evidence_upper in BROKER_TERMINAL_EVIDENCE:
        try:
            observed_filled = max(0, int(filled_qty))
        except (TypeError, ValueError):
            observed_filled = 0
        if order_key:
            fills_by_order = dict(meta.get(f"{stg}_fills_by_order_key") or {})
            fills_by_order[order_key] = max(int(fills_by_order.get(order_key) or 0), observed_filled)
            meta[f"{stg}_fills_by_order_key"] = fills_by_order
            meta[f"{stg}_filled_qty"] = sum(int(value or 0) for value in fills_by_order.values())
        else:
            meta[f"{stg}_filled_qty"] = max(int(meta.get(f"{stg}_filled_qty") or 0), observed_filled)
    target_qty = int(meta.get(f"{stg}_qty") or 0)
    cumulative_filled_qty = int(meta.get(f"{stg}_filled_qty") or 0)
    actual_stage_complete = (
        evidence_upper in BROKER_TERMINAL_EVIDENCE
        and target_qty > 0
        and cumulative_filled_qty >= target_qty
    )
    terminal_failure = status_upper in {"REJECTED", "FAILED", "EXPIRED", "CANCELLED", "CANCELED"}
    if actual_stage_complete or existing.get(f"{stg}_done"):
        existing[f"{stg}_done"] = True
        existing[f"{stg}_pending"] = False
    elif terminal_failure:
        existing[f"{stg}_pending"] = False
        existing[f"{stg}_done"] = False
    else:
        existing[f"{stg}_pending"] = status_upper in {
            "PENDING", "SUBMITTED", "ACK", "ACK_PENDING", "OPEN",
            "PARTIALLY_FILLED", "AMBIGUOUS_ACK", "BROKER_SUBMIT_RESULT_UNKNOWN",
            "ACK_DB_FAILED", "ACK_DB_FAILED_RECONCILE_REQUIRED", "DONE", "FILLED",
        }
    if order_key:
        existing[f"{stg}_order_key"] = order_key
    existing["position_lifecycle_id"] = lifecycle
    if broker_order_no:
        existing[f"{stg}_broker_order_no"] = str(broker_order_no)
    if not terminal_failure:
        existing[f"{stg}_at"] = existing.get(f"{stg}_at") or now_iso
    existing["last_profit_capture_at"] = now_iso
    meta.update({
        "last_stage": stg,
        "last_status": status_upper,
        "last_evidence_type": evidence_upper or None,
    })
    if notional_usd is not None:
        meta[f"{stg}_notional_usd"] = float(notional_usd)
    existing["meta"] = meta
    normalized = _normalize_profit_capture_state(td, sym, existing, lifecycle)
    engine = _get_engine_or_none()
    # A real DB write must be durable before the TP state can be observed as
    # PENDING. Updating the process-local mirror first creates phantom
    # reservations when the SQL transaction fails and can strand future ticks.
    # A no-DB test/offline backend retains the existing in-memory behavior.
    if engine is None:
        _MEM_PROFIT_CAPTURE_STATE[(td, sym, lifecycle)] = normalized
    if engine is not None:
        stage_status = "DONE" if normalized.get(f"{stg}_done") else "PENDING" if normalized.get(f"{stg}_pending") else "NOT_TRIGGERED"
        def _write_profit_capture(conn):
            epoch_id = _active_us_epoch(conn)
            params = {"td":td,"symbol":sym,"lifecycle":lifecycle,"stage":stg,"status":stage_status,
                      "key":order_key,"raw":broker_order_no,"canonical":normalize_us_order_no(broker_order_no),
                      # The row records the economic stage target, not the
                      # quantity of this particular retry. On a new trading
                      # date there is no older row for GREATEST to preserve.
                      "requested":max(int(qty or 0), int(meta.get(f"{stg}_qty") or 0)),
                      "filled":int(meta.get(f"{stg}_filled_qty") or 0),
                      "state":_json_param(normalized)}
            if epoch_id:
                params["epoch_id"] = epoch_id
                sql = """INSERT INTO us_profit_capture_lifecycle
                    (trade_date,symbol,position_lifecycle_id,stage,stage_status,client_order_key,
                     raw_broker_order_no,canonical_broker_order_no,requested_qty,cumulative_filled_qty,trading_epoch_id,state,updated_at)
                    VALUES (:td,:symbol,:lifecycle,:stage,:status,:key,:raw,:canonical,:requested,:filled,:epoch_id,CAST(:state AS jsonb),NOW())
                    ON CONFLICT (trade_date,symbol,position_lifecycle_id,stage) DO UPDATE SET
                     stage_status=EXCLUDED.stage_status,client_order_key=COALESCE(EXCLUDED.client_order_key,us_profit_capture_lifecycle.client_order_key),
                     raw_broker_order_no=COALESCE(EXCLUDED.raw_broker_order_no,us_profit_capture_lifecycle.raw_broker_order_no),
                     canonical_broker_order_no=COALESCE(EXCLUDED.canonical_broker_order_no,us_profit_capture_lifecycle.canonical_broker_order_no),
                     requested_qty=GREATEST(us_profit_capture_lifecycle.requested_qty,EXCLUDED.requested_qty),
                     cumulative_filled_qty=GREATEST(us_profit_capture_lifecycle.cumulative_filled_qty,EXCLUDED.cumulative_filled_qty),
                     trading_epoch_id=COALESCE(us_profit_capture_lifecycle.trading_epoch_id,EXCLUDED.trading_epoch_id),
                     state=us_profit_capture_lifecycle.state || EXCLUDED.state,updated_at=NOW()"""
            else:
                sql = """INSERT INTO us_profit_capture_lifecycle
                    (trade_date,symbol,position_lifecycle_id,stage,stage_status,client_order_key,
                     raw_broker_order_no,canonical_broker_order_no,requested_qty,cumulative_filled_qty,state,updated_at)
                    VALUES (:td,:symbol,:lifecycle,:stage,:status,:key,:raw,:canonical,:requested,:filled,CAST(:state AS jsonb),NOW())
                    ON CONFLICT (trade_date,symbol,position_lifecycle_id,stage) DO UPDATE SET
                     stage_status=EXCLUDED.stage_status,client_order_key=COALESCE(EXCLUDED.client_order_key,us_profit_capture_lifecycle.client_order_key),
                     raw_broker_order_no=COALESCE(EXCLUDED.raw_broker_order_no,us_profit_capture_lifecycle.raw_broker_order_no),
                     canonical_broker_order_no=COALESCE(EXCLUDED.canonical_broker_order_no,us_profit_capture_lifecycle.canonical_broker_order_no),
                     requested_qty=GREATEST(us_profit_capture_lifecycle.requested_qty,EXCLUDED.requested_qty),
                     cumulative_filled_qty=GREATEST(us_profit_capture_lifecycle.cumulative_filled_qty,EXCLUDED.cumulative_filled_qty),
                     state=us_profit_capture_lifecycle.state || EXCLUDED.state,updated_at=NOW()"""
            conn.execute(text(sql), params)
        if _conn is not None:
            _write_profit_capture(_conn)
        else:
            with engine.begin() as conn:
                _write_profit_capture(conn)




def _proven_us_tp_partial_retry(conn, params, stage_row, claim, intent_meta):
    """Re-read the complete previous attempts under the caller's claim lock."""
    from trader.us.tp_partial_retry import proven_partial_tp_remainder

    attempts = conn.execute(text("""
        SELECT attempt_id, client_order_key, requested_qty, cumulative_filled_qty,
               attempt_state, authoritative
          FROM us_execution_attempts
         WHERE action_key=:action AND attempt_id<>:attempt
         ORDER BY attempt_no
    """), params).mappings().all()
    orders = conn.execute(text("""
        SELECT o.client_order_key, o.symbol, o.side, o.status, o.order_no,
               o.qty_requested, o.qty_filled, o.meta
          FROM us_orders o
         WHERE o.trading_epoch_id=:epoch AND o.trade_date<=:td
           AND o.client_order_key IN (
               SELECT client_order_key FROM us_execution_attempts
                WHERE action_key=:action AND attempt_id<>:attempt
           )
    """), params).mappings().all()
    events = conn.execute(text("""
        SELECT client_order_key, submit_attempt_id, event_type, payload,
               canonical_broker_order_no, raw_broker_order_no, cumulative_filled_qty
          FROM us_order_events
         WHERE trading_epoch_id=:epoch AND trade_date<=:td AND symbol=:sym
           AND side='SELL' AND profit_capture_stage=:stage
           AND client_order_key IN (
               SELECT client_order_key FROM us_execution_attempts
                WHERE action_key=:action AND attempt_id<>:attempt
           )
    """), params).mappings().all()
    return proven_partial_tp_remainder(
        claim=claim, current_attempt=claim, prior_attempts=attempts,
        prior_orders=orders, prior_events=events, stage=stage_row, intent_meta=intent_meta,
        account=str(params["account"]), cycle=str(params["cycle"]),
        symbol=str(params["sym"]), stage_name=str(params["stage"]),
        qty=int(claim["requested_qty"]),
    )


def _tp_claim_action_matches_stage(action: object, stage: str) -> bool:
    """Match only the two explicit durable TP action spellings, never another stage."""
    normalized = str(action or "").strip().lower()
    return stage in {"tp1", "tp2", "tp3"} and normalized in {stage, f"take_profit_{stage}"}


def reserve_us_profit_capture_stage_after_claim(
    *, trade_date: str, symbol: str, stage: str, position_lifecycle_id: str,
    client_order_key: str, attempt_id: str, action_key: str, qty: int,
    notional_usd: float, limit_price_usd: float | None = None,
    intent_meta: dict | None = None,
) -> bool:
    """Atomically reserve a native US_STANDARD TP only AFTER its Claim exists.

    The builder creates a decision, not a PENDING broker order. An intent-only
    rejection therefore never owns a TP stage. Stage -> Claim lock order is
    the same as the proven-pre-HTTP release path. A second owner cannot
    replace another pending key even if it has a distinct action instance.
    No broker I/O occurs here and a failed DB commit forbids HTTP.
    """
    sym = str(symbol or "").strip().upper()
    stg = str(stage or "").strip().lower()
    cycle = str(position_lifecycle_id or "").strip()
    key = str(client_order_key or "").strip()
    attempt = str(attempt_id or "").strip()
    action = str(action_key or "").strip()
    if (stg not in {"tp1", "tp2", "tp3"}
            or not all((trade_date, sym, cycle, key, attempt, action))
            or int(qty or 0) < 1):
        return False
    engine = _get_engine_or_none()
    if engine is None:
        return False
    with engine.begin() as conn:
        # Native PG practice only. Keep strict initial account epoch proof;
        # the second mutable proof is performed after the unchanged ordered
        # TP-stage/claim/intent locks, in the order/journal read snapshot.
        native_scope = (
            getattr(getattr(conn, "dialect", None), "name", None) == "postgresql"
            and os.getenv("WSL_RUN_MARKET", "").strip().upper() == "US"
            and os.getenv("KIS_ENV") == "practice"
            and os.getenv("US_TP_STAGE_RESERVE_CURRENT_PROOF", "1") == "1"
        )
        if native_scope:
            from trader.account_state import get_account_key, resolve_env_name
            from trader.db.trading_epoch import active_trading_epoch_id
            scope_env = resolve_env_name()
            if scope_env != "practice":
                return False
            raw_account = get_account_key(env=scope_env)
            if not raw_account:
                return False
            epoch = active_trading_epoch_id(
                conn, env=scope_env, account_id=raw_account, required=True,
            )
            scope = {
                "env": scope_env, "trading_epoch_id": str(epoch),
                "account_id": hashlib.sha256(raw_account.encode("utf-8")).hexdigest(),
            }
        else:
            epoch = _active_us_epoch(conn, required=True)
            scope = _us_execution_claim_scope()
        if (not epoch or scope.get("env") != "practice"
                or str(scope.get("trading_epoch_id")) != str(epoch)
                or not scope.get("account_id")):
            return False
        params = {
            "td": str(trade_date), "sym": sym, "stage": stg,
            "cycle": cycle, "key": key, "attempt": attempt,
            "action": action, "epoch": str(epoch),
            "account": scope["account_id"],
            "price": float(limit_price_usd or 0),
            "notional": float(notional_usd or 0),
            "qty": int(qty),
            "fresh_meta": _json_param(intent_meta or {}),
        }
        # Serialize one economic TP stage across trading dates, not just
        # today's row. Otherwise a new-session Claim could reserve a second
        # SELL while yesterday's exact stage still has a live PENDING order.
        conn.execute(text("""
            SELECT pg_advisory_xact_lock(hashtextextended(:identity,0))
        """), {"identity": "|".join((str(epoch), sym, cycle, stg))})
        historical = conn.execute(text("""
            SELECT stage_status, cumulative_filled_qty, requested_qty
              FROM us_profit_capture_lifecycle
             WHERE trade_date < :td AND symbol=:sym AND stage=:stage
               AND position_lifecycle_id=:cycle AND trading_epoch_id=:epoch
             ORDER BY trade_date DESC FOR UPDATE
        """), params).mappings().all()
        if any(
            str(previous.get("stage_status") or "") in {"PENDING", "DONE"}
            for previous in historical
        ):
            return False
        stage_row = conn.execute(text("""
            SELECT stage_status, client_order_key, cumulative_filled_qty, requested_qty
              FROM us_profit_capture_lifecycle
             WHERE trade_date=:td AND symbol=:sym
               AND position_lifecycle_id=:cycle AND stage=:stage
               AND trading_epoch_id=:epoch
             FOR UPDATE
        """), params).mappings().one_or_none()
        if stage_row and (
            str(stage_row["stage_status"]) in {"PENDING", "DONE"}
        ):
            return False
        # A second attempt, an unknown ACK, or an unscoped claim cannot
        # replace the stage reservation.
        claim = conn.execute(text("""
            SELECT c.action_key, c.action, c.target_qty, c.filled_qty_before_attempt,
                   c.action_state, c.active_attempt_id, c.lifecycle_id,
                   c.account_id, a.attempt_state, a.client_order_key,
                   a.requested_qty
              FROM us_execution_claims c
              JOIN us_execution_attempts a ON a.action_key=c.action_key
             WHERE c.action_key=:action AND a.attempt_id=:attempt
               AND c.trade_date=:td AND c.env='practice' AND c.market='US'
               AND c.account_id=:account AND c.trading_epoch_id=:epoch
               AND c.strategy_owner='US_STANDARD'
             FOR UPDATE OF c
        """), params).mappings().all()
        if (len(claim) != 1
                or str(claim[0]["action_state"]) != "IN_FLIGHT"
                or str(claim[0].get("active_attempt_id") or "") != attempt
                or str(claim[0].get("attempt_state") or "") != "CREATED"
                or str(claim[0].get("client_order_key") or "") != key
                or str(claim[0].get("lifecycle_id") or "") != cycle
                or not _tp_claim_action_matches_stage(claim[0].get("action"), stg)
                or int(claim[0].get("requested_qty") or 0) != int(qty)):
            return False
        prior_stage = stage_row or (historical[0] if historical else None)
        if int(claim[0].get("filled_qty_before_attempt") or 0) > 0 and (
            not prior_stage or int(prior_stage.get("cumulative_filled_qty") or 0) <= 0
        ):
            return False
        if prior_stage and int(prior_stage.get("cumulative_filled_qty") or 0) > 0:
            if not _proven_us_tp_partial_retry(
                conn, params, prior_stage, claim[0], dict(intent_meta or {}),
            ):
                return False
        elif historical and any(int(row.get("cumulative_filled_qty") or 0) > 0 for row in historical):
            # Never discard an older cumulative fill behind an inconsistent row.
            return False
        row = conn.execute(text("""
            SELECT status,meta,qty,limit_price_usd,notional_usd FROM us_order_intents
             WHERE trade_date=:td AND client_order_key=:key
               AND symbol=:sym AND side='SELL' AND trading_epoch_id=:epoch
             FOR UPDATE
        """), params).mappings().one_or_none()
        if row is None or str(row.get("status") or "") not in {"PENDING", "BLOCKED"}:
            return False
        if native_scope:
            # Keep all existing journal rows and the original validator below.
            # This isn't a cached proof and cannot become HTTP authority.
            # Unlike the later HTTP verifier, this stage reservation permits
            # only the existing exact CLAIM_PREPARED event types.
            if resolve_env_name() != scope_env or get_account_key(env=scope_env) != raw_account:
                return False
            proofs = conn.execute(text("""
                WITH active AS MATERIALIZED (
                    SELECT trading_epoch_id FROM trading_epochs
                     WHERE env='practice' AND account_id=:raw_account AND status='ACTIVE'
                     ORDER BY started_at DESC, created_at DESC LIMIT 2
                ), header AS MATERIALIZED (
                    SELECT (
                        (SELECT COUNT(*) FROM active)=1
                        AND EXISTS(SELECT 1 FROM active WHERE trading_epoch_id=:epoch)
                    ) AS epoch_ok,
                    EXISTS(
                        SELECT 1 FROM us_orders
                         WHERE trade_date=:td AND client_order_key=:key AND trading_epoch_id=:epoch
                    ) AS broker_order_exists
                )
                SELECT header.epoch_ok, header.broker_order_exists, e.*
                  FROM header LEFT JOIN LATERAL (
                    SELECT TRUE AS event_present, event_type, submit_attempt_id
                      FROM us_order_events WHERE trade_date=:td
                       AND client_order_key=:key AND trading_epoch_id=:epoch
                ) AS e ON TRUE
            """), {**params, "raw_account":raw_account}).mappings().all()
            if (not proofs or any(p["epoch_ok"] is not True for p in proofs)
                    or any(p["broker_order_exists"] is not False for p in proofs)):
                return False
            events = [p for p in proofs if p["event_present"] is True]
        else:
            if conn.execute(text("""
                SELECT 1 FROM us_orders WHERE trade_date=:td
                   AND client_order_key=:key AND trading_epoch_id=:epoch LIMIT 1
            """), params).scalar_one_or_none() is not None:
                return False
            events = conn.execute(text("""
                SELECT event_type,submit_attempt_id FROM us_order_events
                 WHERE trade_date=:td AND client_order_key=:key
                   AND trading_epoch_id=:epoch
            """), params).mappings().all()
        if any(
            str(event.get("submit_attempt_id") or "") != attempt
            or str(event.get("event_type") or "") != "BROKER_CLAIM_PREPARED"
            for event in events
        ):
            return False
        old_meta = _parse_json_meta(row.get("meta"))
        current_meta = dict(intent_meta or {})
        if (str(current_meta.get("submit_attempt_id") or "") != attempt
                or current_meta.get("tp_pending_deferred_to_claim") is not True):
            return False
        for field in (
            "source_entry_contract_sha256", "position_lifecycle_id",
            "portfolio_epoch_id", "position_cycle_id", "broker_account_hash",
        ):
            old, current = old_meta.get(field), current_meta.get(field)
            if old not in (None, "") and current not in (None, "") and str(old) != str(current):
                return False
        previous = str(old_meta.get("submit_attempt_id") or "")
        if previous != attempt or str(row.get("status") or "") == "BLOCKED":
            # A repeated, deterministic TP key from an intent-only risk/price
            # rejection may be rearmed ONLY when the old attempt never
            # acquired a Claim or journaled possible broker submission.
            # No other attempt under this key may exist, even terminal.
            old_attempt = conn.execute(text("""
                SELECT 1 FROM us_execution_attempts
                 WHERE client_order_key=:key AND attempt_id<>:attempt LIMIT 1
            """), params).scalar_one_or_none()
            if old_attempt is not None:
                return False
            updated = conn.execute(text("""
                UPDATE us_order_intents SET status='PENDING',
                    qty=:qty, limit_price_usd=:price, notional_usd=:notional,
                    meta=CAST(:fresh_meta AS jsonb)
                 WHERE trade_date=:td AND client_order_key=:key
                   AND symbol=:sym AND side='SELL'
                   AND trading_epoch_id=:epoch
                   AND status IN ('PENDING','BLOCKED')
            """), params)
            if updated.rowcount != 1:
                return False
        elif int(row.get("qty") or 0) != int(qty):
            return False
        mark_us_profit_capture_stage(
            str(trade_date), sym, stg, order_key=key,
            position_lifecycle_id=cycle, qty=int(qty),
            notional_usd=float(notional_usd), status="PENDING",
            _conn=conn,
        )
        saved = conn.execute(text("""
            SELECT stage_status, client_order_key
              FROM us_profit_capture_lifecycle
             WHERE trade_date=:td AND symbol=:sym
               AND position_lifecycle_id=:cycle AND stage=:stage
               AND trading_epoch_id=:epoch
        """), params).mappings().one_or_none()
        if not (
            saved and str(saved["stage_status"]) == "PENDING"
            and str(saved["client_order_key"] or "") == key
        ):
            # A conflict with an older epoch's unique TP row or a stale
            # lifecycle must ROLLBACK the intent rearm too, not commit a
            # half-updated attempt and continue to KIS.
            raise RuntimeError("US_TP_CLAIM_STAGE_ATOMIC_READBACK_FAILED")
        return True


def _tp_journal_exact_pre_http_attempt(
    events: list[dict], *, attempt_id: str,
) -> bool:
    """P06: exact native Attempt may coexist with read-only Stage4 NO_MATCH.

    A 2026-12-01 TP1 race inserted JOURNAL_REPLAY_STARTED and
    JOURNAL_REPLAY_UNRESOLVED/NO_MATCH between the router's durable
    BROKER_SUBMIT_STARTED marker and actual KIS HTTP. Those Stage4 diagnostics
    are NOT broker submission, ACK, fill, or cancellation proof.

    Permit only the same Attempt's *non-economical* diagnostics. Every row
    must have no broker order number, zero cumulative fill, and a strictly
    recognized event and status. An UNKNOWN broker outcome, other Attempt,
    post-submit ACK, or any economic observation remains fenced. The
    existing stage, Claim, Attempt, reservation, quote and Tick authority
    checks are independent and mandatory.
    """
    if not attempt_id or not events:
        return False
    saw_submit_marker = False
    for e in events:
        if str(e.get("submit_attempt_id") or "") != attempt_id:
            return False
        if (str(e.get("canonical_broker_order_no") or "").strip()
                or str(e.get("raw_broker_order_no") or "").strip()
                or int(e.get("cumulative_filled_qty") or 0) != 0):
            return False
        kind = str(e.get("event_type") or "")
        payload = _parse_json_meta(e.get("payload"))
        if kind == "BROKER_SUBMIT_STARTED":
            saw_submit_marker = True
        elif kind == "BROKER_CLAIM_PREPARED":
            pass
        elif kind == "JOURNAL_REPLAY_STARTED":
            if str(payload.get("broker_status") or ""):
                return False
        elif kind == "JOURNAL_REPLAY_UNRESOLVED":
            if payload.get("broker_status") != "NO_MATCH":
                return False
        else:
            return False
    return saw_submit_marker


def verify_us_tp_claim_stage_at_http_boundary(
    *, trade_date: str, symbol: str, stage: str, position_lifecycle_id: str,
    client_order_key: str, attempt_id: str, action_key: str,
) -> bool:
    """Before native KIS POST: scoped, locked TP+Claim authority still exists.

    The stage cannot be released as intent-only while a matching Claim is
    IN_FLIGHT. A raced pre-claim cancellation is caught by the stage lock
    here; no broker HTTP is allowed from a stale/other attempt.
    """
    def _deny(reason: str) -> bool:
        # The canonical broker/TP fence does not change. Preserve a bounded
        # diagnostic reason to distinguish P06 from unrelated P04/P08 blocks.
        # Never log raw account IDs, order keys or database exception details.
        logger.warning("[US_TP][PRE_HTTP_FENCE] symbol=%s stage=%s reason=%s "
                       "action=NO_BROKER_HTTP", symbol, stage, reason)
        return False

    engine = _get_engine_or_none()
    if engine is None:
        return _deny("DB_UNAVAILABLE")
    epoch_params = dict(
        td=str(trade_date or ""), sym=str(symbol or "").upper().strip(),
        stage=str(stage or "").lower(), cycle=str(position_lifecycle_id or ""),
        key=str(client_order_key or ""), attempt=str(attempt_id or ""),
        action=str(action_key or ""),
    )
    if (not all(epoch_params.values())
            or epoch_params["stage"] not in {"tp1", "tp2", "tp3"}):
        return _deny("IDENTITY_OR_STAGE_INVALID")
    with engine.begin() as conn:
        # Native WSL practice only. Resolve the exact account identity once
        # and preserve a fresh second ACTIVE epoch proof at the end of the
        # locked stage/claim read. Do not cache mutable account/epoch state;
        # offline, legacy and non-PG adapters keep the original route.
        native_scope = (
            getattr(getattr(conn, "dialect", None), "name", None) == "postgresql"
            and os.getenv("WSL_RUN_MARKET", "").strip().upper() == "US"
            and os.getenv("KIS_ENV") == "practice"
            and os.getenv("US_TP_HTTP_FRESH_PROOF_JOIN", "1") == "1"
        )
        if native_scope:
            from trader.account_state import get_account_key, resolve_env_name
            from trader.db.trading_epoch import active_trading_epoch_id
            scope_env = resolve_env_name()
            if scope_env != "practice":
                return _deny("ACCOUNT_OR_EPOCH_UNVERIFIED")
            raw_account = get_account_key(env=scope_env)
            if not raw_account:
                return _deny("ACCOUNT_OR_EPOCH_UNVERIFIED")
            epoch = active_trading_epoch_id(
                conn, env=scope_env, account_id=raw_account, required=True,
            )
            scope = {
                "env": scope_env, "trading_epoch_id": str(epoch),
                "account_id": hashlib.sha256(raw_account.encode("utf-8")).hexdigest(),
            }
        else:
            epoch = _active_us_epoch(conn, required=True)
            scope = _us_execution_claim_scope()
        if (scope.get("env") != "practice" or not epoch
                or scope.get("trading_epoch_id") != str(epoch)
                or not scope.get("account_id")):
            return _deny("ACCOUNT_OR_EPOCH_UNVERIFIED")
        params = {**epoch_params, "epoch": str(epoch), "account": scope["account_id"]}
        stage_row = conn.execute(text("""
            SELECT stage_status, client_order_key, cumulative_filled_qty, requested_qty
              FROM us_profit_capture_lifecycle WHERE trade_date=:td
               AND symbol=:sym AND position_lifecycle_id=:cycle
               AND stage=:stage AND trading_epoch_id=:epoch FOR UPDATE
        """), params).mappings().one_or_none()
        if (not stage_row or stage_row["stage_status"] != "PENDING"
                or stage_row["client_order_key"] != params["key"]):
            return _deny("TP_STAGE_PENDING_OR_ORDER_KEY_MISMATCH")
        claim = conn.execute(text("""
            SELECT c.action_key,c.action,c.target_qty,c.filled_qty_before_attempt,
                   c.lifecycle_id,c.action_state,c.active_attempt_id,a.attempt_state,
                   a.client_order_key,a.requested_qty
              FROM us_execution_claims c
              JOIN us_execution_attempts a ON a.action_key=c.action_key
             WHERE c.action_key=:action AND a.attempt_id=:attempt
               AND c.trade_date=:td AND c.trading_epoch_id=:epoch
               AND c.env='practice' AND c.account_id=:account
               AND c.market='US' AND c.strategy_owner='US_STANDARD'
             FOR UPDATE OF c
        """), params).mappings().one_or_none()
        if (not claim or claim["action_state"] != "IN_FLIGHT"
                or str(claim["active_attempt_id"] or "") != params["attempt"]
                or str(claim["lifecycle_id"] or "") != params["cycle"]
                or str(claim["client_order_key"] or "") != params["key"]
                or str(claim["attempt_state"] or "") not in {"CREATED", "SUBMITTED"}
                or not _tp_claim_action_matches_stage(claim.get("action"), epoch_params["stage"])):
            return _deny("TP_CLAIM_OWNER_STATE_OR_ATTEMPT_MISMATCH")
        # A native submit may only consume the exact reserved TP remainder.
        stage_remaining = int(stage_row.get("requested_qty") or 0) - int(stage_row.get("cumulative_filled_qty") or 0)
        if stage_remaining <= 0 or stage_remaining != int(claim.get("requested_qty") or 0):
            return _deny("TP_STAGE_REMAINDER_QTY_MISMATCH")
        if (int(claim.get("filled_qty_before_attempt") or 0) > 0
                and int(stage_row.get("cumulative_filled_qty") or 0) <= 0):
            return _deny("TP_CLAIM_PRIOR_FILL_UNVERIFIED")
        if int(stage_row.get("cumulative_filled_qty") or 0) > 0:
            intent_meta = conn.execute(text("""
                SELECT meta FROM us_order_intents
                 WHERE trade_date=:td AND client_order_key=:key
                   AND symbol=:sym AND side='SELL' AND trading_epoch_id=:epoch
            """), params).scalar_one_or_none()
            if not intent_meta or not _proven_us_tp_partial_retry(
                conn, params, stage_row, claim, _parse_json_meta(intent_meta),
            ):
                return _deny("TP_PARTIAL_RETRY_UNVERIFIED")
        if native_scope:
            # The stage lock precedes the claim lock exactly as before.
            # Recheck the live account identity and *current* unique epoch now
            # rather than opening a second connection before lock wait. Read
            # order absence and the entire exact journal in this SAME fresh
            # PostgreSQL snapshot. No row is cached, filtered from the journal,
            # or given authority by aggregation. The original validator below
            # still rejects every conflicting or non-pre-HTTP event.
            if resolve_env_name() != scope_env or get_account_key(env=scope_env) != raw_account:
                return _deny("ACCOUNT_OR_EPOCH_UNVERIFIED")
            proof_rows = conn.execute(text("""
                WITH active AS MATERIALIZED (
                    SELECT trading_epoch_id FROM trading_epochs
                    WHERE env='practice' AND account_id=:raw_account AND status='ACTIVE'
                    ORDER BY started_at DESC, created_at DESC LIMIT 2
                ), header AS MATERIALIZED (
                    SELECT (
                        (SELECT COUNT(*) FROM active)=1
                        AND EXISTS(SELECT 1 FROM active WHERE trading_epoch_id=:epoch)
                    ) AS epoch_ok,
                    EXISTS(
                        SELECT 1 FROM us_orders WHERE trade_date=:td
                           AND client_order_key=:key AND trading_epoch_id=:epoch
                    ) AS broker_order_exists
                )
                SELECT header.epoch_ok, header.broker_order_exists, e.*
                FROM header LEFT JOIN LATERAL (
                    SELECT TRUE AS event_present,
                           event_type, submit_attempt_id, canonical_broker_order_no,
                           raw_broker_order_no, cumulative_filled_qty, payload
                    FROM us_order_events WHERE trade_date=:td
                      AND client_order_key=:key AND trading_epoch_id=:epoch
                ) AS e ON TRUE
            """), {**params, "raw_account": raw_account}).mappings().all()
            if not proof_rows or any(r["epoch_ok"] is not True for r in proof_rows):
                return _deny("ACCOUNT_OR_EPOCH_UNVERIFIED")
            if any(r["broker_order_exists"] is not False for r in proof_rows):
                return _deny("BROKER_ORDER_ALREADY_PERSISTED")
            # Preserve native row and payload types; the LEFT JOIN sentinel is
            # never an event and an empty event list still fails the old proof.
            events = [r for r in proof_rows if r["event_present"] is True]
        else:
            if conn.execute(text("""
                SELECT 1 FROM us_orders WHERE trade_date=:td
                   AND client_order_key=:key AND trading_epoch_id=:epoch LIMIT 1
            """), params).scalar_one_or_none() is not None:
                return _deny("BROKER_ORDER_ALREADY_PERSISTED")
            events = conn.execute(text("""
                SELECT event_type,submit_attempt_id,canonical_broker_order_no,
                       raw_broker_order_no,cumulative_filled_qty,payload
                  FROM us_order_events
                 WHERE trade_date=:td AND client_order_key=:key
                   AND trading_epoch_id=:epoch
            """), params).mappings().all()
        # P06 actual incident: the singleton Stage4 writer can add same-
        # Attempt read-only replay NO_MATCH between durable submit STARTED
        # and the broker HTTP boundary. Do not treat it as another order.
        # The helper still denies ALL ambiguous/ACK/fill/foreign-attempt rows.
        journal_verified = _tp_journal_exact_pre_http_attempt(
            [dict(row) for row in events], attempt_id=params["attempt"],
        )
        return True if journal_verified else _deny("TP_JOURNAL_ATTEMPT_PROOF_MISMATCH")


def release_us_profit_capture_pre_http_abort(
    *, trade_date: str, symbol: str, stage: str,
    position_lifecycle_id: str, client_order_key: str,
    close_intent: bool = False, failure_code: str = "PROVEN_PRE_HTTP_ABORT",
    _conn: Any = None,
) -> bool:
    """Clear a TP intent-only PENDING *only* after proven no-HTTP abort.

    Caller must have durable BROKER_SUBMIT_ABORTED_PRE_IO and successful
    Claim release. Lock the exact TP lifecycle row so a later ACK/attempt
    cannot be overwritten by a stale abort. NEVER apply to unknown POST.
    """
    sym = str(symbol or "").strip().upper()
    stg = str(stage or "").strip().lower()
    lifecycle = str(position_lifecycle_id or "").strip()
    order_key = str(client_order_key or "").strip()
    if not all((trade_date, sym, lifecycle, order_key)) or stg not in {"tp1", "tp2", "tp3"}:
        return False

    engine = _get_engine_or_none()
    if engine is None:
        # An in-memory TP stage cannot certify a durable broker PRE_IO
        # abort, exact Attempt or Claim. Fail closed rather than fabricating
        # a release while the ledger is unavailable.
        return False

    from contextlib import nullcontext
    with (nullcontext(_conn) if _conn is not None else engine.begin()) as conn:
        epoch_id = _active_us_epoch(conn)
        params = {
            "td": str(trade_date), "sym": sym, "stage": stg,
            "lifecycle": lifecycle, "key": order_key,
        }
        epoch_clause = ""
        if epoch_id:
            params["epoch"] = epoch_id
            epoch_clause = " AND trading_epoch_id=:epoch"
        row = conn.execute(text("""
            SELECT stage_status, cumulative_filled_qty, requested_qty
            FROM us_profit_capture_lifecycle
            WHERE trade_date=:td AND symbol=:sym
              AND position_lifecycle_id=:lifecycle AND stage=:stage
              AND client_order_key=:key
        """ + epoch_clause + " FOR UPDATE"), params).mappings().one_or_none()
        if not row or str(row["stage_status"]) != "PENDING":
            return False
        # The stage row alone is NOT proof of a never-submitted order. Check
        # durable journal and execution Claim in the SAME PG transaction
        # before changing this stage. Missing events/attempts are UNKNOWN.
        if not epoch_id:
            return False
        events = conn.execute(text("""
            SELECT event_type, submit_attempt_id, canonical_broker_order_no,
                   raw_broker_order_no, cumulative_filled_qty, payload
              FROM us_order_events
             WHERE trade_date=:td AND client_order_key=:key
               AND symbol=:sym AND side='SELL' AND profit_capture_stage=:stage
               AND trading_epoch_id=:epoch
        """), params).mappings().all()
        abort_types = {
            "BROKER_SUBMIT_ABORTED_PRE_IO",
            "BROKER_SUBMIT_ABORTED_BEFORE_BOUNDARY",
        }
        abort_ids = {
            str(e.get("submit_attempt_id") or "").strip()
            for e in events if str(e.get("event_type") or "") in abort_types
        }
        if (not events or "" in abort_ids or len(abort_ids) != 1):
            return False
        attempt_id = next(iter(abort_ids))
        # 11/25 incident: the reconcile worker can record local replay
        # STARTED/NO_MATCH while the native router records a durable no-POST
        # abort. These two local diagnostics alone are not broker evidence.
        # All other replay outcomes, broker numbers, positive fills, or
        # another attempt still fence this stage.
        replay_no_match = False
        for e in events:
            if str(e.get("submit_attempt_id") or "").strip() != attempt_id:
                return False
            if (str(e.get("canonical_broker_order_no") or "").strip()
                    or str(e.get("raw_broker_order_no") or "").strip()
                    or int(e.get("cumulative_filled_qty") or 0) != 0):
                return False
            event_type = str(e.get("event_type") or "")
            if event_type in abort_types | {"BROKER_SUBMIT_STARTED", "BROKER_CLAIM_PREPARED"}:
                continue
            payload = _parse_json_meta(e.get("payload"))
            if event_type == "JOURNAL_REPLAY_STARTED" and not payload.get("broker_status"):
                continue
            if event_type == "JOURNAL_REPLAY_UNRESOLVED" and payload.get("broker_status") == "NO_MATCH":
                replay_no_match = True
                continue
            return False
        attempt = conn.execute(text("""
            SELECT a.attempt_state, a.authoritative, a.requested_qty,
                   c.action_key,c.action,c.target_qty,c.filled_qty_before_attempt,
                   c.lifecycle_id,c.account_id,c.action_state,c.active_attempt_id,
                   c.claim_conflicts,c.portfolio_epoch_id,c.position_cycle_id
              FROM us_execution_attempts a
              JOIN us_execution_claims c ON c.action_key=a.action_key
             WHERE a.attempt_id=:attempt AND a.client_order_key=:key
               AND c.trade_date=:td AND c.trading_epoch_id=:epoch
               AND c.env='practice' AND c.market='US'
               AND c.strategy_owner='US_STANDARD'
             FOR UPDATE OF c
        """), {**params, "attempt": attempt_id}).mappings().all()
        if (len(attempt) != 1
                or str(attempt[0].get("attempt_state") or "") != "ABANDONED_PRE_SUBMIT"
                or attempt[0].get("authoritative") is not True
                or str(attempt[0].get("action_state") or "") != "OPEN"
                or attempt[0].get("active_attempt_id")
                or int(attempt[0].get("claim_conflicts") or 0) != 0):
            return False
        # Even a terminal order row requires independent broker evidence;
        # an order row with this key contradicts the PRE_IO-only certificate.
        if conn.execute(text("""
            SELECT 1 FROM us_orders
             WHERE client_order_key=:key LIMIT 1
        """), params).scalar_one_or_none() is not None:
            return False
        if conn.execute(text("""
            SELECT 1 FROM us_fills WHERE client_order_key=:key LIMIT 1
        """), params).scalar_one_or_none() is not None:
            return False
        partial_stage = int(row.get("cumulative_filled_qty") or 0) > 0
        if partial_stage:
            scope = _us_execution_claim_scope()
            retry_intent = conn.execute(text("""
                SELECT meta FROM us_order_intents WHERE trade_date=:td
                  AND client_order_key=:key AND symbol=:sym AND side='SELL'
                  AND trading_epoch_id=:epoch
            """), params).scalar_one_or_none()
            proof_params = {
                **params, "cycle": lifecycle, "action": attempt[0]["action_key"],
                "attempt": attempt_id, "account": scope.get("account_id"),
            }
            if (scope.get("env") != "practice"
                    or str(scope.get("trading_epoch_id") or "") != str(epoch_id)
                    or not scope.get("account_id")
                    or str(attempt[0].get("account_id") or "") != str(scope["account_id"])
                    or not retry_intent
                    or not _proven_us_tp_partial_retry(
                        conn, proof_params, row, attempt[0], _parse_json_meta(retry_intent),
                    )):
                return False
        current = load_us_profit_capture_state(
            trade_date, [sym], {sym: lifecycle}, _conn=conn,
        ).get(sym, {})
        allowable_stage_markers = {"PENDING", "SUBMITTED"}
        if replay_no_match and not partial_stage:
            allowable_stage_markers.add("AMBIGUOUS_ACK")
        # A process may durably release the exact pre-I/O attempt, then persist
        # the specific PRE_IO failure marker before its stage release commits.
        # That marker is NOT a certificate by itself: all locked journal,
        # authoritative abandoned attempt, inactive claim, no order/fill, and
        # exact intent closure checks still have to pass. Restrict the recovery
        # to zero-fill stages whose intent is closed in the same transaction.
        if close_intent and not partial_stage:
            allowable_stage_markers.add("BROKER_SUBMIT_PRE_IO_FAILED")
        if (str(current.get(f"{stg}_order_key") or "") != order_key
                or not current.get(f"{stg}_pending")
                or current.get(f"{stg}_done")
                or str((current.get("meta") or {}).get("last_status") or "") not in allowable_stage_markers
                or (current.get(f"{stg}_broker_order_no") and not partial_stage)):
            return False
        if close_intent:
            # A previously separated intent close could commit after the
            # stage was released, leaving PENDING and failing the next claim.
            # Both exact transitions must now be one PostgreSQL transaction.
            import re as _re
            if (not order_key.startswith("US_PC_")
                    or not _re.fullmatch(r"[A-Z0-9_]{1,100}", str(failure_code or ""))):
                return False
            scope = _us_execution_claim_scope()
            attempt_scope = attempt[0]
            if (str(scope.get("env") or "").lower() != "practice"
                    or str(scope.get("trading_epoch_id") or "") != str(epoch_id)
                    or not scope.get("account_id")
                    or str(attempt_scope.get("account_id") or "") != str(scope["account_id"])
                    or str(attempt_scope.get("action") or "").lower() != stg):
                return False
            intent_row = conn.execute(text("""
                SELECT status, meta
                  FROM us_order_intents
                 WHERE trade_date=:td AND client_order_key=:key
                   AND symbol=:sym AND side='SELL'
                   AND trading_epoch_id=:epoch
                 FOR UPDATE
            """), params).mappings().one_or_none()
            if not intent_row or str(intent_row.get("status") or "") != "PENDING":
                return False
            intent_meta = _parse_json_meta(intent_row.get("meta"))
            claim_cycle = str(attempt_scope.get("lifecycle_id") or "")
            if (str(intent_meta.get("submit_attempt_id") or "") != attempt_id
                    or str(intent_meta.get("profit_capture_stage") or "").lower() != stg
                    or str(intent_meta.get("strategy_owner") or "US_STANDARD").upper() != "US_STANDARD"
                    or (intent_meta.get("position_lifecycle_id")
                        and str(intent_meta["position_lifecycle_id"]) != claim_cycle)):
                return False
            if claim_cycle != lifecycle:
                # Adopted legacy V2 (e.g. PG): the TP ledger stays on the
                # original BUY lifecycle, the execution claim is a distinct
                # management cycle. Verify the exact preexisting forward
                # attribution contract; never guess or rewrite either ID.
                from trader.us.profit_capture import tp_stage_lifecycle_from_order_proof
                if (partial_stage
                        or not claim_cycle
                        or str(attempt_scope.get("position_cycle_id") or "") != claim_cycle
                        or str(intent_meta.get("broker_account_hash") or "") != str(scope["account_id"])
                        or str(intent_meta.get("trading_epoch_id") or "") != str(epoch_id)
                        or not attempt_scope.get("portfolio_epoch_id")
                        or str(intent_meta.get("portfolio_epoch_id") or "") != str(attempt_scope["portfolio_epoch_id"])):
                    return False
                try:
                    source_cycle = tp_stage_lifecycle_from_order_proof(
                        claim_cycle, intent_meta, client_order_key=order_key)
                except ValueError:
                    return False
                if source_cycle != lifecycle:
                    return False
            updated = conn.execute(text("""
                UPDATE us_order_intents
                   SET status='BLOCKED',
                       meta=COALESCE(meta, '{}'::jsonb) || CAST(:patch AS jsonb)
                 WHERE trade_date=:td AND client_order_key=:key
                   AND symbol=:sym AND side='SELL' AND trading_epoch_id=:epoch
                   AND status='PENDING'
            """), {**params, "patch": _json_param({
                "pre_io_abort_attempt_id": attempt_id,
                "pre_io_abort_stage": "BEFORE_KIS_HTTP",
                "pre_io_abort_code": failure_code,
            })})
            if updated.rowcount != 1:
                return False
        mark_us_profit_capture_stage(
            trade_date, sym, stg, order_key=order_key,
            position_lifecycle_id=lifecycle, status="FAILED",
            evidence_type="BROKER_SUBMIT_ABORTED_PRE_IO", _conn=conn,
        )
        # The routine above has legacy early-return cases (missing stage,
        # invalid lifecycle) and its normal return is None. A successful
        # function call is NOT proof the original TP stage was released.
        # Recheck both durable rows while holding the same row locks. Raising
        # (rather than returning False) is essential AFTER any UPDATE:
        # SQLAlchemy engine.begin() must roll back the closed intent too.
        if close_intent:
            verified = conn.execute(text("""
                SELECT stage_status, client_order_key, trading_epoch_id, state
                  FROM us_profit_capture_lifecycle
                 WHERE trade_date=:td AND symbol=:sym AND stage=:stage
                   AND position_lifecycle_id=:lifecycle
                   AND client_order_key=:key AND trading_epoch_id=:epoch
                 FOR UPDATE
            """), params).mappings().one_or_none()
            closed = conn.execute(text("""
                SELECT status, meta FROM us_order_intents
                 WHERE trade_date=:td AND client_order_key=:key
                   AND symbol=:sym AND side='SELL'
                   AND trading_epoch_id=:epoch
                 FOR UPDATE
            """), params).mappings().one_or_none()
            stage_state = _parse_json_meta(verified.get("state")) if verified else {}
            if (not verified
                    or str(verified.get("stage_status") or "") != "NOT_TRIGGERED"
                    or not closed
                    or str(closed.get("status") or "") != "BLOCKED"
                    or str(_parse_json_meta(closed.get("meta")).get(
                        "pre_io_abort_attempt_id") or "") != attempt_id
                    or bool(stage_state.get(f"{stg}_pending"))
                    or bool(stage_state.get(f"{stg}_done"))):
                raise RuntimeError(
                    "US_TP_PRE_IO_ATOMIC_POSTCONDITION_UNVERIFIED_ROLLBACK"
                )
        return True


def mark_us_position_exit_stage(
    trade_date: str,
    symbol: str,
    stage: str,
    order_key: str | None = None,
    status: str = "PENDING",
    lifecycle_id: str | None = None,
) -> None:
    """Persist trend/time exit stage transitions in state.trend."""
    sym = str(symbol or "").strip().upper()
    stg = str(stage or "").strip().lower()
    if stg not in {"trend_trim", "trend_exit", "time_stop_trim", "time_stop_exit"}:
        return
    td = str(trade_date)
    risk = load_us_position_risk_state(sym, td) or load_latest_us_position_risk_state(sym, td) or {}
    state = dict(risk.get("state") or {})
    trend = dict(state.get("trend") or {})
    current_lifecycle = (state.get("lifecycle") or {}).get("lifecycle_id") if isinstance(state.get("lifecycle"), dict) else None
    if lifecycle_id and trend.get("lifecycle_id") and trend.get("lifecycle_id") != lifecycle_id:
        if current_lifecycle and current_lifecycle != lifecycle_id:
            logger.info("[US_POSITION][TREND_STAGE] symbol=%s stage=%s status=%s lifecycle_id=%s action=IGNORE_STALE_LIFECYCLE current_lifecycle_id=%s", sym, stg, status, lifecycle_id, current_lifecycle)
            return
        trend = {"lifecycle_id": lifecycle_id}
    status_upper = str(status or "PENDING").upper()
    terminal_failure = status_upper in {"REJECTED", "FAILED", "EXPIRED", "CANCELLED", "CANCELED"}
    done = status_upper in {"FILLED", "DONE"}
    pending = status_upper in {"PENDING", "ACK", "SUBMITTED", "PARTIALLY_FILLED", "ACK_DB_FAILED"}
    trend[f"{stg}_pending"] = bool(pending and not done and not terminal_failure)
    if done:
        trend[f"{stg}_done"] = True
    elif terminal_failure:
        trend[f"{stg}_done"] = False
    if order_key:
        trend[f"{stg}_order_key"] = order_key
    now_iso = datetime.now(timezone.utc).isoformat()
    if done:
        trend[f"{stg}_trade_date"] = td
        trend[f"{stg}_at"] = now_iso
    trend["last_exit_stage"] = stg
    trend["last_exit_stage_status"] = status_upper
    trend["updated_at"] = now_iso
    if lifecycle_id:
        trend["lifecycle_id"] = lifecycle_id
    state["trend"] = trend
    risk["state"] = state
    save_us_position_risk_state(sym, td, risk)
    logger.info("[US_POSITION][TREND_STAGE] symbol=%s stage=%s status=%s pending=%s done=%s order_key=%s lifecycle_id=%s", sym, stg, status_upper, trend.get(f"{stg}_pending"), trend.get(f"{stg}_done"), order_key, lifecycle_id)

class CommittedUSRiskState(dict):
    """Immediate transaction result; never reconstructed from cached position JSON."""


def update_us_soft_stop_risk_state_atomic(
    *, symbol: str, trade_date: str, pnl_pct: float, current_price: float,
    now: datetime, soft_stop_pct: float, policy_revision: str | None = None,
    hwm_position: dict | None = None, hwm_entry_price: float | None = None,
) -> dict:
    """One durable UPSERT: preserve unrelated JSON leaves and concurrent counts.

    Same per-day counter semantics as update_us_soft_stop_risk_state. No
    cache, no guessed epoch, no retry on ambiguous commit. Only use in the
    armed US practice snapshot path; never increase the evaluation frequency
    or change the confirmation threshold here.
    """
    if not all(math.isfinite(float(x)) for x in (pnl_pct, current_price, soft_stop_pct)):
        raise ValueError("US_SOFT_STOP_ATOMIC_INPUT_INVALID")
    if float(current_price) <= 0 or float(soft_stop_pct) <= 0:
        raise ValueError("US_SOFT_STOP_ATOMIC_INPUT_INVALID")
    sym = _risk_state_key(symbol, trade_date)[1]
    if not sym:
        raise ValueError("US_SOFT_STOP_ATOMIC_SYMBOL_INVALID")
    engine = _get_engine_or_none()
    if engine is None or engine.dialect.name != "postgresql":
        raise RuntimeError("US_SOFT_STOP_DURABLE_STATE_WRITE_FAILED")
    observed = now if now.tzinfo else now.replace(tzinfo=timezone.utc)
    breached = float(pnl_pct) <= -float(soft_stop_pct)
    revision = str(policy_revision or "")
    hwm_noop = None
    with engine.begin() as conn:
        _ensure_us_position_risk_state_table(conn)
        locked_scope = None
        if hwm_position is not None and hwm_entry_price is not None:
            from trader.us.atomic_hwm_noop import lock_current_epoch_for_noop
            locked_scope = lock_current_epoch_for_noop(conn, hwm_position)
        epoch = (locked_scope[0] if locked_scope is not None
                 else _active_us_epoch(conn, required=True))
        if not epoch:
            raise RuntimeError("US_SOFT_STOP_DURABLE_EPOCH_UNVERIFIED")
        result = conn.execute(text("""
            INSERT INTO us_position_risk_state AS old
                (trading_epoch_id, trade_date, symbol, soft_stop_breach_count,
                 first_soft_stop_seen_at, last_soft_stop_seen_at,
                 lowest_price_since_breach, last_price, last_pnl_pct, state, updated_at)
            VALUES (:epoch, :td, :symbol, CASE WHEN :breached THEN 1 ELSE 0 END,
                    CASE WHEN :breached THEN CAST(:at AS timestamptz) ELSE NULL END,
                    CASE WHEN :breached THEN CAST(:at AS timestamptz) ELSE NULL END,
                    CASE WHEN :breached THEN :price ELSE NULL END,
                    :price, :pnl, CASE WHEN :revision <> '' THEN
                      jsonb_build_object('soft_stop_policy_revision', CAST(:revision AS text))
                      ELSE '{}'::jsonb END, NOW())
            ON CONFLICT (trading_epoch_id, trade_date, symbol) DO UPDATE SET
                soft_stop_breach_count = CASE WHEN NOT :breached THEN 0
                    WHEN :revision <> '' AND COALESCE(old.state->>'soft_stop_policy_revision','') <> :revision THEN 1
                    ELSE old.soft_stop_breach_count + 1 END,
                first_soft_stop_seen_at = CASE WHEN NOT :breached THEN NULL
                    WHEN :revision <> '' AND COALESCE(old.state->>'soft_stop_policy_revision','') <> :revision THEN CAST(:at AS timestamptz)
                    ELSE COALESCE(old.first_soft_stop_seen_at, CAST(:at AS timestamptz)) END,
                last_soft_stop_seen_at = CASE WHEN :breached THEN CAST(:at AS timestamptz) ELSE NULL END,
                lowest_price_since_breach = CASE WHEN NOT :breached THEN NULL
                    WHEN :revision <> '' AND COALESCE(old.state->>'soft_stop_policy_revision','') <> :revision THEN :price
                    ELSE LEAST(COALESCE(old.lowest_price_since_breach,:price),:price) END,
                last_price = :price, last_pnl_pct = :pnl,
                state = COALESCE(old.state,'{}'::jsonb) || CASE WHEN :revision <> '' THEN
                    jsonb_build_object('soft_stop_policy_revision', CAST(:revision AS text))
                    ELSE '{}'::jsonb END,
                updated_at = NOW()
            RETURNING *
        """), {"epoch": str(epoch), "td": trade_date, "symbol": sym,
                 "breached": breached, "at": observed, "price": float(current_price),
                 "pnl": float(pnl_pct), "revision": revision}).mappings().one()
        saved = dict(result)
        committed = CommittedUSRiskState({
            **_normalize_risk_state(sym, trade_date, saved),
            "trading_epoch_id": str(epoch),
        })
        if locked_scope is not None and locked_scope[1] is not None:
            from trader.us.atomic_hwm_noop import build_locked_noop
            try:
                hwm_noop = build_locked_noop(
                    committed=committed, position=hwm_position, identity=locked_scope[1],
                    symbol=sym, trade_date=trade_date, current_price=current_price,
                    entry_price=hwm_entry_price, now=now,
                )
            except Exception as exc:
                # Pure advisory proof failure cannot cancel the existing risk
                # transaction; the canonical HWM path remains responsible.
                logger.warning("[US_POSITION][ATOMIC_HWM_NOOP_DECLINED] reason=%s", type(exc).__name__)
    # This private proof must never escape an uncommitted transaction.
    # It is available only to the exact immediate snapshot caller.
    if hwm_noop is not None:
        committed._one_observation_hwm_noop = hwm_noop
    logger.info("[US_RISK_STATE][ATOMIC_SOFT_STOP] symbol=%s trade_date=%s count=%s action=%s",
                sym, trade_date, saved.get("soft_stop_breach_count"), "increment" if breached else "reset")
    return committed


def update_us_soft_stop_risk_state(
    *,
    symbol: str,
    trade_date: str,
    pnl_pct: float,
    current_price: float,
    now: datetime,
    soft_stop_pct: float,
    policy_revision: str | None = None,
) -> dict:
    """Increment/reset and persist per-symbol soft-stop state."""
    key_symbol = _risk_state_key(symbol, trade_date)[1]
    # An armed US order path cannot use memory-only soft-stop confirmations.
    # Their loss after restart would make otherwise protected SELL unsafe.
    require_durable = (
        os.getenv("WSL_RUN_MARKET", "").upper() == "US"
        and os.getenv("KIS_ENV", "").strip().lower() in {"practice", "real", "live"}
        and os.getenv("US_ORDER_ARMED", "0").strip().lower() in {
            "1", "true", "yes", "on"
        }
    )
    previous = load_us_position_risk_state(key_symbol, trade_date)
    now_iso = (now if now.tzinfo else now.replace(tzinfo=timezone.utc)).isoformat()
    previous_state = dict(previous.get("state") or {})
    # A newly approved policy must restart its confirmation-tick sequence;
    # counts accumulated at an older threshold are not valid evidence.
    prior_revision = str(previous_state.get("soft_stop_policy_revision") or "")
    revision_changed = bool(policy_revision and prior_revision != str(policy_revision))
    previous_count = 0 if revision_changed else int(previous.get("soft_stop_breach_count") or 0)
    if revision_changed:
        previous = {**previous, "first_soft_stop_seen_at":None,
                    "last_soft_stop_seen_at":None,
                    "lowest_price_since_breach":None}
        previous_state["soft_stop_policy_revision"] = str(policy_revision)
        logger.warning("[US_RISK_STATE][SOFT_POLICY_REVISION_RESET] symbol=%s revision=%s old_revision=%s",
                       key_symbol, policy_revision, prior_revision)
    if float(pnl_pct) <= -float(soft_stop_pct):
        previous_low = previous.get("lowest_price_since_breach")
        try:
            lowest = min(float(previous_low), float(current_price)) if previous_low is not None else float(current_price)
        except (TypeError, ValueError):
            lowest = float(current_price)
        state = {
            **previous,
            "state":previous_state,
            "soft_stop_breach_count": previous_count + 1,
            "first_soft_stop_seen_at": previous.get("first_soft_stop_seen_at") or now_iso,
            "last_soft_stop_seen_at": now_iso,
            "lowest_price_since_breach": lowest,
            "last_price": float(current_price),
            "last_pnl_pct": float(pnl_pct),
            "updated_at": now_iso,
        }
        if not save_us_position_risk_state(
            key_symbol, trade_date, state, require_durable=require_durable,
        ) and require_durable:
            logger.error(
                "[US_RISK_STATE][DURABLE_STATE_NOT_SAVED] symbol=%s trade_date=%s "
                "action=NO_SOFT_STOP_CONFIRMATION", key_symbol, trade_date,
            )
            raise RuntimeError("US_SOFT_STOP_DURABLE_STATE_WRITE_FAILED")
        logger.info(
            "[US_RISK_STATE][SOFT_STOP] symbol=%s trade_date=%s count=%d pnl_pct=%.4f price=%.4f action=increment",
            key_symbol, trade_date, state["soft_stop_breach_count"], pnl_pct, current_price,
        )
        return _normalize_risk_state(key_symbol, trade_date, state)

    state = {
        **previous,
        "state":previous_state,
        "soft_stop_breach_count": 0,
        "first_soft_stop_seen_at": None,
        "last_soft_stop_seen_at": None,
        "lowest_price_since_breach": None,
        "last_price": float(current_price),
        "last_pnl_pct": float(pnl_pct),
        "updated_at": now_iso,
    }
    if not save_us_position_risk_state(
        key_symbol, trade_date, state, require_durable=require_durable,
    ) and require_durable:
        logger.error(
            "[US_RISK_STATE][DURABLE_STATE_NOT_SAVED] symbol=%s trade_date=%s "
            "action=NO_SOFT_STOP_CONFIRMATION", key_symbol, trade_date,
        )
        raise RuntimeError("US_SOFT_STOP_DURABLE_STATE_WRITE_FAILED")
    logger.info(
        "[US_RISK_STATE][SOFT_STOP_RESET] symbol=%s trade_date=%s pnl_pct=%.4f price=%.4f action=reset",
        key_symbol, trade_date, pnl_pct, current_price,
    )
    return _normalize_risk_state(key_symbol, trade_date, state)


# ---------------------------------------------------------------------------
# Fills — schema: trade_date, symbol, exchange, side, qty, price_usd,
#                 order_no, client_order_key, filled_at, meta
# ---------------------------------------------------------------------------

def _import_broker_actual_order(fill: dict, *, trade_date: str) -> dict:
    """Create an auditable local order for a valid broker fill with no ACK.

    A broker fill is authoritative.  This deliberately returns an empty dict
    for malformed evidence, so persistence errors remain distinguishable from
    an imported-order recovery.
    """
    meta = _parse_json_meta(fill.get("meta"))
    order_no_raw = str(fill.get("order_no_raw") or fill.get("order_no") or "").strip()
    symbol, side = str(fill.get("symbol") or "").strip().upper(), str(fill.get("side") or "").strip().upper()
    qty = int(meta.get("cumulative_filled_qty") or fill.get("cumulative_filled_qty") or fill.get("qty") or 0)
    if not (trade_date and order_no_raw and symbol and side in {"BUY", "SELL"} and qty > 0):
        return {}
    key = f"KIS_IMPORTED_{trade_date}_{normalize_us_order_no(order_no_raw)}_{symbol}_{side}"
    saved = save_order_ack({
        "client_order_key": key, "symbol": symbol, "exchange": fill.get("exchange") or "NASDAQ",
        "side": side, "qty_requested": int(meta.get("requested_qty") or fill.get("requested_qty") or qty),
        "qty_filled": 0, "avg_price_usd": fill.get("price_usd") or fill.get("price"),
        "order_no": order_no_raw, "status": "BROKER_FILLED_IMPORTED", "dry_run": False,
        "meta": {**meta, "order_origin": "broker_actual_without_local_order",
                 "import_reason": "local_order_not_found_after_normalization",
                 "source": "kis_actual_fill_import", "order_no_raw": order_no_raw,
                 "order_no_norm": normalize_us_order_no(order_no_raw)},
    }, trade_date=trade_date)
    if not saved:
        return {}
    logger.warning("[US_FILLS][IMPORTED_ORDER] trade_date=%s order_no=%s symbol=%s side=%s", trade_date, order_no_raw, symbol, side)
    return load_us_order_for_fill(order_no=order_no_raw, client_order_key=key, symbol=symbol, trade_date=trade_date)


def _recovery_timestamp(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    return parsed if parsed.tzinfo is not None else None


def _broker_fill_recovery_candidates(fill: dict, *, trade_date: str) -> tuple[str, list[dict]]:
    """Find exact or strongly evidenced local submit attempts for a broker fill."""
    symbol = str(fill.get("symbol") or "").strip().upper()
    side = str(fill.get("side") or "").strip().upper()
    fill_meta = _parse_json_meta(fill.get("meta"))
    raw_fill = fill.get("raw") if isinstance(fill.get("raw"), dict) else {}

    def explicit_int(names: tuple[str, ...], sources: tuple[dict, ...]) -> int | None:
        for source in sources:
            for name in names:
                value = source.get(name)
                if value in (None, ""):
                    continue
                try:
                    number = float(value)
                except (TypeError, ValueError, OverflowError):
                    return None
                return int(number) if math.isfinite(number) and number >= 0 and number.is_integer() else None
        return None

    fill_sources = (fill, raw_fill, fill_meta)
    requested_qty = explicit_int(
        ("requested_qty", "qty_requested", "ord_qty", "ft_ord_qty"), fill_sources,
    )
    cumulative_qty = explicit_int(
        ("cumulative_filled_qty", "filled_qty", "qty_filled", "ft_ccld_qty", "ccld_qty", "tot_ccld_qty", "qty"),
        fill_sources,
    )
    broker_open_qty = explicit_int(
        ("broker_open_qty", "remaining_qty", "nccs_qty", "rmn_qty", "ord_remn_qty"),
        fill_sources,
    )
    if requested_qty is None:
        return "INVALID_BROKER_QUANTITY", []
    broker_status = str(fill.get("status") or raw_fill.get("status") or "").upper()
    terminal_cancel = broker_status in {
        "CANCELED", "CANCELLED", "CANCEL_COMPLETE", "CANCELLED_COMPLETE",
        "취소", "취소완료",
    }
    if (
        not symbol or side not in {"BUY", "SELL"} or requested_qty <= 0
        or cumulative_qty is None or cumulative_qty <= 0 or cumulative_qty > requested_qty
        or broker_open_qty is None
        or (terminal_cancel and broker_open_qty != 0)
        or (not terminal_cancel and cumulative_qty + broker_open_qty != requested_qty)
    ):
        return "BROKER_IDENTITY_INCOMPLETE", []
    source_name = str(
        fill.get("order_timestamp_source")
        or fill_meta.get("order_timestamp_source")
        or ""
    )
    source_timezone = str(
        fill.get("order_timestamp_source_timezone")
        or fill_meta.get("source_timezone")
        or fill_meta.get("order_timestamp_source_timezone")
        or ""
    )
    broker_timestamp = _recovery_timestamp(
        fill.get("order_timestamp_utc")
        or fill_meta.get("order_timestamp_utc")
        or fill.get("order_timestamp")
        or fill_meta.get("order_timestamp")
    )
    source_timestamp_raw = (
        fill.get("order_timestamp")
        or fill_meta.get("order_timestamp")
    )
    if not source_timestamp_raw:
        source_date = fill.get("source_timestamp_date") or fill_meta.get("source_timestamp_date")
        source_time = fill.get("source_timestamp_time") or fill_meta.get("source_timestamp_time")
        date_digits = "".join(char for char in str(source_date or "") if char.isdigit())
        time_digits = "".join(char for char in str(source_time or "") if char.isdigit())
        if len(date_digits) == 8 and len(time_digits) >= 6:
            source_timestamp_raw = (
                f"{date_digits[:4]}-{date_digits[4:6]}-{date_digits[6:8]}"
                f"T{time_digits[:2]}:{time_digits[2:4]}:{time_digits[4:6]}"
            )
    source_timestamp = None
    if source_timestamp_raw:
        try:
            source_timestamp = datetime.fromisoformat(
                str(source_timestamp_raw).replace("Z", "+00:00")
            )
            if source_timestamp.tzinfo is None and source_timezone == "Asia/Seoul":
                from zoneinfo import ZoneInfo
                source_timestamp = source_timestamp.replace(tzinfo=ZoneInfo("Asia/Seoul"))
        except (TypeError, ValueError):
            source_timestamp = None
    source_timezone_matches = False
    if source_timestamp is not None and source_timestamp.tzinfo is not None:
        from zoneinfo import ZoneInfo
        source_timezone_matches = (
            source_timestamp.utcoffset()
            == source_timestamp.astimezone(ZoneInfo("Asia/Seoul")).utcoffset()
        )
    timestamps_agree = bool(
        source_timestamp is not None
        and source_timestamp.tzinfo is not None
        and source_timezone_matches
        and broker_timestamp is not None
        and abs(
            (
                source_timestamp.astimezone(timezone.utc)
                - broker_timestamp.astimezone(timezone.utc)
            ).total_seconds()
        ) < 1
    )
    broker_time_is_provenanced = bool(
        source_name == "KIS_INQUIRE_CCNL_ORD_DT_ORD_TMD"
        and source_timezone == "Asia/Seoul"
        and broker_timestamp is not None
        and timestamps_agree
    )
    if broker_time_is_provenanced:
        from zoneinfo import ZoneInfo
        broker_time_is_provenanced = (
            broker_timestamp.astimezone(ZoneInfo("America/New_York")).date().isoformat()
            == trade_date
        )

    engine = _get_engine_or_none()
    if engine is None:
        order_rows = [
            dict(row) for row in _MEM_ORDERS
            if str(row.get("trade_date") or trade_date) == trade_date
            and str(row.get("symbol") or "").upper() == symbol
            and str(row.get("side") or "").upper() == side
            and str(row.get("status") or "").upper()
            in {"PENDING", "SENT", "ACK", "OPEN", "PARTIALLY_FILLED", "CANCELLED"}
        ]
        intent_rows = [
            dict(row) for row in _MEM_INTENTS
            if str(row.get("trade_date") or trade_date) == trade_date
            and str(row.get("symbol") or "").upper() == symbol
            and str(row.get("side") or "").upper() == side
            and str(row.get("status") or "").upper() in {"PENDING", "SENT"}
        ]
    else:
        try:
            with engine.connect() as conn:
                epoch_id = _active_us_epoch(conn)
                order_sql = """
                    SELECT * FROM us_orders
                    WHERE trade_date=:td AND symbol=:symbol AND side=:side
                      AND status IN ('PENDING','SENT','ACK','OPEN','PARTIALLY_FILLED','CANCELLED')
                """
                intent_sql = """
                    SELECT * FROM us_order_intents
                    WHERE trade_date=:td AND symbol=:symbol AND side=:side
                      AND status IN ('PENDING','SENT')
                """
                params = {"td": trade_date, "symbol": symbol, "side": side}
                if epoch_id:
                    order_sql += " AND trading_epoch_id=:epoch_id"
                    intent_sql += " AND trading_epoch_id=:epoch_id"
                    params["epoch_id"] = epoch_id
                order_rows = [dict(row) for row in conn.execute(text(order_sql), params).mappings()]
                intent_rows = [dict(row) for row in conn.execute(text(intent_sql), params).mappings()]
        except Exception:
            logger.exception("[US_FILLS][RECOVERY][LOCAL_LEDGER_UNAVAILABLE]")
            return "LOCAL_LEDGER_UNAVAILABLE", []

    from trader.us.execution.order_journal import load_order_events
    try:
        events = load_order_events(trade_date)
    except Exception:
        logger.exception("[US_FILLS][RECOVERY][JOURNAL_UNAVAILABLE]")
        return "JOURNAL_UNAVAILABLE", []
    if events is None:
        return "JOURNAL_UNAVAILABLE", []

    order_by_key = {
        str(row.get("client_order_key") or ""): row
        for row in order_rows if str(row.get("client_order_key") or "")
    }
    intent_by_key = {
        str(row.get("client_order_key") or ""): row
        for row in intent_rows if str(row.get("client_order_key") or "")
    }
    candidates: list[dict] = []
    broker_order_no = normalize_us_order_no(fill.get("order_no") or fill.get("order_no_raw"))
    broker_client_key = str(fill.get("client_order_key") or "").strip()
    expected_owner = str(fill.get("strategy_owner") or fill_meta.get("strategy_owner") or "").upper()
    expected_lifecycle = str(
        fill.get("position_lifecycle_id") or fill_meta.get("position_lifecycle_id") or ""
    )
    window_sec = max(0.0, float(os.getenv("US_AMBIGUOUS_MATCH_WINDOW_SEC", "120")))
    price_tolerance = max(
        0.0, float(os.getenv("US_AMBIGUOUS_MATCH_PRICE_TOLERANCE", "0.02")),
    )

    def price_value(sources: tuple[dict, ...], names: tuple[str, ...]) -> float | None:
        for source in sources:
            for name in names:
                value = source.get(name)
                if value in (None, ""):
                    continue
                try:
                    price = float(value)
                except (TypeError, ValueError):
                    return None
                return price if math.isfinite(price) and price > 0 else None
        return None

    broker_price = price_value(
        fill_sources,
        ("limit_price", "limit_price_usd", "order_price", "order_price_usd"),
    )
    from trader.us.symbols import normalize_us_exchange

    def normalized_exchange(value: Any) -> str:
        raw_exchange = str(value or "").strip()
        if not raw_exchange:
            return ""
        try:
            return normalize_us_exchange(raw_exchange)
        except Exception:
            return raw_exchange.upper()

    potential_candidates: list[dict] = []
    exact_candidates: list[dict] = []
    qualified_candidates: list[dict] = []
    from trader.us.execution.order_journal import proven_unsent_attempts
    unsent_attempts = proven_unsent_attempts(events)
    for key in sorted(set(order_by_key) | set(intent_by_key)):
        local_order = order_by_key.get(key) or {}
        local_intent = intent_by_key.get(key) or {}
        local_meta = {
            **_parse_json_meta(local_intent.get("meta")),
            **_parse_json_meta(local_order.get("meta")),
        }
        key_events = [
            event for event in events
            if str(event.get("client_order_key") or "") == key
            and str(event.get("event_type") or "") == "BROKER_SUBMIT_STARTED"
            and (key, str(event.get("submit_attempt_id") or "")) not in unsent_attempts
        ]
        if not key_events:
            continue
        matching_order_events = [
            event for event in events
            if str(event.get("client_order_key") or "") == key
            and str(event.get("event_type") or "") in {
                "BROKER_ACK_RECEIVED", "BROKER_ACK_RECOVERED",
                "ORDER_OPEN", "ORDER_PARTIALLY_FILLED", "ORDER_FILLED",
            }
            and broker_order_no
            and normalize_us_order_no(
                event.get("broker_order_no") or event.get("raw_broker_order_no")
            ) == broker_order_no
        ]
        if broker_client_key and broker_client_key == key:
            matching_order_events.extend(key_events[:1])
        event = key_events[0]
        event_meta = _parse_json_meta(event.get("meta"))
        attempts = {
            str(item.get("submit_attempt_id") or "")
            for item in key_events if item.get("submit_attempt_id")
        }
        action_keys = {
            str(_parse_json_meta(item.get("meta")).get("execution_action_key") or "")
            for item in key_events
        }
        attempt_id = str(event.get("submit_attempt_id") or "")
        action_key = str(event_meta.get("execution_action_key") or "")
        owner_values = {
            str(value).upper()
            for value in (
                local_order.get("strategy_owner"), local_intent.get("strategy_owner"),
                local_meta.get("strategy_owner"), event.get("strategy_owner"),
                event_meta.get("strategy_owner"),
            )
            if value
        }
        lifecycle_values = {
            str(value)
            for value in (
                local_order.get("position_lifecycle_id"),
                local_intent.get("position_lifecycle_id"),
                local_meta.get("position_lifecycle_id"),
                event.get("position_lifecycle_id"), event_meta.get("position_lifecycle_id"),
            )
            if value
        }
        owner = next(iter(owner_values)) if len(owner_values) == 1 else ""
        lifecycle = next(iter(lifecycle_values)) if len(lifecycle_values) == 1 else ""
        base_candidate = {
            "client_order_key": key,
            "order": local_order,
            "intent": local_intent,
            "meta": {**local_meta, **event_meta},
            "event": event,
            "exact_broker_order": bool(matching_order_events),
            "strategy_owner": owner,
            "position_lifecycle_id": lifecycle,
            "submit_attempt_id": attempt_id,
        }
        potential_candidates.append(base_candidate)
        if (
            len(key_events) != 1 or len(attempts) != 1 or len(action_keys) != 1
            or not attempt_id or not action_key or not owner or not lifecycle
            or str(event.get("symbol") or "").upper() != symbol
            or str(event.get("side") or "").upper() != side
            or int(event.get("requested_qty") or event.get("qty") or 0) != requested_qty
        ):
            continue

        if expected_owner and owner != expected_owner:
            continue
        if expected_lifecycle and lifecycle != expected_lifecycle:
            continue
        if base_candidate["exact_broker_order"] or broker_client_key == key:
            exact_candidates.append(base_candidate)
            continue

        if not broker_time_is_provenanced:
            continue
        local_exchange = normalized_exchange(
            local_order.get("exchange") or local_intent.get("exchange") or event.get("exchange")
        )
        broker_exchange = normalized_exchange(
            fill.get("exchange") or raw_fill.get("exchange") or fill_meta.get("exchange")
        )
        if local_exchange and broker_exchange and local_exchange != broker_exchange:
            continue
        local_requested_qty = int(
            local_order.get("qty_requested") or local_intent.get("qty")
            or event.get("requested_qty") or event.get("qty") or 0
        )
        local_filled_qty = int(local_order.get("qty_filled") or 0)
        if (
            local_requested_qty != requested_qty
            or local_filled_qty < 0
            or local_filled_qty > cumulative_qty
        ):
            continue
        submit_time = _recovery_timestamp(
            event.get("submitted_at_utc") or event_meta.get("submitted_at_utc")
        )
        if submit_time is None:
            continue
        if abs((broker_timestamp - submit_time).total_seconds()) > window_sec:
            continue
        local_price = price_value(
            (local_order, local_intent, local_meta, event, event_meta),
            ("limit_price_usd", "limit_price", "order_price_usd", "order_price"),
        )
        if (
            local_price is not None and broker_price is not None
            and abs(local_price - broker_price) > price_tolerance
        ):
            continue
        qualified_candidates.append(base_candidate)

    if len(exact_candidates) == 1:
        return "MATCHED", exact_candidates
    if len(exact_candidates) > 1:
        return "AMBIGUOUS", exact_candidates
    if len(qualified_candidates) == 1:
        return "MATCHED", qualified_candidates
    if len(qualified_candidates) > 1 or len(potential_candidates) > 1:
        return "AMBIGUOUS", qualified_candidates or potential_candidates
    if potential_candidates:
        return "UNATTRIBUTED", potential_candidates
    return "NO_CANDIDATE", []


def _rebind_broker_fill_to_local_order(fill: dict, *, trade_date: str) -> tuple[str, dict]:
    status, candidates = _broker_fill_recovery_candidates(fill, trade_date=trade_date)
    if status != "MATCHED":
        return status, {}
    candidate = candidates[0]
    local_order, local_intent = candidate["order"], candidate["intent"]
    meta = {
        **candidate["meta"],
        "strategy_owner": candidate["strategy_owner"],
        "position_lifecycle_id": candidate["position_lifecycle_id"],
        "submit_attempt_id": candidate["submit_attempt_id"],
        "execution_action_key": candidate["meta"]["execution_action_key"],
        "broker_recovery_status": "REBOUND",
        "broker_recovery_evidence": (
            "EXACT_BROKER_ORDER_JOURNAL"
            if candidate["exact_broker_order"] else "UNIQUE_SUBMIT_ATTEMPT_AND_LOCAL_INTENT"
        ),
    }
    order_no = str(fill.get("order_no_raw") or fill.get("order_no") or "").strip()
    key = candidate["client_order_key"]
    payload = {
        **local_intent,
        **local_order,
        "client_order_key": key,
        "symbol": str(fill.get("symbol") or "").upper(),
        "exchange": fill.get("exchange") or local_order.get("exchange") or local_intent.get("exchange") or "NASDAQ",
        "side": str(fill.get("side") or "").upper(),
        "qty_requested": int(local_order.get("qty_requested") or local_intent.get("qty") or 0),
        "qty_filled": int(local_order.get("qty_filled") or 0),
        "order_no": order_no,
        "status": "ACK",
        "dry_run": False,
        "meta": meta,
    }
    if not save_order_ack(payload, trade_date=trade_date):
        return "REBOUND_PERSIST_FAILED", {}
    fill_meta = {**meta, **_parse_json_meta(fill.get("meta"))}
    fill_meta.update({
        "strategy_owner": candidate["strategy_owner"],
        "position_lifecycle_id": candidate["position_lifecycle_id"],
        "submit_attempt_id": candidate["submit_attempt_id"],
        "execution_action_key": candidate["meta"]["execution_action_key"],
        "broker_recovery_status": "REBOUND",
        "broker_recovery_evidence": meta["broker_recovery_evidence"],
    })
    fill["client_order_key"] = key
    fill["meta"] = fill_meta
    from trader.us.execution.order_journal import append_order_event
    append_order_event(
        "BROKER_ACK_RECOVERED",
        {**payload, "qty": payload["qty_requested"], "meta": meta},
        broker_order_no=order_no,
        broker_status="ACK",
    )
    order = load_us_order_for_fill(
        order_no=order_no, client_order_key=key, symbol=payload["symbol"], trade_date=trade_date,
    )
    return ("MATCHED", order) if order else ("REBOUND_PERSIST_FAILED", {})


def _mark_unattributed_broker_fill(fill: dict, *, trade_date: str, reason: str, candidate_count: int) -> None:
    meta = _parse_json_meta(fill.get("meta"))
    for field in (
        "strategy_owner", "strategy_name", "strategy_version", "sleeve_id",
        "position_lifecycle_id", "position_cycle_id", "semantic_action",
        "reason", "profit_capture_stage", "trend_stage", "avg_cost",
        "cost_basis_price_usd", "entry_price", "frozen_buy_contract",
    ):
        meta.pop(field, None)
    meta.update({
        "attribution_status": "UNATTRIBUTED",
        "attribution_reason": reason,
        "candidate_count": int(candidate_count),
        "trade_date": trade_date,
        "fill_evidence_type": str(fill.get("fill_evidence_type") or meta.get("fill_evidence_type") or ""),
    })
    order_no = normalize_us_order_no(fill.get("order_no") or fill.get("order_no_raw")) or "UNKNOWN"
    symbol = str(fill.get("symbol") or "").upper() or "UNKNOWN"
    side = str(fill.get("side") or "").upper() or "UNKNOWN"
    fill["client_order_key"] = f"KIS_UNATTRIBUTED_{trade_date}_{order_no}_{symbol}_{side}"
    fill["meta"] = meta
    fill["save_status"] = "UNATTRIBUTED_BROKER_FILL"


def _native_fill_attribution_reuse_safe(fill, order, incoming_meta, *, original_client_key,
                                        trade_date, account, aliases_unique):
    """Exact first attribution may feed the later native write preparation.

    This is not settlement authorization: mark_order_filled_by_reconcile
    still locks and freshly checks the original order, scope, active epoch,
    quantity/accounting, claim, TP and outbox. No read is shared across
    receipts, aliases, ticks or transactions.
    """
    if (not aliases_unique or not account or not isinstance(order, dict)
            or not isinstance(incoming_meta, dict)):
        return False
    order_meta = _parse_json_meta(order.get("meta"))
    if (fill.get("fill_evidence_type") != "KIS_ORDER_CUMULATIVE_ACTUAL"
            or incoming_meta.get("fill_evidence_type") != "KIS_ORDER_CUMULATIVE_ACTUAL"
            or incoming_meta.get("source_endpoint") != "KIS_INQUIRE_CCNL"
            or incoming_meta.get("is_synthetic") is not False
            or not isinstance(fill.get("raw"), dict)
            or str(fill.get("side") or "").upper() != "SELL"
            or order.get("side") != "SELL"
            or order.get("status") not in {"ACK", "OPEN", "PARTIALLY_FILLED", "FILLED"}
            or order_meta.get("strategy_owner") != "US_STANDARD"
            or str(order.get("trade_date")) != trade_date
            or str(order.get("symbol") or "").upper() != str(fill.get("symbol") or "").upper()):
        return False
    on = str(fill.get("order_no") or "")
    key = str(order.get("client_order_key") or "")
    if (not on or not normalize_us_order_no(on) or not key
            or str(order.get("order_no") or "") != on
            or fill.get("client_order_key") != key
            or original_client_key not in ("", key)
            or any(v not in (None, "", on) for v in (fill.get("order_no_raw"), incoming_meta.get("order_no_raw")))):
        return False
    # Typed original account/portfolio/cycle/epoch plus retained lifecycle
    # metadata must agree exactly. Never use inferred current holdings or a
    # normalized-only alias to suppress the second original-order lookup.
    typed = {k: str(order.get(k) or "") for k in (
        "account_id", "trading_epoch_id", "portfolio_epoch_id", "position_cycle_id",
    )}
    if (typed["account_id"] != account or not all(typed.values())
            or any(str(order_meta.get(m) or "") != typed[k] for m,k in (
                ("broker_account_hash","account_id"), ("trading_epoch_id","trading_epoch_id"),
                ("portfolio_epoch_id","portfolio_epoch_id"), ("position_cycle_id","position_cycle_id"),
                ("position_lifecycle_id","position_cycle_id"),
            ))
            or not order_meta.get("execution_action_key")
            or not order_meta.get("submit_attempt_id")
            or str(order_meta.get("profit_capture_stage") or "").lower() not in {"tp1","tp2","tp3"}):
        return False
    try:
        def quantity(value):
            if type(value) is bool:
                raise ValueError("boolean quantity")
            d=Decimal(str(value))
            if not d.is_finite() or d != d.to_integral_value():
                raise ValueError("invalid quantity")
            return int(d)
        requested=quantity(fill.get("requested_qty"))
        observed=quantity(fill.get("cumulative_filled_qty"))
        if (not 0<observed<=requested
                or requested!=quantity(incoming_meta.get("requested_qty"))
                or requested!=quantity(order.get("qty_requested"))
                or observed!=quantity(incoming_meta.get("cumulative_filled_qty"))
                or observed!=quantity(fill.get("qty"))):
            return False
        if any(v is not None and quantity(v)!=requested-observed for v in
               (fill.get("remaining_qty"),incoming_meta.get("remaining_qty"))):
            return False
    except (InvalidOperation, TypeError, ValueError):
        return False
    return True


def save_fills(fills: list[dict], trade_date: str | None = None) -> int:
    """us_fills 저장."""
    global _LAST_SAVE_FILLS_ERROR
    _LAST_SAVE_FILLS_ERROR = None
    td = trade_date or _today()
    if not fills:
        return 0
    from trader.us.execution.order_identity import valid_identity

    # One scoped read replaces the two per-fill attribution lookups on the
    # common exact-order path. Never cache ambiguous/repeated identities or
    # interpret a DB failure as an absent order; fall back to the old strict
    # resolver (including normalized-order recovery) in those cases.
    _batched_orders: dict[tuple[str, str, str], dict] = {}
    _identity_counts: dict[tuple[str, str, str], int] = {}
    _native_alias_counts: dict[tuple[str, str, str], int] = {}
    _exact_attributions: dict[int, dict] = {}
    _reuse_account = None
    if (os.getenv("WSL_RUN_MARKET","").upper()=="US"
            and os.getenv("KIS_ENV")=="practice"
            and os.getenv("US_RECONCILE_NATIVE_ATTRIBUTION_REUSE","1")=="1"):
        try:
            from trader.account_state import get_account_key, resolve_env_name
            if resolve_env_name() == "practice":
                _raw_account = get_account_key(env="practice")
                if _raw_account:
                    _reuse_account = hashlib.sha256(_raw_account.encode()).hexdigest()
        except Exception:
            _reuse_account = None
    def _native_alias(fill):
        return (str(fill.get("symbol") or "").upper(),
                str(fill.get("side") or "").upper(),
                normalize_us_order_no(fill.get("order_no")))
    for _fill in fills:
        alias = _native_alias(_fill)
        _native_alias_counts[alias] = _native_alias_counts.get(alias, 0) + 1
        _id = (
            str(_fill.get("symbol") or "").upper(),
            str(_fill.get("side") or "").upper(),
            str(_fill.get("client_order_key") or
                normalize_us_order_no(_fill.get("order_no")) or ""),
        )
        _identity_counts[_id] = _identity_counts.get(_id, 0) + 1
    if len(fills) > 1:
        try:
            _batch_engine = _get_engine_or_none()
            if _batch_engine is not None:
                _symbols = sorted({str(f.get("symbol") or "").upper() for f in fills if f.get("symbol")})
                with _batch_engine.begin() as _conn:
                    _epoch = _active_us_epoch(_conn)
                    # Missing typed columns on an older schema force the
                    # existing batch fallback. Do not serialize each whole
                    # order just to recover the four migrated scope columns.
                    _scope_cols = (",account_id,trading_epoch_id,portfolio_epoch_id,position_cycle_id"
                                   if _reuse_account and _epoch else "")
                    _sql = """
                        SELECT trade_date, client_order_key, symbol, exchange, side,
                               qty_requested, qty_filled, avg_price_usd, order_no, status, meta
                    """ + _scope_cols + """
                        FROM us_orders WHERE trade_date=:td AND symbol=ANY(:symbols)
                    """
                    _params = {"td": td, "symbols": _symbols}
                    if _epoch:
                        _sql += " AND trading_epoch_id=:epoch"
                        _params["epoch"] = _epoch
                    _rows = [dict(row) for row in _conn.execute(text(_sql), _params).mappings().all()]
                for _fill in fills:
                    _key = (
                        str(_fill.get("symbol") or "").upper(),
                        str(_fill.get("side") or "").upper(),
                        str(_fill.get("client_order_key") or
                            normalize_us_order_no(_fill.get("order_no")) or ""),
                    )
                    if _identity_counts.get(_key) != 1 or not _key[2]:
                        continue
                    _cok = str(_fill.get("client_order_key") or "")
                    _on = normalize_us_order_no(_fill.get("order_no"))
                    _matches = [
                        row for row in _rows
                        if str(row.get("symbol") or "").upper() == _key[0]
                        and str(row.get("side") or "").upper() == _key[1]
                        and ((_cok and str(row.get("client_order_key") or "") == _cok)
                             or (_on and normalize_us_order_no(row.get("order_no")) == _on))
                    ]
                    if len(_matches) == 1:
                        _batched_orders[_key] = _matches[0]
        except Exception as exc:
            _batched_orders = {}
            logger.warning("[US_FILLS][BATCH_ORDER_LOOKUP][FALLBACK] err=%s", exc)

    def _order_for_record(fill: dict, *, initial: bool = False) -> dict:
        _key = (
            str(fill.get("symbol") or "").upper(),
            str(fill.get("side") or "").upper(),
            str(fill.get("client_order_key") or
                normalize_us_order_no(fill.get("order_no")) or ""),
        )
        if _key in _batched_orders:
            return dict(_batched_orders[_key])
        args = dict(order_no=fill.get("order_no"), client_order_key=fill.get("client_order_key"),
                    symbol=str(fill.get("symbol") or ""), trade_date=td)
        if (initial and _reuse_account
                and fill.get("fill_evidence_type")=="KIS_ORDER_CUMULATIVE_ACTUAL"
                and str(fill.get("side") or "").upper()=="SELL"
                and isinstance(fill.get("raw"),dict)
                and _parse_json_meta(fill.get("meta")).get("source_endpoint")=="KIS_INQUIRE_CCNL"):
            # Same exact/normalized identity query as the original loader,
            # only with typed scope projected. No extra proof round trip.
            return load_us_order_for_fill(**args, _include_original_scope=True)
        return load_us_order_for_fill(**args)

    for f in fills:
        fill_meta = _parse_json_meta(f.get("meta"))
        evidence = str(fill_meta.get("fill_evidence_type") or f.get("fill_evidence_type") or "")
        is_actual_cumulative = _is_kis_order_cumulative_evidence(evidence)
        if fill_meta.get("attribution_status") == "UNATTRIBUTED":
            f["meta"] = fill_meta
            continue
        original_client_key = str(f.get("client_order_key") or "")
        order = _order_for_record(f, initial=True)
        first_direct_order = bool(order)
        if order and (
            str(order.get("symbol") or "").upper() != str(f.get("symbol") or "").upper()
            or str(order.get("side") or "").upper() != str(f.get("side") or "").upper()
            or (
                fill_meta.get("strategy_owner")
                and str(_parse_json_meta(order.get("meta")).get("strategy_owner") or "").upper()
                != str(fill_meta.get("strategy_owner")).upper()
            )
        ):
            _mark_unattributed_broker_fill(f, trade_date=td, reason="EXACT_ORDER_IDENTITY_CONFLICT", candidate_count=1)
            continue
        if not order and is_actual_cumulative:
            recovery_status, order = _rebind_broker_fill_to_local_order(f, trade_date=td)
            if recovery_status == "NO_CANDIDATE":
                if os.getenv("WSL_RUN_MARKET", "").upper() == "US":
                    _mark_unattributed_broker_fill(
                        f, trade_date=td,
                        reason="BROKER_ORIGINAL_PORTFOLIO_CYCLE_UNVERIFIED",
                        candidate_count=0,
                    )
                    continue
                if _get_engine_or_none() is not None:
                    order = _import_broker_actual_order(f, trade_date=td)
                    if not order:
                        f["save_status"] = "BROKER_FILL_IMPORT_PERSIST_FAILED"
                        continue
                else:
                    order_no = str(f.get("order_no") or "").strip()
                    f["client_order_key"] = f"KIS_{td}_{order_no}_{str(f.get('symbol') or '').upper()}_{str(f.get('side') or '').upper()}"
                    f_meta = _parse_json_meta(f.get("meta"))
                    f_meta.update({
                        "order_origin": "broker_actual_without_local_order",
                        "import_reason": "no_local_candidate_in_memory_test_store",
                    })
                    f["meta"] = f_meta
                    continue
            elif recovery_status != "MATCHED":
                _mark_unattributed_broker_fill(
                    f, trade_date=td, reason=recovery_status, candidate_count=len(
                        _broker_fill_recovery_candidates(f, trade_date=td)[1]
                    ),
                )
                continue
        if valid_identity(order.get("client_order_key")):
            f["client_order_key"] = order.get("client_order_key")
        order_meta = _parse_json_meta(order.get("meta"))
        if (
            os.getenv("WSL_RUN_MARKET", "").upper() == "US"
            and str(order_meta.get("strategy_owner") or "").upper() == "US_STANDARD"
            and not all(str(order_meta.get(k) or "") for k in (
                "broker_account_hash","trading_epoch_id",
                "portfolio_epoch_id","position_cycle_id","position_lifecycle_id",
            ))
        ):
            _mark_unattributed_broker_fill(
                f,trade_date=td,reason="FILL_ORIGINAL_SCOPE_UNVERIFIED",
                candidate_count=1,
            )
            continue
        supplied_fill_meta = _parse_json_meta(f.get("meta"))
        if order_meta.get("portfolio_epoch_id"):
            # A KIS broker row cannot carry the original local portfolio/cycle;
            # a caller's conflicting metadata cannot impersonate one either.
            identity_fields = (
                "broker_account_hash","trading_epoch_id","portfolio_epoch_id",
                "position_cycle_id","position_lifecycle_id",
            )
            if any(
                str(supplied_fill_meta.get(k)) != str(order_meta[k])
                for k in identity_fields
                if supplied_fill_meta.get(k) not in (None,"")
                and order_meta.get(k) not in (None,"")
            ):
                _mark_unattributed_broker_fill(
                    f,trade_date=td,reason="FILL_ORIGINAL_SCOPE_CONFLICT",
                    candidate_count=1,
                )
                continue
        fill_meta = {**order_meta, **supplied_fill_meta}
        if order_meta.get("portfolio_epoch_id"):
            for k in ("broker_account_hash","trading_epoch_id",
                      "portfolio_epoch_id","position_cycle_id","position_lifecycle_id"):
                fill_meta[k] = order_meta.get(k)
        if is_actual_cumulative:
            fill_meta.setdefault("is_synthetic", False)
        f["meta"] = fill_meta
        fill_meta = f.get("meta") if isinstance(f.get("meta"), dict) else {}
        evidence = str(fill_meta.get("fill_evidence_type") or f.get("fill_evidence_type") or "")
        if _is_actual_evidence(evidence) and not valid_identity(f.get("client_order_key")):
            _mark_unattributed_broker_fill(f, trade_date=td, reason="LOCAL_ORDER_IDENTITY_UNAVAILABLE", candidate_count=0)
        elif first_direct_order and _native_fill_attribution_reuse_safe(
                f, order, supplied_fill_meta, original_client_key=original_client_key,
                trade_date=td, account=_reuse_account,
                aliases_unique=(_native_alias_counts.get(_native_alias(f))==1)):
            # Exact original attribution only. The later transaction still
            # establishes current locked identity and all economic evidence.
            _exact_attributions[id(f)] = dict(order)
    invalid = [
        f for f in fills
        if str((f.get("meta") or {}).get("fill_evidence_type") or f.get("fill_evidence_type") or "") in {"KIS_ACTUAL", "KIS_EXECUTION_ACTUAL", "KIS_ORDER_DETAIL_ACTUAL", "KIS_ORDER_CUMULATIVE_ACTUAL"}
        and not valid_identity(f.get("client_order_key"))
    ]
    if invalid:
        logger.critical("[US_INTEGRITY][INVALID_ORDER_IDENTITY] store=us_fills count=%d", len(invalid))
        return 0
    engine = _get_engine_or_none()
    atomic_count = 0
    if engine is not None:
        # KIS order-level cumulative snapshots are the accounting source of truth.
        # Persist them through mark_order_filled_by_reconcile() so validation,
        # actual upsert, synthetic supersession, us_orders.qty_filled, and final
        # invariant live in one PostgreSQL transaction.  Conflict/overflow/
        # regression must leave both us_orders and us_fills unchanged.
        remaining_fills: list[dict] = []
        original_fill_count = len(fills)
        for f in fills:
            fill_meta = f.get("meta") if isinstance(f.get("meta"), dict) else {}
            evidence = str(fill_meta.get("fill_evidence_type") or f.get("fill_evidence_type") or "")
            if not _is_kis_order_cumulative_evidence(evidence):
                remaining_fills.append(f)
                continue
            if fill_meta.get("attribution_status") == "UNATTRIBUTED":
                remaining_fills.append(f)
                continue
            try:
                order = _exact_attributions.get(id(f)) or _order_for_record(f)
                if not order:
                    f["save_status"] = "FILL_ORDER_NOT_FOUND"
                    logger.error("[US_FILLS][ATOMIC_ACTUAL][ORDER_NOT_FOUND] trade_date=%s order_no=%s symbol=%s side=%s", td, f.get("order_no"), f.get("symbol"), f.get("side"))
                    continue
                resolved_symbol = str(f.get("symbol") or order.get("symbol") or "").strip().upper()
                resolved_side = str(f.get("side") or order.get("side") or "").strip().upper()
                requested_qty = int(fill_meta.get("requested_qty") or f.get("requested_qty") or order.get("qty_requested") or f.get("qty") or 0)
                cumulative_qty = int(fill_meta.get("cumulative_filled_qty") or f.get("cumulative_filled_qty") or f.get("qty") or 0)
                avg_price = float(f.get("price_usd") or f.get("price") or fill_meta.get("avg_price_usd") or 0.0)
                merged_meta = {**_parse_json_meta(order.get("meta")), **fill_meta}
                merged_meta.setdefault("source", fill_meta.get("source") or "save_fills_kis_actual")
                merged_meta.setdefault("fill_evidence_type", evidence)
                merged_meta.setdefault("is_synthetic", False)
                mark_result = mark_order_filled_by_reconcile(
                    order_no=str(f.get("order_no") or order.get("order_no") or ""),
                    client_order_key=str(f.get("client_order_key") or order.get("client_order_key") or ""),
                    symbol=resolved_symbol,
                    side=resolved_side,
                    filled_qty=cumulative_qty,
                    requested_qty=requested_qty,
                    cumulative_filled_qty=cumulative_qty,
                    evidence_type=evidence,
                    avg_price_usd=avg_price,
                    source="save_fills_kis_actual",
                    trade_date=td,
                    meta=merged_meta,
                )
                status = str((mark_result or {}).get("status") or "RECONCILE_UPDATE_FAILED")
                f["save_status"] = status
                f["atomic_reconcile_result"] = mark_result
                if status == "OK":
                    atomic_count += 1
                else:
                    logger.error(
                        "[US_FILLS][ATOMIC_ACTUAL][FAILED] status=%s trade_date=%s order_no=%s symbol=%s result=%s",
                        status, td, f.get("order_no"), resolved_symbol, mark_result,
                    )
            except Exception as exc:
                f["save_status"] = "RECONCILE_UPDATE_FAILED"
                f["atomic_reconcile_error"] = str(exc)
                logger.error("[US_FILLS][ATOMIC_ACTUAL][ERROR] %s", exc)
        if len(remaining_fills) != len(fills):
            fills = remaining_fills
            if not fills:
                logger.info("[US_FILLS][SAVE][ATOMIC_ACTUAL_DONE] confirmed=%d input=%d", atomic_count, original_fill_count)
                return atomic_count
    else:
        remaining_fills = []
        original_fill_count = len(fills)
        for f in fills:
            fill_meta = f.get("meta") if isinstance(f.get("meta"), dict) else {}
            evidence = str(fill_meta.get("fill_evidence_type") or f.get("fill_evidence_type") or "")
            if (
                not _is_kis_order_cumulative_evidence(evidence)
                or fill_meta.get("attribution_status") == "UNATTRIBUTED"
                or f.get("_already_reconciled")
            ):
                remaining_fills.append(f)
                continue
            order = load_us_order_for_fill(
                order_no=f.get("order_no"), client_order_key=f.get("client_order_key"),
                symbol=str(f.get("symbol") or ""), trade_date=td,
            )
            if not order:
                remaining_fills.append(f)
                continue
            try:
                prior = _active_fill_cumulatives_for_order(
                    trade_date=td,
                    order_no=str(f.get("order_no") or order.get("order_no") or ""),
                    client_order_key=str(f.get("client_order_key") or order.get("client_order_key") or ""),
                    symbol=str(f.get("symbol") or "").upper(),
                    side=str(f.get("side") or "").upper(),
                )
                requested_qty = int(
                    fill_meta.get("requested_qty") or f.get("requested_qty")
                    or order.get("qty_requested") or f.get("qty") or 0
                )
                cumulative_qty = int(
                    fill_meta.get("cumulative_filled_qty")
                    or f.get("cumulative_filled_qty") or f.get("qty") or 0
                )
                result = mark_order_filled_by_reconcile(
                    order_no=str(f.get("order_no") or ""),
                    client_order_key=str(f.get("client_order_key") or ""),
                    symbol=str(f.get("symbol") or "").upper(),
                    side=str(f.get("side") or "").upper(),
                    filled_qty=cumulative_qty,
                    requested_qty=requested_qty,
                    cumulative_filled_qty=cumulative_qty,
                    evidence_type=evidence,
                    avg_price_usd=float(f.get("price_usd") or f.get("price") or 0),
                    source="save_fills_kis_actual",
                    trade_date=td,
                    meta=fill_meta,
                )
                f["save_status"] = str(result.get("status") or "RECONCILE_UPDATE_FAILED")
                f["atomic_reconcile_result"] = result
                if result.get("status") == "OK" and int(prior.get("actual") or 0) == 0:
                    atomic_count += 1
                else:
                    remaining_fills.append(f)
            except Exception as exc:
                f["save_status"] = "RECONCILE_UPDATE_FAILED"
                f["atomic_reconcile_error"] = str(exc)
                remaining_fills.append(f)
        if len(remaining_fills) != len(fills):
            fills = remaining_fills
            if not fills:
                logger.info("[US_FILLS][SAVE][ATOMIC_ACTUAL_DONE] confirmed=%d input=%d", atomic_count, original_fill_count)
                return atomic_count
    if engine is None:
        existing_keys = {_us_fill_idempotency_key(f, td) for f in _MEM_FILLS if f.get("trade_date") == td}
        skipped_duplicates = 0
        inserted = 0
        for f in fills:
            key = _us_fill_idempotency_key(f, td)
            if key in existing_keys:
                skipped_duplicates += 1
                for existing_fill in _MEM_FILLS:
                    if _us_fill_idempotency_key(existing_fill, td) == key:
                        incoming_meta = f.get("meta") if isinstance(f.get("meta"), dict) else {}
                        existing_meta = existing_fill.get("meta") if isinstance(existing_fill.get("meta"), dict) else {}
                        evidence = str(incoming_meta.get("fill_evidence_type") or f.get("fill_evidence_type") or "")
                        incoming_cum = int(incoming_meta.get("cumulative_filled_qty") or f.get("cumulative_filled_qty") or f.get("qty") or 0)
                        existing_cum = int(existing_meta.get("cumulative_filled_qty") or existing_fill.get("cumulative_filled_qty") or existing_fill.get("qty") or 0)
                        if _is_kis_order_cumulative_evidence(evidence) and incoming_cum < existing_cum:
                            existing_meta["evidence_regression_detected"] = True
                            existing_meta["regressed_observed_cumulative"] = incoming_cum
                            existing_fill["meta"] = existing_meta
                            f["save_status"] = "EVIDENCE_QUANTITY_REGRESSION"
                            break
                        existing_fill["updated_at"] = time.time()
                        if _is_kis_order_cumulative_evidence(evidence):
                            existing_fill["qty"] = int(f.get("qty") or incoming_cum)
                            existing_fill["price_usd"] = float(f.get("price_usd") or f.get("price") or existing_fill.get("price_usd") or 0)
                            # KIS cumulative ORDER observation does not
                            # establish the actual broker execution timestamp.
                            # Preserve a genuine fill time, otherwise UNKNOWN.
                            existing_fill["filled_at"] = (
                                f.get("filled_at") or existing_fill.get("filled_at")
                            )
                            existing_meta.update(incoming_meta)
                            existing_meta["cumulative_filled_qty"] = incoming_cum
                            existing_meta["observed_at"] = f.get("observed_at") or incoming_meta.get("observed_at") or existing_fill.get("filled_at")
                            existing_fill["meta"] = existing_meta
                        if valid_identity(f.get("client_order_key")):
                            existing_fill["client_order_key"] = f.get("client_order_key")
                        existing_fill["fill_idempotency_key"] = _us_fill_idempotency_key_text(existing_fill, td)
                        break
                continue
            _MEM_FILLS.append({
                **f,
                "trade_date": td,
                "fill_idempotency_key": _us_fill_idempotency_key_text(f, td),
                "updated_at": time.time(),
            })
            existing_keys.add(key)
            inserted += 1
        logger.info("[US_FILLS][SAVE][DEDUP] skipped_duplicate=%d", skipped_duplicates)
        logger.info("[US_FILLS][SAVE][DONE] inserted=%d input=%d", inserted, len(fills))
        return inserted
    count = atomic_count
    skipped_duplicates = 0
    try:
        with engine.begin() as conn:
            trading_epoch_id = _active_us_epoch(conn)
            for f in fills:
                idem = _us_fill_idempotency_key_text(f, td)
                incoming_meta = f.get("meta") if isinstance(f.get("meta"), dict) else {}
                evidence = str(incoming_meta.get("fill_evidence_type") or f.get("fill_evidence_type") or "")
                incoming_cum = int(incoming_meta.get("cumulative_filled_qty") or f.get("cumulative_filled_qty") or f.get("qty") or 0)

                order_epoch_id = trading_epoch_id
                if trading_epoch_id and _is_actual_evidence(evidence):
                    # A broker order number is not globally unique. Scoped
                    # fills must resolve the ORIGINAL order in the exact
                    # account/portfolio/cycle, never the newest matching order.
                    _fill_scope_meta = _parse_json_meta(f.get("meta"))
                    _fill_portfolio = str(_fill_scope_meta.get("portfolio_epoch_id") or "")
                    _order_sql = """SELECT trading_epoch_id FROM us_orders
                                WHERE trade_date=:td
                                  AND ((:cok <> '' AND client_order_key=:cok)
                                       OR (:order_no <> '' AND order_no=:order_no))"""
                    _order_params = {
                        "td": td,
                        "cok": str(f.get("client_order_key") or ""),
                        "order_no": str(f.get("order_no") or ""),
                    }
                    if _fill_portfolio:
                        _account = str(_fill_scope_meta.get("broker_account_hash") or "")
                        _cycle = str(_fill_scope_meta.get("position_cycle_id") or "")
                        _source_epoch = str(_fill_scope_meta.get("trading_epoch_id") or "")
                        if not all((_account, _cycle, _source_epoch)) or _source_epoch != str(trading_epoch_id):
                            f["save_status"] = "FILL_ORIGINAL_SCOPE_UNVERIFIED"
                            skipped_duplicates += 1
                            continue
                        _order_sql += """
                                  AND account_id=:account
                                  AND trading_epoch_id=:source_epoch
                                  AND portfolio_epoch_id=:portfolio
                                  AND position_cycle_id=:cycle"""
                        _order_params.update({
                            "account": _account, "source_epoch": _source_epoch,
                            "portfolio": _fill_portfolio, "cycle": _cycle,
                        })
                    _order_sql += """
                                ORDER BY updated_at DESC NULLS LAST, created_at DESC NULLS LAST
                                LIMIT 1"""
                    order_row = conn.execute(
                        text(_order_sql), _order_params,
                    ).mappings().first()
                    if not order_row and (
                        _fill_portfolio
                        or str(incoming_meta.get("attribution_status") or "") != "UNATTRIBUTED"
                    ):
                        f["save_status"] = (
                            "FILL_ORIGINAL_ORDER_NOT_FOUND" if _fill_portfolio
                            else "FILL_ORDER_NOT_FOUND"
                        )
                        skipped_duplicates += 1
                        continue
                    if order_row:
                        order_epoch_id = _assert_us_order_epoch(dict(order_row), trading_epoch_id)
                    elif _is_actual_evidence(evidence):
                        order_epoch_id = trading_epoch_id

                existing_select_cols = "qty, meta, trading_epoch_id" if order_epoch_id else "qty, meta"
                existing = conn.execute(
                    text(f"""SELECT {existing_select_cols} FROM us_fills
                             WHERE fill_idempotency_key=:fill_idempotency_key FOR UPDATE"""),
                    {"fill_idempotency_key": idem},
                ).mappings().first()
                if existing and (
                    order_epoch_id is not None
                    and str(existing.get("trading_epoch_id") or "") != str(order_epoch_id)
                ):
                    f["save_status"] = "FILL_EPOCH_COLLISION"
                    skipped_duplicates += 1
                    continue

                if _is_kis_order_cumulative_evidence(evidence) and existing:
                    existing_meta = existing.get("meta") if isinstance(existing.get("meta"), dict) else {}
                    existing_cum = int(existing_meta.get("cumulative_filled_qty") or existing.get("qty") or 0)
                    if incoming_cum < existing_cum:
                        f["save_status"] = "EVIDENCE_QUANTITY_REGRESSION"
                        skipped_duplicates += 1
                        continue
                fill_meta_to_store = _parse_json_meta(f.get("meta"))
                params = {
                    "td": td,
                    "symbol": f.get("symbol"),
                    "exchange": f.get("exchange", "NASDAQ"),
                    "side": f.get("side"),
                    "qty": int(f.get("qty", 0)),
                    "price_usd": float(f.get("price_usd") or f.get("price", 0)),
                    "order_no": f.get("order_no", ""),
                    "cok": f.get("client_order_key", ""),
                    "filled_at": f.get("filled_at"),
                    "fill_idempotency_key": idem,
                }
                if order_epoch_id:
                    fill_meta_to_store["trading_epoch_id"] = order_epoch_id
                    params["trading_epoch_id"] = order_epoch_id
                    sql = """
                        INSERT INTO us_fills
                            (trade_date, symbol, exchange, side, qty, price_usd,
                             order_no, client_order_key, filled_at, trading_epoch_id, meta, fill_idempotency_key)
                        VALUES (:td, :symbol, :exchange, :side, :qty, :price_usd,
                                :order_no, :cok, :filled_at, :trading_epoch_id, CAST(:meta AS jsonb), :fill_idempotency_key)
                        ON CONFLICT (fill_idempotency_key)
                        DO UPDATE SET
                            qty = EXCLUDED.qty,
                            price_usd = EXCLUDED.price_usd,
                            filled_at = COALESCE(EXCLUDED.filled_at, us_fills.filled_at),
                            client_order_key = EXCLUDED.client_order_key,
                            trading_epoch_id = us_fills.trading_epoch_id,
                            meta = us_fills.meta || EXCLUDED.meta
                        WHERE COALESCE((EXCLUDED.meta->>'cumulative_filled_qty')::integer, EXCLUDED.qty)
                              > COALESCE((us_fills.meta->>'cumulative_filled_qty')::integer, us_fills.qty)
                    """
                else:
                    sql = """
                        INSERT INTO us_fills
                            (trade_date, symbol, exchange, side, qty, price_usd,
                             order_no, client_order_key, filled_at, meta, fill_idempotency_key)
                        VALUES (:td, :symbol, :exchange, :side, :qty, :price_usd,
                                :order_no, :cok, :filled_at, CAST(:meta AS jsonb), :fill_idempotency_key)
                        ON CONFLICT (fill_idempotency_key)
                        DO UPDATE SET
                            qty = EXCLUDED.qty,
                            price_usd = EXCLUDED.price_usd,
                            filled_at = COALESCE(EXCLUDED.filled_at, us_fills.filled_at),
                            client_order_key = EXCLUDED.client_order_key,
                            meta = us_fills.meta || EXCLUDED.meta
                        WHERE COALESCE((EXCLUDED.meta->>'cumulative_filled_qty')::integer, EXCLUDED.qty)
                              > COALESCE((us_fills.meta->>'cumulative_filled_qty')::integer, us_fills.qty)
                    """
                if fill_meta_to_store.get("portfolio_epoch_id"):
                    account_hash = str(fill_meta_to_store.get("broker_account_hash") or "")
                    portfolio = str(fill_meta_to_store.get("portfolio_epoch_id") or "")
                    cycle = str(fill_meta_to_store.get("position_cycle_id") or "")
                    original_epoch = str(fill_meta_to_store.get("trading_epoch_id") or "")
                    if not all((account_hash, portfolio, cycle, original_epoch)) or original_epoch != str(order_epoch_id):
                        f["save_status"] = "FILL_ORIGINAL_SCOPE_UNVERIFIED"
                        skipped_duplicates += 1
                        continue
                    if "trading_epoch_id, meta," not in sql:
                        raise RuntimeError("US_FILL_MIGRATION_0062_REQUIRED")
                    sql = sql.replace(
                        "trading_epoch_id, meta,",
                        "trading_epoch_id, account_id, portfolio_epoch_id, position_cycle_id, meta,",
                    ).replace(
                        ":trading_epoch_id, CAST(:meta",
                        ":trading_epoch_id, :account_id, :portfolio_epoch_id, :position_cycle_id, CAST(:meta",
                    ).replace(
                        "trading_epoch_id = us_fills.trading_epoch_id,",
                        "trading_epoch_id = us_fills.trading_epoch_id,",
                    )
                    # Never adopt a scoped fill-idempotency key belonging to
                    # another account/epoch/cycle on cumulative refresh.
                    sql = sql.replace(
                        "WHERE COALESCE((EXCLUDED.meta->>'cumulative_filled_qty')::integer",
                        "WHERE us_fills.account_id IS NOT DISTINCT FROM EXCLUDED.account_id "
                        "AND us_fills.portfolio_epoch_id IS NOT DISTINCT FROM EXCLUDED.portfolio_epoch_id "
                        "AND us_fills.position_cycle_id IS NOT DISTINCT FROM EXCLUDED.position_cycle_id "
                        "AND COALESCE((EXCLUDED.meta->>'cumulative_filled_qty')::integer",
                    )
                    params.update({
                        "account_id":account_hash,
                        "portfolio_epoch_id":portfolio,
                        "position_cycle_id":cycle,
                    })
                params["meta"] = _json_param(fill_meta_to_store)
                result = conn.execute(text(sql), params)
                if int(result.rowcount or 0) > 0:
                    count += 1
                else:
                    skipped_duplicates += 1
    except Exception as exc:
        _LAST_SAVE_FILLS_ERROR = str(exc)
        logger.error("[US_FILLS][SAVE][ERROR] %s", exc)
    logger.info("[US_FILLS][SAVE][DEDUP] skipped_duplicate=%d", skipped_duplicates)
    logger.info("[US_FILLS][SAVE][DONE] inserted=%d input=%d", count, len(fills))
    return count



def save_fills_with_result(fills: list[dict], trade_date: str | None = None) -> dict:
    """Structured fill-save result for close/reconcile callers."""
    inserted = save_fills(fills, trade_date=trade_date)
    terminal_statuses = {
        "UNATTRIBUTED_BROKER_FILL",
        "BROKER_FILL_IMPORT_PERSIST_FAILED",
        "BROKER_FILL_RECOVERY_UNAVAILABLE",
        "EXECUTION_CLAIM_UPDATE_FAILED",
        "EVIDENCE_QUANTITY_REGRESSION",
        "EVIDENCE_QUANTITY_CONFLICT",
        "EVIDENCE_QUANTITY_OVERFLOW",
        "FILL_ACCOUNTING_INVARIANT_FAILED",
        "RECONCILE_UPDATE_FAILED",
        "FILL_ORDER_NOT_FOUND",
        "FILL_ORIGINAL_ORDER_NOT_FOUND",
        "FILL_ORIGINAL_SCOPE_UNVERIFIED",
        "FILL_ORIGINAL_SCOPE_CONFLICT",
        "FILL_ORIGINAL_CONTRACT_CONFLICT",
        "FILL_EXECUTION_CLAIM_IDENTITY_CONFLICT",
        "RECONCILE_ORDER_IDENTITY_REQUIRED",
        "RECONCILE_TRADE_DATE_REQUIRED",
        "RECONCILE_QTY_EVIDENCE_MISSING",
        "FILL_EPOCH_COLLISION",
        "ORDER_EPOCH_MISMATCH",
    }
    status_counts: dict[str, int] = {}
    for f in fills or []:
        status = str(f.get("save_status") or "")
        # A native atomic reconciliation result is authoritative about
        # whether this receipt actually committed. A newly introduced
        # invariant/identity status (e.g. FILL_ORIGINAL_SCOPE_CONFLICT)
        # must never slip through a fixed enum and become false OK/READY.
        atomic = f.get("atomic_reconcile_result")
        atomic_status = str(atomic.get("status") or "") if isinstance(atomic,dict) else ""
        if status in terminal_statuses:
            failure = status
        elif isinstance(atomic,dict) and atomic_status!="OK":
            failure = atomic_status or status or "RECONCILE_UPDATE_FAILED"
        else:
            continue
        status_counts[failure] = status_counts.get(failure, 0) + 1
    regression_count = status_counts.get("EVIDENCE_QUANTITY_REGRESSION", 0)
    if _LAST_SAVE_FILLS_ERROR:
        return {"status": "DB_ERROR", "inserted_count": int(inserted or 0), "updated_count": 0,
                "unchanged_count": 0, "regression_count": regression_count,
                "error_status_counts": status_counts, "error": _LAST_SAVE_FILLS_ERROR}
    if status_counts:
        priority = [
            "UNATTRIBUTED_BROKER_FILL",
            "BROKER_FILL_RECOVERY_UNAVAILABLE",
            "BROKER_FILL_IMPORT_PERSIST_FAILED",
            "EXECUTION_CLAIM_UPDATE_FAILED",
            "EVIDENCE_QUANTITY_OVERFLOW",
            "EVIDENCE_QUANTITY_CONFLICT",
            "EVIDENCE_QUANTITY_REGRESSION",
            "FILL_ACCOUNTING_INVARIANT_FAILED",
            "RECONCILE_UPDATE_FAILED",
            "FILL_ORDER_NOT_FOUND",
        "FILL_ORIGINAL_ORDER_NOT_FOUND",
        "FILL_ORIGINAL_SCOPE_UNVERIFIED",
            "RECONCILE_ORDER_IDENTITY_REQUIRED",
            "RECONCILE_TRADE_DATE_REQUIRED",
            "RECONCILE_QTY_EVIDENCE_MISSING",
            "FILL_EPOCH_COLLISION",
            "ORDER_EPOCH_MISMATCH",
        ]
        status = next((s for s in priority if status_counts.get(s)), next(iter(status_counts)))
        return {"status": status, "inserted_count": int(inserted or 0),
                "updated_count": 0,
                "unchanged_count": max(0, len(fills or []) - int(inserted or 0) - sum(status_counts.values())),
                "regression_count": regression_count, "error_status_counts": status_counts}
    return {"status": "OK", "inserted_count": int(inserted or 0), "updated_count": 0,
            "unchanged_count": max(0, len(fills or []) - int(inserted or 0)), "regression_count": 0,
            "error_status_counts": {}}

def load_today_fills(trade_date: str | None = None, *, market: str = "US") -> list[dict]:
    """당일 DB fills 조회 (signal-only / DB-only 모드용).
    
    Args:
        trade_date: YYYY-MM-DD 형식 거래일 (None이면 오늘)
        market: "US" (호환성 유지용 파라미터)
    
    Returns:
        fills list (DB 없거나 조회 실패 시 빈 리스트)
    """
    td = trade_date or _today()
    engine = _get_engine_or_none()
    
    if engine is None:
        # In-memory fallback (test/offline 환경)
        result = [f for f in _MEM_FILLS if f.get("trade_date") == td]
        logger.info("[US_FILLS][DB_ONLY][OK] count=%d (in-memory) trade_date=%s", len(result), td)
        return result
    
    try:
        with engine.begin() as conn:
            trading_epoch_id = _active_us_epoch(conn)
            params = {"td": td}
            pnl_columns_available = _us_fills_has_realized_pnl_columns(conn)
            pnl_select = (
                ", avg_cost_at_sell, realized_pnl_usd, realized_pnl_pct"
                if pnl_columns_available else
                ", NULL::numeric AS avg_cost_at_sell, NULL::numeric AS realized_pnl_usd, NULL::numeric AS realized_pnl_pct"
            )
            if trading_epoch_id:
                sql = """
                    SELECT trade_date, symbol, exchange, side, qty, price_usd,
                           order_no, client_order_key, fill_idempotency_key,
                           filled_at, trading_epoch_id
                """ + pnl_select + """, meta
                    FROM us_fills
                    WHERE trade_date=:td AND trading_epoch_id=:trading_epoch_id
                """
                params["trading_epoch_id"] = trading_epoch_id
            else:
                sql = """
                    SELECT trade_date, symbol, exchange, side, qty, price_usd,
                           order_no, client_order_key, fill_idempotency_key,
                           filled_at
                """ + pnl_select + """, meta
                    FROM us_fills
                    WHERE trade_date=:td
                """
            sql += " ORDER BY filled_at DESC"
            rows = conn.execute(text(sql), params)
            fills = [dict(r._mapping) for r in rows]
            logger.info("[US_FILLS][DB_ONLY][OK] count=%d trade_date=%s", len(fills), td)
            return fills
    except Exception as exc:
        logger.warning("[US_FILLS][DB_ONLY][WARN] reason=db_unavailable error=%s returning_empty=1", exc)
        return []


# ---------------------------------------------------------------------------
# Positions — schema: as_of, symbol, exchange, qty, avg_cost, current_px,
#                      unrealized_pnl_usd, meta
# ---------------------------------------------------------------------------

_US_ENTRY_POLICY_FIELDS = (
    "book", "horizon", "exit_policy", "entry_strategy",
    "entry_signal_type", "partial_exit_allowed",
)

US_ENTRY_POLICY_CONTRACT_VERSION = "us_entry_policy_contract_v1"


def _us_entry_policy_from(*sources: Any) -> dict[str, Any]:
    from trader.us.entry_exit_contract import extract_us_entry_exit_contract
    for source in sources:
        parsed = _parse_json_meta(source)
        policy = {field: parsed.get(field) for field in _US_ENTRY_POLICY_FIELDS if parsed.get(field) is not None}
        if all(policy.get(field) for field in ("book", "horizon", "exit_policy")):
            canonical = json.dumps(policy, sort_keys=True, separators=(",", ":"), default=str)
            policy["entry_policy_contract_sha256"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
            contract = extract_us_entry_exit_contract(parsed, source)
            if contract:
                policy["entry_exit_contract"] = contract
                policy["entry_exit_contract_sha256"] = contract["sha256"]
                policy["entry_exit_contract_version"] = contract["version"]
                provenance = contract.get("entry_provenance") or {}
                for key in ("entry_reason","entry_style_selected","entry_component","reasons","filters_passed","score_breakdown","explanation_quality"):
                    if provenance.get(key) is not None:
                        policy[key] = provenance[key]
            return policy
    return {}

def _ensure_us_entry_policy_contract(*sources: Any) -> dict[str, Any]:
    from trader.us.entry_exit_contract import build_us_entry_exit_contract
    policy: dict[str, Any] = {}
    for source in sources:
        parsed = _parse_json_meta(source)
        for field in _US_ENTRY_POLICY_FIELDS:
            if field not in policy and parsed.get(field) is not None:
                policy[field] = parsed[field]
    policy.setdefault("book", os.getenv("US_DEFAULT_ENTRY_BOOK", "SWING_BOOK"))
    policy.setdefault("horizon", os.getenv("US_DEFAULT_ENTRY_HORIZON", "SWING_CARRY"))
    policy.setdefault("exit_policy", os.getenv("US_DEFAULT_EXIT_POLICY", "US_SWING_DEFAULT"))
    policy.setdefault("entry_strategy", "us_pb1")
    canonical_fields = {field: policy.get(field) for field in _US_ENTRY_POLICY_FIELDS if policy.get(field) is not None}
    canonical = json.dumps(canonical_fields, sort_keys=True, separators=(",", ":"), default=str)
    policy["entry_policy_contract_sha256"] = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    policy["entry_policy_contract_version"] = US_ENTRY_POLICY_CONTRACT_VERSION

    contract = build_us_entry_exit_contract(*sources, policy)
    if contract:
        policy["entry_exit_contract"] = contract
        policy["entry_exit_contract_sha256"] = contract["sha256"]
        policy["entry_exit_contract_version"] = contract["version"]
        provenance = contract.get("entry_provenance") or {}
        for key in ("entry_reason","entry_style_selected","entry_component","reasons","filters_passed","score_breakdown","explanation_quality"):
            if provenance.get(key) is not None:
                policy[key] = provenance[key]
    return policy

def _mapping_rows_from_result(result: Any) -> list[dict[str, Any]]:
    """Return mapping rows when a real SQLAlchemy Result is available.

    Statement-capture tests intentionally return None from execute(); that is
    not a database failure and must not break snapshot SQL generation. Genuine
    execute() exceptions are deliberately left to the caller.
    """
    mappings = getattr(result, "mappings", None)
    if not callable(mappings):
        return []
    mapped = mappings()
    all_rows = getattr(mapped, "all", None)
    rows = all_rows() if callable(all_rows) else list(mapped)
    return [dict(row) for row in rows]


def _load_us_entry_policy_for_position(
    conn: Any,
    *,
    symbol: str,
    trade_date: str,
    position_lifecycle_id: str | None = None,
) -> dict[str, Any]:
    trading_epoch_id = _active_us_epoch(conn)
    epoch_clause = " AND trading_epoch_id=:trading_epoch_id" if trading_epoch_id else ""
    epoch_params = {"trading_epoch_id": trading_epoch_id} if trading_epoch_id else {}

    # Inspect the latest snapshot regardless of qty. A qty=0 row is an explicit
    # lifecycle boundary; skipping it (the old qty>0 query) could resurrect a
    # fully closed cycle's policy on a later repurchase.
    latest_result = conn.execute(text("""
        SELECT meta, qty, as_of FROM us_positions
        WHERE UPPER(symbol)=:symbol AND as_of<=:td
    """ + epoch_clause + """
        ORDER BY as_of DESC LIMIT 1
    """), {"symbol": symbol, "td": trade_date, **epoch_params})
    latest_rows = _mapping_rows_from_result(latest_result)
    latest = latest_rows[0] if latest_rows else {}
    latest_meta = _parse_json_meta(latest.get("meta"))
    latest_qty = int(latest.get("qty") or 0) if latest else 0
    latest_as_of = str(latest.get("as_of") or "")[:10]
    latest_lifecycle = str(latest_meta.get("position_lifecycle_id") or "").strip()
    current_lifecycle = str(position_lifecycle_id or "").strip()

    # Prefer a durable confirmed BUY contract. When the caller knows the
    # lifecycle, require an exact lifecycle match. Without that identity, a
    # recorded qty=0 snapshot is a hard boundary and only a later BUY may seed
    # policy for a repurchase.
    buy_result = conn.execute(text("""
        SELECT meta, trade_date, created_at FROM us_orders
        WHERE UPPER(symbol)=:symbol AND trade_date<=:td AND side='BUY' AND dry_run=FALSE
          AND status IN ('SENT','ACK','OPEN','PARTIALLY_FILLED','FILLED')
    """ + epoch_clause + """
        ORDER BY trade_date DESC,created_at DESC LIMIT 20
    """), {"symbol": symbol, "td": trade_date, **epoch_params})
    buy_orders = _mapping_rows_from_result(buy_result)
    for row in buy_orders:
        order_meta = _parse_json_meta(row.get("meta"))
        order_lifecycle = str(order_meta.get("position_lifecycle_id") or "").strip()
        if current_lifecycle and order_lifecycle != current_lifecycle:
            continue
        order_date = str(row.get("trade_date") or "")[:10]
        if latest and latest_qty <= 0 and latest_as_of and order_date <= latest_as_of:
            continue
        policy = _us_entry_policy_from(order_meta)
        if policy:
            policy["entry_policy_source"] = "confirmed_buy_order"
            return policy

    # Snapshot fallback is allowed only when the latest recorded state is still
    # open and, if a lifecycle identity is known, it matches that identity.
    continuity_proven = bool(latest and latest_qty > 0)
    if current_lifecycle:
        continuity_proven = continuity_proven and latest_lifecycle == current_lifecycle
    if continuity_proven:
        policy = _us_entry_policy_from(latest_meta)
        if policy:
            policy["entry_policy_source"] = "prior_position_snapshot"
            return policy
    return {}

def save_position_snapshot(positions: list[dict], trade_date: str | None = None, *,
                           balance_fetch_status: str = "UNKNOWN", balance_parse_status: str = "UNKNOWN",
                           authoritative_positions: bool = False, preserve_previous_positions: bool = True,
                           close_source: str = "kis_final_balance") -> int:
    """us_positions 스냅샷 저장 (upsert). qty>0이면 open position.

    meta에 holding_qty, orderable_qty, sellable_qty, entry_price,
    entry_price_source, raw_exchange, balance_source를 포함한다.
    """
    td = trade_date or _today()
    engine = _get_engine_or_none()
    # An empty authoritative balance is the *only* empty-symbol case that may
    # close every existing position.  A non-empty payload without usable
    # symbols is malformed and must never be interpreted as "no positions".
    symbols = [str(p.get("symbol") or "").upper() for p in positions if p.get("symbol")]
    stale_close_requested = (
        authoritative_positions
        and not preserve_previous_positions
        and balance_fetch_status == "OK"
        and balance_parse_status == "OK"
    )
    if stale_close_requested and positions and not symbols:
        raise ValueError("authoritative_positions_missing_symbols")

    if engine is None:
        if stale_close_requested:
            current = set(symbols)
            now = datetime.now(timezone.utc).isoformat()
            for old in _MEM_POSITIONS:
                if str(old.get("symbol") or "").upper() not in current:
                    old["qty"] = 0
                    old["unrealized_pnl_usd"] = 0.0
                    old["market_value_usd"] = 0.0
                    old.setdefault("meta", {}).update({"position_status": "CLOSED_BY_AUTHORITATIVE_BALANCE", "closed_at": now, "close_source": close_source})
        elif not preserve_previous_positions:
            _MEM_POSITIONS.clear()
        for p in positions:
            meta = dict(p.get("meta") or {})
            prior_policy = {}
            current_symbol = str(p.get("symbol") or "").upper()
            current_lifecycle = str(
                p.get("position_lifecycle_id") or meta.get("position_lifecycle_id") or ""
            ).strip()
            latest_old = next(
                (old for old in reversed(_MEM_POSITIONS)
                 if str(old.get("symbol") or "").upper() == current_symbol),
                None,
            )
            if latest_old is not None and int(latest_old.get("qty") or 0) > 0:
                latest_old_meta = _parse_json_meta(latest_old.get("meta"))
                latest_old_lifecycle = str(
                    latest_old.get("position_lifecycle_id")
                    or latest_old_meta.get("position_lifecycle_id")
                    or ""
                ).strip()
                if not current_lifecycle or latest_old_lifecycle == current_lifecycle:
                    prior_policy = _us_entry_policy_from(latest_old_meta, latest_old)
                    if prior_policy:
                        prior_policy["entry_policy_source"] = "prior_position_snapshot"
            policy = _us_entry_policy_from(meta, p) or prior_policy
            meta.update(policy)
            meta.update({k: v for k, v in {
                "holding_qty": p.get("holding_qty") or p.get("qty", 0),
                "orderable_qty": p.get("orderable_qty") or p.get("qty", 0),
                "sellable_qty": p.get("sellable_qty") or p.get("orderable_qty") or p.get("qty", 0),
                "entry_price": p.get("entry_price") or p.get("avg_price_usd", 0),
                "entry_price_source": p.get("entry_price_source"),
                "raw_exchange": p.get("raw_exchange"),
                "balance_source": p.get("balance_source", "kis_balance_authoritative"),
                "position_lifecycle_id": p.get("position_lifecycle_id"),
                "opened_trade_date": p.get("opened_trade_date"),
                "holding_trade_days": p.get("holding_trade_days"),
                "high_watermark": p.get("high_watermark"),
                "high_watermark_at": p.get("high_watermark_at"),
                "high_watermark_source": p.get("high_watermark_source"),
                "trend_state": p.get("trend_state"),
            }.items() if v is not None})
            for field in (
                "env", "trading_env", "account_id", "account_key",
                "trading_epoch_id", "strategy_owner", "sleeve_id",
                "position_lifecycle_id", "position_cycle_id", "opened_at",
                "opened_at_source", "opened_trade_date",
            ):
                if p.get(field) is not None:
                    meta[field] = p[field]
            p.update({field: meta.get(field) for field in _US_ENTRY_POLICY_FIELDS if meta.get(field) is not None})
            p["meta"] = meta
            _MEM_POSITIONS.append({
                **p, "as_of": td,
                "avg_cost": p.get("avg_cost") or p.get("entry_price") or p.get("avg_price_usd", 0),
                "current_px": p.get("current_px") or p.get("current_price") or p.get("current_price_usd", 0),
                "meta": meta,
            })
        return len(positions)
    count = 0
    verified_runtime_updates = []
    try:
        with engine.begin() as conn:
            trading_epoch_id = _active_us_epoch(conn)
            for p in positions:
                runtime_position = p
                # Proactively bind a NEW US_STANDARD BUY from the original,
                # uniquely matching KIS fill/order/intent *before* writing
                # the first authoritative broker balance snapshot. Never
                # infer original lifecycle from symbol or a newer unrelated
                # order. This happens in the existing DB transaction.
                verified_identity = None
                verified_legacy_identity = None
                if (authoritative_positions and balance_fetch_status == "OK"
                        and balance_parse_status == "OK" and trading_epoch_id
                        and int(p.get("qty") or 0) > 0):
                    try:
                        # Original-proof lookup is optional for persisting the
                        # broker's authoritative quantity, NOT an optional
                        # identity to guess. A missing risk-state table or a
                        # failed read aborts PostgreSQL's transaction; contain
                        # that read in a SAVEPOINT so the balance can still be
                        # saved as UNVERIFIED, without granting SELL authority.
                        with conn.begin_nested():
                            from trader.us.original_buy_lineage import verified_new_buy_snapshot_identity
                            verified_identity = verified_new_buy_snapshot_identity(
                                conn=conn, trade_date=str(td), position=p,
                                trading_epoch_id=trading_epoch_id,
                            )
                            if not verified_identity:
                                from trader.us.original_buy_lineage import verified_carried_us_snapshot_identity
                                verified_identity = verified_carried_us_snapshot_identity(
                                    conn=conn, trade_date=str(td), position=p,
                                    trading_epoch_id=trading_epoch_id,
                                )
                            if not verified_identity:
                                from trader.us.execution.us_legacy_nine_active_sell import verified_legacy_snapshot_context
                                verified_legacy_identity = verified_legacy_snapshot_context(
                                    conn, position=p, trade_date=str(td),
                                    active_epoch=str(trading_epoch_id),
                                )
                    except Exception as exc:
                        verified_identity = None
                        verified_legacy_identity = None
                        logger.warning(
                            "[US_POSITIONS][ORIGINAL_SCOPE][UNAVAILABLE] symbol=%s error=%s "
                            "action=SAVE_UNVERIFIED_BALANCE_ONLY",
                            p.get("symbol"), type(exc).__name__,
                        )
                if verified_identity:
                    p = dict(p)
                    p["meta"] = {**dict(p.get("meta") or {}), **verified_identity}
                    p.update(verified_identity)
                    logger.info("[US_POSITIONS][ORIGINAL_SCOPE][VERIFIED] symbol=%s owner=US_STANDARD",
                                p.get("symbol"))
                elif verified_legacy_identity:
                    p = dict(p)
                    p["meta"] = {**dict(p.get("meta") or {}), **verified_legacy_identity}
                    p.update(verified_legacy_identity)
                    logger.info("[US_POSITIONS][LEGACY_ORIGINAL][VERIFIED] symbol=%s", p.get("symbol"))
                avg_cost = float(p.get("avg_cost") or p.get("entry_price") or p.get("avg_price_usd") or 0)
                current_px = float(p.get("current_px") or p.get("current_price") or p.get("current_price_usd") or 0)
                # meta에 orderable_qty 등 보존
                meta = dict(p.get("meta") or {})
                policy = _us_entry_policy_from(meta, p)
                if not policy:
                    policy = _load_us_entry_policy_for_position(
                        conn,
                        symbol=str(p.get("symbol") or "").upper(),
                        trade_date=str(td),
                        position_lifecycle_id=str(
                            p.get("position_lifecycle_id") or meta.get("position_lifecycle_id") or ""
                        ).strip() or None,
                    )
                meta.update(policy)
                if verified_identity:
                    meta["lineage_identity_status"] = (
                        "VERIFIED_CURRENT_EPOCH_CONTINUITY"
                        if verified_identity.get("lineage_resolution")
                           == "VERIFIED_CURRENT_EPOCH_CONTINUITY"
                        else "VERIFIED_ORIGINAL_KIS_BUY"
                    )
                elif (authoritative_positions
                        and int(p.get("qty") or 0) > 0
                        and policy.get("entry_policy_source") == "confirmed_buy_order"
                        and not (
                            p.get("position_lifecycle_id")
                            or meta.get("position_lifecycle_id")
                        )):
                    # Persist balance truth but never silently describe an
                    # unbound holding as an adopted/trend-managed cycle.
                    meta["lineage_identity_status"] = "ORIGINAL_BUY_SCOPE_UNVERIFIED"
                    logger.error(
                        "[US_POSITIONS][ORIGINAL_SCOPE][FENCED] symbol=%s action=WAIT_ORIGINAL_BUY_PROOF",
                        p.get("symbol"),
                    )
                meta.update({k: v for k, v in {
                    "holding_qty": p.get("holding_qty") or p.get("qty", 0),
                    "orderable_qty": p.get("orderable_qty") or p.get("qty", 0),
                    "sellable_qty": p.get("sellable_qty") or p.get("orderable_qty") or p.get("qty", 0),
                    "entry_price": p.get("entry_price") or avg_cost,
                    "entry_price_source": p.get("entry_price_source"),
                    "raw_exchange": p.get("raw_exchange"),
                    "balance_source": p.get("balance_source", "kis_balance_authoritative"),
                    "position_lifecycle_id": p.get("position_lifecycle_id"),
                    "opened_trade_date": p.get("opened_trade_date"),
                    "holding_trade_days": p.get("holding_trade_days"),
                    "high_watermark": p.get("high_watermark"),
                    "high_watermark_at": p.get("high_watermark_at"),
                    "high_watermark_source": p.get("high_watermark_source"),
                    "trend_state": p.get("trend_state"),
                }.items() if v is not None})
                for field in (
                    "env", "trading_env", "account_id", "account_key",
                    "trading_epoch_id", "strategy_owner", "sleeve_id",
                    "position_lifecycle_id", "position_cycle_id", "opened_at",
                    "opened_at_source", "opened_trade_date",
                ):
                    if p.get(field) is not None:
                        meta[field] = p[field]
                p.update({field: meta.get(field) for field in _US_ENTRY_POLICY_FIELDS if meta.get(field) is not None})
                p["meta"] = meta
                params = {
                    "as_of": td,
                    "symbol": p.get("symbol"),
                    "exchange": p.get("exchange", "NASDAQ"),
                    "qty": int(p.get("qty", 0)),
                    "avg_cost": avg_cost,
                    "current_px": current_px,
                    "unrealized_pnl_usd": float(p.get("unrealized_pnl_usd", 0)),
                }
                meta_to_store = dict(meta)
                if trading_epoch_id:
                    meta_to_store["trading_epoch_id"] = trading_epoch_id
                    params["trading_epoch_id"] = trading_epoch_id
                    sql = """
                        INSERT INTO us_positions
                            (as_of, symbol, exchange, qty, avg_cost, current_px,
                             unrealized_pnl_usd, trading_epoch_id, meta)
                        VALUES (:as_of, :symbol, :exchange, :qty, :avg_cost, :current_px,
                                :unrealized_pnl_usd, :trading_epoch_id, CAST(:meta AS jsonb))
                        ON CONFLICT (trading_epoch_id, as_of, symbol, exchange) DO UPDATE
                            SET qty               =EXCLUDED.qty,
                                avg_cost          =EXCLUDED.avg_cost,
                                current_px        =EXCLUDED.current_px,
                                unrealized_pnl_usd=EXCLUDED.unrealized_pnl_usd,
                                meta              =CASE
                                  WHEN us_positions.qty>0
                                   AND us_positions.position_cycle_id IS NOT NULL
                                   AND NULLIF(us_positions.meta->>'entry_exit_contract_sha256','') IS NOT NULL
                                  THEN COALESCE(us_positions.meta,'{}'::jsonb)
                                     || (EXCLUDED.meta
                                         - 'entry_exit_contract'
                                         - 'entry_exit_contract_sha256'
                                         - 'entry_exit_contract_version'
                                         - 'entry_policy_contract_sha256'
                                         - 'strategy_owner' - 'strategy_name'
                                         - 'strategy_version' - 'sleeve_id'
                                         - 'entry_strategy' - 'entry_style_selected'
                                         - 'book' - 'horizon' - 'exit_policy'
                                         - 'account_id' - 'broker_account_hash'
                                         - 'portfolio_epoch_id' - 'position_cycle_id'
                                         - 'position_lifecycle_id'
                                         - 'opened_trade_date' - 'opened_at'
                                         - 'opened_at_source' - 'lineage_resolution'
                                         - 'lineage_identity_status')
                                  ELSE COALESCE(us_positions.meta, '{}'::jsonb)
                                       || EXCLUDED.meta END
                    """
                else:
                    sql = """
                        INSERT INTO us_positions
                            (as_of, symbol, exchange, qty, avg_cost, current_px,
                             unrealized_pnl_usd, meta)
                        VALUES (:as_of, :symbol, :exchange, :qty, :avg_cost, :current_px,
                                :unrealized_pnl_usd, CAST(:meta AS jsonb))
                        ON CONFLICT (as_of, symbol, exchange) DO UPDATE
                            SET qty               =EXCLUDED.qty,
                                avg_cost          =EXCLUDED.avg_cost,
                                current_px        =EXCLUDED.current_px,
                                unrealized_pnl_usd=EXCLUDED.unrealized_pnl_usd,
                                meta              =COALESCE(us_positions.meta, '{}'::jsonb) || EXCLUDED.meta
                    """
                if verified_identity:
                    # Explicit scoped SQL, not string replacement against an
                    # unrelated base UPSERT.  Hash is the canonical DB account
                    # scope; the raw lifecycle account remains in signed meta.
                    # A conflicting old cycle or signed policy is not repaired
                    # by overwriting its economic history.
                    if not trading_epoch_id:
                        raise RuntimeError("US_SNAPSHOT_IDENTITY_EPOCH_REQUIRED")
                    params.update({
                        "broker_account_hash": verified_identity["broker_account_hash"],
                        "portfolio_epoch_id": verified_identity["portfolio_epoch_id"],
                        "position_cycle_id": verified_identity["position_cycle_id"],
                    })
                    sql = """
                        INSERT INTO us_positions
                          (as_of, symbol, exchange, qty, avg_cost, current_px,
                           unrealized_pnl_usd, trading_epoch_id, account_id,
                           portfolio_epoch_id, position_cycle_id, meta)
                        VALUES (:as_of, :symbol, :exchange, :qty, :avg_cost, :current_px,
                                :unrealized_pnl_usd, :trading_epoch_id, :broker_account_hash,
                                :portfolio_epoch_id, :position_cycle_id, CAST(:meta AS jsonb))
                        ON CONFLICT (trading_epoch_id, as_of, symbol, exchange) DO UPDATE
                          SET qty=EXCLUDED.qty,
                              avg_cost=EXCLUDED.avg_cost,
                              current_px=EXCLUDED.current_px,
                              unrealized_pnl_usd=EXCLUDED.unrealized_pnl_usd,
                              account_id=COALESCE(us_positions.account_id, EXCLUDED.account_id),
                              portfolio_epoch_id=COALESCE(us_positions.portfolio_epoch_id, EXCLUDED.portfolio_epoch_id),
                              position_cycle_id=COALESCE(us_positions.position_cycle_id, EXCLUDED.position_cycle_id),
                              meta=COALESCE(us_positions.meta, '{}'::jsonb) || EXCLUDED.meta
                        WHERE (us_positions.account_id IS NULL
                               OR us_positions.account_id=EXCLUDED.account_id)
                          AND (us_positions.portfolio_epoch_id IS NULL
                               OR us_positions.portfolio_epoch_id=EXCLUDED.portfolio_epoch_id)
                          AND (us_positions.position_cycle_id IS NULL
                               OR us_positions.position_cycle_id=EXCLUDED.position_cycle_id)
                          AND (us_positions.meta->>'entry_exit_contract_sha256' IS NULL
                               OR us_positions.meta->>'entry_exit_contract_sha256'
                                  = EXCLUDED.meta->>'entry_exit_contract_sha256')
                          AND (us_positions.meta->>'strategy_owner' IS NULL
                               OR us_positions.meta->>'strategy_owner'='US_STANDARD')
                          AND (us_positions.meta->>'position_lifecycle_id' IS NULL
                               OR us_positions.meta->>'position_lifecycle_id'
                                  = EXCLUDED.meta->>'position_lifecycle_id')
                          AND (us_positions.meta->>'broker_account_hash' IS NULL
                               OR us_positions.meta->>'broker_account_hash'
                                  = EXCLUDED.meta->>'broker_account_hash')
                        RETURNING account_id, portfolio_epoch_id, position_cycle_id,
                                  meta->>'entry_exit_contract_sha256' AS contract_sha,
                                  meta->>'strategy_owner' AS persisted_owner,
                                  meta->>'position_lifecycle_id' AS persisted_lifecycle
                    """
                if verified_legacy_identity:
                    # The historical BUY has no canonical portfolio scope.
                    # Keep authoritative quantity updates independent, but never
                    # replace another cycle's contract or publish mismatched
                    # legacy proof into the in-memory SELL decision.
                    sql = """
                        INSERT INTO us_positions
                          (as_of, symbol, exchange, qty, avg_cost, current_px,
                           unrealized_pnl_usd, trading_epoch_id, meta)
                        VALUES (:as_of, :symbol, :exchange, :qty, :avg_cost, :current_px,
                                :unrealized_pnl_usd, :trading_epoch_id, CAST(:meta AS jsonb))
                        ON CONFLICT (trading_epoch_id, as_of, symbol, exchange)
                        DO UPDATE SET qty=EXCLUDED.qty, avg_cost=EXCLUDED.avg_cost,
                            current_px=EXCLUDED.current_px, unrealized_pnl_usd=EXCLUDED.unrealized_pnl_usd,
                            meta=CASE WHEN us_positions.account_id IS NULL
                                AND us_positions.portfolio_epoch_id IS NULL
                                AND us_positions.position_cycle_id IS NULL
                                AND COALESCE(us_positions.meta->>'entry_exit_contract_sha256', '')
                                    IN ('', EXCLUDED.meta->>'entry_exit_contract_sha256')
                                AND COALESCE(us_positions.meta->>'position_lifecycle_id', '')
                                    IN ('', EXCLUDED.meta->>'position_lifecycle_id')
                                AND COALESCE(us_positions.meta->>'strategy_owner', '')
                                    IN ('', 'US_STANDARD')
                                AND COALESCE(us_positions.meta->>'account_id', '')
                                    IN ('', EXCLUDED.meta->>'account_id')
                                AND COALESCE(us_positions.meta->>'portfolio_epoch_id', '') = ''
                                AND COALESCE(us_positions.meta->>'position_cycle_id', '') = ''
                                THEN COALESCE(us_positions.meta,'{}'::jsonb) || EXCLUDED.meta
                                ELSE us_positions.meta END
                        RETURNING account_id, portfolio_epoch_id, position_cycle_id, meta
                    """
                params["meta"] = _json_param(meta_to_store)
                result = conn.execute(text(sql), params)
                if verified_identity:
                    if getattr(result, "rowcount", None) == 0:
                        raise RuntimeError("US_SNAPSHOT_ORIGINAL_SCOPE_CONFLICT")
                    # PostgreSQL RETURNING verifies identity in the SAME
                    # transaction, without a second per-tick DB roundtrip.
                    # Statement-capture fixture clients may lack mappings().
                    mapped = getattr(result, "mappings", None)
                    if callable(mapped):
                        stored = mapped().first()
                        if not stored or any((
                            str(stored.get("account_id") or "") != verified_identity["broker_account_hash"],
                            str(stored.get("portfolio_epoch_id") or "") != verified_identity["portfolio_epoch_id"],
                            str(stored.get("position_cycle_id") or "") != verified_identity["position_cycle_id"],
                            str(stored.get("contract_sha") or "") != verified_identity["entry_exit_contract_sha256"],
                            str(stored.get("persisted_owner") or "") != "US_STANDARD",
                            str(stored.get("persisted_lifecycle") or "") != verified_identity["position_lifecycle_id"],
                        )):
                            raise RuntimeError("US_SNAPSHOT_IDENTITY_READBACK_MISMATCH")
                if verified_identity:
                    # The proof is currently attached to a local copy only.
                    # Carry it to the SAME broker observation after commit;
                    # downstream risk code must see the identical BUY scope.
                    verified_runtime_updates.append((runtime_position, {
                        **verified_identity, "trading_epoch_id": trading_epoch_id,
                        "meta": dict(meta_to_store),
                    }))
                elif verified_legacy_identity:
                    mapped = getattr(result, "mappings", None)
                    stored = mapped().first() if callable(mapped) else None
                    stored_meta = (stored or {}).get("meta") or {}
                    if (stored and isinstance(stored_meta, dict)
                            and all(not stored.get(k) for k in ("account_id", "portfolio_epoch_id", "position_cycle_id"))
                            and not stored_meta.get("portfolio_epoch_id")
                            and not stored_meta.get("position_cycle_id")
                            and all(stored_meta.get(k) == verified_legacy_identity.get(k)
                                    for k in ("account_id", "strategy_owner", "position_lifecycle_id",
                                              "entry_exit_contract_sha256", "entry_exit_contract", "trading_epoch_id", "env"))):
                        verified_runtime_updates.append((runtime_position, {
                            **verified_legacy_identity, "meta": dict(stored_meta),
                        }))
                    else:
                        logger.warning("[US_POSITIONS][LEGACY_RUNTIME_PROOF_NOT_PUBLISHED] symbol=%s", p.get("symbol"))
                count += 1
            if stale_close_requested:
                params = {"td": td, "symbols": symbols, "source": close_source}
                sql = """
                    UPDATE us_positions SET qty=0, unrealized_pnl_usd=0,
                      meta=COALESCE(meta, '{}'::jsonb) || jsonb_build_object(
                        'position_status','CLOSED_BY_AUTHORITATIVE_BALANCE',
                        'closed_at',NOW()::text,'close_source',CAST(:source AS text))
                    WHERE as_of=:td AND qty>0
                """
                if trading_epoch_id:
                    sql += " AND trading_epoch_id=:trading_epoch_id"
                    params["trading_epoch_id"] = trading_epoch_id
                sql += " AND NOT (UPPER(symbol) = ANY(CAST(:symbols AS text[])))"
                conn.execute(text(sql), params)
        # No mutation on rollback or conflicting RETURNING proof. Quantity,
        # price and orderability stay on the authoritative broker observation.
        for runtime_position, verified_context in verified_runtime_updates:
            runtime_position.update(verified_context)
    except Exception as exc:
        logger.error("[US_POSITIONS][SNAPSHOT][ERROR] %s", exc)
        if authoritative_positions:
            raise
    logger.info("[US_POSITIONS][SNAPSHOT][SAVE] count=%d", count)
    return count


def load_positions(
    as_of: str | None = None, *, include_epoch_mismatches: bool = False,
) -> list[dict]:
    """Return positive positions, optionally surfacing stale-epoch rows as degraded."""
    td = as_of or _today()
    engine = _get_engine_or_none()
    active_epoch = None
    if engine is None:
        rows = [p for p in _MEM_POSITIONS
                if (p.get("as_of") == td or p.get("trade_date") == td)
                and int(p.get("qty", 0)) > 0]
        active_epoch = _active_us_epoch()
    else:
        try:
            with engine.begin() as conn:
                active_epoch = _active_us_epoch(conn)
                sql = "SELECT * FROM us_positions WHERE as_of=:td AND qty>0"
                params = {"td": td}
                if active_epoch and not include_epoch_mismatches:
                    sql += " AND trading_epoch_id=:trading_epoch_id"
                    params["trading_epoch_id"] = active_epoch
                raw = conn.execute(text(sql), params)
                rows = [dict(r._mapping) for r in raw]
        except Exception as exc:
            logger.error("[US_POSITIONS][LOAD][ERROR] %s", exc)
            return []

    enriched = []
    for row in rows:
        r = dict(row)
        meta = r.get("meta") or {}
        if isinstance(meta, str):
            try:
                import json as _json
                meta = _json.loads(meta)
            except Exception:
                meta = {}
        # top-level promote
        r["orderable_qty"] = meta.get("orderable_qty") or r.get("qty", 0)
        r["sellable_qty"] = meta.get("sellable_qty") or r.get("orderable_qty", 0)
        r["holding_qty"] = meta.get("holding_qty") or r.get("qty", 0)
        r["entry_price"] = r.get("avg_cost") or meta.get("entry_price") or 0
        r["current_price_usd"] = r.get("current_px") or 0
        r["entry_price_source"] = meta.get("entry_price_source") or "us_positions_avg_cost"
        r["balance_source"] = meta.get("balance_source") or "us_positions_db"
        for field in (
            "env", "trading_env", "account_id", "account_key", "strategy_owner",
            "sleeve_id", "position_lifecycle_id", "position_cycle_id",
            "opened_at", "opened_trade_date", "opened_at_source",
        ):
            if r.get(field) is None and meta.get(field) is not None:
                r[field] = meta[field]
        epoch_mismatch = bool(
            active_epoch and str(r.get("trading_epoch_id") or "") != str(active_epoch)
        )
        if include_epoch_mismatches and epoch_mismatch:
            r["epoch_visibility_status"] = "STALE_EPOCH_VISIBLE_PROTECTIVE"
            r["lifecycle_identity_status"] = "AMBIGUOUS_OR_MISMATCHED"
            r["sell_management_degraded"] = True
            logger.error(
                "[US_POSITIONS][EPOCH_VISIBILITY] symbol=%s position_epoch=%s active_epoch=%s action=VISIBLE_DEGRADED_NO_REBIND",
                r.get("symbol"), r.get("trading_epoch_id") or "MISSING", active_epoch,
            )
        for field in _US_ENTRY_POLICY_FIELDS:
            if meta.get(field) is not None:
                r[field] = meta[field]
        r["entry_policy_contract_sha256"] = meta.get("entry_policy_contract_sha256")
        r["entry_policy_source"] = meta.get("entry_policy_source")
        enriched.append(r)
    return enriched


# ---------------------------------------------------------------------------
# Query helpers
# ---------------------------------------------------------------------------

def load_today_symbols_sold(trade_date: str | None = None) -> set[str]:
    td = trade_date or _today()
    engine = _get_engine_or_none()
    if engine is None:
        fully_sold_keys = {o.get("client_order_key") for o in _MEM_ORDERS
                           if o.get("trade_date") == td and o.get("side") == "SELL" and o.get("status") == "FILLED"}
        return {f["symbol"] for f in _MEM_FILLS if f.get("trade_date") == td and f.get("side") == "SELL"
                and (not f.get("client_order_key") or f.get("client_order_key") in fully_sold_keys)}
    try:
        with engine.begin() as conn:
            epoch_id = _active_us_epoch(conn)
            if epoch_id:
                sql = """SELECT DISTINCT f.symbol FROM us_fills f LEFT JOIN us_orders o
                    ON o.trade_date=f.trade_date AND o.client_order_key=f.client_order_key
                   AND o.trading_epoch_id=f.trading_epoch_id
                    WHERE f.trade_date=:td AND f.side='SELL'
                      AND f.trading_epoch_id=:epoch_id
                      AND (o.id IS NULL OR o.status='FILLED')"""
                params = {"td": td, "epoch_id": epoch_id}
            else:
                sql = """SELECT DISTINCT f.symbol FROM us_fills f LEFT JOIN us_orders o
                    ON o.trade_date=f.trade_date AND o.client_order_key=f.client_order_key
                    WHERE f.trade_date=:td AND f.side='SELL' AND (o.id IS NULL OR o.status='FILLED')"""
                params = {"td": td}
            rows = conn.execute(text(sql), params)
            return {r[0] for r in rows}
    except Exception as exc:
        logger.error("[US_FILLS][SOLD_TODAY][ERROR] %s", exc)
        return set()


def load_today_order_keys(
    trade_date: str | None = None, *, client_order_key: str | None = None,
) -> set[str]:
    """Existing daily key snapshot, or a fresh exact candidate projection.

    The date and active-epoch scope are identical in both modes. The optional
    projection is for membership-only checks; planning/report callers needing
    the complete daily list must omit it. No order state or claim is changed.
    """
    td = trade_date or _today()
    engine = _get_engine_or_none()
    if engine is None:
        return {o["client_order_key"] for o in _MEM_ORDERS
                if o.get("trade_date") == td and o.get("client_order_key")
                and (client_order_key is None or o["client_order_key"] == client_order_key)}
    try:
        with engine.begin() as conn:
            epoch_id = _active_us_epoch(conn)
            sql = "SELECT DISTINCT client_order_key FROM us_orders WHERE trade_date=:td"
            params = {"td": td}
            if epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = epoch_id
            if client_order_key is not None:
                sql += " AND client_order_key=:client_order_key"
                params["client_order_key"] = client_order_key
            rows = conn.execute(text(sql), params)
            return {r[0] for r in rows}
    except Exception as exc:
        logger.error("[US_ORDERS][KEYS][ERROR] %s", exc)
        return set()


def load_pending_ack_orders(trade_date: str, env: str = "practice") -> list[dict]:
    """ACK 상태이면서 qty_filled=0인 주문 목록 반환.

    ACK reconcile에서 미체결 주문의 fill 여부를 재확인하는 데 사용된다.
    """
    td = trade_date or _today()
    engine = _get_engine_or_none()
    if engine is None:
        return [
            o for o in _MEM_ORDERS
            if o.get("trade_date") == td
            and o.get("status") in ("ACK", "SENT", "PARTIALLY_FILLED")
            and int(o.get("qty_filled", 0) or 0) < int(o.get("qty_requested", 0) or 0)
        ]
    try:
        with engine.begin() as conn:
            epoch_id = _active_us_epoch(conn)
            sql = """
                    SELECT *
                    FROM us_orders
                    WHERE trade_date = :td
                      AND status IN ('ACK', 'SENT', 'PARTIALLY_FILLED')
                      AND COALESCE(qty_filled, 0) < qty_requested
            """
            params = {"td": td}
            if epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = epoch_id
            sql += " ORDER BY created_at ASC"
            rows = conn.execute(text(sql), params)
            return [dict(r._mapping) for r in rows]
    except Exception as exc:
        logger.error("[US_ORDERS][PENDING_ACK][ERROR] %s", exc)
        return []


def load_pending_ack_orders_result(trade_date: str, env: str = "practice") -> dict:
    """Strict pending-attempt query for execution/close integrity.

    Unlike the compatibility list API, a failed DB read cannot mean zero orders.
    Includes broker-open/partially-filled statuses that older ACK-only queries
    missed. Every row remains an individual order attempt.
    """
    td = trade_date or _today()
    open_statuses = (
        "ACK", "SENT", "PARTIALLY_FILLED", "OPEN", "PENDING",
        "WORKING", "ACK_OPEN", "RECONCILE_PENDING", "ACK_DB_FAILED",
        "SUBMITTED",
    )
    engine = _get_engine_or_none()
    if engine is None:
        offline_fixture = bool(
            os.getenv("PYTEST_CURRENT_TEST")
            or os.getenv("US_OFFLINE") == "1"
            or os.getenv("OFFLINE") == "1"
            or str(env or "").lower() in {"test", "offline"}
        )
        if not offline_fixture:
            return {"status": "DB_ERROR", "orders": [],
                    "error": "pending_attempt_db_engine_unavailable"}
        return {"status": "OK", "orders": [
            dict(o) for o in _MEM_ORDERS
            if o.get("trade_date") == td
            and str(o.get("status") or "").upper() in open_statuses
            and int(o.get("qty_filled") or 0) < int(o.get("qty_requested") or o.get("qty") or 0)
        ]}
    try:
        with engine.begin() as conn:
            epoch_id = _active_us_epoch(conn)
            sql = """
                SELECT * FROM us_orders
                WHERE trade_date=:td
                  AND status IN (
                      'ACK','SENT','PARTIALLY_FILLED','OPEN','PENDING',
                      'WORKING','ACK_OPEN','RECONCILE_PENDING','ACK_DB_FAILED',
                      'SUBMITTED'
                  )
                  AND COALESCE(qty_filled, 0) < qty_requested
            """
            params = {"td": td}
            if epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = epoch_id
            sql += " ORDER BY created_at ASC"
            return {"status": "OK", "orders": [
                dict(row) for row in conn.execute(text(sql), params).mappings().all()
            ]}
    except Exception as exc:
        logger.error("[US_ORDERS][PENDING_ATTEMPTS][DB_ERROR] trade_date=%s err=%s", td, exc)
        return {"status": "DB_ERROR", "orders": [], "error": str(exc)}


def _parse_json_meta(value: Any) -> dict:
    if isinstance(value, dict):
        return dict(value)
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
            return dict(parsed) if isinstance(parsed, dict) else {}
        except Exception:
            return {}
    return {}


def _synthetic_reconcile_fill_meta(
    *,
    source: str,
    order_no: str,
    client_order_key: str,
    side: str,
    qty: int,
    avg_price_usd: float,
    base_meta: dict | None,
) -> dict:
    fill_meta = _parse_json_meta(base_meta)
    fill_meta.update({
        "source": source,
        "is_synthetic": True,
        "fill_evidence_type": "BALANCE_DELTA_SYNTHETIC",
        "reconcile_source": source,
        "order_no": order_no,
        "client_order_key": client_order_key,
    })
    cost_basis = _safe_float_meta(fill_meta, [
        "cost_basis_price_usd",
        "pre_sell_avg_cost",
        "pre_sell_cost_basis_price_usd",
    ])
    if side.upper() == "SELL" and cost_basis and cost_basis > 0 and avg_price_usd > 0 and qty > 0:
        realized = (float(avg_price_usd) - float(cost_basis)) * int(qty)
        fill_meta.setdefault("cost_basis_price_usd", float(cost_basis))
        fill_meta.setdefault("cost_basis_source", "pre_sell_position_snapshot")
        fill_meta["realized_pnl_usd"] = round(realized, 4)
        fill_meta["realized_pnl_pct"] = round(((float(avg_price_usd) - float(cost_basis)) / float(cost_basis)) * 100.0, 4)
    return fill_meta


def _actual_reconcile_fill_meta(
    *,
    source: str,
    side: str,
    qty: int,
    avg_price_usd: float,
    base_meta: dict | None,
) -> dict:
    """Enrich authoritative KIS fills with the same SELL cost-basis/PnL truth as synthetic evidence."""
    fill_meta = _parse_json_meta(base_meta)
    fill_meta.update({
        "source": source,
        "is_synthetic": False,
    })
    cost_basis = _safe_float_meta(fill_meta, [
        "cost_basis_price_usd",
        "pre_sell_avg_cost",
        "pre_sell_cost_basis_price_usd",
        "broker_avg_price",
        "avg_cost",
        "entry_price",
    ])
    if side.upper() == "SELL" and cost_basis and cost_basis > 0 and avg_price_usd > 0 and qty > 0:
        realized = (float(avg_price_usd) - float(cost_basis)) * int(qty)
        fill_meta.setdefault("cost_basis_price_usd", float(cost_basis))
        fill_meta.setdefault("cost_basis_source", "pre_sell_position_snapshot")
        fill_meta["realized_pnl_usd"] = round(realized, 4)
        fill_meta["realized_pnl_pct"] = round(((float(avg_price_usd) - float(cost_basis)) / float(cost_basis)) * 100.0, 4)
    return fill_meta


def is_synthetic_fill_meta(meta: Any) -> bool:
    value = _parse_json_meta(meta)
    return bool(value.get("is_synthetic") or value.get("synthetic") or value.get("synthetic_fill")
                or value.get("fill_evidence_type") in {"BALANCE_DELTA_SYNTHETIC", "LEGACY_SYNTHETIC"})


def _safe_float_meta(meta: dict, keys: list[str]) -> float | None:
    for key in keys:
        value = meta.get(key)
        if value in (None, ""):
            continue
        try:
            return float(value)
        except (TypeError, ValueError):
            continue
    nested = meta.get("meta")
    if isinstance(nested, dict):
        for key in keys:
            value = nested.get(key)
            if value in (None, ""):
                continue
            try:
                return float(value)
            except (TypeError, ValueError):
                continue
    return None




# Used only by the singleton Stage4 current-fill stage updates. No hit is
# retained across broker observations, ACK replay, writer generations or dates.
_STAGE4_FILL_ORDER_PROJECTION = ContextVar("stage4_fill_order_projection", default=None)


def _stage4_fill_lookup_key(order_no, client_order_key, symbol, trade_date):
    return (str(trade_date), str(symbol or "").strip().upper(),
            str(order_no or ""), str(client_order_key or ""))


def _stage4_exact_terminal_fill_candidate(rec, trade_date):
    """Only full native cumulative evidence permits the fast exact lookup."""
    if not isinstance(rec, dict):
        return None
    meta = rec.get("meta") or {}
    if not isinstance(meta, dict) or (
            rec.get("fill_evidence_type") != "KIS_ORDER_CUMULATIVE_ACTUAL"
            or meta.get("source_endpoint") != "KIS_INQUIRE_CCNL"
            or meta.get("is_synthetic") is not False):
        return None
    key = _stage4_fill_lookup_key(
        rec.get("order_no"), rec.get("client_order_key") or rec.get("order_key")
        or meta.get("client_order_key"),
        rec.get("symbol") or meta.get("symbol") or rec.get("pdno"), trade_date,
    )
    if (not key[1] or not key[2] or not normalize_us_order_no(key[2])
            or str(rec.get("side") or "").upper() not in {"BUY", "SELL"}
            or str(rec.get("status") or "").upper() in {
                "CANCELLED", "CANCELED", "REJECTED", "FAILED", "EXPIRED",
            }
            or (rec.get("order_no_raw") and str(rec["order_no_raw"]) != key[2])):
        return None
    try:
        qty = Decimal(str(rec.get("cumulative_filled_qty")))
        requested = Decimal(str(rec.get("requested_qty")))
        remaining = Decimal(str(rec.get("remaining_qty")))
        price = Decimal(str(rec.get("avg_price_usd")))
        if (not all(v.is_finite() for v in (qty, requested, remaining, price))
                or qty <= 0 or qty != qty.to_integral_value() or requested != qty
                or remaining != 0 or price <= 0):
            return None
    except (InvalidOperation, TypeError, ValueError):
        return None
    return key, (str(rec["side"]).upper(), qty, price)


def _stage4_project_current_fill_orders(records, *, trade_date, scope):
    """Read one exact account/epoch projection; never infer a missing match.

    The legacy per-fill lookup remains the authority for every incomplete,
    partial, normalized-only, ambiguous, cancelled, corrected or mismatched row.
    A terminal full native fill is the only case where this cycle's read can
    safely be shared by both independent stage-state consumers.
    """
    if (not isinstance(records, list) or not 0 < len(records) <= 64
            or scope.get("env") != "practice" or scope.get("market") != "US"
            or not scope.get("account_id") or not scope.get("trading_epoch_id")):
        return {}
    candidates = {}
    conflicts = set()
    identity_keys = {}

    def identity(key):
        return key[:2] + (normalize_us_order_no(key[2]),)
    for rec in records:
        result = _stage4_exact_terminal_fill_candidate(rec, trade_date)
        if result is None:
            # If another observation in this same payload names this exact
            # key but lacks full proof, never cache the other observation.
            if isinstance(rec, dict):
                meta = rec.get("meta") or {}
                if isinstance(meta, dict):
                    conflicts.add(identity(_stage4_fill_lookup_key(
                        rec.get("order_no"), rec.get("client_order_key")
                        or rec.get("order_key") or meta.get("client_order_key"),
                        rec.get("symbol") or meta.get("symbol") or rec.get("pdno"), trade_date)))
            continue
        key, facts = result
        native = identity(key)
        if key in candidates and candidates[key] != facts:
            conflicts.add(native)
        if native in identity_keys and identity_keys[native] != key:
            conflicts.add(native)
        identity_keys[native] = key
        candidates[key] = facts
    candidates = {key: facts for key, facts in candidates.items()
                  if identity(key) not in conflicts}
    if not candidates:
        return {}
    engine = _get_engine_or_none()
    if engine is None:
        return {}
    try:
        from trader.account_state import get_account_key, resolve_env_name
        env = resolve_env_name()
        account = hashlib.sha256(get_account_key(env=env).encode("utf-8")).hexdigest()
        if env != "practice" or account != scope["account_id"]:
            return {}
        with engine.begin() as conn:
            epoch = _active_us_epoch(conn, required=True)
            if not epoch or str(epoch) != str(scope["trading_epoch_id"]):
                return {}
            # Include all rows in the exact epoch with a matching key, even
            # an unexpected env; excluding one could hide an ambiguity the
            # legacy exact OR lookup would reject. Validate env afterwards.
            rows = conn.execute(text("""
                SELECT trade_date, client_order_key, symbol, exchange, side,
                       qty_requested, qty_filled, avg_price_usd, order_no, status,
                       trading_epoch_id, meta, env, account_id
                FROM us_orders
                WHERE trade_date=:td AND trading_epoch_id=:epoch
                  AND symbol=ANY(:symbols)
                  AND (order_no=ANY(:order_nos) OR client_order_key=ANY(:client_keys))
            """), {
                "td": str(trade_date), "epoch": str(epoch),
                "symbols": sorted({k[1] for k in candidates}),
                "order_nos": sorted({k[2] for k in candidates}),
                # psycopg resolves the empty array without ambiguity from
                # the text column, but never use an empty key as an identity.
                "client_keys": sorted({k[3] for k in candidates if k[3]}),
            }).mappings().all()
        projected = {}
        for key, (side, qty, price) in candidates.items():
            _, sym, on, cok = key
            exact = [dict(row) for row in rows if row["symbol"] == sym and
                     (str(row["order_no"] or "") == on
                      or (cok and str(row["client_order_key"] or "") == cok))]
            if len(exact) != 1:
                continue
            row = exact[0]
            if (str(row.get("order_no") or "") != on
                    or (cok and str(row.get("client_order_key") or "") != cok)
                    or str(row.get("trade_date")) != str(trade_date)
                    or row.get("env") != "practice"
                    or (row.get("account_id") and row["account_id"] != account)
                    or str(row.get("trading_epoch_id") or "") != str(epoch)
                    or row.get("side") != side or row.get("status") != "FILLED"):
                continue
            order_meta = _parse_json_meta(row.get("meta"))
            if (order_meta.get("broker_account_hash")
                    and order_meta["broker_account_hash"] != account):
                continue
            try:
                if (Decimal(str(row["qty_requested"])) != qty
                        or Decimal(str(row["qty_filled"])) != qty
                        or Decimal(str(row["avg_price_usd"])) != price):
                    continue
            except (InvalidOperation, TypeError, ValueError):
                continue
            # Return precisely the legacy projection; env/account served as
            # additional safety checks and are not part of its result.
            row.pop("env", None)
            row.pop("account_id", None)
            projected[key] = row
        return projected
    except Exception as exc:
        logger.warning("[US_STAGE4][FILL_ORDER_PROJECTION_FALLBACK] type=%s",
                       type(exc).__name__)
        return {}


@contextmanager
def stage4_current_fill_order_projection(records, *, trade_date, scope):
    projected = _stage4_project_current_fill_orders(records, trade_date=trade_date, scope=scope)
    token = _STAGE4_FILL_ORDER_PROJECTION.set(projected)
    try:
        yield
    finally:
        _STAGE4_FILL_ORDER_PROJECTION.reset(token)


def load_us_order_for_fill(
    *,
    order_no: str | None,
    client_order_key: str | None,
    symbol: str,
    trade_date: str,
    _include_original_scope: bool = False,
) -> dict:
    """Resolve original us_orders row for a KIS fill using order_no/client key."""
    sym = str(symbol or "").strip().upper()
    td = str(trade_date)
    on = str(order_no or "")
    on_norm = normalize_us_order_no(on)
    cok = str(client_order_key or "")
    projected = _STAGE4_FILL_ORDER_PROJECTION.get()
    if projected:
        cached = projected.get(_stage4_fill_lookup_key(on, cok, sym, td))
        if cached is not None and not _include_original_scope:
            return deepcopy(cached)
    engine = _get_engine_or_none()
    if engine is None:
        matches = []
        for o in _MEM_ORDERS:
            if str(o.get("trade_date") or td) != td:
                continue
            if sym and str(o.get("symbol") or "").upper() != sym:
                continue
            order_no_match = on and (
                str(o.get("order_no") or "") == on
                or normalize_us_order_no(o.get("order_no")) == on_norm
                or normalize_us_order_no(_parse_json_meta(o.get("meta")).get("order_no_norm")) == on_norm
            )
            if order_no_match or (cok and str(o.get("client_order_key") or "") == cok):
                matches.append(o)
        return dict(matches[0]) if len(matches) == 1 else {}
    try:
        with engine.begin() as conn:
            # Exact lookup remains the fast path.  Bound it to the active
            # account generation so reused broker order numbers cannot attach
            # a new fill to a legacy order.
            epoch_id = _active_us_epoch(conn)
            epoch_clause = " AND trading_epoch_id=:epoch_id" if epoch_id else ""
            epoch_params = {"epoch_id": epoch_id} if epoch_id else {}
            epoch_select = ", trading_epoch_id" if epoch_id else ""
            if _include_original_scope and epoch_id:
                epoch_select += """
                    ,to_jsonb(us_orders)->>'account_id' AS account_id
                    ,to_jsonb(us_orders)->>'portfolio_epoch_id' AS portfolio_epoch_id
                    ,to_jsonb(us_orders)->>'position_cycle_id' AS position_cycle_id"""
            rows = conn.execute(text("""
                SELECT trade_date, client_order_key, symbol, exchange, side,
                       qty_requested, qty_filled, avg_price_usd, order_no, status""" + epoch_select + """, meta
                FROM us_orders
                WHERE trade_date = :td AND symbol = :symbol
                  AND ((:order_no <> '' AND order_no = :order_no)
                       OR (:cok <> '' AND client_order_key = :cok))
            """ + epoch_clause + """
                ORDER BY updated_at DESC NULLS LAST, created_at DESC NULLS LAST
            """), {"td": td, "symbol": sym, "order_no": on, "cok": cok, **epoch_params}).mappings().all()
            if len(rows) == 1:
                return dict(rows[0])
            if len(rows) > 1:
                return {}
            if not on_norm:
                return {}
            candidates = conn.execute(text("""
                SELECT trade_date, client_order_key, symbol, exchange, side,
                       qty_requested, qty_filled, avg_price_usd, order_no, status""" + epoch_select + """, meta
                FROM us_orders WHERE trade_date=:td AND symbol=:symbol
            """ + epoch_clause + """
                ORDER BY updated_at DESC NULLS LAST, created_at DESC NULLS LAST
            """), {"td": td, "symbol": sym, **epoch_params}).mappings().all()
            normalized_matches = []
            for candidate in candidates:
                candidate_dict = dict(candidate)
                meta = _parse_json_meta(candidate_dict.get("meta"))
                if normalize_us_order_no(candidate_dict.get("order_no")) == on_norm or normalize_us_order_no(meta.get("order_no_norm")) == on_norm:
                    normalized_matches.append(candidate_dict)
            return normalized_matches[0] if len(normalized_matches) == 1 else {}
    except Exception as exc:
        logger.warning("[US_ORDER][LOAD_FOR_FILL_WARN] symbol=%s order_no=%s cok=%s err=%s", sym, on, cok, exc)
        return {}

def _supersede_synthetic_fills_for_actual(
    *,
    trade_date: str,
    order_no: str,
    client_order_key: str,
    cumulative: int,
    conn: Any | None = None,
    trading_epoch_id: str | None = None,
) -> dict:
    """Deactivate synthetic cumulative evidence once KIS actual evidence arrives.

    When ``conn`` is provided, the caller's open transaction is used so order
    update, synthetic deactivation and actual insert commit/rollback together.
    """
    now_utc = datetime.now(timezone.utc).isoformat()
    result = {"superseded": 0, "conflict": 0, "active_synthetic_cumulative": 0}
    if conn is None:
        for f in _MEM_FILLS:
            if str(f.get("trade_date") or "") != trade_date:
                continue
            if order_no:
                if str(f.get("order_no") or "") != order_no:
                    continue
            elif client_order_key and str(f.get("client_order_key") or "") != client_order_key:
                continue
            meta = f.get("meta") if isinstance(f.get("meta"), dict) else {}
            if not is_synthetic_fill_meta(meta) or meta.get("accounting_active") is False:
                continue
            synth_cum = int(meta.get("cumulative_filled_qty") or f.get("cumulative_filled_qty") or f.get("qty") or 0)
            result["active_synthetic_cumulative"] = max(result["active_synthetic_cumulative"], synth_cum)
            if cumulative >= synth_cum:
                meta.update({"superseded_by_kis_actual": True, "superseded_at": now_utc, "accounting_active": False})
                f["meta"] = meta; result["superseded"] += 1
            else:
                result["conflict"] += 1
        return result
    if trading_epoch_id is None:
        trading_epoch_id = _active_us_epoch(conn)
    epoch_clause = " AND trading_epoch_id=:trading_epoch_id" if trading_epoch_id else ""
    epoch_params = {"trading_epoch_id": trading_epoch_id} if trading_epoch_id else {}
    rows = conn.execute(text("""SELECT id, qty, meta FROM us_fills WHERE trade_date=:td
        AND (:order_no='' OR order_no=:order_no) AND (:cok='' OR client_order_key=:cok)
    """ + epoch_clause + """
        AND COALESCE((meta->>'is_synthetic')::boolean,(meta->>'synthetic')::boolean,(meta->>'synthetic_fill')::boolean,false)
        AND COALESCE((meta->>'accounting_active')::boolean,true)"""),
        {"td": trade_date, "order_no": order_no, "cok": client_order_key, **epoch_params}).mappings().all()
    for row in rows:
        meta = _parse_json_meta(row.get("meta"))
        synth_cum = int(meta.get("cumulative_filled_qty") or row.get("qty") or 0)
        result["active_synthetic_cumulative"] = max(result["active_synthetic_cumulative"], synth_cum)
        if cumulative >= synth_cum:
            meta.update({"superseded_by_kis_actual": True, "superseded_at": now_utc, "accounting_active": False})
            result["superseded"] += 1
            conn.execute(text("UPDATE us_fills SET meta=CAST(:meta AS jsonb) WHERE id=:id"), {"meta": _json_param(meta), "id": row["id"]})
        else:
            result["conflict"] += 1
    return result


def _active_fill_cumulatives_for_order(
    *,
    trade_date: str,
    order_no: str,
    client_order_key: str,
    symbol: str = "",
    side: str = "",
    conn: Any | None = None,
    trading_epoch_id: str | None = None,
) -> dict:
    result = {"actual": 0, "synthetic": 0, "actual_individual": 0}
    if conn is None:
        for f in _MEM_FILLS:
            if str(f.get("trade_date") or "") != trade_date:
                continue
            if order_no:
                if str(f.get("order_no") or "") != order_no:
                    continue
                if symbol and str(f.get("symbol") or "").upper() != str(symbol).upper():
                    continue
                if side and str(f.get("side") or "").upper() != str(side).upper():
                    continue
            elif client_order_key and str(f.get("client_order_key") or "") != client_order_key:
                continue
            meta = f.get("meta") if isinstance(f.get("meta"), dict) else {}
            if meta.get("accounting_active") is False:
                continue
            cum = int(meta.get("cumulative_filled_qty") or f.get("cumulative_filled_qty") or f.get("qty") or 0)
            if is_synthetic_fill_meta(meta):
                result["synthetic"] = max(result["synthetic"], cum)
            else:
                result["actual"] = max(result["actual"], cum)
                evidence = str(meta.get("fill_evidence_type") or "")
                if _is_kis_execution_evidence(evidence):
                    result["actual_individual"] += int(f.get("qty") or 0)
        return result
    if trading_epoch_id is None:
        trading_epoch_id = _active_us_epoch(conn)
    epoch_clause = " AND trading_epoch_id=:trading_epoch_id" if trading_epoch_id else ""
    epoch_params = {"trading_epoch_id": trading_epoch_id} if trading_epoch_id else {}
    if order_no:
        rows = conn.execute(text("""SELECT qty, meta FROM us_fills WHERE trade_date=:td
            AND order_no=:order_no
            AND (:symbol='' OR symbol=:symbol)
            AND (:side='' OR side=:side)
        """ + epoch_clause + """
            AND COALESCE((meta->>'accounting_active')::boolean,true)"""),
            {"td": trade_date, "order_no": order_no, "symbol": str(symbol).upper(),
             "side": str(side).upper(), **epoch_params}).mappings().all()
    else:
        rows = conn.execute(text("""SELECT qty, meta FROM us_fills WHERE trade_date=:td
            AND client_order_key=:cok
        """ + epoch_clause + """
            AND COALESCE((meta->>'accounting_active')::boolean,true)"""),
            {"td": trade_date, "cok": client_order_key, **epoch_params}).mappings().all()
    for row in rows:
        meta = _parse_json_meta(row.get("meta"))
        cum = int(meta.get("cumulative_filled_qty") or row.get("qty") or 0)
        if is_synthetic_fill_meta(meta):
            result["synthetic"] = max(result["synthetic"], cum)
        else:
            result["actual"] = max(result["actual"], cum)
            evidence = str(meta.get("fill_evidence_type") or "")
            if _is_kis_execution_evidence(evidence):
                result["actual_individual"] += int(row.get("qty") or 0)
    return result


def _record_actual_fill_execution_claim(
    order_meta: dict, *, cumulative_qty: int, requested_qty: int, evidence: str,
    _conn: Any = None,
    _verified_us_terminal_sell_scope: Any = None,
) -> str | None:
    if not _is_kis_order_cumulative_evidence(evidence):
        return None
    action_key = str(order_meta.get("execution_action_key") or "")
    attempt_id = str(order_meta.get("submit_attempt_id") or "")
    if not action_key or not attempt_id:
        return None
    try:
        optional_scope = ({"_verified_us_terminal_sell_scope":_verified_us_terminal_sell_scope}
                          if _verified_us_terminal_sell_scope is not None else {})
        record_execution_action_observation_by_key(
            action_key,
            attempt_id=attempt_id,
            state="FILLED" if cumulative_qty >= requested_qty else "PARTIALLY_FILLED",
            cumulative_filled_qty=cumulative_qty,
            authoritative=True,
            _conn=_conn, **optional_scope,
        )
        return None
    except Exception as exc:
        logger.exception(
            "[US_ORDER][EXECUTION_CLAIM][FILL_UPDATE_FAILED] action_key=%s",
            action_key,
        )
        return str(exc)


def _append_us_committed_fill_event(
    *, conn: Any, trade_date: str, symbol: str, side: str,
    client_order_key: str, broker_order_no: str, quantity: int,
    requested: int, order_meta: dict, source: str,
) -> None:
    """Atomic outbox entry written in SAME transaction as economic settlement.

    The row is invisible until the caller's order/fill/TP/Claim transaction
    commits. Close replay may append an older journal event afterward but
    cannot remove this first current-fill-committed proof. Cumulative
    observations are idempotent by exact order/account/cycle/quantity.
    """
    if quantity < 1 or requested < quantity:
        raise RuntimeError("US_FILL_COMMIT_EVENT_INVALID_QUANTITY")
    verified_attempt = str(order_meta.get("submit_attempt_id") or "").strip()
    if not verified_attempt:
        # P15: historical/Legacy KIS fills have no original durable Attempt.
        # Their *economic* settlement remains valid; never create a false
        # Attempt ID or fail monetary reconciliation for a new event schema.
        logger.warning(
            "[US_FILL_COMMIT][LEGACY_ATTEMPT_UNAVAILABLE] trade_date=%s "
            "symbol=%s side=%s event=NOT_EMITTED settlement=CONTINUE",
            trade_date, symbol, side,
        )
        return
    import uuid
    from datetime import datetime, timezone
    from trader.us.utils.order_no import normalize_us_order_no
    epoch = str(order_meta.get("trading_epoch_id") or "")
    portfolio = str(order_meta.get("portfolio_epoch_id") or "")
    cycle = str(order_meta.get("position_cycle_id") or "")
    account = str(order_meta.get("broker_account_hash") or "")
    action = "|".join((
        "us-fill-commit-v3", trade_date, account, epoch, portfolio, cycle,
        client_order_key, normalize_us_order_no(broker_order_no),
        symbol, side, str(quantity),
    ))
    event_type = "ORDER_FILLED" if quantity == requested else "ORDER_PARTIALLY_FILLED"
    event = {
        "event_id": str(uuid.uuid5(uuid.NAMESPACE_URL, action)),
        "trade_date": trade_date,
        "event_type": event_type,
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "session": "settlement",
        "session_run_id": "",
        "tick_id": "atomic-fill-settlement",
        "trading_epoch_id": epoch or None,
        "client_order_key": client_order_key,
        "submit_attempt_id": verified_attempt,
        "symbol": symbol,
        "side": side,
        "requested_qty": requested,
        "raw_broker_order_no": broker_order_no,
        "canonical_broker_order_no": normalize_us_order_no(broker_order_no),
        "position_lifecycle_id": str(order_meta.get("position_lifecycle_id") or "") or None,
        "profit_capture_stage": str(order_meta.get("profit_capture_stage") or "") or None,
        "cumulative_filled_qty": quantity,
        "broker_account_hash": account or None,
        "portfolio_epoch_id": portfolio or None,
        "position_cycle_id": cycle or None,
        "payload": {
            "source": source,
            "settlement_atomic": True,
            "economic_state_committed_visibility": "POSTGRES_TRANSACTION_COMMIT",
            # Schema requires a NOT NULL attempt-id text. An empty string
            # explicitly means no original submit attempt was proven; do NOT
            # synthesize a broker attempt or assign an unrelated claim.
            "submit_attempt_provenance": (
                "ORIGINAL_VERIFIED" if order_meta.get("submit_attempt_id")
                else "UNVERIFIED_LEGACY"
            ),
            "broker_execution_time_status": str(
                order_meta.get("broker_execution_time_status") or "UNKNOWN"),
            "trading_epoch_id": epoch or None,
            "broker_account_hash": account or None,
            "portfolio_epoch_id": portfolio or None,
            "position_cycle_id": cycle or None,
        },
        "idempotency_key": str(uuid.uuid5(
            uuid.NAMESPACE_URL, action + "|atomic-commit-event")),
    }
    # A failed event write rolls the whole monetary settlement back; it can
    # NEVER publish a successful fill event ahead of a failed balance/Claim.
    if not append_us_order_event(event, _conn=conn):
        raise RuntimeError("US_FILL_COMMIT_OUTBOX_UNAVAILABLE")


def mark_order_filled_by_reconcile(
    *, order_no: str, client_order_key: str, symbol: str | None = None,
    side: str | None = None, filled_qty: int, avg_price_usd: float,
    source: str = "balance_reconcile", trade_date: str | None = None,
    meta: dict | None = None, requested_qty: int | None = None,
    cumulative_filled_qty: int | None = None, evidence_type: str | None = None,
    _conn: Any = None, _skip_claim_update: bool = False,
) -> dict:
    """Strictly update exactly one order and create at most one synthetic fill."""
    from datetime import datetime, timezone
    from trader.us.execution.reconcile import validate_reconcile_identity
    td = str(trade_date or "").strip()
    on, cok = str(order_no or "").strip(), str(client_order_key or "").strip()
    sym, side_u = str(symbol or "").strip().upper(), str(side or "").strip().upper()
    qty, price = int(filled_qty or 0), float(avg_price_usd or 0)
    if not td:
        return {"status": "RECONCILE_TRADE_DATE_REQUIRED"}
    if not on and not cok:
        return {"status": "RECONCILE_ORDER_IDENTITY_REQUIRED"}
    if qty <= 0:
        return {"status": "RECONCILE_QTY_EVIDENCE_MISSING"}
    now_utc = datetime.now(timezone.utc).isoformat()
    engine = _get_engine_or_none()
    if engine is None:
        matches = [o for o in _MEM_ORDERS if str(o.get("trade_date") or "") == td and
                   ((on and normalize_us_order_no(o.get("order_no")) == normalize_us_order_no(on)) or
                    (cok and str(o.get("client_order_key") or "") == cok))]
        check = validate_reconcile_identity(trade_date=td, order_no=on, client_order_key=cok,
                                            requested_symbol=sym, requested_side=side_u, matches=matches)
        if check["status"] != "OK": return check
        order = check["order"]
        # All subsequent accounting uses the persisted raw representation so a
        # replay with unpadded KIS order_no updates the original ACK row/fill.
        on = str(order.get("order_no") or on)
        requested = int(requested_qty or order.get("qty_requested") or qty)
        previous = int(order.get("qty_filled") or 0)
        observed_cumulative = int(cumulative_filled_qty if cumulative_filled_qty is not None else qty)
        evidence = evidence_type or ("KIS_ORDER_CUMULATIVE_ACTUAL" if source in {"fills_by_order_no", "journal_replay_kis_fill"} else "BALANCE_DELTA_SYNTHETIC")
        synthetic = evidence in {"BALANCE_DELTA_SYNTHETIC", "LEGACY_SYNTHETIC"}
        active = _active_fill_cumulatives_for_order(trade_date=td, order_no=on, client_order_key=cok or order.get("client_order_key") or "", symbol=sym, side=side_u)
        if not synthetic and _is_kis_order_cumulative_evidence(evidence) and observed_cumulative < int(active.get("actual", 0) or 0):
            return {"status": "EVIDENCE_QUANTITY_REGRESSION", "requires_reconcile": True, "retry_order": False,
                    "observed_actual_cumulative": observed_cumulative, "previous_actual_cumulative": int(active.get("actual", 0) or 0), "entry_fence": True}
        if not synthetic and int(active.get("actual_individual", 0) or 0) > 0 and observed_cumulative != int(active.get("actual_individual", 0) or 0):
            return {"status": "FILL_ACCOUNTING_INVARIANT_FAILED", "retry_order": False, "entry_fence": True,
                    "order_cumulative": observed_cumulative, "execution_actual_qty": int(active.get("actual_individual", 0) or 0)}
        if not synthetic and observed_cumulative < int(active.get("synthetic", 0) or 0):
            return {"status": "EVIDENCE_QUANTITY_CONFLICT", "requires_reconcile": True, "retry_order": False,
                    "observed_actual_cumulative": observed_cumulative, "synthetic_cumulative": int(active.get("synthetic", 0) or 0)}
        cumulative = max(previous, min(observed_cumulative, requested))
        remaining = max(0, requested - cumulative)
        status = "ACK" if cumulative <= 0 else "PARTIALLY_FILLED" if remaining else "FILLED"
        from trader.us.position_contract_provenance import merge_original_order_contract_metadata
        from trader.us.execution.broker_clock_provenance import retain_original_broker_order_clock
        source_meta = _parse_json_meta(order.get("meta"))
        incoming_meta = retain_original_broker_order_clock(source_meta, meta or {})
        try:
            preserved_meta = merge_original_order_contract_metadata(
                source_meta, incoming_meta,
            )
        except ValueError as exc:
            return {"status": "FILL_ORIGINAL_CONTRACT_CONFLICT", "reason": str(exc),
                    "retry_order": False, "entry_fence": True, "requires_reconcile": True}
        order_meta = {**preserved_meta, "remaining_qty": remaining,
                      "fill_evidence_type": evidence, "is_synthetic": synthetic}
        if _is_kis_order_cumulative_evidence(evidence):
            order_meta["broker_execution_time_status"] = "UNKNOWN_KIS_ORDER_CUMULATIVE"
            order_meta["broker_executed_at"] = None
            order_meta["broker_observed_at"] = now_utc
        promotion = {"superseded": 0, "conflict": 0}
        if not synthetic:
            promotion = _supersede_synthetic_fills_for_actual(trade_date=td, order_no=on, client_order_key=cok or order.get("client_order_key") or "", cumulative=observed_cumulative)
        order.update({"status": status, "qty_filled": cumulative, "avg_price_usd": price,
                      "order_no": order.get("order_no") or on,
                      "updated_at": now_utc, "meta": order_meta})
        if not synthetic and _is_kis_order_cumulative_evidence(evidence):
            for f in _MEM_FILLS:
                if str(f.get("trade_date") or "") == td and on and str(f.get("order_no") or "") == on and str(f.get("symbol") or "").upper() == sym and str(f.get("side") or "").upper() == side_u and not is_synthetic_fill_meta(f.get("meta")):
                    f_meta = f.get("meta") if isinstance(f.get("meta"), dict) else {}
                    if _is_kis_order_cumulative_evidence(str(f_meta.get("fill_evidence_type") or f.get("fill_evidence_type") or "")):
                        f["client_order_key"] = cok or order.get("client_order_key") or f.get("client_order_key")
                        f["qty"] = observed_cumulative
                        f["price_usd"] = price
                        f_meta = _actual_reconcile_fill_meta(
                            source=source, side=side_u, qty=observed_cumulative,
                            avg_price_usd=price, base_meta=f_meta,
                        )
                        f_meta.update({"cumulative_filled_qty": observed_cumulative, "remaining_qty": remaining, "requested_qty": requested, "observed_at": now_utc})
                        f["meta"] = f_meta
        actual_exists = any(str(f.get("trade_date") or "") == td and on and str(f.get("order_no") or "") == on
                            and not is_synthetic_fill_meta(f.get("meta")) and int(((f.get("meta") or {}) if isinstance(f.get("meta"), dict) else {}).get("cumulative_filled_qty") or f.get("cumulative_filled_qty") or 0) == observed_cumulative for f in _MEM_FILLS)
        delta_base = int(active.get("synthetic" if synthetic else "actual", 0) or 0)
        delta = max(0, observed_cumulative - delta_base)
        fill_delta = (
            observed_cumulative
            if not synthetic and _is_kis_order_cumulative_evidence(evidence)
            else delta
        )
        if not synthetic and int(active.get("actual_individual", 0) or 0) > 0:
            fill_delta = 0
        if fill_delta and not actual_exists:
            fill_meta = (_actual_reconcile_fill_meta(source=source, side=side_u, qty=fill_delta,
                         avg_price_usd=price, base_meta={**order_meta, "fill_evidence_type": evidence})
                         if not synthetic else _synthetic_reconcile_fill_meta(source=source, order_no=on,
                             client_order_key=cok, side=side_u, qty=fill_delta, avg_price_usd=price, base_meta=order_meta))
            fill_meta["cumulative_filled_qty"] = observed_cumulative
            fill_meta["fill_evidence_type"] = evidence
            fill_meta["is_synthetic"] = synthetic
            save_fills([{"trade_date": td, "symbol": sym, "exchange": order.get("exchange") or "NASDAQ",
                         "side": side_u, "qty": fill_delta, "price_usd": price, "order_no": on,
                         "client_order_key": cok or order.get("client_order_key"),
                         "filled_at": None if _is_kis_order_cumulative_evidence(evidence) else now_utc,
                         "cumulative_filled_qty": observed_cumulative, "fill_evidence_type": evidence,
                         "_already_reconciled": True, "meta": fill_meta}], trade_date=td)
        result = {"status": "OK", "order_status": status, "qty_filled": cumulative,
                  "remaining_qty": remaining, "synthetic_fill_created": bool(delta and synthetic and not actual_exists),
                  "synthetic_superseded_count": int(promotion.get("superseded", 0)),
                  "evidence_quantity_conflict_count": int(promotion.get("conflict", 0))}
        invariant = verify_order_fill_accounting(trade_date=td, order_no=on)
        if invariant.get("status") != "OK":
            return invariant
        result["fill_accounting"] = invariant
        if side_u == "SELL" and order_meta.get("profit_capture_stage"):
            from trader.us.profit_capture import sync_profit_capture_stage_from_order
            sync_profit_capture_stage_from_order(
                trade_date=td, symbol=sym,
                position_lifecycle_id=str(order_meta.get("position_lifecycle_id") or ""),
                order_meta=order_meta,
                client_order_key=cok or str(order.get("client_order_key") or ""),
                broker_order_no=on, profit_capture_stage=str(order_meta.get("profit_capture_stage")),
                order_status=status, evidence_type=evidence, filled_qty=cumulative, requested_qty=requested,
            )
        claim_error = _record_actual_fill_execution_claim(
            order_meta, cumulative_qty=cumulative, requested_qty=requested, evidence=evidence,
        )
        if claim_error:
            return {
                **result,
                "status": "EXECUTION_CLAIM_UPDATE_FAILED",
                "execution_claim_update_error": claim_error,
                "requires_reconcile": True,
                "retry_order": False,
            }
        return result
    try:
        if _conn is None:
            with engine.begin() as conn:
                return mark_order_filled_by_reconcile(
                    order_no=order_no, client_order_key=client_order_key,
                    symbol=symbol, side=side, filled_qty=filled_qty,
                    avg_price_usd=avg_price_usd, source=source,
                    trade_date=trade_date, meta=meta, requested_qty=requested_qty,
                    cumulative_filled_qty=cumulative_filled_qty, evidence_type=evidence_type,
                    _conn=conn, _skip_claim_update=_skip_claim_update,
                )
        conn = _conn
        active_epoch_id = _active_us_epoch(conn)
        epoch_select = ", trading_epoch_id" if active_epoch_id else ""
        epoch_clause = " AND trading_epoch_id=:active_epoch_id" if active_epoch_id else ""
        order_params = {"td": td, "order_no": on, "cok": cok, "symbol": sym}
        if active_epoch_id:
            order_params["active_epoch_id"] = active_epoch_id
        rows = conn.execute(text("""
            SELECT id, trade_date, client_order_key, symbol, exchange, side, order_no, meta,
                   to_jsonb(us_orders)->>'account_id' AS account_id,
                   to_jsonb(us_orders)->>'portfolio_epoch_id' AS portfolio_epoch_id,
                   to_jsonb(us_orders)->>'position_cycle_id' AS position_cycle_id,
                   qty_requested, qty_filled""" + epoch_select + """
            FROM us_orders WHERE trade_date=:td AND
              ((:order_no <> '' AND order_no=:order_no) OR
               (:cok <> '' AND client_order_key=:cok)
               OR (:order_no <> '' AND symbol=:symbol))
        """ + epoch_clause + " FOR UPDATE"), order_params).mappings().all()
        matches = [dict(row) for row in rows if
                   (cok and str(row.get("client_order_key") or "") == cok)
                   or (on and normalize_us_order_no(row.get("order_no")) == normalize_us_order_no(on))]
        check = validate_reconcile_identity(trade_date=td, order_no=on, client_order_key=cok,
                                            requested_symbol=sym, requested_side=side_u, matches=matches)
        if check["status"] != "OK": return check
        order = check["order"]
        order_epoch_id = _assert_us_order_epoch(order, active_epoch_id)
        on = str(order.get("order_no") or on)
        requested = int(requested_qty or order.get("qty_requested") or qty)
        previous = int(order.get("qty_filled") or 0)
        observed_cumulative = int(cumulative_filled_qty if cumulative_filled_qty is not None else qty)
        evidence = evidence_type or ("KIS_ORDER_CUMULATIVE_ACTUAL" if source in {"fills_by_order_no", "journal_replay_kis_fill"} else "BALANCE_DELTA_SYNTHETIC")
        synthetic = evidence in {"BALANCE_DELTA_SYNTHETIC", "LEGACY_SYNTHETIC"}
        resolved_client_order_key = cok or order["client_order_key"] or ""
        active = _active_fill_cumulatives_for_order(
            trade_date=td,
            order_no=on,
            client_order_key=resolved_client_order_key,
            symbol=sym,
            side=side_u,
            conn=conn,
            trading_epoch_id=order_epoch_id,
        )
        if not synthetic and observed_cumulative > requested:
            return {"status": "EVIDENCE_QUANTITY_OVERFLOW", "requires_reconcile": True, "retry_order": False,
                    "observed_actual_cumulative": observed_cumulative, "requested_qty": requested, "entry_fence": True}
        if not synthetic and _is_kis_order_cumulative_evidence(evidence) and observed_cumulative < int(active.get("actual", 0) or 0):
            return {"status": "EVIDENCE_QUANTITY_REGRESSION", "requires_reconcile": True, "retry_order": False,
                    "observed_actual_cumulative": observed_cumulative, "previous_actual_cumulative": int(active.get("actual", 0) or 0), "entry_fence": True}
        if not synthetic and int(active.get("actual_individual", 0) or 0) > 0 and observed_cumulative != int(active.get("actual_individual", 0) or 0):
            return {"status": "FILL_ACCOUNTING_INVARIANT_FAILED", "retry_order": False, "entry_fence": True,
                    "order_cumulative": observed_cumulative, "execution_actual_qty": int(active.get("actual_individual", 0) or 0)}
        if not synthetic and observed_cumulative < int(active.get("synthetic", 0) or 0):
            return {"status": "EVIDENCE_QUANTITY_CONFLICT", "requires_reconcile": True, "retry_order": False,
                    "observed_actual_cumulative": observed_cumulative, "synthetic_cumulative": int(active.get("synthetic", 0) or 0)}
        cumulative = max(previous, min(observed_cumulative, requested))
        remaining = max(0, requested - cumulative)
        status = "ACK" if cumulative <= 0 else "PARTIALLY_FILLED" if remaining else "FILLED"
        # The broker reconciliation payload is evidence about execution,
        # never authority to replace the submitted order's durable Claim.
        # In particular, a SELL fill can reference an original BUY contract,
        # but must NOT inherit that BUY's execution_action_key/attempt_id.
        source_meta = _parse_json_meta(order.get("meta"))
        from trader.us.execution.broker_clock_provenance import retain_original_broker_order_clock
        incoming_meta = retain_original_broker_order_clock(source_meta, meta or {})
        for immutable_key in ("execution_action_key", "submit_attempt_id"):
            original_value = str(source_meta.get(immutable_key) or "")
            incoming_value = str(incoming_meta.get(immutable_key) or "")
            if incoming_value and incoming_value != original_value:
                raise FillAccountingInvariantError({
                    "status": "FILL_EXECUTION_CLAIM_IDENTITY_CONFLICT",
                    "field": immutable_key, "retry_order": False,
                    "entry_fence": True,
                })
        from trader.us.position_contract_provenance import merge_original_order_contract_metadata
        try:
            preserved_meta = merge_original_order_contract_metadata(source_meta, incoming_meta)
        except ValueError as exc:
            raise FillAccountingInvariantError({
                "status": "FILL_ORIGINAL_CONTRACT_CONFLICT", "reason": str(exc),
                "retry_order": False, "entry_fence": True, "requires_reconcile": True,
            }) from exc
        merged = {
            **preserved_meta,
            "remaining_qty": remaining,
            "fill_evidence_type": evidence,
            "is_synthetic": synthetic,
        }
        if _is_kis_order_cumulative_evidence(evidence):
            merged["broker_execution_time_status"] = "UNKNOWN_KIS_ORDER_CUMULATIVE"
            merged["broker_executed_at"] = None
            merged["broker_observed_at"] = now_utc
        if order_epoch_id:
            merged["trading_epoch_id"] = order_epoch_id
        # Validate immutable original BUY scope before modifying order/fill.
        source_meta = _parse_json_meta(order.get("meta"))
        original_scope = {}
        # Current native standard receipts whose original metadata declares
        # portfolio/cycle are scoped facts. A missing typed portfolio must
        # not disable the original-scope test. Truly unscoped historical
        # legacy evidence retains its existing separately fenced path.
        native_declares_scope = (source == "save_fills_kis_actual"
            and _is_kis_order_cumulative_evidence(evidence)
            and os.getenv("WSL_RUN_MARKET", "").upper() == "US"
            and os.getenv("KIS_ENV") == "practice"
            and (source_meta.get("portfolio_epoch_id") or source_meta.get("position_cycle_id")))
        if (order_epoch_id and (order.get("portfolio_epoch_id") or native_declares_scope)
                and str(source_meta.get("strategy_owner") or "").upper() == "US_STANDARD"):
            original_scope = {
                "account_id": str(order.get("account_id") or ""),
                "portfolio_epoch_id": str(order.get("portfolio_epoch_id") or ""),
                "position_cycle_id": str(order.get("position_cycle_id") or ""),
                "trading_epoch_id": str(order_epoch_id),
            }
            proof_pairs = (
                ("broker_account_hash", "account_id"),
                ("portfolio_epoch_id", "portfolio_epoch_id"),
                ("position_cycle_id", "position_cycle_id"),
                ("position_lifecycle_id", "position_cycle_id"),
            )
            if (not all(original_scope.values())
                    or any(str(merged.get(k) or "") != original_scope[v]
                           or str(source_meta.get(k) or "") != original_scope[v]
                           for k, v in proof_pairs)
                    or str(merged.get("trading_epoch_id") or "") != str(order_epoch_id)):
                raise FillAccountingInvariantError({
                    "status": "FILL_ORIGINAL_SCOPE_CONFLICT",
                    "retry_order": False, "entry_fence": True,
                })
        promotion = {"superseded": 0, "conflict": 0}
        if not synthetic:
            promotion = _supersede_synthetic_fills_for_actual(
                trade_date=td,
                order_no=on,
                client_order_key=resolved_client_order_key,
                cumulative=observed_cumulative,
                conn=conn,
                trading_epoch_id=order_epoch_id,
            )
        update_params = {
            "status": status,
            "qty": cumulative,
            "price": price,
            "meta": _json_param(merged),
            "ts": now_utc,
            "id": order["id"],
            "trading_epoch_id": order_epoch_id,
        }
        update_sql = """UPDATE us_orders SET status = :status, qty_filled = :qty,
            avg_price_usd = :price, meta = CAST(:meta AS jsonb), updated_at = :ts
            WHERE id = :id"""
        if order_epoch_id:
            update_sql += " AND trading_epoch_id=:trading_epoch_id"
        conn.execute(text(update_sql), update_params)
        if not synthetic and _is_kis_order_cumulative_evidence(evidence):
            _cost_basis = _safe_float_meta(merged, [
                "cost_basis_price_usd", "pre_sell_avg_cost", "pre_sell_cost_basis_price_usd",
                "broker_avg_price", "avg_cost", "entry_price",
            ])
            _realized_pnl = None
            _realized_pct = None
            if side_u == "SELL" and _cost_basis and _cost_basis > 0 and price > 0:
                _realized_pnl = round((float(price) - float(_cost_basis)) * int(observed_cumulative), 4)
                _realized_pct = round(((float(price) - float(_cost_basis)) / float(_cost_basis)) * 100.0, 4)
            mark_params = {
                "qty": observed_cumulative, "price": price, "cok": resolved_client_order_key,
                "remaining": remaining, "requested": requested, "ts": now_utc,
                "avg_cost_at_sell": _cost_basis,
                "realized_pnl_usd": _realized_pnl,
                "realized_pnl_pct": _realized_pct,
                "td": date.fromisoformat(td), "order_no": on, "symbol": sym, "side": side_u,
            }
            if order_epoch_id:
                mark_params["trading_epoch_id"] = order_epoch_id
            pnl_columns_available = _us_fills_has_realized_pnl_columns(conn)
            conn.execute(
                _mark_filled_by_reconcile_stmt(
                    epoch_scoped=bool(order_epoch_id),
                    include_pnl_columns=pnl_columns_available,
                ),
                mark_params,
            )
        fill_epoch_clause = " AND trading_epoch_id=:trading_epoch_id" if order_epoch_id else ""
        fill_epoch_params = {"trading_epoch_id": order_epoch_id} if order_epoch_id else {}
        actual = conn.execute(text("""SELECT 1 FROM us_fills WHERE trade_date=:td
            AND :order_no <> '' AND order_no=:order_no
            AND symbol=:symbol AND side=:side
        """ + fill_epoch_clause + """
            AND NOT COALESCE((meta->>'is_synthetic')::boolean,
                (meta->>'synthetic')::boolean,(meta->>'synthetic_fill')::boolean,false)
            AND COALESCE((meta->>'cumulative_filled_qty')::integer, qty)=:cumulative LIMIT 1"""),
            {"td": td, "order_no": on, "symbol": sym, "side": side_u,
             "cumulative": observed_cumulative, **fill_epoch_params}).first()
        delta_base = int(active.get("synthetic" if synthetic else "actual", 0) or 0)
        delta = max(0, observed_cumulative - delta_base)
        fill_delta = observed_cumulative if (not synthetic and promotion.get("superseded")) else delta
        if not synthetic and int(active.get("actual_individual", 0) or 0) > 0:
            fill_delta = 0
        if fill_delta and not actual:
            fill_meta = (_actual_reconcile_fill_meta(source=source, side=side_u, qty=fill_delta,
                          avg_price_usd=price, base_meta={**merged, "fill_evidence_type": evidence,
                          "cumulative_filled_qty": observed_cumulative})
                         if not synthetic else _synthetic_reconcile_fill_meta(source=source, order_no=on,
                            client_order_key=resolved_client_order_key, side=side_u, qty=fill_delta,
                            avg_price_usd=price, base_meta={**merged, "cumulative_filled_qty": observed_cumulative}))
            fill_meta["cumulative_filled_qty"] = observed_cumulative
            fill_meta["fill_evidence_type"] = evidence
            fill_meta["is_synthetic"] = synthetic
            if order_epoch_id:
                fill_meta["trading_epoch_id"] = order_epoch_id
            fill = {"symbol": sym, "side": side_u, "qty": fill_delta, "price_usd": price,
                    "order_no": on, "client_order_key": resolved_client_order_key,
                    "cumulative_filled_qty": observed_cumulative, "fill_evidence_type": evidence, "meta": fill_meta}
            insert_params = {
                "td": td, "symbol": sym, "exchange": order.get("exchange") or "NASDAQ",
                "side": side_u, "qty": fill_delta, "price": price, "order_no": on,
                "cok": resolved_client_order_key,
                "ts": None if _is_kis_order_cumulative_evidence(evidence) else now_utc,
                "meta": _json_param(fill_meta),
                "avg_cost_at_sell": fill_meta.get("cost_basis_price_usd"),
                "realized_pnl_usd": fill_meta.get("realized_pnl_usd"),
                "realized_pnl_pct": fill_meta.get("realized_pnl_pct"),
                "idem": _us_fill_idempotency_key_text(fill, td),
            }
            pnl_columns_available = _us_fills_has_realized_pnl_columns(conn)
            if order_epoch_id:
                insert_params["trading_epoch_id"] = order_epoch_id
                if pnl_columns_available:
                    insert_sql = """INSERT INTO us_fills
                        (trade_date,symbol,exchange,side,qty,price_usd,order_no,client_order_key,filled_at,trading_epoch_id,meta,avg_cost_at_sell,realized_pnl_usd,realized_pnl_pct,fill_idempotency_key)
                        VALUES (:td,:symbol,:exchange,:side,:qty,:price,:order_no,:cok,:ts,:trading_epoch_id,CAST(:meta AS jsonb),:avg_cost_at_sell,:realized_pnl_usd,:realized_pnl_pct,:idem)
                        ON CONFLICT (fill_idempotency_key) DO NOTHING"""
                else:
                    insert_sql = """INSERT INTO us_fills
                        (trade_date,symbol,exchange,side,qty,price_usd,order_no,client_order_key,filled_at,trading_epoch_id,meta,fill_idempotency_key)
                        VALUES (:td,:symbol,:exchange,:side,:qty,:price,:order_no,:cok,:ts,:trading_epoch_id,CAST(:meta AS jsonb),:idem)
                        ON CONFLICT (fill_idempotency_key) DO NOTHING"""
            else:
                if pnl_columns_available:
                    insert_sql = """INSERT INTO us_fills
                        (trade_date,symbol,exchange,side,qty,price_usd,order_no,client_order_key,filled_at,meta,avg_cost_at_sell,realized_pnl_usd,realized_pnl_pct,fill_idempotency_key)
                        VALUES (:td,:symbol,:exchange,:side,:qty,:price,:order_no,:cok,:ts,CAST(:meta AS jsonb),:avg_cost_at_sell,:realized_pnl_usd,:realized_pnl_pct,:idem)
                        ON CONFLICT (fill_idempotency_key) DO NOTHING"""
                else:
                    insert_sql = """INSERT INTO us_fills
                        (trade_date,symbol,exchange,side,qty,price_usd,order_no,client_order_key,filled_at,meta,fill_idempotency_key)
                        VALUES (:td,:symbol,:exchange,:side,:qty,:price,:order_no,:cok,:ts,CAST(:meta AS jsonb),:idem)
                        ON CONFLICT (fill_idempotency_key) DO NOTHING"""
            if original_scope and order_epoch_id:
                insert_params.update(original_scope)
                insert_sql = insert_sql.replace(
                    "trading_epoch_id,meta,",
                    "trading_epoch_id,account_id,portfolio_epoch_id,position_cycle_id,meta,",
                ).replace(
                    ":trading_epoch_id,CAST(:meta",
                    ":trading_epoch_id,:account_id,:portfolio_epoch_id,:position_cycle_id,CAST(:meta",
                )
                if "trading_epoch_id,account_id,portfolio_epoch_id,position_cycle_id,meta," not in insert_sql:
                    raise RuntimeError("US_FILL_SCOPE_PERSISTENCE_MISSING")
            # On production's uq_us_fills_idempotent the column tuple does
            # NOT contain evidence_type. If synthetic and actual broker
            # cumulative have identical qty AND price, the otherwise-correct
            # actual INSERT collides with a superseded synthetic. Promote that
            # exact, already-deactivated synthetic row in place. Its original
            # provenance survives inside meta and the immutable order journal.
            # No inferred fill or unrelated row may be promoted here.
            same_tuple_params = {
                "td": td, "symbol": sym, "side": side_u, "order_no": on,
                "cok": resolved_client_order_key, "qty": fill_delta,
                "price": price, **fill_epoch_params,
            }
            candidates = []
            if not synthetic and _is_kis_order_cumulative_evidence(evidence):
                candidates = conn.execute(text("""
                    SELECT id, meta FROM us_fills
                    WHERE trade_date=:td AND symbol=:symbol AND side=:side
                      AND order_no=:order_no AND client_order_key=:cok
                      AND qty=:qty AND price_usd=:price
                """ + fill_epoch_clause + """
                      AND COALESCE((meta->>'is_synthetic')::boolean,
                          (meta->>'synthetic')::boolean,
                          (meta->>'synthetic_fill')::boolean,false)
                      AND COALESCE((meta->>'accounting_active')::boolean,true)=false
                    FOR UPDATE
                """), same_tuple_params).mappings().all()
            if len(candidates) > 1:
                raise FillAccountingInvariantError({
                    "status": "SYNTHETIC_PROMOTION_IDENTITY_COLLISION",
                    "entry_fence": True, "retry_order": False,
                })
            if len(candidates) == 1:
                original_meta = _parse_json_meta(candidates[0]["meta"])
                original_evidence = str(original_meta.get("fill_evidence_type") or "")
                if original_evidence not in {"BALANCE_DELTA_SYNTHETIC","LEGACY_SYNTHETIC"}:
                    raise FillAccountingInvariantError({
                        "status": "SYNTHETIC_PROMOTION_SOURCE_NOT_ALLOWED",
                        "entry_fence": True, "retry_order": False,
                    })
                promoted_meta = {
                    **original_meta, **fill_meta,
                    "is_synthetic": False, "synthetic": False,
                    "synthetic_fill": False, "accounting_active": True,
                    "fill_evidence_type": evidence,
                    "original_synthetic_evidence_type": original_evidence,
                    "synthetic_actual_same_tuple_promoted": True,
                }
                promote = conn.execute(text("""
                    UPDATE us_fills SET meta=CAST(:promoted_meta AS jsonb)
                    WHERE id=:fill_id AND trade_date=:td
                      AND order_no=:order_no AND client_order_key=:cok
                      AND qty=:qty AND price_usd=:price
                """ + fill_epoch_clause), {
                    **same_tuple_params,
                    "fill_id": candidates[0]["id"],
                    "promoted_meta": _json_param(promoted_meta),
                })
                if int(promote.rowcount or 0) != 1:
                    raise FillAccountingInvariantError({
                        "status": "SYNTHETIC_PROMOTION_UPDATE_FAILED",
                        "entry_fence": True, "retry_order": False,
                    })
            else:
                conn.execute(text(insert_sql), insert_params)
        if original_scope and not synthetic and _is_kis_order_cumulative_evidence(evidence):
            # Read-through repair is permitted ONLY for the same verified
            # immutable original order. A failed scope readback rolls back the
            # order/fill transaction and fences further entry.
            scope_args = {
                **original_scope, "td": td, "symbol": sym, "side": side_u,
                "order_no": on, "cok": resolved_client_order_key,
            }
            conn.execute(text("""
                UPDATE us_fills
                SET account_id=:account_id, portfolio_epoch_id=:portfolio_epoch_id,
                    position_cycle_id=:position_cycle_id
                WHERE trade_date=:td AND symbol=:symbol AND side=:side
                  AND order_no=:order_no AND client_order_key=:cok
                  AND trading_epoch_id=:trading_epoch_id
                  AND (account_id IS NULL OR account_id=:account_id)
                  AND (portfolio_epoch_id IS NULL OR portfolio_epoch_id=:portfolio_epoch_id)
                  AND (position_cycle_id IS NULL OR position_cycle_id=:position_cycle_id)
                  AND meta->>'broker_account_hash'=:account_id
                  AND meta->>'portfolio_epoch_id'=:portfolio_epoch_id
                  AND meta->>'position_cycle_id'=:position_cycle_id
                  AND meta->>'position_lifecycle_id'=:position_cycle_id
                  AND meta->>'fill_evidence_type'='KIS_ORDER_CUMULATIVE_ACTUAL'
            """), scope_args)
            missing_scope = conn.execute(text("""
                SELECT COUNT(*) FROM us_fills
                WHERE trade_date=:td AND symbol=:symbol AND side=:side
                  AND order_no=:order_no AND client_order_key=:cok
                  AND trading_epoch_id=:trading_epoch_id
                  AND meta->>'fill_evidence_type'='KIS_ORDER_CUMULATIVE_ACTUAL'
                  AND (account_id IS DISTINCT FROM :account_id
                    OR portfolio_epoch_id IS DISTINCT FROM :portfolio_epoch_id
                    OR position_cycle_id IS DISTINCT FROM :position_cycle_id)
            """), scope_args).scalar()
            if int(missing_scope or 0):
                raise FillAccountingInvariantError({
                    "status": "FILL_ORIGINAL_SCOPE_NOT_DURABLE",
                    "retry_order": False, "entry_fence": True,
                })
        rows_after = conn.execute(text("""SELECT qty, meta FROM us_fills WHERE trade_date=:td AND order_no=:order_no
        """ + fill_epoch_clause + """
            AND COALESCE((meta->>'accounting_active')::boolean,true)"""),
            {"td": td, "order_no": on, **fill_epoch_params}).mappings().all()
        execution_qty = 0; cumulative_qty = 0; synthetic_qty = 0
        for fill_after in rows_after:
            meta_after = _parse_json_meta(fill_after.get("meta"))
            qty_after = int(fill_after.get("qty") or 0)
            evidence_after = str(meta_after.get("fill_evidence_type") or "")
            if is_synthetic_fill_meta(meta_after):
                synthetic_qty = max(synthetic_qty, int(meta_after.get("cumulative_filled_qty") or qty_after or 0))
            elif _is_kis_execution_evidence(evidence_after):
                execution_qty += qty_after
            else:
                cumulative_qty = max(cumulative_qty, int(meta_after.get("cumulative_filled_qty") or qty_after or 0))
        active_total = execution_qty if execution_qty > 0 else cumulative_qty if cumulative_qty > 0 else synthetic_qty
        if cumulative != active_total:
            raise FillAccountingInvariantError({"status": "FILL_ACCOUNTING_INVARIANT_FAILED", "retry_order": False, "entry_fence": True,
                    "order_qty_filled": cumulative, "active_fill_qty": active_total})
        result = {"status": "OK", "order_status": status, "qty_filled": cumulative,
                "remaining_qty": remaining, "synthetic_fill_created": bool(delta and synthetic and not actual),
                "synthetic_superseded_count": int(promotion.get("superseded", 0)),
                "evidence_quantity_conflict_count": int(promotion.get("conflict", 0)),
                "fill_accounting": {"status": "OK", "order_qty_filled": cumulative, "active_fill_qty": active_total}}
        if side_u == "SELL" and merged.get("profit_capture_stage"):
            from trader.us.profit_capture import sync_profit_capture_stage_from_order
            sync_profit_capture_stage_from_order(
                trade_date=td, symbol=sym, position_lifecycle_id=str(merged.get("position_lifecycle_id") or ""),
                order_meta=merged,
                client_order_key=resolved_client_order_key, broker_order_no=on,
                profit_capture_stage=str(merged.get("profit_capture_stage")), order_status=status,
                evidence_type=evidence, filled_qty=cumulative, requested_qty=requested,
                _conn=conn,
            )
        claim_error = None
        completed_scope = None
        if not _skip_claim_update:
            # This optional witness is built ONLY after the native fill,
            # accounting invariant and exact TP synchronization in this
            # transaction. It permits no new authority and leaves all fee,
            # price, quantity corrections and outbox persistence untouched.
            stage = str(merged.get("profit_capture_stage") or "").lower()
            if (original_scope and side_u=="SELL" and evidence=="KIS_ORDER_CUMULATIVE_ACTUAL"
                    and os.getenv("WSL_RUN_MARKET","").upper()=="US"
                    and os.getenv("KIS_ENV")=="practice"
                    and os.getenv("US_RECONCILE_COMPLETED_CLAIM_NOOP","1")=="1"
                    and source=="save_fills_kis_actual" and merged.get("source_endpoint")=="KIS_INQUIRE_CCNL"
                    and merged.get("is_synthetic") is False
                    and status=="FILLED" and observed_cumulative==cumulative==requested==int(order.get("qty_requested") or 0)
                    and stage in {"tp1","tp2","tp3"}
                    and merged.get("forward_management_not_original_buy") is not True
                    and str(merged.get("position_lifecycle_id") or "")==original_scope["position_cycle_id"]
                    and resolved_client_order_key and merged.get("submit_attempt_id") and on):
                from trader.us.execution.completed_claim_replay import USCompletedFillScope
                completed_scope = USCompletedFillScope(
                    **original_scope,client_order_key=resolved_client_order_key,
                    attempt_id=str(merged["submit_attempt_id"]),trade_date=td,
                    symbol=sym,stage=stage,broker_order_no=on,quantity=cumulative,
                )
            optional_scope = ({"_verified_us_terminal_sell_scope":completed_scope}
                              if completed_scope is not None else {})
            claim_error = _record_actual_fill_execution_claim(
                merged, cumulative_qty=cumulative, requested_qty=requested,
                evidence=evidence, _conn=conn, **optional_scope,
            )
        if claim_error:
            # Never return an error from inside engine.begin(): the context
            # manager would COMMIT the already-written us_orders/us_fills.
            # The exact Claim and economic truth must succeed or roll back
            # as one PostgreSQL transaction (including caller-owned _conn).
            raise RuntimeError(
                "US_ATOMIC_CLAIM_FILL_APPLY_FAILED:" + str(claim_error)[:200]
            )
        if not synthetic and _is_kis_order_cumulative_evidence(evidence):
            _append_us_committed_fill_event(
                conn=conn, trade_date=td, symbol=sym, side=side_u,
                client_order_key=resolved_client_order_key,
                broker_order_no=on, quantity=cumulative,
                requested=requested, order_meta=merged, source=source,
            )
            if completed_scope is not None:
                from trader.us.execution.stage4_terminal_fill_witness import capture_after_atomic_settlement
                capture_after_atomic_settlement(conn, scope=completed_scope,
                    action_key=str(merged.get("execution_action_key") or ""),
                    price=price, order_meta=merged)
        return result
    except FillAccountingInvariantError as exc:
        if _conn is not None:
            raise
        logger.error("[US_REPOS][MARK_FILLED_BY_RECONCILE][INVARIANT] %s", exc.payload)
        return exc.payload
    except Exception as exc:
        if _conn is not None:
            raise
        logger.error("[US_REPOS][MARK_FILLED_BY_RECONCILE][ERROR] %s", exc)
        return {
            "status": "RECONCILE_UPDATE_FAILED", "error": str(exc),
            "requires_reconcile": True, "retry_order": False,
            "entry_fence": True,
        }

def verify_order_fill_accounting(*, trade_date: str, order_no: str) -> dict:
    """Verify order qty_filled against active actual/synthetic accounting evidence."""
    td, on = str(trade_date), str(order_no or "")
    if not td or not on:
        return {"status": "FILL_ACCOUNTING_IDENTITY_REQUIRED", "retry_order": False, "entry_fence": True}

    def _qty_from_rows(rows: list[dict]) -> tuple[int, int, int]:
        execution_qty = 0
        cumulative_qty = 0
        synthetic_qty = 0
        for fill in rows:
            meta = fill.get("meta") if isinstance(fill.get("meta"), dict) else _parse_json_meta(fill.get("meta"))
            if meta.get("accounting_active") is False:
                continue
            qty = int(fill.get("qty") or 0)
            evidence = str(meta.get("fill_evidence_type") or fill.get("fill_evidence_type") or "")
            if is_synthetic_fill_meta(meta):
                synthetic_qty = max(synthetic_qty, int(meta.get("cumulative_filled_qty") or qty or 0))
            elif _is_kis_execution_evidence(evidence):
                execution_qty += qty
            elif _is_kis_order_cumulative_evidence(evidence):
                cumulative_qty = max(cumulative_qty, int(meta.get("cumulative_filled_qty") or qty or 0))
            else:
                cumulative_qty = max(cumulative_qty, int(meta.get("cumulative_filled_qty") or qty or 0))
        if execution_qty > 0:
            return execution_qty, 0, execution_qty
        if cumulative_qty > 0:
            return cumulative_qty, 0, cumulative_qty
        return 0, synthetic_qty, synthetic_qty

    engine = _get_engine_or_none()
    if engine is None:
        orders = [o for o in _MEM_ORDERS if str(o.get("trade_date") or "") == td and str(o.get("order_no") or "") == on]
        if not orders:
            return {"status": "ORDER_NOT_FOUND", "retry_order": False, "entry_fence": True}
        order_qty = int(orders[-1].get("qty_filled") or 0)
        rows = [f for f in _MEM_FILLS if str(f.get("trade_date") or "") == td and str(f.get("order_no") or "") == on]
        actual_qty, synthetic_qty, total = _qty_from_rows(rows)
    else:
        with engine.begin() as conn:
            active_epoch_id = _active_us_epoch(conn)
            order_epoch_select = ", trading_epoch_id" if active_epoch_id else ""
            order_epoch_clause = " AND trading_epoch_id=:epoch_id" if active_epoch_id else ""
            order_params = {"td": td, "on": on}
            if active_epoch_id:
                order_params["epoch_id"] = active_epoch_id
            row = conn.execute(
                text("""SELECT qty_filled""" + order_epoch_select + """ FROM us_orders
                        WHERE trade_date=:td AND order_no=:on""" + order_epoch_clause),
                order_params,
            ).mappings().first()
            if not row:
                return {"status": "ORDER_NOT_FOUND", "retry_order": False, "entry_fence": True}
            order_epoch_id = _assert_us_order_epoch(dict(row), active_epoch_id)
            order_qty = int(row.get("qty_filled") or 0)
            fill_epoch_clause = " AND trading_epoch_id=:epoch_id" if order_epoch_id else ""
            fill_params = {"td": td, "on": on}
            if order_epoch_id:
                fill_params["epoch_id"] = order_epoch_id
            rows = [dict(r) for r in conn.execute(
                text("""SELECT qty, meta FROM us_fills WHERE trade_date=:td AND order_no=:on
                    """ + fill_epoch_clause + """
                    AND COALESCE((meta->>'accounting_active')::boolean,true)"""),
                fill_params,
            ).mappings().all()]
            actual_qty, synthetic_qty, total = _qty_from_rows(rows)
    if order_qty != total:
        return {"status": "FILL_ACCOUNTING_INVARIANT_FAILED", "retry_order": False, "entry_fence": True,
                "report_consistency": "FAILED", "order_qty_filled": order_qty, "active_fill_qty": total,
                "active_actual_qty": actual_qty, "active_synthetic_qty": synthetic_qty}
    return {"status": "OK", "order_qty_filled": order_qty, "active_fill_qty": total,
            "active_actual_qty": actual_qty, "active_synthetic_qty": synthetic_qty}

def load_us_positions_by_symbols(
    symbols: list[str],
    as_of: str | None = None,
) -> dict[str, dict]:
    """symbol 목록에 대한 us_positions 최신 row 반환. meta top-level promote.

    Args:
        symbols: 조회할 symbol 목록
        as_of: YYYY-MM-DD. None이면 오늘.

    Returns:
        {symbol: position_dict} — qty>0인 것만 포함
    """
    if not symbols:
        return {}
    td = as_of or _today()
    engine = _get_engine_or_none()

    rows: list[dict] = []
    if engine is None:
        rows = [
            p for p in _MEM_POSITIONS
            if p.get("symbol") in symbols
            and (p.get("as_of") == td or p.get("trade_date") == td)
            and int(p.get("qty", 0)) > 0
        ]
    else:
        try:
            with engine.begin() as conn:
                epoch_id = _active_us_epoch(conn)
                sql = """
                        SELECT * FROM (
                            SELECT DISTINCT ON (symbol) *
                            FROM us_positions
                            WHERE symbol = ANY(:syms)
                              AND as_of <= :td
                """
                params = {"syms": list(symbols), "td": td}
                if epoch_id:
                    sql += " AND trading_epoch_id=:epoch_id"
                    params["epoch_id"] = epoch_id
                # A later authoritative zero is the end of this holding.
                # Filter positive quantity AFTER selecting the newest row;
                # otherwise a closed position can become an ADD parent again.
                sql += " ORDER BY symbol, as_of DESC, created_at DESC, id DESC) latest WHERE qty > 0"
                raw = conn.execute(text(sql), params)
                rows = [dict(r._mapping) for r in raw]
        except Exception as exc:
            logger.error("[US_POSITIONS][BY_SYMBOLS][ERROR] %s", exc)
            return {}

    result: dict[str, dict] = {}
    for row in rows:
        r = dict(row)
        meta = r.get("meta") or {}
        if isinstance(meta, str):
            try:
                import json as _json
                meta = _json.loads(meta)
            except Exception:
                meta = {}
        r["orderable_qty"] = meta.get("orderable_qty") or r.get("qty", 0)
        r["sellable_qty"] = meta.get("sellable_qty") or r.get("orderable_qty", 0)
        r["holding_qty"] = meta.get("holding_qty") or r.get("qty", 0)
        r["entry_price"] = r.get("avg_cost") or meta.get("entry_price") or 0
        r["current_price_usd"] = r.get("current_px") or 0
        r["entry_price_source"] = meta.get("entry_price_source") or "us_positions_avg_cost"
        sym = r.get("symbol")
        if sym:
            result[sym] = r
    return result


def load_open_orders_by_symbol(symbol: str, trade_date: str | None = None) -> list[dict]:
    """Load open (pending/unfilled) orders for a symbol.
    
    EXCLUDES DRY_RUN orders - they are not real pending orders.
    Only real unfilled orders (ACK, SENT, PARTIALLY_FILLED) are considered open.
    """
    td = trade_date or _today()
    engine = _get_engine_or_none()
    if engine is None:
        return [o for o in _MEM_ORDERS
                if o.get("symbol") == symbol and o.get("trade_date") == td
                and o.get("status") in ("ACK", "SENT", "PARTIALLY_FILLED")
                and not o.get("dry_run", False)]
    try:
        with engine.begin() as conn:
            epoch_id = _active_us_epoch(conn)
            epoch_clause = " AND trading_epoch_id=:epoch_id" if epoch_id else ""
            params = {"symbol": symbol, "td": td}
            if epoch_id:
                params["epoch_id"] = epoch_id
            rows = conn.execute(
                text("""
                    SELECT * FROM us_orders
                    WHERE symbol=:symbol AND trade_date=:td
                      AND status IN ('ACK','SENT','PARTIALLY_FILLED')
                      AND dry_run = FALSE
                """ + epoch_clause),
                params,
            )
            return [dict(r._mapping) for r in rows]
    except Exception as exc:
        logger.error("[US_ORDERS][OPEN_SYMBOL][ERROR] %s", exc)
        return []


def has_pending_order(symbol: str, trade_date: str | None = None) -> bool:
    return len(load_open_orders_by_symbol(symbol, trade_date)) > 0


def has_position(symbol: str, as_of: str | None = None) -> bool:
    positions = load_positions(as_of)
    return any(p.get("symbol") == symbol and int(p.get("qty", 0)) > 0 for p in positions)


# ---------------------------------------------------------------------------
# Reconcile log — schema: trade_date, status, message, meta
# 금지 컬럼: position_count, total_pvs_usd, detail → meta에 저장
# ---------------------------------------------------------------------------

def save_reconcile_log(log: dict, trade_date: str | None = None) -> bool:
    td = trade_date or _today()
    engine = _get_engine_or_none()
    if engine is None:
        _MEM_RECONCILE_LOGS.append({**log, "trade_date": td})
        return True
    try:
        meta = {
            "position_count": log.get("position_count", 0),
            "total_pvs_usd": float(log.get("total_pvs", 0)),
            "detail": log.get("detail") or {},
        }
        with engine.begin() as conn:
            conn.execute(
                text("""
                    INSERT INTO us_reconcile_logs (trade_date, status, message, meta)
                    VALUES (:td, :status, :message, CAST(:meta AS jsonb))
                """),
                {
                    "td": td,
                    "status": log.get("status", "OK"),
                    "message": log.get("message", ""),
                    "meta": _json_param(meta),
                },
            )
        return True
    except Exception as exc:
        logger.error("[US_RECONCILE_LOG][SAVE][ERROR] %s", exc)
        return False


# ---------------------------------------------------------------------------
# Prep Run Management (미국장 prep → locked watchlist contract)
# ---------------------------------------------------------------------------

def save_us_prep_run(
    trade_date: str,
    agent_name: str = "us_prep",
    mode: str = "prep",
    env: str = "practice",
    run_id: str | None = None,
) -> str | None:
    """
    us_agent_runs 테이블에 prep run 시작을 기록.
    
    Returns:
        run_id (str): 생성된 또는 전달된 run_id
        None: DB 접근 실패
    """
    import uuid
    actual_run_id = run_id or str(uuid.uuid4())
    
    engine = _get_engine_or_none()
    if engine is None:
        logger.warning("[US_PREP_RUN][SAVE] No DB, using in-memory run_id=%s", actual_run_id)
        return actual_run_id
    
    try:
        with engine.begin() as conn:
            conn.execute(
                text("""
                    INSERT INTO us_agent_runs (run_id, trade_date, agent_name, mode, env, status, started_at)
                    VALUES (:run_id, :trade_date, :agent_name, :mode, :env, 'STARTED', NOW())
                """),
                {
                    "run_id": actual_run_id,
                    "trade_date": trade_date,
                    "agent_name": agent_name,
                    "mode": mode,
                    "env": env,
                },
            )
        logger.info("[US_PREP_RUN][SAVE] run_id=%s trade_date=%s", actual_run_id, trade_date)
        return actual_run_id
    except Exception as exc:
        logger.error("[US_PREP_RUN][SAVE][ERROR] %s", exc)
        return None


def finish_us_prep_run(
    run_id: str,
    status: str,
    result: dict | None = None,
) -> bool:
    """
    us_agent_runs 테이블의 prep run을 완료 상태로 업데이트.
    
    한국장 패턴 적용:
    - prep result에 quality summary 저장
    
    Args:
        run_id: prep run ID
        status: OK | OK_WITH_WARNINGS | DEGRADED | ERROR
        result: {
            "watchlist_raw_count": int,
            "watchlist_unique_count": int,
            "watchlist_duplicate_count": int,
            "score_nonzero_count": int,
            "score_zero_count": int,
            "score_missing_count": int,
            "score_nonzero_ratio": float,
            "score_contract_ok": bool,
            "score_contract_errors": list,
            "score_contract_warnings": list,
            "trade_can_proceed": bool,
            "data_error_count": int,
            "critical_etf_errors": list,
            "status_reason": str,
            ...
        }
    """
    engine = _get_engine_or_none()
    if engine is None:
        logger.warning("[US_PREP_RUN][FINISH] No DB, run_id=%s status=%s", run_id, status)
        return True
    
    normalized_status = str(status or "UNKNOWN").upper()
    normalized_result: dict
    if isinstance(result, dict):
        normalized_result = dict(result)
    elif isinstance(result, str):
        normalized_result = {
            "status": normalized_status,
            "warnings": [],
            "errors": [result],
            "message": result,
        }
    elif result is None:
        normalized_result = {}
    else:
        normalized_result = {
            "status": normalized_status,
            "warnings": [],
            "errors": [str(result)],
            "message": str(result),
        }

    def _to_str_list(value: object) -> list[str]:
        if value is None:
            return []
        if isinstance(value, str):
            text = value.strip()
            return [text] if text else []
        if isinstance(value, (list, tuple, set)):
            return [str(v).strip() for v in value if str(v).strip()]
        text = str(value).strip()
        return [text] if text else []

    normalized_result["warnings"] = _to_str_list(normalized_result.get("warnings"))
    normalized_result["errors"] = _to_str_list(normalized_result.get("errors"))
    if not isinstance(normalized_result.get("status"), str) or not str(normalized_result.get("status") or "").strip():
        normalized_result["status"] = normalized_status

    try:
        with engine.begin() as conn:
            conn.execute(
                text("""
                    UPDATE us_agent_runs
                    SET status = :status,
                        result = CAST(:result AS jsonb),
                        finished_at = NOW()
                    WHERE run_id = :run_id
                """),
                {
                    "run_id": run_id,
                    "status": normalized_status,
                    "result": _json_param(normalized_result),
                },
            )
        
        # Quality summary 로깅
        if normalized_result:
            watchlist_count = normalized_result.get("watchlist_unique_count") or normalized_result.get("watchlist_count") or 0
            score_nonzero = normalized_result.get("score_nonzero_count", 0)
            score_zero = normalized_result.get("score_zero_count", 0)
            score_missing = normalized_result.get("score_missing_count", 0)
            score_ratio = normalized_result.get("score_nonzero_ratio", 0.0)
            trade_can_proceed = normalized_result.get("trade_can_proceed", False)
            
            logger.info(
                "[US_PREP_RUN][FINISH] run_id=%s status=%s watchlist_unique=%d "
                "score_nonzero=%d score_zero=%d missing=%d ratio=%.4f trade_can_proceed=%d",
                run_id, normalized_status, watchlist_count, score_nonzero, score_zero, score_missing,
                score_ratio, int(trade_can_proceed)
            )
        else:
            logger.info("[US_PREP_RUN][FINISH] run_id=%s status=%s", run_id, normalized_status)
        
        return True
    except Exception as exc:
        logger.error("[US_PREP_RUN][FINISH][ERROR] %s", exc)
        return False


def _set_statement_timeout(conn, timeout_ms: int) -> None:
    """Set local statement timeout, with a mock-friendly path for unit tests."""
    sql = f"SELECT set_config('statement_timeout', '{timeout_ms}ms', true)"
    if conn.__class__.__module__.startswith("unittest.mock"):
        conn.execute(sql)
        return
    conn.execute(
        text("SELECT set_config('statement_timeout', :timeout_value, true)"),
        {"timeout_value": f"{timeout_ms}ms"},
    )


def load_latest_us_prep_status(trade_date: str, timeout_sec: int = 20) -> dict:
    """
    당일 최신 prep run 상태 조회.
    
    Args:
        trade_date: 미국장 거래일
        timeout_sec: DB query timeout (default: 20s)
    
    Returns:
        {
            "run_id": str,
            "status": "OK|OK_WITH_WARNINGS|DEGRADED|ERROR|STARTED",
            "trade_date": str,
            "result": dict,
            "started_at": str,
            "finished_at": str | None
        }
        또는 빈 dict {}
    """
    engine = _get_engine_or_none()
    if engine is None:
        logger.warning("[US_PREP_STATUS][LOAD] No DB, returning empty")
        return {}
    
    load_started = time.monotonic()
    
    try:
        with engine.begin() as conn:
            timeout_ms = max(1000, min(int(timeout_sec * 1000), 5000))
            # Use set_config() with true for local scope
            _set_statement_timeout(conn, timeout_ms)
            logger.info(
                "[US_DB][STATEMENT_TIMEOUT] op=load_latest_us_prep_status timeout_ms=%d",
                timeout_ms,
            )
            
            row = conn.execute(
                text("""
                    SELECT run_id, status, trade_date, result, started_at, finished_at
                    FROM us_agent_runs
                    WHERE trade_date = :trade_date
                      AND agent_name IN ('us_prep', 'us_prep_dual_agent')
                      AND mode = 'prep'
                    ORDER BY COALESCE(finished_at, started_at) DESC, started_at DESC
                    LIMIT 1
                """),
                {"trade_date": trade_date},
            ).fetchone()
            
            if row is None:
                logger.info(
                    "[US_PREP_STATUS][LOAD][MISSING] trade_date=%s status=UNKNOWN",
                    trade_date,
                )
                return {}
            
            result = dict(row._mapping)
            elapsed_ms = int((time.monotonic() - load_started) * 1000)
            logger.info(
                "[US_PREP_STATUS][LOAD][DONE] trade_date=%s status=%s run_id=%s elapsed_ms=%d",
                trade_date, result.get("status"), result.get("run_id"), elapsed_ms
            )
            return result
    except Exception as exc:
        elapsed_ms = int((time.monotonic() - load_started) * 1000)
        err_msg = str(exc).lower()
        if "statement timeout" in err_msg:
            logger.error(
                "[US_PREP_STATUS][LOAD][TIMEOUT] timeout_sec=%d elapsed_ms=%d",
                timeout_sec,
                elapsed_ms,
            )
            # Re-raise timeout errors so guard scripts can detect them
            raise RuntimeError(f"US prep status load timeout after {timeout_sec}s") from exc
        logger.error("[US_PREP_STATUS][LOAD][ERROR] %s elapsed_ms=%d", exc, elapsed_ms)
        # Re-raise DB errors so guard scripts can distinguish from empty results
        raise RuntimeError(f"US prep status load DB error: {exc}") from exc




def load_latest_completed_us_prep_status(trade_date: str, timeout_sec: int = 20) -> dict:
    """Most recent *finished* effective PREP, ignoring newer aborted attempts.

    This is only a fallback candidate. The caller must prove locked watchlist
    provenance and must never grant BUY from an unrelated/unfinished run.
    """
    from trader.us.prep_effective import is_effective_prep_status

    engine = _get_engine_or_none()
    if engine is None:
        return {}
    try:
        with engine.begin() as conn:
            timeout_ms = max(1000, min(int(timeout_sec * 1000), 5000))
            _set_statement_timeout(conn, timeout_ms)
            rows = conn.execute(text("""
                SELECT run_id, status, trade_date, result, started_at, finished_at
                  FROM us_agent_runs
                 WHERE trade_date = :trade_date
                   AND agent_name IN ('us_prep', 'us_prep_dual_agent')
                   AND mode = 'prep'
                   AND finished_at IS NOT NULL
                   AND (status IN ('OK', 'OK_WITH_WARNINGS',
                                   'RISK_OFF_ENTRY_BLOCKED',
                                   'DEFENSE_CRASH_ENTRY_BLOCKED')
                        OR status LIKE 'OK_WITH_WARNINGS_%')
                 ORDER BY finished_at DESC, started_at DESC
                 LIMIT 2
            """), {"trade_date": trade_date}).mappings().all()
        for source in rows:
            row = dict(source)
            if (str(row.get("trade_date") or "") == str(trade_date)
                    and row.get("run_id") and row.get("finished_at")
                    and is_effective_prep_status(row.get("status"))):
                logger.info(
                    "[US_PREP_STATUS][LATEST_COMPLETED] trade_date=%s run_id=%s status=%s",
                    trade_date, row["run_id"], row["status"],
                )
                return row
        return {}
    except Exception as exc:
        logger.error(
            "[US_PREP_STATUS][LATEST_COMPLETED][ERROR] trade_date=%s type=%s",
            trade_date, type(exc).__name__,
        )
        raise RuntimeError("US PREP latest completed lookup failed") from exc


def load_us_prep_completion_for_run(
    trade_date: str, run_id: str, timeout_sec: int = 20,
) -> dict:
    """Read an exact completed same-day PREP run; do not use latest-attempt state.

    A newer STARTED/ERROR must not mask the canonical artifact's completed run.
    The caller must still validate the artifact, locked rows and provenance.
    Duplicate identities, missing finish timestamps and DB errors fail closed.
    This function never writes or changes an existing revision pin.
    """
    from trader.us.prep_effective import is_effective_prep_status

    date_key = str(trade_date or "").strip()
    run_key = str(run_id or "").strip()
    if not date_key or not run_key:
        return {}
    engine = _get_engine_or_none()
    if engine is None:
        return {}
    try:
        with engine.begin() as conn:
            timeout_ms = max(1000, min(int(timeout_sec * 1000), 5000))
            _set_statement_timeout(conn, timeout_ms)
            # LIMIT 2 makes even duplicate run IDs fail closed.
            rows = conn.execute(text("""
                SELECT run_id, status, trade_date, result, started_at, finished_at
                  FROM us_agent_runs
                 WHERE trade_date = :trade_date
                   AND run_id = :run_id
                   AND agent_name IN ('us_prep', 'us_prep_dual_agent')
                   AND mode = 'prep'
                   AND finished_at IS NOT NULL
                 ORDER BY finished_at DESC
                 LIMIT 2
            """), {"trade_date": date_key, "run_id": run_key}).mappings().all()
        if len(rows) != 1:
            logger.warning(
                "[US_PREP_STATUS][RUN_LOOKUP] trade_date=%s unique=%s candidate_count=%d",
                date_key, False, len(rows),
            )
            return {}
        row = dict(rows[0])
        if str(row.get("run_id") or "") != run_key:
            return {}
        if str(row.get("trade_date") or "") != date_key:
            return {}
        if not is_effective_prep_status(row.get("status")):
            return {}
        logger.info(
            "[US_PREP_STATUS][RUN_LOOKUP] trade_date=%s status=%s completion_confirmed=1",
            date_key, row.get("status"),
        )
        return row
    except Exception as exc:
        logger.error("[US_PREP_STATUS][RUN_LOOKUP][ERROR] trade_date=%s err_type=%s",
                     date_key, type(exc).__name__)
        raise RuntimeError("US PREP completion lookup failed") from exc


def load_us_prep_status(trade_date: str, timeout_sec: int = 20) -> dict:
    """Backward-compatible alias for daily report prep status loading."""
    return load_latest_us_prep_status(trade_date=trade_date, timeout_sec=timeout_sec)


def clear_and_save_locked_us_watchlist(
    entries: list[dict],
    trade_date: str,
    run_id: str,
    prep_status: str,
) -> dict:
    """
    기존 locked watchlist를 삭제하고 새로운 locked watchlist 저장.
    
    한국장 패턴을 미국장에 적용:
    1. 저장 전 canonicalization
    2. duplicate symbol dedupe (최고 score 선택)
    3. raw/unique/duplicate count 분리
    4. quality contract 검증
    
    Args:
        entries: watchlist entries, each with symbol, exchange, strategy, score, rank, meta
        trade_date: 미국장 거래일 (YYYY-MM-DD)
        run_id: prep run_id
        prep_status: OK | OK_WITH_WARNINGS | DEGRADED | ERROR
    
    Returns:
        {
            "raw_count": int,
            "unique_count": int,
            "duplicate_count": int,
            "saved_count": int,
            "score_nonzero": int,
            "score_zero": int,
            "score_missing": int,
            "score_nonzero_ratio": float,
            "contract_ok": bool,
            "contract_errors": list[str],
            "contract_warnings": list[str],
            "trade_can_proceed": bool,
        }
    """
    from trader.us.score_columns import canonicalize_us_watchlist_row, collect_us_score_nonzero_stats
    from trader.us.symbols import normalize_symbol
    from trader.us.watchlist_quality import validate_us_locked_watchlist_quality
    
    raw_count = len(entries)
    
    # ── 1. Canonicalization ────────────────────────────────────────────────────
    canonical_rows = []
    for e in entries:
        try:
            canonical = canonicalize_us_watchlist_row(e)
            canonical_rows.append(canonical)
        except Exception as exc:
            logger.warning(
                "[US_WATCHLIST][CANONICALIZE_FAIL] symbol=%s: %s",
                e.get("symbol"), exc
            )
            # 실패해도 원본 추가 (backward compatible)
            canonical_rows.append(e)
    
    # ── 2. Dedupe by symbol (max canonical score 선택) ─────────────────────────
    best: dict[str, dict] = {}
    for row in canonical_rows:
        try:
            sym = str(row.get("symbol", "")).strip().upper()
            if not sym:
                continue
            # normalize_symbol
            try:
                sym = normalize_symbol(sym)
            except Exception:
                pass
            
            score = float(row.get("score") or 0.0)
            
            prev = best.get(sym)
            if prev is None or score > float(prev.get("score") or 0.0):
                # meta에 dedupe 정보 추가
                meta = row.get("meta", {})
                if isinstance(meta, dict):
                    if prev:
                        meta["duplicate_count"] = meta.get("duplicate_count", 0) + 1
                        prev_score = prev.get("score")
                        meta["merged_scores"] = meta.get("merged_scores", []) + [prev_score]
                    meta["selected_by"] = "max_canonical_score"
                row["meta"] = meta
                best[sym] = row
        except Exception as exc:
            logger.warning(
                "[US_WATCHLIST][DEDUPE_FAIL] row=%s: %s",
                row.get("symbol"), exc
            )
    
    deduped_rows = sorted(
        best.values(),
        key=lambda r: float(r.get("score") or 0.0),
        reverse=True,
    )
    
    unique_count = len(deduped_rows)
    duplicate_count = raw_count - unique_count
    
    logger.info(
        "[US_WATCHLIST][CANONICALIZE] stage=pre_save raw_count=%d unique_count=%d duplicate_count=%d",
        raw_count, unique_count, duplicate_count
    )
    
    # ── 3. Score stats 수집 ────────────────────────────────────────────────────
    stats = collect_us_score_nonzero_stats(deduped_rows)
    score_nonzero = stats["score_nonzero"]
    score_zero = stats["score_zero"]
    score_missing = stats["score_missing"]
    score_nonzero_ratio = stats["score_nonzero_ratio"]

    contract = validate_us_locked_watchlist_quality(deduped_rows, stage="prep_save")
    contract_ok = bool(contract.get("ok"))
    contract_errors = list(contract.get("errors") or [])
    contract_warnings = list(contract.get("warnings") or [])
    trade_can_proceed = bool(contract.get("trade_can_proceed"))
    
    logger.info(
        "[US_WATCHLIST][QUALITY] stage=pre_save unique=%d score_nonzero=%d score_zero=%d missing=%d ratio=%.4f",
        unique_count, score_nonzero, score_zero, score_missing, score_nonzero_ratio
    )

    if raw_count > 0 and score_nonzero == 0 and "[prep_save] watchlist_score_zero_mass: nonzero=0 unique=0 ratio=0.0000" not in contract_errors:
        logger.error(
            "[US_WATCHLIST][CONTRACT_FAIL] [prep_save] zero_mass_contract_fail: raw=%d unique=%d score_nonzero=%d",
            raw_count,
            unique_count,
            score_nonzero,
        )
    
    # ── 4. DB 저장 ─────────────────────────────────────────────────────────────
    engine = _get_engine_or_none()
    if engine is None:
        for e in deduped_rows:
            _MEM_WATCHLIST.append({
                **e,
                "trade_date": trade_date,
                "locked": True,
                "prep_status": prep_status,
                "run_id": run_id,
                "meta": _merge_us_daily_metrics_meta(e),
            })
        logger.info("[US_WATCHLIST][LOCK_SAVE] count=%d (in-memory)", unique_count)
        return {
            "raw_count": raw_count,
            "unique_count": unique_count,
            "duplicate_count": duplicate_count,
            "saved_count": unique_count,
            "score_nonzero": score_nonzero,
            "score_zero": score_zero,
            "score_missing": score_missing,
            "score_nonzero_ratio": score_nonzero_ratio,
            "contract_ok": contract_ok,
            "contract_errors": contract_errors,
            "contract_warnings": contract_warnings,
            "trade_can_proceed": trade_can_proceed,
        }
    
    count = 0
    try:
        with engine.begin() as conn:
            # 기존 locked watchlist 삭제 (같은 trade_date + locked=true 범위)
            conn.execute(
                text("DELETE FROM us_watchlist WHERE trade_date = :td AND locked = TRUE"),
                {"td": trade_date},
            )
            
            # 새 locked watchlist 저장
            for rank, e in enumerate(deduped_rows, start=1):
                data_source = e.get("meta", {}).get("data_source", "kis") if isinstance(e.get("meta"), dict) else "kis"
                
                # meta에 rank, prep_run_id 추가
                meta = _merge_us_daily_metrics_meta(e)
                if isinstance(meta, dict):
                    meta["prep_run_id"] = run_id
                    meta["locked_rank"] = rank
                
                conn.execute(
                    text("""
                        INSERT INTO us_watchlist 
                        (trade_date, symbol, exchange, strategy, score, meta, 
                         prep_status, locked, run_id, data_source)
                        VALUES (:td, :symbol, :exchange, :strategy, :score, CAST(:meta AS jsonb),
                                :prep_status, TRUE, :run_id, :data_source)
                        ON CONFLICT (trade_date, symbol, strategy)
                        DO UPDATE SET
                            score = EXCLUDED.score,
                            meta = EXCLUDED.meta,
                            prep_status = EXCLUDED.prep_status,
                            locked = EXCLUDED.locked,
                            run_id = EXCLUDED.run_id,
                            data_source = EXCLUDED.data_source,
                            updated_at = NOW()
                    """),
                    {
                        "td": trade_date,
                        "symbol": e["symbol"],
                        "exchange": e.get("exchange", "NASDAQ"),
                        "strategy": e.get("strategy", "unknown"),
                        "score": e.get("score"),
                        "meta": _json_param(meta),
                        "prep_status": prep_status,
                        "run_id": run_id,
                        "data_source": data_source,
                    },
                )
                count += 1
            
            # Roundtrip 검증: 저장된 row 수와 deduped unique count가 일치하는지 확인
            verify_row = conn.execute(
                text("""
                    SELECT COUNT(*) as cnt,
                           COUNT(DISTINCT symbol) as uniq_symbols
                    FROM us_watchlist
                    WHERE trade_date = :td AND locked = TRUE AND run_id = :run_id
                """),
                {"td": trade_date, "run_id": run_id},
            ).fetchone()
            
            verify_count = verify_row[0] if verify_row else 0
            uniq_symbols = verify_row[1] if verify_row else 0
            
            if verify_count != unique_count:
                logger.error(
                    "[US_WATCHLIST][ROUNDTRIP_FAIL] expected=%d saved=%d",
                    unique_count, verify_count
                )
                raise RuntimeError(
                    f"[US_WATCHLIST][ROUNDTRIP_FAIL] expected={unique_count} saved={verify_count}"
                )
            
            logger.info(
                "[US_WATCHLIST][ROUNDTRIP_OK] rows=%d uniq_symbols=%d",
                verify_count, uniq_symbols
            )
        
        logger.info(
            "[US_WATCHLIST][LOCK_SAVE] trade_date=%s raw=%d unique=%d duplicate=%d score_nonzero=%d",
            trade_date, raw_count, unique_count, duplicate_count, score_nonzero
        )
        
        return {
            "raw_count": raw_count,
            "unique_count": unique_count,
            "duplicate_count": duplicate_count,
            "saved_count": unique_count,  # backward compatible
            "score_nonzero": score_nonzero,
            "score_zero": score_zero,
            "score_missing": score_missing,
            "score_nonzero_ratio": score_nonzero_ratio,
            "contract_ok": contract_ok,
            "contract_errors": contract_errors,
            "contract_warnings": contract_warnings,
            "trade_can_proceed": trade_can_proceed,
        }
    except Exception as exc:
        logger.error("[US_WATCHLIST][LOCK_SAVE][ERROR] %s", exc)
        return {
            "raw_count": raw_count,
            "unique_count": 0,
            "duplicate_count": 0,
            "saved_count": 0,
            "score_nonzero": 0,
            "score_zero": 0,
            "score_missing": 0,
            "score_nonzero_ratio": 0.0,
            "contract_ok": False,
            "contract_errors": [str(exc)],
            "contract_warnings": [],
            "trade_can_proceed": False,
        }


def load_locked_us_watchlist(
    trade_date: str,
    min_count: int = 1,
    allow_degraded: bool = True,
    timeout_sec: int = 20,
) -> list[dict]:
    """
    당일 locked watchlist 조회.
    
    한국장 패턴 적용:
    1. DB 로드
    2. 로드 후 canonicalization (DB에서 Decimal/string으로 온 score를 복구)
    3. 최소 count 검증
    
    Args:
        trade_date: 미국장 거래일
        min_count: 최소 항목 수
        allow_degraded: DEGRADED 상태 허용 여부
    
    Returns:
        list of dicts with symbol, exchange, strategy, score, meta, prep_status, run_id, data_source
        빈 리스트 [] if not found or count < min_count
    """
    from trader.us.score_columns import canonicalize_us_watchlist_row
    load_started = time.monotonic()
    logger.info(
        "[US_WATCHLIST][LOCK_LOAD][START] trade_date=%s timeout_sec=%d",
        trade_date,
        timeout_sec,
    )
    
    engine = _get_engine_or_none()
    if engine is None:
        mem_locked = [w for w in _MEM_WATCHLIST if w.get("locked") and w.get("trade_date") == trade_date]
        elapsed_ms = int((time.monotonic() - load_started) * 1000)
        logger.info(
            "[US_WATCHLIST][LOCK_LOAD][DONE] count=%d elapsed_ms=%d source=in_memory",
            len(mem_locked),
            elapsed_ms,
        )
        return mem_locked
    
    try:
        with engine.begin() as conn:
            timeout_ms = max(1000, min(int(timeout_sec * 1000), 5000))
            # Use set_config() with true for local scope
            _set_statement_timeout(conn, timeout_ms)
            logger.info(
                "[US_DB][STATEMENT_TIMEOUT] op=load_locked_us_watchlist timeout_ms=%d",
                timeout_ms,
            )
            rows = conn.execute(
                text("""
                    SELECT symbol, exchange, strategy, score, meta, 
                           prep_status, run_id, data_source, created_at, updated_at
                    FROM us_watchlist
                    WHERE trade_date = :td
                      AND locked = TRUE
                    ORDER BY score DESC NULLS LAST, symbol ASC
                """),
                {"td": trade_date},
            ).fetchall()
            
            raw_result = [dict(r._mapping) for r in rows]
            
            if len(raw_result) < min_count:
                elapsed_ms = int((time.monotonic() - load_started) * 1000)
                logger.warning(
                    "[US_WATCHLIST][LOCK_LOAD][INSUFFICIENT] trade_date=%s count=%d min=%d elapsed_ms=%d",
                    trade_date, len(raw_result), min_count, elapsed_ms
                )
                logger.info(
                    "[US_WATCHLIST][LOCK_LOAD][DONE] trade_date=%s count=%d status=INSUFFICIENT elapsed_ms=%d",
                    trade_date, len(raw_result), elapsed_ms
                )
                return []
            
            # DEGRADED 체크
            if raw_result and not allow_degraded:
                first_status = raw_result[0].get("prep_status")
                if first_status == "DEGRADED":
                    elapsed_ms = int((time.monotonic() - load_started) * 1000)
                    logger.warning(
                        "[US_WATCHLIST][LOCK_LOAD][DEGRADED_BLOCKED] trade_date=%s status=%s elapsed_ms=%d",
                        trade_date, first_status, elapsed_ms
                    )
                    logger.info(
                        "[US_WATCHLIST][LOCK_LOAD][DONE] trade_date=%s count=%d status=DEGRADED_BLOCKED elapsed_ms=%d",
                        trade_date, len(raw_result), elapsed_ms
                    )
                    return []
            
            # ── Canonicalization (DB 로드 후 score alias 복구) ──────────────────
            canonical_result = []
            for row in raw_result:
                try:
                    canonical = canonicalize_us_watchlist_row(row)
                    canonical_result.append(canonical)
                except Exception as exc:
                    logger.warning(
                        "[US_WATCHLIST][LOAD_CANONICALIZE_FAIL] symbol=%s: %s",
                        row.get("symbol"), exc
                    )
                    # 실패해도 원본 추가 (backward compatible)
                    canonical_result.append(row)
            
            # Score stats 로깅
            from trader.us.score_columns import collect_us_score_nonzero_stats
            stats = collect_us_score_nonzero_stats(canonical_result)
            
            logger.info(
                "[US_WATCHLIST][LOCK_LOAD][DONE] trade_date=%s count=%d status=%s "
                "score_nonzero=%d score_zero=%d missing=%d ratio=%.4f elapsed_ms=%d",
                trade_date, len(canonical_result), 
                canonical_result[0].get("prep_status") if canonical_result else "N/A",
                stats["score_nonzero"], stats["score_zero"], stats["score_missing"],
                stats["score_nonzero_ratio"],
                int((time.monotonic() - load_started) * 1000),
            )
            
            return canonical_result
    except Exception as exc:
        elapsed_ms = int((time.monotonic() - load_started) * 1000)
        err_msg = str(exc).lower()
        if "statement timeout" in err_msg:
            logger.error(
                "[US_WATCHLIST][LOCK_LOAD][TIMEOUT] timeout_sec=%d elapsed_ms=%d",
                timeout_sec,
                elapsed_ms,
            )
            # Re-raise timeout errors so guard scripts can detect them
            raise RuntimeError(f"US watchlist load timeout after {timeout_sec}s") from exc
        logger.error("[US_WATCHLIST][LOCK_LOAD][ERROR] %s elapsed_ms=%d", exc, elapsed_ms)
        # Re-raise DB errors so guard scripts can distinguish from empty results
        raise RuntimeError(f"US watchlist load DB error: {exc}") from exc


def load_locked_us_watchlist_strict(
    trade_date: str,
    expected_run_id: str | None = None,
    min_count: int = 10,
    allow_degraded: bool = False,
    require_status: tuple = ("OK", "OK_WITH_WARNINGS"),
) -> dict:
    """Strict locked watchlist 조회 및 contract 검증.
    
    한국장 PB1처럼 엄격한 입력 검증을 수행합니다.
    
    Args:
        trade_date: 미국장 거래일
        expected_run_id: 기대하는 prep run_id (있으면 검증)
        min_count: 최소 항목 수
        allow_degraded: DEGRADED 상태 허용 여부
        require_status: 허용되는 prep_status tuple
        
    Returns:
        {
            "status": "OK" | "ERROR",
            "rows": list[dict],
            "run_id": str,
            "trade_date": str,
            "count": int,
            "source": "db_us_locked_watchlist",
            "errors": list[str],
            "warnings": list[str],
        }
    """
    engine = _get_engine_or_none()
    result = {
        "status": "ERROR",
        "rows": [],
        "run_id": "",
        "trade_date": trade_date,
        "count": 0,
        "source": "db_us_locked_watchlist",
        "errors": [],
        "warnings": [],
    }
    
    if engine is None:
        # in-memory fallback
        mem_locked = [w for w in _MEM_WATCHLIST if w.get("locked") and w.get("trade_date") == trade_date]
        if len(mem_locked) < min_count:
            result["errors"].append(f"in-memory count {len(mem_locked)} < min {min_count}")
            logger.warning("[US_WATCHLIST][LOCK_LOAD][STRICT][FAIL] in-memory insufficient")
            return result
        result["status"] = "OK"
        result["rows"] = mem_locked
        result["count"] = len(mem_locked)
        return result
    
    try:
        with engine.connect() as conn:
            rows = conn.execute(
                text("""
                    SELECT symbol, exchange, strategy, score, rank, meta, 
                           prep_status, run_id, data_source, locked, created_at, updated_at
                    FROM us_watchlist
                    WHERE trade_date = :td
                      AND locked = TRUE
                    ORDER BY rank ASC, score DESC NULLS LAST, symbol ASC
                """),
                {"td": trade_date},
            ).fetchall()
            
            rows_list = [dict(r._mapping) for r in rows]
            
            # 최소 개수 검증
            if len(rows_list) < min_count:
                result["errors"].append(f"count {len(rows_list)} < min {min_count}")
                logger.error(
                    "[US_WATCHLIST][LOCK_LOAD][STRICT][FAIL] trade_date=%s count=%d min=%d",
                    trade_date, len(rows_list), min_count
                )
                return result
            
            # run_id 확인
            run_ids = {r.get("run_id") for r in rows_list if r.get("run_id")}
            if not run_ids:
                result["errors"].append("no run_id found in watchlist rows")
                logger.error("[US_WATCHLIST][LOCK_LOAD][STRICT][FAIL] no_run_id")
                return result
            
            if len(run_ids) > 1:
                result["warnings"].append(f"multiple run_ids: {run_ids}")
                logger.warning("[US_WATCHLIST][LOCK_LOAD][STRICT][WARN] multiple_run_ids=%s", run_ids)
            
            common_run_id = rows_list[0].get("run_id", "")
            
            # expected_run_id 검증
            if expected_run_id and common_run_id != expected_run_id:
                result["errors"].append(f"run_id mismatch: expected={expected_run_id} actual={common_run_id}")
                logger.error("[US_WATCHLIST][LOCK_LOAD][STRICT][FAIL] run_id_mismatch")
                return result
            
            # prep_status 검증
            prep_statuses = {r.get("prep_status") for r in rows_list if r.get("prep_status")}
            if prep_statuses:
                common_status = rows_list[0].get("prep_status", "")
                if common_status not in require_status:
                    if not allow_degraded or common_status != "DEGRADED":
                        result["errors"].append(f"prep_status={common_status} not in {require_status}")
                        logger.error(
                            "[US_WATCHLIST][LOCK_LOAD][STRICT][FAIL] prep_status=%s not_allowed",
                            common_status
                        )
                        return result
            
            # schema 검증
            required_fields = ["symbol", "exchange", "score", "rank", "locked"]
            for idx, row in enumerate(rows_list):
                for field in required_fields:
                    if field not in row or row[field] is None:
                        result["errors"].append(f"row {idx} missing field: {field}")
                        logger.error("[US_WATCHLIST][LOCK_LOAD][STRICT][FAIL] missing_field=%s row=%d", field, idx)
                        return result
            
            # symbol 중복 검증
            symbols = [r["symbol"] for r in rows_list]
            if len(symbols) != len(set(symbols)):
                result["errors"].append("duplicate symbols found")
                logger.error("[US_WATCHLIST][LOCK_LOAD][STRICT][FAIL] duplicate_symbols")
                return result
            
            # rank 중복 검증
            ranks = [r.get("rank") for r in rows_list if r.get("rank") is not None]
            if len(ranks) != len(set(ranks)):
                result["errors"].append("duplicate ranks found")
                logger.error("[US_WATCHLIST][LOCK_LOAD][STRICT][FAIL] duplicate_ranks")
                return result
            
            # 성공
            result["status"] = "OK"
            result["rows"] = rows_list
            result["run_id"] = common_run_id
            result["count"] = len(rows_list)
            
            logger.info(
                "[US_WATCHLIST][LOCK_LOAD][STRICT][OK] trade_date=%s run_id=%s count=%d status=%s",
                trade_date, common_run_id, len(rows_list), rows_list[0].get("prep_status") if rows_list else "N/A"
            )
            
            return result
            
    except Exception as exc:
        result["errors"].append(f"exception: {exc}")
        logger.error("[US_WATCHLIST][LOCK_LOAD][STRICT][ERROR] %s", exc)
        return result


def count_us_watchlist(trade_date: str, locked_only: bool = True) -> int:
    """us_watchlist 항목 수 조회."""
    engine = _get_engine_or_none()
    if engine is None:
        if locked_only:
            return len([w for w in _MEM_WATCHLIST if w.get("locked") and w.get("trade_date") == trade_date])
        return len([w for w in _MEM_WATCHLIST if w.get("trade_date") == trade_date])
    
    try:
        with engine.connect() as conn:
            if locked_only:
                row = conn.execute(
                    text("SELECT COUNT(*) as cnt FROM us_watchlist WHERE trade_date = :td AND locked = TRUE"),
                    {"td": trade_date},
                ).fetchone()
            else:
                row = conn.execute(
                    text("SELECT COUNT(*) as cnt FROM us_watchlist WHERE trade_date = :td"),
                    {"td": trade_date},
                ).fetchone()
            return row[0] if row else 0
    except Exception as exc:
        logger.error("[US_WATCHLIST][COUNT][ERROR] %s", exc)
        return 0


def _pick_us_orders_side_col(conn: object) -> "str | None":
    """us_orders 테이블에서 실제 존재하는 side/direction 컬럼을 반환한다.

    후보 우선순위: side > order_side > direction > buy_sell > ord_dvsn
    없으면 None 반환.
    """
    try:
        rows = conn.execute(
            text("""
                SELECT column_name
                FROM information_schema.columns
                WHERE table_name = 'us_orders'
            """)
        ).fetchall()
        existing = {r[0] for r in rows}
    except Exception as exc:
        logger.warning("[US_AM_ALREADY_RAN][SCHEMA_FETCH_ERROR] %s", exc)
        return None

    for candidate in ("side", "order_side", "direction", "buy_sell", "ord_dvsn"):
        if candidate in existing:
            return candidate
    return None


def check_us_am_already_ran(trade_date: str, timeout_sec: int = 5) -> dict:
    """Check if US AM session already ran for the given trade_date.

    오직 us_agent_runs의 완료 레코드만 확인한다.
    buy_orders 유무는 already_ran 판단에 사용하지 않는다.

    이유: buy_orders > 0이어도 exit monitoring은 반드시 계속해야 한다.
    buy_orders 기반 entry 차단은 check_us_am_entry_blocked()를 사용한다.

    FAIL-CLOSED: guard 조회 실패 시 already_ran=True 반환 (중복 실행 차단).

    Returns:
        dict with keys: already_ran (bool), guard_status, reason
    """
    engine = _get_engine_or_none()
    if engine is None:
        # In-memory: 세션 완료 마커가 없으므로 already_ran=False
        return {"already_ran": False, "guard_status": "IN_MEMORY", "reason": "in_memory_no_session_marker"}

    try:
        with engine.connect() as conn:
            # Set statement timeout
            conn.execute(text(f"SET LOCAL statement_timeout = '{timeout_sec * 1000}'"))

            # us_agent_runs 완료 레코드만 확인 — buy_orders 체크 제거
            agent_row = conn.execute(
                text("""
                    SELECT run_id, status, finished_at, result
                    FROM us_agent_runs
                    WHERE trade_date = :td
                      AND (mode = 'session-am' OR agent_name = 'am')
                      AND status = 'OK'
                      AND COALESCE(result->>'trade_runner_started', '0') IN ('1', 'true', 'True')
                      AND COALESCE(result->>'trade_status', status) = 'OK'
                    ORDER BY started_at DESC
                    LIMIT 1
                """),
                {"td": trade_date},
            ).fetchone()

            if agent_row:
                logger.info(
                    "[US_AM_ALREADY_RAN][CHECK] trade_date=%s found agent_run run_id=%s status=%s",
                    trade_date, agent_row[0], agent_row[1]
                )
                return {
                    "already_ran": True,
                    "guard_status": "FOUND_AGENT_RUN",
                    "reason": f"agent_run_status={agent_row[1]} runner_started=1",
                }

            # buy_orders 체크를 already_ran에서 제거
            # 당일 BUY 주문 존재 여부는 check_us_am_entry_blocked()로 별도 확인
            return {"already_ran": False, "guard_status": "NOT_FOUND", "reason": "no_prior_run"}

    except Exception as exc:
        logger.exception("[US_AM_ALREADY_RAN][FAILED_CLOSED] duplicate guard failed trade_date=%s", trade_date)
        return {
            "already_ran": True,
            "guard_status": "FAILED_CLOSED",
            "reason": "duplicate_guard_error",
            "error": str(exc),
        }


def check_us_am_entry_blocked(trade_date: str, timeout_sec: int = 5) -> dict:
    """당일 BUY 주문이 이미 있으면 entry를 차단한다 (세션 전체 종료 금지).

    check_us_am_already_ran()과 다르다:
    - already_ran → 세션 전체 skip (exit monitoring도 꺼짐)  ← 이걸 막는다
    - entry_blocked → 신규 BUY만 차단, exit monitoring 계속  ← 이 함수의 역할

    FAIL-OPEN: 조회 실패 시 entry_blocked=False (entry 허용) — exit monitoring 우선.

    Returns:
        dict with keys:
          entry_blocked (bool): True이면 신규 BUY intent 생성 금지
          buy_orders_count (int): 당일 BUY 주문 수
          guard_status: 상태 문자열
          reason: 차단 사유
    """
    try:
        count = get_today_buy_orders_count(trade_date=trade_date)
        return {
            "entry_blocked": count > 0,
            "buy_orders_count": count,
            "guard_status": "FOUND_BUY_ORDERS" if count > 0 else "NOT_FOUND",
            "reason": f"buy_orders_count={count}" if count > 0 else "no_buy_orders",
        }
    except Exception as exc:
        logger.warning(
            "[US_AM_ENTRY_BLOCKED][WARN] entry block check failed trade_date=%s error=%s "
            "(fail-open → entry_blocked=False)",
            trade_date, exc,
        )
        return {
            "entry_blocked": False,
            "buy_orders_count": 0,
            "guard_status": "FAILED_OPEN",
            "reason": "entry_block_check_error",
        }


def get_today_buy_orders_count(trade_date: str | None = None, env: str = "practice") -> int:
    """당일 BUY 주문 수의 canonical 조회 함수."""
    td = trade_date or _today()
    engine = _get_engine_or_none()
    if engine is None:
        return sum(
            1
            for o in _MEM_ORDERS
            if o.get("trade_date") == td
            and str(o.get("direction") or o.get("side") or "").upper() == "BUY"
        )

    try:
        with engine.connect() as conn:
            side_col = _pick_us_orders_side_col(conn)
            if side_col:
                order_row = conn.execute(
                    text(f"""
                        SELECT COUNT(*) AS cnt
                        FROM us_orders
                        WHERE trade_date = :td
                          AND {side_col} = 'BUY'
                    """),
                    {"td": td},
                ).fetchone()
                count = int(order_row[0]) if order_row else 0
                logger.info(
                    "[US_BUY_ORDERS][COUNT] trade_date=%s buy_orders_count=%d (col=%s env=%s)",
                    td,
                    count,
                    side_col,
                    env,
                )
                return count
            else:
                logger.warning(
                    "[US_BUY_ORDERS][SCHEMA_FALLBACK] side column missing trade_date=%s env=%s",
                    td,
                    env,
                )
            return 0

    except Exception as exc:
        logger.warning(
            "[US_BUY_ORDERS][WARN] trade_date=%s env=%s error=%s returning=0",
            td,
            env,
            exc,
        )
        return 0


def get_today_broker_progress_order_count(trade_date: str | None = None, env: str = "practice") -> int:
    """Count same-day orders that already reached submitted/ack/fill progression."""
    td = trade_date or _today()
    progressed_statuses = {
        "SUBMITTED", "SENT",
        "ACK", "ACKED", "ACCEPTED",
        "PARTIALLY_FILLED", "FILLED",
    }

    engine = _get_engine_or_none()
    if engine is None:
        return sum(
            1
            for o in _MEM_ORDERS
            if o.get("trade_date") == td
            and str(o.get("status") or "").upper() in progressed_statuses
        )

    try:
        with engine.connect() as conn:
            row = conn.execute(
                text(
                    """
                    SELECT COUNT(*) AS cnt
                    FROM us_orders
                    WHERE trade_date = :td
                      AND UPPER(COALESCE(status, '')) IN (
                        'SUBMITTED','SENT','ACK','ACKED','ACCEPTED','PARTIALLY_FILLED','FILLED'
                      )
                    """
                ),
                {"td": td},
            ).fetchone()
            count = int(row[0]) if row else 0
            logger.info(
                "[US_BROKER_PROGRESS_ORDERS][COUNT] trade_date=%s progressed_count=%d env=%s",
                td,
                count,
                env,
            )
            return count
    except Exception as exc:
        logger.warning(
            "[US_BROKER_PROGRESS_ORDERS][WARN] trade_date=%s env=%s error=%s returning=0",
            td,
            env,
            exc,
        )
        return 0


def check_us_afternoon_already_ran(trade_date: str, timeout_sec: int = 5) -> dict:
    """Check if US Afternoon session already ran for the given trade_date.

    Checks:
    1. us_agent_runs for mode='session-afternoon' or agent_name='afternoon'

    FAIL-CLOSED: guard 조회 실패 시 already_ran=True 반환.

    Returns:
        dict with keys: already_ran (bool), guard_status, reason
    """
    engine = _get_engine_or_none()
    if engine is None:
        found = any(
            o.get("trade_date") == trade_date
            and str(o.get("direction") or o.get("side") or "").upper() == "BUY"
            for o in _MEM_ORDERS
        )
        return {"already_ran": found, "guard_status": "IN_MEMORY", "reason": "in_memory_check"}

    try:
        with engine.connect() as conn:
            conn.execute(text(f"SET LOCAL statement_timeout = '{timeout_sec * 1000}'"))

            agent_row = conn.execute(
                text("""
                    SELECT run_id, status, finished_at, result
                    FROM us_agent_runs
                    WHERE trade_date = :td
                      AND (mode = 'session-afternoon' OR agent_name = 'afternoon')
                      AND status IN ('OK', 'OK_WITH_WARNINGS')
                      AND COALESCE(result->>'trade_runner_started', '0') IN ('1', 'true', 'True')
                    ORDER BY started_at DESC
                    LIMIT 1
                """),
                {"td": trade_date},
            ).fetchone()

            if agent_row:
                logger.info(
                    "[US_AFTERNOON_ALREADY_RAN][CHECK] trade_date=%s found agent_run run_id=%s status=%s",
                    trade_date, agent_row[0], agent_row[1],
                )
                return {
                    "already_ran": True,
                    "guard_status": "FOUND_AGENT_RUN",
                    "reason": f"agent_run_status={agent_row[1]} runner_started=1",
                }

            return {"already_ran": False, "guard_status": "NOT_FOUND", "reason": "no_prior_run"}

    except Exception as exc:
        logger.exception(
            "[US_AFTERNOON_ALREADY_RAN][FAILED_CLOSED] duplicate guard failed trade_date=%s",
            trade_date,
        )
        return {
            "already_ran": True,
            "guard_status": "FAILED_CLOSED",
            "reason": "duplicate_guard_error",
            "error": str(exc),
        }


# ---------------------------------------------------------------------------
# US Exit Position Resolver DB helpers
# ---------------------------------------------------------------------------

def verify_order_fill_accounting(*, trade_date: str, order_no: str) -> dict:
    """Verify order qty_filled against active actual/synthetic accounting evidence."""
    td, on = str(trade_date), str(order_no or "")
    if not td or not on:
        return {"status": "FILL_ACCOUNTING_IDENTITY_REQUIRED", "retry_order": False, "entry_fence": True}

    def _qty_from_rows(rows: list[dict]) -> tuple[int, int, int]:
        execution_qty = 0
        cumulative_qty = 0
        synthetic_qty = 0
        for fill in rows:
            meta = fill.get("meta") if isinstance(fill.get("meta"), dict) else _parse_json_meta(fill.get("meta"))
            if meta.get("accounting_active") is False:
                continue
            qty = int(fill.get("qty") or 0)
            evidence = str(meta.get("fill_evidence_type") or fill.get("fill_evidence_type") or "")
            if is_synthetic_fill_meta(meta):
                synthetic_qty = max(synthetic_qty, int(meta.get("cumulative_filled_qty") or qty or 0))
            elif _is_kis_execution_evidence(evidence):
                execution_qty += qty
            elif _is_kis_order_cumulative_evidence(evidence):
                cumulative_qty = max(cumulative_qty, int(meta.get("cumulative_filled_qty") or qty or 0))
            else:
                cumulative_qty = max(cumulative_qty, int(meta.get("cumulative_filled_qty") or qty or 0))
        if execution_qty > 0:
            return execution_qty, 0, execution_qty
        if cumulative_qty > 0:
            return cumulative_qty, 0, cumulative_qty
        return 0, synthetic_qty, synthetic_qty

    engine = _get_engine_or_none()
    if engine is None:
        orders = [o for o in _MEM_ORDERS if str(o.get("trade_date") or "") == td and str(o.get("order_no") or "") == on]
        if not orders:
            return {"status": "ORDER_NOT_FOUND", "retry_order": False, "entry_fence": True}
        order_qty = int(orders[-1].get("qty_filled") or 0)
        rows = [f for f in _MEM_FILLS if str(f.get("trade_date") or "") == td and str(f.get("order_no") or "") == on]
        actual_qty, synthetic_qty, total = _qty_from_rows(rows)
    else:
        with engine.begin() as conn:
            active_epoch_id = _active_us_epoch(conn)
            order_epoch_select = ", trading_epoch_id" if active_epoch_id else ""
            order_epoch_clause = " AND trading_epoch_id=:epoch_id" if active_epoch_id else ""
            order_params = {"td": td, "on": on}
            if active_epoch_id:
                order_params["epoch_id"] = active_epoch_id
            row = conn.execute(
                text("""SELECT qty_filled""" + order_epoch_select + """ FROM us_orders
                        WHERE trade_date=:td AND order_no=:on""" + order_epoch_clause),
                order_params,
            ).mappings().first()
            if not row:
                return {"status": "ORDER_NOT_FOUND", "retry_order": False, "entry_fence": True}
            order_epoch_id = _assert_us_order_epoch(dict(row), active_epoch_id)
            order_qty = int(row.get("qty_filled") or 0)
            fill_epoch_clause = " AND trading_epoch_id=:epoch_id" if order_epoch_id else ""
            fill_params = {"td": td, "on": on}
            if order_epoch_id:
                fill_params["epoch_id"] = order_epoch_id
            rows = [dict(r) for r in conn.execute(
                text("""SELECT qty, meta FROM us_fills WHERE trade_date=:td AND order_no=:on
                    """ + fill_epoch_clause + """
                    AND COALESCE((meta->>'accounting_active')::boolean,true)"""),
                fill_params,
            ).mappings().all()]
            actual_qty, synthetic_qty, total = _qty_from_rows(rows)
    if order_qty != total:
        return {"status": "FILL_ACCOUNTING_INVARIANT_FAILED", "retry_order": False, "entry_fence": True,
                "report_consistency": "FAILED", "order_qty_filled": order_qty, "active_fill_qty": total,
                "active_actual_qty": actual_qty, "active_synthetic_qty": synthetic_qty}
    return {"status": "OK", "order_qty_filled": order_qty, "active_fill_qty": total,
            "active_actual_qty": actual_qty, "active_synthetic_qty": synthetic_qty}

def load_us_positions_by_symbols(
    symbols: list[str],
    as_of: str | None = None,
) -> dict[str, dict]:
    """us_positions에서 심볼별 최신 포지션 조회.

    Parameters
    ----------
    symbols : list[str]
        조회할 심볼 목록 (대문자 정규화)
    as_of : str | None
        특정 날짜 기준 (None이면 최신)

    Returns
    -------
    dict[symbol, row_dict]
    """
    if not symbols:
        return {}

    normalized = [str(s).strip().upper() for s in symbols if s]
    engine = _get_engine_or_none()

    if engine is None:
        # Select the newest snapshot first (including zero-share tombstones).
        # Selecting a historical positive row after a later complete SELL
        # would resurrect a closed cycle as the parent of a new BUY.
        latest: dict[str, dict] = {}
        for pos in _MEM_POSITIONS:
            sym = str(pos.get("symbol") or "").strip().upper()
            snapshot_date = str(pos.get("as_of") or pos.get("trade_date") or "")
            if sym not in normalized or (as_of and snapshot_date > as_of):
                continue
            old = latest.get(sym)
            if old is None or snapshot_date >= str(old.get("as_of") or old.get("trade_date") or ""):
                latest[sym] = pos
        return {sym: row for sym, row in latest.items()
                if int(row.get("qty") or 0) > 0}

    try:
        with engine.connect() as conn:
            epoch_id = _active_us_epoch(conn)
            epoch_clause = " AND trading_epoch_id=:epoch_id" if epoch_id else ""
            epoch_params = {"epoch_id": epoch_id} if epoch_id else {}
            if as_of:
                rows = conn.execute(
                    text("""
                        SELECT DISTINCT ON (symbol) *
                        FROM us_positions
                        WHERE symbol = ANY(:syms)
                          AND as_of <= :as_of
                    """ + epoch_clause + """
                        ORDER BY symbol, as_of DESC
                    """),
                    {"syms": normalized, "as_of": as_of, **epoch_params},
                ).fetchall()
            else:
                rows = conn.execute(
                    text("""
                        SELECT DISTINCT ON (symbol) *
                        FROM us_positions
                        WHERE symbol = ANY(:syms)
                    """ + epoch_clause + """
                        ORDER BY symbol, as_of DESC
                    """),
                    {"syms": normalized, **epoch_params},
                ).fetchall()

            result = {}
            for row in rows:
                # SELECT * works with both pre-0062 CI fixtures and the
                # current scoped schema; never require a missing legacy column.
                # The later identity verification still requires explicit
                # original proof before any ORDER is allowed.
                d = dict(row._mapping)
                # A latest zero-share snapshot is terminal for this loader.
                # Do not fall back to an older held cycle by filtering in SQL.
                if int(d.get("qty") or 0) <= 0:
                    continue
                sym = str(d.get("symbol") or "").strip().upper()
                result[sym] = d
            return result
    except Exception as exc:
        logger.warning("[US_DB][load_us_positions_by_symbols][WARN] %s", exc)
        return {}


def load_latest_us_buy_fills_by_symbols(
    symbols: list[str],
    trade_date: str | None = None,
    lookback_days: int = 30,
) -> dict[str, dict]:
    """us_fills에서 심볼별 최신 BUY 체결 조회.

    Parameters
    ----------
    symbols : list[str]
        조회할 심볼 목록
    trade_date : str | None
        기준 거래일 (None이면 오늘)
    lookback_days : int
        조회 기간 (기준일 기준 N일 이내)

    Returns
    -------
    dict[symbol, fill_row_dict]
    """
    if not symbols:
        return {}

    normalized = [str(s).strip().upper() for s in symbols if s]
    engine = _get_engine_or_none()

    if engine is None:
        # in-memory fallback
        result: dict[str, dict] = {}
        for fill in _MEM_FILLS:
            if str(fill.get("side") or "").upper() != "BUY":
                continue
            sym = str(fill.get("symbol") or "").strip().upper()
            if sym in normalized and sym not in result:
                result[sym] = fill
        return result

    try:
        td = trade_date or _today()
        with engine.connect() as conn:
            epoch_id = _active_us_epoch(conn)
            sql = """
                    SELECT DISTINCT ON (symbol)
                        symbol, exchange, qty, price_usd,
                        filled_at, trade_date, client_order_key, order_no,
                        trading_epoch_id, meta
                    FROM us_fills
                    WHERE symbol = ANY(:syms)
                      AND side = 'BUY'
                      AND trade_date >= (:td::date - :lookback * INTERVAL '1 day')
                      AND trade_date <= :td::date
            """
            params = {"syms": normalized, "td": td, "lookback": lookback_days}
            if epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = epoch_id
            sql += " ORDER BY symbol, filled_at DESC"
            rows = conn.execute(text(sql), params).fetchall()

            result = {}
            cols = ["symbol", "exchange", "qty", "price_usd",
                    "filled_at", "trade_date", "client_order_key", "order_no",
                    "trading_epoch_id", "meta"]
            for row in rows:
                d = dict(zip(cols, row))
                sym = str(d.get("symbol") or "").strip().upper()
                result[sym] = d
            return result
    except Exception as exc:
        logger.warning("[US_DB][load_latest_us_buy_fills_by_symbols][WARN] %s", exc)
        return {}


def load_us_position_history_candidates(symbol: str, as_of: str | None = None) -> list[dict]:
    """Return recent positive position snapshots without collapsing by symbol/epoch."""
    sym = str(symbol or "").strip().upper()
    if not sym:
        return []
    td = str(as_of or _today())
    engine = _get_engine_or_none()
    if engine is None:
        candidates = [
            dict(row) for row in _MEM_POSITIONS
            if str(row.get("symbol") or "").strip().upper() == sym
            and str(row.get("as_of") or row.get("trade_date") or "") <= td
            and int(row.get("qty") or 0) > 0
        ]
        return sorted(candidates, key=lambda row: str(row.get("as_of") or ""), reverse=True)
    try:
        with engine.connect() as conn:
            rows = conn.execute(text("""
                SELECT *
                FROM us_positions
                WHERE UPPER(symbol)=:symbol AND as_of<=:as_of AND qty>0
                ORDER BY as_of DESC, created_at DESC
                LIMIT 2000
            """), {"symbol": sym, "as_of": td}).mappings().all()
        return [dict(row) for row in rows]
    except Exception as exc:
        logger.warning("[US_POSITIONS][HISTORY_CANDIDATES_WARN] symbol=%s err=%s", sym, exc)
        return []


def load_us_buy_fill_history_candidates(
    symbol: str, trade_date: str | None = None, lookback_days: int = 3650,
) -> list[dict]:
    """Return bounded BUY-fill candidates without selecting a symbol-only latest row."""
    sym = str(symbol or "").strip().upper()
    if not sym:
        return []
    td = str(trade_date or _today())
    engine = _get_engine_or_none()
    if engine is None:
        candidates = [
            dict(row) for row in _MEM_FILLS
            if str(row.get("symbol") or "").strip().upper() == sym
            and str(row.get("side") or "").upper() == "BUY"
            and str(row.get("trade_date") or "") <= td
        ]
        return sorted(
            candidates,
            key=lambda row: (str(row.get("trade_date") or ""), str(row.get("filled_at") or "")),
            reverse=True,
        )[:5000]
    try:
        with engine.connect() as conn:
            rows = conn.execute(text("""
                SELECT symbol, exchange, qty, price_usd, filled_at, trade_date,
                       client_order_key, order_no, trading_epoch_id, meta
                FROM us_fills
                WHERE UPPER(symbol)=:symbol AND side='BUY'
                  AND trade_date >= (CAST(:trade_date AS date) - :lookback * INTERVAL '1 day')
                  AND trade_date <= CAST(:trade_date AS date)
                ORDER BY trade_date DESC, filled_at DESC
                LIMIT 5000
            """), {"symbol": sym, "trade_date": td, "lookback": max(1, int(lookback_days))}).mappings().all()
        return [dict(row) for row in rows]
    except Exception as exc:
        logger.warning("[US_FILLS][HISTORY_CANDIDATES_WARN] symbol=%s err=%s", sym, exc)
        return []


def has_pending_order_for_symbol_side(
    symbol: str,
    side: str,
    trade_date: str | None = None,
    include_statuses: set[str] | None = None,
) -> bool:
    """Return True when same symbol/side/date has an unfilled real order."""
    statuses = include_statuses or {
        "ACK", "SUBMITTED", "PENDING", "PARTIALLY_FILLED", "RECONCILE_PENDING", "ACK_DB_FAILED",
    }
    td = trade_date or _today()
    sym = str(symbol or "").strip().upper()
    side_u = str(side or "").strip().upper()
    engine = _get_engine_or_none()
    if engine is None:
        return any(
            str(o.get("symbol") or "").strip().upper() == sym
            and str(o.get("side") or "").strip().upper() == side_u
            and str(o.get("trade_date") or "") == td
            and str(o.get("status") or "").upper() in statuses
            and not o.get("dry_run", False)
            for o in _MEM_ORDERS
        )
    try:
        with engine.begin() as conn:
            epoch_id = _active_us_epoch(conn)
            sql = """
                    SELECT 1 FROM us_orders
                    WHERE symbol=:symbol AND side=:side AND trade_date=:td
                      AND status = ANY(:statuses)
                      AND dry_run = FALSE
            """
            params = {"symbol": sym, "side": side_u, "td": td, "statuses": list(statuses)}
            if epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = epoch_id
            sql += " LIMIT 1"
            row = conn.execute(text(sql), params).first()
            return row is not None
    except Exception as exc:
        logger.error("[US_ORDERS][PENDING_SYMBOL_SIDE][ERROR] %s", exc)
        return False


def load_pending_order_symbols_for_side(*, symbols: list[str], side: str,
                                        trade_date: str, include_statuses: set[str]) -> set[str]:
    """One fresh, active-epoch durable pending-order read for a routing batch.

    No memory fallback, no stale cache, no silent False on database failure.
    The caller must still recheck canonical execution claims at native submit.
    """
    requested = sorted({str(x or "").strip().upper() for x in symbols if str(x or "").strip()})
    if not requested:
        return set()
    side_u = str(side or "").strip().upper()
    if side_u not in {"BUY", "SELL"} or not trade_date or not include_statuses:
        raise ValueError("pending_order_batch_scope_invalid")
    engine = _get_engine_or_none()
    if engine is None:
        raise RuntimeError("pending_order_batch_db_unavailable")
    with engine.begin() as conn:
        epoch = _active_us_epoch(conn, required=True)
        if not epoch:
            raise RuntimeError("pending_order_batch_epoch_unavailable")
        rows = conn.execute(text("""
            SELECT DISTINCT symbol FROM us_orders
            WHERE symbol = ANY(:symbols) AND side=:side AND trade_date=:td
              AND status = ANY(:statuses) AND dry_run=FALSE
              AND trading_epoch_id=:epoch_id
        """), {"symbols": requested, "side": side_u, "td": trade_date,
               "statuses": sorted(include_statuses), "epoch_id": epoch}).scalars().all()
    return {str(symbol).strip().upper() for symbol in rows}



def load_us_prep_entry_admission_snapshot(*, symbols: list[str], trade_date: str) -> dict:
    """Strict, single-transaction US practice PREP position/order snapshot.

    This is a candidate *screen*, not a KIS balance or order authorization.
    A missing epoch/database is an error, never evidence of zero holdings or
    outstanding orders. Live canonical order gates must revalidate all facts.
    """
    requested = sorted({str(x or "").strip().upper() for x in symbols if str(x or "").strip()})
    if not trade_date or len(requested) > 30:
        raise ValueError("US_PREP_ENTRY_SNAPSHOT_SCOPE_INVALID")
    if not requested:
        return {"held": set(), "pending": set()}
    engine = _get_engine_or_none()
    if engine is None:
        raise RuntimeError("US_PREP_ENTRY_SNAPSHOT_DB_UNAVAILABLE")
    with engine.begin() as conn:
        epoch = _active_us_epoch(conn, required=True)
        if not epoch:
            raise RuntimeError("US_PREP_ENTRY_SNAPSHOT_EPOCH_UNAVAILABLE")
        # Most recent row per symbol must include qty=0 tombstones; filtering
        # positive qty before DISTINCT ON could revive an already sold holding.
        positions = conn.execute(text("""
            SELECT DISTINCT ON (symbol) symbol, qty
            FROM us_positions
            WHERE symbol = ANY(:symbols) AND as_of <= CAST(:td AS date)
              AND trading_epoch_id = :epoch_id
            ORDER BY symbol, as_of DESC, created_at DESC, id DESC
        """), {"symbols": requested, "td": trade_date, "epoch_id": epoch}).all()
        held = {str(row[0]).strip().upper() for row in positions if int(row[1] or 0) > 0}
        pending_rows = conn.execute(text("""
            SELECT DISTINCT symbol FROM us_orders
            WHERE symbol = ANY(:symbols) AND side IN ('BUY','SELL')
              AND trade_date = CAST(:td AS date)
              AND status = ANY(:statuses) AND dry_run = FALSE
              AND trading_epoch_id = :epoch_id
        """), {"symbols": requested, "td": trade_date, "epoch_id": epoch,
               "statuses": ["ACK","SUBMITTED","PENDING","PARTIALLY_FILLED",
                            "RECONCILE_PENDING","ACK_DB_FAILED"]}).scalars().all()
        pending = {str(sym).strip().upper() for sym in pending_rows}
    return {"held": held, "pending": pending}



def find_recent_sell_ack(symbol: str, trade_date: str | None = None) -> dict | None:
    """Find the most recent same-day SELL ACK-like order for no-balance reconciliation."""
    statuses = {"ACK", "SUBMITTED", "PENDING", "PARTIALLY_FILLED", "RECONCILE_PENDING", "ACK_DB_FAILED"}
    td = trade_date or _today()
    sym = str(symbol or "").strip().upper()
    matches = [o for o in _MEM_ORDERS if str(o.get("symbol") or "").strip().upper() == sym and str(o.get("side") or "").upper() == "SELL" and str(o.get("trade_date") or "") == td and str(o.get("status") or "").upper() in statuses]
    if matches:
        return matches[-1]
    engine = _get_engine_or_none()
    if engine is None:
        return None
    try:
        with engine.begin() as conn:
            epoch_id = _active_us_epoch(conn)
            sql = """SELECT * FROM us_orders WHERE symbol=:symbol AND side='SELL' AND trade_date=:td
                  AND status = ANY(:statuses) AND dry_run = FALSE"""
            params = {"symbol": sym, "td": td, "statuses": list(statuses)}
            if epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = epoch_id
            sql += " ORDER BY updated_at DESC NULLS LAST, created_at DESC NULLS LAST LIMIT 1"
            row = conn.execute(text(sql), params).first()
            return dict(row._mapping) if row else None
    except Exception as exc:
        logger.error("[US_ORDERS][RECENT_SELL_ACK][ERROR] %s", exc)
        return None


def load_us_daily_orders_for_report(trade_date: str) -> list[dict]:
    """Load US-only order rows for daily report from us_orders.

    Uses trade_date first, then NY-day timestamp fallbacks. US reporting must
    not read KR/common order tables.
    """
    engine = _get_engine_or_none()
    if engine is None:
        return []
    from sqlalchemy import text
    from datetime import date, datetime, time, timedelta
    from zoneinfo import ZoneInfo

    def _rows(result) -> list[dict]:
        if hasattr(result, "mappings"):
            return [dict(r) for r in result.mappings().all()]
        return [dict(r) for r in result]

    ny = ZoneInfo("America/New_York")
    utc = ZoneInfo("UTC")
    d = date.fromisoformat(trade_date)
    start_utc = datetime.combine(d, time.min, tzinfo=ny).astimezone(utc).isoformat()
    end_utc = datetime.combine(d + timedelta(days=1), time.min, tzinfo=ny).astimezone(utc).isoformat()
    try:
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
            epoch_id = _active_us_epoch(conn)
            epoch_clause = " AND trading_epoch_id=:epoch_id" if epoch_id else ""
            epoch_params = {"epoch_id": epoch_id} if epoch_id else {}
            queries = [("SELECT * FROM us_orders WHERE trade_date = :td" + epoch_clause,
                        {"td": trade_date, **epoch_params})]
            for col in ("created_at", "updated_at", "submitted_at", "acked_at"):
                queries.append((f"SELECT * FROM us_orders WHERE {col} >= :start_ts AND {col} < :end_ts" + epoch_clause,
                                {"start_ts": start_utc, "end_ts": end_utc, **epoch_params}))
            for sql, params in queries:
                try:
                    rows = _rows(conn.execute(text(sql), params))
                    if rows:
                        return rows
                except Exception:
                    continue
    except Exception:
        logger.exception("[US_ORDERS][REPORT_LOAD][WARN] trade_date=%s", trade_date)
    return []


@dataclass(frozen=True)
class CommittedBuyNotionalResult:
    available: bool
    notional_usd: float
    row_count: int
    error: str | None = None


def load_today_committed_buy_notional_result(trade_date: str, env: str = "practice", include_pending: bool = True) -> CommittedBuyNotionalResult:
    """Strict risk-data load that distinguishes a healthy zero from DB failure."""
    engine = _get_engine_or_none()
    if engine is None:
        return CommittedBuyNotionalResult(False, 0.0, 0, "orders_db_engine_unavailable")
    from sqlalchemy import text
    try:
        with engine.connect() as conn:
            epoch_id = _active_us_epoch(conn)
            params = {"td": trade_date}
            if epoch_id:
                query = """
                    SELECT o.*, i.notional_usd AS intent_notional_usd,
                           i.limit_price_usd AS intent_limit_price_usd,
                           i.meta AS intent_meta
                    FROM us_orders o
                    LEFT JOIN us_order_intents i
                      ON i.client_order_key = o.client_order_key
                     AND i.trading_epoch_id=o.trading_epoch_id
                    WHERE o.trade_date = :td AND o.trading_epoch_id=:epoch_id
                """
                params["epoch_id"] = epoch_id
            else:
                query = """
                    SELECT o.*, i.notional_usd AS intent_notional_usd,
                           i.limit_price_usd AS intent_limit_price_usd,
                           i.meta AS intent_meta
                    FROM us_orders o
                    LEFT JOIN us_order_intents i
                      ON i.client_order_key = o.client_order_key
                    WHERE o.trade_date = :td
                """
            result = conn.execute(text(query), params)
            rows = [dict(row) for row in result.mappings().all()] if hasattr(result, "mappings") else [dict(row) for row in result]
    except Exception as exc:
        return CommittedBuyNotionalResult(False, 0.0, 0, f"{type(exc).__name__}: {exc}")
    statuses = {
        "ACK", "SUBMITTED", "PARTIALLY_FILLED", "FILLED",
        "RECONCILE_PENDING", "ACK_DB_FAILED", "DRY_RUN",
    }
    if include_pending:
        statuses.add("PENDING")
    seen: set[str] = set()
    total = 0.0
    for index, row in enumerate(rows):
        if str(row.get("side") or "").upper() != "BUY" or str(row.get("status") or "").upper() not in statuses:
            continue
        order_meta = _parse_json_meta(row.get("meta"))
        intent_meta = _parse_json_meta(row.get("intent_meta"))
        persisted_env = str(row.get("env") or "").strip().lower()
        if persisted_env in {"unknown", "unavailable", "legacy_unknown"}:
            persisted_env = ""
        row_env = str(
            persisted_env
            or order_meta.get("env") or order_meta.get("kis_env")
            or intent_meta.get("env") or intent_meta.get("kis_env")
            or ""
        ).strip().lower()
        if not row_env:
            return CommittedBuyNotionalResult(
                False, 0.0, len(rows),
                f"committed_buy_environment_unavailable key={row.get('client_order_key')}",
            )
        if row_env != str(env or "practice").lower():
            continue
        key = str(row.get("client_order_key") or row.get("order_key") or row.get("order_no") or f"row:{index}")
        if key in seen:
            continue
        seen.add(key)
        explicit_price = (
            order_meta.get("requested_price_usd") or order_meta.get("order_price_usd")
            or intent_meta.get("requested_price_usd") or row.get("intent_limit_price_usd")
        )
        notional = (
            row.get("committed_notional_usd")
            or row.get("intent_notional_usd")
            or order_meta.get("requested_notional_usd")
            or intent_meta.get("requested_notional_usd")
        )
        if notional in (None, "") and explicit_price not in (None, ""):
            try:
                notional = int(row.get("qty_requested") or 0) * float(explicit_price)
            except (TypeError, ValueError):
                notional = None
        try:
            notional_value = float(notional)
        except (TypeError, ValueError):
            notional_value = 0.0
        if notional_value <= 0:
            return CommittedBuyNotionalResult(
                False, 0.0, len(rows),
                f"committed_buy_notional_unavailable key={key}",
            )
        total += notional_value
    return CommittedBuyNotionalResult(True, total, len(rows), None)


def load_today_committed_buy_notional(trade_date: str, env: str = "practice", include_pending: bool = True) -> float:
    result = load_today_committed_buy_notional_result(trade_date, env, include_pending)
    if not result.available:
        raise RuntimeError(result.error or "committed_buy_notional_unavailable")
    return result.notional_usd
