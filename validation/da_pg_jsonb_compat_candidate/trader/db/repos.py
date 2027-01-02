from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta
import hashlib
import json
import logging, os
import time
import subprocess
from pathlib import Path
from functools import lru_cache
from typing import Any, Dict, Iterable, List, Optional
from uuid import UUID, uuid4

import pandas as pd
import pytz
import sqlalchemy as sa
from sqlalchemy.exc import OperationalError, StatementError, IntegrityError, DBAPIError, ProgrammingError, TimeoutError as SATimeoutError
from sqlalchemy import Engine, and_, func, or_, select, bindparam
from sqlalchemy.dialects.postgresql import insert as pg_insert

from .schema import (
    FILLS,
    LEDGER_EVENTS,
    ORDERS,
    POSITIONS,
    PRICE_DAILY,
    RUNS,
    UNIVERSE_MEMBERS,
    UNIVERSE_CURRENT,
    UNIVERSE_RUNS,
    PB1_WATCHLIST,
    SchemaTables,
    schema_for_engine,
    uuid_value_for_url,
)
from trader.db.json_safe import json_sanitize
from trader.trade_plan import parse_plan_bool
from trader.db.engine import safe_read_mappings, dispose_engine_safely
from trader.db.retry import run_with_db_retry
from trader.constants import (
    CRITICAL_SCORED_COLS,
    FINAL30_SCORED_IDENTITY_COLS,
    FINAL30_SCORED_PERSIST_COLS,
    FLOW_OPTIONAL_COLS,
    OPTIONAL_FLOW_COLS,
    REQUIRED_FINAL30_SCORED_COLS,
)
from trader.final30_quality import normalize_final30_contract_row, summarize_final30_quality, verify_final30_scored_rows
from trader.indicators import safe_nullable_float
from trader.time_utils import now_kst
from trader.time_coerce import to_date
from trader.run_context import RunContext
from trader.utils.ids import assert_uuid
from trader.account_state import get_account_key
from trader.db.trading_epoch import active_trading_epoch_id, trading_epoch_enforced
from trader.kr.realized_pnl_truth import verified_sell_fill_price, verified_finite_amount

logger = logging.getLogger(__name__)


KR_BUY_ENTRY_CONTRACT_VERSION = "kr_buy_entry_contract_v1"


def _proven_kr_pb1_before_kis_request(order: dict[str, Any]) -> bool:
    """Only explicit local pre-HTTP failure permits claim release; never infer from absent ID."""
    if str(order.get("status") or "").upper() != "ERROR":
        return False
    if any(order.get(field) is not None for field in (
        "submitted_at", "acked_at", "kis_odno", "broker_order_id",
    )):
        return False
    response = order.get("response_json")
    if isinstance(response, str):
        try:
            response = json.loads(response)
        except (ValueError, TypeError):
            return False
    if not isinstance(response, dict):
        return False
    return (
        response.get("broker_submit") is False
        and str(response.get("rt_cd") or "") == "LOCAL_SUBMIT_FAILURE"
        and str(response.get("msg_cd") or "") == "KisTemporaryError"
        and str(response.get("msg1") or "").strip()
        == "KR_TICK_DEADLINE_EXHAUSTED_BEFORE_KIS_REQUEST"
    )


def _kr_buy_entry_contract_payload(request_json: dict[str, Any]) -> dict[str, Any]:
    """Return the immutable fields reconciliation needs to promote a BUY fill."""
    plan = request_json.get("entry_exit_plan")
    return {
        "entry_exit_plan": json_sanitize(plan) if isinstance(plan, dict) else {},
        "pre_order_holding_qty": request_json.get("pre_order_holding_qty"),
        "requested_qty": request_json.get("requested_qty"),
        "submitted_qty": request_json.get("submitted_qty"),
        "balance_snapshot_id": request_json.get("balance_snapshot_id"),
        "client_order_key": request_json.get("client_order_key"),
        "position_cycle_id": request_json.get("position_cycle_id"),
        "portfolio_epoch_id": request_json.get("portfolio_epoch_id"),
        "trading_epoch_id": request_json.get("trading_epoch_id"),
    }


def _kr_buy_entry_contract_hash(request_json: dict[str, Any]) -> str:
    canonical = json.dumps(
        _kr_buy_entry_contract_payload(request_json),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _kr_entry_exit_plan_sha256(plan: Any) -> str:
    payload = json_sanitize(plan) if isinstance(plan, dict) else {}
    canonical = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _kr_parent_contract_binding_hash(request_json: dict[str, Any]) -> str:
    """Bind a pyramid/add BUY to the already-open lifecycle without changing v1 root hashes."""
    payload = {
        "parent_entry_contract_sha256": request_json.get("parent_entry_contract_sha256"),
        "parent_position_cycle_id": request_json.get("parent_position_cycle_id"),
        "parent_portfolio_epoch_id": request_json.get("parent_portfolio_epoch_id"),
        "entry_contract_sha256": request_json.get("entry_contract_sha256"),
        "position_cycle_id": request_json.get("position_cycle_id"),
        "portfolio_epoch_id": request_json.get("portfolio_epoch_id"),
        "trading_epoch_id": request_json.get("trading_epoch_id"),
    }
    canonical = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _assert_kr_buy_entry_contract(request_json: Any) -> None:
    """Fail closed when a persisted KR BUY cannot be reconciled after restart."""
    if not isinstance(request_json, dict):
        raise RuntimeError("KR_BUY_ENTRY_CONTRACT_NOT_JSON")
    payload = _kr_buy_entry_contract_payload(request_json)
    missing = []
    if not payload["entry_exit_plan"]:
        missing.append("entry_exit_plan")
    if payload["pre_order_holding_qty"] is None:
        missing.append("pre_order_holding_qty")
    if int(payload["requested_qty"] or 0) <= 0:
        missing.append("requested_qty")
    if int(payload["submitted_qty"] or 0) <= 0:
        missing.append("submitted_qty")
    for field in ("client_order_key", "position_cycle_id", "portfolio_epoch_id"):
        if not str(payload[field] or "").strip():
            missing.append(field)
    expected_hash = _kr_buy_entry_contract_hash(request_json)
    if request_json.get("entry_contract_version") != KR_BUY_ENTRY_CONTRACT_VERSION:
        missing.append("entry_contract_version")
    if request_json.get("entry_contract_sha256") != expected_hash:
        missing.append("entry_contract_sha256")

    parent_sha = str(request_json.get("parent_entry_contract_sha256") or "").strip()
    if parent_sha:
        parent_cycle = str(request_json.get("parent_position_cycle_id") or "").strip()
        parent_epoch = str(request_json.get("parent_portfolio_epoch_id") or "").strip()
        if not parent_cycle:
            missing.append("parent_position_cycle_id")
        if not parent_epoch:
            missing.append("parent_portfolio_epoch_id")
        if parent_cycle and parent_cycle != str(payload.get("position_cycle_id") or ""):
            missing.append("parent_position_cycle_id_mismatch")
        if parent_epoch and parent_epoch != str(payload.get("portfolio_epoch_id") or ""):
            missing.append("parent_portfolio_epoch_id_mismatch")
        if request_json.get("parent_contract_binding_sha256") != _kr_parent_contract_binding_hash(request_json):
            missing.append("parent_contract_binding_sha256")

    if missing:
        raise RuntimeError(f"KR_BUY_ENTRY_CONTRACT_INVALID:{','.join(missing)}")



def _assert_kr_buy_intent_readback(persisted: Any, expected: dict[str, Any]) -> None:
    """Verify a BUY intent inside its insert transaction, before broker submission.

    PostgreSQL deployments may expose request_json as TEXT; JSON/JSONB
    drivers may instead return a mapping. Decode exactly once and use the
    same object for all contract, parity and hash checks. No repair or
    mutation of the persisted contract is permitted at this boundary.
    """
    from collections.abc import Mapping

    if isinstance(persisted, str):
        try:
            persisted = json.loads(persisted)
        except (ValueError, TypeError) as exc:
            raise RuntimeError("KR_BUY_ENTRY_CONTRACT_NOT_JSON") from exc
    if not isinstance(persisted, Mapping):
        raise RuntimeError("KR_BUY_ENTRY_CONTRACT_NOT_JSON")
    persisted = dict(persisted)
    _assert_kr_buy_entry_contract(persisted)

    if (expected.get("kr_us_profit_contract") is not None
            or persisted.get("kr_us_profit_contract") is not None):
        from trader.kr.us_standard_profit_parity import verified_contract

        frozen_parity = persisted.get("kr_us_profit_contract")
        entry_meta = persisted.get("entry_meta")
        if (
            not isinstance(frozen_parity, dict)
            or not isinstance(entry_meta, dict)
            or not verified_contract(frozen_parity)
            or frozen_parity != expected.get("kr_us_profit_contract")
            or entry_meta.get("kr_us_profit_contract") != frozen_parity
        ):
            raise RuntimeError("KR_PROFIT_PARITY_BUY_PERSISTENCE_MISMATCH")
    if _kr_buy_entry_contract_hash(persisted) != _kr_buy_entry_contract_hash(expected):
        raise RuntimeError("KR_BUY_ENTRY_CONTRACT_PERSISTENCE_MISMATCH")


def _is_transient_db_connection_exception(exc: BaseException) -> bool:
    text = f"{type(exc).__module__}.{type(exc).__name__}: {exc}".lower()
    return any(
        needle in text
        for needle in (
            "edbhandlerexited",
            "connection to database closed",
            "rollback failure",
            "sqlalchemy.exc.internalerror",
            "psycopg.errors.internalerror",
            "internalerror_",
        )
    )


def _normalize_run_id_text(value: Any | None) -> str | None:
    if value is None:
        return None
    text_value = str(value).strip()
    return text_value or None


def _resolve_internal_run_id_or_none(
    conn: "sa.Connection",
    schema: "SchemaTables",
    run_id: Any,
) -> str | None:
    """GitHub numeric run_id는 내부 runs.run_id로 사용하지 않는다.

    - GitHub GITHUB_RUN_ID는 순수 숫자 문자열이므로 runs.run_id(UUID)가 아님.
    - runs.run_id에 없는 값이면 None으로 대체하여 FK 위반 방지.
    """
    if run_id is None:
        return None
    raw = str(run_id).strip()
    if not raw or raw.lower() in {"none", "null", ""}:
        return None
    # GitHub run id는 순수 숫자 문자열 → 내부 UUID 아님
    if raw.isdigit():
        logger.info(
            "[DB][LEDGER_EVENT][RUN_ID_RESOLVE] input=%s resolved_run_id=None reason=github_run_id_not_internal_uuid",
            raw,
        )
        return None
    # runs 테이블에 존재하는지 확인
    try:
        exists = conn.execute(
            sa.select(schema.runs.c.run_id).where(schema.runs.c.run_id == raw).limit(1)
        ).scalar_one_or_none()
        if exists:
            return raw
        logger.warning(
            "[DB][LEDGER_EVENT][RUN_ID_RESOLVE] input=%s resolved_run_id=None reason=run_id_not_found_in_runs",
            raw,
        )
        return None
    except Exception as exc:
        logger.warning(
            "[DB][LEDGER_EVENT][RUN_ID_RESOLVE][FAIL] input=%s resolved_run_id=None err_type=%s err=%s",
            raw,
            type(exc).__name__,
            exc,
        )
        return None

__all__ = [
    "RunsRepo",
    "UniverseRepo",
    "OrdersRepo",
    "FillsRepo",
    "PositionsRepo",
    "PracticeAccountResetRepo",
    "LedgerEventsRepo",
    "ReconcileLogRepo",
    "PositionRepo",  # Backward compatibility
    "WatchlistRepo",
    "DerivedMinerviniRepo",
    "DerivedFlowRepo",
    "WatchlistSnapshotRepo",
    "MinerviniSnapshotRepo",
    "EntryDecisionRepo",
    "ExitAnalysisRepo",
    "save_watchlist",
    "load_watchlist",
    "save_pb1_watchlist_rows",
    "load_pb1_watchlist_codes",
    "load_watchlist_scored",
    "load_final30_scored_exact",
    "load_final30_scored_db_only",
    "load_exact_final30_scored",
    "FLOW_OPTIONAL_COLS",
    "REQUIRED_FINAL30_SCORED_COLS",
    "FINAL30_SCORED_PERSIST_COLS",
    "CRITICAL_SCORED_COLS",
    "OPTIONAL_FLOW_COLS",
    "FINAL30_SCORED_DB_CONTRACT_FIELDS",
    "FINAL30_SCORED_REQUIRED_ROWS",
    "ScoredWatchlistError",
    "ScoredWatchlistNotFoundError",
    "ScoredWatchlistInvalidError",
    "summarize_final30_scored_contract",
    "verify_final30_scored_contract",
]

FINAL30_SCORED_SAVE_REQUIRED_FIELDS = [
    "code",
    "as_of",
    "rank",
    "score",
    "score_final",
    "tech_score",
    "breakout_score",
    "pullback_score",
    "momentum_score",
    "entry_style_selected",
    "close",
    "ma20",
    "ma50",
    "ma150",
    "atr_pct",
    "rs_percentile",
    "vcp_score",
]

FINAL30_NUMERIC_RESTORE_ALIASES: dict[str, tuple[str, ...]] = {
    "close": ("close", "last_close", "close_price"),
    "ma20": ("ma20", "ma_20", "sma20", "ma20_price"),
    "ma50": ("ma50", "ma_50", "sma50", "ma50_price"),
    "ma150": ("ma150", "ma_150", "sma150", "ma150_price"),
    "atr_pct": ("atr_pct", "atr", "atrp", "atr_percent"),
    "rs_percentile": ("rs_percentile", "rs_pctile", "rs_score"),
    "breakout_score": ("breakout_score", "score_breakout"),
    "pullback_score": ("pullback_score", "score_pullback"),
    "momentum_score": ("momentum_score", "score_momentum"),
    "tech_score": ("tech_score", "score_tech"),
    "score_final": ("score_final", "final_score", "score"),
    "vcp_score": ("vcp_score",),
}

FINAL30_SCORED_DB_CONTRACT_FIELDS = [
    "code",
    "as_of",
    "rank_final30",
    "score_final",
    "tech_score",
    "breakout_score",
    "pullback_score",
    "momentum_score",
    "entry_style_selected",
    "ma20",
    "ma50",
    "ma150",
    "rs_percentile",
    "vcp_score",
    "atr_pct",
    "close",
    "reasons",
    "filters_passed",
    "filters_failed",
    "market", "market_code", "rs_benchmark", "return_1d", "return_5d",
    "above_ma20", "above_ma50", "volume_avg20",
]

FINAL30_SCORED_REQUIRED_ROWS = 30
FINAL30_SCORED_NULLABLE_FIELDS = {
    "close",
    "ma20",
    "ma50",
    "ma150",
    "atr_pct",
    "rs_percentile",
}
FINAL30_SCORED_ZERO_INVALID_FIELDS = {"ma20", "ma50", "ma150"}

SCORED_WATCHLIST_STRATEGIES = {
    "pb1_watchlist_final_scored",
}
INTERMEDIATE_SCORED_STRATEGIES = {
    "pb1_universe_scored",
    "pb1_pool120",
    "pb1_top50",
}

ENTRY_META_SCALAR_KEYS = (
    "entry_reason",
    "entry_style_selected",
    "entry_decision_family",
    "entry_rule_version",
)


class ScoredWatchlistError(RuntimeError):
    def __init__(
        self,
        reason: str,
        *,
        expected_strategy: str,
        actual_strategy: str,
        rows: int,
        missing_cols: Iterable[str] | None = None,
    ) -> None:
        self.reason = str(reason)
        self.expected_strategy = str(expected_strategy)
        self.actual_strategy = str(actual_strategy)
        self.rows = int(rows)
        self.missing_cols = [str(col) for col in (missing_cols or [])]
        super().__init__(
            f"{self.reason}: expected_strategy={self.expected_strategy} actual_strategy={self.actual_strategy} "
            f"rows={self.rows} missing_cols={self.missing_cols}"
        )


class ScoredWatchlistNotFoundError(ScoredWatchlistError):
    pass


class ScoredWatchlistInvalidError(ScoredWatchlistError):
    pass


def _merge_json_dict(base: Any, incoming: Any) -> dict[str, Any]:
    merged: dict[str, Any] = {}
    if isinstance(base, dict):
        merged.update(base)
    if isinstance(incoming, dict):
        merged.update(incoming)
    return json_sanitize(merged)


def _safe_float_or_none(value: Any) -> float | None:
    try:
        if value is None or value == "":
            return None
        return float(value)
    except Exception:
        return None


def _restore_numeric_from_sources(*sources: Any, aliases: tuple[str, ...]) -> float | None:
    for source in sources:
        if not isinstance(source, dict):
            continue
        for alias in aliases:
            if alias not in source:
                continue
            numeric = safe_nullable_float(source.get(alias))
            if numeric is not None:
                return float(numeric)
    return None


def _field_null_counts(rows: List[Dict[str, Any]], fields: Iterable[str]) -> Dict[str, int]:
    counts: Dict[str, int] = {}
    for field in fields:
        counts[str(field)] = sum(1 for row in (rows or []) if _contract_value_missing((row or {}).get(str(field))))
    return counts


def _normalize_final30_score_fields(row: Dict[str, Any]) -> Dict[str, Any]:
    canonical = safe_nullable_float(row.get("score_final"))
    if canonical is None:
        canonical = safe_nullable_float(row.get("final_score"))
    if canonical is None:
        canonical = safe_nullable_float(row.get("score"))
    canonical_value = float(canonical) if canonical is not None else None
    row["score"] = canonical_value
    row["score_final"] = canonical_value
    row["final_score"] = canonical_value
    meta = row.get("meta") if isinstance(row.get("meta"), dict) else {}
    meta["score"] = canonical_value
    meta["score_final"] = canonical_value
    meta["final_score"] = canonical_value
    row["meta"] = meta
    return row


def _roundtrip_value_matches(lhs: Any, rhs: Any) -> bool:
    lhs_num = safe_nullable_float(lhs)
    rhs_num = safe_nullable_float(rhs)
    if lhs_num is not None or rhs_num is not None:
        if lhs_num is None or rhs_num is None:
            return False
        return abs(float(lhs_num) - float(rhs_num)) < 1e-9
    if _contract_value_missing(lhs) and _contract_value_missing(rhs):
        return True
    return lhs == rhs


def _roundtrip_mismatch_counts(
    source_rows: List[Dict[str, Any]],
    loaded_rows: List[Dict[str, Any]],
    *,
    fields: Iterable[str],
) -> Dict[str, int]:
    source_by_code = {
        str((row or {}).get("code") or "").zfill(6): normalize_final30_contract_row(row)
        for row in (source_rows or [])
        if (row or {}).get("code")
    }
    loaded_by_code = {
        str((row or {}).get("code") or "").zfill(6): normalize_final30_contract_row(row)
        for row in (loaded_rows or [])
        if (row or {}).get("code")
    }
    codes = sorted(set(source_by_code) | set(loaded_by_code))
    mismatch_counts: Dict[str, int] = {}
    for field in fields:
        mismatch_counts[str(field)] = sum(
            1
            for code in codes
            if not _roundtrip_value_matches(
                (source_by_code.get(code) or {}).get(str(field)),
                (loaded_by_code.get(code) or {}).get(str(field)),
            )
        )
    return mismatch_counts


def _log_scored_sample(prefix: str, rows: List[Dict[str, Any]], *, limit: int = 5) -> None:
    for row in (rows or [])[:limit]:
        normalized = normalize_final30_contract_row(row)
        logger.info(
            "%s code=%s close=%s ma20=%s ma50=%s ma150=%s atr_pct=%s rs_percentile=%s breakout_score=%s pullback_score=%s momentum_score=%s score_final=%s",
            prefix,
            normalized.get("code", ""),
            normalized.get("close"),
            normalized.get("ma20"),
            normalized.get("ma50"),
            normalized.get("ma150"),
            normalized.get("atr_pct"),
            normalized.get("rs_percentile"),
            normalized.get("breakout_score"),
            normalized.get("pullback_score"),
            normalized.get("momentum_score"),
            normalized.get("score_final"),
        )


def _entry_meta_columns(entry_meta: dict[str, Any] | None, *, json_field: str) -> dict[str, Any]:
    payload = json_sanitize(entry_meta or {})
    return {
        "entry_reason": payload.get("entry_reason"),
        "entry_style_selected": payload.get("entry_style_selected"),
        "entry_decision_family": payload.get("entry_decision_family"),
        json_field: payload,
        "stop_price_at_entry": _safe_float_or_none(payload.get("stop_price_at_entry")),
        "pivot_price_at_entry": _safe_float_or_none(payload.get("pivot_price_at_entry")),
        "entry_rule_version": payload.get("entry_rule_version"),
    }


def _coerce_uuid(value: Any, *, uses_native_uuid: bool, database_url: str) -> Any:
    return uuid_value_for_url(database_url, value if isinstance(value, UUID) else value)


def _as_date(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def _norm_env(env: str | None) -> str:
    return (env or "").strip().lower()


def _env_flag(name: str, default: bool = False) -> bool:
    raw = str(os.getenv(name, "1" if default else "0") or "").strip().lower()
    return raw in {"1", "true", "yes", "on"}


def _repo_is_krx_context() -> bool:
    """한국장(KRX) 컨텍스트인지 판정."""
    values = [
        os.getenv("PB1_MARKET_SCOPE"),
        os.getenv("MARKET"),
        os.getenv("EXCHANGE"),
        os.getenv("TRADE_MARKET"),
    ]
    joined = " ".join(str(v or "").strip().lower() for v in values)
    workflow = str(os.getenv("GITHUB_WORKFLOW") or "").strip().lower()
    return (
        "krx" in joined
        or " kr " in f" {joined} "
        or "korea" in joined
        or "domestic" in joined
        or "trade am" in workflow
        or "trade pm" in workflow
        or "trade close" in workflow
        or "afternoon" in workflow
    )


def _order_lookup_fail_open_default() -> bool:
    explicit = os.getenv("PB1_FAIL_OPEN_ON_ORDER_LOOKUP_TIMEOUT")
    if explicit is None:
        return _practice_env_default_fail_open()
    return _env_flag("PB1_FAIL_OPEN_ON_ORDER_LOOKUP_TIMEOUT", default=True)


def _practice_env_default_fail_open() -> bool:
    strategy_env = _norm_env(os.getenv("STRATEGY_ENV") or os.getenv("KIS_ENV") or "practice")
    return strategy_env == "practice"


def _lookup_fail_open_default() -> bool:
    # KRX practice 환경에서는 기본 fail-open True
    if _repo_is_krx_context() and _norm_env(os.getenv("STRATEGY_ENV") or os.getenv("KIS_ENV") or "practice") == "practice":
        return True
    if _env_flag("KRX_DB_READ_FAIL_OPEN", default=False) and _repo_is_krx_context():
        return True
    if _practice_env_default_fail_open():
        return True
    if _norm_strategy(os.getenv("STRATEGY_MODE")) == "diag":
        return True
    if _env_flag("NO_TRADE", default=False):
        return True
    if str(os.getenv("MANUAL_MODE") or "").strip():
        return True
    if _norm_env(os.getenv("GITHUB_EVENT_NAME")) == "workflow_dispatch":
        return True
    workflow_name = str(os.getenv("GITHUB_WORKFLOW") or "").strip().lower()
    if "manual" in workflow_name or "dispatch" in workflow_name:
        return True
    return False


def _fail_open_on_order_lookup_timeout(env: str | None = None) -> bool:
    env_norm = str(env or os.getenv("STRATEGY_ENV") or "practice").strip().lower()
    if env_norm == "real":
        return _env_flag("PB1_REAL_FAIL_OPEN_ON_ORDER_LOOKUP_TIMEOUT", default=False)
    return _env_flag("PB1_FAIL_OPEN_ON_ORDER_LOOKUP_TIMEOUT", default=True)


def _resolve_lookup_fail_open(env: str | None = None) -> bool:
    if env is not None:
        return _fail_open_on_order_lookup_timeout(env)
    explicit = os.getenv("PB1_FAIL_OPEN_ON_ORDER_LOOKUP_TIMEOUT")
    if explicit is not None:
        return _env_flag(
            "PB1_FAIL_OPEN_ON_ORDER_LOOKUP_TIMEOUT",
            default=_lookup_fail_open_default(),
        )
    return _lookup_fail_open_default()


def _resolve_position_fail_open() -> bool:
    """PositionsRepo 전용 fail-open 판정.
    PB1_FAIL_OPEN_ON_POSITION_LOOKUP_TIMEOUT가 명시적으로 설정된 경우 우선 사용하고,
    없으면 KRX 컨텍스트 또는 공통 _resolve_lookup_fail_open()으로 fallback한다."""
    explicit = os.getenv("PB1_FAIL_OPEN_ON_POSITION_LOOKUP_TIMEOUT")
    if explicit is not None:
        return _env_flag(
            "PB1_FAIL_OPEN_ON_POSITION_LOOKUP_TIMEOUT",
            default=_lookup_fail_open_default(),
        )
    if _repo_is_krx_context() and _env_flag("KRX_DB_READ_FAIL_OPEN", default=False):
        return True
    return _resolve_lookup_fail_open()


def _resolve_fill_fail_open() -> bool:
    """FillsRepo 전용 fail-open 판정.
    PB1_FAIL_OPEN_ON_FILL_LOOKUP_TIMEOUT가 명시적으로 설정된 경우 우선 사용하고,
    없으면 공통 _resolve_lookup_fail_open()으로 fallback한다."""
    explicit = os.getenv("PB1_FAIL_OPEN_ON_FILL_LOOKUP_TIMEOUT")
    if explicit is not None:
        return _env_flag(
            "PB1_FAIL_OPEN_ON_FILL_LOOKUP_TIMEOUT",
            default=_lookup_fail_open_default(),
        )
    return _resolve_lookup_fail_open()


def _resolve_ledger_fail_open() -> bool:
    """LedgerEventsRepo 전용 fail-open 판정.
    PB1_FAIL_OPEN_ON_LEDGER_LOOKUP_TIMEOUT가 명시적으로 설정된 경우 우선 사용하고,
    없으면 공통 _resolve_lookup_fail_open()으로 fallback한다."""
    explicit = os.getenv("PB1_FAIL_OPEN_ON_LEDGER_LOOKUP_TIMEOUT")
    if explicit is not None:
        return _env_flag(
            "PB1_FAIL_OPEN_ON_LEDGER_LOOKUP_TIMEOUT",
            default=_lookup_fail_open_default(),
        )
    return _resolve_lookup_fail_open()


def _safe_repo_read(
    engine: "Engine",
    stmt,
    *,
    op_name: str,
    fail_open: bool | None = None,
) -> list[dict]:
    if fail_open is None:
        fail_open = _resolve_lookup_fail_open()

    rows, did_fail_open = safe_read_mappings(
        engine,
        stmt,
        op_name=op_name,
        fail_open=bool(fail_open),
    )

    if did_fail_open:
        logger.warning("[DB][REPO_READ][FAIL_OPEN] op=%s rows=0", op_name)

    return rows


def _norm_strategy(strategy: str | None) -> str:
    return (strategy or "").strip().lower()


def _contract_value_missing(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return value.strip() == ""
    return False


def _extract_rank_candidates(rows: List[Dict[str, Any]], field: str) -> list[int]:
    values: list[int] = []
    for row in rows:
        value = (row or {}).get(field)
        if _contract_value_missing(value):
            continue
        try:
            values.append(int(value))
        except Exception:
            continue
    return values


def _select_contract_rank_values(rows: List[Dict[str, Any]]) -> tuple[list[int], str]:
    for field in ("rank_final30", "rank"):
        values = _extract_rank_candidates(rows, field)
        if values and len(set(values)) > 1:
            return values, field
    return list(range(len(rows))), "synthetic_for_diag"


def summarize_final30_scored_contract(
    rows: List[Dict[str, Any]],
    *,
    env: str,
    as_of: date | str,
    expected_rows: int = FINAL30_SCORED_REQUIRED_ROWS,
) -> Dict[str, Any]:
    expected_as_of = to_date(as_of).isoformat()
    normalized_rows = [normalize_final30_contract_row(row) for row in (rows or []) if isinstance(row, dict)]
    all_columns = sorted({str(key) for row in normalized_rows for key in row.keys()})
    missing_fields = [field for field in FINAL30_SCORED_DB_CONTRACT_FIELDS if field not in all_columns]

    codes = [str((row or {}).get("code") or "").zfill(6) for row in normalized_rows if str((row or {}).get("code") or "").strip()]
    uniq_codes = len(set(codes))

    rank_values, rank_source = _select_contract_rank_values(normalized_rows)
    uniq_ranks = len(set(rank_values))
    rank_warn = rank_source == "synthetic_for_diag" or uniq_ranks != int(expected_rows)

    as_of_values = sorted({str((row or {}).get("as_of") or "")[:10] for row in normalized_rows if str((row or {}).get("as_of") or "").strip()})
    null_critical = sum(
        1
        for row in normalized_rows
        for field in FINAL30_SCORED_DB_CONTRACT_FIELDS
        if field not in FINAL30_SCORED_NULLABLE_FIELDS and _contract_value_missing((row or {}).get(field))
    )
    null_warnings = sum(
        1
        for row in normalized_rows
        for field in FINAL30_SCORED_NULLABLE_FIELDS
        if _contract_value_missing((row or {}).get(field))
    )
    critical_numeric_zero_invalid = sum(
        1
        for row in normalized_rows
        for field in FINAL30_SCORED_ZERO_INVALID_FIELDS
        if not _contract_value_missing((row or {}).get(field)) and float((row or {}).get(field) or 0.0) == 0.0
    )
    atr_pct_zero_invalid_when_close_positive = sum(
        1
        for row in normalized_rows
        if not _contract_value_missing((row or {}).get("atr_pct"))
        and float((row or {}).get("atr_pct") or 0.0) == 0.0
        and not _contract_value_missing((row or {}).get("close"))
        and float((row or {}).get("close") or 0.0) > 0.0
    )
    verifier = verify_final30_scored_rows(
        normalized_rows,
        required_rows=int(expected_rows),
        required_fields=FINAL30_SCORED_DB_CONTRACT_FIELDS,
        source="db",
    )
    quality = summarize_final30_quality(pd.DataFrame(normalized_rows), required_rows=int(expected_rows))
    quality_failures: list[str] = list(verifier.get("errors", []))
    quality_soft_failures: list[str] = list(verifier.get("warnings", []))

    ok = (
        bool(verifier.get("ok"))
        and null_critical == 0
        and critical_numeric_zero_invalid == 0
        and atr_pct_zero_invalid_when_close_positive == 0
    )
    return {
        **verifier,
        "rows": len(normalized_rows),
        "uniq_codes": uniq_codes,
        "uniq_ranks": uniq_ranks,
        "rank_source": rank_source,
        "rank_warn": bool(rank_warn),
        "null_critical": null_critical,
        "null_warnings": null_warnings,
        "critical_numeric_zero_invalid": sorted(FINAL30_SCORED_ZERO_INVALID_FIELDS),
        "critical_numeric_zero_invalid_count": critical_numeric_zero_invalid,
        "atr_pct_zero_invalid_when_close_positive": atr_pct_zero_invalid_when_close_positive,
        "as_of_values": as_of_values,
        "missing_fields": missing_fields,
        "env": _norm_env(env),
        "as_of": expected_as_of,
        "expected_rows": int(expected_rows),
        "quality": quality,
        "quality_failures": quality_failures,
        "quality_soft_failures": quality_soft_failures,
        "ok": bool(ok),
        "rows_data": normalized_rows,
        "columns": all_columns,
    }


def save_pb1_watchlist_rows(
    engine: Engine,
    *,
    env: str,
    strategy: str,
    as_of: date,
    rows: List[Dict[str, Any]],
) -> None:
    strategy_n = _norm_strategy(strategy)
    if strategy_n == "pb1_watchlist_final_scored":
        _save_pb1_final30_rows_scored_strict(
            engine,
            env=env,
            strategy=strategy,
            as_of=as_of,
            rows=rows,
        )
        return
    
    if strategy_n in INTERMEDIATE_SCORED_STRATEGIES:
        _save_pb1_scored_stage_rows_relaxed(
            engine,
            env=env,
            strategy=strategy,
            as_of=as_of,
            rows=rows,
        )
        return

    _save_pb1_watchlist_rows_plain(
        engine,
        env=env,
        strategy=strategy,
        as_of=as_of,
        rows=rows,
    )


def _save_pb1_watchlist_rows_plain(
    engine: Engine,
    *,
    env: str,
    strategy: str,
    as_of: date,
    rows: List[Dict[str, Any]],
) -> None:
    env_n = _norm_env(env)
    strategy_n = _norm_strategy(strategy)
    as_of_date = to_date(as_of)

    if not rows:
        logger.warning("[WATCHLIST][SAVE] empty rows -> skip env=%s strategy=%s as_of=%s", env_n, strategy_n, as_of_date)
        return

    schema = schema_for_engine(engine)
    with engine.begin() as conn:
        conn.execute(
            sa.delete(schema.pb1_watchlist).where(
                and_(
                    schema.pb1_watchlist.c.env == env_n,
                    schema.pb1_watchlist.c.strategy == strategy_n,
                    schema.pb1_watchlist.c.as_of == as_of_date,
                )
            )
        )

        payload = [
            {
                "env": env_n,
                "strategy": strategy_n,
                "as_of": as_of_date,
                "code": str(r.get("code") or "").zfill(6),
                "rank": int(r.get("rank", 0)),
                "score": float(r["score"]) if r.get("score") is not None else None,
                "meta": json_sanitize(r.get("meta") or {}),
            }
            for r in rows
            if r.get("code")
        ]
        if payload:
            conn.execute(sa.insert(schema.pb1_watchlist), payload)

    logger.info(
        "[WATCHLIST][SAVE] env=%s strategy=%s as_of=%s members=%s",
        env_n,
        strategy_n,
        as_of_date,
        len(payload),
    )


def _save_pb1_scored_stage_rows_relaxed(
    engine: Engine,
    *,
    env: str,
    strategy: str,
    as_of: date,
    rows: List[Dict[str, Any]],
) -> None:
    """Save intermediate stage (universe/pool/top50) with relaxed validation."""
    env_n = _norm_env(env)
    strategy_n = _norm_strategy(strategy)
    as_of_date = to_date(as_of)

    if not rows:
        logger.info(
            "[STAGE_SAVE][RELAXED] strategy=%s rows=0 skip",
            strategy_n,
        )
        return

    logger.info(
        "[STAGE_SAVE][RELAXED] strategy=%s rows=%d",
        strategy_n,
        len(rows),
    )

    # Validate basic contract
    if not all((row or {}).get("code") for row in rows):
        logger.warning(
            "[STAGE_SAVE][RELAXED][WARN] strategy=%s has_code_missing=%d",
            strategy_n,
            sum(1 for row in rows if not (row or {}).get("code")),
        )

    # Build payload - permissive approach
    payload: List[Dict[str, Any]] = []
    for idx, row in enumerate(rows, start=1):
        if not (row or {}).get("code"):
            continue
        
        # Use basic scoring fields if available
        score_val = None
        for field in ["score_final", "final_score", "score_tech", "tech_score", "score"]:
            candidate = (row or {}).get(field)
            if candidate is not None:
                try:
                    score_val = float(candidate)
                    break
                except Exception:
                    pass
        
        entry = {
            "env": env_n,
            "strategy": strategy_n,
            "as_of": as_of_date,
            "code": str((row or {}).get("code") or "").zfill(6),
            "rank": int((row or {}).get("rank", idx)),
            "score": score_val,
            "meta": json_sanitize(normalize_final30_contract_row(row or {})),
        }
        payload.append(entry)

    if not payload:
        logger.warning(
            "[STAGE_SAVE][RELAXED][NO_VALID] strategy=%s",
            strategy_n,
        )
        return

    # Save to DB
    schema = schema_for_engine(engine)
    with engine.begin() as conn:
        conn.execute(
            sa.delete(schema.pb1_watchlist).where(
                and_(
                    schema.pb1_watchlist.c.env == env_n,
                    schema.pb1_watchlist.c.strategy == strategy_n,
                    schema.pb1_watchlist.c.as_of == as_of_date,
                )
            )
        )
        conn.execute(sa.insert(schema.pb1_watchlist), payload)

    logger.info(
        "[WATCHLIST][SAVE] env=%s strategy=%s as_of=%s members=%s",
        env_n,
        strategy_n,
        as_of_date,
        len(payload),
    )

    # Verify row count only
    schema = schema_for_engine(engine)
    with engine.connect() as conn:
        count_stmt = (
            select(func.count())
            .select_from(schema.pb1_watchlist)
            .where(
                and_(
                    schema.pb1_watchlist.c.env == env_n,
                    schema.pb1_watchlist.c.strategy == strategy_n,
                    schema.pb1_watchlist.c.as_of == as_of_date,
                )
            )
        )
        saved_count = int(conn.execute(count_stmt).scalar() or 0)
        if saved_count != len(payload):
            logger.warning(
                "[STAGE_SAVE][RELAXED][VERIFY_FAIL] strategy=%s expected=%d actual=%d",
                strategy_n,
                len(payload),
                saved_count,
            )
        else:
            logger.info(
                "[STAGE_SAVE][RELAXED][VERIFY_OK] strategy=%s rows=%d",
                strategy_n,
                saved_count,
            )


def _build_scored_payload_row(row: Dict[str, Any], *, as_of_date: date, idx: int) -> Dict[str, Any]:
    src = _normalize_final30_score_fields(normalize_final30_contract_row(row))
    sf = safe_nullable_float(src.get("score_final"))
    if sf is None:
        raise ValueError(f"MISSING_SCORE_FINAL code={src.get('code')}")

    src["score"] = float(sf)
    src["score_final"] = float(sf)
    src["final_score"] = float(sf)

    meta = src.get("meta") if isinstance(src.get("meta"), dict) else {}
    meta["score"] = float(sf)
    meta["score_final"] = float(sf)
    meta["final_score"] = float(sf)
    src["meta"] = meta

    if src.get("score_liq") is not None and float(src["score_liq"]) > 1000:
        logger.warning(
            "[SANITY][SCORE_LIQ_ABNORMAL] code=%s score_liq=%s",
            src.get("code"),
            src.get("score_liq"),
        )

    meta_score = (src.get("meta") or {}).get("score")
    if meta_score is not None and abs(float(meta_score) - float(src["score_final"])) > 1e-9:
        raise ValueError(
            f"META_SCORE_CORRUPTED code={src.get('code')} meta_score={meta_score} score_final={src['score_final']}"
        )

    code = str(src.get("code") or "").zfill(6)
    if not code:
        return {}

    rank_val = src.get("rank")
    if rank_val is None:
        rank_val = src.get("rank_final30")
    try:
        rank = int(rank_val if rank_val is not None else idx)
    except Exception:
        rank = idx

    # Trade AM failures here were caused by persistence schema mismatch, not by flow or scoring.
    # Keep the scored contract flattened before nesting it into meta so DB round-trip restores the same row schema.
    payload_body = {
        "as_of": as_of_date.isoformat(),
        "code": code,
        "name": src.get("name"),
        "rank": rank,
        "rank_pool120": src.get("rank_pool120"),
        "rank_top50": src.get("rank_top50"),
        "rank_final30": src.get("rank_final30") if src.get("rank_final30") is not None else rank,
        "score": src.get("score_final"),
        "score_final": src.get("score_final"),
        "final_score": src.get("score_final"),
        "score_flow": src.get("score_flow"),
        "score_liq": src.get("score_liq"),
        "score_tech": src.get("score_tech"),
        "tech_score": src.get("tech_score"),
        "flow_score": src.get("flow_score"),
        "breakout_score": src.get("breakout_score"),
        "pullback_score": src.get("pullback_score"),
        "momentum_score": src.get("momentum_score"),
        "entry_style_selected": src.get("entry_style_selected"),
        "entry_component": src.get("entry_component"),
        "rs_pctile": src.get("rs_percentile"),
        "rs_percentile": src.get("rs_percentile"),
        "rs_score": src.get("rs_score"),
        "vcp_score": src.get("vcp_score"),
        "trend_score": src.get("trend_score"),
        "atr_pct": src.get("atr_pct"),
        "pullback_pct": src.get("pullback_pct"),
        "foreign_20_ratio": src.get("foreign_20_ratio"),
        "inst_20_ratio": src.get("inst_20_ratio"),
        "liq_avg": src.get("liq_avg"),
        "last_close": src.get("last_close") if src.get("last_close") is not None else src.get("close"),
        "close": src.get("close"),
        "volume": src.get("volume"),
        "volume_avg20": src.get("volume_avg20"),
        "ma20": src.get("ma20"),
        "ma50": src.get("ma50"),
        "ma150": src.get("ma150"),
        "rows": src.get("rows"),
        "scores": src.get("scores") if isinstance(src.get("scores"), dict) else {},
        "reasons": src.get("reasons"),
        "reject_reasons": src.get("reject_reasons"),
        "filters_passed": src.get("filters_passed"),
        "filters_failed": src.get("filters_failed"),
    }
    payload_with_meta = {
        **payload_body,
        "meta": _merge_json_dict(src.get("meta"), payload_body),
    }
    payload_meta = json_sanitize(normalize_final30_contract_row(payload_with_meta))
    payload_meta = _normalize_final30_score_fields(payload_meta)

    # Independent family proof is immutable strategy provenance, not a
    # negotiable default. Legacy normalization's explicit score allowlist
    # must not discard proof needed by the live PB1 new-BUY fence.
    # Copy only actual supplied values; NEVER synthesize missing evidence.
    # Serialization must not depend on a live runtime feature toggle:
    # immutable submitted facts may outlive PREP or a restart.
    original_meta = row.get("meta") if isinstance(row.get("meta"), dict) else {}
    for proof_key in (
        "candidate_family_screens", "candidate_family_proof_as_of", "candidate_breakout_evidence",
        "candidate_family_quality_percentiles", "breakout_completed_proof_valid",
        "breakout_score_source", "breakout_derived_score_before_reconciliation",
        "breakout_pivot_price", "vcp_pass", "minervini_pass", "vcp_evidence_as_of",
    ):
        value = row.get(proof_key)
        if value is None:
            value = original_meta.get(proof_key)
        if value is not None:
            payload_meta[proof_key] = json_sanitize(value)
    return {
        "env": None,
        "strategy": None,
        "as_of": as_of_date,
        "code": code,
        "rank": rank,
        "score": payload_meta.get("score_final"),
        "meta": payload_meta,
    }


def _save_pb1_final30_rows_scored_strict(
    engine: Engine,
    *,
    env: str,
    strategy: str,
    as_of: date,
    rows: List[Dict[str, Any]],
) -> None:
    """Save final30 with strict contract validation."""
    env_n = _norm_env(env)
    strategy_n = _norm_strategy(strategy)
    as_of_date = to_date(as_of)

    # Developer guard: only final30 strategy should call this
    if strategy_n != "pb1_watchlist_final_scored":
        raise ValueError(
            f"DEVELOPER_ERROR_STRICT_FINAL30_SAVER_CALLED_FOR_NONFINAL_STAGE strategy={strategy_n} rows={len(rows)}"
        )
    
    # final30 must have exactly 30 rows
    if len(rows) != 30:
        raise ValueError(
            f"FINAL30_SCORED_CONTRACT_ROWS_MISMATCH strategy={strategy_n} expected=30 actual={len(rows)}"
        )

    if not rows:
        logger.warning("[WATCHLIST][SAVE_SCORED] empty rows -> skip env=%s strategy=%s as_of=%s", env_n, strategy_n, as_of_date)
        return

    raw_keys = set()
    for row in rows:
        raw_keys.update((row or {}).keys())
    missing_critical_from_source = [col for col in CRITICAL_SCORED_COLS if col not in raw_keys]
    if missing_critical_from_source:
        raise ValueError(
            f"[WATCHLIST][SAVE_SCORED][FAIL] missing_critical_cols={missing_critical_from_source} strategy={strategy_n}"
        )

    source_rows_for_log = [_normalize_final30_score_fields(normalize_final30_contract_row(dict(row or {}))) for row in rows]
    source_df = pd.DataFrame(source_rows_for_log)
    logger.info(
        "[DEBUG][FINAL30_SCORED][PRE_SAVE_NULLS] rows=%d close_null=%d ma20_null=%d ma50_null=%d ma150_null=%d atr_null=%d rs_null=%d score_null=%d score_final_null=%d",
        len(source_df),
        int(source_df["close"].isna().sum()) if "close" in source_df.columns else -1,
        int(source_df["ma20"].isna().sum()) if "ma20" in source_df.columns else -1,
        int(source_df["ma50"].isna().sum()) if "ma50" in source_df.columns else -1,
        int(source_df["ma150"].isna().sum()) if "ma150" in source_df.columns else -1,
        int(source_df["atr_pct"].isna().sum()) if "atr_pct" in source_df.columns else -1,
        int(source_df["rs_percentile"].isna().sum()) if "rs_percentile" in source_df.columns else -1,
        int(source_df["score"].isna().sum()) if "score" in source_df.columns else -1,
        int(source_df["score_final"].isna().sum()) if "score_final" in source_df.columns else -1,
    )

    payload: List[Dict[str, Any]] = []
    normalized_rows_for_log: List[Dict[str, Any]] = []
    for idx, row in enumerate(rows, start=1):
        entry = _build_scored_payload_row(row, as_of_date=as_of_date, idx=idx)
        if not entry:
            continue
        entry["env"] = env_n
        entry["strategy"] = strategy_n
        payload.append(entry)
        normalized_rows_for_log.append(normalize_final30_contract_row(entry.get("meta") or {}))

    if not payload:
        logger.warning("[WATCHLIST][SAVE_SCORED] no valid rows after normalization env=%s strategy=%s as_of=%s", env_n, strategy_n, as_of_date)
        return

    payload_rows = [normalize_final30_contract_row(entry.get("meta") or {}) for entry in payload]
    payload_df = pd.DataFrame(payload_rows)
    if "ma20" in payload_df.columns:
        ma20_nulls = int(payload_df["ma20"].isna().sum())
        logger.info(
            "[DB][FINAL30_SCORED][PRE_INSERT] rows=%d ma20_null=%d",
            len(payload_df),
            ma20_nulls,
        )
        if ma20_nulls > 0:
            bad_codes = payload_df.loc[payload_df["ma20"].isna(), "code"].head(10).tolist()
            raise ValueError(
                f"FINAL30_SCORED_INVALID_BEFORE_DB_INSERT strategy={strategy_n} rows={len(payload_df)} ma20_nulls={ma20_nulls} sample_codes={bad_codes} source=watchlist_result.final30_scored caller=prep.save_final30"
            )
    logger.info("[DEBUG][FINAL30_SCORED][PAYLOAD_SAMPLE] %s", payload_rows[:3])
    src_cols = sorted(source_df.columns.tolist()) if not source_df.empty else []
    payload_cols = sorted(payload_rows[0].keys()) if payload_rows else []
    logger.info(
        "[DEBUG][FINAL30_SCORED][SCHEMA] src_cols=%s payload_cols=%s",
        src_cols,
        payload_cols,
    )
    for row in payload_rows[:5]:
        logger.info(
            "[DEBUG][FINAL30_SCORED][SCORE_CHECK] code=%s score=%s score_final=%s final_score=%s tech_score=%s",
            row.get("code"),
            row.get("score"),
            row.get("score_final"),
            row.get("final_score"),
            row.get("tech_score"),
        )
        if row.get("ma20") is None and row.get("close") is not None:
            logger.warning("[FALLBACK][MA20] code=%s ma20 missing before save", row.get("code"))

    payload_key_set = sorted({str(key) for row in payload_rows for key in row.keys()})
    logger.info(
        "[WATCHLIST][DB_SAVE][FINAL30_SCORED][FIELD_CHECK] keys=%s has_ma20=%s",
        payload_key_set,
        int("ma20" in payload_key_set),
    )
    missing_save_fields = [
        field
        for field in sorted(set(FINAL30_SCORED_IDENTITY_COLS + REQUIRED_FINAL30_SCORED_COLS))
        if field not in payload_key_set
    ]
    first_row_keys = sorted(payload_rows[0].keys()) if payload_rows else []
    logger.info("[WATCHLIST][SAVE_SCORED][SAMPLE_KEYS] first_row_keys=%s", first_row_keys)
    logger.info("[WATCHLIST][SAVE_SCORED][CRITICAL_CHECK] missing=%s", missing_save_fields)
    if missing_save_fields:
        raise ValueError(f"FINAL30_SCORED_SAVE_MISSING_FIELDS:{missing_save_fields}")

    _log_scored_sample("[WATCHLIST][SAVE_SCORED][PRE_DB_SAMPLE]", normalized_rows_for_log)

    sample_meta = payload[0].get("meta") if isinstance(payload[0].get("meta"), dict) else {}
    sample_keys = sorted(sample_meta.keys())
    sample_row = {k: sample_meta.get(k) for k in CRITICAL_SCORED_COLS + ["code", "rank_final30", "score"] if k in sample_meta}
    logger.info("[DB][FINAL30_SCORED][SAVE] rows=%d", len(payload))
    logger.info("[DB][FINAL30_SCORED][SAVE_SAMPLE_KEYS] keys=%s", first_row_keys)
    logger.info("[WATCHLIST][SAVE_SCORED][SAMPLE_ROW] %s", sample_row)

    schema = schema_for_engine(engine)
    with engine.begin() as conn:
        conn.execute(
            sa.delete(schema.pb1_watchlist).where(
                and_(
                    schema.pb1_watchlist.c.env == env_n,
                    schema.pb1_watchlist.c.strategy == strategy_n,
                    schema.pb1_watchlist.c.as_of == as_of_date,
                )
            )
        )
        conn.execute(sa.insert(schema.pb1_watchlist), payload)

    logger.info(
        "[WATCHLIST][SAVE] env=%s strategy=%s as_of=%s members=%s",
        env_n,
        strategy_n,
        as_of_date,
        len(payload),
    )
    if strategy_n == "pb1_watchlist_final_scored":
        roundtrip_repo = WatchlistRepo(engine)
        try:
            loaded_rows, _ = roundtrip_repo.load_watchlist_scored(
                env=env_n,
                strategy=strategy_n,
                as_of=as_of_date,
                allow_latest_fallback=False,
            )
        except Exception as exc:
            if not _is_transient_db_connection_exception(exc):
                raise
            logger.warning(
                "[DB][FINAL30_SCORED][ROUNDTRIP_FAIL_SOFT] reason=EDBHANDLEREXITED action=core_artifact_already_saved"
            )
            try:
                engine.dispose()
            except Exception:
                logger.warning("[DB][FINAL30_SCORED][ROUNDTRIP_DISPOSE_FAIL]", exc_info=True)
            try:
                roundtrip_repo = WatchlistRepo(engine)
                loaded_rows, _ = roundtrip_repo.load_watchlist_scored(
                    env=env_n,
                    strategy=strategy_n,
                    as_of=as_of_date,
                    allow_latest_fallback=False,
                )
            except Exception as retry_exc:
                if _is_transient_db_connection_exception(retry_exc) and len(payload) == 30:
                    logger.warning(
                        "[DB][FINAL30_SCORED][ROUNDTRIP_FAIL_SOFT] reason=EDBHANDLEREXITED retry=1 action=return_insert_payload_rows_30"
                    )
                    return
                raise
        loaded_df = pd.DataFrame([normalize_final30_contract_row(row) for row in loaded_rows])
        required_nonnull_fields = ["close", "ma20", "ma50", "ma150", "atr_pct", "rs_percentile", "score_final"]
        nonnull_counts = {
            field: int(loaded_df[field].notna().sum()) if field in loaded_df.columns else 0
            for field in required_nonnull_fields
        }
        mismatch_counts = _roundtrip_mismatch_counts(
            payload_rows,
            loaded_rows,
            fields=required_nonnull_fields,
        )
        uniq_codes = len({str((row or {}).get("code") or "").zfill(6) for row in loaded_rows if (row or {}).get("code")})
        ma20_positive_count = sum(
            1
            for row in loaded_rows
            if safe_nullable_float((row or {}).get("ma20")) is not None and float((row or {}).get("ma20") or 0.0) > 0
        )
        score_final_nonnull = sum(1 for row in loaded_rows if safe_nullable_float((row or {}).get("score_final")) is not None)
        entry_style_selected_nonnull = sum(1 for row in loaded_rows if str((row or {}).get("entry_style_selected") or "").strip())
        score_consistent = False
        if {"score", "score_final"}.issubset(set(loaded_df.columns)):
            score_delta = (
                pd.to_numeric(loaded_df["score"], errors="coerce")
                - pd.to_numeric(loaded_df["score_final"], errors="coerce")
            ).abs().fillna(0.0)
            score_consistent = bool((score_delta < 1e-9).all())
        final_score_consistent = False
        if {"final_score", "score_final"}.issubset(set(loaded_df.columns)):
            final_score_delta = (
                pd.to_numeric(loaded_df["final_score"], errors="coerce")
                - pd.to_numeric(loaded_df["score_final"], errors="coerce")
            ).abs().fillna(0.0)
            final_score_consistent = bool((final_score_delta < 1e-9).all())
        roundtrip_ok = (
            len(loaded_rows) == 30
            and uniq_codes == 30
            and all(count == len(loaded_rows) for count in nonnull_counts.values())
            and all(count == 0 for count in mismatch_counts.values())
            and ma20_positive_count == len(loaded_rows)
            and score_final_nonnull == len(loaded_rows)
            and entry_style_selected_nonnull == len(loaded_rows)
            and score_consistent
            and final_score_consistent
        )
        logger.info(
            "[STAGE_SAVE][STRICT_FINAL30] strategy=pb1_watchlist_final_scored rows=30 roundtrip_ok=%s uniq_codes=%s ma20_positive_count=%s score_final_nonnull=%s entry_style_selected_nonnull=%s",
            int(roundtrip_ok),
            uniq_codes,
            ma20_positive_count,
            score_final_nonnull,
            entry_style_selected_nonnull,
        )
        if not roundtrip_ok:
            logger.warning(
                "[WATCHLIST][ROUNDTRIP][FAIL_DETAILS] rows=%s uniq_codes=%s ma20_positive_count=%s score_final_nonnull=%s entry_style_selected_nonnull=%s nonnull_counts=%s mismatch_counts=%s score_consistent=%s final_score_consistent=%s",
                len(loaded_rows),
                uniq_codes,
                ma20_positive_count,
                score_final_nonnull,
                entry_style_selected_nonnull,
                nonnull_counts,
                mismatch_counts,
                int(score_consistent),
                int(final_score_consistent),
            )
            raise ValueError("FINAL30_SCORED_ROUNDTRIP_VERIFY_FAILED")


def _normalize_scored_loaded_row(row: Any) -> Dict[str, Any]:
    meta = row.meta if isinstance(row.meta, dict) else {}
    scores = meta.get("scores") if isinstance(meta.get("scores"), dict) else {}
    derived = meta.get("derived") if isinstance(meta.get("derived"), dict) else {}
    minervini = meta.get("minervini") if isinstance(meta.get("minervini"), dict) else {}
    out: Dict[str, Any] = {
        "as_of": row.as_of.isoformat() if getattr(row, "as_of", None) is not None else meta.get("as_of"),
        "code": row.code,
        "rank": row.rank,
        "score": float(row.score) if row.score is not None else None,
        "meta": meta,
    }
    for key, value in meta.items():
        if key in {"code", "rank", "score", "meta"}:
            continue
        out[key] = value
    out.setdefault("code", row.code)
    out.setdefault("rank", row.rank)
    out.setdefault("score", float(row.score) if row.score is not None else None)
    normalized = normalize_final30_contract_row(out)
    normalized.setdefault("as_of", row.as_of.isoformat() if getattr(row, "as_of", None) is not None else meta.get("as_of"))
    for field, aliases in FINAL30_NUMERIC_RESTORE_ALIASES.items():
        restored = _restore_numeric_from_sources(normalized, meta, scores, derived, minervini, aliases=aliases)
        if restored is not None:
            normalized[field] = restored
            normalized_meta = normalized.get("meta") if isinstance(normalized.get("meta"), dict) else {}
            normalized_meta[field] = restored
            normalized["meta"] = normalized_meta
    if normalized.get("score_final") is not None:
        normalized["final_score"] = normalized.get("score_final")
        normalized["score"] = normalized.get("score_final")
    return normalized


def load_pb1_watchlist_codes(
    engine: Engine,
    *,
    env: str,
    strategy: str,
    as_of: date,
    ttl_days: int = 7,
    max_back_days: int = 3,
) -> List[str]:
    env_n = _norm_env(env)
    strategy_n = _norm_strategy(strategy)
    as_of_date = to_date(as_of)

    schema = schema_for_engine(engine)
    with engine.connect() as conn:
        exact_stmt = (
            select(schema.pb1_watchlist.c.code)
            .where(
                and_(
                    schema.pb1_watchlist.c.env == env_n,
                    schema.pb1_watchlist.c.strategy == strategy_n,
                    schema.pb1_watchlist.c.as_of == as_of_date,
                )
            )
            .order_by(schema.pb1_watchlist.c.rank.asc())
        )
        exact_codes = conn.execute(exact_stmt).scalars().all()
        if exact_codes:
            normalized = [str(code).zfill(6) for code in exact_codes]
            logger.info(
                "[WATCHLIST][LOAD] env=%s strategy=%s as_of=%s members=%s",
                env_n,
                strategy_n,
                as_of_date,
                len(normalized),
            )
            return normalized

        effective_back_days = max(0, min(int(ttl_days), int(max_back_days)))
        if effective_back_days == 0:
            logger.info(
                "[WATCHLIST][LOAD] env=%s strategy=%s as_of=%s members=0",
                env_n,
                strategy_n,
                as_of_date,
            )
            return []

        min_date = as_of_date - timedelta(days=effective_back_days)
        latest_stmt = (
            select(func.max(schema.pb1_watchlist.c.as_of))
            .where(
                and_(
                    schema.pb1_watchlist.c.env == env_n,
                    schema.pb1_watchlist.c.strategy == strategy_n,
                    schema.pb1_watchlist.c.as_of <= as_of_date,
                    schema.pb1_watchlist.c.as_of >= min_date,
                )
            )
        )
        latest_as_of = conn.execute(latest_stmt).scalar()
        if latest_as_of is None:
            logger.info(
                "[WATCHLIST][LOAD] env=%s strategy=%s as_of=%s members=0",
                env_n,
                strategy_n,
                as_of_date,
            )
            return []

        latest_codes_stmt = (
            select(schema.pb1_watchlist.c.code)
            .where(
                and_(
                    schema.pb1_watchlist.c.env == env_n,
                    schema.pb1_watchlist.c.strategy == strategy_n,
                    schema.pb1_watchlist.c.as_of == latest_as_of,
                )
            )
            .order_by(schema.pb1_watchlist.c.rank.asc())
        )
        latest_codes = conn.execute(latest_codes_stmt).scalars().all()
        normalized = [str(code).zfill(6) for code in latest_codes]
        logger.info(
            "[WATCHLIST][LOAD] env=%s strategy=%s as_of=%s members=%s",
            env_n,
            strategy_n,
            latest_as_of,
            len(normalized),
        )
        return normalized


def ensure_run(
    conn: sa.Connection,
    schema: SchemaTables,
    *,
    run_id: str,
    env: str,
    run_window: str | None,
    strategy: str,
    ts: datetime,
    database_url: str,
) -> None:
    if not run_id or not strategy:
        return
    values = {
        "run_id": uuid_value_for_url(database_url, run_id),
        "env": env,
        "strategy": strategy,
        "run_window": run_window,
        "phase": None,
        "event_name": "ledger_event",
        "dry_run": False,
        "config_json": {},
        "started_at": ts,
    }
    if conn.dialect.name == "postgresql":
        insert_stmt = pg_insert(schema.runs).values(**values).on_conflict_do_nothing(index_elements=["run_id"])
    else:
        insert_stmt = sa.insert(schema.runs).values(**values)
    try:
        conn.execute(insert_stmt)
    except Exception:
        return


def ensure_run_from_context(
    conn: sa.Connection,
    schema: SchemaTables,
    ctx: RunContext,
    database_url: str,
) -> None:
    assert_uuid(ctx.run_id)
    values = {
        "run_id": uuid_value_for_url(database_url, ctx.run_id),
        "env": ctx.env,
        "strategy": ctx.strategy,
        "run_window": ctx.window,
        "phase": ctx.phase,
        "event_name": "ledger_event",
        "dry_run": ctx.dry_run,
        "workflow_run_id": str(ctx.gh_run_number) if ctx.gh_run_number else None,
        "git_sha": ctx.git_sha,
        "config_json": {},
        "started_at": ctx.started_at,
    }
    if conn.dialect.name == "postgresql":
        insert_stmt = pg_insert(schema.runs).values(**values).on_conflict_do_update(
            index_elements=["run_id"],
            set_={"workflow_run_id": values["workflow_run_id"], "git_sha": values["git_sha"]}
        )
    else:
        insert_stmt = sa.insert(schema.runs).values(**values)
    try:
        conn.execute(insert_stmt)
    except Exception:
        return


def execute_with_retry(conn, stmt, payload=None, retries: int = 5, base_sleep: float = 0.2):
    last_exc: OperationalError | None = None
    for attempt in range(retries):
        try:
            if payload is None:
                return conn.execute(stmt)
            return conn.execute(stmt, payload)
        except OperationalError as exc:
            last_exc = exc
            msg = str(exc).lower()
            if "database is locked" in msg or "busy" in msg:
                time.sleep(base_sleep * (2 ** attempt))
                continue
            raise
    if last_exc:
        raise last_exc
    raise OperationalError("database is locked", params=None, orig=None)


def _collect_json_type_paths(value: Any, *, path: str = "request_json", limit: int = 50) -> list[str]:
    results: list[str] = []

    def _walk(node: Any, prefix: str) -> None:
        if len(results) >= limit:
            return
        if isinstance(node, dict):
            for key, val in node.items():
                _walk(val, f"{prefix}.{key}")
            return
        if isinstance(node, (list, tuple, set)):
            for idx, val in enumerate(node):
                _walk(val, f"{prefix}[{idx}]")
            return
        results.append(f"{prefix}:{type(node).__name__}")

    _walk(value, path)
    return results


def _is_in_failed_transaction_error(exc: Exception) -> bool:
    message = f"{exc.__class__.__name__}:{exc}"
    if "InFailedSqlTransaction" in message:
        return True
    orig = getattr(exc, "orig", None)
    if orig and "InFailedSqlTransaction" in f"{orig.__class__.__name__}:{orig}":
        return True
    try:
        from psycopg.errors import InFailedSqlTransaction as PsycopgInFailedSqlTransaction
    except Exception:
        PsycopgInFailedSqlTransaction = None
    if PsycopgInFailedSqlTransaction and isinstance(orig or exc, PsycopgInFailedSqlTransaction):
        return True
    return False


def _kr_unresolved_broker_identity(
    kis_odno: str | None, response_json: dict | None
) -> str | None:
    """UNKNOWN KR submission: semantic client key must not impersonate KIS ODNO."""
    response = response_json or {}
    if not isinstance(response, dict):
        return kis_odno
    unresolved = (
        str(response.get("rt_cd") or "").upper() == "UNRESOLVED_ACK"
        or str(response.get("msg_cd") or "").upper() == "BROKER_SUBMIT_OUTCOME_UNKNOWN"
    )
    if not unresolved:
        return kis_odno
    odno = str(kis_odno or "").strip()
    return odno if len(odno) == 10 and odno.isascii() and odno.isdigit() else None


@lru_cache(maxsize=1)
def _pb1_checkout_sha() -> str | None:
    """Resolve the loaded WSL checkout, not a remote branch's moving HEAD."""
    try:
        run = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=Path(__file__).resolve().parents[2],
            capture_output=True,
            text=True,
            timeout=2.0,
            check=False,
        )
        sha = str(run.stdout or "").strip().lower() if run.returncode == 0 else ""
    except (OSError, subprocess.TimeoutExpired):
        return None
    return sha if len(sha) == 40 and all(c in "0123456789abcdef" for c in sha) else None


def _pb1_run_git_sha(explicit_sha: str | None, *, strategy: str) -> str | None:
    """Record actual execution revision on KR PB1 runs; never invent one."""
    if explicit_sha:
        return str(explicit_sha)
    if str(strategy or "").strip().lower() != "pb1_pullback_close":
        return None
    # Local pinned checkout is the execution source of truth. A GitHub or
    # deployment environment variable may refer to a different revision.
    checkout_sha = _pb1_checkout_sha()
    if checkout_sha:
        return checkout_sha
    for env_var in ("KR_RUN_REVISION", "NULLIM_RUN_REVISION", "GITHUB_SHA", "RUN_REVISION"):
        candidate = str(os.getenv(env_var) or "").strip().lower()
        if len(candidate) == 40 and all(c in "0123456789abcdef" for c in candidate):
            return candidate
    return None


class RunsRepo:
    _TERMINAL_STATUS_TOKENS = (
        "FINISH",
        "FINISHED",
        "COMPLETE",
        "COMPLETED",
        "SUCCESS",
        "SUCCEEDED",
        "FAIL",
        "FAILED",
        "FATAL",
        "ERROR",
        "CANCEL",
        "ABORT",
        "STOP",
        "SIGTERM",
        "SHUTDOWN",
        "SESSION_END",
        "STALE_TAKEOVER",
        "SKIP",
    )

    def __init__(self, engine: Engine):
        self.engine = engine
        self._schema = schema_for_engine(engine)
        self._runs_column_type_cache: dict[str, tuple[str, bool]] = {}

    def _detect_runs_column_type(self, column_name: str) -> tuple[str, bool]:
        cached = self._runs_column_type_cache.get(column_name)
        if cached is not None:
            return cached

        detected = self._schema.runs.c[column_name].type.__class__.__name__.lower()
        is_textual = isinstance(self._schema.runs.c[column_name].type, (sa.String, sa.Text, sa.Unicode, sa.UnicodeText))
        try:
            inspector = sa.inspect(self.engine)
            reflected_columns = inspector.get_columns(self._schema.runs.name, schema=self._schema.runs.schema)
            for reflected in reflected_columns:
                if reflected.get("name") != column_name:
                    continue
                reflected_type = reflected.get("type")
                detected = str(reflected_type or detected).lower()
                is_textual = isinstance(reflected_type, (sa.String, sa.Text, sa.Unicode, sa.UnicodeText))
                if not is_textual:
                    is_textual = any(token in detected for token in ("text", "char", "varchar", "string"))
                break
        except Exception as exc:
            logger.warning("[DB][RUNS][TYPE_REFLECT][WARN] column=%s err=%s", column_name, exc)

        result = (detected, is_textual)
        self._runs_column_type_cache[column_name] = result
        return result

    def _normalized_runs_text_expr(self, column_name: str):
        raw = sa.cast(self._schema.runs.c[column_name], sa.Text)
        trimmed = func.btrim(raw)
        return sa.case(
            (trimmed.is_(None), None),
            (trimmed == "", None),
            (func.lower(trimmed) == "none", None),
            (func.lower(trimmed) == "null", None),
            else_=trimmed,
        )

    def _safe_runs_timestamp_expr(self, column_name: str):
        detected, is_textual = self._detect_runs_column_type(column_name)
        cast_mode = 1 if is_textual else 0
        logger.info(
            "[DB][RUNS][%s_TYPE] detected=%s cast_mode=%s",
            column_name.upper(),
            detected,
            cast_mode,
        )
        if not is_textual:
            return self._schema.runs.c[column_name], detected, cast_mode

        normalized = self._normalized_runs_text_expr(column_name)
        iso_like_prefix = r"^\d{4}-\d{2}-\d{2}"
        expr = sa.case(
            (
                and_(
                    normalized.is_not(None),
                    normalized.op("~")(iso_like_prefix),
                ),
                sa.cast(normalized, sa.DateTime(timezone=True)),
            ),
            else_=None,
        )
        return expr, detected, cast_mode

    def _find_started_today_text_fallback(
        self,
        *,
        env: str,
        strategy: str,
        run_window: str | None,
        phase: str | None,
        day_prefix: str,
    ) -> dict[str, Any] | None:
        started_at_text = self._normalized_runs_text_expr("started_at")
        conditions = [
            self._schema.runs.c.env == _norm_env(env),
            self._schema.runs.c.strategy == strategy,
            started_at_text.is_not(None),
            started_at_text.op("~")(r"^\d{4}-\d{2}-\d{2}"),
            started_at_text.like(f"{day_prefix}%"),
        ]
        if run_window is not None:
            conditions.append(self._schema.runs.c.run_window == run_window)
        if phase is not None:
            conditions.append(self._schema.runs.c.phase == phase)
        stmt = (
            select(self._schema.runs)
            .where(and_(*conditions))
            .order_by(started_at_text.asc())
            .limit(1)
        )
        with self.engine.begin() as conn:
            row = conn.execute(stmt).mappings().first()
        return dict(row) if row else None

    def find_started_today(
        self,
        *,
        env: str,
        strategy: str,
        run_window: str | None = None,
        phase: str | None = None,
    ) -> dict[str, Any] | None:
        now = now_kst()
        start = now.replace(hour=0, minute=0, second=0, microsecond=0)
        end = start + timedelta(days=1)
        logger.info(
            "[DB][RUNS][FIND_STARTED_TODAY][START] env=%s strategy=%s run_window=%s phase=%s",
            env,
            strategy,
            run_window,
            phase,
        )
        started_at_expr, detected, cast_mode = self._safe_runs_timestamp_expr("started_at")
        conditions = [
            self._schema.runs.c.env == _norm_env(env),
            self._schema.runs.c.strategy == strategy,
            started_at_expr.is_not(None),
            started_at_expr >= start,
            started_at_expr < end,
        ]
        if run_window is not None:
            conditions.append(self._schema.runs.c.run_window == run_window)
        if phase is not None:
            conditions.append(self._schema.runs.c.phase == phase)
        stmt = (
            select(self._schema.runs)
            .where(and_(*conditions))
            .order_by(started_at_expr.asc())
            .limit(1)
        )
        try:
            with self.engine.begin() as conn:
                row = conn.execute(stmt).mappings().first()
        except Exception as exc:
            logger.exception(
                "[DB][RUNS][FIND_STARTED_TODAY][FAIL] err_type=%s detected=%s cast_mode=%s err=%s",
                exc.__class__.__name__,
                detected,
                cast_mode,
                exc,
            )
            if cast_mode != 1:
                raise
            row_dict = self._find_started_today_text_fallback(
                env=env,
                strategy=strategy,
                run_window=run_window,
                phase=phase,
                day_prefix=start.date().isoformat(),
            )
            logger.info(
                "[DB][RUNS][FIND_STARTED_TODAY][OK] found=%s run_id=%s fallback=text_prefix",
                1 if row_dict else 0,
                (row_dict or {}).get("run_id"),
            )
            return row_dict
        row_dict = dict(row) if row else None
        logger.info(
            "[DB][RUNS][FIND_STARTED_TODAY][OK] found=%s run_id=%s",
            1 if row_dict else 0,
            (row_dict or {}).get("run_id"),
        )
        return row_dict

    @classmethod
    def _is_terminal_status(cls, status: Any) -> bool:
        normalized = str(status or "").strip().upper()
        if not normalized:
            return False
        return any(token in normalized for token in cls._TERMINAL_STATUS_TOKENS)

    @staticmethod
    def _coerce_run_datetime(value: Any) -> datetime | None:
        if value is None:
            return None
        if isinstance(value, datetime):
            return value
        if isinstance(value, date):
            return datetime.combine(value, datetime.min.time(), tzinfo=pytz.timezone("Asia/Seoul"))
        raw = str(value).strip()
        if not raw or raw.lower() in {"none", "null"}:
            return None
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except Exception:
            return None
        if parsed.tzinfo is None:
            return pytz.timezone("Asia/Seoul").localize(parsed)
        return parsed

    @classmethod
    def _last_activity_at(cls, run_row: dict[str, Any] | None) -> datetime | None:
        row = run_row or {}
        for field in ("heartbeat_at", "updated_at", "started_at"):
            parsed = cls._coerce_run_datetime(row.get(field))
            if parsed is not None:
                return parsed
        return None

    def find_active_session_today(
        self,
        *,
        env: str,
        strategy: str,
        run_window: str | None = None,
        phase: str | None = None,
    ) -> dict[str, Any] | None:
        now = now_kst()
        start = now.replace(hour=0, minute=0, second=0, microsecond=0)
        end = start + timedelta(days=1)
        started_at_expr, _, _ = self._safe_runs_timestamp_expr("started_at")
        heartbeat_expr, _, _ = self._safe_runs_timestamp_expr("heartbeat_at")
        updated_expr, _, _ = self._safe_runs_timestamp_expr("updated_at")
        finished_expr, _, _ = self._safe_runs_timestamp_expr("finished_at")
        status_upper = func.upper(func.coalesce(self._schema.runs.c.status, ""))
        conditions = [
            self._schema.runs.c.env == _norm_env(env),
            self._schema.runs.c.strategy == strategy,
            started_at_expr.is_not(None),
            started_at_expr >= start,
            started_at_expr < end,
            finished_expr.is_(None),
        ]
        for token in self._TERMINAL_STATUS_TOKENS:
            conditions.append(~status_upper.contains(token))
        if run_window is not None:
            conditions.append(self._schema.runs.c.run_window == run_window)
        if phase is not None:
            conditions.append(self._schema.runs.c.phase == phase)
        stmt = (
            select(self._schema.runs)
            .where(and_(*conditions))
            .order_by(func.coalesce(heartbeat_expr, updated_expr, started_at_expr).desc(), started_at_expr.desc())
            .limit(1)
        )
        with self.engine.begin() as conn:
            row = conn.execute(stmt).mappings().first()
        return dict(row) if row else None

    def is_session_stale(self, run_row: dict[str, Any] | None, *, stale_sec: int) -> bool:
        row = run_row or {}
        if not row:
            return False
        if self._is_terminal_status(row.get("status")):
            return True
        if row.get("finished_at") is not None:
            return True
        reference_time = self._last_activity_at(row)
        if reference_time is None:
            return True
        now = now_kst()
        if reference_time.tzinfo is None:
            reference_time = pytz.timezone("Asia/Seoul").localize(reference_time)
        age_sec = max(0, int((now - reference_time.astimezone(now.tzinfo)).total_seconds()))
        return age_sec >= max(0, int(stale_sec))

    def touch_run(self, run_id: str, *, now: datetime | None = None, status: str | None = None) -> None:
        stamp = now or func.now()
        values: dict[str, Any] = {
            "heartbeat_at": stamp,
            "updated_at": stamp,
        }
        if status:
            values["status"] = status
        with self.engine.begin() as conn:
            conn.execute(
                sa.update(self._schema.runs)
                .where(self._schema.runs.c.run_id == run_id)
                .values(**values),
            )

    def mark_run_abandoned(
        self,
        run_id: str,
        *,
        reason: str,
        takeover_from_run_id: str | None = None,
        status: str = "SESSION_ABORTED",
    ) -> None:
        takeover_from_run_id = _normalize_run_id_text(takeover_from_run_id)
        with self.engine.begin() as conn:
            conn.execute(
                sa.update(self._schema.runs)
                .where(self._schema.runs.c.run_id == run_id)
                .values(
                    status=status,
                    aborted_reason=reason,
                    takeover_from_run_id=takeover_from_run_id,
                    finished_at=func.now(),
                    heartbeat_at=func.now(),
                    updated_at=func.now(),
                ),
            )

    def finish_stale_session_if_needed(
        self,
        run_row: dict[str, Any] | None,
        *,
        stale_sec: int,
        reason: str,
        takeover_from_run_id: str | None = None,
        status: str = "SESSION_STALE_TAKEOVER",
    ) -> bool:
        if not run_row:
            return False
        if not self.is_session_stale(run_row, stale_sec=stale_sec):
            return False
        run_id = str((run_row or {}).get("run_id") or "").strip()
        if not run_id:
            return False
        self.mark_run_abandoned(
            run_id,
            reason=reason,
            takeover_from_run_id=takeover_from_run_id,
            status=status,
        )
        return True

    def create_session_guard(
        self,
        *,
        env: str,
        strategy: str,
        run_window: str,
        phase: str,
        event_name: str,
        workflow: str | None,
        workflow_run_id: str | None,
        workflow_attempt: int | None,
        git_sha: str | None,
        config_json: dict | None = None,
        takeover_from_run_id: str | None = None,
    ) -> str:
        takeover_from_run_id = _normalize_run_id_text(takeover_from_run_id)
        values = {
            "run_id": _coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=str(self.engine.url)),
            "env": env,
            "strategy": strategy,
            "run_window": run_window,
            "phase": phase,
            "event_name": event_name,
            "dry_run": False,
            "git_sha": git_sha,
            "workflow": workflow,
            "workflow_run_id": workflow_run_id,
            "workflow_attempt": workflow_attempt,
            "config_json": config_json or {},
            "status": "SESSION_GUARD_STARTED",
            "heartbeat_at": func.now(),
            "updated_at": func.now(),
            "takeover_from_run_id": takeover_from_run_id,
        }
        stmt = sa.insert(self._schema.runs).values(**values).returning(self._schema.runs.c.run_id)
        with self.engine.begin() as conn:
            run_id = conn.execute(stmt).scalar() or values["run_id"]
        return str(run_id)

    def start_run(
        self,
        env: str,
        strategy: str,
        run_window: str | None,
        phase: str,
        event_name: str,
        dry_run: bool,
        git_sha: str | None,
        workflow: str | None,
        workflow_run_id: str | None,
        workflow_attempt: int | None,
        config_json: dict | None,
    ) -> str:
        # Handle dry_run type compatibility: try bool first, fallback to int if column is INTEGER
        dry_run_value = dry_run
        values = {
            "run_id": _coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=str(self.engine.url)),
            "env": env,
            "strategy": strategy,
            "run_window": run_window,
            "phase": phase,
            "event_name": event_name,
            "dry_run": dry_run_value,
            "git_sha": _pb1_run_git_sha(git_sha, strategy=strategy),
            "workflow": workflow,
            "workflow_run_id": workflow_run_id,
            "workflow_attempt": workflow_attempt,
            "config_json": config_json or {},
        }
        stmt = sa.insert(self._schema.runs).values(**values)
        run_id = values["run_id"]
        for attempt in range(2):
            with self.engine.begin() as conn:
                try:
                    res = conn.execute(stmt.returning(self._schema.runs.c.run_id))
                    run_id = res.scalar() or run_id
                    return str(run_id)
                except OperationalError:
                    raise
                except Exception as e:
                    # If type mismatch, try with int conversion
                    if "dry_run" in str(e) and isinstance(dry_run_value, bool):
                        dry_run_value = int(dry_run)
                        values["dry_run"] = dry_run_value
                        stmt = sa.insert(self._schema.runs).values(**values)
                        conn.rollback()  # Rollback failed transaction
                        res = conn.execute(stmt.returning(self._schema.runs.c.run_id))
                        run_id = res.scalar() or run_id
                        return str(run_id)
                    else:
                        raise
        return str(run_id)

    def finish_run(
        self,
        run_id: str,
        status: str,
        notes: str | None = None,
        *,
        aborted_reason: str | None = None,
        takeover_from_run_id: str | None = None,
    ) -> None:
        takeover_from_run_id = _normalize_run_id_text(takeover_from_run_id)
        with self.engine.begin() as conn:
            conn.execute(
                sa.update(self._schema.runs)
                .where(self._schema.runs.c.run_id == run_id)
                .values(
                    status=status,
                    finished_at=func.now(),
                    heartbeat_at=func.now(),
                    updated_at=func.now(),
                    notes=notes,
                    aborted_reason=aborted_reason,
                    takeover_from_run_id=takeover_from_run_id,
                ),
            )

    def upsert_run(
        self,
        run_id: str,
        env: str,
        strategy: str,
        workflow_run_id: str | None = None,
        ts_start: datetime | None = None,
        mode: str | None = None,
        **kwargs
    ) -> None:
        values = {
            "run_id": _coerce_uuid(run_id, uses_native_uuid=self._schema.uses_native_uuid, database_url=str(self.engine.url)),
            "env": env,
            "strategy": strategy,
            "workflow_run_id": workflow_run_id,
            "started_at": ts_start or func.now(),
            "status": "STARTED",
            **kwargs
        }
        with self.engine.begin() as conn:
            if conn.dialect.name == "postgresql":
                # Use PostgreSQL-specific upsert
                pk_cols = list(self._schema.runs.primary_key.columns)
                update_map = {k: pg_insert(self._schema.runs).excluded[k] 
                             for k in values.keys() if k not in {col.name for col in pk_cols}}
                stmt = pg_insert(self._schema.runs).values(**values).on_conflict_do_update(
                    index_elements=pk_cols,
                    set_=update_map
                )
                conn.execute(stmt)
            else:
                # Fallback upsert for non-PostgreSQL dialects (SQLite, etc.)
                try:
                    conn.execute(sa.insert(self._schema.runs).values(**values))
                except IntegrityError:
                    # If insert fails, update existing row
                    pk_cols = list(self._schema.runs.primary_key.columns)
                    update_values = {k: v for k, v in values.items() 
                                    if k not in {col.name for col in pk_cols}}
                    where_clause = and_(
                        *[self._schema.runs.c[col.name] == values[col.name] for col in pk_cols]
                    )
                    conn.execute(
                        sa.update(self._schema.runs).where(where_clause).values(**update_values)
                    )

    def ensure_run_exists(self, run_id: str) -> None:
        # Check if run exists, if not, insert minimal row
        stmt = sa.select(self._schema.runs.c.run_id).where(self._schema.runs.c.run_id == run_id)
        with self.engine.begin() as conn:
            exists = conn.execute(stmt).first() is not None
            if not exists:
                # Insert minimal row
                values = {
                    "run_id": _coerce_uuid(run_id, uses_native_uuid=self._schema.uses_native_uuid, database_url=str(self.engine.url)),
                    "env": "unknown",
                    "strategy": "unknown",
                    "status": "STARTED",
                }
                conn.execute(sa.insert(self._schema.runs).values(**values))


class UniverseRepo:
    def __init__(self, engine: Engine):
        self.engine = engine
        self._schema = schema_for_engine(engine)

    def _strategy_key(self, env: str, strategy: str) -> str:
        return f"{env}:{strategy}"

    def _fetch_members_for_run(self, run_id: str, *, env: str, strategy: str) -> list[dict]:
        stmt = (
            select(
                self._schema.universe_members.c.stock_code,
                self._schema.universe_members.c.name,
                self._schema.universe_members.c.market,
                self._schema.universe_members.c.rank,
                self._schema.universe_members.c.market_cap,
                self._schema.universe_members.c.reason,
                self._schema.universe_runs.c.as_of,
                self._schema.universe_runs.c.provider,
            )
            .select_from(
                self._schema.universe_members.join(
                    self._schema.universe_runs,
                    self._schema.universe_members.c.run_id == self._schema.universe_runs.c.run_id,
                )
            )
            .where(self._schema.universe_members.c.run_id == run_id)
            .order_by(self._schema.universe_members.c.rank.nullsfirst())
        )
        with self.engine.begin() as conn:
            rows = conn.execute(stmt).mappings().all()
            results: list[dict] = []
            for row in rows:
                payload = dict(row)
                payload["code"] = payload.pop("stock_code")
                payload["as_of_date"] = payload.pop("as_of")
                payload["env"] = env
                payload["strategy"] = strategy
                results.append(payload)
            return results

    def get_current_universe_members(self, env: str, strategy: str) -> list[dict]:
        strategy_key = self._strategy_key(env, strategy)
        stmt = select(self._schema.universe_current.c.run_id).where(self._schema.universe_current.c.strategy == strategy_key)
        with self.engine.begin() as conn:
            run_id = conn.execute(stmt).scalar()
        if not run_id:
            return []
        return self._fetch_members_for_run(str(run_id), env=env, strategy=strategy)

    def get_current_universe_snapshot(self, env: str, strategy: str) -> dict | None:
        strategy_key = self._strategy_key(env, strategy)
        members_count_sq = (
            select(
                self._schema.universe_members.c.run_id,
                func.count().label("members_count"),
            )
            .group_by(self._schema.universe_members.c.run_id)
            .subquery()
        )
        stmt = (
            select(
                self._schema.universe_current.c.run_id,
                self._schema.universe_runs.c.as_of,
                self._schema.universe_runs.c.provider,
                self._schema.universe_runs.c.status,
                members_count_sq.c.members_count,
            )
            .select_from(
                self._schema.universe_current.join(
                    self._schema.universe_runs,
                    self._schema.universe_current.c.run_id == self._schema.universe_runs.c.run_id,
                ).outerjoin(
                    members_count_sq,
                    members_count_sq.c.run_id == self._schema.universe_runs.c.run_id,
                )
            )
            .where(self._schema.universe_current.c.strategy == strategy_key)
        )
        with self.engine.begin() as conn:
            row = conn.execute(stmt).mappings().first()
        if not row:
            return None
        run_id = str(row["run_id"])
        members = self._fetch_members_for_run(run_id, env=env, strategy=strategy)
        return {
            "run_id": run_id,
            "as_of": row.get("as_of"),
            "provider": row.get("provider"),
            "status": row.get("status"),
            "members_count": len(members),
            "members": members,
            "sample_codes": [m.get("code") for m in members[:5]],
        }

    def get_latest_successful_universe_snapshot(
        self, *, env: str, strategy: str, as_of_date: str
    ) -> dict | None:
        """Return the latest committed SUCCESS snapshot, never a failed/restarting run.

        A PREP caller must additionally require an exact as-of match before use.
        """
        strategy_key = self._strategy_key(env, strategy)
        stmt = (
            select(
                self._schema.universe_runs.c.run_id,
                self._schema.universe_runs.c.as_of,
                self._schema.universe_runs.c.provider,
                self._schema.universe_runs.c.status,
                self._schema.universe_runs.c.actual_as_of,
                self._schema.universe_runs.c.build_reason,
            )
            .where(
                self._schema.universe_runs.c.strategy == strategy_key,
                self._schema.universe_runs.c.as_of <= _as_date(as_of_date),
                self._schema.universe_runs.c.status == "SUCCESS",
            )
            .order_by(
                self._schema.universe_runs.c.as_of.desc(),
                self._schema.universe_runs.c.created_ts.desc(),
            )
            .limit(10)
        )
        with self.engine.begin() as conn:
            rows = conn.execute(stmt).mappings().all()
        for row in rows:
            run_id = str(row["run_id"])
            members = self._fetch_members_for_run(run_id, env=env, strategy=strategy)
            if members:
                return {
                    "run_id": run_id,
                    "as_of": row["as_of"],
                    "provider": row["provider"],
                    "status": row["status"],
                    "actual_as_of": str(row["actual_as_of"]) if row["actual_as_of"] else None,
                    "build_reason": row["build_reason"],
                    "members_count": len(members),
                    "members": members,
                }
        return None

    def get_latest_universe_members(
        self,
        *,
        env: str,
        strategy: str,
        as_of_date: str,
    ) -> list[dict]:
        """Get the most recent universe members for as_of <= as_of_date."""
        strategy_key = self._strategy_key(env, strategy)
        as_of_d = _as_date(as_of_date)
        stmt = (
            select(self._schema.universe_runs.c.run_id)
            .where(
                and_(
                    self._schema.universe_runs.c.strategy == strategy_key,
                    self._schema.universe_runs.c.as_of <= as_of_d,
                )
            )
            .order_by(self._schema.universe_runs.c.as_of.desc())
            .limit(1)
        )
        with self.engine.begin() as conn:
            run_id = conn.execute(stmt).scalar()
        if not run_id:
            return []
        return self._fetch_members_for_run(str(run_id), env=env, strategy=strategy)
        strategy_key = self._strategy_key(env, strategy)
        as_of_d = _as_date(as_of_date)
        stmt = (
            select(
                self._schema.universe_runs.c.run_id,
                self._schema.universe_runs.c.as_of,
                self._schema.universe_runs.c.provider,
                self._schema.universe_runs.c.status,
            )
            .where(
                and_(
                    self._schema.universe_runs.c.strategy == strategy_key,
                    self._schema.universe_runs.c.as_of <= as_of_d,
                    or_(
                        self._schema.universe_runs.c.status == "SUCCESS",
                        self._schema.universe_runs.c.status.is_(None),
                    ),
                )
            )
            .order_by(self._schema.universe_runs.c.as_of.desc(), self._schema.universe_runs.c.created_ts.desc())
            .limit(limit)
        )
        with self.engine.begin() as conn:
            rows = conn.execute(stmt).mappings().all()
        for row in rows:
            run_id = str(row["run_id"])
            members = self._fetch_members_for_run(run_id, env=env, strategy=strategy)
            if members:
                return {
                    "run_id": run_id,
                    "as_of": row.get("as_of"),
                    "provider": row.get("provider"),
                    "status": row.get("status"),
                    "members_count": len(members),
                    "members": members,
                    "sample_codes": [m.get("code") for m in members[:5]],
                }
        return None

    def get_universe_members(
        self,
        *,
        env: str,
        strategy: str,
        as_of_date: str,
        allow_fallback: bool = True,
    ) -> list[dict]:
        """
        Get universe members for given (env, strategy, as_of_date).
        
        CRITICAL: env is account_env (practice/paper/real), NOT exec_mode.
        Only committed SUCCESS runs qualify for exact-asof and fallback reads.
        """
        strategy_key = self._strategy_key(env, strategy)
        as_of_d = _as_date(as_of_date)
        stmt = (
            select(self._schema.universe_runs.c.run_id)
            .where(
                and_(
                    self._schema.universe_runs.c.strategy == strategy_key,
                    self._schema.universe_runs.c.as_of == as_of_d,
                    self._schema.universe_runs.c.status == "SUCCESS",
                )
            )
            .order_by(self._schema.universe_runs.c.created_ts.desc())
        )
        with self.engine.begin() as conn:
            run_id = conn.execute(stmt).scalar()
        if not run_id:
            if not allow_fallback:
                logger.info(
                    "[UNIVERSE][DB][LOAD][MISS] env=%s strategy=%s as_of=%s members=0",
                    env,
                    strategy,
                    as_of_date,
                )
                return []
            logger.info(
                "[UNIVERSE][DB][LOAD] env=%s strategy=%s as_of=%s members=0 (trying fallback)",
                env, strategy, as_of_date
            )
            # [PATCH] Fallback to latest non-empty as_of
            fallback_stmt = (
                select(self._schema.universe_runs.c.as_of, self._schema.universe_runs.c.run_id)
                .where(self._schema.universe_runs.c.strategy == strategy_key)
                .where(self._schema.universe_runs.c.status == "SUCCESS")
                .order_by(self._schema.universe_runs.c.as_of.desc())
            )
            with self.engine.begin() as conn:
                result = conn.execute(fallback_stmt)
                candidates = result.mappings().all()
            for row in candidates:
                fallback_run_id = str(row["run_id"])
                fallback_members = self._fetch_members_for_run(fallback_run_id, env=env, strategy=strategy)
                if fallback_members:
                    logger.info(
                        "[UNIVERSE][DB][LOAD][FALLBACK] env=%s strategy=%s as_of=%s -> %s members=%s",
                        env, strategy, as_of_date, row["as_of"], len(fallback_members)
                    )
                    return fallback_members
            logger.info(
                "[UNIVERSE][DB][LOAD] env=%s strategy=%s as_of=%s members=0 (no fallback)",
                env, strategy, as_of_date
            )
            return []
        members = self._fetch_members_for_run(str(run_id), env=env, strategy=strategy)
        if not members:
            if not allow_fallback:
                logger.info(
                    "[UNIVERSE][DB][LOAD][MISS] env=%s strategy=%s as_of=%s members=0",
                    env,
                    strategy,
                    as_of_date,
                )
                return []
            logger.info(
                "[UNIVERSE][DB][LOAD] env=%s strategy=%s as_of=%s members=0 (trying fallback)",
                env, strategy, as_of_date
            )
            # [PATCH] Fallback to latest non-empty as_of
            fallback_stmt = (
                select(self._schema.universe_runs.c.as_of, self._schema.universe_runs.c.run_id)
                .where(
                    and_(
                        self._schema.universe_runs.c.strategy == strategy_key,
                        self._schema.universe_runs.c.as_of < as_of_d,
                        self._schema.universe_runs.c.status == "SUCCESS",
                    )
                )
                .order_by(self._schema.universe_runs.c.as_of.desc())
            )
            with self.engine.begin() as conn:
                result = conn.execute(fallback_stmt)
                candidates = result.mappings().all()
            for row in candidates:
                fallback_run_id = str(row["run_id"])
                fallback_members = self._fetch_members_for_run(fallback_run_id, env=env, strategy=strategy)
                if fallback_members:
                    logger.info(
                        "[UNIVERSE][DB][LOAD][FALLBACK] env=%s strategy=%s as_of=%s -> %s members=%s",
                        env, strategy, as_of_date, row["as_of"], len(fallback_members)
                    )
                    return fallback_members
            logger.info(
                "[UNIVERSE][DB][LOAD] env=%s strategy=%s as_of=%s members=0 (no fallback)",
                env, strategy, as_of_date
            )
        else:
            logger.info(
                "[UNIVERSE][DB][LOAD] env=%s strategy=%s as_of=%s members=%s",
                env, strategy, as_of_date, len(members)
            )
        return members

    def save_universe_run_and_members(
        self,
        *,
        env: str,
        strategy: str,
        as_of: str,
        members: list[dict],
    ) -> None:
        """Upsert universe run and members in a transaction."""
        # Use the new idempotent flow: start -> store
        run_id = self.start_universe_run(
            env=env,
            strategy=strategy,
            as_of_date=as_of,
            provider="auto_build",
        )
        self.store_universe_snapshot(
            run_id=run_id,
            env=env,
            strategy=strategy,
            as_of_date=as_of,
            provider="auto_build",
            members=members,
            reason="auto_build_from_ensure",
        )

    def start_universe_run(
        self,
        *,
        env: str,
        strategy: str,
        as_of_date: str,
        provider: str,
        requested_as_of: str | None = None,
        actual_as_of: str | None = None,
        build_reason: str | None = None,
        universe_name: str | None = None,
    ) -> str:
        """
        Idempotent start:
        - universe_runs has UNIQUE(strategy, provider, as_of) (ux_universe_runs_key)
        - If already exists, REUSE run_id and UPDATE status to RUNNING
        - Else INSERT new row
        """
        strategy_key = self._strategy_key(env, strategy)
        as_of_d = _as_date(as_of_date)
        requested_as_of_d = _as_date(requested_as_of or as_of_date)
        actual_as_of_d = _as_date(actual_as_of or as_of_date)
        now = now_kst().isoformat()
        
        try:
            with self.engine.begin() as conn:
                # Check if run already exists for this (strategy, provider, as_of) combination
                existing = conn.execute(
                    sa.select(self._schema.universe_runs.c.run_id)
                      .where(self._schema.universe_runs.c.strategy == strategy_key)
                      .where(self._schema.universe_runs.c.provider == provider)
                      .where(self._schema.universe_runs.c.as_of == as_of_d)
                      .limit(1)
                ).scalar_one_or_none()
                
                if existing:
                    # Same as_of re-run → reuse existing run_id + update status only
                    conn.execute(
                        sa.update(self._schema.universe_runs)
                          .where(self._schema.universe_runs.c.run_id == existing)
                          .values(
                              created_ts=now,
                              status="RUNNING",
                              members_count=0,
                              error_reason=None,
                              requested_as_of=requested_as_of_d,
                              actual_as_of=actual_as_of_d,
                              build_reason=build_reason,
                              universe_name=universe_name or strategy_key,
                          )
                    )
                    logger.info(
                        "[UNIVERSE][RUN][RESTART] run_id=%s env=%s strategy=%s as_of=%s (reusing existing)",
                        existing, env, strategy, as_of_date
                    )
                    return str(existing)
                
                # New run - insert
                run_id = _coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=str(self.engine.url))
                conn.execute(
                    sa.insert(self._schema.universe_runs).values(
                        run_id=run_id,
                        strategy=strategy_key,
                        provider=provider,
                        requested_as_of=requested_as_of_d,
                        actual_as_of=actual_as_of_d,
                        build_reason=build_reason,
                        universe_name=universe_name or strategy_key,
                        as_of=as_of_d,
                        created_ts=now,
                        status="RUNNING",
                        members_count=0,
                    )
                )
                logger.info("[UNIVERSE][RUN][START] run_id=%s env=%s strategy=%s as_of=%s", run_id, env, strategy, as_of_date)
                return str(run_id)
        except Exception:
            logger.exception("[UNIVERSE][RUN][START_FAIL] env=%s strategy=%s as_of=%s", env, strategy, as_of_date)
            raise
        run_id = _coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=str(self.engine.url))
        strategy_key = self._strategy_key(env, strategy)
        as_of_d = _as_date(as_of_date)
        try:
            with self.engine.begin() as conn:
                existing = conn.execute(
                    select(self._schema.universe_runs.c.run_id).where(
                        and_(
                            self._schema.universe_runs.c.strategy == strategy_key,
                            self._schema.universe_runs.c.provider == provider,
                            self._schema.universe_runs.c.as_of == as_of_d,
                        )
                    )
                ).scalar()
                if existing:
                    conn.execute(sa.delete(self._schema.universe_runs).where(self._schema.universe_runs.c.run_id == existing))
                conn.execute(
                    sa.insert(self._schema.universe_runs).values(
                        run_id=run_id,
                        strategy=strategy_key,
                        provider=provider,
                        as_of=as_of_d,
                        created_ts=now_kst().isoformat(),
                        status="FAIL",
                        error_reason=error_reason,
                        members_count=members_count,
                    )
                )
            return str(run_id)
        except Exception:
            logger.exception("[UNIVERSE][RUN][FAIL_LOG] env=%s strategy=%s as_of=%s", env, strategy, as_of_date)
            raise

    def cleanup_old_runs(self, *, retain_days: int = 30) -> None:
        cutoff = (now_kst() - timedelta(days=retain_days)).isoformat()
        with self.engine.begin() as conn:
            current_runs = select(self._schema.universe_current.c.run_id)
            conn.execute(
                sa.delete(self._schema.universe_runs).where(
                    and_(
                        self._schema.universe_runs.c.created_ts < cutoff,
                        self._schema.universe_runs.c.run_id.not_in(current_runs),
                    )
                )
            )

    def store_universe_snapshot(
        self,
        *,
        run_id: str,
        env: str,
        strategy: str,
        as_of_date: str,
        provider: str,
        members: list[dict],
        reason: str | None = None,
        requested_as_of: str | None = None,
        actual_as_of: str | None = None,
        build_reason: str | None = None,
        universe_name: str | None = None,
    ) -> None:
        """
        Store universe snapshot to DB (UNIVERSE_RUNS + UNIVERSE_MEMBERS + UNIVERSE_CURRENT).
        Updates existing run_id with SUCCESS status (does NOT insert new run).
        """
        members_list = list(members)
        as_of_d = _as_date(as_of_date)
        requested_as_of_d = _as_date(requested_as_of or as_of_date)
        actual_as_of_d = _as_date(actual_as_of or as_of_date)
        db_url = str(self.engine.url)
        strategy_key = self._strategy_key(env, strategy)
        members_count = len(members_list)
        now = now_kst().isoformat()
        
        try:
            with self.engine.begin() as conn:
                # (A) Update universe_runs with SUCCESS (NOT INSERT)
                conn.execute(
                    sa.update(self._schema.universe_runs)
                      .where(self._schema.universe_runs.c.run_id == uuid_value_for_url(db_url, run_id))
                      .values(
                          status="SUCCESS",
                          members_count=members_count,
                          error_reason=None,
                          requested_as_of=requested_as_of_d,
                          actual_as_of=actual_as_of_d,
                          build_reason=build_reason or reason,
                          universe_name=universe_name or strategy_key,
                          created_ts=now,
                      )
                )
                
                # (B) Insert members - REPLACE strategy (DELETE old + INSERT new)
                # Check preexisting members for debugging
                cnt = conn.execute(
                    sa.select(sa.func.count()).select_from(self._schema.universe_members)
                      .where(self._schema.universe_members.c.run_id == uuid_value_for_url(db_url, run_id))
                ).scalar_one()
                logger.info(f"[UNIVERSE][STORE] preexisting members for run_id={run_id}: {cnt}")
                
                # ✅ RESTART/재실행 대비: 기존 멤버 싹 지우고 다시 넣기
                conn.execute(
                    sa.delete(self._schema.universe_members)
                      .where(self._schema.universe_members.c.run_id == uuid_value_for_url(db_url, run_id))
                )
                
                # Now insert fresh members
                for rank, member in enumerate(members_list, start=1):
                    meta = member.get("meta_json") or {}
                    conn.execute(
                        sa.insert(self._schema.universe_members).values(
                            run_id=uuid_value_for_url(db_url, run_id),
                            stock_code=str(member.get("code") or "").zfill(6),
                            name=member.get("name") or meta.get("name"),
                            market=member.get("market"),
                            rank=member.get("rank") if member.get("rank") is not None else rank,
                            market_cap=member.get("market_cap") or meta.get("market_cap") or meta.get("mktcap"),
                            reason=member.get("reason") or reason,
                        )
                    )
                
                # (C) Update UNIVERSE_CURRENT pointer (UPSERT) - this is FK-safe
                if members_count > 0:
                    if self.engine.dialect.name == "postgresql":
                        insert_stmt = pg_insert(self._schema.universe_current).values(
                            strategy=strategy_key,
                            run_id=uuid_value_for_url(db_url, run_id),
                            updated_ts=now,
                        ).on_conflict_do_update(
                            index_elements=[self._schema.universe_current.c.strategy],
                            set_={
                                "run_id": uuid_value_for_url(db_url, run_id),
                                "updated_ts": now,
                            },
                        )
                        conn.execute(insert_stmt)
                    else:
                        # SQLite/others: delete + insert
                        conn.execute(
                            sa.delete(self._schema.universe_current).where(
                                self._schema.universe_current.c.strategy == strategy_key
                            )
                        )
                        conn.execute(
                            sa.insert(self._schema.universe_current).values(
                                strategy=strategy_key,
                                run_id=uuid_value_for_url(db_url, run_id),
                                updated_ts=now,
                            )
                        )
            
            logger.info(
                "[UNIVERSE][STORE][OK] env=%s strategy=%s as_of=%s members=%s run_id=%s",
                env, strategy, as_of_date, members_count, run_id
            )
        except Exception:
            logger.exception(
                "[UNIVERSE][STORE][FAIL] env=%s strategy=%s as_of=%s run_id=%s",
                env, strategy, as_of_date, run_id
            )
            raise

    def record_universe_run_failure(
        self,
        *,
        run_id: str,
        env: str,
        strategy: str,
        as_of_date: str,
        provider: str,
        error_reason: str,
        members_count: int = 0,
    ) -> None:
        """
        Record universe build failure in UNIVERSE_RUNS.
        Updates existing run_id with FAILED status (does NOT insert new run).
        This method MUST NOT raise exceptions to prevent double-failure.
        """
        try:
            db_url = str(self.engine.url)
            now = now_kst().isoformat()
            
            with self.engine.begin() as conn:
                # Update failure record (NOT INSERT)
                conn.execute(
                    sa.update(self._schema.universe_runs)
                      .where(self._schema.universe_runs.c.run_id == uuid_value_for_url(db_url, run_id))
                      .values(
                          status="FAILED",
                          error_reason=error_reason,
                          members_count=members_count,
                          created_ts=now,
                      )
                )
            
            logger.info(
                "[UNIVERSE][RUN][FAIL_RECORDED] env=%s strategy=%s as_of=%s run_id=%s reason=%s",
                env, strategy, as_of_date, run_id, error_reason
            )
        except Exception:
            # CRITICAL: Never raise from this method to prevent double-failure
            logger.error(
                "[UNIVERSE][RUN][FAIL_LOG_ERROR] env=%s strategy=%s as_of=%s run_id=%s error=%s",
                env, strategy, as_of_date, run_id, error_reason,
                exc_info=True
            )


def _assert_portfolio_epoch_binding(
    conn,
    db_schema,
    *,
    portfolio_epoch_id: str,
    trading_epoch_id: str | None,
) -> None:
    if trading_epoch_id is None:
        return
    row = conn.execute(
        select(
            db_schema.portfolio_epochs.c.trading_epoch_id,
            db_schema.portfolio_epochs.c.status,
        ).where(
            sa.cast(db_schema.portfolio_epochs.c.portfolio_epoch_id, sa.String)
            == str(portfolio_epoch_id)
        )
    ).mappings().first()
    if not row:
        raise RuntimeError("KR_PORTFOLIO_EPOCH_NOT_FOUND")
    actual = row.get("trading_epoch_id")
    if trading_epoch_id is not None and str(actual or "") != str(trading_epoch_id):
        raise RuntimeError("KR_PORTFOLIO_TRADING_EPOCH_MISMATCH")


def _normalize_epoch_observed_at(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return pytz.timezone("Asia/Seoul").localize(value)
    return value


def _assert_reconciled_order_is_current_epoch(
    conn,
    db_schema,
    *,
    trading_epoch_id: str | None,
    observed_at: datetime | None,
) -> None:
    if trading_epoch_id is None:
        return
    started_at = conn.execute(
        select(db_schema.trading_epochs.c.started_at).where(
            sa.cast(db_schema.trading_epochs.c.trading_epoch_id, sa.String)
            == str(trading_epoch_id)
        )
    ).scalar()
    observed = _normalize_epoch_observed_at(observed_at)
    if started_at is None or observed is None:
        raise RuntimeError("KR_RECONCILE_ORDER_EPOCH_UNPROVEN")
    started = _normalize_epoch_observed_at(started_at)
    if observed.astimezone(pytz.UTC) < started.astimezone(pytz.UTC):
        raise RuntimeError("KR_RECONCILE_ORDER_PRE_DATES_ACTIVE_EPOCH")


def _ensure_active_epoch(conn, db_schema, *, env: str, account_id: str, sid: int, mode: int, strategy: str) -> str:
    trading_epoch_id = active_trading_epoch_id(
        conn, env=env, account_id=account_id, required=trading_epoch_enforced()
    )
    identity = and_(
        db_schema.portfolio_epochs.c.trading_epoch_id == trading_epoch_id,
        db_schema.portfolio_epochs.c.env == env,
        db_schema.portfolio_epochs.c.account_id == account_id,
        db_schema.portfolio_epochs.c.sid == sid,
        db_schema.portfolio_epochs.c.mode == mode,
        db_schema.portfolio_epochs.c.strategy == strategy,
        db_schema.portfolio_epochs.c.status == "ACTIVE",
    )
    active = conn.execute(select(db_schema.portfolio_epochs.c.portfolio_epoch_id).where(identity)).scalar()
    if active:
        return str(active)
    epoch_id = _coerce_uuid(None, uses_native_uuid=db_schema.uses_native_uuid, database_url=db_schema.database_url)
    try:
        # SAVEPOINT keeps the outer runner transaction usable after the
        # partial-unique-index race between AM/PM/CLOSE processes.
        with conn.begin_nested():
            conn.execute(sa.insert(db_schema.portfolio_epochs).values(
                portfolio_epoch_id=epoch_id, trading_epoch_id=trading_epoch_id,
                env=env, account_id=account_id, sid=sid,
                mode=mode, strategy=strategy, status="ACTIVE", reason="AUTO_INITIAL_EPOCH",
            ))
        return str(epoch_id)
    except IntegrityError:
        active = conn.execute(select(db_schema.portfolio_epochs.c.portfolio_epoch_id).where(identity)).scalar()
        if active:
            return str(active)
        raise


class PortfolioEpochsRepo:
    """Owns the account/strategy epoch identity shared by every position cycle."""

    def __init__(self, engine: Engine):
        self.engine = engine
        self._schema = schema_for_engine(engine)

    def get_or_create_active(self, *, env: str, account_id: str, sid: int, mode: int, strategy: str) -> str:
        with self.engine.begin() as conn:
            return _ensure_active_epoch(conn, self._schema, env=env, account_id=account_id,
                                        sid=sid, mode=mode, strategy=strategy)

    def start_new_epoch(self, *, env: str, account_id: str, sid: int, mode: int,
                        strategy: str, reason: str) -> str:
        """Explicit boundary operation; normal reconciliation must never call this."""
        epoch_id = _coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=str(self.engine.url))
        with self.engine.begin() as conn:
            trading_epoch_id = active_trading_epoch_id(
                conn, env=env, account_id=account_id, required=trading_epoch_enforced()
            )
            identity = and_(
                self._schema.portfolio_epochs.c.trading_epoch_id == trading_epoch_id,
                self._schema.portfolio_epochs.c.env == env,
                self._schema.portfolio_epochs.c.account_id == account_id,
                self._schema.portfolio_epochs.c.sid == sid,
                self._schema.portfolio_epochs.c.mode == mode,
                self._schema.portfolio_epochs.c.strategy == strategy,
                self._schema.portfolio_epochs.c.status == "ACTIVE",
            )
            conn.execute(sa.update(self._schema.portfolio_epochs).where(identity).values(
                status="ENDED", ended_at=func.now(), reason=reason,
            ))
            old_epoch_ids = select(self._schema.portfolio_epochs.c.portfolio_epoch_id).where(and_(
                self._schema.portfolio_epochs.c.trading_epoch_id == trading_epoch_id,
                self._schema.portfolio_epochs.c.env == env,
                self._schema.portfolio_epochs.c.account_id == account_id,
                self._schema.portfolio_epochs.c.sid == sid,
                self._schema.portfolio_epochs.c.mode == mode,
                self._schema.portfolio_epochs.c.strategy == strategy,
                self._schema.portfolio_epochs.c.status == "ENDED",
            ))
            conn.execute(sa.update(self._schema.positions).where(and_(
                self._schema.positions.c.portfolio_epoch_id.in_(old_epoch_ids),
                self._schema.positions.c.status == "OPEN",
            )).values(status="CLOSED", closed_ts=func.now(), closed_reason="PORTFOLIO_EPOCH_ENDED"))
            conn.execute(sa.insert(self._schema.portfolio_epochs).values(
                portfolio_epoch_id=epoch_id, trading_epoch_id=trading_epoch_id,
                env=env, account_id=account_id, sid=sid,
                mode=mode, strategy=strategy, status="ACTIVE", reason=reason,
            ))
        return str(epoch_id)


class OrdersRepo:
    def __init__(self, engine: Engine):
        self.engine = engine
        self._schema = schema_for_engine(engine)
        self._last_read_fail_open_op: str | None = None
        from trader.execution_claims import DurableExecutionClaimRepo
        self._execution_claim_repo = DurableExecutionClaimRepo(
            engine, self._schema.execution_claims, self._schema.execution_attempts,
        )

    def claim_execution_action(
        self,
        *,
        env: str,
        market: str,
        strategy_owner: str,
        lifecycle_id: str,
        action: str,
        trade_date: date | None,
        attempt_id: str,
        requested_qty: int,
        client_order_key: str,
        fresh_validation: bool,
        retry_action_prefix: str | None = None,
        entry_generation: bool = False,
        allow_partial_retry: bool = False,
    ):
        from trader.account_state import get_account_key, resolve_env_name
        from trader.db.trading_epoch import active_trading_epoch_id
        from trader.execution_state import SemanticActionIdentity

        env = resolve_env_name(env)
        account_key = get_account_key(env=env)
        epoch_id = active_trading_epoch_id(
            self.engine, env=env, account_id=account_key, required=True,
        )
        identity = SemanticActionIdentity(
            env=env,
            account_id=hashlib.sha256(account_key.encode("utf-8")).hexdigest(),
            market=market,
            trading_epoch_id=str(epoch_id),
            strategy_owner=strategy_owner,
            lifecycle_id=str(lifecycle_id),
            action=str(action).strip().upper(),
            trade_date=trade_date,
        )
        if entry_generation:
            if not retry_action_prefix:
                raise ValueError("entry generation requires a retry action prefix")
            prefix = str(retry_action_prefix).strip().upper()
            retryable_generation = self._execution_claim_repo.find_retryable_action_instance(
                identity,
                action_prefix=prefix,
            )
            if retryable_generation is not None:
                retryable_action, retryable_instance = retryable_generation
                identity = replace(
                    identity,
                    action=retryable_action,
                    action_instance=retryable_instance,
                )
            else:
                identity = replace(
                    identity,
                    action=prefix,
                    action_instance=f"ENTRY_GENERATION:{uuid4()}",
                )
        elif retry_action_prefix:
            prefix = str(retry_action_prefix).strip().upper()
            retryable_action = self._execution_claim_repo.find_retryable_action(
                identity,
                action_prefix=prefix,
            )
            identity = replace(
                identity,
                action=retryable_action or f"{prefix}:{uuid4()}".upper(),
            )
        claim = self._execution_claim_repo.acquire(
            identity,
            attempt_id=attempt_id,
            requested_qty=requested_qty,
            client_order_key=client_order_key,
            fresh_validation=fresh_validation,
            retry_action_prefix=retry_action_prefix,
            allow_partial_retry=allow_partial_retry,
        )
        return identity, claim

    def get_retryable_execution_action_snapshot(
        self,
        *,
        env: str,
        market: str,
        strategy_owner: str,
        lifecycle_id: str,
        action_prefix: str,
    ):
        """Return the durable retryable action for this lifecycle, if one exists.

        PB1 uses this before creating a new broker intent so a fresh risk/sizing
        result cannot silently enlarge the durable semantic action target.
        """
        from trader.account_state import get_account_key, resolve_env_name
        from trader.db.trading_epoch import active_trading_epoch_id
        from trader.execution_state import SemanticActionIdentity

        env = resolve_env_name(env)
        account_key = get_account_key(env=env)
        epoch_id = active_trading_epoch_id(
            self.engine, env=env, account_id=account_key, required=True,
        )
        identity = SemanticActionIdentity(
            env=env,
            account_id=hashlib.sha256(account_key.encode("utf-8")).hexdigest(),
            market=market,
            trading_epoch_id=str(epoch_id),
            strategy_owner=str(strategy_owner),
            lifecycle_id=str(lifecycle_id),
            action=str(action_prefix).strip().upper(),
        )
        retryable = self._execution_claim_repo.find_retryable_action_instance(
            identity,
            action_prefix=str(action_prefix).strip().upper(),
        )
        if retryable is None:
            return None
        retryable_action, retryable_instance = retryable
        identity = replace(
            identity,
            action=retryable_action,
            action_instance=retryable_instance,
        )
        return self._execution_claim_repo.get(identity)

    def get_execution_action_snapshot(
        self,
        *,
        env: str,
        market: str,
        strategy_owner: str,
        lifecycle_id: str,
        action: str,
    ):
        from trader.account_state import get_account_key, resolve_env_name
        from trader.db.trading_epoch import active_trading_epoch_id
        from trader.execution_state import SemanticActionIdentity

        env = resolve_env_name(env)
        account_key = get_account_key(env=env)
        epoch_id = active_trading_epoch_id(
            self.engine, env=env, account_id=account_key, required=True,
        )
        identity = SemanticActionIdentity(
            env=env,
            account_id=hashlib.sha256(account_key.encode("utf-8")).hexdigest(),
            market=market,
            trading_epoch_id=str(epoch_id),
            strategy_owner=str(strategy_owner),
            lifecycle_id=str(lifecycle_id),
            action=str(action).strip().upper(),
        )
        return self._execution_claim_repo.get_if_exists(identity)

    def record_execution_claim_for_order(
        self,
        client_order_key: str,
        *,
        state: str,
        cumulative_filled_qty: int | None,
        authoritative: bool,
        _conn: Any = None,
    ):
        attempt = self._execution_claim_repo.find_attempt_for_client_order_key(
            client_order_key, _conn=_conn
        )
        if attempt is None:
            raise LookupError(
                f"execution claim attempt not found for client order key {client_order_key}"
            )
        action_key, attempt_id = attempt
        return self._execution_claim_repo.record_observation(
            action_key,
            attempt_id=attempt_id,
            state=state,
            cumulative_filled_qty=cumulative_filled_qty,
            authoritative=authoritative,
            _conn=_conn,
        )

    def execution_claim_health(
        self, *, market: str | None = None, env: str | None = None,
        account_id: str | None = None, trading_epoch_id: str | None = None,
        trade_date: date | None = None,
    ) -> dict[str, int]:
        """Report unresolved actions within an explicit account generation.

        Reconciliation must never mix a prior practice account's claims into
        the current account's integrity verdict.
        """
        return self._execution_claim_repo.health(
            market=market, env=env, account_id=account_id,
            trading_epoch_id=trading_epoch_id, trade_date=trade_date,
        )

    def release_execution_claim_before_submit_for_order(self, client_order_key: str) -> None:
        attempt = self._execution_claim_repo.find_attempt_for_client_order_key(client_order_key)
        if attempt is None:
            raise LookupError(
                f"execution claim attempt not found for client order key {client_order_key}"
            )
        action_key, attempt_id = attempt
        self._execution_claim_repo.release_before_submit(action_key, attempt_id=attempt_id)

    def recover_audited_oct13_kr_pb1_prehttp_sells(self, *, env: str, limit: int = 12) -> int:
        """Atomically repair audited 2026-10-13 false-ambiguous SELL records.

        This is NOT a generic UNRESOLVED_ACK expiry. The exact source commit
        proves that its balance-budget exception happened before sell_stock_*
        could issue any order HTTP request, even though older bookkeeping
        wrote optimistic submitted_at and broker_submit:true. Preserve that
        legacy response in the correction audit; leave all other unknown ACKs
        fenced until KIS reconciliation proves their actual outcome.
        """
        if str(env).strip().lower() != "practice":
            return 0
        from trader.kr.legacy_sell_prebroker import (
            LEGACY_PROVEN_PRE_HTTP_SHA, LEGACY_PROVEN_PRE_HTTP_DATE,
            LEGACY_PROVEN_CODES, proven_oct13_prehttp_sell,
        )
        account_key = get_account_key(env="practice")
        account_identity = hashlib.sha256(account_key.encode("utf-8")).hexdigest()
        actions = self._execution_claim_repo.actions
        attempts = self._execution_claim_repo.attempts
        orders = self._schema.orders
        runs = self._schema.runs
        fills = self._schema.fills
        clock = now_kst()
        recovered = 0
        with self.engine.begin() as conn:
            epoch = active_trading_epoch_id(
                conn, env="practice", account_id=account_key,
                required=trading_epoch_enforced(),
            )
            if not epoch:
                return 0
            joined = (
                actions.join(attempts, and_(
                    actions.c.action_key == attempts.c.action_key,
                    actions.c.active_attempt_id == attempts.c.attempt_id,
                ))
                .join(orders, and_(
                    attempts.c.client_order_key == orders.c.client_order_key,
                    orders.c.trading_epoch_id == actions.c.trading_epoch_id,
                    orders.c.env == actions.c.env,
                ))
                .join(runs, orders.c.run_id == runs.c.run_id)
            )
            fill_present = select(fills.c.fill_id).where(
                fills.c.order_id == orders.c.order_id,
            ).exists()
            query = select(
                actions.c.action_key, actions.c.active_attempt_id,
                actions.c.action, actions.c.action_state, actions.c.strategy_owner,
                actions.c.trade_date, attempts.c.attempt_state,
                orders.c.order_id, orders.c.code, orders.c.status.label("order_status"),
                orders.c.side, orders.c.strategy, orders.c.stage,
                orders.c.response_json, orders.c.acked_at, orders.c.kis_odno,
                orders.c.broker_order_id, orders.c.submitted_at,
                runs.c.git_sha, orders.c.env,
            ).select_from(joined).where(
                actions.c.env == "practice",
                actions.c.market == "KR",
                actions.c.account_id == account_identity,
                actions.c.trading_epoch_id == epoch,
                actions.c.trade_date == LEGACY_PROVEN_PRE_HTTP_DATE,
                actions.c.strategy_owner == "PB1",
                actions.c.action == "SELL:STOP_HIT_EFFECTIVE:FULL_EXIT",
                actions.c.action_state == "UNCERTAIN",
                attempts.c.attempt_state == "UNRESOLVED",
                attempts.c.authoritative.is_(False),
                orders.c.code.in_(tuple(LEGACY_PROVEN_CODES)),
                orders.c.status == "UNRESOLVED_ACK",
                orders.c.strategy == "pb1_pullback_close",
                orders.c.side == "SELL",
                orders.c.stage == "FULL_EXIT",
                orders.c.acked_at.is_(None),
                orders.c.kis_odno.is_(None),
                orders.c.broker_order_id.is_(None),
                runs.c.git_sha == LEGACY_PROVEN_PRE_HTTP_SHA,
                ~fill_present,
            ).limit(min(max(1, int(limit)), 32)).with_for_update()
            for row in conn.execute(query).mappings().all():
                row_dict = dict(row)
                if not proven_oct13_prehttp_sell(row_dict):
                    continue
                old_response = row_dict["response_json"]
                if isinstance(old_response, str):
                    old_response = json.loads(old_response)
                corrected = {
                    **old_response,
                    "broker_submit": False,
                    "rt_cd": "LOCAL_PREBROKER_ABORT",
                    "msg_cd": "HISTORICAL_KR_BALANCE_PRE_HTTP_PROVEN",
                    "reconcile_required": False,
                    "legacy_misclassified_response": old_response,
                    "proof": {
                        "source_commit": LEGACY_PROVEN_PRE_HTTP_SHA,
                        "reason": "KR_BALANCE_BUDGET_EXHAUSTED_BEFORE_FETCH",
                        "control_flow": "sell_stock_market/sell_stock_limit.get_positions BEFORE broker HTTP",
                        "corrected_at": clock.isoformat(),
                    },
                }
                action_result = conn.execute(sa.update(actions).where(
                    actions.c.action_key == row_dict["action_key"],
                    actions.c.active_attempt_id == row_dict["active_attempt_id"],
                    actions.c.action_state == "UNCERTAIN",
                ).values(
                    active_attempt_id=None,
                    action_state="OPEN",
                    cumulative_filled_qty=actions.c.filled_qty_before_attempt,
                    remaining_target_qty=actions.c.target_qty - actions.c.filled_qty_before_attempt,
                    updated_at=clock,
                ))
                if action_result.rowcount != 1:
                    raise RuntimeError("legacy SELL pre-HTTP action state changed concurrently")
                attempt_result = conn.execute(sa.update(attempts).where(
                    attempts.c.attempt_id == row_dict["active_attempt_id"],
                    attempts.c.attempt_state == "UNRESOLVED",
                ).values(
                    attempt_state="ABANDONED_PRE_SUBMIT", authoritative=True,
                    updated_at=clock,
                ))
                if attempt_result.rowcount != 1:
                    raise RuntimeError("legacy SELL pre-HTTP attempt state changed concurrently")
                order_result = conn.execute(sa.update(orders).where(
                    orders.c.order_id == row_dict["order_id"],
                    orders.c.status == "UNRESOLVED_ACK",
                    orders.c.acked_at.is_(None),
                    orders.c.kis_odno.is_(None),
                    orders.c.broker_order_id.is_(None),
                ).values(status="ERROR", response_json=corrected, updated_at=clock))
                if order_result.rowcount != 1:
                    raise RuntimeError("legacy SELL pre-HTTP order state changed concurrently")
                recovered += 1
                logger.warning(
                    "[KR][LEGACY_SELL][PROVEN_PREHTTP_REPAIRED] code=%s date=2026-10-13 source_sha=%s broker_submit=0",
                    row_dict["code"], LEGACY_PROVEN_PRE_HTTP_SHA[:12],
                )
        return recovered

    def recover_proven_kr_pb1_prebroker_claims(
        self, *, env: str, trade_date: date | None = None,
        limit: int = 32, lookback_days: int = 2,
    ) -> int:
        """Release only fully PROVEN pre-HTTP KR PB1 BUY claims in active epoch.

        In practice allow at most two prior trade dates for restart repair;
        an exact historical trade_date remains an explicit single-day probe.
        Real accounts retain today's-only behavior. EXPIRED/CREATED and missing
        order numbers are never standalone proof of no broker submission.
        """
        env = str(env or "").strip().lower()
        if env not in {"practice", "real", "live"}:
            return 0
        today = trade_date or now_kst().date()
        lookback_days = min(2, max(0, int(lookback_days))) if env == "practice" and trade_date is None else 0
        earliest_proven_day = today - timedelta(days=lookback_days)
        account_key = get_account_key(env=env)
        # SemanticActionIdentity.account_id is the SHA-256 digest of the
        # canonical account key (see claim_execution_action).  Comparing the
        # unhashed key silently matched no rows during the 2026-10-19 incident.
        account_identity = hashlib.sha256(account_key.encode("utf-8")).hexdigest()
        actions = self._execution_claim_repo.actions
        attempts = self._execution_claim_repo.attempts
        orders = self._schema.orders
        with self.engine.connect() as conn:
            active_epoch = active_trading_epoch_id(
                conn, env=env, account_id=account_key,
                required=trading_epoch_enforced(),
            )
            if not active_epoch:
                return 0
            join = actions.join(
                attempts,
                and_(actions.c.action_key == attempts.c.action_key,
                     actions.c.active_attempt_id == attempts.c.attempt_id),
            ).join(
                orders,
                and_(orders.c.client_order_key == attempts.c.client_order_key,
                     orders.c.env == actions.c.env,
                     orders.c.trading_epoch_id == actions.c.trading_epoch_id),
            )
            rows = conn.execute(
                select(
                    actions.c.action_key, attempts.c.attempt_id, orders.c.status,
                    orders.c.response_json, orders.c.submitted_at, orders.c.acked_at,
                    orders.c.kis_odno, orders.c.broker_order_id,
                ).select_from(join).where(
                    actions.c.env == env,
                    actions.c.account_id == account_identity,
                    actions.c.market == "KR",
                    actions.c.strategy_owner == "PB1",
                    actions.c.trading_epoch_id == active_epoch,
                    actions.c.trade_date.between(earliest_proven_day, today),
                    actions.c.action.like("BUY_ENTRY:PB1-%"),
                    actions.c.action_state == "IN_FLIGHT",
                    attempts.c.attempt_state == "CREATED",
                    attempts.c.authoritative.is_(False),
                    orders.c.strategy == "pb1_pullback_close",
                    orders.c.side == "BUY",
                    orders.c.status == "ERROR",
                    orders.c.submitted_at.is_(None),
                    orders.c.acked_at.is_(None),
                    orders.c.kis_odno.is_(None),
                    orders.c.broker_order_id.is_(None),
                ).limit(min(max(1, int(limit)), 64))
            ).mappings().all()
        released = 0
        for row in rows:
            if not _proven_kr_pb1_before_kis_request(dict(row)):
                continue
            try:
                self._execution_claim_repo.release_before_submit(
                    str(row["action_key"]), attempt_id=str(row["attempt_id"]),
                )
            except Exception as exc:
                logger.warning(
                    "[KR][CLAIM][PROVEN_PREBROKER_RELEASE_FAIL] err_type=%s action=RETAIN_FENCE",
                    type(exc).__name__,
                )
                continue
            released += 1
            logger.info("[KR][CLAIM][PROVEN_PREBROKER_RELEASED] proof=BEFORE_KIS_REQUEST")
        return released

    def _read_mappings_with_guard(
        self,
        stmt,
        *,
        op_name: str,
        fail_open: bool | None = None,
    ) -> list[dict]:
        if fail_open:
            logger.error(
                "[ORDERS][LOOKUP_FAIL_OPEN_REJECTED] op=%s",
                op_name,
            )
        # Order state is part of the execution safety boundary. Never allow a
        # caller or practice-mode environment flag to convert DB failure into
        # an empty order set.
        fail_open = False

        self._last_read_fail_open_op = None
        try:
            rows, fail_open_triggered = safe_read_mappings(
                self.engine,
                stmt,
                op_name=op_name,
                fail_open=bool(fail_open),
            )
        except Exception as exc:
            logger.warning(
                "[DB][READ][FAIL] op=%s fail_open=%s err_type=%s err=%s",
                op_name,
                int(bool(fail_open)),
                type(exc).__name__,
                exc,
            )
            if bool(fail_open):
                self._last_read_fail_open_op = op_name
                logger.warning("[DB][READ][FAIL_OPEN] op=%s -> returning fallback=list", op_name)
                return []
            raise
        if fail_open_triggered:
            self._last_read_fail_open_op = op_name
        return rows

    def consume_fail_open_marker(self, op_name: str) -> bool:
        if self._last_read_fail_open_op != op_name:
            return False
        self._last_read_fail_open_op = None
        return True

    def _window_expr(self, column):
        if self.engine.dialect.name == "postgresql":
            return sa.cast(column, sa.DateTime(timezone=True))
        return column

    def ensure_run_exists(self, run_id: str) -> None:
        # Check if run exists, if not, insert minimal row
        stmt = sa.select(self._schema.runs.c.run_id).where(self._schema.runs.c.run_id == run_id)
        with self.engine.begin() as conn:
            exists = conn.execute(stmt).first() is not None
            if not exists:
                # Insert minimal row
                values = {
                    "run_id": _coerce_uuid(run_id, uses_native_uuid=self._schema.uses_native_uuid, database_url=str(self.engine.url)),
                    "env": "unknown",
                    "strategy": "unknown",
                    "status": "STARTED",
                }
                conn.execute(sa.insert(self._schema.runs).values(**values))

    def create_intent_idempotent(
        self,
        env: str,
        run_id: str,
        strategy: str,
        sid: int,
        mode: int,
        code: str,
        market: str | None,
        side: str,
        ord_type: str,
        qty: int,
        limit_price: float | None,
        stage: str,
        client_order_key: str,
        request_json: dict | None,
        *,
        status: str = "CREATED",
        entry_meta_json: dict | None = None,
        account_id: str | None = None,
        portfolio_epoch_id: str | None = None,
        position_cycle_id: str | None = None,
        expected_trading_epoch_id: str | None = None,
    ) -> tuple[str, bool]:
        if expected_trading_epoch_id is not None:
            if (
                env != "practice" or strategy != "pb1_pullback_close"
                or side != "SELL" or stage != "FULL_EXIT" or not account_id
                or not portfolio_epoch_id or not position_cycle_id
                or not str(expected_trading_epoch_id).strip()
                or not str(client_order_key).startswith("kr-paper-stop-final:")
            ):
                raise ValueError("KR_REMAINDER_INTENT_SCOPE_REQUIRED")
        db_url = str(self.engine.url)
        original_request_json = request_json
        if run_id:
            self.ensure_run_exists(run_id)
        account_id = account_id or get_account_key(env=env)
        with self.engine.begin() as conn:
            trading_epoch_id = active_trading_epoch_id(
                conn, env=env, account_id=account_id, required=trading_epoch_enforced()
            )
            if (expected_trading_epoch_id is not None
                and str(trading_epoch_id or "") != str(expected_trading_epoch_id)):
                raise RuntimeError("KR_REMAINDER_EPOCH_CHANGED")
            portfolio_epoch_id = portfolio_epoch_id or _ensure_active_epoch(
                conn, self._schema, env=env, account_id=account_id, sid=sid, mode=mode, strategy=strategy
            )
            if position_cycle_id is None:
                position_cycle_id = conn.execute(
                    select(self._schema.positions.c.position_cycle_id).where(and_(
                        self._schema.positions.c.env == env,
                        self._schema.positions.c.strategy == strategy,
                        self._schema.positions.c.sid == sid,
                        self._schema.positions.c.mode == mode,
                        self._schema.positions.c.code == code,
                        self._schema.positions.c.portfolio_epoch_id == portfolio_epoch_id,
                        self._schema.positions.c.status == "OPEN",
                    ))
                ).scalar()
        position_cycle_id = str(position_cycle_id or _coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=db_url))
        order_id = _coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=db_url)
        safe_request_json = json_sanitize(request_json or {})
        # KR standard PB1 is a durable strategy owner, not the BUY style.
        # Persist the exact owner on new orders so broker settlement and
        # later cycle recovery do not have to infer it from a signal label.
        if (
            str(strategy or "").strip().lower() == "pb1_pullback_close"
            and str(market or "").strip().upper() in {"J", "KR", "KRX", "KOSPI", "KOSDAQ"}
        ):
            existing_owner = str(safe_request_json.get("strategy_owner") or "").strip().upper()
            if existing_owner not in {"", "PB1", "KR_STANDARD"}:
                raise RuntimeError("KR_ORDER_STRATEGY_OWNER_CONFLICT")
            safe_request_json["strategy_owner"] = "PB1"
        enforce_buy_contract = bool(
            str(side or "").upper() == "BUY"
            and safe_request_json.get("enforce_entry_contract") is True
        )
        if enforce_buy_contract and safe_request_json.get("parent_entry_contract_sha256"):
            # ADD/PYRAMID claims must match the authoritative open position,
            # not only the caller's in-memory snapshot.
            with self.engine.begin() as conn:
                parent_row = conn.execute(
                    select(
                        self._schema.positions.c.position_cycle_id,
                        self._schema.positions.c.portfolio_epoch_id,
                        self._schema.positions.c.entry_meta_json,
                    ).where(and_(
                        self._schema.positions.c.env == env,
                        self._schema.positions.c.strategy == strategy,
                        self._schema.positions.c.sid == sid,
                        self._schema.positions.c.mode == mode,
                        self._schema.positions.c.code == code,
                        self._schema.positions.c.portfolio_epoch_id == portfolio_epoch_id,
                        self._schema.positions.c.status == "OPEN",
                    ))
                ).mappings().first()
            if not parent_row:
                raise RuntimeError("KR_ADD_PARENT_POSITION_MISSING")
            parent_meta = parent_row.get("entry_meta_json") or {}
            if isinstance(parent_meta, str):
                try:
                    parent_meta = json.loads(parent_meta)
                except Exception:
                    parent_meta = {}
            authoritative_parent_sha = str((parent_meta or {}).get("entry_contract_sha256") or "").strip()
            claimed_parent_sha = str(safe_request_json.get("parent_entry_contract_sha256") or "").strip()
            if not authoritative_parent_sha or claimed_parent_sha != authoritative_parent_sha:
                raise RuntimeError("KR_ADD_PARENT_CONTRACT_SHA_MISMATCH")
            if str(parent_row.get("position_cycle_id") or "") != str(position_cycle_id or ""):
                raise RuntimeError("KR_ADD_PARENT_POSITION_CYCLE_MISMATCH")
            if str(parent_row.get("portfolio_epoch_id") or "") != str(portfolio_epoch_id or ""):
                raise RuntimeError("KR_ADD_PARENT_PORTFOLIO_EPOCH_MISMATCH")
        if enforce_buy_contract:
            safe_request_json.update({
                "client_order_key": client_order_key,
                "position_cycle_id": str(position_cycle_id),
                "portfolio_epoch_id": str(portfolio_epoch_id),
                "trading_epoch_id": str(trading_epoch_id),
                "entry_contract_version": KR_BUY_ENTRY_CONTRACT_VERSION,
            })
            safe_request_json["entry_contract_sha256"] = _kr_buy_entry_contract_hash(safe_request_json)
            if safe_request_json.get("parent_entry_contract_sha256"):
                safe_request_json["parent_contract_binding_sha256"] = _kr_parent_contract_binding_hash(safe_request_json)
            _assert_kr_buy_entry_contract(safe_request_json)
            # Bind +3/+5/+8 PB1 practice policy to the *actual* persisted BUY
            # account/epoch/position cycle. Never fabricate a cycle upstream.
            # Add/pyramid, DAY, CORE, KR_INFINITE and legacy positions are excluded.
            if (
                str(env).lower() == "practice"
                and str(strategy).lower() == "pb1_pullback_close"
                and str(side).upper() == "BUY"
                and str(stage).upper() != "PB1-ADD"
                and safe_request_json.get("pre_order_holding_qty") in (0, "0")
                and not safe_request_json.get("parent_entry_contract_sha256")
            ):
                from trader.kr.us_standard_profit_parity import (
                    build_new_swing_parity_contract, verified_contract,
                )
                frozen_plan = safe_request_json.get("entry_exit_plan") or {}
                if (
                    frozen_plan.get("exit_policy_family") == "SWING_STAGED_EXIT"
                    and frozen_plan.get("trade_horizon") == "SWING"
                    and not trading_epoch_id and run_id is not None
                ):
                    # A live execution run must NOT silently open an unbound
                    # SWING position and then miss its approved TP contract.
                    raise RuntimeError("KR_ACTIVE_TP_NEW_BUY_REQUIRES_TRADING_EPOCH")
                if (
                    frozen_plan.get("exit_policy_family") == "SWING_STAGED_EXIT"
                    and frozen_plan.get("trade_horizon") == "SWING"
                    # Historical/offline contract fixture rows without a
                    # trading epoch are not live orders. Preserve their v1
                    # schema instead of fabricating a parity lifecycle.
                    and bool(trading_epoch_id)
                ):
                    parity = build_new_swing_parity_contract(
                        strategy_owner="PB1",
                        exit_policy_family=frozen_plan["exit_policy_family"],
                        trade_horizon=frozen_plan["trade_horizon"],
                        position_action="NEW_POSITION_BUY",
                        account_id=str(account_id),
                        trading_epoch_id=str(trading_epoch_id or ""),
                        position_cycle_id=str(position_cycle_id),
                        runner_version="US_V3",
                        code=str(code).zfill(6),
                    )
                    if parity:
                        if not verified_contract(parity):
                            raise RuntimeError("KR_PROFIT_PARITY_CONTRACT_INVALID")
                        safe_request_json["kr_us_profit_contract"] = parity
                        saved_meta = dict(safe_request_json.get("entry_meta") or {})
                        saved_meta["kr_us_profit_contract"] = parity
                        safe_request_json["entry_meta"] = saved_meta
                        entry_meta_json = {**(entry_meta_json or {}),
                                           "kr_us_profit_contract": parity}
                        logger.info(
                            "[KR_PROFIT_PARITY][BUY_CONTRACT] code=%s cycle=%s "
                            "epoch=%s sha=%s mode=%s",
                            code, position_cycle_id, trading_epoch_id,
                            parity["sha256"], parity["activation_mode"],
                        )
        payload = {
            "order_id": order_id,
            "env": env,
            "position_cycle_id": position_cycle_id,
            "portfolio_epoch_id": portfolio_epoch_id,
            "trading_epoch_id": trading_epoch_id,
            "run_id": uuid_value_for_url(db_url, run_id) if run_id is not None else None,
            "strategy": strategy,
            "sid": sid,
            "mode": mode,
            "code": code,
            "market": market,
            "side": side,
            "ord_type": ord_type,
            "qty": qty,
            "limit_price": limit_price,
            "stage": stage,
            "client_order_key": client_order_key,
            "status": status,
            "request_json": safe_request_json,
            **_entry_meta_columns(entry_meta_json, json_field="entry_meta_json"),
        }
        payload = dict(payload)
        with self.engine.begin() as conn:
            if expected_trading_epoch_id is not None:
                if conn.dialect.name == "postgresql":
                    lock_held = conn.execute(
                        sa.text("SELECT pg_try_advisory_xact_lock(hashtext(:identity))"),
                        {"identity": f"trading-epoch:{env}:{account_id}"},
                    ).scalar()
                    if not lock_held:
                        raise RuntimeError("KR_REMAINDER_EPOCH_CHANGE_BUSY")
                current_epoch = active_trading_epoch_id(
                    conn, env=env, account_id=account_id, required=True,
                )
                if str(current_epoch or "") != str(expected_trading_epoch_id):
                    raise RuntimeError("KR_REMAINDER_EPOCH_CHANGED")
            existing_row = conn.execute(
                select(
                    self._schema.orders.c.order_id,
                    self._schema.orders.c.trading_epoch_id,
                    self._schema.orders.c.portfolio_epoch_id,
                    self._schema.orders.c.position_cycle_id,
                    self._schema.orders.c.request_json,
                ).where(
                    and_(self._schema.orders.c.env == env, self._schema.orders.c.client_order_key == client_order_key)
                )
            ).mappings().first()
            if existing_row:
                if trading_epoch_id is not None and str(existing_row.get("trading_epoch_id") or "") != str(trading_epoch_id):
                    raise RuntimeError("KR_ORDER_TRADING_EPOCH_COLLISION")
                if str(existing_row.get("portfolio_epoch_id") or "") != str(portfolio_epoch_id or ""):
                    raise RuntimeError("KR_ORDER_PORTFOLIO_EPOCH_COLLISION")
                if position_cycle_id and str(existing_row.get("position_cycle_id") or "") != str(position_cycle_id):
                    raise RuntimeError("KR_ORDER_POSITION_CYCLE_COLLISION")
                existing = existing_row["order_id"]
                if enforce_buy_contract:
                    # A retry cannot replace the root BUY evidence or its
                    # signed exit contract. Verify the original intent before
                    # returning the existing identity; do not rewrite metadata.
                    _assert_kr_buy_intent_readback(existing_row.get("request_json"), safe_request_json)
                    return str(existing), False
                if entry_meta_json:
                    conn.execute(
                        sa.update(self._schema.orders)
                        .where(self._schema.orders.c.order_id == existing_row["order_id"])
                        .values(**_entry_meta_columns(entry_meta_json, json_field="entry_meta_json"), updated_at=func.now())
                    )
                return str(existing), False
            stmt = sa.insert(self._schema.orders).values(**payload).returning(self._schema.orders.c.order_id)
            inserted_id = str(order_id)
            try:
                res = execute_with_retry(conn, stmt)
                inserted_id = str(res.scalar() or order_id)
            except StatementError as exc:
                if original_request_json is not None:
                    type_paths = _collect_json_type_paths(original_request_json)
                    logger.warning(
                        "[DB][ORDER_INTENT][REQUEST_JSON_TYPES] env=%s key=%s types=%s",
                        env,
                        client_order_key,
                        type_paths,
                    )
                raise exc
            except Exception:
                execute_with_retry(conn, sa.insert(self._schema.orders).values(**payload))
            if enforce_buy_contract:
                persisted = conn.execute(
                    select(self._schema.orders.c.request_json).where(
                        and_(self._schema.orders.c.env == env, self._schema.orders.c.client_order_key == client_order_key)
                    )
                ).scalar()
                _assert_kr_buy_intent_readback(persisted, safe_request_json)
            return inserted_id, True

    def mark_submitted(
        self,
        env: str,
        client_order_key: str,
        kis_odno: str | None,
        response_json: dict | None,
        *,
        entry_meta_json: dict | None = None,
        submitted_qty: int | None = None,
    ) -> str:
        safe_response_json = json_sanitize(response_json or {})
        verified_order_no = _kr_unresolved_broker_identity(kis_odno, safe_response_json)
        unresolved_identity = (
            str(safe_response_json.get("rt_cd") or "").upper() == "UNRESOLVED_ACK"
            or str(safe_response_json.get("msg_cd") or "").upper() == "BROKER_SUBMIT_OUTCOME_UNKNOWN"
        )
        values = {
            "status": "SUBMITTED",
            "kis_odno": verified_order_no,
            "broker_order_id": verified_order_no if unresolved_identity else (kis_odno or client_order_key),
            "response_json": safe_response_json,
            "submitted_at": func.now(),
            "updated_at": func.now(),
        }
        if submitted_qty is not None and int(submitted_qty) > 0:
            values["qty"] = int(submitted_qty)
        if entry_meta_json:
            values.update(_entry_meta_columns(entry_meta_json, json_field="entry_meta_json"))
        with self.engine.begin() as conn:
            trading_epoch_id = active_trading_epoch_id(
                conn, env=env, account_id=get_account_key(env=env),
                required=trading_epoch_enforced(),
            )
            order_conditions = [
                self._schema.orders.c.env == env,
                self._schema.orders.c.client_order_key == client_order_key,
            ]
            if trading_epoch_id is not None:
                order_conditions.append(
                    self._schema.orders.c.trading_epoch_id == trading_epoch_id
                )
            stmt = (
                sa.update(self._schema.orders)
                .where(and_(*order_conditions))
                .values(**values)
            )
            try:
                with conn.begin_nested():
                    result = conn.execute(stmt)
                if int(result.rowcount or 0) != 1:
                    logger.error(
                        "[ORDERS][MARK_SUBMITTED][EPOCH_MISS] env=%s key=%s epoch=%s",
                        env, client_order_key, trading_epoch_id,
                    )
                    return "ORDER_NOT_FOUND_CURRENT_EPOCH"
                return "SUBMITTED"
            except IntegrityError as exc:
                if not kis_odno:
                    raise
                existing_conditions = [
                    self._schema.orders.c.env == env,
                    self._schema.orders.c.broker_order_id == kis_odno,
                    self._kr_broker_trade_day_expr() == now_kst().date(),
                ]
                current_conditions = [
                    self._schema.orders.c.env == env,
                    self._schema.orders.c.client_order_key == client_order_key,
                ]
                if trading_epoch_id is not None:
                    existing_conditions.append(
                        self._schema.orders.c.trading_epoch_id == trading_epoch_id
                    )
                    current_conditions.append(
                        self._schema.orders.c.trading_epoch_id == trading_epoch_id
                    )
                existing = conn.execute(
                    select(self._schema.orders).where(and_(*existing_conditions))
                ).mappings().first()
                current = conn.execute(
                    select(self._schema.orders).where(and_(*current_conditions))
                ).mappings().first()
                # Matching symbol/side/qty is NOT enough to prove the same
                # broker submission. Only the exact durable client intent may
                # recover an ACK from a unique-index collision.
                same_identity = bool(
                    existing and current
                    and str(existing.get("client_order_key") or "") == client_order_key
                    and str(existing.get("order_id") or "") == str(current.get("order_id") or "")
                )
                if same_identity:
                    recovered_values = dict(values)
                    recovered_values.pop("broker_order_id", None)
                    recovered_values["status"] = "ACKED_IDEMPOTENT_RECOVERED"
                    conn.execute(
                        sa.update(self._schema.orders)
                        .where(and_(*current_conditions))
                        .values(**recovered_values)
                    )
                    logger.warning("[ORDER_ACK_IDEMPOTENT_RECOVERED] env=%s key=%s broker_order_id=%s", env, client_order_key, kis_odno)
                    return "ORDER_ACK_IDEMPOTENT_RECOVERED"
                conn.execute(
                    sa.update(self._schema.orders)
                    .where(and_(*current_conditions))
                    .values(status="ACK_DB_FAILED_RECONCILE_REQUIRED", response_json=safe_response_json, updated_at=func.now())
                )
                logger.error("[AMBIGUOUS_BROKER_ORDER_ID] env=%s key=%s broker_order_id=%s err=%s", env, client_order_key, kis_odno, exc)
                return "AMBIGUOUS_BROKER_ORDER_ID"

    def mark_unresolved_ack(
        self,
        env: str,
        client_order_key: str,
        error_payload: dict | None,
        *,
        submitted_qty: int | None = None,
        kis_odno: str | None = None,
    ) -> None:
        """Fence a broker submit whose ACK outcome is unknown.

        This is intentionally an open-order state. It blocks duplicate BUY
        submission until broker reconciliation proves fill/reject/cancel.
        """
        safe_payload = json_sanitize(error_payload or {})
        values = {
            "status": "UNRESOLVED_ACK",
            "response_json": safe_payload,
            "submitted_at": func.now(),
            "updated_at": func.now(),
        }
        if submitted_qty is not None and int(submitted_qty) > 0:
            values["qty"] = int(submitted_qty)
        if kis_odno:
            # This method itself establishes UNRESOLVED_ACK even if the
            # caller's error payload omits rt_cd/msg_cd. Never persist a
            # semantic client key as a broker-order identifier.
            actual_order_no = _kr_unresolved_broker_identity(
                kis_odno, {"rt_cd": "UNRESOLVED_ACK"}
            )
            values["kis_odno"] = actual_order_no
            values["broker_order_id"] = actual_order_no
        with self.engine.begin() as conn:
            trading_epoch_id = active_trading_epoch_id(
                conn, env=env, account_id=get_account_key(env=env),
                required=trading_epoch_enforced(),
            )
            conditions = [
                self._schema.orders.c.env == env,
                self._schema.orders.c.client_order_key == client_order_key,
            ]
            if trading_epoch_id is not None:
                conditions.append(self._schema.orders.c.trading_epoch_id == trading_epoch_id)
            conn.execute(
                sa.update(self._schema.orders)
                .where(and_(*conditions))
                .values(**values)
            )

    def mark_acked(
        self,
        env: str,
        kis_odno: str | None,
        response_json: dict | None,
        *,
        entry_meta_json: dict | None = None,
    ) -> str | None:
        """Return the exact committed ACK row ID, or None when not proven."""
        if not kis_odno:
            logger.error("[ORDERS][MARK_ACKED][BLOCK] reason=ODNO_MISSING")
            return
        safe_response_json = json_sanitize(response_json or {})
        values = {
            "status": "ACKED",
            "response_json": safe_response_json,
            "broker_order_id": kis_odno,
            "acked_at": func.now(),
            "updated_at": func.now(),
        }
        if entry_meta_json:
            values.update(_entry_meta_columns(entry_meta_json, json_field="entry_meta_json"))
        with self.engine.begin() as conn:
            trading_epoch_id = active_trading_epoch_id(
                conn, env=env, account_id=get_account_key(env=env),
                required=trading_epoch_enforced(),
            )
            conditions = [
                self._schema.orders.c.env == env,
                self._schema.orders.c.kis_odno == kis_odno,
                self._kr_broker_trade_day_expr() == now_kst().date(),
            ]
            if trading_epoch_id is not None:
                conditions.append(self._schema.orders.c.trading_epoch_id == trading_epoch_id)
            rows = conn.execute(
                sa.select(self._schema.orders.c.order_id).where(and_(*conditions))
                .limit(2).with_for_update()
            ).scalars().all()
            if len(rows) != 1:
                logger.error(
                    "[ORDERS][MARK_ACKED][BLOCK] odno=%s matched=%d reason=DAY_EPOCH_NOT_UNIQUE",
                    kis_odno, len(rows),
                )
                return
            result = conn.execute(
                sa.update(self._schema.orders)
                .where(self._schema.orders.c.order_id == rows[0])
                .values(**values)
            )
            if int(result.rowcount or 0) != 1:
                return None
            committed_order_id = str(rows[0])
        return committed_order_id

    def mark_filled(
        self,
        env: str,
        kis_odno: str | None = None,
        client_order_key: str | None = None,
    ) -> None:
        """Never terminalize multiple orders with a recycled KIS ODNO."""
        if not kis_odno and not client_order_key:
            logger.warning("[ORDERS][MARK_FILLED][SKIP] no identifier provided")
            return
        conditions = [self._schema.orders.c.env == env]
        if client_order_key:
            # Durable intent identity wins over a recycled broker number.
            conditions.append(self._schema.orders.c.client_order_key == client_order_key)
            if kis_odno:
                conditions.append(self._schema.orders.c.kis_odno == kis_odno)
        else:
            conditions.extend([
                self._schema.orders.c.kis_odno == kis_odno,
                self._kr_broker_trade_day_expr() == now_kst().date(),
            ])
        with self.engine.begin() as conn:
            trading_epoch_id = active_trading_epoch_id(
                conn, env=env, account_id=get_account_key(env=env),
                required=trading_epoch_enforced(),
            )
            if trading_epoch_id is not None:
                conditions.append(self._schema.orders.c.trading_epoch_id == trading_epoch_id)
            rows = conn.execute(
                sa.select(self._schema.orders.c.order_id).where(and_(*conditions))
                .limit(2).with_for_update()
            ).scalars().all()
            if len(rows) != 1:
                logger.error(
                    "[ORDERS][MARK_FILLED][BLOCK] kis_odno=%s key=%s matched=%d "
                    "reason=ORDER_IDENTITY_UNVERIFIED",
                    kis_odno, client_order_key, len(rows),
                )
                return
            result = conn.execute(
                sa.update(self._schema.orders)
                .where(self._schema.orders.c.order_id == rows[0])
                .values(status="FILLED", updated_at=func.now())
            )
            updated_count = result.rowcount
        logger.info(
            "[ORDERS][STATUS_UPDATE] env=%s kis_odno=%s client_order_key=%s "
            "to=FILLED updated=%s",
            env, kis_odno, client_order_key, updated_count,
        )

    def mark_practice_sell_pretrade_not_sent(
        self, *, order_id: str, client_order_key: str, code: str, position_cycle_id: str,
    ) -> bool:
        """Persist pre-claim proof on exactly the newly created PB1 practice SELL."""
        if not all((order_id, client_order_key, code, position_cycle_id)):
            return False
        order = self._schema.orders
        fills, claims, attempts = self._schema.fills, self._schema.execution_claims, self._schema.execution_attempts
        other = order.alias("pretrade_duplicate")
        with self.engine.begin() as conn:
            epoch = active_trading_epoch_id(
                conn, env="practice", account_id=get_account_key(env="practice"),
                required=True,
            )
            if not epoch:
                return False
            result = conn.execute(
                sa.update(order).where(and_(
                    order.c.order_id == order_id,
                    order.c.client_order_key == client_order_key,
                    order.c.env == "practice",
                    order.c.trading_epoch_id == epoch,
                    order.c.strategy == "pb1_pullback_close",
                    order.c.code == code,
                    order.c.position_cycle_id == position_cycle_id,
                    order.c.side == "SELL",
                    order.c.status == "CREATED",
                    order.c.kis_odno.is_(None),
                    order.c.broker_order_id.is_(None),
                    order.c.submitted_at.is_(None),
                    order.c.acked_at.is_(None),
                    order.c.request_json["strategy_owner"].as_string() == "PB1",
                    or_(order.c.response_json.is_(None),
                        sa.cast(order.c.response_json, sa.String).in_(["null", "{}"])),
                    ~sa.exists(sa.select(fills.c.order_id).where(
                        fills.c.order_id == order.c.order_id)).correlate(order),
                    ~sa.exists(sa.select(attempts.c.attempt_id).select_from(
                        attempts.join(claims, attempts.c.action_key == claims.c.action_key)).where(
                        attempts.c.client_order_key == client_order_key,
                        claims.c.env == "practice", claims.c.market == "KR")),
                    ~sa.exists(sa.select(other.c.order_id).where(
                        other.c.env == "practice", other.c.trading_epoch_id == epoch,
                        other.c.client_order_key == client_order_key,
                        other.c.order_id != order_id)),
                )).values(
                    status="ERROR",
                    response_json={
                        "rt_cd": "KR_PB1_SELL_PRETRADE_DENIED",
                        "broker_submit": False,
                        "order_http_attempted": False,
                    },
                    updated_at=func.now(),
                )
            )
            return result.rowcount == 1

    def mark_error(self, env: str, client_order_key: str, error_payload: dict | None) -> None:
        safe_error_payload = json_sanitize(error_payload or {})
        with self.engine.begin() as conn:
            trading_epoch_id = active_trading_epoch_id(
                conn, env=env, account_id=get_account_key(env=env),
                required=trading_epoch_enforced(),
            )
            conditions = [
                self._schema.orders.c.env == env,
                self._schema.orders.c.client_order_key == client_order_key,
            ]
            if trading_epoch_id is not None:
                conditions.append(self._schema.orders.c.trading_epoch_id == trading_epoch_id)
            conn.execute(
                sa.update(self._schema.orders)
                .where(and_(*conditions))
                .values(status="ERROR", response_json=safe_error_payload, updated_at=func.now()),
            )

    def mark_cancelled(self, env: str, client_order_key: str, response_json: dict | None = None) -> None:
        safe_response_json = json_sanitize(response_json or {})
        with self.engine.begin() as conn:
            trading_epoch_id = active_trading_epoch_id(
                conn, env=env, account_id=get_account_key(env=env),
                required=trading_epoch_enforced(),
            )
            conditions = [
                self._schema.orders.c.env == env,
                self._schema.orders.c.client_order_key == client_order_key,
            ]
            if trading_epoch_id is not None:
                conditions.append(self._schema.orders.c.trading_epoch_id == trading_epoch_id)
            conn.execute(
                sa.update(self._schema.orders)
                .where(and_(*conditions))
                .values(status="CANCELLED", response_json=safe_response_json, updated_at=func.now()),
            )

    def get_open_orders(
        self,
        env: str,
        *,
        code: str | None = None,
        side: str | None = None,
        trade_date: date | str | None = None,
        include_stale: bool = False,
        max_age_minutes: int | None = None,
        fail_open: bool | None = None,
    ) -> list[dict]:
        """
        Open order 조회 (code/side/trade_date 필터 지원).
        
        Args:
            env: 환경 (practice/real)
            code: 종목코드 필터 (optional)
            side: 매수/매도 필터 (BUY/SELL, optional)
            trade_date: 거래일 필터 (optional)
            include_stale: 전일 이전 주문 포함 여부 (default: False)
            max_age_minutes: 최대 생성 시간 (optional)
        
        Returns:
            Open order 리스트
        """
        # Open broker-tracked states must stay observable to reconciliation and
        # health checks. Age-based expiry is deliberately scoped separately in
        # expire_stale_open_orders() to pre-broker states only.
        open_statuses = [
            "CREATED", "INTENT", "SUBMITTED", "ACKED", "ACCEPTED",
            "PARTIAL_FILLED", "UNRESOLVED_ACK",
        ]
        conditions = [
            self._schema.orders.c.env == env,
            self._schema.orders.c.status.in_(open_statuses),
        ]
        
        if code:
            conditions.append(self._schema.orders.c.code == code)
        
        if side:
            conditions.append(self._schema.orders.c.side == side)
        
        if trade_date is not None:
            seoul = pytz.timezone("Asia/Seoul")
            if isinstance(trade_date, datetime):
                civil_day = (
                    trade_date.astimezone(seoul).date()
                    if trade_date.tzinfo is not None else trade_date.date()
                )
            elif isinstance(trade_date, date):
                civil_day = trade_date
            elif isinstance(trade_date, str):
                civil_day = datetime.fromisoformat(trade_date).date()
            else:
                raise ValueError("KR_OPEN_ORDERS_INVALID_TRADE_DATE")
            # SQL compares UTC timestamps. Localize each boundary instead of
            # attaching the pytz object directly (that uses its historic LMT).
            midnight = datetime.combine(civil_day, datetime.min.time())
            start = seoul.localize(midnight).astimezone(pytz.UTC)
            end = seoul.localize(midnight + timedelta(days=1)).astimezone(pytz.UTC)
            conditions.extend((
                self._schema.orders.c.created_at >= start,
                self._schema.orders.c.created_at < end,
            ))
        elif not include_stale:
            # 기본적으로 전일 이전 주문 제외 (오늘 00:00 이후만)
            now = now_kst()
            start = now.replace(hour=0, minute=0, second=0, microsecond=0)
            conditions.append(self._schema.orders.c.created_at >= start)
        
        if max_age_minutes:
            now = now_kst()
            cutoff = now - timedelta(minutes=max_age_minutes)
            conditions.append(self._schema.orders.c.created_at >= cutoff)
        
        stmt = select(self._schema.orders).where(and_(*conditions))
        if fail_open:
            logger.error(
                "[ORDERS][LOOKUP_FAIL_OPEN_REJECTED] op=orders.get_open_orders env=%s",
                env,
            )
        return self._read_mappings_with_guard(
            stmt,
            op_name="orders.get_open_orders",
            fail_open=False,
        )

    # functools.wraps also copies this native capability to installed guards.
    get_open_orders._kr_native_kst_date_filter = True

    def has_open_order_for_code(
        self,
        env: str,
        code: str,
        side: str,
        trade_date: date | None = None,
    ) -> bool:
        """
        특정 종목/사이드의 open order 존재 여부 확인.
        
        Args:
            env: 환경
            code: 종목코드
            side: BUY/SELL
            trade_date: 거래일 (optional, 기본값: 오늘)
        
        Returns:
            Open order 존재 여부
        """
        return bool(
            self.get_open_orders(
                env,
                code=code,
                side=side,
                trade_date=trade_date,
                include_stale=False,
                fail_open=False,
            )
        )

    def expire_stale_open_orders(
        self,
        env: str,
        *,
        before_dt: datetime,
        reason: str = "STALE_OPEN_ORDER_EXPIRED",
    ) -> int:
        """
        오래된 open order를 EXPIRED 상태로 변경.
        
        Args:
            env: 환경
            before_dt: 이 시각 이전에 생성된 open order를 만료 처리
            reason: 만료 사유 (log only, not stored in DB)
        
        Returns:
            만료 처리된 주문 수
        """
        import logging
        logger = logging.getLogger(__name__)
        
        # Only rows with no broker-submission evidence are safe to expire by
        # age. Once submitted/acked/partially-filled, broker reconciliation owns
        # the terminal decision so a real fill cannot be hidden by cleanup.
        open_statuses = ["CREATED", "INTENT"]
        
        logger.info("[ORDERS][STALE_REPAIR][START] env=%s before=%s reason=%s", env, before_dt.isoformat(), reason)
        
        with self.engine.begin() as conn:
            trading_epoch_id = active_trading_epoch_id(
                conn, env=env, account_id=get_account_key(env=env),
                required=trading_epoch_enforced(),
            )
            conditions = [
                self._schema.orders.c.env == env,
                self._schema.orders.c.status.in_(open_statuses),
                self._schema.orders.c.created_at < before_dt,
            ]
            if trading_epoch_id is not None:
                conditions.append(self._schema.orders.c.trading_epoch_id == trading_epoch_id)
            result = conn.execute(
                sa.update(self._schema.orders)
                .where(and_(*conditions))
                .values(
                    status="EXPIRED",
                    updated_at=func.now(),
                )
            )
            expired_count = result.rowcount
        
        logger.info("[ORDERS][STALE_REPAIR][DONE] env=%s expired=%s reason=%s", env, expired_count, reason)
        return expired_count

    def has_client_order_key(self, env: str, client_order_key: str) -> bool:
        stmt = select(self._schema.orders.c.order_id.label("order_id")).where(
            and_(self._schema.orders.c.env == env, self._schema.orders.c.client_order_key == client_order_key)
        )
        rows = self._read_mappings_with_guard(
            stmt,
            op_name="orders.has_client_order_key",
            fail_open=False,
        )
        return bool(rows)

    def get_order_by_client_order_key(self, env: str, client_order_key: str) -> dict | None:
        stmt = select(self._schema.orders).where(
            and_(self._schema.orders.c.env == env, self._schema.orders.c.client_order_key == client_order_key)
        )
        rows = self._read_mappings_with_guard(
            stmt,
            op_name="orders.get_order_by_client_order_key",
            fail_open=False,
        )
        return rows[0] if rows else None

    def list_orders_by_client_order_keys(
        self, env: str, client_order_keys: Iterable[str],
    ) -> list[dict]:
        """One strict pre-submit dedupe read for all KR PB1 candidate keys.

        This query MUST fail closed. An unavailable DB cannot prove that an
        order has not already crossed KIS and must never become an empty map.
        The order submit claim/idempotency fence remains authoritative for
        concurrent workers after this snapshot.
        """
        keys = sorted({str(key).strip() for key in client_order_keys if str(key).strip()})
        if not keys:
            return []
        stmt = (
            select(self._schema.orders)
            .where(and_(
                self._schema.orders.c.env == env,
                self._schema.orders.c.client_order_key.in_(keys),
            ))
            .order_by(self._schema.orders.c.created_at.desc())
        )
        return self._read_mappings_with_guard(
            stmt, op_name="orders.list_orders_by_client_order_keys", fail_open=False,
        )

    def list_existing_client_order_keys_for_retry(
        self, env: str, base_client_order_key: str,
    ) -> set[str]:
        """Fetch a retry-key family once, rather than N sequential DB reads.

        Must be fail-closed: if this read is unavailable, generating an
        apparently unused retry key could duplicate a broker order. The
        atomic execution claim remains responsible for concurrency races.
        """
        base = str(base_client_order_key or "").strip()
        if not base:
            return set()
        key_column = self._schema.orders.c.client_order_key
        stmt = select(key_column.label("client_order_key")).where(and_(
            self._schema.orders.c.env == env,
            or_(key_column == base, key_column.startswith(base + ":retry", autoescape=True)),
        ))
        rows = self._read_mappings_with_guard(
            stmt, op_name="orders.list_existing_client_order_keys_for_retry",
            fail_open=False,
        )
        return {
            str(row.get("client_order_key") or "") for row in rows
            if str(row.get("client_order_key") or "") == base
            or str(row.get("client_order_key") or "").startswith(base + ":retry")
        }

    def get_order_by_kis_odno(self, env: str, kis_odno: str) -> dict | None:
        """Legacy current-day lookup; refuse recycled/ambiguous ODNO matches.

        Historical settlement must call get_order_by_kis_odno_scoped with
        explicit original broker date, code and side.
        """
        broker_id = str(kis_odno or "").strip()
        if not broker_id:
            return None
        trading_epoch_id = active_trading_epoch_id(
            self.engine, env=env, account_id=get_account_key(env=env),
            required=False,
        )
        conditions = [
            self._schema.orders.c.env == env,
            self._kr_broker_trade_day_expr() == now_kst().date(),
            or_(self._schema.orders.c.kis_odno == broker_id,
                self._schema.orders.c.broker_order_id == broker_id),
        ]
        if trading_epoch_id is not None:
            conditions.append(self._schema.orders.c.trading_epoch_id == str(trading_epoch_id))
        else:
            conditions.append(self._schema.orders.c.trading_epoch_id.is_(None))
        rows = _safe_repo_read(
            self.engine,
            select(self._schema.orders).where(and_(*conditions)).limit(2),
            op_name="orders.get_order_by_kis_odno_current_day",
            fail_open=False,
        )
        if len(rows) != 1:
            logger.warning(
                "[ORDERS][BROKER_LOOKUP][UNVERIFIED] env=%s odno=%s matched=%d action=NONE",
                env, broker_id, len(rows),
            )
            return None
        return rows[0]

    def get_order_by_kis_odno_scoped(
        self, env: str, kis_odno: str, *, trade_date: date, code: str, side: str,
        account_id: str | None = None, trading_epoch_id: str | None = None,
    ) -> dict | None:
        """Bind actual KIS execution ONLY to a unique same-day KR source order.

        Broker numbers may be recycled across days. Never use symbol-only or
        unscoped order-number lookup to mutate an existing position lifecycle.
        Missing/ambiguous matches remain unattributed for later review.
        """
        broker_id = str(kis_odno or "").strip()
        symbol = str(code or "").strip().lstrip("A").zfill(6)
        direction = str(side or "").strip().upper()
        if not broker_id or not isinstance(trade_date, date) or not symbol or direction not in {"BUY", "SELL"}:
            return None
        if (account_id is None) != (trading_epoch_id is None):
            raise ValueError("KR_SOURCE_ORDER_ACCOUNT_EPOCH_SCOPE_INCOMPLETE")
        # KIS may render order numbers with or without leading zeros.
        variants = {broker_id, broker_id.zfill(10), broker_id.lstrip("0") or "0"}
        # Reconciled shadow rows are not original source orders. A duplicate
        # source order is still ambiguous and must fail closed.
        conditions = [
            self._schema.orders.c.env == env,
            self._schema.orders.c.side == direction,
            self._schema.orders.c.code == symbol,
            self._kr_broker_trade_day_expr() == trade_date,
            or_(self._schema.orders.c.kis_odno.in_(variants),
                self._schema.orders.c.broker_order_id.in_(variants)),
        ]
        stmt = select(self._schema.orders)
        if account_id is not None:
            # This scoped API is used for authoritative original broker
            # source attribution. Shadow RECONCILE records are not original
            # orders. Preserve legacy unscoped offline diagnostic lookups.
            conditions.append(or_(self._schema.orders.c.stage.is_(None),
                                  self._schema.orders.c.stage != "RECONCILE"))
            if not str(account_id).strip() or not str(trading_epoch_id).strip():
                raise RuntimeError("KR_SOURCE_ORDER_ACCOUNT_EPOCH_UNPROVEN")
            stmt = stmt.join(
                self._schema.portfolio_epochs,
                self._schema.portfolio_epochs.c.portfolio_epoch_id ==
                self._schema.orders.c.portfolio_epoch_id,
            )
            conditions.extend((
                self._schema.orders.c.trading_epoch_id == trading_epoch_id,
                self._schema.orders.c.position_cycle_id.is_not(None),
                self._schema.portfolio_epochs.c.env == env,
                self._schema.portfolio_epochs.c.account_id == account_id,
                self._schema.portfolio_epochs.c.trading_epoch_id == trading_epoch_id,
                self._schema.portfolio_epochs.c.strategy == self._schema.orders.c.strategy,
                self._schema.portfolio_epochs.c.status == "ACTIVE",
            ))
        stmt = stmt.where(and_(*conditions)).limit(2)
        matches = self._read_mappings_with_guard(
            stmt, op_name="orders.get_order_by_kis_odno_scoped", fail_open=False,
        )
        if len(matches) > 1:
            logger.error(
                "[RECONCILE][BROKER_ORDER_AMBIGUOUS] code=%s side=%s trade_date=%s "
                "matched=%s action=KEEP_UNATTRIBUTED",
                symbol, direction, trade_date, len(matches),
            )
            return None
        return matches[0] if matches else None

    def index_original_orders_for_kr_reconcile(
        self, env: str, *, trade_date: date,
        account_id: str, trading_epoch_id: str,
        max_rows: int = 2048,
    ) -> dict | None:
        """One exact-scope read instead of N same-day original-order lookups.

        The query duplicates the strict source-match requirements from
        get_order_by_kis_odno_scoped. A truncated result never becomes a
        claim of complete source evidence; the caller falls back to exact
        single-row DB lookups if this optimization is unavailable.
        """
        if (str(env).lower() != "practice"
                or not isinstance(trade_date, date)
                or not str(account_id or "").strip()
                or not str(trading_epoch_id or "").strip()):
            raise ValueError("KR_BULK_SOURCE_SCOPE_INCOMPLETE")
        safe_limit = max(1, min(int(max_rows), 2048))
        schema = self._schema
        stmt = (
            select(schema.orders)
            .join(schema.portfolio_epochs,
                  schema.portfolio_epochs.c.portfolio_epoch_id ==
                  schema.orders.c.portfolio_epoch_id)
            .where(and_(
                schema.orders.c.env == env,
                self._kr_broker_trade_day_expr() == trade_date,
                schema.orders.c.side.in_(("BUY", "SELL")),
                or_(schema.orders.c.stage.is_(None),
                    schema.orders.c.stage != "RECONCILE"),
                schema.orders.c.position_cycle_id.is_not(None),
                schema.orders.c.trading_epoch_id == trading_epoch_id,
                schema.portfolio_epochs.c.env == env,
                schema.portfolio_epochs.c.account_id == account_id,
                schema.portfolio_epochs.c.trading_epoch_id == trading_epoch_id,
                schema.portfolio_epochs.c.strategy == schema.orders.c.strategy,
                schema.portfolio_epochs.c.status == "ACTIVE",
            ))
            .limit(safe_limit + 1)
        )
        rows = self._read_mappings_with_guard(
            stmt, op_name="orders.index_original_orders_for_kr_reconcile",
            fail_open=False,
        )
        if len(rows) > safe_limit:
            logger.warning(
                "[KR_RECONCILE][BULK_SOURCE] rows_over_limit=%s "
                "action=FALLBACK_TO_EXACT_LOOKUP",
                safe_limit,
            )
            return None
        from trader.kr.reconcile_source_bulk import index_scoped_source_rows
        indexed = index_scoped_source_rows(rows, trade_date=trade_date)
        logger.info(
            "[KR_RECONCILE][BULK_SOURCE] scoped_rows=%s keys=%s "
            "ambiguous=%s order_authorization=0",
            len(rows), len(indexed), sum(1 for value in indexed.values()
                                         if value is None),
        )
        return indexed

    def has_blocking_order_today(
        self,
        env: str,
        code: str,
        side: str,
        stage: str | None = None,
        trade_date: str | None = None,
    ) -> tuple[bool, dict | None]:
        """
        오늘 같은 종목/사이드/스테이지에 대해 '블록 상태'의 주문이 이미 존재하는지 확인.
        블록 상태: SUBMITTED, ACCEPTED, FILLED, PARTIAL_FILLED
        재시도 허용 상태: REJECTED, FAILED, ERROR, SKIP, INTENT
        
        Returns:
            (is_blocked: bool, prior_order: dict | None)
            prior_order에는 status, created_at, client_order_key, run_id 등 포함
        """
        if not trade_date:
            now = now_kst()
            start = now.replace(hour=0, minute=0, second=0, microsecond=0)
            end = start + timedelta(days=1)
        else:
            from datetime import datetime
            day = datetime.fromisoformat(trade_date)
            start = day.replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=pytz.timezone('Asia/Seoul'))
            end = start + timedelta(days=1)
        
        # 블록 상태만 필터링
        blocking_statuses = ['SUBMITTED', 'ACCEPTED', 'FILLED', 'PARTIAL_FILLED']
        
        conditions = [
            self._schema.orders.c.env == env,
            self._schema.orders.c.code == code,
            self._schema.orders.c.side == side,
            self._schema.orders.c.created_at >= start,
            self._schema.orders.c.created_at < end,
            self._schema.orders.c.status.in_(blocking_statuses),
        ]
        
        if stage:
            conditions.append(self._schema.orders.c.stage == stage)
        
        stmt = (
            select(self._schema.orders)
            .where(and_(*conditions))
            .order_by(self._schema.orders.c.created_at.desc())
            .limit(1)
        )
        rows = self._read_mappings_with_guard(
            stmt,
            op_name="orders.has_blocking_order_today",
            fail_open=False,
        )
        if rows:
            return True, rows[0]
        return False, None

    def list_recent_holdings_promoted_orders_for_repair(
        self, env: str, *, lookback_days: int = 35, limit: int = 128,
    ) -> list[dict]:
        """Find terminalized balance promotions across dates in this trading epoch.

        Fail closed on DB errors. Current-day-only listing is insufficient once
        yesterday's ACK was terminalized before its position/claim converged.
        Historical replay must use saved order evidence, never today's balance
        as the original post-order snapshot.
        """
        now = now_kst()
        cutoff = now - timedelta(days=min(max(int(lookback_days), 1), 90))
        trading_epoch_id = active_trading_epoch_id(
            self.engine, env=env, account_id=get_account_key(env=env),
            required=trading_epoch_enforced(),
        )
        if trading_epoch_id is None:
            return []
        conditions = [
            self._schema.orders.c.env == env,
            self._schema.orders.c.trading_epoch_id == trading_epoch_id,
            self._schema.orders.c.created_at >= cutoff,
            self._schema.orders.c.status.in_((
                "FILLED", "FILLED_QTY_CONFIRMED_PRICE_UNRESOLVED",
            )),
            sa.cast(self._schema.orders.c.response_json, sa.String).like(
                '%"promotion_source"%kis_holdings%'
            ),
        ]
        stmt = (
            select(self._schema.orders)
            .where(and_(*conditions))
            .order_by(self._schema.orders.c.created_at.desc())
            .limit(min(max(int(limit), 1), 256))
        )
        return self._read_mappings_with_guard(
            stmt,
            op_name="orders.list_recent_holdings_promoted_orders_for_repair",
            fail_open=False,
        )

    def list_today_orders(
        self,
        env: str,
        *,
        side: str | None = None,
        code: str | None = None,
        status_exclude: Iterable[str] | None = ("ERROR",),
        fail_open: bool | None = None,
        scoped_account_id: str | None = None,
        expected_trading_epoch_id: str | None = None,
    ) -> list[dict]:
        now = now_kst()
        start = now.replace(hour=0, minute=0, second=0, microsecond=0)
        end = start + timedelta(days=1)
        start_bp = sa.bindparam("created_at_1", start, type_=sa.DateTime(timezone=True))
        end_bp = sa.bindparam("created_at_2", end, type_=sa.DateTime(timezone=True))
        conditions = [self._schema.orders.c.env == sa.bindparam("env_1", env), self._schema.orders.c.created_at >= start_bp, self._schema.orders.c.created_at < end_bp]
        if (scoped_account_id is None) != (expected_trading_epoch_id is None):
            raise ValueError("account and expected epoch must be supplied together")
        if scoped_account_id is not None and (
            not scoped_account_id.strip() or not expected_trading_epoch_id.strip()
        ):
            raise ValueError("empty scoped account or epoch")
        trading_epoch_id = active_trading_epoch_id(
            self.engine, env=env,
            account_id=scoped_account_id if scoped_account_id is not None else get_account_key(env=env),
            required=scoped_account_id is not None or trading_epoch_enforced(),
        )
        if expected_trading_epoch_id is not None and trading_epoch_id != expected_trading_epoch_id:
            raise RuntimeError("scoped active trading epoch disagrees")
        if trading_epoch_id:
            conditions.append(self._schema.orders.c.trading_epoch_id == trading_epoch_id)
        if side:
            conditions.append(self._schema.orders.c.side == sa.bindparam("side_1", side))
        if code:
            conditions.append(self._schema.orders.c.code == sa.bindparam("code_1", code))
        if status_exclude:
            conditions.append(self._schema.orders.c.status.not_in(list(status_exclude)))
        stmt = select(self._schema.orders).where(and_(*conditions))
        if fail_open:
            logger.error(
                "[ORDERS][LOOKUP_FAIL_OPEN_REJECTED] op=orders.list_today_orders env=%s",
                env,
            )
        return self._read_mappings_with_guard(
            stmt,
            op_name="orders.list_today_orders",
            fail_open=False,
        )

    def list_today_buy_orders(
        self,
        env: str,
        *,
        start_at: datetime | None = None,
        end_at: datetime | None = None,
        code: str | None = None,
        status_exclude: Iterable[str] | None = ("ERROR", "CANCELLED", "REJECTED", "FAILED", "SKIP"),
    ) -> list[dict]:
        now = now_kst()
        start = start_at or now.replace(hour=0, minute=0, second=0, microsecond=0)
        end = end_at or (start + timedelta(days=1))
        conditions = [
            self._schema.orders.c.env == sa.bindparam("env_buy_1", env),
            self._schema.orders.c.side == sa.bindparam("side_buy_1", "BUY"),
            self._schema.orders.c.created_at >= sa.bindparam("created_at_buy_1", start, type_=sa.DateTime(timezone=True)),
            self._schema.orders.c.created_at < sa.bindparam("created_at_buy_2", end, type_=sa.DateTime(timezone=True)),
        ]
        if code:
            conditions.append(self._schema.orders.c.code == sa.bindparam("code_buy_1", code))
        if status_exclude:
            conditions.append(self._schema.orders.c.status.not_in(list(status_exclude)))
        stmt = (
            select(self._schema.orders)
            .where(and_(*conditions))
            .order_by(self._schema.orders.c.created_at.desc())
        )
        return self._read_mappings_with_guard(
            stmt,
            op_name="orders.list_today_buy_orders",
            fail_open=False,
        )

    def has_today_buy_orders(
        self,
        env: str,
        *,
        start_at: datetime | None = None,
        end_at: datetime | None = None,
        code: str | None = None,
        status_exclude: Iterable[str] | None = ("ERROR", "CANCELLED", "REJECTED", "FAILED", "SKIP"),
    ) -> bool:
        return bool(
            self.list_today_buy_orders(
                env,
                start_at=start_at,
                end_at=end_at,
                code=code,
                status_exclude=status_exclude,
            )
        )

    # [2026-04-30] 당일 매도 주문 조회 (same-day sell rebuy block용)
    def list_today_sell_orders(
        self,
        env: str,
        *,
        start_at: datetime | None = None,
        end_at: datetime | None = None,
        code: str | None = None,
        status_exclude: Iterable[str] | None = ("ERROR", "CANCELLED", "REJECTED", "FAILED", "SKIP"),
    ) -> list[dict]:
        now = now_kst()
        start = start_at or now.replace(hour=0, minute=0, second=0, microsecond=0)
        end = end_at or (start + timedelta(days=1))
        conditions = [
            self._schema.orders.c.env == sa.bindparam("env_sell_1", env),
            self._schema.orders.c.side == sa.bindparam("side_sell_1", "SELL"),
            self._schema.orders.c.created_at >= sa.bindparam("created_at_sell_1", start, type_=sa.DateTime(timezone=True)),
            self._schema.orders.c.created_at < sa.bindparam("created_at_sell_2", end, type_=sa.DateTime(timezone=True)),
        ]
        if code:
            conditions.append(self._schema.orders.c.code == sa.bindparam("code_sell_1", code))
        if status_exclude:
            conditions.append(self._schema.orders.c.status.not_in(list(status_exclude)))
        stmt = (
            select(self._schema.orders)
            .where(and_(*conditions))
            .order_by(self._schema.orders.c.created_at.desc())
        )
        return self._read_mappings_with_guard(
            stmt,
            op_name="orders.list_today_sell_orders",
            fail_open=False,
        )

    def has_today_sell_for_code(
        self,
        env: str,
        code: str,
        *,
        start_at: datetime | None = None,
        end_at: datetime | None = None,
        status_exclude: Iterable[str] | None = ("ERROR", "CANCELLED", "REJECTED", "FAILED", "SKIP"),
    ) -> tuple[bool, str | None]:
        """오늘 해당 code에 대한 SELL 주문이 있는지 확인.
        Returns (exists: bool, last_sell_at: str | None)
        """
        rows = self.list_today_sell_orders(env, code=code, start_at=start_at, end_at=end_at, status_exclude=status_exclude)
        if rows:
            last_at = str(rows[0].get("created_at") or "")
            return True, last_at
        return False, None

    def _session_window_bounds(self, session: str, trade_date: date | datetime | str | None = None) -> tuple[datetime, datetime]:
        session_key = str(session or "").strip().lower()
        bounds = {
            "am": (9, 0, 12, 59),
            "pm": (13, 0, 15, 39),
        }
        start_hour, start_minute, end_hour, end_minute = bounds.get(session_key, bounds["am"])
        anchor = now_kst()
        if isinstance(trade_date, datetime):
            marker_date = trade_date.date()
        elif isinstance(trade_date, date):
            marker_date = trade_date
        elif isinstance(trade_date, str) and trade_date.strip():
            marker_date = datetime.fromisoformat(trade_date).date()
        else:
            marker_date = now_kst().date()
        anchor = anchor.replace(year=marker_date.year, month=marker_date.month, day=marker_date.day)
        return (
            anchor.replace(hour=start_hour, minute=start_minute, second=0, microsecond=0),
            anchor.replace(hour=end_hour, minute=end_minute, second=0, microsecond=0),
        )

    def list_today_session_buy_orders(
        self,
        env: str,
        session: str,
        *,
        trade_date: date | datetime | str | None = None,
        code: str | None = None,
    ) -> list[dict]:
        start_at, end_at = self._session_window_bounds(session, trade_date)
        return self.list_today_buy_orders(
            env,
            start_at=start_at,
            end_at=end_at,
            code=code,
        )

    def get_today_session_marker_payload(
        self,
        env: str,
        session: str,
        trade_date: date | datetime | str | None = None,
    ) -> dict:
        if isinstance(trade_date, datetime):
            marker_date = trade_date.date()
        elif isinstance(trade_date, date):
            marker_date = trade_date
        elif isinstance(trade_date, str) and trade_date.strip():
            marker_date = datetime.fromisoformat(trade_date).date()
        else:
            marker_date = now_kst().date()
        session_key = str(session or "").strip().lower() or "am"
        if session_key not in {"am", "pm", "close"}:
            session_key = "am"
        job_key = f"trade_session:{str(env or '').strip().lower() or 'practice'}:{session_key}:{marker_date.isoformat()}"
        schema = schema_for_engine(self.engine)
        stmt = select(schema.job_checkpoints.c.payload).where(schema.job_checkpoints.c.job_key == job_key)
        self._last_read_fail_open_op = None
        fail_open = False
        rows, read_fail_open = safe_read_mappings(
            self.engine,
            stmt,
            op_name="orders.get_today_session_marker_payload",
            fail_open=fail_open,
        )
        if read_fail_open:
            self._last_read_fail_open_op = "orders.get_today_session_marker_payload"
            logger.warning(
                "[DB][READ][FAIL_OPEN] op=orders.get_today_session_marker_payload -> returning {}"
            )
            return {}
        if not rows:
            return {}
        payload = rows[0].get("payload")
        return dict(payload or {}) if isinstance(payload, dict) else {}

    def has_today_session_marker(
        self,
        env: str,
        session: str,
        marker_type: str,
        trade_date: date | datetime | str | None = None,
    ) -> bool:
        marker_key = str(marker_type or "completed").strip().lower() or "completed"
        if isinstance(trade_date, datetime):
            marker_date = trade_date.date()
        elif isinstance(trade_date, date):
            marker_date = trade_date
        elif isinstance(trade_date, str) and trade_date.strip():
            marker_date = datetime.fromisoformat(trade_date).date()
        else:
            marker_date = now_kst().date()
        job_key = f"trade_session:{str(env or '').strip().lower() or 'practice'}:am:{marker_date.isoformat()}"
        if str(session or "").strip().lower() in {"am", "pm"}:
            job_key = f"trade_session:{str(env or '').strip().lower() or 'practice'}:{str(session or '').strip().lower()}:{marker_date.isoformat()}"
        schema = schema_for_engine(self.engine)
        stmt = select(schema.job_checkpoints.c.payload).where(schema.job_checkpoints.c.job_key == job_key)
        self._last_read_fail_open_op = None
        try:
            with self.engine.connect() as conn:
                payload = conn.execute(stmt).scalar()
            completed = bool((payload or {}).get(marker_key)) if isinstance(payload, dict) else False
            logger.info(
                "[DB][ORDERS][SESSION_MARKER] env=%s session=%s trade_date=%s marker_type=%s completed=%s",
                env,
                session,
                marker_date.isoformat(),
                marker_key,
                int(completed),
            )
            return completed
        except (OperationalError, DBAPIError, SATimeoutError, StatementError) as exc:
            logger.exception(
                "[DB][READ][FAIL] op=orders.has_today_session_marker fail_open=0 err_type=%s err=%s",
                type(exc).__name__,
                exc,
            )
            raise

    def has_today_am_session_marker(self, env: str, trade_date: date | datetime | str | None = None) -> bool:
        return self.has_today_session_marker(env, "am", "completed", trade_date)

    def list_orders_in_window(
        self,
        env: str,
        *,
        start_at: datetime,
        end_at: datetime,
        side: str | None = None,
        code: str | None = None,
        codes: Iterable[str] | None = None,
        status_include: Iterable[str] | None = None,
        status_exclude: Iterable[str] | None = None,
        strategy: str | None = None,
    ) -> list[dict]:
        env_n = _norm_env(env)
        code_list = [str(item).zfill(6) for item in (codes or []) if str(item or "").strip()]
        created_at_expr = self._window_expr(self._schema.orders.c.created_at)
        conditions = [
            self._schema.orders.c.env == env_n,
            created_at_expr >= start_at,
            created_at_expr < end_at,
        ]
        if side:
            conditions.append(self._schema.orders.c.side == str(side).upper())
        if code:
            conditions.append(self._schema.orders.c.code == str(code).zfill(6))
        elif code_list:
            conditions.append(self._schema.orders.c.code.in_(code_list))
        if strategy:
            conditions.append(self._schema.orders.c.strategy == strategy)
        if status_include:
            conditions.append(self._schema.orders.c.status.in_([str(item).upper() for item in status_include]))
        if status_exclude:
            conditions.append(self._schema.orders.c.status.not_in([str(item).upper() for item in status_exclude]))
        stmt = (
            select(self._schema.orders)
            .where(and_(*conditions))
            .order_by(created_at_expr.desc())
        )
        return self._read_mappings_with_guard(
            stmt,
            op_name="orders.list_orders_in_window",
            fail_open=False,
        )

    def _kr_broker_trade_day_expr(self):
        """KST broker trading day, identical to migration 0061 identity index."""
        stamp = sa.func.coalesce(
            self._schema.orders.c.submitted_at,
            self._schema.orders.c.acked_at,
            self._schema.orders.c.created_at,
        )
        if self.engine.dialect.name == "postgresql":
            return sa.cast(sa.func.timezone("Asia/Seoul", stamp), sa.Date)
        # SQLite CURRENT_TIMESTAMP is UTC. Match the Seoul day used by PostgreSQL.
        return sa.func.date(stamp, "+9 hours")

    def upsert_reconciled_order(
        self,
        *,
        env: str,
        run_id: str | None,
        strategy: str,
        sid: int,
        mode: int,
        code: str,
        market: str | None,
        side: str,
        ord_type: str,
        qty: int,
        limit_price: float | None,
        stage: str | None,
        client_order_key: str,
        kis_odno: str | None,
        status: str,
        request_json: dict | None,
        response_json: dict | None,
        submitted_at: datetime | None,
        acked_at: datetime | None,
        _conn: Any = None,
    ) -> str:
        db_url = str(self.engine.url)
        safe_request_json = json_sanitize(request_json or {})
        safe_response_json = json_sanitize(response_json or {})
        if str(side or "").upper() == "SELL" and (
            str(safe_response_json.get("rt_cd") or "").upper() == "UNRESOLVED_ACK"
            or str(safe_response_json.get("msg_cd") or "").upper() == "BROKER_SUBMIT_OUTCOME_UNKNOWN"
        ):
            kis_odno = _kr_unresolved_broker_identity(kis_odno, safe_response_json)
            broker_order_id = kis_odno
            # The provider has not acknowledged acceptance. Never upgrade
            # unknown submit to ACKED/ACCEPTED using a client key substitute.
            if str(status or "").upper() in {"ACK", "ACKED", "ACCEPTED", "SUBMITTED"}:
                status = "UNRESOLVED_ACK"
        else:
            broker_order_id = kis_odno or client_order_key
        account_id = get_account_key(env=env)

        from contextlib import nullcontext
        with (nullcontext(_conn) if _conn is not None else self.engine.begin()) as conn:
            trading_epoch_id = active_trading_epoch_id(
                conn, env=env, account_id=account_id, required=trading_epoch_enforced()
            )
            active_portfolio_epoch_id = _ensure_active_epoch(
                conn, self._schema, env=env, account_id=account_id,
                sid=sid, mode=mode, strategy=strategy,
            )
            _assert_portfolio_epoch_binding(
                conn, self._schema,
                portfolio_epoch_id=active_portfolio_epoch_id,
                trading_epoch_id=trading_epoch_id,
            )

            # The KIS ODNO may be reused on another trading day, including
            # across legacy NULL epochs. Never bind a global ODNO match.
            # A source execution timestamp is preferred to a DB insertion day.
            if self.engine.dialect.name == "sqlite":
                # SQLite strips offsets on binding and returns naive UTC
                # when an existing order is read back for reconciliation.
                submitted_at, acked_at = (
                    (stamp if stamp.tzinfo else pytz.UTC.localize(stamp)).astimezone(pytz.UTC)
                    if stamp is not None else None
                    for stamp in (submitted_at, acked_at)
                )
            source_time = submitted_at or acked_at or now_kst()
            broker_day = (
                source_time.astimezone(pytz.timezone("Asia/Seoul")).date()
                if source_time.tzinfo else source_time.date()
            )
            epoch_scope = str(trading_epoch_id) if trading_epoch_id is not None else "__legacy__"
            broker_row = None
            client_row = None
            orders = self._schema.orders
            broker_filter = None
            client_filter = None
            if broker_order_id:
                broker_filter = and_(
                    orders.c.env == env,
                    orders.c.broker_order_id == broker_order_id,
                    self._kr_broker_trade_day_expr() == broker_day,
                    sa.func.coalesce(orders.c.trading_epoch_id, "__legacy__") == epoch_scope,
                )
            if client_order_key:
                client_filter = and_(
                    orders.c.env == env,
                    orders.c.client_order_key == client_order_key,
                )

            if (
                env == "practice" and strategy == "pb1_pullback_close"
                and broker_filter is not None and client_filter is not None
            ):
                # One client match (unique by env/key) plus two broker
                # matches suffices to detect any original identity conflict.
                matches = conn.execute(
                    select(orders, broker_filter.label("_broker_probe"),
                           client_filter.label("_client_probe"))
                    .where(sa.or_(broker_filter, client_filter)).limit(3)
                ).mappings().all()
                broker_matches = [row for row in matches if row["_broker_probe"]]
                client_row = next((row for row in matches if row["_client_probe"]), None)
            else:
                broker_matches = (
                    conn.execute(select(orders).where(broker_filter).limit(2)).mappings().all()
                    if broker_filter is not None else []
                )
                if len(broker_matches) > 1:
                    raise RuntimeError("KR_RECONCILE_ORDER_IDENTITY_AMBIGUOUS")
                if client_filter is not None:
                    client_row = conn.execute(
                        select(orders).where(client_filter)
                    ).mappings().first()

            if len(broker_matches) > 1:
                raise RuntimeError("KR_RECONCILE_ORDER_IDENTITY_AMBIGUOUS")
            if broker_matches:
                broker_row = broker_matches[0]
            if broker_row and client_row and str(broker_row.get("order_id")) != str(client_row.get("order_id")):
                raise RuntimeError("KR_RECONCILE_ORDER_IDENTITY_COLLISION")
            existing_row = broker_row or client_row

            position_cycle_id = None
            portfolio_epoch_id = active_portfolio_epoch_id
            same_native_partial_observation = False
            if existing_row is not None:
                if trading_epoch_id is not None and str(existing_row.get("trading_epoch_id") or "") != str(trading_epoch_id):
                    raise RuntimeError("KR_RECONCILE_ORDER_TRADING_EPOCH_MISMATCH")
                same_identity = (
                    str(existing_row.get("code") or "").zfill(6) == str(code or "").zfill(6)
                    and str(existing_row.get("side") or "").upper() == str(side or "").upper()
                )
                if not same_identity:
                    raise RuntimeError("KR_RECONCILE_ORDER_IDENTITY_MISMATCH")
                portfolio_epoch_id = str(existing_row.get("portfolio_epoch_id") or active_portfolio_epoch_id)
                position_cycle_id = existing_row.get("position_cycle_id")
                _assert_portfolio_epoch_binding(
                    conn, self._schema,
                    portfolio_epoch_id=portfolio_epoch_id,
                    trading_epoch_id=trading_epoch_id,
                )
                existing_request = existing_row.get("request_json")
                if isinstance(existing_request, str):
                    try:
                        existing_request = json.loads(existing_request)
                    except Exception:
                        existing_request = {}
                if isinstance(existing_request, dict) and existing_request:
                    observed_request = safe_request_json
                    safe_request_json = json_sanitize(dict(existing_request))
                    if observed_request and observed_request != safe_request_json:
                        from trader.kr.reconcile_order_noop import same_replayed_native_partial_sell
                        same_native_partial_observation = (
                            _conn is not None
                            and env == "practice" and strategy == "pb1_pullback_close"
                            and str(side or "").upper() == "SELL"
                            and str(status or "").upper() == "PARTIAL_FILLED"
                            and bool(trading_epoch_id and portfolio_epoch_id and position_cycle_id)
                            and str(existing_row.get("strategy") or "") == strategy
                            and same_replayed_native_partial_sell(
                                persisted=existing_row,
                                request=observed_request, response=safe_response_json,
                                qty=qty,
                            )
                        )
                        if not same_native_partial_observation:
                            merged_observation = None
                            if (env == "practice" and strategy == "pb1_pullback_close"
                                    and str(existing_row.get("strategy") or "") == strategy
                                    and bool(trading_epoch_id and portfolio_epoch_id and position_cycle_id)
                                    and str(existing_row.get("client_order_key") or "") == str(client_order_key)
                                    and str(existing_row.get("kis_odno") or "") == str(kis_odno or "")
                                    and os.getenv("KR_RECONCILE_FLAT_OBSERVATION", "1") == "1"):
                                from trader.kr.reconcile_order_noop import merge_native_reconcile_observation
                                merged_observation = merge_native_reconcile_observation(
                                    persisted=existing_row, request=observed_request,
                                    response=safe_response_json,
                                )
                            if merged_observation is not None:
                                safe_request_json = merged_observation
                            else:
                                safe_request_json["_reconcile_observation"] = observed_request
                logger.info(
                    "[RECONCILE][ORDER_INTENT_PRESERVED] env=%s code=%s side=%s key=%s broker_order_id=%s epoch=%s",
                    env, code, side, client_order_key, broker_order_id, trading_epoch_id,
                )
            else:
                _assert_reconciled_order_is_current_epoch(
                    conn,
                    self._schema,
                    trading_epoch_id=trading_epoch_id,
                    observed_at=submitted_at or acked_at,
                )

            resolved_run_id = None
            if run_id is not None:
                candidate_run_id = uuid_value_for_url(db_url, run_id)
                run_exists = conn.execute(
                    select(self._schema.runs.c.run_id)
                    .where(self._schema.runs.c.run_id == candidate_run_id)
                    .limit(1)
                ).scalar()
                if run_exists is not None:
                    resolved_run_id = candidate_run_id
                else:
                    logger.error(
                        "[RECONCILE][RUN_ID_ORPHAN] env=%s strategy=%s code=%s side=%s run_id=%s "
                        "action=NULL_RUN_ID preserve_broker_observation=1",
                        env, strategy, code, side, run_id,
                    )
                    safe_response_json = json_sanitize({
                        **(safe_response_json or {}),
                        "reconcile_run_id_orphan": str(run_id),
                        "reconcile_run_id_action": "NULL_RUN_ID",
                    })

            payload = {
                "order_id": _coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=db_url),
                "position_cycle_id": position_cycle_id,
                "portfolio_epoch_id": portfolio_epoch_id,
                "trading_epoch_id": trading_epoch_id,
                "env": env,
                "run_id": resolved_run_id,
                "strategy": strategy,
                "sid": sid,
                "mode": mode,
                "code": code,
                "market": market,
                "side": side,
                "ord_type": ord_type,
                "qty": qty,
                "limit_price": limit_price,
                "stage": stage,
                "client_order_key": client_order_key,
                "status": status,
                "kis_odno": kis_odno,
                "broker_order_id": broker_order_id,
                "request_json": safe_request_json,
                "response_json": safe_response_json,
                "submitted_at": submitted_at,
                "acked_at": acked_at,
            }
            # The source history sometimes lacks a broker order status and
            # supplies RECONCILED. That is an observation, not fill evidence.
            # Enforce monotonicity INSIDE the SQL UPDATE: a separate settlement
            # transaction may promote this same order after our initial SELECT.
            # A Python-only read/if/write guard would then use a stale status.
            update_status = status
            if existing_row is not None:
                observed = str(status or "").upper()
                if observed == "RECONCILED":
                    # No broker state = no authority to replace *any*
                    # existing source-order state, including ACKED/SUBMITTED.
                    # Losing an open status could incorrectly permit a retry.
                    update_status = self._schema.orders.c.status
                elif observed == "PARTIAL_FILLED":
                    update_status = sa.case(
                        (
                            self._schema.orders.c.status.in_({
                                "FILLED", "CANCELLED", "CANCELED", "REJECTED",
                            }),
                            self._schema.orders.c.status,
                        ),
                        else_=status,
                    )
                elif observed in {"CANCELLED", "CANCELED", "REJECTED"}:
                    # An already fully executed source cannot become a
                    # zero-fill cancellation/rejection on a late status row.
                    update_status = sa.case(
                        (
                            self._schema.orders.c.status == "FILLED",
                            self._schema.orders.c.status,
                        ),
                        else_=status,
                    )
            update_cols = {
                "status": update_status,
                "kis_odno": kis_odno,
                "broker_order_id": broker_order_id,
                "response_json": safe_response_json,
                "request_json": safe_request_json,
                "submitted_at": submitted_at,
                "acked_at": acked_at,
                "updated_at": func.now(),
            }

            if same_native_partial_observation:
                from trader.kr.reconcile_order_noop import same_partial_sell_update
                if same_partial_sell_update(
                    persisted=existing_row, incoming=payload,
                    sqlite=(conn.dialect.name == "sqlite"),
                ):
                    logger.info(
                        "[KR_RECONCILE][PARTIAL_ORDER_REPLAY_NOOP] code=%s "
                        "claim_skip=0 settlement_skip=0 correction_skip=0", code,
                    )
                    return str(existing_row["order_id"])

            if existing_row is not None and (
                env == "practice"
                and str(strategy) == "pb1_pullback_close"
                and str(status or "").upper() == "FILLED"
            ):
                from trader.kr.reconcile_order_noop import (
                    same_proven_filled_order, same_native_terminal_order_update,
                )
                # The original source/epoch/portfolio collision checks have
                # already executed. Only omit the identical terminal order
                # UPDATE. Native KIS evidence, claim/settlement, inbox and
                # correction paths still execute in the canonical reconciler.
                if same_proven_filled_order(
                    persisted=existing_row, incoming=payload,
                ) or (
                    os.getenv("KR_RECONCILE_TERMINAL_NATIVE_NOOP", "1") == "1"
                    and same_native_terminal_order_update(
                        persisted=existing_row, incoming=payload,
                        sqlite=(conn.dialect.name == "sqlite"),
                    )
                ):
                    logger.info(
                        "[KR_P0][FILLED_ORDER_NOOP] code=%s side=%s "
                        "source=EXACT_CONFIRMED_CUMULATIVE "
                        "claim_skip=0 settlement_skip=0 correction_skip=0",
                        code, side,
                    )
                    return str(existing_row["order_id"])

            if existing_row is not None:
                result = conn.execute(
                    sa.update(self._schema.orders)
                    .where(self._schema.orders.c.order_id == existing_row["order_id"])
                    .values(**update_cols)
                )
                if int(result.rowcount or 0) != 1:
                    raise RuntimeError("KR_RECONCILE_ORDER_UPDATE_FAILED")
                return str(existing_row["order_id"])

            stmt = sa.insert(self._schema.orders).values(**payload).returning(self._schema.orders.c.order_id)
            try:
                order_id = conn.execute(stmt).scalar()
            except IntegrityError as exc:
                message = str(exc)
                if "orders_run_id_fkey" in message:
                    raise RuntimeError("KR_RECONCILE_ORDER_RUN_ID_FK") from exc
                raise RuntimeError("KR_RECONCILE_ORDER_INTEGRITY_ERROR") from exc
            return str(order_id or payload["order_id"])

    # ------------------------------------------------------------------
    # Guard helpers — exit block / re-entry guard
    # ------------------------------------------------------------------

    _STOP_EXIT_REASONS: frozenset = frozenset(
        {
            "STOP_HIT_EFFECTIVE",
            "EXIT_HARD_STOP",
            "STOP_LOSS",
            "TRAILING_STOP",
            "EXIT_TRAILING_STOP",
            "FAILED_BREAKOUT_EXIT",
            "RISK_OFF_EXIT",
            "EXIT_RISK_OFF",
            "MA20_BREAK_EXIT",
            "MA50_BREAK_EXIT",
            "EXIT_MA20_BREAK",
            "EXIT_MA50_BREAK",
            "TIME_STOP_EXIT",
            "EXIT_TIME_STOP",
            "MANUAL_RISK_EXIT",
            "EXIT_SWING_TIME_STOP",
            "EXIT_SWING_RUNNER_MA20_BREAK",
            "EXIT_CORE_HARD_STOP",
            "EXIT_CORE_RISK_OFF",
            "EXIT_CORE_MA50_BREAK",
            "EXIT_DAY_STOP_LOSS",
        }
    )

    def get_today_sell_orders(
        self,
        env: str,
        market: str | None,
        trade_date: str,
        *,
        code: str | None = None,
    ) -> list[dict]:
        """당일 KST 기준 SELL 주문 목록.

        Parameters
        ----------
        env : str
        market : str | None  — KOSPI / KOSDAQ / None (전체)
        trade_date : str     — "YYYY-MM-DD" KST 기준 거래일
        code : str | None    — 특정 종목만 조회 시
        """
        kst_tz = pytz.timezone("Asia/Seoul")
        try:
            date_obj = datetime.fromisoformat(trade_date).date()
        except (ValueError, TypeError):
            date_obj = now_kst().date()
        start_at = kst_tz.localize(datetime(date_obj.year, date_obj.month, date_obj.day, 0, 0, 0))
        end_at = kst_tz.localize(datetime(date_obj.year, date_obj.month, date_obj.day, 23, 59, 59))
        env_n = _norm_env(env)
        created_at_expr = self._window_expr(self._schema.orders.c.created_at)
        conditions = [
            self._schema.orders.c.env == env_n,
            self._schema.orders.c.side == "SELL",
            created_at_expr >= start_at,
            created_at_expr <= end_at,
        ]
        if code:
            conditions.append(self._schema.orders.c.code == str(code).zfill(6))
        if market:
            conditions.append(self._schema.orders.c.market == str(market).upper())
        stmt = (
            select(self._schema.orders)
            .where(and_(*conditions))
            .order_by(created_at_expr.desc())
        )
        rows = self._read_mappings_with_guard(stmt, op_name="orders.get_today_sell_orders")
        logger.info(
            "[DB][ORDERS][TODAY_SELL] env=%s market=%s trade_date=%s code=%s count=%s",
            env,
            market,
            trade_date,
            code,
            len(rows),
        )
        return rows

    def get_today_exit_events(
        self,
        env: str,
        market: str | None,
        trade_date: str,
        *,
        code: str | None = None,
        stop_reasons_only: bool = True,
    ) -> list[dict]:
        """당일 exit 주문에서 exit_reason 기반 이벤트 목록.

        exit_reason 컬럼 또는 request_json["exit_reason"] 에서 추출.
        stop_reasons_only=True 이면 STOP_EXIT_REASONS 에 해당하는 것만 반환.
        """
        sell_orders = self.get_today_sell_orders(env, market, trade_date, code=code)
        events = []
        for row in sell_orders:
            # exit_reason은 orders 테이블의 컬럼이거나 request_json 안에 있을 수 있음
            exit_reason = (
                row.get("exit_reason")
                or (row.get("request_json") or {}).get("exit_reason")
                or (row.get("entry_meta_json") or {}).get("exit_reason")
                or ""
            )
            reason_norm = str(exit_reason or "").strip().upper()
            if stop_reasons_only and reason_norm not in self._STOP_EXIT_REASONS:
                continue
            events.append(
                {
                    "code": row.get("code"),
                    "exit_reason": reason_norm,
                    "status": row.get("status"),
                    "created_at": row.get("created_at"),
                    "order_id": str(row.get("order_id") or ""),
                    "side": row.get("side"),
                }
            )
        logger.info(
            "[DB][ORDERS][TODAY_EXIT_EVENTS] env=%s market=%s trade_date=%s code=%s stop_only=%s count=%s",
            env,
            market,
            trade_date,
            code,
            int(stop_reasons_only),
            len(events),
        )
        return events

    def has_same_day_exit_block(
        self,
        env: str,
        market: str | None,
        trade_date: str,
        code: str,
    ) -> tuple[bool, str | None]:
        """당일 해당 종목에 STOP 계열 매도 주문이 있으면 (True, reason) 반환.

        PB1_BLOCK_REENTRY_AFTER_EXIT_SAME_DAY=1 일 때 entry guard 로직에서 호출.
        """
        events = self.get_today_exit_events(env, market, trade_date, code=code, stop_reasons_only=True)
        if events:
            reason = events[0].get("exit_reason")
            logger.info(
                "[DB][ORDERS][SAME_DAY_EXIT_BLOCK] env=%s code=%s trade_date=%s blocked=1 reason=%s",
                env,
                code,
                trade_date,
                reason,
            )
            return True, reason
        logger.debug(
            "[DB][ORDERS][SAME_DAY_EXIT_BLOCK] env=%s code=%s trade_date=%s blocked=0",
            env,
            code,
            trade_date,
        )
        return False, None


    def list_kr_close_recovery_buy_orders(
        self, env: str, strategy: str, codes: Iterable[str], trade_date: date,
    ) -> list[dict]:
        """Read exact current-day, broker-reconciled BUY contract candidates.

        Do not use a latest-BUY code-only lookup: previous positions/epochs or
        a later unrelated BUY must never donate DAY/SWING policy to a holding.
        The caller must independently verify original KIS execution and current
        KIS balance before any close-policy decision.
        """
        symbols = sorted({str(c or "").zfill(6) for c in codes if str(c or "").strip()})
        if not symbols or str(strategy) != "pb1_pullback_close":
            return []
        from zoneinfo import ZoneInfo
        trade_day = trade_date if isinstance(trade_date, date) else date.fromisoformat(str(trade_date))
        first = datetime.combine(trade_day, datetime.min.time()).replace(tzinfo=ZoneInfo("Asia/Seoul"))
        last = first + timedelta(days=1)
        conditions = [
            self._schema.orders.c.env == _norm_env(env),
            self._schema.orders.c.strategy == "pb1_pullback_close",
            self._schema.orders.c.side == "BUY",
            self._schema.orders.c.code.in_(symbols),
            self._schema.orders.c.status == "RECONCILED",
            self._schema.orders.c.created_at >= first,
            self._schema.orders.c.created_at < last,
        ]
        active_epoch = active_trading_epoch_id(
            self.engine, env=env, account_id=get_account_key(env=env),
            required=trading_epoch_enforced(),
        )
        if active_epoch is not None:
            conditions.append(self._schema.orders.c.trading_epoch_id == active_epoch)
        statement = (
            select(self._schema.orders)
            .where(and_(*conditions))
            .order_by(self._schema.orders.c.created_at.desc())
            .limit(max(1, len(symbols) * 8))
        )
        # Conservative close-policy proof: a failed DB read is NOT an empty
        # source of truth that authorizes a new SELL.
        return self._read_mappings_with_guard(
            statement, op_name="orders.list_kr_close_recovery_buy_orders",
            fail_open=False,
        )

    def find_latest_buy_entry_exit_plan(self, env: str, strategy: str, code: str, *, lookback: int | None = None) -> dict | None:
        lookback_n = max(1, int(lookback or os.getenv("PB1_ENTRY_EXIT_PLAN_LOOKBACK_N", "20") or 20))
        conditions = [
            self._schema.orders.c.env == env,
            self._schema.orders.c.strategy == strategy,
            self._schema.orders.c.code == str(code).zfill(6),
            self._schema.orders.c.side == "BUY",
            ~self._schema.orders.c.status.in_(["ERROR", "CANCELED", "CANCELLED", "REJECTED"]),
        ]
        trading_epoch_id = active_trading_epoch_id(
            self.engine,
            env=env,
            account_id=get_account_key(env=env),
            required=trading_epoch_enforced(),
        )
        if trading_epoch_id is not None:
            conditions.append(
                self._schema.orders.c.trading_epoch_id == trading_epoch_id
            )
        stmt = (
            select(self._schema.orders.c.request_json)
            .where(and_(*conditions))
            .order_by(self._schema.orders.c.created_at.desc())
            .limit(lookback_n)
        )
        rows = self._read_mappings_with_guard(stmt, op_name="orders_latest_buy_entry_exit_plan", fail_open=False)
        for row in rows or []:
            request_json = (row or {}).get("request_json") or {}
            if isinstance(request_json, str):
                try:
                    import json as _json
                    request_json = _json.loads(request_json)
                except Exception:
                    request_json = {}
            request_json = dict(request_json or {})
            if request_json.get("enforce_entry_contract") is True:
                try:
                    _assert_kr_buy_entry_contract(request_json)
                except RuntimeError as exc:
                    logger.error(
                        "[KR_BUY_ENTRY_CONTRACT][RECOVERY_BLOCK] env=%s code=%s reason=%s",
                        env, code, exc,
                    )
                    continue
            plan = request_json.get("entry_exit_plan")
            if isinstance(plan, dict) and plan:
                return {"entry_exit_plan": plan, "entry_meta": request_json.get("entry_meta") or {}}
        return None

class FillsRepo:
    def __init__(self, engine: Engine):
        self.engine = engine
        self._schema = schema_for_engine(engine)
        self._last_read_fail_open_op: str | None = None

    def _window_expr(self, column):
        if self.engine.dialect.name == "postgresql":
            return sa.cast(column, sa.DateTime(timezone=True))
        return column

    def _filled_at_window_conditions(self, *, env: str, start_at: datetime, end_at: datetime) -> list[Any]:
        filled_at_expr = self._window_expr(self._schema.fills.c.filled_at)
        return [
            self._schema.fills.c.env == _norm_env(env),
            filled_at_expr >= bindparam("filled_at_start", start_at, type_=sa.DateTime(timezone=True)),
            filled_at_expr < bindparam("filled_at_end", end_at, type_=sa.DateTime(timezone=True)),
        ]

    def _is_filled_at_schema_mismatch(self, exc: Exception) -> bool:
        message = str(getattr(exc, "orig", exc) or exc).lower()
        return (
            "operator does not exist" in message
            and "text >= timestamp with time zone" in message
        )

    def consume_fail_open_marker(self, op_name: str) -> bool:
        if self._last_read_fail_open_op != op_name:
            return False
        self._last_read_fail_open_op = None
        return True

    def _read_mappings_with_guard(
        self,
        stmt,
        *,
        op_name: str,
        fail_open: bool | None = None,
    ) -> list[dict]:
        if fail_open:
            logger.error("[FILLS][LOOKUP_FAIL_OPEN_REJECTED] op=%s", op_name)
        # A missing fill row is not equivalent to a failed fill read. Never
        # let an outage erase broker execution evidence from the decision path.
        fail_open = False
        self._last_read_fail_open_op = None
        try:
            rows, fail_open_triggered = safe_read_mappings(
                self.engine,
                stmt,
                op_name=op_name,
                fail_open=bool(fail_open),
            )
        except Exception as exc:
            logger.warning(
                "[DB][READ][FAIL] op=%s fail_open=%s err_type=%s err=%s",
                op_name,
                int(bool(fail_open)),
                type(exc).__name__,
                exc,
            )
            if bool(fail_open):
                self._last_read_fail_open_op = op_name
                logger.warning("[DB][READ][FAIL_OPEN] op=%s -> returning fallback=list", op_name)
                return []
            raise
        if fail_open_triggered:
            self._last_read_fail_open_op = op_name
        return rows

    def ensure_run_exists(self, run_id: str) -> None:
        # Check if run exists, if not, insert minimal row
        stmt = sa.select(self._schema.runs.c.run_id).where(self._schema.runs.c.run_id == run_id)
        with self.engine.begin() as conn:
            exists = conn.execute(stmt).first() is not None
            if not exists:
                # Insert minimal row
                values = {
                    "run_id": _coerce_uuid(run_id, uses_native_uuid=self._schema.uses_native_uuid, database_url=str(self.engine.url)),
                    "env": "unknown",
                    "strategy": "unknown",
                    "status": "STARTED",
                }
                conn.execute(sa.insert(self._schema.runs).values(**values))

    def list_today_fills(
        self,
        env: str,
        *,
        side: str | None = None,
        code: str | None = None,
    ) -> list[dict]:
        now = now_kst()
        start = now.replace(hour=0, minute=0, second=0, microsecond=0)
        end = start + timedelta(days=1)
        filled_at_expr = self._window_expr(self._schema.fills.c.filled_at)
        conditions = self._filled_at_window_conditions(env=env, start_at=start, end_at=end)
        trading_epoch_id = active_trading_epoch_id(
            self.engine, env=env, account_id=get_account_key(env=env), required=trading_epoch_enforced()
        )
        if trading_epoch_id:
            conditions.append(self._schema.fills.c.trading_epoch_id == trading_epoch_id)
        if side:
            conditions.append(self._schema.fills.c.side == str(side).upper())
        if code:
            conditions.append(self._schema.fills.c.code == str(code).zfill(6))
        stmt = select(self._schema.fills).where(and_(*conditions)).order_by(filled_at_expr.desc())
        fail_open = False
        try:
            return self._read_mappings_with_guard(
                stmt,
                op_name="fills.list_today_fills",
                fail_open=fail_open,
            )
        except ProgrammingError as exc:
            logger.exception(
                "[DB][READ][FAIL] op=%s fail_open=%s err_type=%s err=%s",
                "fills.list_today_fills",
                int(bool(fail_open)),
                type(exc).__name__,
                exc,
            )
            if self._is_filled_at_schema_mismatch(exc):
                logger.error(
                    "[DB][READ][FATAL_SCHEMA_MISMATCH] op=fills.list_today_fills column=filled_at expected=timestamptz"
                )
                raise RuntimeError(
                    "ENTRY_ABORT_PRECHECK:db_schema_mismatch_fills_filled_at op=fills.list_today_fills [DB][READ][FATAL_SCHEMA_MISMATCH]"
                ) from exc
            raise

    # [2026-04-30] 당일 SELL fills 조회 (same-day sell rebuy block용)
    def list_today_sell_fills(
        self,
        env: str,
        code: str | None = None,
    ) -> list[dict]:
        return self.list_today_fills(env, side="SELL", code=code)

    def has_today_sell_fill_for_code(
        self,
        env: str,
        code: str,
    ) -> tuple[bool, str | None]:
        rows = self.list_today_sell_fills(env, code=code)
        if rows:
            last_at = str(rows[0].get("filled_at") or "")
            return True, last_at
        return False, None

    def list_fills_in_window(
        self,
        env: str,
        *,
        start_at: datetime,
        end_at: datetime,
        side: str | None = None,
        code: str | None = None,
        codes: Iterable[str] | None = None,
    ) -> list[dict]:
        env_n = _norm_env(env)
        code_list = [str(item).zfill(6) for item in (codes or []) if str(item or "").strip()]
        filled_at_expr = self._window_expr(self._schema.fills.c.filled_at)
        conditions = self._filled_at_window_conditions(env=env_n, start_at=start_at, end_at=end_at)
        if side:
            conditions.append(self._schema.fills.c.side == str(side).upper())
        if code:
            conditions.append(self._schema.fills.c.code == str(code).zfill(6))
        elif code_list:
            conditions.append(self._schema.fills.c.code.in_(code_list))
        stmt = select(self._schema.fills).where(and_(*conditions)).order_by(filled_at_expr.desc())
        return self._read_mappings_with_guard(
            stmt,
            op_name="fills.list_fills_in_window",
            fail_open=False,
        )

    def list_latest_buy_fills_by_codes(self, env: str, codes: Iterable[str]) -> dict[str, dict]:
        normalized_codes = [str(code or "").zfill(6) for code in (codes or []) if str(code or "").strip()]
        if not normalized_codes:
            return {}
        conditions = [
            self._schema.fills.c.env == _norm_env(env),
            self._schema.fills.c.side == "BUY",
            self._schema.fills.c.code.in_(normalized_codes),
        ]
        trading_epoch_id = active_trading_epoch_id(
            self.engine, env=env, account_id=get_account_key(env=env),
            required=trading_epoch_enforced(),
        )
        if trading_epoch_id:
            conditions.append(self._schema.fills.c.trading_epoch_id == trading_epoch_id)
        stmt = (
            select(self._schema.fills)
            .where(and_(*conditions))
            .order_by(self._window_expr(self._schema.fills.c.filled_at).desc())
        )
        latest: dict[str, dict] = {}
        rows = self._read_mappings_with_guard(
            stmt,
            op_name="fills.list_latest_buy_fills_by_codes",
            fail_open=False,
        )
        for row in rows:
            item = dict(row)
            code = str(item.get("code") or "").zfill(6)
            if code and code not in latest:
                latest[code] = item
        return latest

    def list_latest_buy_fills_by_cycles(
        self,
        env: str,
        cycles: Iterable[dict],
        *,
        strategy: str,
        account_id: str | None = None,
    ) -> dict[str, dict]:
        """Return BUY provenance only when order and position lifecycle match.

        ``fills`` deliberately does not duplicate strategy/account columns, so
        those dimensions are proven through the originating order and active
        epoch.  There is no code-only fallback.
        """
        requested = {
            (str(c.get("code") or "").zfill(6), str(c.get("portfolio_epoch_id") or ""),
             str(c.get("position_cycle_id") or ""), int(c.get("sid") or 1), int(c.get("mode") or 1))
            for c in cycles or []
        }
        requested = {item for item in requested if item[0] and item[1] and item[2]}
        if not requested:
            return {}
        conditions = []
        for code, epoch, cycle, sid, mode in requested:
            conditions.append(and_(
                self._schema.fills.c.code == code,
                self._schema.fills.c.portfolio_epoch_id == epoch,
                self._schema.fills.c.position_cycle_id == cycle,
                self._schema.orders.c.position_cycle_id == self._schema.fills.c.position_cycle_id,
                self._schema.orders.c.portfolio_epoch_id == self._schema.fills.c.portfolio_epoch_id,
                self._schema.orders.c.strategy == strategy,
                self._schema.orders.c.sid == sid,
                self._schema.orders.c.mode == mode,
            ))
        stmt = (
            select(self._schema.fills)
            .join(self._schema.orders, self._schema.orders.c.order_id == self._schema.fills.c.order_id)
            .join(self._schema.portfolio_epochs,
                  self._schema.portfolio_epochs.c.portfolio_epoch_id == self._schema.fills.c.portfolio_epoch_id)
            .where(and_(
                self._schema.fills.c.env == _norm_env(env),
                self._schema.fills.c.side == "BUY",
                self._schema.orders.c.env == _norm_env(env),
                self._schema.portfolio_epochs.c.env == _norm_env(env),
                self._schema.portfolio_epochs.c.status == "ACTIVE",
                self._schema.portfolio_epochs.c.account_id == (account_id or get_account_key(env=env)),
                sa.or_(*conditions),
            ))
            .order_by(self._window_expr(self._schema.fills.c.filled_at).desc())
        )
        latest: dict[str, dict] = {}
        for row in self._read_mappings_with_guard(stmt, op_name="fills.list_latest_buy_fills_by_cycles",
                                                   fail_open=False):
            item = dict(row)
            code = str(item.get("code") or "").zfill(6)
            if code not in latest:
                latest[code] = item
        return latest

    def upsert_fill(
        self,
        *,
        env: str,
        run_id: str | None,
        order_id: str | None,
        kis_odno: str | None,
        trade_id: str | None,
        code: str,
        market: str | None,
        side: str,
        qty: int,
        price: float,
        fee: float,
        tax: float,
        filled_at: datetime,
        raw_json: dict | None,
        fill_meta_json: dict | None = None,
        position_cycle_id: str | None = None,
        portfolio_epoch_id: str | None = None,
        trading_epoch_id: str | None = None,
        _conn: Any = None,
    ) -> str:
        db_url = str(self.engine.url)
        broker_fill_id = trade_id or None
        safe_raw_json = json_sanitize(raw_json or {})
        if run_id:
            self.ensure_run_exists(run_id)
        from contextlib import nullcontext
        if order_id is not None:
            with (nullcontext(_conn) if _conn is not None else self.engine.begin()) as conn:
                provenance = conn.execute(select(
                    self._schema.orders.c.position_cycle_id,
                    self._schema.orders.c.portfolio_epoch_id,
                    self._schema.orders.c.trading_epoch_id,
                    self._schema.orders.c.env,
                    self._schema.orders.c.code,
                    self._schema.orders.c.side,
                    self._schema.orders.c.market,
                    self._schema.orders.c.kis_odno,
                ).where(
                    self._schema.orders.c.order_id
                    == uuid_value_for_url(db_url, order_id)
                )).mappings().first()
            if provenance:
                for field_name, supplied, persisted in (
                    ("position_cycle_id", position_cycle_id, provenance.get("position_cycle_id")),
                    ("portfolio_epoch_id", portfolio_epoch_id, provenance.get("portfolio_epoch_id")),
                    ("trading_epoch_id", trading_epoch_id, provenance.get("trading_epoch_id")),
                ):
                    if supplied is not None and persisted is not None and str(supplied) != str(persisted):
                        raise RuntimeError(f"KR_FILL_ORDER_{field_name.upper()}_MISMATCH")
                position_cycle_id = position_cycle_id or provenance.get("position_cycle_id")
                portfolio_epoch_id = portfolio_epoch_id or provenance.get("portfolio_epoch_id")
                trading_epoch_id = trading_epoch_id or provenance.get("trading_epoch_id")
        # Only a bound, matching native KR fill may inherit listing market.
        # Never infer market from the exchange code KRX or the ticker alone.
        exact_native_market = None
        if (order_id is not None and provenance
                and (fill_meta_json or {}).get("evidence_kind") in {
                    "KIS_ORDER_CUMULATIVE_EXECUTION", "KIS_INDIVIDUAL_EXECUTION"}
                and str(provenance.get("market") or "") in {"KOSPI", "KOSDAQ"}
                and str(provenance.get("env") or "") == str(env)
                and str(provenance.get("code") or "") == str(code)
                and str(provenance.get("side") or "") == str(side)
                and kis_odno and str(provenance.get("kis_odno") or "").isdigit()
                and str(kis_odno).isdigit()
                and int(str(kis_odno)) > 0
                and int(str(kis_odno)) == int(str(provenance["kis_odno"]))
                and all(provenance.get(key) for key in
                        ("position_cycle_id", "portfolio_epoch_id", "trading_epoch_id"))):
            exact_native_market = str(provenance["market"])
            if market not in (None, "", "KRX", exact_native_market):
                raise RuntimeError("KR_FILL_ORDER_MARKET_MISMATCH")
            market = exact_native_market
        active_epoch_id = active_trading_epoch_id(
            _conn if _conn is not None else self.engine,
            env=env, account_id=get_account_key(env=env), required=trading_epoch_enforced()
        )
        if trading_epoch_id is None:
            trading_epoch_id = active_epoch_id
        elif active_epoch_id is not None and str(trading_epoch_id or "") != str(active_epoch_id):
            raise RuntimeError("KR_FILL_TRADING_EPOCH_MISMATCH")
        if active_epoch_id is not None and portfolio_epoch_id is not None:
            with (nullcontext(_conn) if _conn is not None else self.engine.begin()) as conn:
                _assert_portfolio_epoch_binding(
                    conn,
                    self._schema,
                    portfolio_epoch_id=str(portfolio_epoch_id),
                    trading_epoch_id=active_epoch_id,
                )
        payload = {
            "fill_id": _coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=db_url),
            "env": env,
            "position_cycle_id": position_cycle_id,
            "portfolio_epoch_id": portfolio_epoch_id,
            "trading_epoch_id": trading_epoch_id,
            "run_id": uuid_value_for_url(db_url, run_id) if run_id is not None else None,
            "order_id": uuid_value_for_url(db_url, order_id) if order_id is not None else None,
            "kis_odno": kis_odno,
            "trade_id": trade_id,
            "broker_fill_id": broker_fill_id,
            "code": code,
            "market": market,
            "side": side,
            "qty": qty,
            "price": price,
            "fee": fee,
            "tax": tax,
            "filled_at": filled_at,
            "raw_json": safe_raw_json,
            **_entry_meta_columns(fill_meta_json, json_field="fill_meta_json"),
        }
        conflict_cols = ["env", "broker_fill_id"] if broker_fill_id else [
            "env",
            "kis_odno",
            "code",
            "side",
            "qty",
            "price",
            "filled_at",
        ]
        update_cols = {
            "raw_json": safe_raw_json,
            "broker_fill_id": broker_fill_id,
            "position_cycle_id": position_cycle_id,
            "portfolio_epoch_id": portfolio_epoch_id,
            **_entry_meta_columns(fill_meta_json, json_field="fill_meta_json"),
        }
        if exact_native_market:
            # On replay, fill only a missing market. A conflicting persisted
            # market is never overwritten and remains an audit violation.
            update_cols["market"] = sa.case(
                (sa.or_(self._schema.fills.c.market.is_(None),
                        self._schema.fills.c.market == ""), exact_native_market),
                else_=self._schema.fills.c.market,
            )
        # A broker order cumulative snapshot has a stable *evidence* identity,
        # but its qty and notional increase as the order fills. Do not append
        # a second fill for 10->52 or 15->17, and never regress on a stale
        # snapshot arriving after a newer one. Individual fills are immutable.
        order_cumulative = bool(
            (fill_meta_json or {}).get("evidence_kind") == "KIS_ORDER_CUMULATIVE_EXECUTION"
        )
        if order_cumulative:
            if not broker_fill_id or not order_id or qty <= 0 or price <= 0:
                raise RuntimeError("KR_CUMULATIVE_FILL_MISSING_IDENTITY_OR_PRICE")
            update_cols.update({"qty": qty, "price": price})

        def _exact_broker_cumulative_notional(raw: dict | None, expected_qty: int):
            """Use original KIS cumulative notional, never REAL-stored weighted price.

            PostgreSQL fills.price may be REAL. A 12-share KIS order for
            1,083,700 KRW stores 90,308.3359375, whose multiplication differs
            from the exact KIS amount by 0.03125 KRW. The source row's broker
            quantity and notional are the immutable comparison evidence.
            """
            from decimal import Decimal, InvalidOperation

            # Physical Supabase public.fills.raw_json is TEXT, although our
            # SQLAlchemy schema declares JSON. A read may return serialized
            # source JSON; retain exact broker notional for same-qty replay.
            if isinstance(raw, str):
                try:
                    raw = json.loads(raw)
                except (ValueError, TypeError):
                    raw = {}
            raw = raw if isinstance(raw, dict) else {}
            row = raw.get("kis_response") if isinstance(raw.get("kis_response"), dict) else raw
            try:
                broker_qty = int(row.get("tot_ccld_qty"))
                amount = Decimal(str(row.get("tot_ccld_amt")))
            except (TypeError, ValueError, InvalidOperation):
                return None
            return amount if broker_qty == expected_qty and amount.is_finite() and amount > 0 else None

        new_exact_amount = (
            _exact_broker_cumulative_notional(safe_raw_json, int(qty))
            if order_cumulative else None
        )
        if new_exact_amount is not None:
            from decimal import Decimal
            supplied_notional = Decimal(str(qty)) * Decimal(str(price))
            # A caller cannot pair a different average price with the same
            # authoritative KIS amount and silently bypass the old conflict
            # check. The supplied average is calculated from KIS notional;
            # allow only sub-won decimal/float rounding, NOT a 1-KRW change.
            if abs(supplied_notional - new_exact_amount) > Decimal("0.50"):
                raise RuntimeError("KR_CUMULATIVE_FILL_SAME_QTY_NOTIONAL_CONFLICT")
        with (nullcontext(_conn) if _conn is not None else self.engine.begin()) as conn:
            if active_epoch_id is not None:
                collision_conditions = [
                    self._schema.fills.c[col] == payload[col]
                    for col in conflict_cols
                ]
                existing_fill = conn.execute(
                    select(
                        self._schema.fills.c.fill_id,
                        self._schema.fills.c.order_id,
                        self._schema.fills.c.code,
                        self._schema.fills.c.side,
                        self._schema.fills.c.market,
                        self._schema.fills.c.trading_epoch_id,
                        self._schema.fills.c.portfolio_epoch_id,
                        self._schema.fills.c.position_cycle_id,
                        self._schema.fills.c.qty,
                        self._schema.fills.c.price,
                        self._schema.fills.c.raw_json,
                        self._schema.fills.c.broker_fill_id,
                        self._schema.fills.c.entry_reason,
                        self._schema.fills.c.entry_style_selected,
                        self._schema.fills.c.entry_decision_family,
                        self._schema.fills.c.fill_meta_json,
                        self._schema.fills.c.stop_price_at_entry,
                        self._schema.fills.c.pivot_price_at_entry,
                        self._schema.fills.c.entry_rule_version,
                    ).where(and_(*collision_conditions))
                ).mappings().first()
                if existing_fill is not None:
                    if exact_native_market and (
                        str(existing_fill.get("order_id") or "") != str(payload["order_id"])
                        or str(existing_fill.get("code") or "") != str(code)
                        or str(existing_fill.get("side") or "") != str(side)
                        or existing_fill.get("market") not in (None, "", exact_native_market)
                    ):
                        raise RuntimeError("KR_FILL_NATIVE_IDENTITY_COLLISION")
                    if order_cumulative:
                        old_qty = int(existing_fill.get("qty") or 0)
                        old_exact_amount = _exact_broker_cumulative_notional(
                            existing_fill.get("raw_json"), old_qty,
                        )
                        from decimal import Decimal
                        old_amount = (
                            old_exact_amount if old_exact_amount is not None
                            else Decimal(str(old_qty * float(existing_fill.get("price") or 0.0)))
                        )
                        new_amount = (
                            new_exact_amount if new_exact_amount is not None
                            else Decimal(str(int(qty) * float(price)))
                        )
                        if qty == old_qty and abs(new_amount - old_amount) > Decimal("0.01"):
                            raise RuntimeError("KR_CUMULATIVE_FILL_SAME_QTY_NOTIONAL_CONFLICT")
                        if qty > old_qty and new_amount + Decimal("0.01") < old_amount:
                            raise RuntimeError("KR_CUMULATIVE_FILL_NOTIONAL_REGRESSION")
                    if (
                        str(existing_fill.get("trading_epoch_id") or "")
                        != str(active_epoch_id)
                    ):
                        raise RuntimeError("KR_FILL_TRADING_EPOCH_COLLISION")
                    if (
                        portfolio_epoch_id is not None
                        and str(existing_fill.get("portfolio_epoch_id") or "")
                        != str(portfolio_epoch_id)
                    ):
                        raise RuntimeError("KR_FILL_PORTFOLIO_EPOCH_COLLISION")
                    if (
                        position_cycle_id is not None
                        and str(existing_fill.get("position_cycle_id") or "")
                        != str(position_cycle_id)
                    ):
                        raise RuntimeError("KR_FILL_POSITION_CYCLE_COLLISION")
                    if order_cumulative:
                        from trader.kr.cumulative_fill_noop import (
                            identical_native_cumulative_fill,
                        )
                        # This eliminates an IDENTICAL persisted FILL update
                        # only. Every broker row still passes reconciler source,
                        # claim, order, settlement and correction checks.
                        # No shortcut on a missing/malformed KIS notional.
                        _update_values = {
                            key: (payload.get("market") if key == "market"
                                  else payload.get(key))
                            for key in update_cols
                        }
                        if identical_native_cumulative_fill(
                            existing=existing_fill,
                            incoming={**payload, **_update_values},
                            update_keys=tuple(_update_values),
                            existing_broker_notional=old_exact_amount,
                            incoming_broker_notional=new_exact_amount,
                        ):
                            logger.info(
                                "[KR_P0][CUMULATIVE_FILL_NOOP] code=%s side=%s "
                                "broker_fill_id=%s source=EXACT_KIS_CUMULATIVE "
                                "corrected=0 claim_skip=0 order_skip=0",
                                code, side, broker_fill_id,
                            )
                            return str(existing_fill["fill_id"])
            # Compare original broker notional inside the atomic SQL UPSERT
            # predicate as well as the Python precheck.  Using REAL
            # price*quantity here makes same-amount KIS replay fail for
            # 053800 (12 x 90308.3359375 != broker 1083700).  It can also
            # reject an increasing cumulative quantity with correctly
            # increasing original notional.  This database fence must survive
            # concurrent writers and must not weaken genuine mismatch checks.
            # In the actual 2026-10-29 Supabase schema this column is
            # physically TEXT (not JSONB). SQLAlchemy JSON indexing alone
            # generates TEXT -> TEXT and aborts all cumulative fill upserts.
            # Cast to JSONB on PostgreSQL before extracting broker notional;
            # SQLite keeps its existing JSON1-based expression unchanged.
            raw_proof_expr = self._schema.fills.c.raw_json
            if conn.dialect.name == "postgresql":
                from sqlalchemy.dialects.postgresql import JSONB
                raw_proof_expr = sa.cast(raw_proof_expr, JSONB)
                # Explicit native path extraction avoids a dialect-version
                # dependent JSONB subscript applied directly to CAST(...).
                # Preserve the original text result, NULL/fallback and
                # surrounding numeric comparison exactly.
                old_notional_text = sa.func.coalesce(
                    sa.cast(sa.func.jsonb_extract_path_text(
                        raw_proof_expr, "kis_response", "tot_ccld_amt",
                    ), sa.String),
                    sa.cast(sa.func.jsonb_extract_path_text(
                        raw_proof_expr, "tot_ccld_amt",
                    ), sa.String),
                )
            else:
                old_notional_text = sa.func.coalesce(
                    raw_proof_expr["kis_response"]["tot_ccld_amt"].as_string(),
                    raw_proof_expr["tot_ccld_amt"].as_string(),
                )
            old_broker_notional = sa.case(
                (
                    old_notional_text.isnot(None),
                    sa.cast(old_notional_text, sa.Numeric(30, 8)),
                ),
                else_=self._schema.fills.c.qty * self._schema.fills.c.price,
            )
            new_broker_notional = (
                new_exact_amount if new_exact_amount is not None else qty * price
            )
            cumulative_notional_nondecreasing = (
                old_broker_notional <= (
                    sa.literal(new_broker_notional) + sa.literal(0.01)
                )
            )
            cumulative_same_notional = (
                sa.func.abs(old_broker_notional - new_broker_notional) <= 0.01
            )
            if conn.dialect.name == "postgresql":
                # Use PostgreSQL-specific upsert with on_conflict_do_update
                stmt = pg_insert(self._schema.fills).values(**payload).on_conflict_do_update(
                    index_elements=conflict_cols,
                    set_=update_cols,
                    **({"where": sa.and_(
                        self._schema.fills.c.qty <= qty,
                        cumulative_notional_nondecreasing,
                        sa.or_(
                            self._schema.fills.c.qty < qty,
                            cumulative_same_notional,
                        ),
                    )} if order_cumulative else {}),
                ).returning(self._schema.fills.c.fill_id)
                res = conn.execute(stmt)
                fill_id = res.scalar()
                if fill_id:
                    return str(fill_id)
            else:
                # Fallback upsert for non-PostgreSQL dialects
                try:
                    stmt = sa.insert(self._schema.fills).values(**payload).returning(self._schema.fills.c.fill_id)
                    res = conn.execute(stmt)
                    fill_id = res.scalar()
                    if fill_id:
                        return str(fill_id)
                except IntegrityError:
                    # Update existing row
                    where_conditions = [self._schema.fills.c[col] == payload[col] for col in conflict_cols]
                    conn.execute(
                        sa.update(self._schema.fills).where(and_(*where_conditions)).where(
                            sa.and_(
                                self._schema.fills.c.qty <= qty,
                                cumulative_notional_nondecreasing,
                                sa.or_(
                                    self._schema.fills.c.qty < qty,
                                    cumulative_same_notional,
                                ),
                            ) if order_cumulative else sa.true()
                        ).values(**update_cols)
                    )
                    existing = conn.execute(
                        select(self._schema.fills.c.fill_id).where(and_(*where_conditions))
                    ).scalar()
                    if existing:
                        return str(existing)
            
            # Fallback query if stmt didn't return anything
            existing = None
            if trade_id:
                existing = conn.execute(
                    select(self._schema.fills.c.fill_id).where(
                        and_(self._schema.fills.c.env == env, self._schema.fills.c.trade_id == trade_id)
                    )
                ).scalar()
            return str(existing or payload["fill_id"])


    def find_latest_buy_entry_exit_plan(self, env: str, code: str, *, lookback: int | None = None) -> dict | None:
        lookback_n = max(1, int(lookback or os.getenv("PB1_ENTRY_EXIT_PLAN_LOOKBACK_N", "20") or 20))
        conditions = [
            self._schema.fills.c.env == env,
            self._schema.fills.c.code == str(code).zfill(6),
            self._schema.fills.c.side == "BUY",
        ]
        trading_epoch_id = active_trading_epoch_id(
            self.engine,
            env=env,
            account_id=get_account_key(env=env),
            required=trading_epoch_enforced(),
        )
        if trading_epoch_id is not None:
            conditions.append(
                self._schema.fills.c.trading_epoch_id == trading_epoch_id
            )
        stmt = (
            select(self._schema.fills.c.raw_json)
            .where(and_(*conditions))
            .order_by(self._schema.fills.c.filled_at.desc(), self._schema.fills.c.created_at.desc())
            .limit(lookback_n)
        )
        rows = self._read_mappings_with_guard(
            stmt, op_name="fills_latest_buy_entry_exit_plan", fail_open=False,
        )
        for row in rows or []:
            raw_json = (row or {}).get("raw_json") or {}
            if isinstance(raw_json, str):
                try:
                    import json as _json
                    raw_json = _json.loads(raw_json)
                except Exception:
                    raw_json = {}
            raw_json = dict(raw_json or {})
            plan = raw_json.get("entry_exit_plan")
            if isinstance(plan, dict) and plan:
                return {"entry_exit_plan": plan, "entry_meta": raw_json.get("entry_meta") or {}}
        return None


    def list_net_positions_from_fills(
        self,
        env: str,
        *,
        strategy: str | None = None,
        codes: list[str] | None = None,
        kr_only: bool = True,
    ) -> list[dict]:
        """Compatibility entry point for the KR fills fallback.

        The historical implementation lives on LedgerEventsRepo. Keep that
        implementation as-is, but expose it on FillsRepo as callers/tests
        have always documented and expected.
        """
        return LedgerEventsRepo(self.engine).list_net_positions_from_fills(
            env,
            strategy=strategy,
            codes=codes,
            kr_only=kr_only,
        )


class LedgerEventsRepo:
    def __init__(self, engine: Engine):
        self.engine = engine
        self._schema = schema_for_engine(engine)

    def _window_expr(self, column):
        if self.engine.dialect.name == "postgresql":
            return sa.cast(column, sa.DateTime(timezone=True))
        return column

    def _payload_as_of_expr(self) -> sa.sql.ClauseElement:
        if self.engine.dialect.name == "postgresql":
            return self._schema.ledger_events.c.payload_json["as_of"].astext
        return func.json_extract(self._schema.ledger_events.c.payload_json, "$.as_of")

    def _payload_text_expr(self, key: str) -> sa.sql.ClauseElement:
        if self.engine.dialect.name == "postgresql":
            return self._schema.ledger_events.c.payload_json[str(key)].astext
        return func.json_extract(self._schema.ledger_events.c.payload_json, f"$.{key}")

    def ensure_run_exists(self, run_id: str) -> None:
        # Check if run exists, if not, insert minimal row
        stmt = sa.select(self._schema.runs.c.run_id).where(self._schema.runs.c.run_id == run_id)
        with self.engine.begin() as conn:
            exists = conn.execute(stmt).first() is not None
            if not exists:
                # Insert minimal row
                values = {
                    "run_id": _coerce_uuid(run_id, uses_native_uuid=self._schema.uses_native_uuid, database_url=str(self.engine.url)),
                    "env": "unknown",
                    "strategy": "unknown",
                    "status": "STARTED",
                }
                conn.execute(sa.insert(self._schema.runs).values(**values))

    def _existing_scoped_run_event_insert(
        self, payload: dict[str, Any], strategy: str,
    ) -> sa.sql.ClauseElement:
        """One statement: retain the full event only under an exact existing run.

        The FK remains authoritative. A missing or mismatched scope returns no
        row and must use the existing parent-creation/check path. Do not infer
        execution authority from a ledger event.
        """
        runs = self._schema.runs
        ledger = self._schema.ledger_events
        parent = sa.exists(sa.select(runs.c.run_id).where(
            runs.c.run_id == payload["run_id"],
            runs.c.env == payload["env"],
            runs.c.strategy == strategy,
        ))
        projection = sa.select(*(
            sa.literal(value, type_=ledger.c[key].type)
            for key, value in payload.items()
        )).where(parent)
        return (sa.insert(ledger).from_select(
            list(payload), projection, include_defaults=False,
        ).returning(ledger.c.ledger_event_id))

    def append_event(
        self,
        *,
        env: str,
        run_id: str | None,
        strategy: str | None = None,
        run_window: str | None = None,
        event_type: str,
        ts: datetime,
        code: str | None = None,
        market: str | None = None,
        sid: int | None = None,
        mode: int | None = None,
        side: str | None = None,
        qty: int | None = None,
        price: float | None = None,
        kis_odno: str | None = None,
        client_order_key: str | None = None,
        ok: bool = True,
        reasons: list[str] | None = None,
        stage: str | None = None,
        payload_json: dict | None = None,
        fail_soft: bool | None = None,
        max_retry: int | None = None,
    ) -> str | None:
        event_type_n = str(event_type or "").upper()
        # fail_soft 기본값: 비핵심 이벤트는 실패해도 tick을 죽이지 않음
        if fail_soft is None:
            fail_soft_env = os.getenv("PB1_LEDGER_FAIL_SOFT", "0")
            fail_soft = fail_soft_env in {"1", "true"} or event_type_n in {
                "ORDER_SKIP",
                "ORDER_BLOCK",
                "DECISION_SKIP",
                "DEBUG",
                "WARN",
                "HEARTBEAT",
            }
        max_retry = 1 if max_retry is None else int(max_retry)

        db_url = str(self.engine.url)
        db_store_required = os.getenv("DB_STORE_REQUIRED", "0") not in {"0", "false", "FALSE"}
        base_backoff = float(os.getenv("DB_WRITE_BACKOFF_SEC", "0.2"))
        safe_payload_json = json_sanitize(payload_json) if payload_json is not None else {}
        safe_reasons = json_sanitize(reasons or [])
        scoped_skip_fastpath = bool(
            self.engine.dialect.name == "postgresql"
            and env == "practice" and strategy == "pb1_pullback_close"
            and event_type_n == "ORDER_SKIP" and side == "BUY" and ok is False
            and run_id and os.getenv("KR_PB1_ORDER_SKIP_LEDGER_FASTPATH", "1") == "1"
        )
        if run_id and not scoped_skip_fastpath:
            self.ensure_run_exists(run_id)
        payload = {
            "ledger_event_id": _coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=db_url),
            "env": env,
            "run_id": uuid_value_for_url(db_url, run_id) if run_id is not None else None,
            "event_type": event_type,
            "ts": ts,
            "code": code,
            "market": market,
            "sid": sid,
            "mode": mode,
            "side": side,
            "qty": qty,
            "price": price,
            "kis_odno": kis_odno,
            "client_order_key": client_order_key,
            "ok": ok,
            "reasons": safe_reasons,
            "stage": stage,
            "payload_json": safe_payload_json,
        }
        stmt = sa.insert(self._schema.ledger_events).values(**payload).returning(self._schema.ledger_events.c.ledger_event_id)
        last_exc: Exception | None = None
        max_attempts = max_retry + 1
        for attempt in range(1, max_attempts + 1):
            started = time.perf_counter()
            try:
                if scoped_skip_fastpath:
                    # A proven parent lets us avoid separate SELECT/commit and
                    # ON CONFLICT DO NOTHING parent INSERT transactions. Each
                    # individual audit event still gets its own original UUID,
                    # payload, FK check and durable INSERT; no event is skipped.
                    with self.engine.begin() as conn:
                        logger.info(
                            "[DB][LEDGER_EVENT][APPEND] attempt=%s env=%s run_id=%s strategy=%s event_type=%s",
                            attempt, env, run_id, strategy, event_type,
                        )
                        event_id = conn.execute(
                            self._existing_scoped_run_event_insert(payload, strategy)
                        ).scalar_one_or_none()
                    if event_id is not None:
                        elapsed = time.perf_counter() - started
                        logger.info(
                            "[DB][LEDGER_EVENT][APPEND][OK] event_type=%s attempt=%s elapsed=%.2f parent_proof=EXACT_SCOPE",
                            event_type_n, attempt, elapsed,
                        )
                        return str(event_id)
                    # No INSERT happened. Preserve the original legacy path,
                    # including missing-parent creation and scoped metadata.
                    logger.info("[DB][LEDGER_EVENT][PARENT_FALLBACK] event_type=%s action=LEGACY_ENSURE_RUN",
                                event_type_n)
                    self.ensure_run_exists(run_id)
                    scoped_skip_fastpath = False
                with self.engine.begin() as conn:
                    logger.info(
                        "[DB][LEDGER_EVENT][APPEND] attempt=%s env=%s run_id=%s strategy=%s event_type=%s",
                        attempt,
                        env,
                        run_id,
                        strategy,
                        event_type,
                    )
                    if run_id is not None and strategy:
                        ensure_run(
                            conn,
                            self._schema,
                            run_id=run_id,
                            env=env,
                            run_window=run_window,
                            strategy=strategy,
                            ts=ts,
                            database_url=db_url,
                        )
                    res = conn.execute(stmt)
                    elapsed = time.perf_counter() - started
                    logger.info(
                        "[DB][LEDGER_EVENT][APPEND][OK] event_type=%s attempt=%s elapsed=%.2f",
                        event_type_n,
                        attempt,
                        elapsed,
                    )
                    return str(res.scalar())
            except (OperationalError, ProgrammingError, DBAPIError, SATimeoutError, StatementError) as exc:
                last_exc = exc
                elapsed = time.perf_counter() - started
                logger.warning(
                    "[DB][LEDGER_EVENT][APPEND][FAIL] event_type=%s attempt=%s fail_soft=%s elapsed=%.2f err_type=%s err=%s",
                    event_type_n,
                    attempt,
                    int(fail_soft),
                    elapsed,
                    type(exc).__name__,
                    exc,
                )
                dispose_engine_safely(self.engine, reason=f"ledger.append_event:{event_type_n}:{type(exc).__name__}")
                if attempt <= max_retry:
                    time.sleep(base_backoff)
                    continue
                if fail_soft:
                    logger.warning(
                        "[DB][LEDGER_EVENT][APPEND][FAIL_SOFT] event_type=%s -> ignored",
                        event_type_n,
                    )
                    return None
                break
            except Exception as exc:
                last_exc = exc
                elapsed = time.perf_counter() - started
                # FK 위반 시 runs 테이블 upsert 재시도
                is_fk_violation = (
                    isinstance(exc, IntegrityError) and
                    "foreign key" in str(exc).lower() and
                    "run_id" in str(exc).lower()
                )
                if is_fk_violation and attempt == 1:
                    logger.warning(
                        "[DB][LEDGER_EVENT][FK-VIOLATION] run_id=%s not in runs table, will ensure_run and retry",
                        run_id,
                    )
                    try:
                        with self.engine.begin() as conn:
                            ensure_run(
                                conn,
                                self._schema,
                                run_id=run_id,
                                env=env,
                                run_window=run_window,
                                strategy=strategy or "unknown",
                                ts=ts,
                                database_url=db_url,
                            )
                        continue  # retry
                    except Exception as ensure_exc:
                        logger.exception("[DB][LEDGER_EVENT][ENSURE_RUN_FAIL] err=%s", ensure_exc)
                if attempt == 1:
                    logger.exception(
                        "[DB][LEDGER_EVENT][FAIL-FIRST] attempt=%s env=%s run_id=%s strategy=%s event_type=%s sql=%s payload=%s elapsed=%.2f",
                        attempt,
                        env,
                        run_id,
                        strategy,
                        event_type,
                        stmt,
                        payload,
                        elapsed,
                    )
                if _is_in_failed_transaction_error(exc):
                    try:
                        dispose_engine_safely(self.engine, reason=f"ledger.append_event:in_failed_tx:{event_type_n}")
                    except Exception as dispose_exc:
                        logger.warning(
                            "[DB][LEDGER_EVENT][DISPOSE-FAIL] err_type=%s err=%s",
                            type(dispose_exc).__name__,
                            dispose_exc,
                        )
                if attempt < max_attempts:
                    time.sleep(base_backoff * (2 ** (attempt - 1)))
        if db_store_required and last_exc is not None and not fail_soft:
            raise last_exc
        if last_exc is not None:
            logger.warning(
                "[DB][LEDGER_EVENT][LAST_ERROR] event_type=%s fail_soft=%s err_type=%s err=%s",
                event_type_n,
                int(fail_soft),
                type(last_exc).__name__,
                last_exc,
            )
        logger.warning(
            "[DB][LEDGER_EVENT][SKIP] env=%s run_id=%s strategy=%s event_type=%s required=%s attempts=%s fail_soft=%s",
            env,
            run_id,
            strategy,
            event_type,
            int(db_store_required),
            max_attempts,
            int(fail_soft),
        )
        return None

    def append_event_from_context(
        self,
        ctx: RunContext,
        event_type: str,
        ts: datetime,
        code: str | None = None,
        market: str | None = None,
        sid: int | None = None,
        mode: int | None = None,
        side: str | None = None,
        qty: int | None = None,
        price: float | None = None,
        kis_odno: str | None = None,
        client_order_key: str | None = None,
        ok: bool = True,
        reasons: list[str] | None = None,
        stage: str | None = None,
        payload_json: dict | None = None,
    ) -> str | None:
        assert_uuid(ctx.run_id)
        db_url = str(self.engine.url)
        db_store_required = os.getenv("DB_STORE_REQUIRED", "0") not in {"0", "false", "FALSE"}
        max_attempts = int(os.getenv("DB_WRITE_MAX_ATTEMPTS", "2"))
        base_backoff = float(os.getenv("DB_WRITE_BACKOFF_SEC", "0.2"))
        safe_payload_json = json_sanitize(payload_json) if payload_json is not None else {}
        safe_reasons = json_sanitize(reasons or [])
        payload = {
            "ledger_event_id": _coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=db_url),
            "env": ctx.env,
            "run_id": uuid_value_for_url(db_url, ctx.run_id),
            "event_type": event_type,
            "ts": ts,
            "code": code,
            "market": market,
            "sid": sid,
            "mode": mode,
            "side": side,
            "qty": qty,
            "price": price,
            "kis_odno": kis_odno,
            "client_order_key": client_order_key,
            "ok": ok,
            "reasons": safe_reasons,
            "stage": stage,
            "payload_json": safe_payload_json,
        }
        stmt = sa.insert(self._schema.ledger_events).values(**payload).returning(self._schema.ledger_events.c.ledger_event_id)
        last_exc: Exception | None = None
        for attempt in range(1, max_attempts + 1):
            try:
                with self.engine.begin() as conn:
                    ensure_run_from_context(conn, self._schema, ctx, db_url)
                    logger.info(
                        "[DB][LEDGER_EVENT][APPEND] attempt=%s env=%s run_id=%s strategy=%s event_type=%s",
                        attempt,
                        ctx.env,
                        ctx.run_id,
                        ctx.strategy,
                        event_type,
                    )
                    res = conn.execute(stmt)
                    return str(res.scalar())
            except Exception as exc:
                last_exc = exc
                if attempt == 1:
                    logger.exception(
                        "[DB][LEDGER_EVENT][FAIL-FIRST] attempt=%s env=%s run_id=%s strategy=%s event_type=%s sql=%s payload=%s",
                        attempt,
                        ctx.env,
                        ctx.run_id,
                        ctx.strategy,
                        event_type,
                        stmt,
                        payload,
                    )
                if _is_in_failed_transaction_error(exc):
                    if attempt > 1:
                        logger.warning(
                            "[DB][LEDGER_EVENT][RETRY-IFT] attempt=%s err_type=%s err=%s",
                            attempt,
                            type(exc).__name__,
                            exc,
                        )
                        logger.info(
                            "[DB][LEDGER_EVENT][RETRY] reason=in_failed_transaction attempt=%s env=%s run_id=%s strategy=%s event_type=%s",
                            attempt,
                            ctx.env,
                            ctx.run_id,
                            ctx.strategy,
                            event_type,
                        )
                    try:
                        self.engine.dispose()
                    except Exception as dispose_exc:
                        logger.warning(
                            "[DB][LEDGER_EVENT][DISPOSE-FAIL] err_type=%s err=%s",
                            type(dispose_exc).__name__,
                            dispose_exc,
                        )
                elif attempt > 1:
                    logger.exception(
                        "[DB][LEDGER_EVENT][FAIL] attempt=%s env=%s run_id=%s strategy=%s event_type=%s err=%s sql=%s payload=%s",
                        attempt,
                        ctx.env,
                        ctx.run_id,
                        ctx.strategy,
                        event_type,
                        exc,
                        stmt,
                        payload,
                    )
                if attempt < max_attempts:
                    time.sleep(base_backoff * (2 ** (attempt - 1)))
        if db_store_required and last_exc is not None:
            raise last_exc
        if last_exc is not None:
            logger.warning(
                "[DB][LEDGER_EVENT][LAST_ERROR] err_type=%s err=%s",
                type(last_exc).__name__,
                last_exc,
            )
        logger.warning(
            "[DB][LEDGER_EVENT][SKIP] env=%s run_id=%s strategy=%s event_type=%s required=%s attempts=%s",
            ctx.env,
            ctx.run_id,
            ctx.strategy,
            event_type,
            int(db_store_required),
            max_attempts,
        )
        return None

    def upsert_prep_event(
        self,
        *,
        env: str,
        strategy: str = "pb1",
        as_of=None,
        trade_date=None,
        event_type: str = "PREP_DONE",
        status: str,
        reason: str,
        final30_count: int,
        quality_ok: bool,
        trade_can_proceed: bool,
        run_id: str | None = None,
        run_window: str | None = "prep",
        workflow_run_id: str | None = None,
        workflow_attempt: str | None = None,
        git_sha: str | None = None,
        producer_branch: str | None = None,
        source: str | None = None,
    ) -> str | None:
        env_n = _norm_env(env)
        strategy_n = _norm_strategy(strategy) or "pb1"
        as_of_str = str(as_of)
        trade_date_str = str(trade_date)
        event_type_n = str(event_type or "PREP_DONE").strip().upper() or "PREP_DONE"
        status_s = str(status or "").strip()
        reason_s = str(reason or "").strip()
        # run_id는 반드시 내부 runs.run_id(UUID)만 허용한다.
        # GitHub GITHUB_RUN_ID 숫자값은 payload_json.workflow_run_id에만 저장.
        resolved_run_id: str | None = None
        raw_run_id = str(run_id).strip() if run_id else None
        if raw_run_id and not raw_run_id.isdigit():
            # UUID 형태면 아래 append_event 내부에서 DB 존재 여부 확인
            resolved_run_id = raw_run_id
        elif raw_run_id and raw_run_id.isdigit():
            logger.info(
                "[DB][LEDGER_EVENT][RUN_ID_RESOLVE] input=%s resolved_run_id=None reason=github_run_id_not_internal_uuid",
                raw_run_id,
            )
            if not workflow_run_id:
                workflow_run_id = raw_run_id
        payload = {
            "env": env_n,
            "strategy": strategy_n,
            "as_of": as_of_str,
            "trade_date": trade_date_str,
            "event_type": event_type_n,
            "status": status_s,
            "reason": reason_s,
            "final30_count": int(final30_count or 0),
            "quality_ok": int(bool(quality_ok)),
            "trade_can_proceed": int(bool(trade_can_proceed)),
            "workflow_run_id": workflow_run_id or None,
            "workflow_attempt": workflow_attempt or None,
            "git_sha": git_sha or None,
            "producer_branch": producer_branch or None,
            "source": source or None,
        }
        stage = "prep_done_check" if reason_s == "ledger_missing_but_final30_canonical_ok" else "prep_duplicate_guard"

        try:
            stmt = (
                sa.select(
                    self._schema.ledger_events.c.ledger_event_id,
                    self._schema.ledger_events.c.payload_json,
                )
                .where(self._schema.ledger_events.c.env == env_n)
                .where(self._schema.ledger_events.c.event_type == event_type_n)
                .where(self._payload_as_of_expr() == as_of_str)
                .order_by(self._schema.ledger_events.c.ts.desc())
                .limit(20)
            )
            with self.engine.connect() as conn:
                rows = conn.execute(stmt).mappings().all()

            for row in rows:
                payload_json = dict(row.get("payload_json") or {})
                if (
                    str(payload_json.get("as_of")) == as_of_str
                    and str(payload_json.get("trade_date")) == trade_date_str
                    and _norm_strategy(payload_json.get("strategy")) == strategy_n
                    and str(payload_json.get("status") or "").strip() == status_s
                    and str(payload_json.get("reason") or "").strip() == reason_s
                ):
                    event_id = str(row.get("ledger_event_id"))
                    logger.info(
                        "[DB][LEDGER][PREP_EVENT][UPSERT_SKIP_EXISTS] env=%s strategy=%s as_of=%s trade_date=%s event=%s status=%s reason=%s event_id=%s",
                        env_n,
                        strategy_n,
                        as_of_str,
                        trade_date_str,
                        event_type_n,
                        status_s,
                        reason_s,
                        event_id,
                    )
                    return event_id
        except Exception as exc:
            logger.warning(
                "[DB][LEDGER][PREP_EVENT][EXISTS_CHECK_FAIL] env=%s strategy=%s as_of=%s trade_date=%s err_type=%s err=%s",
                env_n,
                strategy_n,
                as_of_str,
                trade_date_str,
                type(exc).__name__,
                exc,
            )

        try:
            event_id = self.append_event(
                env=env_n,
                run_id=resolved_run_id,
                strategy=strategy_n,
                run_window=run_window,
                event_type=event_type_n,
                ts=now_kst(),
                ok=bool(quality_ok and trade_can_proceed),
                reasons=[reason_s] if reason_s else None,
                stage=stage,
                payload_json=payload,
            )
            logger.info(
                "[DB][LEDGER_EVENT][APPEND_OK] event_type=%s run_id=%s",
                event_type_n,
                resolved_run_id,
            )
            logger.info(
                "[DB][LEDGER][PREP_EVENT][UPSERT_OK] env=%s strategy=%s as_of=%s trade_date=%s event=%s status=%s reason=%s event_id=%s",
                env_n,
                strategy_n,
                as_of_str,
                trade_date_str,
                event_type_n,
                status_s,
                reason_s,
                event_id,
            )
            return event_id
        except Exception as exc:
            db_store_required = str(os.getenv("DB_STORE_REQUIRED", "0")).lower() not in {"0", "false", "no", "off"}
            logger.exception(
                "[DB][LEDGER][PREP_EVENT][UPSERT_FAIL] env=%s strategy=%s as_of=%s trade_date=%s event=%s status=%s reason=%s required=%s err_type=%s err=%s",
                env_n,
                strategy_n,
                as_of_str,
                trade_date_str,
                event_type_n,
                status_s,
                reason_s,
                int(db_store_required),
                type(exc).__name__,
                exc,
            )
            logger.warning(
                "[DB][LEDGER_EVENT][APPEND_SOFT_FAIL] event_type=%s fallback=job_checkpoint err=%s",
                event_type_n,
                exc,
            )
            try:
                save_job_checkpoint(
                    self.engine,
                    f"{event_type_n}:{env_n}:{as_of_str}",
                    payload,
                )
                logger.info(
                    "[DB][JOB_CHECKPOINT][%s][UPSERT_OK] env=%s strategy=%s as_of=%s",
                    event_type_n,
                    env_n,
                    strategy_n,
                    as_of_str,
                )
            except Exception as cp_exc:
                logger.warning(
                    "[DB][JOB_CHECKPOINT][%s][FAIL] env=%s err=%s",
                    event_type_n,
                    env_n,
                    cp_exc,
                )
            if db_store_required:
                raise
            return None

    def get_prep_done_event(
        self,
        *,
        env: str,
        as_of: str,
        event_type: str = "PREP_DONE",
    ) -> dict | None:
        """Return the most recent PREP_DONE ledger event for env/as_of, or None."""
        env_n = _norm_env(env)
        event_type_n = str(event_type or "PREP_DONE").strip().upper()
        try:
            stmt = (
                sa.select(
                    self._schema.ledger_events.c.ledger_event_id,
                    self._schema.ledger_events.c.payload_json,
                    self._schema.ledger_events.c.ts,
                )
                .where(self._schema.ledger_events.c.env == env_n)
                .where(self._schema.ledger_events.c.event_type == event_type_n)
                .where(self._payload_as_of_expr() == as_of)
                .order_by(self._schema.ledger_events.c.ts.desc())
                .limit(1)
            )
            rows = _safe_repo_read(
                self.engine,
                stmt,
                op_name="ledger.get_prep_done_event",
                fail_open=_resolve_ledger_fail_open(),
            )
            if not rows:
                return None
            row = rows[0]
            payload_json = dict(row.get("payload_json") or {})
            return {
                "ledger_event_id": str(row.get("ledger_event_id")),
                "ts": row.get("ts"),
                "payload_json": payload_json,
            }
        except Exception as exc:
            logger.warning(
                "[DB][LEDGER][GET_PREP_DONE_EVENT][FAIL] env=%s as_of=%s err_type=%s err=%s",
                env_n,
                as_of,
                type(exc).__name__,
                exc,
            )
            return None

    def get_prep_event(
        self,
        *,
        env: str,
        strategy: str,
        as_of: date | str,
        trade_date: date | str,
        event_type: str = "PREP_DONE",
    ) -> dict[str, Any] | None:
        env_n = _norm_env(env)
        strategy_n = _norm_strategy(strategy)
        as_of_str = str(as_of)
        trade_date_str = str(trade_date)
        stmt = (
            sa.select(self._schema.ledger_events)
            .where(self._schema.ledger_events.c.env == env_n)
            .where(self._schema.ledger_events.c.event_type == str(event_type or "PREP_DONE").strip().upper())
            .where(self._payload_as_of_expr() == as_of_str)
            .order_by(self._schema.ledger_events.c.ts.desc())
            .limit(20)
        )
        with self.engine.connect() as conn:
            rows = conn.execute(stmt).mappings().all()
        for row in rows:
            payload_json = dict(row.get("payload_json") or {})
            if (
                _norm_strategy(payload_json.get("strategy")) == strategy_n
                and str(payload_json.get("trade_date")) == trade_date_str
            ):
                return dict(row)
        return None

    def prep_done_status(
        self,
        *,
        env: str,
        as_of: date | str,
        strategies: Iterable[str] | None = None,
        trade_date: date | str | None = None,
    ) -> tuple[bool, int]:
        schema = self._schema
        as_of_date = to_date(as_of)
        as_of_str = as_of_date.isoformat()
        payload_as_of = self._payload_as_of_expr()
        payload_strategy = func.lower(self._payload_text_expr("strategy"))
        payload_trade_date = self._payload_text_expr("trade_date")
        as_of_match = or_(
            func.date(schema.ledger_events.c.ts) == as_of_date,
            payload_as_of == as_of_str,
        )

        stmt = select(func.count()).select_from(schema.ledger_events)
        if strategies:
            strategies_norm = [s.strip().lower() for s in strategies if s and str(s).strip()]
            if strategies_norm:
                stmt = stmt.select_from(
                    schema.ledger_events.outerjoin(schema.runs, schema.runs.c.run_id == schema.ledger_events.c.run_id)
                ).where(
                    or_(
                        func.lower(schema.runs.c.strategy).in_(strategies_norm),
                        payload_strategy.in_(strategies_norm),
                    )
                )

        conditions = [
            schema.ledger_events.c.env == _norm_env(env),
            schema.ledger_events.c.event_type == "PREP_DONE",
            as_of_match,
        ]
        if trade_date is not None:
            trade_date_date = to_date(trade_date)
            conditions.append(
                or_(
                    payload_trade_date == trade_date_date.isoformat(),
                    func.date(schema.ledger_events.c.ts) == trade_date_date,
                )
            )

        stmt = stmt.where(and_(*conditions))
        with self.engine.connect() as conn:
            count = conn.execute(stmt).scalar() or 0
        return int(count) > 0, int(count)

    def has_event_type_on_date(self, *, env: str, event_type: str, as_of: date | str) -> bool:
        schema = self._schema
        as_of_date = to_date(as_of)
        stmt = select(func.count()).select_from(schema.ledger_events).where(
            and_(
                schema.ledger_events.c.env == env,
                schema.ledger_events.c.event_type == event_type,
                func.date(schema.ledger_events.c.ts) == as_of_date,
            )
        )
        with self.engine.connect() as conn:
            count = conn.execute(stmt).scalar() or 0
        return int(count) > 0

    def list_events_in_window(
        self,
        env: str,
        *,
        start_at: datetime,
        end_at: datetime,
        code: str | None = None,
        codes: Iterable[str] | None = None,
        event_types: Iterable[str] | None = None,
        side: str | None = None,
    ) -> list[dict]:
        env_n = _norm_env(env)
        code_list = [str(item).zfill(6) for item in (codes or []) if str(item or "").strip()]
        ts_expr = self._window_expr(self._schema.ledger_events.c.ts)
        conditions = [
            self._schema.ledger_events.c.env == env_n,
            ts_expr >= start_at,
            ts_expr < end_at,
        ]
        if code:
            conditions.append(self._schema.ledger_events.c.code == str(code).zfill(6))
        elif code_list:
            conditions.append(self._schema.ledger_events.c.code.in_(code_list))
        if event_types:
            conditions.append(self._schema.ledger_events.c.event_type.in_([str(item).upper() for item in event_types]))
        if side:
            conditions.append(self._schema.ledger_events.c.side == str(side).upper())
        stmt = (
            select(self._schema.ledger_events)
            .where(and_(*conditions))
            .order_by(ts_expr.desc())
        )
        with self.engine.begin() as conn:
            rows = conn.execute(stmt).mappings().all()
        return [dict(r) for r in rows]

    def list_net_positions_from_fills(
        self,
        env: str,
        *,
        strategy: str | None = None,
        codes: list[str] | None = None,
        kr_only: bool = True,
    ) -> list[dict]:
        """
        한국장 DB fills 기준 순보유 수량 계산.
        BUY 합계 - SELL 합계가 0 이하인 종목은 반환하지 않는다.
        KIS balance unavailable일 때만 fallback 용도로 사용한다.
        """
        env_n = _norm_env(env)
        trading_epoch_id = active_trading_epoch_id(
            self.engine,
            env=env_n,
            account_id=get_account_key(env=env_n),
            required=trading_epoch_enforced(),
        )
        
        # PostgreSQL의 경우 SQL로 처리
        if self.engine.dialect.name == "postgresql":
            conditions = [self._schema.fills.c.env == env_n]
            if trading_epoch_id:
                conditions.append(self._schema.fills.c.trading_epoch_id == trading_epoch_id)
            if strategy:
                conditions.append(self._schema.fills.c.strategy == strategy)
            if codes:
                normalized_codes = [str(code or "").zfill(6) for code in codes if str(code or "").strip()]
                conditions.append(self._schema.fills.c.code.in_(normalized_codes))
            if kr_only:
                # 한국장 6자리 숫자 code만
                conditions.append(sa.text("code ~ '^[0-9]{6}$'"))
            
            # GROUP BY + HAVING
            stmt = (
                sa.select(
                    self._schema.fills.c.code,
                    sa.func.sum(
                        sa.case(
                            (sa.func.upper(self._schema.fills.c.side) == "BUY", self._schema.fills.c.qty),
                            (sa.func.upper(self._schema.fills.c.side) == "SELL", -self._schema.fills.c.qty),
                            else_=0
                        )
                    ).label("net_qty"),
                    sa.func.sum(
                        sa.case(
                            (sa.func.upper(self._schema.fills.c.side) == "BUY", self._schema.fills.c.qty * self._schema.fills.c.price),
                            else_=0
                        )
                    ).label("buy_notional"),
                    sa.func.sum(
                        sa.case(
                            (sa.func.upper(self._schema.fills.c.side) == "BUY", self._schema.fills.c.qty),
                            else_=0
                        )
                    ).label("buy_qty"),
                    sa.func.max(self._window_expr(self._schema.fills.c.filled_at)).label("last_fill_at"),
                )
                .where(and_(*conditions))
                .group_by(self._schema.fills.c.code)
                .having(
                    sa.func.sum(
                        sa.case(
                            (sa.func.upper(self._schema.fills.c.side) == "BUY", self._schema.fills.c.qty),
                            (sa.func.upper(self._schema.fills.c.side) == "SELL", -self._schema.fills.c.qty),
                            else_=0
                        )
                    ) > 0
                )
            )
            
            with self.engine.begin() as conn:
                rows = conn.execute(stmt).mappings().all()
            
            result = []
            for row in rows:
                net_qty = int(row.get("net_qty") or 0)
                buy_qty = int(row.get("buy_qty") or 0)
                buy_notional = float(row.get("buy_notional") or 0.0)
                avg_buy_price = (buy_notional / buy_qty) if buy_qty > 0 else 0.0
                
                result.append({
                    "code": str(row["code"]),
                    "qty": net_qty,
                    "avg_buy_price": avg_buy_price,
                    "last_fill_at": row.get("last_fill_at"),
                    "source": "db_fills_net",
                })
            
            logger.info(
                "[DB][READ][OK] op=fills.list_net_positions_from_fills rows=%s kr_only=%s",
                len(result),
                int(kr_only),
            )
            return result
        
        # SQLite/기타: Python fallback
        stmt = select(self._schema.fills).where(self._schema.fills.c.env == env_n)
        if trading_epoch_id:
            stmt = stmt.where(self._schema.fills.c.trading_epoch_id == trading_epoch_id)
        if strategy:
            stmt = stmt.where(self._schema.fills.c.strategy == strategy)
        if codes:
            normalized_codes = [str(code or "").zfill(6) for code in codes if str(code or "").strip()]
            stmt = stmt.where(self._schema.fills.c.code.in_(normalized_codes))
        
        with self.engine.begin() as conn:
            rows = conn.execute(stmt).mappings().all()
        
        # Python 집계
        positions: dict[str, dict] = {}
        for row in rows:
            code = str(row["code"] or "").zfill(6)
            
            # 한국장 필터
            if kr_only and not (len(code) == 6 and code.isdigit()):
                continue
            
            side = str(row.get("side") or "").upper()
            qty = int(row.get("qty") or 0)
            price = float(row.get("price") or 0.0)
            filled_at = row.get("filled_at")
            
            if code not in positions:
                positions[code] = {
                    "net_qty": 0,
                    "buy_notional": 0.0,
                    "buy_qty": 0,
                    "last_fill_at": filled_at,
                }
            
            state = positions[code]
            
            if side == "BUY":
                state["net_qty"] += qty
                state["buy_notional"] += qty * price
                state["buy_qty"] += qty
            elif side == "SELL":
                state["net_qty"] -= qty
            
            if filled_at and (not state["last_fill_at"] or filled_at > state["last_fill_at"]):
                state["last_fill_at"] = filled_at
        
        # net_qty > 0인 종목만 반환
        result = []
        for code, state in positions.items():
            net_qty = int(state["net_qty"])
            if net_qty <= 0:
                continue
            
            buy_qty = int(state["buy_qty"])
            buy_notional = float(state["buy_notional"])
            avg_buy_price = (buy_notional / buy_qty) if buy_qty > 0 else 0.0
            
            result.append({
                "code": code,
                "qty": net_qty,
                "avg_buy_price": avg_buy_price,
                "last_fill_at": state["last_fill_at"],
                "source": "db_fills_net",
            })
        
        logger.info(
            "[DB][READ][OK] op=fills.list_net_positions_from_fills rows=%s kr_only=%s",
            len(result),
            int(kr_only),
        )
        return result

def _plan_position_values(plan_record: dict | None, *, missing: bool = False) -> dict[str, Any]:
    if missing or not plan_record:
        return {
            "entry_thesis": "POLICY_MISSING",
            "trade_horizon": None,
            "exit_policy_family": "POLICY_MISSING",
            "eod_action": None,
            "force_eod_close": False,
            "entry_exit_plan_json": {},
            "policy_source": "missing",
            "policy_version": None,
        }
    plan = dict(plan_record.get("entry_exit_plan") or plan_record or {})
    meta = dict(plan_record.get("entry_meta") or {}) if isinstance(plan_record, dict) else {}
    risk = plan.get("risk_plan") or {}
    time_plan = plan.get("time_plan") or {}
    return {
        "entry_thesis": plan.get("entry_thesis") or meta.get("entry_thesis"),
        "entry_style_selected": plan.get("entry_style_selected") or meta.get("entry_style_selected"),
        "entry_reason": plan.get("entry_reason") or meta.get("entry_reason"),
        "trade_horizon": plan.get("trade_horizon") or meta.get("trade_horizon"),
        "exit_policy_family": plan.get("exit_policy_family") or meta.get("exit_policy_family"),
        "eod_action": plan.get("eod_action") or meta.get("eod_action"),
        "force_eod_close": parse_plan_bool(plan.get("force_eod_close"), default=parse_plan_bool(meta.get("force_eod_close"), default=False)),
        "max_trading_days": time_plan.get("max_trading_days") or meta.get("max_trading_days"),
        "initial_stop_price": risk.get("initial_stop") or meta.get("initial_stop_price"),
        "initial_risk_r": risk.get("risk_R") or meta.get("initial_risk_r"),
        "entry_exit_plan_json": json_sanitize(plan),
        "policy_source": plan.get("policy_source") or meta.get("policy_source"),
        "policy_version": plan.get("policy_version") or meta.get("policy_version"),
    }

class PositionsRepo:
    def __init__(self, engine: Engine):
        self.engine = engine
        self._schema = schema_for_engine(engine)

    def _get_position_row(self, env: str, strategy: str, sid: int, mode: int, code: str) -> Optional[dict]:
        conditions = [
            self._schema.positions.c.env == env,
            self._schema.positions.c.strategy == strategy,
            self._schema.positions.c.sid == sid,
            self._schema.positions.c.mode == mode,
            self._schema.positions.c.code == code,
            self._schema.positions.c.status == "OPEN",
        ]
        trading_epoch_id = active_trading_epoch_id(
            self.engine, env=env, account_id=get_account_key(env=env), required=trading_epoch_enforced()
        )
        if trading_epoch_id:
            conditions.append(self._schema.positions.c.trading_epoch_id == trading_epoch_id)
        stmt = select(self._schema.positions).where(and_(*conditions))
        rows = _safe_repo_read(
            self.engine,
            stmt,
            op_name="positions._get_position_row",
            fail_open=False,
        )
        return rows[0] if rows else None

    def list_positions(self, env: str, strategy: str) -> list[dict]:
        conditions = [
            self._schema.positions.c.env == env,
            self._schema.positions.c.strategy == strategy,
        ]
        trading_epoch_id = active_trading_epoch_id(
            self.engine, env=env, account_id=get_account_key(env=env), required=trading_epoch_enforced()
        )
        if trading_epoch_id:
            conditions.append(self._schema.positions.c.trading_epoch_id == trading_epoch_id)
        stmt = select(self._schema.positions).where(and_(*conditions))
        return _safe_repo_read(
            self.engine,
            stmt,
            op_name="positions.list_positions",
            fail_open=False,
        )

    def list_active_positions_for_exit(self, env: str, strategy: str) -> list[dict]:
        """EXIT input must never include a CLOSED position from an earlier buy cycle.

        This is deliberately a separate API: audit/reconciliation readers still
        need list_positions() to include closed historical positions.
        """
        conditions = [
            self._schema.positions.c.env == env,
            self._schema.positions.c.strategy == strategy,
            self._schema.positions.c.status == "OPEN",
            self._schema.positions.c.qty > 0,
        ]
        trading_epoch_id = active_trading_epoch_id(
            self.engine, env=env, account_id=get_account_key(env=env),
            required=trading_epoch_enforced(),
        )
        if trading_epoch_id:
            conditions.append(self._schema.positions.c.trading_epoch_id == trading_epoch_id)
        stmt = select(self._schema.positions).where(and_(*conditions))
        return _safe_repo_read(
            self.engine, stmt, op_name="positions.list_active_positions_for_exit",
            fail_open=False,
        )

    def get_position(
        self, *, env: str, strategy: str, sid: int, mode: int, code: str,
        position_cycle_id: str | None = None, portfolio_epoch_id: str | None = None,
    ) -> dict | None:
        conditions = [
            self._schema.positions.c.env == env,
            self._schema.positions.c.strategy == strategy,
            self._schema.positions.c.sid == sid,
            self._schema.positions.c.mode == mode,
            self._schema.positions.c.code == code,
            self._schema.positions.c.status == "OPEN",
        ]
        if position_cycle_id:
            conditions.append(sa.cast(self._schema.positions.c.position_cycle_id, sa.String) == str(position_cycle_id))
        if portfolio_epoch_id:
            conditions.append(sa.cast(self._schema.positions.c.portfolio_epoch_id, sa.String) == str(portfolio_epoch_id))
        trading_epoch_id = active_trading_epoch_id(
            self.engine, env=env, account_id=get_account_key(env=env), required=trading_epoch_enforced()
        )
        if trading_epoch_id:
            conditions.append(self._schema.positions.c.trading_epoch_id == trading_epoch_id)
        stmt = select(self._schema.positions).where(and_(*conditions)).order_by(
            self._schema.positions.c.updated_at.desc()
        )
        rows = _safe_repo_read(
            self.engine,
            stmt,
            op_name="positions.get_position",
            fail_open=False,
        )
        return rows[0] if rows else None

    def get_or_create_imported_cycle_for_kis_holding(
        self, *, env: str, strategy: str, account_id: str, sid: int, mode: int,
        code: str, market: str | None, qty: int, avg_price: float,
    ) -> tuple[dict, bool]:
        """Atomically persist/reuse the one authoritative imported OPEN cycle.

        Legacy/unproven rows are retained as audit history but closed before a
        clean current-epoch cycle is inserted.  No lifecycle metadata is copied.
        """
        from trader.kr.infinite.pb1_write_boundary import reserved_pb1_symbol
        if reserved_pb1_symbol(env=env, strategy=strategy, code=code):
            raise RuntimeError("KR_PB1_KODEX_IMPORT_OWNER_CONFLICT")
        env_n, code_n = _norm_env(env), str(code).zfill(6)
        db_url = str(self.engine.url)
        with self.engine.begin() as conn:
            trading_epoch_id = active_trading_epoch_id(
                conn, env=env_n, account_id=account_id, required=trading_epoch_enforced()
            )
            epoch_id = _ensure_active_epoch(
                conn, self._schema, env=env_n, account_id=account_id,
                sid=sid, mode=mode, strategy=strategy,
            )
            identity = and_(
                self._schema.positions.c.env == env_n,
                self._schema.positions.c.strategy == strategy,
                self._schema.positions.c.sid == sid,
                self._schema.positions.c.mode == mode,
                self._schema.positions.c.code == code_n,
                self._schema.positions.c.portfolio_epoch_id == epoch_id,
                self._schema.positions.c.trading_epoch_id == trading_epoch_id,
                self._schema.positions.c.status == "OPEN",
            )
            rows = list(conn.execute(select(self._schema.positions).where(identity)
                                     .order_by(self._schema.positions.c.updated_at.desc())).mappings())
            for candidate in rows:
                cycle = str(candidate.get("position_cycle_id") or "")
                epoch = str(candidate.get("portfolio_epoch_id") or "")
                origin = str(candidate.get("position_origin") or "").upper()
                meta = candidate.get("position_meta") if isinstance(candidate.get("position_meta"), dict) else {}
                authoritative = bool(cycle and epoch and not cycle.startswith("legacy-cycle-")
                                     and not epoch.startswith("legacy-epoch-")
                                     and (origin != "RECOVERY" or meta.get("provenance_verified")))
                if authoritative:
                    conn.execute(sa.update(self._schema.positions)
                                 .where(self._schema.positions.c.position_id == candidate["position_id"])
                                 .values(qty=int(qty), avg_buy_price=float(avg_price) or None,
                                         total_cost=float(avg_price) * int(qty), last_reconciled_at=func.now(),
                                         updated_at=func.now()))
                    return dict(candidate) | {"qty": int(qty), "avg_buy_price": float(avg_price)}, False

            # A current-epoch broker holding cannot be imported into a fresh,
            # unrelated cycle while an authoritative BUY order owns its
            # provenance.  Import would discard the frozen exit plan/hash and
            # turn a DAY_TRADE position into POLICY_MISSING.  Fail closed:
            # reconciliation must apply the BUY using its original cycle.
            linked_buy = conn.execute(
                sa.select(
                    self._schema.orders.c.order_id,
                    self._schema.orders.c.position_cycle_id,
                ).where(and_(
                    self._schema.orders.c.env == env_n,
                    self._schema.orders.c.strategy == strategy,
                    self._schema.orders.c.sid == sid,
                    self._schema.orders.c.mode == mode,
                    self._schema.orders.c.code == code_n,
                    self._schema.orders.c.side == "BUY",
                    self._schema.orders.c.portfolio_epoch_id == epoch_id,
                    self._schema.orders.c.trading_epoch_id == trading_epoch_id,
                    self._schema.orders.c.position_cycle_id.is_not(None),
                    self._schema.orders.c.kis_odno.is_not(None),
                    self._schema.orders.c.status.in_((
                        "SUBMITTED", "ACKED", "ACCEPTED", "PARTIAL_FILLED",
                        "FILLED", "RECONCILED", "UNRESOLVED_ACK",
                    )),
                    sa.or_(
                        self._schema.orders.c.status.in_((
                            "SUBMITTED", "ACKED", "ACCEPTED", "PARTIAL_FILLED",
                            "UNRESOLVED_ACK",
                        )),
                        self._schema.orders.c.created_at >= now_kst().replace(
                            hour=0, minute=0, second=0, microsecond=0
                        ),
                    ),
                )).order_by(self._schema.orders.c.created_at.desc()).limit(1)
            ).mappings().first()
            if linked_buy is not None:
                logger.error(
                    "[KR_IMPORT][BLOCK_CONTRACT_ORPHAN] code=%s buy_order=%s "
                    "buy_cycle=%s action=DEFER_IMPORT_RECONCILE_EXACT_BUY",
                    code_n, linked_buy["order_id"], linked_buy["position_cycle_id"],
                )
                raise RuntimeError("KR_IMPORT_BLOCKED_LINKED_BUY_CONTRACT")

            # Close every stale OPEN identity, including legacy epochs, without deleting history.
            stale_conditions = [
                self._schema.positions.c.env == env_n,
                self._schema.positions.c.strategy == strategy,
                self._schema.positions.c.sid == sid,
                self._schema.positions.c.mode == mode,
                self._schema.positions.c.code == code_n,
                self._schema.positions.c.status == "OPEN",
            ]
            if trading_epoch_id is not None:
                stale_conditions.append(
                    self._schema.positions.c.trading_epoch_id == trading_epoch_id
                )
            stale_identity = and_(*stale_conditions)
            conn.execute(sa.update(self._schema.positions).where(stale_identity).values(
                status="CLOSED", closed_reason="SUPERSEDED_BY_IMPORTED_CURRENT_CYCLE",
                closed_ts=func.now(), updated_at=func.now(),
            ))
            cycle_id = _coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=db_url)
            position_id = _coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=db_url)
            clean_meta = {
                "holding_age_unknown": True, "holding_bars": 0,
                "trading_days_held": 0, "calendar_days_held": 0,
                "tp1_done": False, "tp2_done": False, "trail_eligible": False,
                "provenance_verified": True, "import_source": "KIS_HOLDING",
            }
            values = dict(
                position_id=position_id, position_cycle_id=cycle_id,
                portfolio_epoch_id=epoch_id, trading_epoch_id=trading_epoch_id,
                opened_at=func.now(), position_origin="IMPORTED",
                env=env_n, strategy=strategy, sid=sid, mode=mode, code=code_n, market=market,
                qty=int(qty), avg_buy_price=float(avg_price) or None,
                total_cost=float(avg_price) * int(qty), realized_pnl=0.0,
                entry_ts=None, max_price=float(avg_price) or None,
                tp1_done=False, tp2_done=False, partial_exit_level=0,
                pyramid_level=0, last_trail_stop=None, status="OPEN",
                position_meta=clean_meta, last_reconciled_at=func.now(),
                **_plan_position_values(None, missing=True),
            )
            conn.execute(sa.insert(self._schema.positions).values(**values))
            row = conn.execute(select(self._schema.positions).where(
                self._schema.positions.c.position_id == position_id)).mappings().one()
            return dict(row), True

    def list_positions_by_codes(self, *, env: str, strategy: str, codes: list[str]) -> list[dict]:
        if not codes:
            return []
        conditions = [
            self._schema.positions.c.env == env,
            self._schema.positions.c.strategy == strategy,
            self._schema.positions.c.code.in_(codes),
            self._schema.positions.c.status == "OPEN",
        ]
        trading_epoch_id = active_trading_epoch_id(
            self.engine, env=env, account_id=get_account_key(env=env), required=trading_epoch_enforced()
        )
        if trading_epoch_id:
            conditions.append(self._schema.positions.c.trading_epoch_id == trading_epoch_id)
        stmt = select(self._schema.positions).where(and_(*conditions))
        return _safe_repo_read(
            self.engine,
            stmt,
            op_name="positions.list_positions_by_codes",
            fail_open=False,
        )

    def close_positions(self, *, env: str, strategy: str, codes: list[str]) -> int:
        if not codes:
            return 0
        from trader.kr.infinite.pb1_write_boundary import reserved_pb1_symbol
        permitted = [code for code in codes if not reserved_pb1_symbol(env=env, strategy=strategy, code=code)]
        if len(permitted) != len(codes):
            logger.warning("[KR_OWNER][PB1_AUTO_CLOSE_WRITE_BLOCK] code=122630 action=NO_PB1_ECONOMIC_WRITE")
        codes = permitted
        if not codes:
            return 0
        with self.engine.begin() as conn:
            trading_epoch_id = active_trading_epoch_id(
                conn,
                env=env,
                account_id=get_account_key(env=env),
                required=trading_epoch_enforced(),
            )
            conditions = [
                self._schema.positions.c.env == env,
                self._schema.positions.c.strategy == strategy,
                self._schema.positions.c.code.in_(codes),
                self._schema.positions.c.qty > 0,
            ]
            if trading_epoch_id is not None:
                conditions.append(
                    self._schema.positions.c.trading_epoch_id == trading_epoch_id
                )
            stmt = (
                sa.update(self._schema.positions)
                .where(and_(*conditions))
                .values(
                    qty=0,
                    avg_buy_price=None,
                    total_cost=0.0,
                    status="CLOSED",
                    closed_ts=func.now(),
                    closed_reason="RECONCILED_ZERO",
                    updated_at=func.now(),
                )
            )
            result = conn.execute(stmt)
            return int(result.rowcount or 0)

    def update_position_fields(
        self,
        *,
        env: str,
        strategy: str,
        sid: int,
        mode: int,
        code: str,
        fields: dict,
        position_cycle_id: str | None = None,
        portfolio_epoch_id: str | None = None,
        _conn: Any = None,
    ) -> None:
        if not fields:
            return
        from trader.kr.infinite.pb1_write_boundary import reserved_pb1_symbol
        if reserved_pb1_symbol(env=env, strategy=strategy, code=code):
            logger.warning("[KR_OWNER][PB1_POSITION_ECONOMIC_WRITE_BLOCK] code=122630 action=NO_PB1_ECONOMIC_WRITE")
            return
        values = dict(fields)
        fail_soft = set(values).isdisjoint({"qty", "avg_buy_price", "total_cost", "realized_pnl"})
        try:
            if _conn is None:
                with self.engine.begin() as conn:
                    return self.update_position_fields(
                        env=env, strategy=strategy, sid=sid, mode=mode, code=code,
                        fields=fields, position_cycle_id=position_cycle_id,
                        portfolio_epoch_id=portfolio_epoch_id, _conn=conn,
                    )
            conn = _conn
            trading_epoch_id = active_trading_epoch_id(
                conn,
                env=env,
                account_id=get_account_key(env=env),
                required=trading_epoch_enforced(),
            )
            conditions = [
                self._schema.positions.c.env == env,
                self._schema.positions.c.strategy == strategy,
                self._schema.positions.c.sid == sid,
                self._schema.positions.c.mode == mode,
                self._schema.positions.c.code == code,
                self._schema.positions.c.status == "OPEN",
            ]
            if trading_epoch_id is not None:
                conditions.append(
                    self._schema.positions.c.trading_epoch_id == trading_epoch_id
                )
            if position_cycle_id:
                conditions.append(sa.cast(self._schema.positions.c.position_cycle_id, sa.String) == str(position_cycle_id))
            if portfolio_epoch_id:
                conditions.append(sa.cast(self._schema.positions.c.portfolio_epoch_id, sa.String) == str(portfolio_epoch_id))
            existing = conn.execute(
                select(self._schema.positions).where(and_(*conditions))
            ).mappings().first()
            existing_row = dict(existing) if existing else {}
            # 2026-11-12: stop accidental frozen source-plan/hash rewrites at the
            # repository boundary. The PostgreSQL trigger is the final guard
            # against direct SQL and racing writers. Mutable execution metadata
            # (trail, partial TP, applied fill watermark) is deliberately exempt.
            if existing_row and existing_row.get("strategy") == "pb1_pullback_close":
                frozen_entry = existing_row.get("entry_meta_json") or {}
                frozen_plan = existing_row.get("entry_exit_plan_json") or {}
                if isinstance(frozen_entry, dict) and len(str(
                    frozen_entry.get("entry_contract_sha256") or ""
                )) == 64:
                    if ("entry_exit_plan_json" in values
                            and values["entry_exit_plan_json"] != frozen_plan):
                        raise RuntimeError(
                            "KR_ORIGINAL_CONTRACT_IMMUTABLE:entry_exit_plan_json"
                        )
                    incoming = values.get("entry_meta_json")
                    if isinstance(incoming, dict):
                        frozen_keys = (
                            "entry_contract_sha256", "entry_contract_version",
                            "entry_exit_plan_sha256", "source_buy_order_id",
                            "source_buy_client_order_key",
                            "entry_reason", "entry_style_selected",
                            "entry_decision_family", "entry_rule_version",
                            "entry_thesis", "trade_horizon", "exit_policy_family",
                            "eod_action", "force_eod_close", "initial_stop_price",
                            "initial_risk_r", "policy_source", "policy_version",
                        )
                        for key in frozen_keys:
                            if key in incoming and incoming[key] != frozen_entry.get(key):
                                raise RuntimeError(
                                    f"KR_ORIGINAL_CONTRACT_IMMUTABLE:entry_meta_json.{key}"
                                )
            # Frozen BUY plan owns the exit family. Diagnostics, stale copies
            # and reconciliation must not overwrite the protected policy field.
            # Import/legacy rows without a source-contract hash are unaffected.
            if "exit_policy_family" in values and existing_row:
                frozen_plan = existing_row.get("entry_exit_plan_json") or {}
                frozen_meta = existing_row.get("entry_meta_json") or {}
                if isinstance(frozen_plan, dict) and isinstance(frozen_meta, dict):
                    plan_family = str(frozen_plan.get("exit_policy_family") or "")
                    source_hash = str(frozen_meta.get("entry_contract_sha256") or "")
                    requested_family = str(values.get("exit_policy_family") or "")
                    if (len(source_hash) == 64 and plan_family
                            and plan_family != "POLICY_MISSING"
                            and requested_family != plan_family):
                        logger.error(
                            "[KR_FROZEN_POLICY][UPDATE_BLOCK] code=%s cycle=%s "
                            "requested=%s frozen=%s action=KEEP_FROZEN",
                            code, existing_row.get("position_cycle_id"),
                            requested_family, plan_family,
                        )
                        values.pop("exit_policy_family")
            if "entry_meta_json" in values:
                values["entry_meta_json"] = _merge_json_dict(existing_row.get("entry_meta_json"), values.get("entry_meta_json"))
            if "last_exit_eval_json" in values:
                values["last_exit_eval_json"] = _merge_json_dict(existing_row.get("last_exit_eval_json"), values.get("last_exit_eval_json"))
            if "position_meta" in values:
                values["position_meta"] = _merge_json_dict(existing_row.get("position_meta"), values.get("position_meta"))
            stmt = (
                sa.update(self._schema.positions)
                .where(and_(*conditions))
                .values(**values, updated_at=func.now())
            )
            conn.execute(stmt)
        except Exception as exc:
            if _conn is not None or str(exc).startswith("KR_ORIGINAL_CONTRACT_IMMUTABLE:"):
                raise
            if fail_soft:
                logger.warning(
                    "[POSITIONS][UPDATE][FAIL_SOFT] env=%s strategy=%s code=%s fields=%s err=%s",
                    env,
                    strategy,
                    code,
                    sorted(values.keys()),
                    exc,
                )
                return
            raise

    def mark_profit_capture_fill(
        self,
        *,
        env: str,
        strategy: str,
        sid: int,
        mode: int,
        code: str,
        position_cycle_id: str,
        stage: str,
        client_order_key: str,
        filled_qty: int,
    ) -> bool:
        """Complete one KR TP stage only from a confirmed full SELL fill."""
        stage_name = str(stage or "").lower()
        if stage_name not in {"tp1", "tp2", "tp3"} or int(filled_qty or 0) <= 0:
            return False
        conditions = [
            self._schema.positions.c.env == env,
            self._schema.positions.c.strategy == strategy,
            self._schema.positions.c.sid == sid,
            self._schema.positions.c.mode == mode,
            self._schema.positions.c.code == str(code).zfill(6),
            self._schema.positions.c.status == "OPEN",
        ]
        if position_cycle_id:
            conditions.append(sa.cast(self._schema.positions.c.position_cycle_id, sa.String) == str(position_cycle_id))
        with self.engine.begin() as conn:
            trading_epoch_id = active_trading_epoch_id(
                conn,
                env=env,
                account_id=get_account_key(env=env),
                required=trading_epoch_enforced(),
            )
            if trading_epoch_id is not None:
                conditions.append(
                    self._schema.positions.c.trading_epoch_id == trading_epoch_id
                )
            row = conn.execute(select(self._schema.positions).where(and_(*conditions))).mappings().first()
            if not row:
                logger.error(
                    "[KR_PROFIT_CAPTURE][FILL_SYNC_BLOCK] code=%s stage=%s cycle=%s reason=open_cycle_not_found",
                    code, stage_name, position_cycle_id,
                )
                return False
            meta = _merge_json_dict(row.get("position_meta"), {
                f"kr_{stage_name}_pending": False,
                f"kr_{stage_name}_done": True,
                f"kr_{stage_name}_order_key": client_order_key,
                f"kr_{stage_name}_filled_qty": int(filled_qty),
                "kr_profit_capture_last_filled_stage": stage_name,
            })
            values: dict[str, Any] = {"position_meta": meta, "updated_at": func.now()}
            if stage_name in {"tp1", "tp2"}:
                values[f"{stage_name}_done"] = True
            result = conn.execute(
                sa.update(self._schema.positions).where(and_(*conditions)).values(**values)
            )
        logger.info(
            "[KR_PROFIT_CAPTURE][FILL_SYNC] code=%s stage=%s cycle=%s filled_qty=%s updated=%s",
            code, stage_name, position_cycle_id, filled_qty, int(result.rowcount or 0),
        )
        return bool(result.rowcount)

    def mark_pyramid_add_fill(
        self,
        *,
        env: str,
        strategy: str,
        sid: int,
        mode: int,
        code: str,
        position_cycle_id: str,
        portfolio_epoch_id: str | None,
        target_level: int,
        client_order_key: str,
        filled_qty: int,
        requested_qty: int,
        fill_price: float,
        filled_at: datetime,
        pre_order_avg_buy_price: float | None = None,
        pre_order_stop_price: float | None = None,
        _conn: Any = None,
    ) -> bool:
        """Advance one pyramid stage only after the ADD order is fully filled.

        Partial fills change physical position quantity through apply_fill(), but
        never advance pyramid_level/last_add_price/stop_price.
        """
        target_level = int(target_level or 0)
        filled_qty = int(filled_qty or 0)
        requested_qty = int(requested_qty or 0)
        if target_level <= 0 or requested_qty <= 0 or filled_qty < requested_qty:
            return False

        conditions = [
            self._schema.positions.c.env == env,
            self._schema.positions.c.strategy == strategy,
            self._schema.positions.c.sid == sid,
            self._schema.positions.c.mode == mode,
            self._schema.positions.c.code == str(code).zfill(6),
            self._schema.positions.c.status == "OPEN",
        ]
        if position_cycle_id:
            conditions.append(
                sa.cast(self._schema.positions.c.position_cycle_id, sa.String) == str(position_cycle_id)
            )
        if portfolio_epoch_id:
            conditions.append(
                sa.cast(self._schema.positions.c.portfolio_epoch_id, sa.String) == str(portfolio_epoch_id)
            )

        if _conn is None:
            with self.engine.begin() as conn:
                return self.mark_pyramid_add_fill(
                    env=env, strategy=strategy, sid=sid, mode=mode, code=code,
                    position_cycle_id=position_cycle_id, portfolio_epoch_id=portfolio_epoch_id,
                    target_level=target_level, client_order_key=client_order_key,
                    filled_qty=filled_qty, requested_qty=requested_qty, fill_price=fill_price,
                    filled_at=filled_at, pre_order_avg_buy_price=pre_order_avg_buy_price,
                    pre_order_stop_price=pre_order_stop_price, _conn=conn,
                )
        conn = _conn
        trading_epoch_id = active_trading_epoch_id(
            conn,
            env=env,
            account_id=get_account_key(env=env),
            required=trading_epoch_enforced(),
        )
        if trading_epoch_id is not None:
            conditions.append(self._schema.positions.c.trading_epoch_id == trading_epoch_id)
        row = conn.execute(
            select(self._schema.positions).where(and_(*conditions))
        ).mappings().first()
        if not row:
            logger.error(
                "[KR_PYRAMID][FILL_SYNC_BLOCK] code=%s level=%s cycle=%s reason=open_cycle_not_found",
                code, target_level, position_cycle_id,
            )
            return False

        current_level = int(row.get("pyramid_level") or 0)
        current_meta = _merge_json_dict(row.get("position_meta"), {})
        if (
            current_level >= target_level
            and str(current_meta.get("pyramid_last_filled_order_key") or "") == str(client_order_key or "")
        ):
            return True

        base_avg = float(pre_order_avg_buy_price or 0.0)
        if base_avg <= 0:
            base_avg = float(row.get("avg_buy_price") or fill_price or 0.0)
        existing_stop = float(
            row.get("stop_price")
            or pre_order_stop_price
            or row.get("initial_stop")
            or 0.0
        )
        next_stop = existing_stop
        if base_avg > 0:
            next_stop = max(existing_stop, base_avg * 0.995)

        next_meta = _merge_json_dict(current_meta, {
            "pyramid_last_filled_order_key": client_order_key,
            "pyramid_last_filled_qty": filled_qty,
            "pyramid_last_filled_level": target_level,
            "pyramid_last_fill_price": float(fill_price or 0.0),
        })
        values = {
            "pyramid_level": max(current_level, target_level),
            "last_add_price": float(fill_price or 0.0) or row.get("last_add_price"),
            "last_stop_update_ts": filled_at.isoformat(),
            "position_meta": next_meta,
        }
        if next_stop > 0:
            values["stop_price"] = next_stop
        result = conn.execute(
            sa.update(self._schema.positions)
            .where(and_(*conditions))
            .values(**values, updated_at=func.now())
        )

        logger.info(
            "[KR_POSITION][PYRAMID_FULL_FILL_CONFIRMED] code=%s level=%s filled_qty=%s "
            "requested_qty=%s fill_price=%s order_key=%s updated=%s",
            code, target_level, filled_qty, requested_qty, fill_price,
            client_order_key, int(result.rowcount or 0),
        )
        return bool(result.rowcount)

    def reconcile_sell_execution(
        self,
        *,
        env: str,
        strategy: str,
        sid: int,
        mode: int,
        code: str,
        market: str | None,
        confirmed_cumulative_qty: int,
        fill_price: float | None,
        filled_at: datetime,
        position_cycle_id: str,
        portfolio_epoch_id: str | None,
        order_id: str,
        pre_order_holding_qty: int | None = None,
        broker_holding_qty: int | None = None,
        native_original_order_price_proof: bool = False,
        _conn: Any = None,
    ) -> dict[str, Any]:
        """Converge SELL quantity independently from execution-price/PnL truth.

        KIS balance can prove that shares left the account while daily-ccld is
        unavailable.  In that case quantity/cost basis must converge now, while
        realized PnL remains unresolved until a broker execution price arrives.
        Per-order cumulative markers make both phases idempotent.
        """
        from trader.kr.infinite.pb1_write_boundary import reserved_pb1_symbol
        if reserved_pb1_symbol(env=env, strategy=strategy, code=code):
            raise RuntimeError("KR_PB1_KODEX_SELL_WRITE_OWNER_CONFLICT")
        confirmed_qty = max(0, int(confirmed_cumulative_qty or 0))
        if confirmed_qty <= 0:
            return {"qty_applied": 0, "pnl_qty_applied": 0}
        order_key = str(order_id or "").strip()
        cycle_id = str(position_cycle_id or "").strip()
        if not order_key or not cycle_id:
            raise RuntimeError("KR_SELL_RECONCILE_PROVENANCE_MISSING")

        if _conn is None:
            with self.engine.begin() as conn:
                return self.reconcile_sell_execution(
                    env=env, strategy=strategy, sid=sid, mode=mode, code=code,
                    market=market, confirmed_cumulative_qty=confirmed_cumulative_qty,
                    fill_price=fill_price, filled_at=filled_at,
                    position_cycle_id=position_cycle_id, portfolio_epoch_id=portfolio_epoch_id,
                    order_id=order_id, pre_order_holding_qty=pre_order_holding_qty,
                    broker_holding_qty=broker_holding_qty,
                    native_original_order_price_proof=native_original_order_price_proof,
                    _conn=conn,
                )
        conn = _conn
        trading_epoch_id = active_trading_epoch_id(
            conn, env=env, account_id=get_account_key(env=env),
            required=trading_epoch_enforced(),
        )
        conditions = [
            self._schema.positions.c.env == env,
            self._schema.positions.c.strategy == strategy,
            self._schema.positions.c.sid == sid,
            self._schema.positions.c.mode == mode,
            self._schema.positions.c.code == code,
            self._schema.positions.c.status.in_(("OPEN", "CLOSED")),
            sa.cast(self._schema.positions.c.position_cycle_id, sa.String) == cycle_id,
        ]
        if portfolio_epoch_id:
            conditions.append(
                sa.cast(self._schema.positions.c.portfolio_epoch_id, sa.String)
                == str(portfolio_epoch_id)
            )
        if trading_epoch_id is not None:
            conditions.append(
                self._schema.positions.c.trading_epoch_id == trading_epoch_id
            )
        row = conn.execute(
            select(self._schema.positions).where(and_(*conditions)).with_for_update()
        ).mappings().one_or_none()
        if row is None:
            raise RuntimeError("KR_SELL_RECONCILE_POSITION_NOT_FOUND")
        row = dict(row)

        current_qty = int(row.get("qty") or 0)
        avg_buy_price = verified_finite_amount(row.get("avg_buy_price") or 0.0, nonnegative=True)
        realized_pnl = verified_finite_amount(row.get("realized_pnl") or 0.0)
        if avg_buy_price is None or realized_pnl is None:
            raise RuntimeError("KR_SELL_RECONCILE_NONFINITE_POSITION_COST_OR_PNL")
        position_meta = _merge_json_dict(row.get("position_meta"), {})
        per_order = position_meta.get("sell_execution_reconcile")
        if not isinstance(per_order, dict):
            per_order = {}
        state = per_order.get(order_key)
        if not isinstance(state, dict):
            state = {}
        if str(row.get("status") or "").upper() == "CLOSED":
            if not state:
                raise RuntimeError("KR_SELL_RECONCILE_CLOSED_UNATTRIBUTED")
            avg_buy_price = verified_finite_amount(state.get("cost_basis_at_sell") or 0.0, nonnegative=True)
            if avg_buy_price is None or avg_buy_price <= 0:
                raise RuntimeError("KR_SELL_RECONCILE_CLOSED_COST_BASIS_MISSING")
        qty_accounted = max(0, int(state.get("qty_accounted") or 0))
        pnl_accounted_qty = max(0, int(state.get("pnl_accounted_qty") or 0))
        if confirmed_qty < qty_accounted or confirmed_qty < pnl_accounted_qty:
            raise RuntimeError("KR_SELL_RECONCILE_CUMULATIVE_REGRESSION")

        qty_applied = 0
        if broker_holding_qty is not None:
            broker_qty = max(0, int(broker_holding_qty))
            if pre_order_holding_qty is not None:
                expected_broker_qty = max(
                    0, int(pre_order_holding_qty) - confirmed_qty
                )
                if broker_qty != expected_broker_qty:
                    raise RuntimeError("KR_SELL_RECONCILE_BALANCE_DELTA_MISMATCH")
            if broker_qty > current_qty:
                raise RuntimeError("KR_SELL_RECONCILE_DB_QTY_BELOW_BROKER")
            if pre_order_holding_qty is not None:
                expected_prior_db_qty = max(
                    0, int(pre_order_holding_qty) - qty_accounted
                )
                if current_qty not in (expected_prior_db_qty, broker_qty):
                    raise RuntimeError("KR_SELL_RECONCILE_DB_BASELINE_DRIFT")
            qty_applied = current_qty - broker_qty
            if qty_applied > confirmed_qty - qty_accounted:
                raise RuntimeError("KR_SELL_RECONCILE_UNATTRIBUTED_QTY_DELTA")
            new_qty = broker_qty
        else:
            incremental_qty = confirmed_qty - qty_accounted
            if pre_order_holding_qty is not None and incremental_qty > 0:
                # Quantity mutation still requires this order's original
                # baseline. Price-only replay (incremental_qty == 0) may
                # occur after later, separately attributed SELL stages have
                # legitimately reduced the same lifecycle's current qty.
                prior_expected_qty = max(
                    0, int(pre_order_holding_qty) - qty_accounted
                )
                confirmed_expected_qty = max(
                    0, int(pre_order_holding_qty) - confirmed_qty
                )
                if current_qty == confirmed_expected_qty:
                    incremental_qty = 0
                elif current_qty != prior_expected_qty:
                    raise RuntimeError("KR_SELL_RECONCILE_BASELINE_DRIFT")
            if incremental_qty > current_qty:
                raise RuntimeError("KR_SELL_RECONCILE_QTY_EXCEEDS_POSITION")
            qty_applied = max(0, incremental_qty)
            new_qty = max(0, current_qty - qty_applied)

        pnl_qty_applied = 0
        next_realized_pnl = realized_pnl
        # A balance/ack proves quantity, never price. Reject NaN/Infinity.
        broker_fill_price = verified_sell_fill_price(fill_price)
        if fill_price is not None and broker_fill_price is None:
            logger.error(
                "[KR_SELL_RECONCILE][PRICE_PROOF_INVALID] code=%s order_id=%s "
                "price_type=%s action=hold_realized_pnl_unresolved",
                code, order_key, type(fill_price).__name__,
            )
        prior_fill_price = verified_finite_amount(state.get("fill_price") or 0.0, nonnegative=True)
        if prior_fill_price is None:
            raise RuntimeError("KR_SELL_RECONCILE_NONFINITE_PRIOR_PRICE")
        previously_accounted_notional = verified_finite_amount(
            state.get("pnl_accounted_notional")
            or prior_fill_price * pnl_accounted_qty, nonnegative=True,
        )
        if previously_accounted_notional is None:
            raise RuntimeError("KR_SELL_RECONCILE_NONFINITE_PRIOR_NOTIONAL")
        if broker_fill_price is not None:
            if avg_buy_price <= 0:
                raise RuntimeError("KR_SELL_RECONCILE_COST_BASIS_MISSING")
            # Treat a single supplied broker price as the cumulative
            # execution average for this order. Never double-book proceeds
            # when a partial fill later becomes fully filled.
            new_proceeds = broker_fill_price * confirmed_qty
            if verified_finite_amount(new_proceeds, nonnegative=True) is None:
                raise RuntimeError("KR_SELL_RECONCILE_NONFINITE_NEW_PROCEEDS")
            if pnl_accounted_qty == confirmed_qty and pnl_accounted_qty > 0:
                if abs(new_proceeds - previously_accounted_notional) > 1e-5:
                    # Old manually entered MTS averages were intentionally
                    # PROVISIONAL, not authoritative original-day KIS fills.
                    # Upgrade only a closed, same-order fully accounted
                    # lifecycle with explicit ORIGINAL KIS order-price proof.
                    # No quantity, other cycle, or regular confirmed price
                    # conflict may pass this gate.
                    provisional = (
                        native_original_order_price_proof
                        and str(row.get("status") or "").upper() == "CLOSED"
                        and str(row.get("closed_reason") or "").upper()
                        == "BROKER_ZERO_ECONOMIC_SETTLEMENT_PENDING"
                        and new_qty == 0
                        and state.get("manual_mts_price_provisional") is True
                        and bool(state.get("manual_mts_source"))
                        and qty_accounted == confirmed_qty
                        and int(state.get("pnl_accounted_qty") or 0) == confirmed_qty
                    )
                    if not provisional:
                        raise RuntimeError("KR_SELL_RECONCILE_CONFIRMED_PRICE_CONFLICT")
                    next_realized_pnl += new_proceeds - previously_accounted_notional
                    state["manual_mts_price_provisional"] = False
                    state["manual_mts_source_superseded_by"] = "KIS_ORIGINAL_ORDER_EXECUTION"
                    state["manual_mts_original_notional"] = previously_accounted_notional
                    previously_accounted_notional = new_proceeds
                    logger.warning(
                        "[KR_SELL_RECONCILE][PROVISIONAL_MTS_UPGRADED] "
                        "code=%s order_id=%s prior_notional=%.5f "
                        "kis_notional=%.5f pnl_delta=%.5f",
                        code, order_key, state["manual_mts_original_notional"],
                        new_proceeds, new_proceeds - state["manual_mts_original_notional"],
                    )
            else:
                pnl_qty_applied = max(0, confirmed_qty - pnl_accounted_qty)
                if new_proceeds + 1e-5 < previously_accounted_notional:
                    raise RuntimeError("KR_SELL_RECONCILE_PROCEEDS_REGRESSION")
                next_realized_pnl += (
                    new_proceeds - previously_accounted_notional
                    - avg_buy_price * float(pnl_qty_applied)
                )
                pnl_accounted_qty = confirmed_qty
                previously_accounted_notional = new_proceeds
        if verified_finite_amount(next_realized_pnl) is None:
            raise RuntimeError("KR_SELL_RECONCILE_NONFINITE_RESULT_PNL")

        state.update({
            "confirmed_cumulative_qty": confirmed_qty,
            "cost_basis_at_sell": avg_buy_price,
            "qty_accounted": confirmed_qty,
            "pnl_accounted_qty": pnl_accounted_qty,
            "broker_holding_qty": (
                None if broker_holding_qty is None else int(broker_holding_qty)
            ),
            "fill_price": broker_fill_price if broker_fill_price is not None else (prior_fill_price or None),
            "pnl_accounted_notional": previously_accounted_notional,
            "realized_pnl_status": (
                "CONFIRMED"
                if pnl_accounted_qty >= confirmed_qty
                else "REALIZED_PNL_UNRESOLVED"
            ),
            # This path accounts gross execution proceeds; without verified
            # broker fees/tax, never label these proceeds as net PnL.
            "realized_pnl_net_status": "FEES_TAX_UNVERIFIED",
            "realized_pnl_value_basis": "GROSS_EX_FEES_TAX",
        })
        per_order = dict(per_order)
        per_order[order_key] = state
        position_realized_status = (
            "REALIZED_PNL_UNRESOLVED"
            if any(
                str(item.get("realized_pnl_status") or "") != "CONFIRMED"
                for item in per_order.values()
                if isinstance(item, dict)
                and int(item.get("qty_accounted") or 0) > 0
            )
            else "CONFIRMED"
        )
        position_meta = _merge_json_dict(
            position_meta,
            {
                "sell_execution_reconcile": per_order,
                "realized_pnl_status": position_realized_status,
                "sell_realized_pnl_value_basis": "GROSS_EX_FEES_TAX",
                "sell_realized_pnl_net_status": "FEES_TAX_UNVERIFIED",
            },
        )
        values: dict[str, Any] = {
            "qty": new_qty,
            "total_cost": (
                float(avg_buy_price) * float(new_qty)
                if avg_buy_price > 0
                else max(0.0, float(row.get("total_cost") or 0.0))
            ),
            "realized_pnl": next_realized_pnl,
            "market": market,
            "last_trade_at": filled_at,
            "position_meta": position_meta,
            "last_reconciled_at": filled_at,
        }
        if new_qty <= 0 and str(row.get("status") or "").upper() != "CLOSED":
            values.update(
                status="CLOSED",
                closed_ts=filled_at,
                closed_reason="FULL_SELL",
                avg_buy_price=None,
            )
        elif str(row.get("status") or "").upper() == "CLOSED":
            if new_qty != 0:
                raise RuntimeError("KR_SELL_RECONCILE_CLOSED_POSITION_REOPEN")
            if (
                native_original_order_price_proof
                and str(row.get("closed_reason") or "").upper()
                == "BROKER_ZERO_ECONOMIC_SETTLEMENT_PENDING"
                and state.get("manual_mts_source_superseded_by")
                == "KIS_ORIGINAL_ORDER_EXECUTION"
            ):
                values["closed_reason"] = "FULL_SELL"
            # Delayed price reconciliation must not rewrite the economic
            # close time or reopen a completed position.
            values.pop("last_trade_at", None)
        # Only an already fully closed, native-priced lifecycle can avoid
        # a redundant projection UPDATE. The exact row was locked above;
        # all quantity, cost, PnL, and correction checks still ran. OPEN
        # positions keep their existing refresh/selection semantics.
        exact_closed_replay = False
        if (env == "practice" and strategy == "pb1_pullback_close"
                and os.getenv("KR_RECONCILE_CLOSED_POSITION_NOOP", "1") == "1"
                and native_original_order_price_proof
                and broker_holding_qty is None and broker_fill_price is not None
                and trading_epoch_id and portfolio_epoch_id and cycle_id
                and str(row.get("status") or "").upper() == "CLOSED"
                and str(row.get("closed_reason") or "").upper() == "FULL_SELL"
                and current_qty == new_qty == 0
                and qty_applied == pnl_qty_applied == 0
                and qty_accounted == pnl_accounted_qty == confirmed_qty
                and position_realized_status == "CONFIRMED"):
            from trader.kr.reconcile_order_noop import _same_timestamp
            exact_closed_replay = all(
                key in row and (
                    _same_timestamp(row[key], value, sqlite=(conn.dialect.name == "sqlite"))
                    if key in {"last_trade_at", "last_reconciled_at", "closed_ts"}
                    else row[key] == value
                )
                for key, value in values.items()
            )
        if exact_closed_replay:
            logger.info(
                "[KR_POSITION][CLOSED_NATIVE_REPLAY_NOOP] code=%s order_id=%s "
                "qty=0 economic_validation=complete claim_skip=0 settlement_skip=0",
                code, order_key,
            )
        else:
            conn.execute(
                sa.update(self._schema.positions)
                .where(self._schema.positions.c.position_id == row["position_id"])
                .values(**values, updated_at=func.now())
            )

        logger.warning(
            "[KR_POSITION][SELL_RECONCILE] code=%s order_id=%s confirmed_qty=%s "
            "qty_applied=%s pnl_qty_applied=%s remaining_qty=%s price_status=%s",
            code,
            order_key,
            confirmed_qty,
            qty_applied,
            pnl_qty_applied,
            new_qty,
            "CONFIRMED" if broker_fill_price is not None else "UNRESOLVED",
        )
        return {
            "qty_applied": qty_applied,
            "pnl_qty_applied": pnl_qty_applied,
            "remaining_qty": new_qty,
            "realized_pnl_status": position_realized_status,
            "order_realized_pnl_status": state["realized_pnl_status"],
        }

    def apply_fill(
        self,
        *,
        env: str,
        strategy: str,
        sid: int,
        mode: int,
        code: str,
        market: str | None,
        side: str,
        qty: int,
        price: float,
        fee: float,
        tax: float,
        filled_at: datetime,
        entry_meta_json: dict | None = None,
        entry_exit_plan: dict | None = None,
        entry_meta: dict | None = None,
        account_id: str | None = None,
        portfolio_epoch_id: str | None = None,
        position_cycle_id: str | None = None,
        order_id: str | None = None,
        buy_application_cumulative_qty: int | None = None,
        buy_application_previous_confirmed_qty: int | None = None,
        buy_cost_delta_override: float | None = None,
        _conn: Any = None,
    ) -> None:
        from trader.kr.infinite.pb1_write_boundary import reserved_pb1_symbol
        if reserved_pb1_symbol(env=env, strategy=strategy, code=code):
            raise RuntimeError("KR_PB1_KODEX_FILL_WRITE_OWNER_CONFLICT")
        if entry_meta and not entry_meta_json:
            entry_meta_json = entry_meta
        entry_exit_plan = json_sanitize(entry_exit_plan or {})
        request_json: dict[str, Any] = {}
        if _conn is None:
            with self.engine.begin() as conn:
                return self.apply_fill(
                    env=env, strategy=strategy, sid=sid, mode=mode, code=code, market=market,
                    side=side, qty=qty, price=price, fee=fee, tax=tax, filled_at=filled_at,
                    entry_meta_json=entry_meta_json, entry_exit_plan=entry_exit_plan,
                    entry_meta=entry_meta, account_id=account_id,
                    portfolio_epoch_id=portfolio_epoch_id, position_cycle_id=position_cycle_id,
                    order_id=order_id, buy_application_cumulative_qty=buy_application_cumulative_qty,
                    buy_application_previous_confirmed_qty=buy_application_previous_confirmed_qty,
                    buy_cost_delta_override=buy_cost_delta_override, _conn=conn,
                )
        conn = _conn
        provenance = None
        if order_id:
            provenance = conn.execute(select(
                self._schema.orders.c.position_cycle_id,
                self._schema.orders.c.portfolio_epoch_id,
                self._schema.orders.c.trading_epoch_id,
                self._schema.orders.c.request_json,
            ).where(self._schema.orders.c.order_id == uuid_value_for_url(str(self.engine.url), order_id))).mappings().first()
            if provenance:
                position_cycle_id = position_cycle_id or provenance.get("position_cycle_id")
                portfolio_epoch_id = portfolio_epoch_id or provenance.get("portfolio_epoch_id")
                request_json = provenance.get("request_json")
                if isinstance(request_json, str):
                    try:
                        request_json = json.loads(request_json)
                    except Exception:
                        request_json = {}
                if (
                    side.upper() == "BUY"
                    and isinstance(request_json, dict)
                    and (request_json.get("enforce_entry_contract") or request_json.get("entry_contract_version"))
                ):
                    _assert_kr_buy_entry_contract(request_json)
                    if not entry_exit_plan:
                        entry_exit_plan = json_sanitize(request_json.get("entry_exit_plan") or {})
                    # A recovered root BUY must retain its own signed profit
                    # policy even when the original runner died before
                    # passing entry_meta to the position-accounting path.
                    # This applies only to the new PB1 practice SWING owner;
                    # no parity is synthesized for legacy/ADD/other sleeves.
                    frozen_profit = request_json.get("kr_us_profit_contract")
                    if (str(env).lower() == "practice" and strategy == "pb1_pullback_close"
                            and frozen_profit is not None
                            and not request_json.get("parent_entry_contract_sha256")):
                        from trader.kr.us_standard_profit_parity import verified_contract
                        original_meta = request_json.get("entry_meta")
                        owner_account = str(account_id or get_account_key(env=env))
                        if (not verified_contract(frozen_profit)
                                or not isinstance(original_meta, dict)
                                or original_meta.get("kr_us_profit_contract") != frozen_profit
                                or frozen_profit.get("code") != str(code).zfill(6)
                                or str(frozen_profit.get("position_cycle_id")) != str(position_cycle_id)
                                or str(frozen_profit.get("trading_epoch_id")) != str(provenance.get("trading_epoch_id"))
                                or frozen_profit.get("account_sha256") != hashlib.sha256(owner_account.encode("utf-8")).hexdigest()):
                            raise RuntimeError("KR_BUY_FILL_ORIGINAL_PROFIT_CONTRACT_UNVERIFIED")
                        # The stored BUY is authoritative, not a newer
                        # caller-supplied plan after a restart.
                        entry_exit_plan = json_sanitize(request_json["entry_exit_plan"])
                        entry_meta_json = _merge_json_dict(entry_meta_json, {
                            "kr_us_profit_contract": frozen_profit,
                        })
                    root_contract_sha = (
                        request_json.get("parent_entry_contract_sha256")
                        or request_json.get("entry_contract_sha256")
                    )
                    entry_meta_json = _merge_json_dict(entry_meta_json, {
                        # Keep the lifecycle/root contract immutable across pyramid adds.
                        "entry_contract_sha256": root_contract_sha,
                        "entry_contract_version": request_json.get("entry_contract_version"),
                        "last_buy_order_contract_sha256": request_json.get("entry_contract_sha256"),
                        "parent_entry_contract_sha256": request_json.get("parent_entry_contract_sha256"),
                        "source_buy_order_id": str(order_id),
                        "source_buy_client_order_key": request_json.get("client_order_key"),
                        # Mutable ADD provenance, distinct from the original
                        # root BUY fields frozen by migration 0063.
                        "last_buy_order_id": str(order_id),
                        "last_buy_client_order_key": request_json.get("client_order_key"),
                    })
                    logger.info(
                        "[KR_POSITION][ENTRY_CONTRACT_BOUND] code=%s order_id=%s cycle=%s contract_sha=%s",
                        code, order_id, position_cycle_id, request_json.get("entry_contract_sha256"),
                    )

        if entry_exit_plan:
            entry_meta_json = _merge_json_dict(entry_meta_json, {
                "entry_exit_plan_sha256": _kr_entry_exit_plan_sha256(entry_exit_plan),
            })
            plan_meta = {
                "entry_thesis": entry_exit_plan.get("entry_thesis"),
                "entry_style_selected": entry_exit_plan.get("entry_style_selected"),
                "entry_reason": entry_exit_plan.get("entry_reason"),
                "trade_horizon": entry_exit_plan.get("trade_horizon"),
                "exit_policy_family": entry_exit_plan.get("exit_policy_family"),
                "eod_action": entry_exit_plan.get("eod_action"),
                "force_eod_close": entry_exit_plan.get("force_eod_close"),
                "initial_stop_price": (entry_exit_plan.get("risk_plan") or {}).get("initial_stop"),
                "initial_risk_r": (entry_exit_plan.get("risk_plan") or {}).get("risk_R"),
                "max_trading_days": (entry_exit_plan.get("time_plan") or {}).get("max_trading_days"),
                "policy_source": entry_exit_plan.get("policy_source"),
                "policy_version": entry_exit_plan.get("policy_version"),
            }
            entry_meta_json = _merge_json_dict(entry_meta_json, {k: v for k, v in plan_meta.items() if v is not None})
        account_id = account_id or get_account_key(env=env)
        trading_epoch_id = active_trading_epoch_id(
            conn, env=env, account_id=account_id, required=trading_epoch_enforced()
        )
        if provenance and trading_epoch_id is not None:
            provenance_epoch = provenance.get("trading_epoch_id")
            if str(provenance_epoch or "") != str(trading_epoch_id):
                raise RuntimeError("KR_FILL_ORDER_TRADING_EPOCH_MISMATCH")
        portfolio_epoch_id = portfolio_epoch_id or _ensure_active_epoch(
            conn, self._schema, env=env, account_id=account_id, sid=sid, mode=mode, strategy=strategy
        )
        _assert_portfolio_epoch_binding(
            conn,
            self._schema,
            portfolio_epoch_id=str(portfolio_epoch_id),
            trading_epoch_id=trading_epoch_id,
        )
        position_conditions = [
            self._schema.positions.c.env == env,
            self._schema.positions.c.strategy == strategy,
            self._schema.positions.c.sid == sid,
            self._schema.positions.c.mode == mode,
            self._schema.positions.c.code == code,
            self._schema.positions.c.portfolio_epoch_id == portfolio_epoch_id,
            self._schema.positions.c.status == "OPEN",
        ]
        if trading_epoch_id is not None:
            position_conditions.append(
                self._schema.positions.c.trading_epoch_id == trading_epoch_id
            )
        stmt = select(self._schema.positions).where(and_(*position_conditions))
        row = conn.execute(stmt).mappings().first()
        if row:
            row = dict(row)
            if trading_epoch_id is not None and str(row.get("trading_epoch_id") or "") != str(trading_epoch_id):
                raise RuntimeError("KR_POSITION_TRADING_EPOCH_MISMATCH")
        qty = int(qty)
        if side.upper() == "BUY" and buy_cost_delta_override is not None:
            cost_delta = float(buy_cost_delta_override) + float(fee) + float(tax)
        else:
            cost_delta = (qty * float(price)) + float(fee) + float(tax)
        if row:
            current_qty = int(row.get("qty") or 0)
            avg_buy_price = float(row.get("avg_buy_price") or 0.0)
            total_cost = float(row.get("total_cost") or 0.0)
            realized_pnl = float(row.get("realized_pnl") or 0.0)
        else:
            current_qty = 0
            avg_buy_price = 0.0
            total_cost = 0.0
            realized_pnl = 0.0

        if side.upper() == "BUY" and row is None and position_cycle_id:
            # Prevent every historical BUY recovery path (not just the
            # reviewed retry adapter) from resurrecting a completed cycle.
            # Preserve the evidence for an explicit audit/reconciliation;
            # never INSERT the same cycle again or silently discard a delta.
            previous_cycle = conn.execute(
                sa.select(
                    self._schema.positions.c.status,
                    self._schema.positions.c.env,
                    self._schema.positions.c.strategy,
                    self._schema.positions.c.code,
                ).where(
                    sa.cast(self._schema.positions.c.position_cycle_id, sa.String)
                    == str(position_cycle_id)
                ).limit(1)
            ).mappings().first()
            if previous_cycle is not None:
                logger.error(
                    "[KR_BUY_CYCLE_REUSE][BLOCK] code=%s cycle=%s old_status=%s "
                    "old_strategy=%s action=RETAIN_BROKER_EVIDENCE_NO_INSERT",
                    code, position_cycle_id, previous_cycle.get("status"),
                    previous_cycle.get("strategy"),
                )
                raise RuntimeError("KR_BUY_REPLAY_CLOSED_OR_FOREIGN_CYCLE")

        if side.upper() != "BUY" and not row:
            logger.error(
                "[RECONCILE][POSITION_STATE_MISMATCH] code=%s kis_qty=unknown cycle_id=none "
                "reason=STALE_OR_UNPROVEN_CYCLE action=EXIT_BLOCKED", code,
            )
            return
        if row and position_cycle_id and str(row.get("position_cycle_id")) != str(position_cycle_id):
            logger.error(
                "[RECONCILE][POSITION_STATE_MISMATCH] code=%s active_cycle=%s fill_cycle=%s "
                "reason=CYCLE_PROVENANCE_MISMATCH action=EXIT_BLOCKED",
                code, row.get("position_cycle_id"), position_cycle_id,
            )
            return

        if side.upper() == "BUY":
            # Holdings fallback and historical BUY retry must agree on one
            # durable application marker, in the *same transaction* as qty.
            # Never infer a missing marker from an already-changed balance.
            if buy_application_cumulative_qty is not None:
                if not order_id or not position_cycle_id:
                    raise RuntimeError("KR_BUY_APPLICATION_PROVENANCE_MISSING")
                target = int(buy_application_cumulative_qty)
                current_meta = _merge_json_dict(row.get("entry_meta_json") if row else None, {})
                watermark_map = _merge_json_dict(
                    current_meta.get("broker_truth_buy_applied_orders"), {}
                )
                previous = _merge_json_dict(watermark_map.get(str(order_id)), {})
                previous_qty = int(previous.get("qty") or 0)
                if target < previous_qty or target - previous_qty != qty:
                    raise RuntimeError("KR_BUY_APPLICATION_CUMULATIVE_CONFLICT")
                # The KIS order proves the pre-submit holding and already
                # acknowledged cumulative shares. A duplicate/stale DB row
                # (Nov 3 Mico: 22 phantom shares before 91 new BUY shares)
                # must never be silently added to the new BUY notional.
                pre_qty = request_json.get("pre_order_holding_qty")
                if pre_qty is None:
                    raise RuntimeError("KR_BUY_APPLICATION_PRE_ORDER_HOLDING_MISSING")
                try:
                    pre_qty = int(pre_qty)
                    prior_confirmed = (
                        int(buy_application_previous_confirmed_qty)
                        if buy_application_previous_confirmed_qty is not None
                        else previous_qty
                    )
                except (TypeError, ValueError) as exc:
                    raise RuntimeError("KR_BUY_APPLICATION_BASELINE_INVALID") from exc
                if pre_qty < 0 or prior_confirmed < 0 or prior_confirmed > target:
                    raise RuntimeError("KR_BUY_APPLICATION_BASELINE_INVALID")
                if previous and buy_application_previous_confirmed_qty is not None and previous_qty != prior_confirmed:
                    raise RuntimeError("KR_BUY_APPLICATION_WATERMARK_CONFLICT")
                if target - prior_confirmed != qty or current_qty != pre_qty + prior_confirmed:
                    logger.error(
                        "[KR_BUY_APPLICATION][BASELINE_DRIFT] code=%s order_id=%s "
                        "db_qty=%s pre_order_qty=%s prior_kis_confirmed=%s "
                        "cumulative=%s delta=%s action=BLOCK_NO_POSITION_MUTATION",
                        code, order_id, current_qty, pre_qty,
                        prior_confirmed, target, qty,
                    )
                    raise RuntimeError("KR_BUY_APPLICATION_BASELINE_DRIFT")
                watermark_map[str(order_id)] = {
                    "qty": target,
                    "notional": (
                        float(previous.get("notional") or 0.0)
                        + (
                            float(buy_cost_delta_override)
                            if buy_cost_delta_override is not None
                            else float(qty) * float(price)
                        )
                    ),
                    "fee": float(previous.get("fee") or 0.0) + float(fee),
                    "tax": float(previous.get("tax") or 0.0) + float(tax),
                }
                entry_meta_json = _merge_json_dict(entry_meta_json, {
                    "broker_truth_buy_applied_orders": watermark_map,
                })
            new_qty = current_qty + qty
            new_total_cost = total_cost + cost_delta
            new_avg = new_total_cost / new_qty if new_qty > 0 else None
            values = {
                "qty": new_qty,
                "avg_buy_price": new_avg,
                "total_cost": new_total_cost,
                "realized_pnl": realized_pnl,
                "market": market,
                "last_trade_at": filled_at,
                "status": "OPEN",
            }
            if entry_meta_json:
                existing_entry_meta = _merge_json_dict(row.get("entry_meta_json") if row else None, {})
                merged_entry_meta = _merge_json_dict(existing_entry_meta, entry_meta_json)
                if row:
                    if str(env).lower() == "practice" and strategy == "pb1_pullback_close":
                        # BUY/ADD accounting never amends the exit contract
                        # already frozen on an open position. An explicit
                        # approved amendment has its own dedicated path.
                        if "kr_us_profit_contract" in existing_entry_meta:
                            merged_entry_meta["kr_us_profit_contract"] = existing_entry_meta["kr_us_profit_contract"]
                        elif isinstance(request_json, dict) and request_json.get("parent_entry_contract_sha256"):
                            merged_entry_meta.pop("kr_us_profit_contract", None)
                    for key in (
                        "entry_contract_sha256",
                        "entry_contract_version",
                        "entry_exit_plan_sha256",
                        "source_buy_order_id",
                        "source_buy_client_order_key",
                        "entry_reason",
                        "entry_style_selected",
                        "entry_decision_family",
                        "entry_rule_version",
                        "entry_thesis",
                        "trade_horizon",
                        "exit_policy_family",
                        "eod_action",
                        "force_eod_close",
                        "max_trading_days",
                        "initial_stop_price",
                        "initial_risk_r",
                        "policy_source",
                        "policy_version",
                        "tp1_done",
                        "tp2_done",
                        "tp3_done",
                        "max_pnl_pct_since_entry",
                        "max_price",
                        "max_close",
                        "last_trail_stop",
                    ):
                        if key in existing_entry_meta:
                            merged_entry_meta[key] = existing_entry_meta[key]
                        else:
                            merged_entry_meta.pop(key, None)
                values.update(
                    {
                        "entry_reason": merged_entry_meta.get("entry_reason") or row.get("entry_reason") if row else merged_entry_meta.get("entry_reason"),
                        "entry_style_selected": merged_entry_meta.get("entry_style_selected") or row.get("entry_style_selected") if row else merged_entry_meta.get("entry_style_selected"),
                        "entry_decision_family": merged_entry_meta.get("entry_decision_family") or row.get("entry_decision_family") if row else merged_entry_meta.get("entry_decision_family"),
                        "entry_rule_version": merged_entry_meta.get("entry_rule_version") or row.get("entry_rule_version") if row else merged_entry_meta.get("entry_rule_version"),
                        "entry_meta_json": merged_entry_meta,
                        "stop_price_at_entry": _safe_float_or_none(merged_entry_meta.get("stop_price_at_entry")) or row.get("stop_price_at_entry") if row else _safe_float_or_none(merged_entry_meta.get("stop_price_at_entry")),
                        "pivot_price_at_entry": _safe_float_or_none(merged_entry_meta.get("pivot_price_at_entry")) or row.get("pivot_price_at_entry") if row else _safe_float_or_none(merged_entry_meta.get("pivot_price_at_entry")),
                        "exit_policy_family": merged_entry_meta.get("exit_policy_family") or row.get("exit_policy_family") if row else merged_entry_meta.get("exit_policy_family"),
                        "entry_thesis": merged_entry_meta.get("entry_thesis") or row.get("entry_thesis") if row else merged_entry_meta.get("entry_thesis"),
                        "trade_horizon": merged_entry_meta.get("trade_horizon") or row.get("trade_horizon") if row else merged_entry_meta.get("trade_horizon"),
                        "eod_action": merged_entry_meta.get("eod_action") or row.get("eod_action") if row else merged_entry_meta.get("eod_action"),
                        "force_eod_close": parse_plan_bool(merged_entry_meta.get("force_eod_close"), default=parse_plan_bool(row.get("force_eod_close") if row else False, default=False)),
                        "max_trading_days": merged_entry_meta.get("max_trading_days") or row.get("max_trading_days") if row else merged_entry_meta.get("max_trading_days"),
                        "initial_stop_price": _safe_float_or_none(merged_entry_meta.get("initial_stop_price")) or row.get("initial_stop_price") if row else _safe_float_or_none(merged_entry_meta.get("initial_stop_price")),
                        "initial_risk_r": _safe_float_or_none(merged_entry_meta.get("initial_risk_r")) or row.get("initial_risk_r") if row else _safe_float_or_none(merged_entry_meta.get("initial_risk_r")),
                        "entry_exit_plan_json": (
                            row.get("entry_exit_plan_json")
                            if row
                            else entry_exit_plan
                        ) or {},
                        "policy_source": merged_entry_meta.get("policy_source") or row.get("policy_source") if row else merged_entry_meta.get("policy_source"),
                        "policy_version": merged_entry_meta.get("policy_version") or row.get("policy_version") if row else merged_entry_meta.get("policy_version"),
                    }
                )
        else:
            qty_to_close = min(qty, current_qty)
            remaining_qty = max(current_qty - qty_to_close, 0)
            proceeds = (float(price) * qty_to_close) - float(fee) - float(tax)
            cost_basis = avg_buy_price * qty_to_close
            new_realized = realized_pnl + (proceeds - cost_basis)
            new_total_cost = max(total_cost - cost_basis, 0.0)
            new_avg = avg_buy_price if remaining_qty > 0 else None
            values = {
                "qty": remaining_qty,
                "avg_buy_price": new_avg,
                "total_cost": new_total_cost,
                "realized_pnl": new_realized,
                "market": market,
                "last_trade_at": filled_at,
            }
            if remaining_qty <= 0:
                values.update(status="CLOSED", closed_ts=filled_at, closed_reason="FULL_SELL")
            if entry_meta_json:
                values["last_exit_plan_eval_json"] = json_sanitize(entry_meta_json)
                if remaining_qty <= 0:
                    values["closed_reason"] = entry_meta_json.get("exit_reason") or entry_meta_json.get("close_reason")
                    values["closed_ts"] = filled_at

        if row:
            conn.execute(
                sa.update(self._schema.positions)
                .where(self._schema.positions.c.position_id == row["position_id"])
                .values(**values, updated_at=func.now()),
            )
        else:
            conn.execute(
                sa.insert(self._schema.positions).values(
                    position_id=_coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=str(self.engine.url)),
                    position_cycle_id=position_cycle_id or _coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=str(self.engine.url)),
                    portfolio_epoch_id=portfolio_epoch_id,
                    trading_epoch_id=trading_epoch_id,
                    opened_at=filled_at,
                    position_origin="SYSTEM",
                    env=env,
                    strategy=strategy,
                    sid=sid,
                    mode=mode,
                    code=code,
                    market=market,
                    qty=values["qty"],
                    avg_buy_price=values["avg_buy_price"],
                    total_cost=values["total_cost"],
                    realized_pnl=values["realized_pnl"],
                    last_trade_at=filled_at,
                    status="OPEN",
                    entry_reason=values.get("entry_reason"),
                    entry_style_selected=values.get("entry_style_selected"),
                    entry_decision_family=values.get("entry_decision_family"),
                    entry_rule_version=values.get("entry_rule_version"),
                    entry_meta_json=values.get("entry_meta_json", {}),
                    stop_price_at_entry=values.get("stop_price_at_entry"),
                    pivot_price_at_entry=values.get("pivot_price_at_entry"),
                    entry_thesis=values.get("entry_thesis"),
                    trade_horizon=values.get("trade_horizon"),
                    eod_action=values.get("eod_action"),
                    force_eod_close=values.get("force_eod_close", False),
                    max_trading_days=values.get("max_trading_days"),
                    initial_stop_price=values.get("initial_stop_price"),
                    initial_risk_r=values.get("initial_risk_r"),
                    exit_policy_family=values.get("exit_policy_family"),
                    entry_exit_plan_json=values.get("entry_exit_plan_json", {}),
                    policy_source=values.get("policy_source"),
                    policy_version=values.get("policy_version"),
                )
            )

    def bootstrap_from_kis_holdings(
        self, env: str, strategy: str, sid: int, mode: int, holdings: Iterable[dict], *, account_id: str | None = None
    ) -> int:
        from trader.kr.infinite.pb1_write_boundary import reserved_pb1_symbol
        holdings = list(holdings or [])
        permitted = [row for row in holdings if not (
            isinstance(row, dict) and reserved_pb1_symbol(env=env, strategy=strategy,
                code=row.get("pdno") or row.get("code")))]
        if len(permitted) != len(holdings):
            logger.warning("[KR_OWNER][PB1_BOOTSTRAP_WRITE_BLOCK] code=122630 action=NO_PB1_ECONOMIC_WRITE")
        if holdings and not permitted:
            return 0
        holdings = permitted
        count = 0
        account_key = account_id or get_account_key(env=env)
        with self.engine.begin() as conn:
            trading_epoch_id = active_trading_epoch_id(
                conn, env=env, account_id=account_key, required=trading_epoch_enforced()
            )
            epoch_id = _ensure_active_epoch(conn, self._schema, env=env,
                account_id=account_key, sid=sid, mode=mode, strategy=strategy)
            for row in holdings or []:
                try:
                    code = str(row.get("pdno") or row.get("code") or "").zfill(6)
                    qty = int(float(row.get("hldg_qty") or row.get("qty") or 0))
                    if qty <= 0 or not code:
                        continue
                    avg_price = float(row.get("pchs_avg_pric") or row.get("pchs_avg_price") or row.get("avg_price") or 0.0)
                    total_cost = float(row.get("pchs_amt") or row.get("total_cost") or avg_price * qty)
                    market = row.get("prdt_type_cd") or row.get("market") or row.get("mket_gb")
                except Exception:
                    continue
                existing = conn.execute(
                    select(self._schema.positions.c.position_id).where(
                        and_(
                            self._schema.positions.c.env == env,
                            self._schema.positions.c.strategy == strategy,
                            self._schema.positions.c.sid == sid,
                            self._schema.positions.c.mode == mode,
                            self._schema.positions.c.code == code,
                            self._schema.positions.c.portfolio_epoch_id == epoch_id,
                            self._schema.positions.c.trading_epoch_id == trading_epoch_id,
                            self._schema.positions.c.status == "OPEN",
                        )
                    )
                ).scalar()
                if existing:
                    continue
                # Startup bootstrap must not orphan a frozen PB1 BUY lifecycle.
                same_epoch_buy = conn.execute(
                    sa.select(self._schema.orders.c.order_id).where(and_(
                        self._schema.orders.c.env == env,
                        self._schema.orders.c.strategy == strategy,
                        self._schema.orders.c.sid == sid,
                        self._schema.orders.c.mode == mode,
                        self._schema.orders.c.code == code,
                        self._schema.orders.c.side == "BUY",
                        self._schema.orders.c.trading_epoch_id == trading_epoch_id,
                        self._schema.orders.c.portfolio_epoch_id == epoch_id,
                        self._schema.orders.c.position_cycle_id.is_not(None),
                        self._schema.orders.c.kis_odno.is_not(None),
                        self._schema.orders.c.status.in_((
                            "SUBMITTED", "ACKED", "ACCEPTED", "PARTIAL_FILLED",
                            "FILLED", "RECONCILED", "UNRESOLVED_ACK",
                        )),
                    sa.or_(
                        self._schema.orders.c.status.in_((
                            "SUBMITTED", "ACKED", "ACCEPTED", "PARTIAL_FILLED",
                            "UNRESOLVED_ACK",
                        )),
                        self._schema.orders.c.created_at >= now_kst().replace(
                            hour=0, minute=0, second=0, microsecond=0
                        ),
                    ),
                    )).limit(1)
                ).scalar()
                if same_epoch_buy:
                    logger.error(
                        "[KR_BOOTSTRAP][IMPORT_DEFER_EXACT_BUY] code=%s order_id=%s",
                        code, same_epoch_buy,
                    )
                    continue
                conn.execute(
                    sa.insert(self._schema.positions).values(
                        position_id=_coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=str(self.engine.url)),
                        position_cycle_id=_coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=str(self.engine.url)),
                        portfolio_epoch_id=epoch_id,
                        trading_epoch_id=trading_epoch_id,
                        opened_at=func.now(),
                        position_origin="IMPORTED",
                        env=env,
                        strategy=strategy,
                        sid=sid,
                        mode=mode,
                        code=code,
                        market=market,
                        qty=qty,
                        avg_buy_price=avg_price or None,
                        total_cost=total_cost or 0.0,
                        realized_pnl=0.0,
                        last_trade_at=None,
                        status="OPEN",
                        last_reconciled_at=func.now(),
                    )
                )
                count += 1
        return count

    def restore_missing_from_holdings(
        self,
        *,
        env: str,
        strategy: str,
        sid: int,
        mode: int,
        holdings: Iterable[dict],
        fills_repo: Any | None = None,
        orders_repo: Any | None = None,
        account_id: str | None = None,
    ) -> int:
        restored = 0
        account_key = account_id or get_account_key(env=env)
        with self.engine.begin() as conn:
            trading_epoch_id = active_trading_epoch_id(
                conn, env=env, account_id=account_key, required=trading_epoch_enforced()
            )
            epoch_id = _ensure_active_epoch(conn, self._schema, env=env,
                account_id=account_key, sid=sid, mode=mode, strategy=strategy)
            for row in holdings or []:
                try:
                    code = str(row.get("pdno") or row.get("code") or "").zfill(6)
                    if env == "practice" and strategy == "pb1_pullback_close" and code.removeprefix("A").zfill(6) == "122630":
                        # Reserved KR_INFINITE inventory must not become a PB1
                        # imported lifecycle. Existing stale rows remain visible
                        # for evidence-based repair, not a fabricated SELL.
                        logger.warning("[KR_OWNER][PB1_HOLDINGS_IMPORT_BLOCK] code=%s owner=KR_INFINITE", code)
                        continue
                    qty = int(float(row.get("hldg_qty") or row.get("qty") or 0))
                    if qty <= 0 or not code:
                        continue
                    avg_price = float(row.get("pchs_avg_pric") or row.get("pchs_avg_price") or row.get("avg_price") or 0.0)
                    total_cost = float(row.get("pchs_amt") or row.get("total_cost") or avg_price * qty)
                    market = row.get("prdt_type_cd") or row.get("market") or row.get("mket_gb")
                except Exception:
                    continue
                existing = conn.execute(
                    select(self._schema.positions.c.position_id).where(
                        and_(
                            self._schema.positions.c.env == env,
                            self._schema.positions.c.strategy == strategy,
                            self._schema.positions.c.sid == sid,
                            self._schema.positions.c.mode == mode,
                            self._schema.positions.c.code == code,
                            self._schema.positions.c.portfolio_epoch_id == epoch_id,
                            self._schema.positions.c.trading_epoch_id == trading_epoch_id,
                            self._schema.positions.c.status == "OPEN",
                        )
                    )
                ).scalar()
                if existing:
                    continue
                # An unsettled or reconciled broker BUY in this exact trading
                # epoch has a frozen entry/exit contract. Never create a
                # distinct IMPORTED cycle and erase that exit policy; the
                # BUY-fill reconciliation lane owns the source lifecycle.
                linked_buy = conn.execute(
                    sa.select(self._schema.orders.c.order_id).where(and_(
                        self._schema.orders.c.env == env,
                        self._schema.orders.c.strategy == strategy,
                        self._schema.orders.c.sid == sid,
                        self._schema.orders.c.mode == mode,
                        self._schema.orders.c.code == code,
                        self._schema.orders.c.side == "BUY",
                        self._schema.orders.c.portfolio_epoch_id == epoch_id,
                        self._schema.orders.c.trading_epoch_id == trading_epoch_id,
                        self._schema.orders.c.position_cycle_id.is_not(None),
                        self._schema.orders.c.kis_odno.is_not(None),
                        self._schema.orders.c.status.in_((
                            "SUBMITTED", "ACKED", "ACCEPTED", "PARTIAL_FILLED",
                            "FILLED", "RECONCILED", "UNRESOLVED_ACK",
                        )),
                    sa.or_(
                        self._schema.orders.c.status.in_((
                            "SUBMITTED", "ACKED", "ACCEPTED", "PARTIAL_FILLED",
                            "UNRESOLVED_ACK",
                        )),
                        self._schema.orders.c.created_at >= now_kst().replace(
                            hour=0, minute=0, second=0, microsecond=0
                        ),
                    ),
                    )).order_by(self._schema.orders.c.created_at.desc()).limit(1)
                ).scalar()
                if linked_buy is not None:
                    logger.error(
                        "[RECONCILE][IMPORT_DEFER_EXACT_BUY] code=%s order_id=%s "
                        "action=WAIT_BUY_FILL_LIFECYCLE",
                        code, linked_buy,
                    )
                    continue
                # A symbol-only historical lookup cannot prove lifecycle ownership.
                # Bootstrap a clean imported cycle and deliberately disable age/trail exits.
                plan_values = _plan_position_values(None, missing=True)
                logger.warning(
                    "[RECONCILE][POSITION_STATE_MISMATCH] code=%s reason=STALE_OR_UNPROVEN_CYCLE "
                    "action=CREATE_IMPORTED_CYCLE_EXIT_BLOCKED",
                    code,
                )
                conn.execute(
                    sa.insert(self._schema.positions).values(
                        position_id=_coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=str(self.engine.url)),
                        position_cycle_id=_coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=str(self.engine.url)),
                        portfolio_epoch_id=epoch_id,
                        trading_epoch_id=trading_epoch_id,
                        opened_at=func.now(),
                        position_origin="IMPORTED",
                        env=env,
                        strategy=strategy,
                        sid=sid,
                        mode=mode,
                        code=code,
                        market=market,
                        qty=qty,
                        avg_buy_price=avg_price or None,
                        total_cost=total_cost or 0.0,
                        realized_pnl=0.0,
                        last_trade_at=None,
                        status="OPEN",
                        last_reconciled_at=func.now(),
                        position_meta={"holding_age_unknown": True, "holding_bars": 0, "tp1_done": False, "tp2_done": False},
                        **plan_values,
                    )
                )
                restored += 1
        return restored

    def upsert_positions_from_kis_holdings(
        self,
        *,
        env: str,
        account_key: str,
        holdings: list[dict],
    ) -> dict[str, int]:
        """
        KIS 잔고를 기준으로 positions 테이블을 복구한다.
        기존 position이 있으면 qty/avg_price/total_cost만 update, 없으면 insert.
        qty=0 종목은 제외한다.
        """
        inserted = 0
        updated = 0
        skipped = 0
        env_n = _norm_env(env)
        with self.engine.begin() as conn:
            trading_epoch_id = active_trading_epoch_id(
                conn, env=env_n, account_id=account_key, required=trading_epoch_enforced()
            )
            epoch_id = _ensure_active_epoch(conn, self._schema, env=env_n,
                account_id=account_key, sid=1, mode=1, strategy="pb1")
            for row in holdings or []:
                try:
                    code = str(row.get("pdno") or row.get("code") or "").zfill(6)
                    if env_n == "practice" and code.removeprefix("A").zfill(6) == "122630":
                        logger.warning("[KR_OWNER][PB1_HOLDINGS_UPSERT_BLOCK] code=%s owner=KR_INFINITE", code)
                        skipped += 1
                        continue
                    qty = int(float(row.get("hldg_qty") or row.get("qty") or 0))
                    if qty <= 0 or not code or code == "000000":
                        skipped += 1
                        continue
                    avg_price = float(
                        row.get("pchs_avg_pric") or row.get("pchs_avg_price") or row.get("avg_price") or 0.0
                    )
                    total_cost = float(
                        row.get("pchs_amt") or row.get("total_cost") or avg_price * qty
                    )
                    market_price = float(
                        row.get("prpr") or row.get("market_price") or avg_price
                    )
                    market_value = float(
                        row.get("evlu_amt") or row.get("market_value") or market_price * qty
                    )
                    unrealized_pnl = float(
                        row.get("evlu_pfls_amt") or row.get("unrealized_pnl") or (market_value - total_cost)
                    )
                    unrealized_pnl_pct = float(
                        row.get("evlu_pfls_rt") or row.get("unrealized_pnl_pct") or (
                            (unrealized_pnl / total_cost * 100) if total_cost else 0.0
                        )
                    )
                    market = row.get("prdt_type_cd") or row.get("market") or row.get("mket_gb")
                    name = str(row.get("prdt_name") or row.get("name") or code)
                except Exception:
                    skipped += 1
                    continue

                existing = conn.execute(
                    select(self._schema.positions.c.position_id).where(
                        and_(
                            self._schema.positions.c.env == env_n,
                            self._schema.positions.c.code == code,
                            self._schema.positions.c.portfolio_epoch_id == epoch_id,
                            self._schema.positions.c.trading_epoch_id == trading_epoch_id,
                            self._schema.positions.c.status == "OPEN",
                        )
                    )
                ).scalar()

                if existing:
                    conn.execute(
                        sa.update(self._schema.positions)
                        .where(
                            and_(
                                self._schema.positions.c.env == env_n,
                                self._schema.positions.c.code == code,
                                self._schema.positions.c.portfolio_epoch_id == epoch_id,
                                self._schema.positions.c.trading_epoch_id == trading_epoch_id,
                                self._schema.positions.c.status == "OPEN",
                            )
                        )
                        .values(
                            qty=qty,
                            avg_buy_price=avg_price or None,
                            total_cost=total_cost or 0.0,
                            status="OPEN",
                            last_reconciled_at=func.now(),
                        )
                    )
                    updated += 1
                else:
                    # This fallback has a different portfolio strategy key.
                    # Never create an unbound imported position for an exact
                    # current trading-epoch BUY owned by another sleeve.
                    active_buy = conn.execute(
                        sa.select(self._schema.orders.c.order_id).where(and_(
                            self._schema.orders.c.env == env_n,
                            self._schema.orders.c.code == code,
                            self._schema.orders.c.side == "BUY",
                            self._schema.orders.c.trading_epoch_id == trading_epoch_id,
                            self._schema.orders.c.position_cycle_id.is_not(None),
                        self._schema.orders.c.kis_odno.is_not(None),
                            self._schema.orders.c.status.in_((
                                "SUBMITTED", "ACKED", "ACCEPTED", "PARTIAL_FILLED",
                                "FILLED", "RECONCILED", "UNRESOLVED_ACK",
                            )),
                    sa.or_(
                        self._schema.orders.c.status.in_((
                            "SUBMITTED", "ACKED", "ACCEPTED", "PARTIAL_FILLED",
                            "UNRESOLVED_ACK",
                        )),
                        self._schema.orders.c.created_at >= now_kst().replace(
                            hour=0, minute=0, second=0, microsecond=0
                        ),
                    ),
                        )).limit(1)
                    ).scalar()
                    if active_buy:
                        logger.error(
                            "[POSITIONS_UPSERT][IMPORT_DEFER_EXACT_BUY] code=%s order_id=%s",
                            code, active_buy,
                        )
                        skipped += 1
                        continue
                    conn.execute(
                        sa.insert(self._schema.positions).values(
                            position_id=_coerce_uuid(
                                None,
                                uses_native_uuid=self._schema.uses_native_uuid,
                                database_url=str(self.engine.url),
                            ),
                            position_cycle_id=_coerce_uuid(None, uses_native_uuid=self._schema.uses_native_uuid, database_url=str(self.engine.url)),
                            portfolio_epoch_id=epoch_id,
                            trading_epoch_id=trading_epoch_id,
                            opened_at=func.now(),
                            position_origin="IMPORTED",
                            env=env_n,
                            strategy="pb1",
                            sid=1,
                            mode=1,
                            code=code,
                            market=market,
                            qty=qty,
                            avg_buy_price=avg_price or None,
                            total_cost=total_cost or 0.0,
                            realized_pnl=0.0,
                            last_trade_at=None,
                            status="OPEN",
                            last_reconciled_at=func.now(),
                            **_plan_position_values(None, missing=True),
                        )
                    )
                    inserted += 1

        logger.info(
            "[RECONCILE][POSITIONS_UPSERT_FROM_KIS][DONE] env=%s account=%s inserted=%s updated=%s skipped=%s",
            env_n,
            account_key,
            inserted,
            updated,
            skipped,
        )
        return {"inserted": inserted, "updated": updated, "skipped": skipped}


class PracticeAccountResetRepo:
    DELETE_ORDER = (
        "fills",
        "orders",
        "positions",
        "cooldowns",
        "account_snapshot",
        "holdings_snapshot",
        "portfolio_state",
        "open_orders",
        "trade_state",
        "entry_state",
        "exit_state",
    )
    _CORE_TABLES = {
        "positions": "positions",
        "orders": "orders",
        "fills": "fills",
    }
    _OPTIONAL_TABLES = (
        "cooldowns",
        "account_snapshot",
        "holdings_snapshot",
        "portfolio_state",
        "open_orders",
        "trade_state",
        "entry_state",
        "exit_state",
    )

    def __init__(self, engine: Engine):
        self.engine = engine
        self._schema = schema_for_engine(engine)
        self._optional_table_cache: dict[str, sa.Table | None] = {}

    def _normalize_env(self, env: str) -> str:
        env_name = str(env or "").strip().lower()
        if env_name != "practice":
            raise RuntimeError(f"Practice account reset is only allowed for env=practice, got env={env_name or 'unknown'}")
        return env_name

    def _reflect_optional_table(self, table_name: str) -> sa.Table | None:
        cached = self._optional_table_cache.get(table_name)
        if table_name in self._optional_table_cache:
            return cached
        try:
            inspector = sa.inspect(self.engine)
            if not inspector.has_table(table_name):
                logger.warning("[ACCOUNT_RESET][SKIP] table=%s reason=missing", table_name)
                self._optional_table_cache[table_name] = None
                return None
            table = sa.Table(table_name, sa.MetaData(), autoload_with=self.engine)
        except Exception as exc:
            logger.warning("[ACCOUNT_RESET][SKIP] table=%s reason=reflect_failed err=%s", table_name, exc)
            self._optional_table_cache[table_name] = None
            return None
        self._optional_table_cache[table_name] = table
        return table

    def _resolve_table(self, logical_name: str) -> tuple[sa.Table | None, bool]:
        attr_name = self._CORE_TABLES.get(logical_name)
        if attr_name is not None:
            return getattr(self._schema, attr_name), True
        return self._reflect_optional_table(logical_name), False

    def _account_state_conditions(self, table: sa.Table, *, env: str, account_key: str | None) -> list[Any]:
        conditions: list[Any] = []
        if "env" in table.c:
            conditions.append(func.lower(sa.cast(table.c.env, sa.String)) == env)
        for column_name in ("account_env", "strategy_env"):
            if column_name in table.c:
                conditions.append(func.lower(sa.cast(table.c[column_name], sa.String)) == env)
        if account_key and "account_key" in table.c:
            conditions.append(sa.cast(table.c.account_key, sa.String) == str(account_key))
        return conditions

    def _table_names(self) -> tuple[str, ...]:
        return self.DELETE_ORDER

    def _resolved_tables(self) -> list[tuple[str, sa.Table | None, bool]]:
        return [(table_name, *self._resolve_table(table_name)) for table_name in self._table_names()]

    def _count_table(
        self,
        conn: sa.Connection,
        table: sa.Table | None,
        *,
        table_name: str,
        env: str,
        account_key: str | None,
        required: bool,
    ) -> int:
        if table is None:
            if required:
                raise RuntimeError(f"Required practice reset table missing: {table_name}")
            return 0
        conditions = self._account_state_conditions(table, env=env, account_key=account_key)
        if not conditions:
            if required:
                raise RuntimeError(f"Required practice reset table has no safe scope filter: {table_name}")
            logger.warning("[ACCOUNT_RESET][SKIP] table=%s reason=unsafe_scope", table_name)
            return 0
        stmt = select(func.count()).select_from(table).where(and_(*conditions))
        return int(conn.execute(stmt).scalar() or 0)

    def count_account_state_rows(self, env: str, account_key: str | None = None) -> dict[str, int]:
        env_name = self._normalize_env(env)
        resolved_tables = self._resolved_tables()
        counts: dict[str, int] = {}
        with self.engine.begin() as conn:
            for table_name, table, required in resolved_tables:
                counts[table_name] = self._count_table(
                    conn,
                    table,
                    table_name=table_name,
                    env=env_name,
                    account_key=account_key,
                    required=required,
                )
        return counts

    def clear_account_state(self, env: str, account_key: str | None = None) -> dict[str, int]:
        env_name = self._normalize_env(env)
        resolved_tables = self._resolved_tables()
        cleared_counts: dict[str, int] = {}
        current_table_name = ""
        with self.engine.begin() as conn:
            try:
                for table_name, table, required in resolved_tables:
                    current_table_name = table_name
                    if table is None:
                        if required:
                            raise RuntimeError(f"Required practice reset table missing: {table_name}")
                        cleared_counts[table_name] = 0
                        continue
                    conditions = self._account_state_conditions(table, env=env_name, account_key=account_key)
                    if not conditions:
                        if required:
                            raise RuntimeError(f"Required practice reset table has no safe scope filter: {table_name}")
                        logger.warning("[ACCOUNT_RESET][SKIP] table=%s reason=unsafe_scope", table_name)
                        cleared_counts[table_name] = 0
                        continue
                    result = conn.execute(sa.delete(table).where(and_(*conditions)))
                    cleared_counts[table_name] = int(result.rowcount or 0)
                    logger.info(
                        "[ACCOUNT_RESET][CLEAR] table=%s rows=%s",
                        table_name,
                        cleared_counts[table_name],
                    )
            except IntegrityError as exc:
                logger.exception(
                    "[ACCOUNT_RESET][FAIL][FK] table=%s reason=integrity_error err=%s",
                    current_table_name or "unknown",
                    exc,
                )
                raise
        return cleared_counts

    def insert_reset_ledger_event(
        self,
        env: str,
        account_key: str,
        capital_krw: int,
        cleared_counts: dict[str, int],
    ) -> str | None:
        env_name = self._normalize_env(env)
        ledger_repo = LedgerEventsRepo(self.engine)
        return ledger_repo.append_event(
            env=env_name,
            run_id=None,
            strategy="pb1_pullback_close",
            run_window="reset",
            event_type="PRACTICE_ACCOUNT_RESET",
            ts=now_kst(),
            ok=True,
            stage="ACCOUNT_RESET",
            payload_json={
                "status": "DONE",
                "account_key": account_key,
                "capital_krw": int(capital_krw),
                "cleared_counts": {key: int(value or 0) for key, value in (cleared_counts or {}).items()},
            },
        )


class ReconcileLogRepo:
    def __init__(self, engine: Engine):
        self.engine = engine
        self._schema = schema_for_engine(engine)

    def append_log(
        self,
        *,
        env: str,
        strategy: str,
        tick_ts: datetime,
        action: str,
        details_json: dict | None,
    ) -> None:
        tbl = self._schema.reconcile_log
        # 1) payload를 항상 생성
        payload = {
            "env": env,
            "strategy": strategy,
            "tick_ts": tick_ts,
            "action": action,
            "details_json": json_sanitize(details_json or {}),
        }
        # 2) 실제 테이블 컬럼만 남김
        cols = set(tbl.c.keys())
        payload = {k: v for k, v in payload.items() if k in cols}
        try:
            stmt = sa.insert(tbl).values(**payload)
            with self.engine.begin() as conn:
                conn.execute(stmt)
        except Exception:
            logger.exception("[RECONCILE_LOG][APPEND][FAIL] payload_keys=%s", list(payload.keys()))

    def append_log_from_context(
        self,
        ctx: RunContext,
        action: str,
        tick_ts: datetime,
        details_json: dict | None = None,
    ) -> None:
        assert_uuid(ctx.run_id)
        tbl = self._schema.reconcile_log
        # 1) payload를 항상 생성
        payload = {
            "env": ctx.env,
            "strategy": ctx.strategy,
            "tick_ts": tick_ts,
            "action": action,
            "details_json": json_sanitize(details_json or {}),
        }
        # 2) 실제 테이블 컬럼만 남김
        cols = set(tbl.c.keys())
        payload = {k: v for k, v in payload.items() if k in cols}
        try:
            stmt = sa.insert(tbl).values(**payload)
            with self.engine.begin() as conn:
                conn.execute(stmt)
        except Exception:
            logger.exception("[RECONCILE_LOG][APPEND][FAIL] payload_keys=%s", list(payload.keys()))


def load_price_daily_conn(conn: sa.Connection, code: str, start_date: date, end_date: date) -> List[Dict[str, Any]]:
    schema = schema_for_engine(conn.engine)
    stmt = sa.select(schema.price_daily).where(
        and_(
            schema.price_daily.c.code == code,
            schema.price_daily.c.date >= start_date,
            schema.price_daily.c.date <= end_date,
        )
    ).order_by(schema.price_daily.c.date)
    result = conn.execute(stmt)
    rows = result.fetchall()
    return [
        {
            "date": row.date.strftime("%Y%m%d"),
            "open": float(row.open) if row.open else None,
            "high": float(row.high) if row.high else None,
            "low": float(row.low) if row.low else None,
            "close": float(row.close) if row.close else None,
            "volume": float(row.volume) if row.volume else None,
            "value": float(row.value) if row.value else None,
        }
        for row in rows
    ]


def load_price_daily(engine: Engine, code: str, start_date: date, end_date: date) -> List[Dict[str, Any]]:
    def _op() -> List[Dict[str, Any]]:
        with engine.connect() as conn:
            return load_price_daily_conn(conn, code, start_date, end_date)

    return run_with_db_retry(
        engine,
        fn=_op,
        operation="load_price_daily",
        max_attempts=5,
    )


def load_price_daily_bulk(
    engine: Engine,
    codes: List[str],
    start_date: date,
    end_date: date,
) -> Dict[str, List[Dict[str, Any]]]:
    """한국장 PB1 전용 bulk OHLCV 조회 – 단일 DB 커넥션으로 여러 종목 로드.

    Returns:
        code -> list[candle] 형태의 dict
    """
    if not codes:
        return {}

    def _op() -> Dict[str, List[Dict[str, Any]]]:
        schema = schema_for_engine(engine)
        with engine.connect() as conn:
            stmt = (
                sa.select(schema.price_daily)
                .where(
                    and_(
                        schema.price_daily.c.code.in_(codes),
                        schema.price_daily.c.date >= start_date,
                        schema.price_daily.c.date <= end_date,
                    )
                )
                .order_by(schema.price_daily.c.code, schema.price_daily.c.date)
            )
            rows = conn.execute(stmt).fetchall()
        result: Dict[str, List[Dict[str, Any]]] = {}
        for row in rows:
            code_key = str(row.code)
            candle = {
                "date": row.date.strftime("%Y%m%d"),
                "open": float(row.open) if row.open else None,
                "high": float(row.high) if row.high else None,
                "low": float(row.low) if row.low else None,
                "close": float(row.close) if row.close else None,
                "volume": float(row.volume) if row.volume else None,
                "value": float(row.value) if row.value else None,
            }
            result.setdefault(code_key, []).append(candle)
        return result

    return run_with_db_retry(
        engine,
        fn=_op,
        operation="load_price_daily_bulk",
        max_attempts=3,
    )


def upsert_price_daily_conn(conn: sa.Connection, candles: List[Dict[str, Any]], market: str, code: str) -> None:
    if not candles:
        return
    schema = schema_for_engine(conn.engine)
    for candle in candles:
        payload = {
            "market": market,
            "code": code,
            "date": candle["date"],
            "open": candle.get("open"),
            "high": candle.get("high"),
            "low": candle.get("low"),
            "close": candle.get("close"),
            "volume": candle.get("volume"),
            "value": candle.get("value"),
            "source": "KIS",
        }
        conflict_cols = ["market", "code", "date"]
        update_cols = {k: v for k, v in payload.items() if k not in conflict_cols}

        if conn.dialect.name == "postgresql":
            stmt = pg_insert(schema.price_daily).values(**payload).on_conflict_do_update(
                index_elements=conflict_cols,
                set_=update_cols
            )
            conn.execute(stmt)
        else:
            try:
                conn.execute(sa.insert(schema.price_daily).values(**payload))
            except IntegrityError:
                where_clause = and_(
                    schema.price_daily.c.market == market,
                    schema.price_daily.c.code == code,
                    schema.price_daily.c.date == candle["date"]
                )
                conn.execute(sa.update(schema.price_daily).where(where_clause).values(**update_cols))


def upsert_price_daily(engine: Engine, candles: List[Dict[str, Any]], market: str, code: str) -> None:
    if not candles:
        return

    def _op() -> None:
        with engine.begin() as conn:
            upsert_price_daily_conn(conn, candles, market, code)

    run_with_db_retry(
        engine,
        fn=_op,
        operation="upsert_price_daily",
        max_attempts=5,
    )


# Backward compatibility alias
PositionRepo = PositionsRepo


# ========================================
# PB1 Watchlist Repository
# ========================================

class WatchlistRepo:
    """PB1 Watchlist 전용 repo."""
    
    def __init__(self, engine: Engine):
        self.engine = engine
        self._schema = schema_for_engine(engine)
    
    def save_watchlist(
        self,
        *,
        env: str,
        strategy: str,
        as_of: date,
        members: List[Dict[str, Any]],
    ) -> None:
        """
        Watchlist를 DB에 upsert.
        members: [{"code": "005930", "rank": 1, "score": 75.5, "meta": {...}}, ...]
        pb1_watchlist_final_scored 저장 시 pb1_watchlist_final에도 alias 저장.
        """
        norm = _norm_strategy(strategy)
        if norm in SCORED_WATCHLIST_STRATEGIES:
            save_pb1_watchlist_rows(
                self.engine,
                env=env,
                strategy=strategy,
                as_of=as_of,
                rows=members,
            )
            # pb1_watchlist_final_scored → pb1_watchlist_final compatibility alias
            if norm == "pb1_watchlist_final_scored" and os.getenv("PB1_WATCHLIST_SAVE_ALIAS_LEGACY", "1") != "0":
                try:
                    save_pb1_watchlist_rows(
                        self.engine,
                        env=env,
                        strategy="pb1_watchlist_final",
                        as_of=as_of,
                        rows=members,
                    )
                    logger.info(
                        "[WATCHLIST][SAVE] strategy=pb1_watchlist_final env=%s as_of=%s rows=%s (alias_for=pb1_watchlist_final_scored)",
                        env,
                        as_of,
                        len(members),
                    )
                except Exception as _alias_exc:
                    logger.warning(
                        "[WATCHLIST][SAVE_ALIAS][FAIL] strategy=pb1_watchlist_final reason=%s",
                        _alias_exc,
                    )
            return

        save_pb1_watchlist_rows(
            self.engine,
            env=env,
            strategy=strategy,
            as_of=as_of,
            rows=members,
        )
    
    def load_watchlist(
        self,
        *,
        env: str,
        strategy: str,
        as_of: date | str,
        allow_latest_fallback: bool = True,
        ttl_days: int = 7,
        max_back_days: int = 3,
    ) -> tuple[List[Dict[str, Any]], date | None]:
        """
        특정 날짜의 watchlist 조회.
        반환: ([{"code": "005930", "rank": 1, "score": 75.5, "meta": {...}}, ...], used_as_of)
        
        ✅ as_of는 DATE 타입으로 강제 변환 (VARCHAR 캐스팅 방지)
        ✅ allow_latest_fallback=True: as_of에 없으면 TTL 이내 최신 as_of 사용
        """
        if _norm_strategy(strategy) == "pb1_watchlist_final_scored":
            return self.load_watchlist_scored(
                env=env,
                strategy=strategy,
                as_of=as_of,
                allow_latest_fallback=allow_latest_fallback,
                ttl_days=ttl_days,
                max_back_days=max_back_days,
            )

        as_of_date = to_date(as_of)
        env_n = _norm_env(env)
        strategy_n = _norm_strategy(strategy)
        effective_max_back_days = int(max_back_days) if allow_latest_fallback else 0

        codes = load_pb1_watchlist_codes(
            self.engine,
            env=env_n,
            strategy=strategy_n,
            as_of=as_of_date,
            ttl_days=ttl_days,
            max_back_days=effective_max_back_days,
        )
        if not codes:
            return [], None

        schema = self._schema
        with self.engine.connect() as conn:
            exact_count_stmt = (
                select(func.count())
                .select_from(schema.pb1_watchlist)
                .where(
                    and_(
                        schema.pb1_watchlist.c.env == env_n,
                        schema.pb1_watchlist.c.strategy == strategy_n,
                        schema.pb1_watchlist.c.as_of == as_of_date,
                    )
                )
            )
            exact_count = int(conn.execute(exact_count_stmt).scalar() or 0)

            used_as_of = as_of_date if exact_count > 0 else None
            if used_as_of is None and allow_latest_fallback:
                effective_back_days = max(0, min(int(ttl_days), int(max_back_days)))
                min_date = as_of_date - timedelta(days=effective_back_days)
                latest_stmt = (
                    select(func.max(schema.pb1_watchlist.c.as_of))
                    .where(
                        and_(
                            schema.pb1_watchlist.c.env == env_n,
                            schema.pb1_watchlist.c.strategy == strategy_n,
                            schema.pb1_watchlist.c.as_of <= as_of_date,
                            schema.pb1_watchlist.c.as_of >= min_date,
                        )
                    )
                )
                used_as_of = conn.execute(latest_stmt).scalar()

            if used_as_of is None:
                return [], None

            stmt = (
                select(schema.pb1_watchlist)
                .where(
                    and_(
                        schema.pb1_watchlist.c.env == env_n,
                        schema.pb1_watchlist.c.strategy == strategy_n,
                        schema.pb1_watchlist.c.as_of == used_as_of,
                    )
                )
                .order_by(schema.pb1_watchlist.c.rank)
            )
            rows = conn.execute(stmt).fetchall()

        result = [
            {
                "code": row.code,
                "rank": row.rank,
                "score": float(row.score) if row.score is not None else None,
                "meta": row.meta,
            }
            for row in rows
        ]
        logger.info(
            "[WATCHLIST][LOAD] strategy=%s members=%s",
            strategy_n,
            len(result),
        )
        return result, used_as_of

    def count_watchlist(
        self,
        *,
        env: str,
        strategy: str,
        as_of: date | str,
    ) -> int:
        env_n = _norm_env(env)
        strategy_n = _norm_strategy(strategy)
        as_of_date = to_date(as_of)
        schema = self._schema
        with self.engine.connect() as conn:
            stmt = (
                select(func.count())
                .select_from(schema.pb1_watchlist)
                .where(
                    and_(
                        schema.pb1_watchlist.c.env == env_n,
                        schema.pb1_watchlist.c.strategy == strategy_n,
                        schema.pb1_watchlist.c.as_of == as_of_date,
                    )
                )
            )
            return int(conn.execute(stmt).scalar() or 0)

    def count_as_of(
        self,
        *,
        env: str,
        as_of: date | str,
        strategy: str = "pb1_watchlist_final_scored",
    ) -> int:
        return self.count_watchlist(
            env=env,
            strategy=strategy,
            as_of=as_of,
        )

    def verify_watchlist_scored_contract(
        self,
        *,
        env: str,
        as_of: date | str,
        strategy: str = "pb1_watchlist_final_scored",
        allow_latest_fallback: bool = False,
        ttl_days: int = 7,
        max_back_days: int = 3,
        expected_rows: int = FINAL30_SCORED_REQUIRED_ROWS,
        log_result: bool = True,
    ) -> Dict[str, Any]:
        rows, used_as_of = self.load_watchlist_scored(
            env=env,
            strategy=strategy,
            as_of=as_of,
            allow_latest_fallback=allow_latest_fallback,
            ttl_days=ttl_days,
            max_back_days=max_back_days,
        )
        summary = summarize_final30_scored_contract(
            rows,
            env=env,
            as_of=as_of,
            expected_rows=expected_rows,
        )
        summary["used_as_of"] = used_as_of.isoformat() if used_as_of is not None else None
        summary["strategy"] = _norm_strategy(strategy)
        summary["field_null_counts"] = _field_null_counts(summary.get("rows_data") or [], FINAL30_SCORED_DB_CONTRACT_FIELDS)
        if log_result:
            logger.info(
                "[DB][FINAL30_SCORED][VERIFY] rows=%s uniq_codes=%s uniq_ranks=%s rank_source=%s rank_warn=%s null_critical=%s null_warnings=%s zero_invalid=%s atr_zero_invalid=%s env=%s as_of=%s ok=%s",
                summary["rows"],
                summary["uniq_codes"],
                summary["uniq_ranks"],
                summary["rank_source"],
                int(summary["rank_warn"]),
                summary["null_critical"],
                summary.get("null_warnings", 0),
                summary.get("critical_numeric_zero_invalid_count", 0),
                summary.get("atr_pct_zero_invalid_when_close_positive", 0),
                summary["env"],
                summary["as_of"],
                int(summary["ok"]),
            )
            logger.info("[DB][FINAL30_SCORED][VERIFY][FIELD_NULL_COUNTS] %s", summary.get("field_null_counts", {}))
            if summary.get("null_warnings"):
                logger.warning(
                    "[DB][FINAL30_SCORED][VERIFY][NULL_WARN] env=%s as_of=%s null_warnings=%s nullable_fields=%s",
                    summary["env"],
                    summary["as_of"],
                    summary.get("null_warnings", 0),
                    sorted(FINAL30_SCORED_NULLABLE_FIELDS),
                )
        return summary

    def load_watchlist_scored(
        self,
        *,
        env: str,
        strategy: str = "pb1_watchlist_final_scored",
        as_of: date | str,
        allow_latest_fallback: bool = True,
        ttl_days: int = 7,
        max_back_days: int = 3,
        require_exact_rows: int | None = None,
        require_scored: bool = False,
        fail_if_missing: bool = False,
    ) -> tuple[List[Dict[str, Any]], date | None]:
        as_of_date = to_date(as_of)
        env_n = _norm_env(env)
        strategy_n = _norm_strategy(strategy)
        effective_max_back_days = int(max_back_days) if allow_latest_fallback else 0
        strict_mode = bool(require_scored or fail_if_missing or require_exact_rows is not None)
        expected_strategy = "pb1_watchlist_final_scored"
        logger.info(
            "[DB][FINAL30_SCORED][LOAD_START] env=%s as_of=%s strategy=%s strict=%s allow_latest_fallback=%s require_exact_rows=%s require_scored=%s fail_if_missing=%s",
            env_n,
            as_of_date.isoformat(),
            strategy_n,
            int(strict_mode),
            int(bool(allow_latest_fallback)),
            require_exact_rows,
            int(bool(require_scored)),
            int(bool(fail_if_missing)),
        )

        if strict_mode and require_scored and strategy_n != expected_strategy:
            logger.error(
                "[WATCHLIST][LOAD_SCORED][STRICT_FAIL] expected_strategy=%s actual_strategy=%s rows=0 has_required_cols=0 missing_cols=%s exact_rows_ok=0 required_scored_ok=0 reason=strategy_mismatch",
                expected_strategy,
                strategy_n,
                list(REQUIRED_FINAL30_SCORED_COLS),
            )
            raise ScoredWatchlistInvalidError(
                "strategy_mismatch",
                expected_strategy=expected_strategy,
                actual_strategy=strategy_n,
                rows=0,
                missing_cols=REQUIRED_FINAL30_SCORED_COLS,
            )

        codes = load_pb1_watchlist_codes(
            self.engine,
            env=env_n,
            strategy=strategy_n,
            as_of=as_of_date,
            ttl_days=ttl_days,
            max_back_days=effective_max_back_days,
        )
        if not codes:
            logger.info("[WATCHLIST][LOAD_SCORED] strategy=%s rows=0 cols=[]", strategy_n)
            logger.info(
                "[WATCHLIST][LOAD_SCORED][CHECK] has_score_final=0 has_tech_score=0 has_breakout_score=0 has_pullback_score=0 has_momentum_score=0 has_rs_percentile=0 has_vcp_score=0 has_entry_style_selected=0"
            )
            if strict_mode and fail_if_missing:
                logger.error(
                    "[WATCHLIST][LOAD_SCORED][STRICT_FAIL] expected_strategy=%s actual_strategy=none rows=0 has_required_cols=0 missing_cols=%s exact_rows_ok=0 required_scored_ok=0 reason=scored_final30_missing",
                    expected_strategy,
                    list(REQUIRED_FINAL30_SCORED_COLS),
                )
                raise ScoredWatchlistNotFoundError(
                    "scored_final30_missing",
                    expected_strategy=expected_strategy,
                    actual_strategy="none",
                    rows=0,
                    missing_cols=REQUIRED_FINAL30_SCORED_COLS,
                )
            return [], None

        schema = self._schema
        with self.engine.connect() as conn:
            exact_count_stmt = (
                select(func.count())
                .select_from(schema.pb1_watchlist)
                .where(
                    and_(
                        schema.pb1_watchlist.c.env == env_n,
                        schema.pb1_watchlist.c.strategy == strategy_n,
                        schema.pb1_watchlist.c.as_of == as_of_date,
                    )
                )
            )
            exact_count = int(conn.execute(exact_count_stmt).scalar() or 0)
            logger.info(
                "[DB][FINAL30_SCORED][EXACT_COUNT] env=%s as_of=%s strategy=%s rows=%s",
                env_n,
                as_of_date.isoformat(),
                strategy_n,
                exact_count,
            )

            used_as_of = as_of_date if exact_count > 0 else None
            if used_as_of is None and allow_latest_fallback:
                effective_back_days = max(0, min(int(ttl_days), int(max_back_days)))
                min_date = as_of_date - timedelta(days=effective_back_days)
                latest_stmt = (
                    select(func.max(schema.pb1_watchlist.c.as_of))
                    .where(
                        and_(
                            schema.pb1_watchlist.c.env == env_n,
                            schema.pb1_watchlist.c.strategy == strategy_n,
                            schema.pb1_watchlist.c.as_of <= as_of_date,
                            schema.pb1_watchlist.c.as_of >= min_date,
                        )
                    )
                )
                used_as_of = conn.execute(latest_stmt).scalar()

            if used_as_of is None:
                logger.info(
                    "[DB][FINAL30_SCORED][LOAD_RESULT] requested_strategy=%s actual_source=none source_name=none rows=0 is_scored=0 contract_ok=0 missing_critical_fields=%s fallback_used=0 critical=1",
                    expected_strategy,
                    list(REQUIRED_FINAL30_SCORED_COLS),
                )
                return [], None

            stmt = (
                select(schema.pb1_watchlist)
                .where(
                    and_(
                        schema.pb1_watchlist.c.env == env_n,
                        schema.pb1_watchlist.c.strategy == strategy_n,
                        schema.pb1_watchlist.c.as_of == used_as_of,
                    )
                )
                .order_by(schema.pb1_watchlist.c.rank)
            )
            raw_rows = conn.execute(stmt).fetchall()

        if strict_mode and strategy_n == expected_strategy and used_as_of == as_of_date and exact_count > 0 and not raw_rows:
            logger.error(
                "[DB][FINAL30_SCORED][STRICT_FAIL] reason=exact_contract_empty env=%s as_of=%s strategy=%s exact_count=%s",
                env_n,
                as_of_date.isoformat(),
                strategy_n,
                exact_count,
            )
            raise ScoredWatchlistInvalidError(
                "exact_contract_empty",
                expected_strategy=expected_strategy,
                actual_strategy=strategy_n,
                rows=0,
                missing_cols=REQUIRED_FINAL30_SCORED_COLS,
            )

        result = [_normalize_scored_loaded_row(row) for row in raw_rows]
        actual_strategy_values = sorted(
            {
                _norm_strategy(getattr(row, "strategy", None))
                for row in raw_rows
                if str(getattr(row, "strategy", "") or "").strip()
            }
        )
        if not actual_strategy_values:
            actual_strategy = strategy_n if result else "none"
        elif len(actual_strategy_values) == 1:
            actual_strategy = actual_strategy_values[0]
        else:
            actual_strategy = ",".join(actual_strategy_values)
        cols = sorted({k for item in result for k in item.keys()})
        has = {col: int(col in cols) for col in CRITICAL_SCORED_COLS}
        numeric_restore = {
            field: sum(1 for row in result if safe_nullable_float((row or {}).get(field)) is not None)
            for field in FINAL30_NUMERIC_RESTORE_ALIASES
        }
        ma20_null_count = sum(1 for row in result if safe_nullable_float((row or {}).get("ma20")) is None)
        ma20_positive_count = sum(
            1
            for row in result
            if safe_nullable_float((row or {}).get("ma20")) is not None and float((row or {}).get("ma20") or 0.0) > 0
        )
        logger.info(
            "[WATCHLIST][LOAD_SCORED] strategy=%s rows=%s cols=%s",
            strategy_n,
            len(result),
            cols,
        )
        logger.info("[WATCHLIST][LOAD_SCORED][NUMERIC_RESTORE] counts=%s", numeric_restore)
        logger.info(
            "[WATCHLIST][LOAD_SCORED][MA20_STATS] ma20_null_count=%s ma20_positive_count=%s",
            ma20_null_count,
            ma20_positive_count,
        )
        logger.info(
            "[WATCHLIST][LOAD_SCORED][CHECK] has_score_final=%s has_tech_score=%s has_breakout_score=%s has_pullback_score=%s has_momentum_score=%s has_rs_percentile=%s has_vcp_score=%s has_entry_style_selected=%s",
            has.get("score_final", 0),
            has.get("tech_score", 0),
            has.get("breakout_score", 0),
            has.get("pullback_score", 0),
            has.get("momentum_score", 0),
            has.get("rs_percentile", 0),
            has.get("vcp_score", 0),
            has.get("entry_style_selected", 0),
        )
        logger.info("[DB][FINAL30_SCORED][LOAD_VERIFY] rows=%s cols=%s", len(result), cols)
        missing_loaded_fields = [field for field in REQUIRED_FINAL30_SCORED_COLS if field not in cols]
        logger.info("[DB][FINAL30_SCORED][LOAD_VERIFY_MISSING] missing=%s", missing_loaded_fields)
        logger.info(
            "[DB][FINAL30_SCORED][LOAD_RESULT] requested_strategy=%s actual_source=%s source_name=%s rows=%s is_scored=%s contract_ok=%s missing_critical_fields=%s fallback_used=%s critical=%s",
            expected_strategy,
            actual_strategy,
            "db_pb1_watchlist_final_scored" if result else "none",
            len(result),
            int(len(missing_loaded_fields) == 0),
            int((len(result) == FINAL30_SCORED_REQUIRED_ROWS) and (len(missing_loaded_fields) == 0) and actual_strategy == expected_strategy),
            missing_loaded_fields,
            int(actual_strategy != expected_strategy and bool(result)),
            1,
        )
        exact_rows_ok = True if require_exact_rows is None else len(result) == int(require_exact_rows)
        required_scored_ok = len(missing_loaded_fields) == 0
        strategy_ok = actual_strategy == expected_strategy
        if strict_mode:
            if strategy_ok and exact_rows_ok and required_scored_ok:
                logger.info(
                    "[WATCHLIST][LOAD_SCORED][STRICT] expected_strategy=%s actual_strategy=%s rows=%s exact_rows_ok=1 required_scored_ok=1 has_required_cols=1 missing_cols=[]",
                    expected_strategy,
                    actual_strategy,
                    len(result),
                )
            else:
                if not strategy_ok:
                    reason = "strategy_mismatch"
                elif len(result) == 0:
                    reason = "scored_final30_missing"
                elif not exact_rows_ok:
                    reason = "rows_not_30"
                else:
                    reason = "required_scored_cols_missing"
                logger.error(
                    "[WATCHLIST][LOAD_SCORED][STRICT_FAIL] expected_strategy=%s actual_strategy=%s rows=%s has_required_cols=%s missing_cols=%s exact_rows_ok=%s required_scored_ok=%s reason=%s",
                    expected_strategy,
                    actual_strategy,
                    len(result),
                    int(required_scored_ok),
                    missing_loaded_fields,
                    int(exact_rows_ok),
                    int(required_scored_ok),
                    reason,
                )
                error_cls = ScoredWatchlistNotFoundError if reason == "scored_final30_missing" else ScoredWatchlistInvalidError
                raise error_cls(
                    reason,
                    expected_strategy=expected_strategy,
                    actual_strategy=actual_strategy,
                    rows=len(result),
                    missing_cols=missing_loaded_fields,
                )
        if result:
            _log_scored_sample("[WATCHLIST][LOAD_SCORED][POST_DB_SAMPLE]", result)
            sample_keys = sorted(result[0].keys())
            sample_row = {k: result[0].get(k) for k in CRITICAL_SCORED_COLS + ["code", "rank_final30", "score"] if k in result[0]}
            logger.info("[WATCHLIST][LOAD_SCORED][SAMPLE_KEYS] keys=%s", sample_keys)
            logger.info("[WATCHLIST][LOAD_SCORED][SAMPLE_ROW] %s", sample_row)
        if len(result) == FINAL30_SCORED_REQUIRED_ROWS and not missing_loaded_fields:
            logger.info("[DB][FINAL30_SCORED][ROUNDTRIP_OK] rows=%s usable=1", len(result))
        return result, used_as_of

    def load_final30_scored_exact(
        self,
        *,
        env: str,
        as_of: date | str,
        strategy: str = "pb1_watchlist_final_scored",
        require_rows: int = FINAL30_SCORED_REQUIRED_ROWS,
        require_scored: bool = True,
        fail_if_missing: bool = False,
    ) -> pd.DataFrame:
        env_n = _norm_env(env)
        as_of_date = to_date(as_of)
        strategy_n = _norm_strategy(strategy) or "pb1_watchlist_final_scored"
        rows, used_as_of = self.load_watchlist_scored(
            env=env_n,
            strategy=strategy_n,
            as_of=as_of_date,
            allow_latest_fallback=False,
            require_exact_rows=require_rows,
            require_scored=require_scored,
            fail_if_missing=fail_if_missing,
        )

        exact_count = len(rows) if used_as_of == as_of_date else 0
        logger.info(
            "[DB][FINAL30_SCORED][EXACT_COUNT] env=%s as_of=%s rows=%s",
            env_n,
            as_of_date.isoformat(),
            exact_count,
        )

        df = pd.DataFrame(list(rows or []))
        if not df.empty:
            if "rank_final30" not in df.columns and "rank" in df.columns:
                df["rank_final30"] = df["rank"]
            if "as_of" not in df.columns:
                df["as_of"] = as_of_date.isoformat()
            else:
                df["as_of"] = df["as_of"].astype(str)
            if "code" in df.columns:
                df["code"] = df["code"].astype(str).str.zfill(6)

            # rank_final30 검증 및 복구
            rank_col = "rank_final30"
            rank_invalid = (
                rank_col not in df.columns
                or df[rank_col].isna().any()
                or df[rank_col].nunique(dropna=True) != len(df)
                or float(df[rank_col].astype(float).min()) <= 0
            ) if rank_col in df.columns else True
            if rank_invalid:
                logger.warning(
                    "[DB][FINAL30_SCORED][RANK_REPAIR_NEEDED] rows=%s rank_col=%s nunique=%s min=%s action=reassign_1_to_n",
                    len(df),
                    rank_col,
                    df[rank_col].nunique(dropna=True) if rank_col in df.columns else None,
                    df[rank_col].min() if rank_col in df.columns else None,
                )
                if "rank" in df.columns:
                    df = df.sort_values("rank", ascending=True)
                elif "score_final" in df.columns:
                    df = df.sort_values("score_final", ascending=False)
                elif "score" in df.columns:
                    df = df.sort_values("score", ascending=False)
                df = df.reset_index(drop=True)
                df["rank_final30"] = range(1, len(df) + 1)
                logger.info(
                    "[DB][FINAL30_SCORED][RANK_REPAIR_DONE] rows=%s rank_final30_min=%s rank_final30_max=%s unique=%s",
                    len(df),
                    df["rank_final30"].min(),
                    df["rank_final30"].max(),
                    df["rank_final30"].nunique(),
                )

        columns = [str(col) for col in df.columns.tolist()]
        # ── meta JSON flatten: DB row의 meta 안 필드를 top-level로 승격 ──────────
        if not df.empty:
            import json as _json

            def _flatten_wl_row(row: dict) -> dict:
                """pb1_watchlist row의 meta JSON 필드를 top-level로 flatten."""
                raw_meta = row.get("meta") or {}
                if isinstance(raw_meta, str):
                    try:
                        raw_meta = _json.loads(raw_meta)
                    except Exception:
                        raw_meta = {}
                meta = raw_meta if isinstance(raw_meta, dict) else {}
                out = dict(meta)
                out.update({
                    "env": row.get("env"),
                    "strategy": row.get("strategy"),
                    "as_of": str(row.get("as_of") or ""),
                    "code": str(row.get("code") or meta.get("code") or "").zfill(6),
                    "rank": row.get("rank"),
                    "rank_final30": meta.get("rank_final30") or row.get("rank"),
                    "score": row.get("score"),
                    "score_final": float(meta.get("score_final") or meta.get("final_score") or row.get("score") or 0.0),
                })
                out["tech_score"] = float(meta.get("tech_score") or meta.get("score_tech") or 0.0)
                out["rs_percentile"] = float(meta.get("rs_percentile") or meta.get("rs_pctile") or meta.get("rs_score") or 0.0)
                out["breakout_score"] = float(meta.get("breakout_score") or 0.0)
                out["pullback_score"] = float(meta.get("pullback_score") or 0.0)
                out["momentum_score"] = float(meta.get("momentum_score") or 0.0)
                out["entry_style_selected"] = meta.get("entry_style_selected") or out.get("entry_style_selected")
                out["ma20"] = meta.get("ma20")
                out["ma50"] = meta.get("ma50")
                out["ma150"] = meta.get("ma150")
                out["close"] = meta.get("close") or meta.get("last_close")
                out["atr_pct"] = float(meta.get("atr_pct") or 0.0)
                out["reasons"] = meta.get("reasons") or []
                out["filters_passed"] = meta.get("filters_passed") or []
                out["filters_failed"] = meta.get("filters_failed") or []
                out["meta"] = meta
                return out

            flattened = [_flatten_wl_row(r) for r in df.to_dict(orient="records")]
            df = pd.DataFrame(flattened)
            # entry style loader 방어 보정 (DB 과거 row 대응)
            _valid_styles = {"BREAKOUT", "PULLBACK", "MOMENTUM"}
            _invalid_count_before = 0
            if "entry_style_selected" in df.columns:
                def _norm_style_val(v: Any) -> str:
                    raw = str(v or "").strip().upper()
                    _aliases = {
                        "BREAK": "BREAKOUT", "BO": "BREAKOUT", "ENTRY_BREAKOUT": "BREAKOUT",
                        "PULL": "PULLBACK", "PB": "PULLBACK", "ENTRY_PULLBACK": "PULLBACK",
                        "MOMO": "MOMENTUM", "MOM": "MOMENTUM", "ENTRY_MOMENTUM": "MOMENTUM",
                        "MOMENTUM_CONTINUATION": "MOMENTUM",
                    }
                    return _aliases.get(raw, raw)

                _styles = df["entry_style_selected"].apply(_norm_style_val)
                _invalid_mask = ~_styles.isin(_valid_styles)
                _invalid_count_before = int(_invalid_mask.sum())
                if _invalid_count_before > 0:
                    # 스코어 기반 추론으로 보정
                    def _infer_style(row: "pd.Series") -> str:
                        bs = float(row.get("breakout_score") or 0.0)
                        ps = float(row.get("pullback_score") or 0.0)
                        ms = float(row.get("momentum_score") or 0.0)
                        if max(bs, ps, ms) <= 0:
                            return "MOMENTUM"
                        pri = {"MOMENTUM": 3, "PULLBACK": 2, "BREAKOUT": 1}
                        return sorted({"BREAKOUT": bs, "PULLBACK": ps, "MOMENTUM": ms}.items(),
                                       key=lambda kv: (kv[1], pri[kv[0]]), reverse=True)[0][0]

                    df.loc[_invalid_mask, "entry_style_selected"] = df[_invalid_mask].apply(_infer_style, axis=1)
                    logger.warning(
                        "[DB][FINAL30_SCORED][LOAD_SANITIZE] rows=%s invalid_before=%s invalid_after=0",
                        len(df),
                        _invalid_count_before,
                    )
            if "code" in df.columns:
                df["code"] = df["code"].astype(str).str.zfill(6)
        # ─────────────────────────────────────────────────────────────────────
        columns = [str(col) for col in df.columns.tolist()]
        missing_critical_fields = [
            field
            for field in CRITICAL_SCORED_COLS
            if field not in set(columns)
        ]
        contract_ok = int(len(df) == int(require_rows) and not missing_critical_fields)
        usable = int(contract_ok == 1)
        logger.info(
            "[DB][FINAL30_SCORED][LOAD_VERIFY] rows=%s cols=%s",
            len(df),
            columns,
        )
        logger.info(
            "[DB][FINAL30_SCORED][LOAD_RESULT] requested_strategy=%s actual_source=%s source_name=%s rows=%s is_scored=%s contract_ok=%s usable=%s missing_critical_fields=%s fallback_used=%s critical=%s",
            strategy_n,
            strategy_n if not df.empty else "none",
            "db_pb1_watchlist_final_scored" if not df.empty else "none",
            len(df),
            int(not missing_critical_fields),
            contract_ok,
            usable,
            missing_critical_fields,
            0,
            1,
        )

        if fail_if_missing and df.empty:
            raise ScoredWatchlistNotFoundError(
                "scored_final30_missing",
                expected_strategy="pb1_watchlist_final_scored",
                actual_strategy=strategy_n,
                rows=0,
                missing_cols=CRITICAL_SCORED_COLS,
            )
        if fail_if_missing and len(df) != int(require_rows):
            raise ScoredWatchlistInvalidError(
                "rows_not_30",
                expected_strategy="pb1_watchlist_final_scored",
                actual_strategy=strategy_n,
                rows=len(df),
                missing_cols=missing_critical_fields,
            )
        if fail_if_missing and missing_critical_fields:
            raise ScoredWatchlistInvalidError(
                "required_scored_cols_missing",
                expected_strategy="pb1_watchlist_final_scored",
                actual_strategy=strategy_n,
                rows=len(df),
                missing_cols=missing_critical_fields,
            )
        return df
    
    def get_latest_watchlist_date(
        self,
        *,
        env: str,
        strategy: str,
    ) -> Optional[date]:
        """가장 최근 watchlist의 as_of 날짜 반환."""
        schema = self._schema
        env_n = _norm_env(env)
        strategy_n = _norm_strategy(strategy)
        with self.engine.connect() as conn:
            stmt = (
                select(func.max(schema.pb1_watchlist.c.as_of))
                .where(
                    and_(
                        schema.pb1_watchlist.c.env == env_n,
                        schema.pb1_watchlist.c.strategy == strategy_n,
                    )
                )
            )
            result = conn.execute(stmt).scalar()
        return result


def load_watchlist_scored(
    engine: Engine,
    *,
    env: str,
    strategy: str,
    as_of: date | str,
    allow_latest_fallback: bool = True,
    ttl_days: int = 7,
    max_back_days: int = 3,
    require_exact_rows: int | None = None,
    require_scored: bool = False,
    fail_if_missing: bool = False,
) -> tuple[List[Dict[str, Any]], date | None]:
    repo = WatchlistRepo(engine)
    return repo.load_watchlist_scored(
        env=env,
        strategy=strategy,
        as_of=as_of,
        allow_latest_fallback=allow_latest_fallback,
        ttl_days=ttl_days,
        max_back_days=max_back_days,
        require_exact_rows=require_exact_rows,
        require_scored=require_scored,
        fail_if_missing=fail_if_missing,
    )


def load_final30_scored_exact(
    engine: Engine,
    *,
    env: str,
    as_of: date | str,
    strategy: str = "pb1_watchlist_final_scored",
    require_rows: int = FINAL30_SCORED_REQUIRED_ROWS,
    require_scored: bool = True,
    fail_if_missing: bool = False,
) -> pd.DataFrame:
    repo = WatchlistRepo(engine)
    return repo.load_final30_scored_exact(
        env=env,
        as_of=as_of,
        strategy=strategy,
        require_rows=require_rows,
        require_scored=require_scored,
        fail_if_missing=fail_if_missing,
    )


def load_final30_scored_db_only(
    engine: Engine,
    *,
    env: str,
    as_of: date | str,
    strategy: str = "pb1_watchlist_final_scored",
    require_exact_rows: int = 30,
    fail_if_missing: bool = True,
) -> pd.DataFrame:
    env_n = _norm_env(env)
    as_of_date = to_date(as_of)
    strategy_n = _norm_strategy(strategy) or "pb1_watchlist_final_scored"
    logger.info(
        "[DB][FINAL30_SCORED][LOAD_START] env=%s as_of=%s strategy=%s strict=1",
        env_n,
        as_of_date.isoformat(),
        strategy_n,
    )

    repo = WatchlistRepo(engine)
    df = repo.load_final30_scored_exact(
        env=env_n,
        as_of=as_of_date,
        strategy=strategy_n,
        require_rows=require_exact_rows,
        require_scored=True,
        fail_if_missing=fail_if_missing,
    )

    cols = [str(col) for col in df.columns.tolist()]
    logger.info("[DB][FINAL30_SCORED][LOAD_VERIFY] rows=%s cols=%s", len(df), cols)

    required_cols = list(FINAL30_SCORED_DB_CONTRACT_FIELDS)
    missing_cols = [col for col in required_cols if col not in set(cols)]
    logger.info("[DB][FINAL30_SCORED][LOAD_VERIFY_MISSING] missing=%s", missing_cols)

    if df.empty:
        logger.error(
            "[DB][FINAL30_SCORED][LOAD_RESULT] requested_strategy=%s actual_source=none source_name=none rows=0 contract_ok=0 fallback_used=0 critical=1 reason=scored_final30_missing",
            strategy_n,
        )
        if fail_if_missing:
            raise ScoredWatchlistNotFoundError(
                "scored_final30_missing",
                expected_strategy="pb1_watchlist_final_scored",
                actual_strategy="none",
                rows=0,
                missing_cols=required_cols,
            )
        return df

    if len(df) != int(require_exact_rows):
        logger.error(
            "[DB][FINAL30_SCORED][LOAD_RESULT] requested_strategy=%s actual_source=%s source_name=db_pb1_watchlist_final_scored rows=%s contract_ok=0 fallback_used=0 critical=1 reason=rows_not_30",
            strategy_n,
            strategy_n,
            len(df),
        )
        raise ScoredWatchlistInvalidError(
            "rows_not_30",
            expected_strategy="pb1_watchlist_final_scored",
            actual_strategy=strategy_n,
            rows=len(df),
            missing_cols=missing_cols,
        )

    if missing_cols:
        logger.error(
            "[DB][FINAL30_SCORED][LOAD_RESULT] requested_strategy=%s actual_source=%s source_name=db_pb1_watchlist_final_scored rows=%s contract_ok=0 fallback_used=0 critical=1 reason=required_scored_cols_missing",
            strategy_n,
            strategy_n,
            len(df),
        )
        raise ScoredWatchlistInvalidError(
            "required_scored_cols_missing",
            expected_strategy="pb1_watchlist_final_scored",
            actual_strategy=strategy_n,
            rows=len(df),
            missing_cols=missing_cols,
        )

    logger.info(
        "[DB][FINAL30_SCORED][LOAD_RESULT] requested_strategy=%s actual_source=%s source_name=db_pb1_watchlist_final_scored rows=%s contract_ok=1 fallback_used=0 critical=1",
        strategy_n,
        strategy_n,
        len(df),
    )
    return df



def load_exact_final30_scored(
    engine: Engine,
    *,
    env: str,
    as_of: date | str,
    strategy: str = "pb1_watchlist_final_scored",
) -> list[dict]:
    """Load exact final30 rows for trade fallback; fail closed unless rows are 1..30."""
    import concurrent.futures
    timeout = float(os.getenv("KR_DB_LOAD_FINAL30_TIMEOUT_SEC", "15"))
    def _load_df():
        return load_final30_scored_db_only(
            engine, env=env, as_of=as_of, strategy=strategy, require_exact_rows=30, fail_if_missing=True
        )
    ex = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    fut = ex.submit(_load_df)
    try:
        df = fut.result(timeout=timeout)
    except concurrent.futures.TimeoutError:
        ex.shutdown(wait=False, cancel_futures=True)
        logger.error("[DB][FINAL30_SCORED][LOAD_TIMEOUT] env=%s as_of=%s strategy=%s timeout_sec=%s", env, as_of, strategy, timeout)
        raise TimeoutError("KR_DB_LOAD_FINAL30_TIMEOUT")
    except Exception as exc:
        logger.exception("[DB][FINAL30_EXACT][LOAD_FAIL] env=%s as_of=%s strategy=%s err=%s", env, as_of, strategy, exc)
        return []
    finally:
        try:
            ex.shutdown(wait=False, cancel_futures=True)
        except Exception:
            pass
    rows = [dict(r or {}) for r in df.to_dict(orient="records")]
    ranks = []
    for r in rows:
        try:
            ranks.append(int(float(r.get("rank_final30") or 0)))
        except Exception:
            ranks.append(0)
    rank_ok = len(rows) == 30 and ranks == list(range(1, 31))
    logger.info(
        "[DB][FINAL30_EXACT][LOAD] env=%s as_of=%s strategy=%s rows=%s rank_min=%s rank_max=%s unique=%s rank_ok=%s",
        env, as_of, strategy, len(rows), min(ranks) if ranks else None, max(ranks) if ranks else None, len(set(ranks)), int(rank_ok),
    )
    if not rank_ok:
        logger.error("[DB][FINAL30_EXACT][CONTRACT_FAIL] env=%s as_of=%s strategy=%s rows=%s ranks=%s", env, as_of, strategy, len(rows), ranks)
        return []
    return rows

def verify_final30_scored_contract(
    engine: Engine,
    *,
    env: str,
    as_of: date | str,
    strategy: str = "pb1_watchlist_final_scored",
    allow_latest_fallback: bool = False,
    ttl_days: int = 7,
    max_back_days: int = 3,
    expected_rows: int = FINAL30_SCORED_REQUIRED_ROWS,
    log_result: bool = True,
) -> Dict[str, Any]:
    repo = WatchlistRepo(engine)
    return repo.verify_watchlist_scored_contract(
        env=env,
        as_of=as_of,
        strategy=strategy,
        allow_latest_fallback=allow_latest_fallback,
        ttl_days=ttl_days,
        max_back_days=max_back_days,
        expected_rows=expected_rows,
        log_result=log_result,
    )


# ========================================
# Derived Minervini Repository
# ========================================

class DerivedMinerviniRepo:
    """Daily Minervini/PB1 derived feature snapshots."""

    def __init__(self, engine: Engine):
        self.engine = engine
        self._schema = schema_for_engine(engine)

    def upsert_rows(self, *, env: str, rows: list[dict]) -> int:
        if not rows:
            return 0
        schema = self._schema
        env_n = _norm_env(env)
        normalized_rows = []
        for row in rows:
            payload = dict(row)
            payload["env"] = env_n
            normalized_rows.append(payload)
        with self.engine.begin() as conn:
            if conn.dialect.name == "postgresql":
                stmt = pg_insert(schema.derived_minervini).values(normalized_rows)
                update_cols = {
                    col.name: getattr(stmt.excluded, col.name)
                    for col in schema.derived_minervini.c
                    if col.name not in {"env", "symbol", "as_of", "created_at"}
                }
                stmt = stmt.on_conflict_do_update(
                    index_elements=[
                        schema.derived_minervini.c.env,
                        schema.derived_minervini.c.symbol,
                        schema.derived_minervini.c.as_of,
                    ],
                    set_=update_cols,
                )
                conn.execute(stmt)
            else:
                for payload in normalized_rows:
                    try:
                        conn.execute(sa.insert(schema.derived_minervini).values(**payload))
                    except IntegrityError:
                        where_clause = and_(
                            schema.derived_minervini.c.env == payload["env"],
                            schema.derived_minervini.c.symbol == payload["symbol"],
                            schema.derived_minervini.c.as_of == payload["as_of"],
                        )
                        update_cols = {k: v for k, v in payload.items() if k not in {"env", "symbol", "as_of"}}
                        conn.execute(sa.update(schema.derived_minervini).where(where_clause).values(**update_cols))
        return len(normalized_rows)

    @staticmethod
    def _to_float(value: object, default: float | None = None) -> float | None:
        out = safe_nullable_float(value)
        if out is None:
            return default
        return out

    def _normalize_derived_row(self, row: dict) -> dict:
        """Guarantee watchlist-facing score fields exist and are numeric."""
        out = dict(row)
        features = out.get("features_json") if isinstance(out.get("features_json"), dict) else {}
        entry_scores = features.get("entry_scores") if isinstance(features, dict) else {}
        if not isinstance(entry_scores, dict):
            entry_scores = {}
        entry_component = features.get("entry_component") if isinstance(features.get("entry_component"), dict) else {}

        rs_percentile = self._to_float(out.get("rs_percentile"))
        out["rs_percentile"] = rs_percentile
        out["rs_score"] = self._to_float(out.get("rs_score"), rs_percentile)

        # Backward-compat: keep vcp_score/trend_score if only in features_json payload.
        out["vcp_score"] = self._to_float(out.get("vcp_score"), self._to_float(features.get("vcp_score")))
        out["trend_score"] = self._to_float(out.get("trend_score"), self._to_float(entry_scores.get("trend_score")))
        out["breakout_score"] = self._to_float(out.get("breakout_score"), self._to_float(entry_scores.get("breakout_score")))
        out["pullback_score"] = self._to_float(out.get("pullback_score"), self._to_float(entry_scores.get("pullback_score")))
        out["momentum_score"] = self._to_float(out.get("momentum_score"), self._to_float(entry_scores.get("momentum_score")))
        out["entry_style_selected"] = out.get("entry_style_selected") or features.get("entry_style_selected") or entry_component.get("selected")
        return out

    def load_for_as_of(self, *, env: str, as_of: date, symbols: list[str] | None = None) -> list[dict]:
        schema = self._schema
        env_n = _norm_env(env)
        stmt = select(schema.derived_minervini).where(
            and_(
                schema.derived_minervini.c.env == env_n,
                schema.derived_minervini.c.as_of == to_date(as_of),
            )
        )
        if symbols:
            stmt = stmt.where(schema.derived_minervini.c.symbol.in_(symbols))
        last_exc = None
        for attempt in (1, 2):
            try:
                with self.engine.connect() as conn:
                    rows = conn.execute(stmt).mappings().all()
                return [self._normalize_derived_row(dict(row)) for row in rows]
            except Exception as exc:
                last_exc = exc
                reason = str(exc)
                if "EDBHANDLEREXITED" not in reason and "connection to database closed" not in reason.lower():
                    raise
                try:
                    self.engine.dispose()
                except Exception:
                    pass
                if attempt == 1:
                    continue
                logger.warning(
                    "[DB][DERIVED][LOAD_FAIL_SOFT] reason=EDBHANDLEREXITED action=use_existing_final30_payload"
                )
                return []
        if last_exc is not None:
            raise last_exc
        return []

    def count_as_of(self, *, env: str, as_of: date) -> int:
        schema = self._schema
        env_n = _norm_env(env)
        stmt = select(func.count()).select_from(schema.derived_minervini).where(
            and_(
                schema.derived_minervini.c.env == env_n,
                schema.derived_minervini.c.as_of == to_date(as_of),
            )
        )
        with self.engine.connect() as conn:
            return int(conn.execute(stmt).scalar() or 0)
    
    def get_latest_as_of(self, *, env: str, requested_as_of: date, ttl_days: int = 7) -> date | None:
        """
        주어진 as_of 이하의 최신 derived as_of를 찾는다.
        
        Args:
            requested_as_of: 요청된 as_of (이 날짜 이하)
            ttl_days: 최대 허용 일수 (기본 7일)
        
        Returns:
            최신 as_of 또는 None (ttl 초과 시)
        
        Examples:
            >>> # 2026-02-10 요청했는데 없으면, 2026-02-09 찾기
            >>> repo.get_latest_as_of(requested_as_of=date(2026, 2, 10))
            date(2026, 2, 9)
        """
        schema = self._schema
        env_n = _norm_env(env)
        requested_date = to_date(requested_as_of)
        
        # 최신 as_of 찾기 (requested_as_of 이하)
        stmt = (
            select(func.max(schema.derived_minervini.c.as_of))
            .where(
                and_(
                    schema.derived_minervini.c.env == env_n,
                    schema.derived_minervini.c.as_of <= requested_date,
                )
            )
        )
        
        with self.engine.connect() as conn:
            latest_as_of = conn.execute(stmt).scalar()
        
        if not latest_as_of:
            logger.warning(
                "[DERIVED][FALLBACK][NOT_FOUND] requested=%s no_data",
                requested_date.isoformat(),
            )
            return None
        
        # TTL 체크
        age_days = (requested_date - latest_as_of).days
        
        if age_days > ttl_days:
            logger.warning(
                "[DERIVED][FALLBACK][TTL_EXCEEDED] requested=%s latest=%s age=%d ttl=%d",
                requested_date.isoformat(),
                latest_as_of.isoformat(),
                age_days,
                ttl_days,
            )
            return None
        
        logger.info(
            "[DERIVED][FALLBACK][OK] requested=%s latest=%s age=%d",
            requested_date.isoformat(),
            latest_as_of.isoformat(),
            age_days,
        )
        
        return latest_as_of
    
    def load_for_as_of_with_fallback(
        self,
        *,
        env: str,
        as_of: date,
        symbols: list[str] | None = None,
        ttl_days: int = 7,
    ) -> tuple[list[dict], date | None]:
        """
        as_of로 derived를 로드하되, 없으면 fallback to 최신 available.
        
        Args:
            as_of: 요청 날짜
            symbols: 종목 필터 (옵션)
            ttl_days: fallback TTL (기본 7일)
        
        Returns:
            (rows, actual_as_of): 로드된 데이터와 실제 사용된 as_of
        
        Examples:
            >>> # 2026-02-10 요청 -> 없으면 2026-02-09로 fallback
            >>> rows, actual = repo.load_for_as_of_with_fallback(
            ...     as_of=date(2026, 2, 10)
            ... )
            >>> actual  # date(2026, 2, 9)
        """
        # 먼저 요청된 as_of로 시도
        rows = self.load_for_as_of(env=env, as_of=as_of, symbols=symbols)
        
        if rows:
            logger.debug(
                "[DERIVED][LOAD][DIRECT] as_of=%s count=%d",
                as_of.isoformat(),
                len(rows),
            )
            return rows, as_of
        
        # 없으면 fallback 시도
        logger.info(
            "[DERIVED][LOAD][FALLBACK_START] requested=%s reason=empty",
            as_of.isoformat(),
        )
        
        fallback_as_of = self.get_latest_as_of(env=env, requested_as_of=as_of, ttl_days=ttl_days)
        
        if not fallback_as_of:
            logger.warning(
                "[DERIVED][LOAD][FALLBACK_FAIL] requested=%s reason=no_valid_fallback",
                as_of.isoformat(),
            )
            return [], None
        
        # fallback으로 재로드
        rows = self.load_for_as_of(env=env, as_of=fallback_as_of, symbols=symbols)
        
        logger.info(
            "[DERIVED][LOAD][FALLBACK_SUCCESS] requested=%s fallback=%s count=%d",
            as_of.isoformat(),
            fallback_as_of.isoformat(),
            len(rows),
        )
        
        return rows, fallback_as_of
    
    def load_derived(
        self,
        *,
        env: str,
        as_of: str | date,
        symbols: list[str] | None = None,
        allow_fallback: bool = False,
        ttl_days: int = 7,
    ) -> list[dict]:
        """
        Minervini derived 데이터를 로드한다.
        
        이 메서드는 watchlist_builder.py와 prep_runner.py에서 호출되는
        호환 API다.
        
        Args:
            env: 환경 (prep, live 등)
            as_of: 요청 날짜 (str 또는 date)
            symbols: 종목 필터 (옵션, None이면 전체)
            allow_fallback: True면 해당 날짜에 없을 때 최근 TTL 내 데이터로 fallback
            ttl_days: fallback 허용 최대 일수
        
        Returns:
            list[dict]: Minervini 점수 row 목록
                각 row는 최소한 다음 필드를 포함:
                - symbol: 종목 코드
                - as_of: 날짜
                - rs_percentile, rs_score, vcp_score, trend_score
                - (가능하면) breakout_score, pullback_score, momentum_score
        
        Examples:
            >>> # 정확한 날짜로만 로드
            >>> rows = repo.load_derived(env="prep", as_of="2026-03-07", allow_fallback=False)
            >>> len(rows)  # 196 또는 0
            
            >>> # fallback 허용
            >>> rows = repo.load_derived(env="prep", as_of="2026-03-08", allow_fallback=True, ttl_days=7)
            >>> # 2026-03-08이 없으면 최근 7일 내 최신 데이터 반환
        """
        as_of_date = to_date(as_of)
        
        if allow_fallback:
            rows, actual_as_of = self.load_for_as_of_with_fallback(
                env=env,
                as_of=as_of_date,
                symbols=symbols,
                ttl_days=ttl_days,
            )
            
            if rows:
                rows = [self._normalize_derived_row(r) for r in rows]
                rs_nonzero = sum(1 for r in rows if (r.get("rs_percentile") or 0) > 0 or (r.get("rs_score") or 0) > 0)
                vcp_nonzero = sum(1 for r in rows if (r.get("vcp_score") or 0) > 0)
                trend_nonzero = sum(1 for r in rows if (r.get("trend_score") or 0) > 0)
                breakout_nonzero = sum(1 for r in rows if (r.get("breakout_score") or 0) > 0)
                pullback_nonzero = sum(1 for r in rows if (r.get("pullback_score") or 0) > 0)
                momentum_nonzero = sum(1 for r in rows if (r.get("momentum_score") or 0) > 0)
                includes_breakout = int(any("breakout_score" in r for r in rows))
                includes_pullback = int(any("pullback_score" in r for r in rows))
                includes_momentum = int(any("momentum_score" in r for r in rows))

                logger.info(
                    "[DERIVED][LOAD][FIELDS] includes_breakout=%d includes_pullback=%d includes_momentum=%d",
                    includes_breakout,
                    includes_pullback,
                    includes_momentum,
                )
                
                logger.info(
                    "[DERIVED][LOAD] env=%s requested_as_of=%s actual_as_of=%s rows=%d fallback=%d rs_nonzero=%d vcp_nonzero=%d trend_nonzero=%d breakout_nonzero=%d pullback_nonzero=%d momentum_nonzero=%d",
                    env,
                    as_of_date.isoformat(),
                    actual_as_of.isoformat() if actual_as_of else "None",
                    len(rows),
                    1 if actual_as_of != as_of_date else 0,
                    rs_nonzero,
                    vcp_nonzero,
                    trend_nonzero,
                    breakout_nonzero,
                    pullback_nonzero,
                    momentum_nonzero,
                )
            else:
                logger.warning(
                    "[DERIVED][LOAD][EMPTY] env=%s requested_as_of=%s fallback=%d",
                    env,
                    as_of_date.isoformat(),
                    1,
                )
            
            return rows
        else:
            # Strict mode: 정확한 as_of만 허용
            rows = self.load_for_as_of(env=env, as_of=as_of_date, symbols=symbols)
            
            if rows:
                rows = [self._normalize_derived_row(r) for r in rows]
                rs_nonzero = sum(1 for r in rows if (r.get("rs_percentile") or 0) > 0 or (r.get("rs_score") or 0) > 0)
                vcp_nonzero = sum(1 for r in rows if (r.get("vcp_score") or 0) > 0)
                trend_nonzero = sum(1 for r in rows if (r.get("trend_score") or 0) > 0)
                breakout_nonzero = sum(1 for r in rows if (r.get("breakout_score") or 0) > 0)
                pullback_nonzero = sum(1 for r in rows if (r.get("pullback_score") or 0) > 0)
                momentum_nonzero = sum(1 for r in rows if (r.get("momentum_score") or 0) > 0)
                includes_breakout = int(any("breakout_score" in r for r in rows))
                includes_pullback = int(any("pullback_score" in r for r in rows))
                includes_momentum = int(any("momentum_score" in r for r in rows))

                logger.info(
                    "[DERIVED][LOAD][FIELDS] includes_breakout=%d includes_pullback=%d includes_momentum=%d",
                    includes_breakout,
                    includes_pullback,
                    includes_momentum,
                )
                
                logger.info(
                    "[DERIVED][LOAD] env=%s requested_as_of=%s actual_as_of=%s rows=%d fallback=0 rs_nonzero=%d vcp_nonzero=%d trend_nonzero=%d breakout_nonzero=%d pullback_nonzero=%d momentum_nonzero=%d",
                    env,
                    as_of_date.isoformat(),
                    as_of_date.isoformat(),
                    len(rows),
                    rs_nonzero,
                    vcp_nonzero,
                    trend_nonzero,
                    breakout_nonzero,
                    pullback_nonzero,
                    momentum_nonzero,
                )
            else:
                logger.warning(
                    "[DERIVED][LOAD][EMPTY] env=%s requested_as_of=%s fallback=0",
                    env,
                    as_of_date.isoformat(),
                )
            
            return rows
    
    def find_latest_available_asof(
        self,
        *,
        env: str,
        target_as_of: date,
        max_back_days: int = 3,
        ttl_days: int = 7,
    ) -> date | None:
        """
        전일 derived 없을 때 fallback as_of 찾기 (우선순위 탐색).
        
        로직:
        1. target_as_of부터 역순으로 max_back_days까지 순차 조회
           (target, target-1, target-2, ..., target-max_back_days)
        2. 없으면 ttl_days 범위 내에서 가장 최신 as_of 반환
        3. 그것도 없으면 None
        
        Args:
            target_as_of: 목표 as_of (전일)
            max_back_days: 우선 탐색 범위 (기본 3일)
            ttl_days: 최대 허용 일수 (기본 7일)
        
        Returns:
            fallback_as_of | None
        
        Examples:
            >>> # 2026-02-10 요청 -> 없으면 2026-02-09, 2026-02-08, 2026-02-07 순으로 확인
            >>> # 그것도 없으면 ttl_days(7일) 범위 내 최신 반환
            >>> repo.find_latest_available_asof(
            ...     target_as_of=date(2026, 2, 10),
            ...     max_back_days=3,
            ...     ttl_days=7,
            ... )
            date(2026, 2, 9)  # 또는 2026-02-08, 2026-02-07, ...
        """
        schema = self._schema
        env_n = _norm_env(env)
        target_date = to_date(target_as_of)
        
        # Step 1: 우선순위 탐색 (target, target-1, target-2, ..., target-max_back_days)
        for i in range(max_back_days + 1):
            candidate_date = target_date - timedelta(days=i)
            
            stmt = select(func.count()).select_from(schema.derived_minervini).where(
                and_(
                    schema.derived_minervini.c.env == env_n,
                    schema.derived_minervini.c.as_of == candidate_date,
                )
            )
            
            with self.engine.connect() as conn:
                count = int(conn.execute(stmt).scalar() or 0)
            
            if count > 0:
                logger.info(
                    "[DERIVED][FALLBACK][PRIORITY_FOUND] target=%s found=%s offset=%d count=%d",
                    target_date.isoformat(),
                    candidate_date.isoformat(),
                    i,
                    count,
                )
                return candidate_date
        
        # Step 2: 우선순위 탐색 실패 -> ttl 범위 내 최신 검색
        logger.info(
            "[DERIVED][FALLBACK][PRIORITY_MISS] target=%s max_back_days=%d -> trying ttl=%d",
            target_date.isoformat(),
            max_back_days,
            ttl_days,
        )
        
        min_date = target_date - timedelta(days=ttl_days)
        stmt = (
            select(func.max(schema.derived_minervini.c.as_of))
            .where(
                and_(
                    schema.derived_minervini.c.env == env_n,
                    schema.derived_minervini.c.as_of >= min_date,
                    schema.derived_minervini.c.as_of <= target_date,
                )
            )
        )
        
        with self.engine.connect() as conn:
            latest_as_of = conn.execute(stmt).scalar()
        
        if not latest_as_of:
            logger.warning(
                "[DERIVED][FALLBACK][NOT_FOUND] target=%s max_back_days=%d ttl_days=%d",
                target_date.isoformat(),
                max_back_days,
                ttl_days,
            )
            return None
        
        age_days = (target_date - latest_as_of).days
        
        logger.info(
            "[DERIVED][FALLBACK][TTL_FOUND] target=%s fallback=%s age=%d ttl=%d",
            target_date.isoformat(),
            latest_as_of.isoformat(),
            age_days,
            ttl_days,
        )
        
        return latest_as_of


class DerivedFlowRepo:
    """Daily flow feature snapshots used by watchlist/prep diagnostics."""

    def __init__(self, engine: Engine):
        self.engine = engine
        self._schema = schema_for_engine(engine)

    def upsert_rows(self, *, env: str, rows: list[dict]) -> int:
        if not rows:
            return 0
        schema = self._schema
        env_n = _norm_env(env)
        normalized_rows = []
        for row in rows:
            payload = dict(row)
            payload["env"] = env_n
            normalized_rows.append(payload)

        with self.engine.begin() as conn:
            if conn.dialect.name == "postgresql":
                stmt = pg_insert(schema.derived_flow).values(normalized_rows)
                update_cols = {
                    col.name: getattr(stmt.excluded, col.name)
                    for col in schema.derived_flow.c
                    if col.name not in {"env", "as_of", "symbol", "created_at"}
                }
                stmt = stmt.on_conflict_do_update(
                    index_elements=[
                        schema.derived_flow.c.env,
                        schema.derived_flow.c.as_of,
                        schema.derived_flow.c.symbol,
                    ],
                    set_=update_cols,
                )
                conn.execute(stmt)
            else:
                for payload in normalized_rows:
                    try:
                        conn.execute(sa.insert(schema.derived_flow).values(**payload))
                    except IntegrityError:
                        where_clause = and_(
                            schema.derived_flow.c.env == payload["env"],
                            schema.derived_flow.c.as_of == payload["as_of"],
                            schema.derived_flow.c.symbol == payload["symbol"],
                        )
                        update_cols = {k: v for k, v in payload.items() if k not in {"env", "as_of", "symbol"}}
                        conn.execute(sa.update(schema.derived_flow).where(where_clause).values(**update_cols))
        return len(normalized_rows)

    def count_as_of(self, *, env: str, as_of: date) -> int:
        schema = self._schema
        env_n = _norm_env(env)
        stmt = select(func.count()).select_from(schema.derived_flow).where(
            and_(
                schema.derived_flow.c.env == env_n,
                schema.derived_flow.c.as_of == to_date(as_of),
            )
        )
        with self.engine.connect() as conn:
            return int(conn.execute(stmt).scalar() or 0)

    def load_for_as_of(self, *, env: str, as_of: date, symbols: list[str] | None = None) -> list[dict]:
        schema = self._schema
        env_n = _norm_env(env)
        stmt = select(schema.derived_flow).where(
            and_(
                schema.derived_flow.c.env == env_n,
                schema.derived_flow.c.as_of == to_date(as_of),
            )
        )
        if symbols:
            stmt = stmt.where(schema.derived_flow.c.symbol.in_(symbols))
        with self.engine.connect() as conn:
            rows = conn.execute(stmt).mappings().all()
        return [dict(row) for row in rows]


def save_watchlist(
    engine: Engine,
    *,
    env: str,
    strategy: str,
    as_of: date,
    members: List[Dict[str, Any]],
) -> None:
    """Standalone save_watchlist function."""
    if _norm_strategy(strategy) == "pb1_watchlist_final_scored":
        save_pb1_watchlist_rows(
            engine,
            env=env,
            strategy="pb1_watchlist_final_scored",
            as_of=as_of,
            rows=members,
        )
        return

    save_pb1_watchlist_rows(
        engine,
        env=env,
        strategy=strategy,
        as_of=as_of,
        rows=members,
    )


def load_watchlist(
    engine: Engine,
    *,
    env: str,
    strategy: str,
    as_of: date,
    allow_latest_fallback: bool = True,
    ttl_days: int = 7,
    max_back_days: int = 3,
) -> tuple[List[Dict[str, Any]], date | None]:
    """Standalone load_watchlist function."""
    repo = WatchlistRepo(engine)
    return repo.load_watchlist(
        env=env,
        strategy=strategy,
        as_of=as_of,
        allow_latest_fallback=allow_latest_fallback,
        ttl_days=ttl_days,
        max_back_days=max_back_days,
    )


# ========================================
# OHLCV Helper Functions
# ========================================

def get_ohlcv_last_date(engine: Engine, stock_code: str) -> Optional[date]:
    """
    주어진 종목의 DB에 저장된 OHLCV 마지막 날짜를 조회.
    
    Args:
        engine: DB 엔진
        stock_code: 종목코드
    
    Returns:
        마지막 날짜 또는 None
    """
    schema = schema_for_engine(engine)
    with engine.connect() as conn:
        stmt = (
            select(func.max(schema.price_daily.c.date))
            .where(schema.price_daily.c.code == stock_code)
        )
        result = conn.execute(stmt).scalar()
    return result


# ========================================
# Job Checkpoint Functions
# ========================================

def load_job_checkpoint(engine: Engine, job_key: str) -> Optional[Dict[str, Any]]:
    """
    체크포인트 로드.
    
    Args:
        engine: DB 엔진
        job_key: 작업 키
    
    Returns:
        payload dict 또는 None
    """
    schema = schema_for_engine(engine)
    with engine.connect() as conn:
        stmt = select(schema.job_checkpoints).where(
            schema.job_checkpoints.c.job_key == job_key
        )
        row = conn.execute(stmt).fetchone()
        if row:
            return dict(row.payload) if row.payload else {}
    return None


def save_job_checkpoint(engine: Engine, job_key: str, payload: Dict[str, Any]) -> None:
    """
    체크포인트 저장 (upsert).
    
    Args:
        engine: DB 엔진
        job_key: 작업 키
        payload: 저장할 상태 정보
    """
    schema = schema_for_engine(engine)
    with engine.begin() as conn:
        values = {
            "job_key": job_key,
            "updated_ts": datetime.utcnow(),
            "payload": payload,
        }
        if conn.dialect.name == "postgresql":
            stmt = pg_insert(schema.job_checkpoints).values(**values).on_conflict_do_update(
                index_elements=["job_key"],
                set_={"updated_ts": values["updated_ts"], "payload": values["payload"]}
            )
            conn.execute(stmt)
        else:
            # Fallback for non-PostgreSQL
            try:
                conn.execute(sa.insert(schema.job_checkpoints).values(**values))
            except IntegrityError:
                conn.execute(
                    sa.update(schema.job_checkpoints)
                    .where(schema.job_checkpoints.c.job_key == job_key)
                    .values(updated_ts=values["updated_ts"], payload=values["payload"])
                )


# ========================================
# Institutional Decision Tracking Repos
# ========================================

class WatchlistSnapshotRepo:
    """Final 30 선정 이유 스냅샷 저장/조회."""
    
    def __init__(self, engine: Engine):
        self.engine = engine
    
    def save_snapshot(
        self,
        *,
        as_of: date,
        final30: List[Dict[str, Any]],
    ) -> None:
        """
        Final 30 스냅샷 저장.
        
        Args:
            as_of: 기준일
            final30: Final 30 종목 리스트 (각 항목에 code, name, rank, tech_score, flow_score, final_score, reasons 포함)
        """
        as_of = to_date(as_of)
        
        logger.info("[WATCHLIST_SNAPSHOT][SAVE] as_of=%s count=%s", as_of, len(final30))
        
        with self.engine.begin() as conn:
            # 기존 데이터 삭제 (같은 날짜)
            conn.execute(
                sa.text("DELETE FROM watchlist_snapshot WHERE as_of = :as_of"),
                {"as_of": as_of}
            )
            
            # 새 데이터 삽입
            for item in final30:
                conn.execute(
                    sa.text("""
                        INSERT INTO watchlist_snapshot (as_of, code, name, rank, tech_score, flow_score, final_score, reasons)
                        VALUES (:as_of, :code, :name, :rank, :tech_score, :flow_score, :final_score, :reasons::jsonb)
                    """),
                    {
                        "as_of": as_of,
                        "code": item.get("code"),
                        "name": item.get("name"),
                        "rank": item.get("rank"),
                        "tech_score": item.get("tech_score"),
                        "flow_score": item.get("flow_score"),
                        "final_score": item.get("final_score"),
                        "reasons": json_sanitize(item.get("reasons", {})),
                    }
                )
    
    def load_snapshot(self, as_of: date) -> List[Dict[str, Any]]:
        """
        스냅샷 로드.
        
        Args:
            as_of: 기준일
        
        Returns:
            종목 리스트
        """
        as_of = to_date(as_of)
        
        with self.engine.connect() as conn:
            result = conn.execute(
                sa.text("""
                    SELECT code, name, rank, tech_score, flow_score, final_score, reasons
                    FROM watchlist_snapshot
                    WHERE as_of = :as_of
                    ORDER BY rank
                """),
                {"as_of": as_of}
            )
            
            items = []
            for row in result:
                items.append({
                    "code": row[0],
                    "name": row[1],
                    "rank": row[2],
                    "tech_score": row[3],
                    "flow_score": row[4],
                    "final_score": row[5],
                    "reasons": dict(row[6]) if row[6] else {},
                })
            
            return items


class MinerviniSnapshotRepo:
    """미너비니 통과 종목 스냅샷 저장/조회."""
    
    def __init__(self, engine: Engine):
        self.engine = engine
    
    def save_snapshot(
        self,
        *,
        as_of: date,
        passed_list: List[Dict[str, Any]],
    ) -> None:
        """
        미너비니 통과 종목 스냅샷 저장.
        
        Args:
            as_of: 기준일
            passed_list: 통과 종목 리스트
        """
        as_of = to_date(as_of)
        
        logger.info("[MINERVINI_SNAPSHOT][SAVE] as_of=%s count=%s", as_of, len(passed_list))
        
        with self.engine.begin() as conn:
            # 기존 데이터 삭제
            conn.execute(
                sa.text("DELETE FROM minervini_snapshot WHERE as_of = :as_of"),
                {"as_of": as_of}
            )
            
            # 새 데이터 삽입
            for item in passed_list:
                conn.execute(
                    sa.text("""
                        INSERT INTO minervini_snapshot (as_of, code, name, rs_percentile, vcp_score, trend_ok, score, reasons)
                        VALUES (:as_of, :code, :name, :rs_percentile, :vcp_score, :trend_ok, :score, :reasons::jsonb)
                    """),
                    {
                        "as_of": as_of,
                        "code": item.get("code"),
                        "name": item.get("name"),
                        "rs_percentile": item.get("rs_percentile"),
                        "vcp_score": item.get("vcp_score"),
                        "trend_ok": item.get("trend_ok"),
                        "score": item.get("score"),
                        "reasons": json_sanitize(item.get("reasons", {})),
                    }
                )
    
    def load_snapshot(self, as_of: date) -> List[Dict[str, Any]]:
        """스냅샷 로드."""
        as_of = to_date(as_of)
        
        with self.engine.connect() as conn:
            result = conn.execute(
                sa.text("""
                    SELECT code, name, rs_percentile, vcp_score, trend_ok, score, reasons
                    FROM minervini_snapshot
                    WHERE as_of = :as_of
                    ORDER BY score DESC
                """),
                {"as_of": as_of}
            )
            
            items = []
            for row in result:
                items.append({
                    "code": row[0],
                    "name": row[1],
                    "rs_percentile": row[2],
                    "vcp_score": row[3],
                    "trend_ok": row[4],
                    "score": row[5],
                    "reasons": dict(row[6]) if row[6] else {},
                })
            
            return items


class EntryDecisionRepo:
    """매수 당시 의사결정 스냅샷 저장/조회."""
    
    def __init__(self, engine: Engine):
        self.engine = engine
    
    def save_snapshot(
        self,
        *,
        run_id: str,
        as_of: date,
        code: str,
        entry_price: float,
        stop_price: float,
        qty: int,
        features: Dict[str, Any],
        reasons: Dict[str, Any],
    ) -> int:
        """
        매수 스냅샷 저장.
        
        Args:
            run_id: 실행 ID
            as_of: 매수일
            code: 종목코드
            entry_price: 매수가
            stop_price: 손절가
            qty: 수량
            features: 기술적 특징 스냅샷
            reasons: 매수 이유
        
        Returns:
            생성된 스냅샷 ID
        """
        as_of = to_date(as_of)
        
        logger.info("[ENTRY_SNAPSHOT][SAVE] code=%s run_id=%s", code, run_id)
        
        with self.engine.begin() as conn:
            result = conn.execute(
                sa.text("""
                    INSERT INTO entry_decision_snapshot 
                    (run_id, as_of, code, entry_price, stop_price, qty, features, reasons)
                    VALUES (:run_id, :as_of, :code, :entry_price, :stop_price, :qty, :features::jsonb, :reasons::jsonb)
                    RETURNING id
                """),
                {
                    "run_id": run_id,
                    "as_of": as_of,
                    "code": code,
                    "entry_price": entry_price,
                    "stop_price": stop_price,
                    "qty": qty,
                    "features": json_sanitize(features),
                    "reasons": json_sanitize(reasons),
                }
            )
            
            snapshot_id = result.scalar()
            logger.info("[ENTRY_SNAPSHOT][SAVED] id=%s code=%s", snapshot_id, code)
            return snapshot_id
    
    def load_latest_snapshot(self, code: str) -> Optional[Dict[str, Any]]:
        """
        최근 매수 스냅샷 로드.
        
        Args:
            code: 종목코드
        
        Returns:
            스냅샷 또는 None
        """
        with self.engine.connect() as conn:
            result = conn.execute(
                sa.text("""
                    SELECT id, run_id, as_of, entry_price, stop_price, qty, features, reasons
                    FROM entry_decision_snapshot
                    WHERE code = :code
                    ORDER BY created_at DESC
                    LIMIT 1
                """),
                {"code": code}
            )
            
            row = result.fetchone()
            if row:
                return {
                    "id": row[0],
                    "run_id": row[1],
                    "as_of": row[2],
                    "entry_price": row[3],
                    "stop_price": row[4],
                    "qty": row[5],
                    "features": dict(row[6]) if row[6] else {},
                    "reasons": dict(row[7]) if row[7] else {},
                }
            
            return None


class ExitAnalysisRepo:
    """매도 시점 비교 분석 저장/조회."""
    
    def __init__(self, engine: Engine):
        self.engine = engine
    
    def save_analysis(
        self,
        *,
        code: str,
        entry_snapshot_id: int,
        exit_date: date,
        exit_price: float,
        pnl: float,
        pnl_pct: float,
        hold_days: int,
        comparison: Dict[str, Any],
    ) -> int:
        """
        Exit 분석 저장.
        
        Args:
            code: 종목코드
            entry_snapshot_id: 매수 스냅샷 ID
            exit_date: 매도일
            exit_price: 매도가
            pnl: 손익 (원)
            pnl_pct: 손익률
            hold_days: 보유 기간
            comparison: 비교 분석 결과
        
        Returns:
            생성된 분석 ID
        """
        exit_date = to_date(exit_date)
        
        logger.info("[EXIT_ANALYSIS][SAVE] code=%s entry_snapshot_id=%s", code, entry_snapshot_id)
        
        with self.engine.begin() as conn:
            result = conn.execute(
                sa.text("""
                    INSERT INTO exit_analysis_snapshot 
                    (code, entry_snapshot_id, exit_date, exit_price, pnl, pnl_pct, hold_days, comparison)
                    VALUES (:code, :entry_snapshot_id, :exit_date, :exit_price, :pnl, :pnl_pct, :hold_days, :comparison::jsonb)
                    RETURNING id
                """),
                {
                    "code": code,
                    "entry_snapshot_id": entry_snapshot_id,
                    "exit_date": exit_date,
                    "exit_price": exit_price,
                    "pnl": pnl,
                    "pnl_pct": pnl_pct,
                    "hold_days": hold_days,
                    "comparison": json_sanitize(comparison),
                }
            )
            
            analysis_id = result.scalar()
            logger.info("[EXIT_ANALYSIS][SAVED] id=%s code=%s", analysis_id, code)
            return analysis_id
    
    def load_analysis_by_code(self, code: str) -> List[Dict[str, Any]]:
        """종목별 exit 분석 로드."""
        with self.engine.connect() as conn:
            result = conn.execute(
                sa.text("""
                    SELECT id, entry_snapshot_id, exit_date, exit_price, pnl, pnl_pct, hold_days, comparison
                    FROM exit_analysis_snapshot
                    WHERE code = :code
                    ORDER BY exit_date DESC
                """),
                {"code": code}
            )
            
            items = []
            for row in result:
                items.append({
                    "id": row[0],
                    "entry_snapshot_id": row[1],
                    "exit_date": row[2],
                    "exit_price": row[3],
                    "pnl": row[4],
                    "pnl_pct": row[5],
                    "hold_days": row[6],
                    "comparison": dict(row[7]) if row[7] else {},
                })
            
            return items
