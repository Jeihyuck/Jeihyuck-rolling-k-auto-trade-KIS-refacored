from __future__ import annotations

import json
import hashlib
import logging
import os
import time
from contextlib import nullcontext
from datetime import date, datetime
from zoneinfo import ZoneInfo
from typing import Any
from pathlib import Path

import sqlalchemy as sa

from trader.config import MARKET_MAP
from trader.account_state import account_reset_mode, env_flag, get_account_key, get_masked_account_key
from trader.runtime_paths import runtime_root
from trader.db.repos import (FillsRepo, LedgerEventsRepo, OrdersRepo, PositionsRepo,
                             ReconcileLogRepo, _assert_kr_buy_entry_contract)
from trader.db.schema import schema_for_engine, uuid_value_for_url
from trader.db.trading_epoch import active_trading_epoch_id, trading_epoch_enforced
from trader.reconcile_db import evaluate_stale_db_guard
from trader.run_context import RunContext
from trader.time_utils import now_kst
from trader.kr.holdings_promotion_repair import repair_promoted_buy_watermark

# Import KisAPI and KisTemporaryError from kis_wrapper
try:
    from trader.kis_wrapper import KisAPI, KisTemporaryError
except ImportError:
    # Fallback for module reorganization
    from trader.kis_wrapper import KisAPI
    class KisTemporaryError(RuntimeError):
        """Fallback KisTemporaryError if not found in kis_wrapper"""
        pass

logger = logging.getLogger(__name__)


def _resolve_reconcile_run_id(engine, *candidates: str | None) -> str | None:
    """Use only a run id that is already durable in runs; never fabricate one."""
    schema = schema_for_engine(engine)
    db_url = str(engine.url)
    normalized: list[tuple[str, Any]] = []
    seen: set[str] = set()
    for raw in candidates:
        text = str(raw or "").strip()
        if not text or text in seen:
            continue
        seen.add(text)
        try:
            normalized.append((text, uuid_value_for_url(db_url, text)))
        except Exception as exc:
            logger.warning(
                "[RECONCILE][RUN_ID_INVALID] run_id=%s err_type=%s action=IGNORE",
                text, type(exc).__name__,
            )
    if not normalized:
        return None
    try:
        with engine.connect() as conn:
            for original, candidate in normalized:
                exists = conn.execute(
                    sa.select(schema.runs.c.run_id)
                    .where(schema.runs.c.run_id == candidate)
                    .limit(1)
                ).scalar()
                if exists is not None:
                    return original
    except Exception as exc:
        logger.warning(
            "[RECONCILE][RUN_ID_LOOKUP_FAIL] candidates=%s err_type=%s err=%s action=NULL_RUN_ID",
            [item[0] for item in normalized], type(exc).__name__, exc,
        )
        return None
    logger.error(
        "[RECONCILE][RUN_ID_ORPHAN] candidates=%s action=NULL_RUN_ID preserve_broker_observation=1",
        [item[0] for item in normalized],
    )
    return None


def _has_unresolved_broker_activity(*, engine, orders_repo: OrdersRepo, env: str, trade_date,
                                    diagnostic: dict | None = None) -> bool:
    """Fail closed when a recent broker submit has not reached terminal truth."""
    open_states = {"SUBMITTED", "ACKED", "ACCEPTED", "PARTIAL_FILLED", "UNRESOLVED_ACK"}
    try:
        # Economic readiness must never reinterpret a DB timeout as no orders.
        # Preserve the original trade-date strict read (no fail-open and no
        # second call), then disregard only proven foreign-account orders.
        rows = orders_repo.get_open_orders(
            env, trade_date=trade_date, fail_open=False,
        )
        if not isinstance(rows, list):
            if diagnostic is not None:
                diagnostic["open_orders_state"] = "UNAVAILABLE"
            return True  # Unknown evidence never means zero pending orders.
        if rows:
            from trader.kr.recovery_scope_20261104 import current_scope_open_order_blockers
            rows = current_scope_open_order_blockers(
                engine=engine, env=env, kis=None, orders_repo=orders_repo,
                preloaded_open_orders=rows,
                **({"diagnostic": diagnostic} if diagnostic is not None else {}),
            )
        elif diagnostic is not None:
            diagnostic.update(unproven_owner_count=0, ownership_conflict_count=0)
        if diagnostic is not None:
            diagnostic.update(open_orders_state="COMPLETE",
                unresolved_ack_count=sum(str(row.get("status") or "").upper() == "UNRESOLVED_ACK" for row in rows))
        if any(str(row.get("status") or "").upper() in open_states for row in rows):
            return True
    except Exception as exc:
        if diagnostic is not None:
            diagnostic["open_orders_state"] = (
                "SCOPE_UNVERIFIED" if str(exc) in {
                    "KR_RECOVERY_ACCOUNT_UNPROVEN", "KR_RECOVERY_BROKER_ACCOUNT_MISMATCH",
                    "KR_RECOVERY_TRADING_EPOCH_UNPROVEN",
                } else "UNAVAILABLE"
            )
        logger.warning(
            "[RECONCILE][UNRESOLVED_ACTIVITY][ORDERS_LOOKUP_FAIL] err=%s action=FAIL_CLOSED",
            exc,
        )
        return True

    try:
        with engine.connect() as conn:
            exists = conn.execute(sa.text(
                "SELECT to_regclass('public.kr_infinite_order_intents')"
            )).scalar()
            if exists:
                epoch_id = active_trading_epoch_id(
                    conn,
                    env=env,
                    account_id=get_account_key(env=env),
                    required=False,
                )
                sql = """
                    SELECT COUNT(*)
                    FROM kr_infinite_order_intents
                    WHERE trade_date=:trade_date
                      AND status IN (
                        'INTENT_CREATED','SUBMITTED','ACK','PENDING',
                        'PARTIALLY_FILLED','RECONCILE_PENDING'
                      )
                """
                params = {"trade_date": trade_date}
                if epoch_id:
                    sql += " AND trading_epoch_id=:epoch_id"
                    params["epoch_id"] = epoch_id
                if int(conn.execute(sa.text(sql), params).scalar() or 0) > 0:
                    return True
    except Exception as exc:
        logger.warning(
            "[RECONCILE][UNRESOLVED_ACTIVITY][KR_INF_LOOKUP_FAIL] err=%s action=FAIL_CLOSED",
            exc,
        )
        return True
    return False


def _first_value(row: dict, keys: list[str]) -> Any:
    for key in keys:
        value = row.get(key)
        if value is not None and value != "":
            return value
    return None


def _to_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(str(value).strip())
    except Exception:
        return None


def _to_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(str(value).strip())
    except Exception:
        return None


def _record_execution_claim_observation(
    *,
    orders_repo: OrdersRepo,
    source_order: dict | None,
    broker_status: str,
    cumulative_filled_qty: int | None,
    requested_qty: int | None,
    _conn: Any = None,
) -> str | None:
    if not source_order:
        return None
    status = str(broker_status or "").strip().upper()
    filled_qty = cumulative_filled_qty
    authoritative = False
    if status in {"REJECTED", "REJECT"} and filled_qty in {None, 0}:
        claim_state = "REJECTED_EXPLICIT"
        authoritative = True
        filled_qty = 0
    elif status in {"CANCELLED", "CANCELED", "CANCEL"}:
        claim_state = "CANCELLED"
        authoritative = filled_qty is not None
    elif status == "RECONCILE_ERROR":
        claim_state = "RECONCILE_ERROR"
    elif filled_qty is not None and requested_qty and filled_qty >= requested_qty:
        claim_state = "FILLED"
        authoritative = True
    elif filled_qty is not None and filled_qty > 0:
        claim_state = "PARTIALLY_FILLED"
        authoritative = True
    elif status in {"ACK", "ACKED", "SUBMITTED", "PENDING", "ACCEPTED"}:
        claim_state = "ACKED"
    else:
        claim_state = "UNRESOLVED"
    try:
        claim_kwargs = dict(
            state=claim_state,
            cumulative_filled_qty=filled_qty,
            authoritative=authoritative,
        )
        # Preserve legacy call contract while sharing the physical settlement
        # transaction only when a real connection has been supplied.
        if _conn is not None:
            claim_kwargs["_conn"] = _conn
        orders_repo.record_execution_claim_for_order(
            str(source_order.get("client_order_key") or ""),
            **claim_kwargs,
        )
    except LookupError:
        return None
    except Exception as exc:
        logger.exception(
            "[RECONCILE][EXECUTION_CLAIM][OBSERVATION_FAILED] key=%s state=%s",
            source_order.get("client_order_key"), claim_state,
        )
        return type(exc).__name__
    return None


def _execution_claim_health(
    orders_repo: OrdersRepo, *, market: str | None = None,
    env: str | None = None, account_id: str | None = None,
    trading_epoch_id: str | None = None, trade_date: date | None = None,
) -> dict[str, Any]:
    filters: dict[str, str | None] = {"market": market}
    # Preserve backwards compatibility for legacy diagnostics that have no
    # trading epoch; production reconciliation always supplies all three.
    for key, value in (
        ("env", env), ("account_id", account_id),
        ("trading_epoch_id", trading_epoch_id),
    ):
        if value is not None:
            filters[key] = value
    # Only an authenticated account+epoch scope can make origin-date
    # classification a safe trading decision. Legacy/offline diagnostic
    # mocks deliberately retain the old market-only health signature.
    if trade_date is not None and all(filters.get(k) for k in (
        "env", "account_id", "trading_epoch_id"
    )):
        filters["trade_date"] = trade_date
    try:
        return {
            "available": True,
            **orders_repo.execution_claim_health(**filters),
        }
    except Exception as exc:
        logger.error(
            "[RECONCILE][EXECUTION_CLAIM][HEALTH_UNAVAILABLE] err=%s",
            exc,
        )
        return {"available": False, "error": type(exc).__name__}


def _execution_claim_integrity_reason(
    health: dict[str, Any], *, observation_failures: int = 0,
) -> str | None:
    if observation_failures:
        return "execution_claim_observation_failed"
    if not health.get("available"):
        return "execution_claim_health_unavailable"
    total = int(health.get("unresolved_execution_actions") or 0)
    if total <= 0:
        return None
    # The durable health API reports the original trade_date of each claim.
    # Historical debt is still reported, but it is not a new-day account-wide
    # BUY veto. Exact-order/current-day duplicate fences remain independent.
    expected_keys = (
        "unresolved_source_date_current", "unresolved_source_date_prior",
        "unresolved_source_date_other_or_unknown",
    )
    if not all(k in health for k in expected_keys):
        return "unresolved_execution_actions"  # No proven date breakdown.
    current, prior, unknown = (int(health[k] or 0) for k in expected_keys)
    if min(current, prior, unknown) < 0 or current + prior + unknown != total:
        return "execution_claim_date_breakdown_invalid"
    return "unresolved_execution_actions" if current or unknown else None


def _project_pb1_exit_stage_truth(
    *,
    orders_repo: OrdersRepo,
    positions_repo: PositionsRepo,
    env: str,
    code: str,
    strategy: str,
    source_order: dict,
    request_json: dict,
) -> None:
    action = str(request_json.get("semantic_action") or "").strip()
    lifecycle_id = str(
        request_json.get("position_lifecycle_id")
        or request_json.get("lifecycle_id")
        or ""
    )
    if not action or not lifecycle_id:
        return
    snapshot = orders_repo.get_execution_action_snapshot(
        env=env,
        market="KR",
        strategy_owner="PB1",
        lifecycle_id=lifecycle_id,
        action=action,
    )
    if snapshot is None or snapshot.active_attempt_id:
        return
    state = str(snapshot.action_state or "").upper()
    if state not in {"RETRYABLE", "PARTIALLY_SATISFIED", "SATISFIED"}:
        return

    fields: dict[str, Any] = {}
    if state == "SATISFIED":
        update = request_json.get("execution_meta_update")
        if isinstance(update, dict):
            fields.update(update)
    profit_capture_stage = str(request_json.get("profit_capture_stage") or "").lower()
    if profit_capture_stage in {"tp1", "tp2", "tp3"}:
        fields[f"kr_{profit_capture_stage}_pending"] = False
    if fields:
        positions_repo.update_position_fields(
            env=env,
            strategy=str(source_order.get("strategy") or strategy),
            sid=int(source_order.get("sid") or 1),
            mode=int(source_order.get("mode") or 1),
            code=code,
            fields={"position_meta": fields},
            position_cycle_id=str(source_order.get("position_cycle_id") or ""),
            portfolio_epoch_id=str(source_order.get("portfolio_epoch_id") or "") or None,
        )


def _parse_date_time(row: dict) -> datetime:
    date_raw = _first_value(row, ["ord_dt", "trd_dt", "ccld_dt", "ord_date", "date"])
    time_raw = _first_value(row, ["ord_tmd", "trd_tmd", "ccld_tmd", "ord_time", "time"])
    if date_raw:
        date_raw = str(date_raw).replace("-", "")
    if time_raw:
        time_raw = str(time_raw).replace(":", "")
    if date_raw and time_raw and len(date_raw) == 8 and len(time_raw) >= 4:
        try:
            return datetime.strptime(f"{date_raw}{time_raw[:6]}", "%Y%m%d%H%M%S").replace(tzinfo=ZoneInfo("Asia/Seoul"))
        except Exception:
            pass
    if date_raw and len(date_raw) == 8:
        try:
            return datetime.strptime(date_raw, "%Y%m%d").replace(tzinfo=ZoneInfo("Asia/Seoul"))
        except Exception:
            pass
    return now_kst()




def _parse_execution_time_with_source(row: dict) -> tuple[datetime, str]:
    """Prefer KIS execution timestamp; label the order-time fallback as a proxy."""
    filled_time = _first_value(row, ["ccld_tmd", "trd_tmd"])
    filled_date = _first_value(row, ["ccld_dt", "trd_dt", "ord_dt"])
    if filled_date and filled_time:
        day, clock = str(filled_date).replace("-",""), str(filled_time).replace(":","")
        if len(day)==8 and len(clock)==6 and day.isascii() and clock.isascii() and day.isdigit() and clock.isdigit():
            try:
                return datetime.strptime(day+clock,"%Y%m%d%H%M%S").replace(tzinfo=ZoneInfo("Asia/Seoul")), "KIS_EXECUTION_TIMESTAMP"
            except ValueError:
                pass
    return _parse_date_time(row), "ORDER_TIME_PROXY"



def _parse_side(row: dict) -> str:
    raw = str(_first_value(row, ["sll_buy_dvsn_cd", "sll_buy_dvsn", "buy_sell_gb", "side"]) or "").strip()
    if raw in {"01", "1", "SELL", "S"} or "매도" in raw.upper():
        return "SELL"
    if raw in {"02", "2", "BUY", "B"} or "매수" in raw.upper():
        return "BUY"
    return "UNKNOWN"


def _normalize_code(value: Any) -> str:
    return str(value or "").strip().zfill(6)


def _as_dict(row: Any) -> dict:
    """SQLAlchemy Row / RowMapping / tuple / dict을 안전하게 dict로 변환."""
    if row is None:
        return {}
    if isinstance(row, dict):
        return row
    if hasattr(row, "_mapping"):
        return dict(row._mapping)
    try:
        return dict(row)
    except Exception:
        return {}


def _json_dict(value: Any) -> dict[str, Any]:
    """Normalize PostgreSQL JSONB / driver text / bytes consistently."""
    if isinstance(value, dict):
        return dict(value)
    raw = value
    if isinstance(raw, memoryview):
        raw = raw.tobytes()
    if isinstance(raw, (bytes, bytearray)):
        try:
            raw = bytes(raw).decode("utf-8")
        except Exception:
            return {}
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return {}
        try:
            decoded = json.loads(text)
        except Exception:
            return {}
        return dict(decoded) if isinstance(decoded, dict) else {}
    return {}


def _recover_kr_buy_request_from_response(
    *, order: dict[str, Any], request_json: Any, response_json: Any
) -> dict[str, Any]:
    """Recover only a previously validated BUY contract mirrored at broker ACK.

    This never invents policy.  The redundant response snapshot must pass the
    same hash/lifecycle validator and must match the durable order identity.
    """
    current = _json_dict(request_json)
    response = _json_dict(response_json)
    if current.get("enforce_entry_contract") is True:
        try:
            _assert_kr_buy_entry_contract(current)
            return current
        except RuntimeError:
            pass

    envelope = _json_dict(response.get("_kr_buy_entry_contract"))
    candidate = _json_dict(envelope.get("request"))
    if not candidate:
        return current
    try:
        _assert_kr_buy_entry_contract(candidate)
    except RuntimeError as exc:
        logger.error(
            "[RECONCILE][BUY_CONTRACT_RECOVERY_BLOCK] code=%s reason=INVALID_RESPONSE_SNAPSHOT detail=%s",
            _normalize_code(order.get("code")), exc,
        )
        return current

    code = _normalize_code(order.get("code"))
    envelope_code = _normalize_code(envelope.get("code"))
    expected_key = str(order.get("client_order_key") or "")
    expected_cycle = str(order.get("position_cycle_id") or "")
    expected_epoch = str(order.get("portfolio_epoch_id") or "")
    identity_errors = []
    if envelope_code and envelope_code != code:
        identity_errors.append("code")
    if expected_key and str(candidate.get("client_order_key") or "") != expected_key:
        identity_errors.append("client_order_key")
    if expected_cycle and str(candidate.get("position_cycle_id") or "") != expected_cycle:
        identity_errors.append("position_cycle_id")
    if expected_epoch and str(candidate.get("portfolio_epoch_id") or "") != expected_epoch:
        identity_errors.append("portfolio_epoch_id")
    if identity_errors:
        logger.error(
            "[RECONCILE][BUY_CONTRACT_RECOVERY_BLOCK] code=%s reason=IDENTITY_MISMATCH fields=%s",
            code, identity_errors,
        )
        return current

    candidate["recovered_request_source"] = "BROKER_ACK_CONTRACT_REDUNDANCY"
    logger.warning(
        "[RECONCILE][BUY_CONTRACT_RECOVERED] code=%s key=%s cycle=%s epoch=%s",
        code, expected_key, expected_cycle, expected_epoch,
    )
    return candidate


def _holdings_index(rows: list[dict]) -> tuple[dict[str, int], dict[str, float]]:
    qty_by_code: dict[str, int] = {}
    avg_price_by_code: dict[str, float] = {}
    for row in rows or []:
        code = _normalize_code(_first_value(row, ["pdno", "stck_shrn_iscd", "code"]))
        if not code:
            continue
        qty = _to_int(_first_value(row, ["hldg_qty", "qty", "ord_psbl_qty"])) or 0
        avg_price = _to_float(_first_value(row, ["pchs_avg_pric", "avg_prvs", "price"])) or 0.0
        qty_by_code[code] = qty
        avg_price_by_code[code] = avg_price
    return qty_by_code, avg_price_by_code


def _broker_execution_price(response_json: dict) -> float | None:
    """Return only a broker-reported execution price, never a position basis."""
    candidates = [response_json]
    for key in ("execution", "execution_detail", "ccld", "output", "_execution_detail"):
        nested = response_json.get(key)
        if isinstance(nested, dict):
            candidates.append(nested)
    for payload in candidates:
        for key in (
            "ccld_unpr", "exec_price", "execution_price", "fill_price",
            "avg_ccld_unpr", "confirmed_fill_price",
        ):
            value = _to_float(payload.get(key))
            if value is not None and value > 0:
                return value
    return None


def _verified_order_sell_average_from_ccld_fills(
    *, fills_repo: FillsRepo, source_order: dict, env: str,
    confirmed_cumulative_qty: int, _conn=None,
) -> float | None:
    """Compute cumulative average only from exact attributed KIS executions.

    Daily-ccld price may be a per-execution price. Synthetic holdings-derived
    fills cannot supply execution-price evidence.
    """
    order_id = str(source_order.get("order_id") or "")
    if not order_id or confirmed_cumulative_qty <= 0:
        return None
    schema = schema_for_engine(fills_repo.engine)
    with (nullcontext(_conn) if _conn is not None else fills_repo.engine.connect()) as conn:
        rows = conn.execute(sa.select(schema.fills).where(sa.and_(
            schema.fills.c.env == env,
            schema.fills.c.order_id == uuid_value_for_url(str(fills_repo.engine.url), order_id),
            schema.fills.c.side == "SELL",
        ))).mappings().all()
    seen_ids = set()
    quantity = 0
    notional = 0.0
    for row in rows:
        meta = _json_dict(row.get("fill_meta_json"))
        if meta.get("fill_source") != "daily_ccld":
            continue
        execution_id = str(row.get("broker_fill_id") or row.get("trade_id") or "")
        fill_qty = int(row.get("qty") or 0)
        price = _to_float(row.get("price"))
        if not execution_id or execution_id in seen_ids or fill_qty <= 0 or price is None or price <= 0:
            return None
        seen_ids.add(execution_id)
        quantity += fill_qty
        notional += fill_qty * price
    if quantity != confirmed_cumulative_qty or not seen_ids:
        return None
    return notional / float(quantity)


def _kr_sell_holdings_promotion_unproven(order: dict, response: dict) -> bool:
    """Do not turn an *unknown* broker submit into a filled SELL by balance delta.

    2026-10-08 LG전자: an internal client key occupied kis_odno while the
    response said BROKER_SUBMIT_OUTCOME_UNKNOWN. Other orders/manual trades can
    change aggregate holdings; that is not execution proof for this order.
    """
    if str(order.get("side") or "").upper() != "SELL":
        return False
    # Even a numeric KIS order number is only addressable submission
    # identity, *not* proof of a fill. Route actual executions through exact
    # daily-ccld reconciliation, never through aggregate holdings inference.
    return (
        str(order.get("status") or "").upper() == "UNRESOLVED_ACK"
        or str(response.get("rt_cd") or "").upper() == "UNRESOLVED_ACK"
        or str(response.get("msg_cd") or "").upper() == "BROKER_SUBMIT_OUTCOME_UNKNOWN"
    )


def _promote_open_buy_orders_from_holdings(
    *,
    env: str,
    strategy: str,
    ctx_run_id: str | None,
    tick_ts: datetime,
    holdings_rows: list[dict],
    orders_repo: OrdersRepo,
    fills_repo: FillsRepo,
    positions_repo: PositionsRepo | None = None,
) -> dict[str, int]:
    promotion_started = time.monotonic()
    qty_by_code, avg_price_by_code = _holdings_index(holdings_rows)
    promoted_orders = 0
    promoted_fills = 0
    terminal_proof_pruned = 0
    terminal_holding_pruned = 0
    promoted_codes: list[str] = []
    # A failed order read cannot be an empty promotion candidate list.
    # Propagate to the caller so this tick stays RECONCILE_REQUIRED.
    candidate_orders = list(
        orders_repo.get_open_orders(env, fail_open=False) or []
    )
    current_open_orders = len(candidate_orders)
    seen_order_ids = {
        str(row.get("order_id") or row.get("client_order_key") or "")
        for row in candidate_orders
    }
    try:
        for terminal_order in orders_repo.list_recent_holdings_promoted_orders_for_repair(
            env, lookback_days=35, limit=128,
        ) or []:
            terminal_status = str(terminal_order.get("status") or "").upper()
            if terminal_status not in {
                "FILLED", "FILLED_QTY_CONFIRMED_PRICE_UNRESOLVED",
            }:
                continue
            terminal_response = _json_dict(terminal_order.get("response_json"))
            if str(terminal_response.get("promotion_source") or "") != "kis_holdings":
                continue
            if (_to_int(terminal_response.get("confirmed_fill_qty")) or 0) <= 0:
                continue
            terminal_identity = str(
                terminal_order.get("order_id")
                or terminal_order.get("client_order_key")
                or ""
            )
            if terminal_identity in seen_order_ids:
                continue
            candidate_orders.append(terminal_order)
            seen_order_ids.add(terminal_identity)
            logger.warning(
                "[RECONCILE][PROMOTE_RECOVERY] code=%s status=%s "
                "reason=TERMINAL_HOLDINGS_PROMOTION_NEEDS_CONVERGENCE",
                _normalize_code(terminal_order.get("code")), terminal_status,
            )
    except Exception:
        logger.exception(
            "[RECONCILE][PROMOTE_RECOVERY][SCAN_FAIL] env=%s action=OPEN_ORDERS_ONLY",
            env,
        )

    for order in candidate_orders:
        side = str(order.get("side") or "").upper()
        status = str(order.get("status") or "").upper()
        if side not in {"BUY", "SELL"} or status not in {
            "SUBMITTED", "ACKED", "ACCEPTED", "PARTIAL_FILLED", "UNRESOLVED_ACK",
            "FILLED", "FILLED_QTY_CONFIRMED_PRICE_UNRESOLVED",
        }:
            continue
        code = _normalize_code(order.get("code"))
        if not code:
            continue
        holding_qty = int(qty_by_code.get(code) or 0)
        if side == "BUY" and holding_qty <= 0:
            continue

        request_json = _json_dict(order.get("request_json"))
        response_json = _json_dict(order.get("response_json"))
        if _kr_sell_holdings_promotion_unproven(order, response_json):
            logger.error(
                "[RECONCILE][SELL][BROKER_IDENTITY_MISSING] code=%s order_id=%s "
                "status=%s action=KEEP_UNRESOLVED_NO_HOLDINGS_PROMOTION",
                code, order.get("order_id"), status,
            )
            continue

        # Fast negative proof for TERMINAL legacy recovery candidates. Today
        # up to 128 old orders were each checking settlement cutover (DB I/O)
        # even though their saved terminal holding quantity did not match the
        # *current* KIS holding. Those candidates cannot be repaired by this
        # algorithm. Reject them BEFORE the per-order cutover lookup; open and
        # unresolved orders continue through the unchanged full safety path.
        if status in {"FILLED", "FILLED_QTY_CONFIRMED_PRICE_UNRESOLVED"}:
            saved_pre = _to_int(response_json.get("pre_order_holding_qty"))
            saved_post = _to_int(response_json.get("holding_qty"))
            saved_filled = _to_int(response_json.get("confirmed_fill_qty"))
            requested_qty = int(order.get("qty") or 0)
            if (
                response_json.get("promotion_source") != "kis_holdings"
                or saved_pre is None or saved_post is None
                or saved_filled is None or saved_filled <= 0
                or saved_filled > requested_qty
                or saved_post != (
                    saved_pre + saved_filled if side == "BUY"
                    else saved_pre - saved_filled
                )
            ):
                terminal_proof_pruned += 1
                logger.warning(
                    "[RECONCILE][PROMOTE_RECOVERY][PROOF_INCOMPLETE] code=%s order_id=%s",
                    code, order.get("order_id"),
                )
                continue
            if holding_qty != saved_post or not order.get("created_at"):
                terminal_holding_pruned += 1
                logger.warning(
                    "[RECONCILE][PROMOTE_RECOVERY][REVIEW_REQUIRED] "
                    "code=%s reason=HISTORICAL_HOLDING_DRIFT",
                    code,
                )
                continue

        # Once the shared KR writer is actually released for this account/epoch,
        # holdings-only inference must never fall through to the legacy economic
        # writer. Exact KIS executions will be handled by reconcile_today().
        try:
            from trader.settlement.kr_cutover import load_kr_runtime_release_for_scope
            order_epoch = str(order.get("trading_epoch_id") or "").strip()
            if order_epoch:
                scope_release = load_kr_runtime_release_for_scope(
                    orders_repo.engine,
                    env=env,
                    trading_epoch_id=order_epoch,
                )
                if scope_release.writer_allowed:
                    logger.warning(
                        "[SETTLEMENT_CUTOVER][KR][HOLDINGS_LEGACY_BLOCKED] code=%s "
                        "status=%s reason=ATOMIC_WRITER_ACTIVE",
                        code, status,
                    )
                    continue
        except Exception as exc:
            if os.getenv("NULLIM_KR_SETTLEMENT_ACTIVATE", "0").strip() == "1":
                logger.exception(
                    "[SETTLEMENT_CUTOVER][KR][HOLDINGS_SCOPE_ERROR] code=%s err=%s action=BLOCK_LEGACY",
                    code, exc,
                )
                continue

        if status in {"FILLED", "FILLED_QTY_CONFIRMED_PRICE_UNRESOLVED"}:
            # Recover only from the order's *saved* broker observation; a
            # current-day holding balance cannot reconstruct an older fill.
            saved_pre = _to_int(response_json.get("pre_order_holding_qty"))
            saved_post = _to_int(response_json.get("holding_qty"))
            saved_filled = _to_int(response_json.get("confirmed_fill_qty"))
            if (
                response_json.get("promotion_source") != "kis_holdings"
                or saved_pre is None or saved_post is None
                or saved_filled is None or saved_filled <= 0
                or saved_filled > int(order.get("qty") or 0)
                or saved_post != (
                    saved_pre + saved_filled if side == "BUY"
                    else saved_pre - saved_filled
                )
            ):
                logger.error(
                    "[RECONCILE][PROMOTE_RECOVERY][PROOF_INCOMPLETE] code=%s order_id=%s",
                    code, order.get("order_id"),
                )
                continue
            # Do not rewrite older positions from an observation that predates
            # later trades. This also protects against repeated KIS order IDs.
            if holding_qty != saved_post or not order.get("created_at"):
                logger.warning(
                    "[RECONCILE][PROMOTE_RECOVERY][REVIEW_REQUIRED] code=%s reason=HISTORICAL_HOLDING_DRIFT",
                    code,
                )
                continue
            schema = schema_for_engine(orders_repo.engine)
            try:
                with orders_repo.engine.connect() as conn:
                    intervening = conn.execute(sa.select(schema.orders.c.order_id).where(sa.and_(
                        schema.orders.c.env == env,
                        schema.orders.c.strategy == order.get("strategy"),
                        schema.orders.c.code == code,
                        schema.orders.c.position_cycle_id == order.get("position_cycle_id"),
                        schema.orders.c.portfolio_epoch_id == order.get("portfolio_epoch_id"),
                        schema.orders.c.created_at > order["created_at"],
                        schema.orders.c.status.in_((
                            "SUBMITTED", "ACKED", "ACCEPTED", "UNRESOLVED_ACK",
                            "PARTIAL_FILLED", "FILLED",
                            "FILLED_QTY_CONFIRMED_PRICE_UNRESOLVED",
                        )),
                    )).limit(1)).first()
                if intervening:
                    logger.warning(
                        "[RECONCILE][PROMOTE_RECOVERY][REVIEW_REQUIRED] code=%s reason=INTERVENING_ORDER",
                        code,
                    )
                    continue
                if side == "BUY":
                    if not repair_promoted_buy_watermark(
                        engine=orders_repo.engine, env=env, order=order,
                    ):
                        logger.warning(
                            "[RECONCILE][PROMOTE_RECOVERY][REVIEW_REQUIRED] code=%s reason=BUY_APPLICATION_PROOF_MISSING",
                            code,
                        )
                        continue
                elif positions_repo is not None:
                    positions_repo.reconcile_sell_execution(
                        env=env,
                        strategy=str(order.get("strategy") or strategy),
                        sid=int(order.get("sid") or 1),
                        mode=int(order.get("mode") or 1),
                        code=code,
                        market=order.get("market"),
                        confirmed_cumulative_qty=saved_filled,
                        fill_price=_broker_execution_price(response_json),
                        filled_at=tick_ts,
                        position_cycle_id=str(order.get("position_cycle_id") or ""),
                        portfolio_epoch_id=str(order.get("portfolio_epoch_id") or "") or None,
                        order_id=str(order.get("order_id") or ""),
                        pre_order_holding_qty=saved_pre,
                        broker_holding_qty=None,
                    )
                    tp_stage = str(request_json.get("profit_capture_stage") or "").lower()
                    if tp_stage in {"tp1", "tp2", "tp3"} and saved_filled >= int(order.get("qty") or 0):
                        positions_repo.mark_profit_capture_fill(
                            env=env,
                            strategy=str(order.get("strategy") or strategy),
                            sid=int(order.get("sid") or 1),
                            mode=int(order.get("mode") or 1),
                            code=code,
                            position_cycle_id=str(order.get("position_cycle_id") or ""),
                            stage=tp_stage,
                            client_order_key=str(order.get("client_order_key") or ""),
                            filled_qty=saved_filled,
                        )
                else:
                    continue
                claim_error = _record_execution_claim_observation(
                    orders_repo=orders_repo,
                    source_order=order,
                    broker_status=status,
                    cumulative_filled_qty=saved_filled,
                    requested_qty=int(order.get("qty") or 0),
                )
                if claim_error:
                    logger.error(
                        "[RECONCILE][PROMOTE_RECOVERY][CLAIM_FAILED] code=%s error=%s",
                        code, claim_error,
                    )
                if side == "SELL" and positions_repo is not None:
                    # The projector requires the claim to be SATISFIED first.
                    _project_pb1_exit_stage_truth(
                        orders_repo=orders_repo,
                        positions_repo=positions_repo,
                        env=env,
                        code=code,
                        strategy=str(order.get("strategy") or strategy),
                        source_order=order,
                        request_json=request_json,
                    )
                promoted_orders += 1
                promoted_codes.append(code)
            except Exception:
                logger.exception(
                    "[RECONCILE][PROMOTE_RECOVERY][APPLY_FAILED] code=%s order_id=%s",
                    code, order.get("order_id"),
                )
            continue

        if side == "BUY":
            request_json = _recover_kr_buy_request_from_response(
                order=order, request_json=request_json, response_json=response_json
            )
            if response_json.get("_kr_buy_entry_contract") and request_json.get("enforce_entry_contract") is not True:
                logger.error(
                    "[RECONCILE][PROMOTE_BLOCK] env=%s code=%s reason=BUY_ENTRY_CONTRACT_RECOVERY_FAILED",
                    env, code,
                )
                continue
        if side == "BUY" and request_json.get("enforce_entry_contract") is True:
            try:
                _assert_kr_buy_entry_contract(request_json)
            except RuntimeError as exc:
                logger.error(
                    "[RECONCILE][PROMOTE_BLOCK] env=%s code=%s reason=BUY_ENTRY_CONTRACT_INVALID detail=%s",
                    env, code, exc,
                )
                continue
        execution_meta = _json_dict(response_json.get("_order_execution"))
        order_qty = _to_int(order.get("qty")) or 0
        submitted_qty = _to_int(execution_meta.get("submitted_qty")) or _to_int(response_json.get("submitted_qty")) or _to_int(request_json.get("submitted_qty")) or order_qty
        requested_qty = _to_int(execution_meta.get("requested_qty")) or _to_int(response_json.get("requested_qty")) or _to_int(request_json.get("requested_qty")) or submitted_qty
        pre_order_holding_qty = _to_int(request_json.get("pre_order_holding_qty"))
        if pre_order_holding_qty is None and isinstance(response_json, dict):
            pre_order_holding_qty = _to_int(response_json.get("pre_order_holding_qty"))
        if submitted_qty <= 0:
            submitted_qty = order_qty
        if requested_qty <= 0:
            requested_qty = submitted_qty

        # Missing symbol is not proof that a partial SELL filled. Preserve the
        # proven legacy FULL_EXIT baseline recovery (PR131); it confirms only
        # quantity, not price. The caller must supply an authenticated balance.
        if side == "SELL" and code not in qty_by_code:
            exact_legacy_full_exit = (
                status in {"ACKED", "ACCEPTED", "PARTIAL_FILLED"}
                and str(order.get("stage") or "").upper() == "FULL_EXIT"
                and request_json.get("recovered_baseline_source") == "EXACT_OPEN_LIFECYCLE_FULL_EXIT"
                and bool(order.get("position_cycle_id") and order.get("portfolio_epoch_id"))
                and bool(str(order.get("kis_odno") or order.get("broker_order_id") or "").strip())
                and pre_order_holding_qty == submitted_qty == order_qty
                and submitted_qty > 0
            )
            if not exact_legacy_full_exit:
                logger.warning(
                    "[RECONCILE][SELL][HOLDING_ROW_ABSENT] code=%s order_id=%s "
                    "status=%s action=KEEP_PENDING_EXACT_CCLD_REQUIRED",
                    code, order.get("order_id"), status,
                )
                continue

        if pre_order_holding_qty is None and holding_qty > 0:
            orders_repo.upsert_reconciled_order(
                env=env,
                run_id=ctx_run_id,
                strategy=strategy,
                sid=int(order.get("sid") or 1),
                mode=int(order.get("mode") or 1),
                code=code,
                market=order.get("market"),
                side=side,
                ord_type=str(order.get("ord_type") or "RECONCILE_PROMOTED"),
                qty=max(0, submitted_qty),
                limit_price=(None if side == "SELL" else (_to_float(order.get("limit_price"))
                            or _to_float(request_json.get("ORD_UNPR")) or float(avg_price_by_code.get(code) or 0.0))),
                stage=str(order.get("stage") or "RECONCILE"),
                client_order_key=str(order.get("client_order_key") or f"{env}:{strategy}:{code}:promote").strip(),
                kis_odno=str(order.get("kis_odno") or order.get("broker_order_id") or "").strip() or None,
                status="ACKED",
                request_json=request_json,
                response_json={
                    **response_json,
                    "promotion_source": "kis_holdings",
                    "promoted_from_status": status,
                    "holding_qty": holding_qty,
                    "reconcile_required": 1,
                    "reason": "HOLDING_BASELINE_MISSING",
                    "submitted_qty": submitted_qty,
                    "requested_qty": requested_qty,
                },
                submitted_at=order.get("submitted_at") or tick_ts,
                acked_at=order.get("acked_at") or tick_ts,
            )
            logger.warning(
                "[RECONCILE][PROMOTE_SKIP] env=%s code=%s reason=HOLDING_BASELINE_MISSING from=%s to=ACKED holding_qty=%s submitted_qty=%s",
                env,
                code,
                status,
                holding_qty,
                submitted_qty,
            )
            continue

        delta = (int(holding_qty - int(pre_order_holding_qty or 0)) if side == "BUY"
                 else int(int(pre_order_holding_qty or 0) - holding_qty))
        confirmed_fill_qty = max(0, delta)
        if delta <= 0:
            next_status = "ACKED"
        elif confirmed_fill_qty < int(submitted_qty or 0):
            next_status = "PARTIAL_FILLED"
        else:
            next_status = "FILLED"

        if delta < 0 or confirmed_fill_qty > int(submitted_qty or 0):
            next_status = "RECONCILE_ERROR"
            confirmed_fill_qty = 0

        previous_confirmed_fill_qty = max(0, _to_int(response_json.get("confirmed_fill_qty")) or 0)
        incremental_fill_qty = max(0, confirmed_fill_qty - previous_confirmed_fill_qty)
        previous_confirmed_fill_notional = max(
            0.0, _to_float(response_json.get("confirmed_fill_notional")) or 0.0
        )
        stage_name = str(order.get("stage") or "")
        is_pyramid_add = bool(
            side == "BUY"
            and (
                stage_name.upper() == "PB1-ADD"
                or str(request_json.get("entry_reason") or "").upper() == "ENTRY_PYRAMID"
            )
        )

        broker_fill_price = _broker_execution_price(response_json)
        confirmed_fill_notional = previous_confirmed_fill_notional
        if side == "SELL":
            fill_price = broker_fill_price
        else:
            holding_avg = float(avg_price_by_code.get(code) or 0.0)
            inferred_add_fill_price = None
            if is_pyramid_add and confirmed_fill_qty > 0:
                pre_avg = _to_float(request_json.get("pre_order_avg_buy_price")) or 0.0
                pre_qty = int(pre_order_holding_qty or 0)
                if holding_avg > 0 and pre_avg > 0 and holding_qty >= pre_qty:
                    cumulative_add_notional = max(
                        0.0,
                        (holding_avg * float(holding_qty)) - (pre_avg * float(pre_qty)),
                    )
                    if incremental_fill_qty > 0:
                        incremental_add_notional = max(
                            0.0, cumulative_add_notional - previous_confirmed_fill_notional
                        )
                        if incremental_add_notional > 0:
                            inferred_add_fill_price = (
                                incremental_add_notional / float(incremental_fill_qty)
                            )
                    confirmed_fill_notional = cumulative_add_notional
            if broker_fill_price is not None and incremental_fill_qty > 0:
                confirmed_fill_notional = (
                    previous_confirmed_fill_notional
                    + float(broker_fill_price) * float(incremental_fill_qty)
                )
            fill_price = (
                broker_fill_price
                or inferred_add_fill_price
                or (holding_avg if int(pre_order_holding_qty or 0) == 0 and holding_avg > 0 else None)
                or (None if is_pyramid_add else _to_float(order.get("limit_price")))
                or (None if is_pyramid_add else _to_float(request_json.get("ORD_UNPR")))
            )
        if (
            side == "SELL"
            and confirmed_fill_qty > 0
            and broker_fill_price is None
            and confirmed_fill_qty >= int(submitted_qty or 0)
        ):
            next_status = "FILLED_QTY_CONFIRMED_PRICE_UNRESOLVED"
        kis_odno = str(order.get("kis_odno") or order.get("broker_order_id") or "").strip() or None
        client_order_key = str(order.get("client_order_key") or f"{env}:{strategy}:{code}:promote").strip()
        order_time = order.get("acked_at") or order.get("submitted_at") or tick_ts

        # Phase 3 shadow probe: never changes order, claim or position truth.
        if confirmed_fill_qty > 0:
            try:
                from trader.settlement.shadow import shadow_kr_promotion
                # One locally open order is not proof that this exact KIS
                # holdings delta belongs exclusively to it: historic fills,
                # manual trades and other owners can also affect net holdings.
                # Shadow must not call that tentative attribution authoritative.
                exclusive = False
                shadow_kr_promotion(
                    engine=orders_repo.engine, order=order, request_json=request_json,
                    cumulative_qty=confirmed_fill_qty,
                    broker_fill_price=broker_fill_price,
                    pre_holding_qty=pre_order_holding_qty,
                    post_holding_qty=holding_qty,
                    exclusive_order_proof=exclusive,
                )
            except Exception:
                logger.exception("[SETTLEMENT_SHADOW][KR_PROBE_ERROR] code=%s", code)

        orders_repo.upsert_reconciled_order(
            env=env,
            run_id=ctx_run_id,
            strategy=strategy,
            sid=int(order.get("sid") or 1),
            mode=int(order.get("mode") or 1),
            code=code,
            market=order.get("market"),
            side=side,
            ord_type=str(order.get("ord_type") or "RECONCILE_PROMOTED"),
            qty=max(0, int(submitted_qty or 0)),
            limit_price=_to_float(order.get("limit_price")),
            stage=str(order.get("stage") or "RECONCILE"),
            client_order_key=client_order_key,
            kis_odno=kis_odno,
            status=next_status,
            request_json=request_json,
            response_json={
                **response_json,
                "promotion_source": "kis_holdings",
                "promoted_from_status": status,
                "holding_qty": holding_qty,
                "pre_order_holding_qty": pre_order_holding_qty,
                "holding_delta": delta,
                "submitted_qty": submitted_qty,
                "requested_qty": requested_qty,
                "confirmed_fill_qty": confirmed_fill_qty,
                "confirmed_fill_notional": confirmed_fill_notional,
                "confirmed_fill_price": broker_fill_price,
                "fill_price_source": (
                    "BROKER_EXECUTION"
                    if broker_fill_price is not None
                    else "HOLDING_AVG_DERIVED"
                    if is_pyramid_add and fill_price is not None
                    else "UNRESOLVED"
                ),
                "realized_pnl_status": "CONFIRMED" if broker_fill_price is not None else "REALIZED_PNL_UNRESOLVED",
            },
            submitted_at=order.get("submitted_at") or order_time,
            acked_at=order_time,
        )
        promoted_orders += 1

        claim_error = _record_execution_claim_observation(
            orders_repo=orders_repo,
            source_order=order,
            broker_status=next_status,
            cumulative_filled_qty=confirmed_fill_qty,
            requested_qty=int(submitted_qty or requested_qty or 0),
        )
        if claim_error:
            logger.error(
                "[RECONCILE][PROMOTE][EXECUTION_CLAIM_FAILED] code=%s key=%s error=%s",
                code, client_order_key, claim_error,
            )

        if side == "SELL" and positions_repo is not None and confirmed_fill_qty > 0:
            try:
                positions_repo.reconcile_sell_execution(
                    env=env,
                    strategy=str(order.get("strategy") or strategy),
                    sid=int(order.get("sid") or 1),
                    mode=int(order.get("mode") or 1),
                    code=code,
                    market=order.get("market"),
                    confirmed_cumulative_qty=confirmed_fill_qty,
                    fill_price=broker_fill_price,
                    filled_at=tick_ts,
                    position_cycle_id=str(order.get("position_cycle_id") or ""),
                    portfolio_epoch_id=str(order.get("portfolio_epoch_id") or "") or None,
                    order_id=str(order.get("order_id") or ""),
                    pre_order_holding_qty=pre_order_holding_qty,
                    broker_holding_qty=holding_qty,
                )
            except Exception:
                logger.exception(
                    "[RECONCILE][SELL_POSITION_QTY][FAIL] code=%s order_id=%s "
                    "confirmed_qty=%s broker_qty=%s",
                    code, order.get("order_id"), confirmed_fill_qty, holding_qty,
                )
        if side == "SELL" and positions_repo is not None:
            try:
                _project_pb1_exit_stage_truth(
                    orders_repo=orders_repo,
                    positions_repo=positions_repo,
                    env=env,
                    code=code,
                    strategy=str(order.get("strategy") or strategy),
                    source_order=order,
                    request_json=request_json,
                )
            except Exception:
                logger.exception(
                    "[RECONCILE][PROMOTE][EXIT_STAGE_PROJECTION_FAILED] code=%s key=%s",
                    code, client_order_key,
                )

        # TP lifecycle is driven by confirmed cumulative quantity, not price
        # accounting. A fully sold TP slice may have its execution price delayed
        # by KIS; that must not leave the durable stage pending forever.
        profit_capture_stage = str((request_json or {}).get("profit_capture_stage") or "").lower()
        if (
            side == "SELL"
            and positions_repo is not None
            and profit_capture_stage in {"tp1", "tp2", "tp3"}
            and int(submitted_qty or 0) > 0
            and confirmed_fill_qty >= int(submitted_qty or 0)
            and next_status in {"FILLED", "FILLED_QTY_CONFIRMED_PRICE_UNRESOLVED"}
        ):
            positions_repo.mark_profit_capture_fill(
                env=env,
                strategy=strategy,
                sid=int(order.get("sid") or 1),
                mode=int(order.get("mode") or 1),
                code=code,
                position_cycle_id=str(order.get("position_cycle_id") or ""),
                stage=profit_capture_stage,
                client_order_key=client_order_key,
                filled_qty=confirmed_fill_qty,
            )

        if incremental_fill_qty > 0 and next_status in {"PARTIAL_FILLED", "FILLED"} and fill_price is not None:
            fill_kwargs = dict(
                env=env,
                run_id=ctx_run_id,
                order_id=str(order.get("order_id") or "") or None,
                kis_odno=kis_odno,
                trade_id=(
                    f"PROMOTE:{side}:{kis_odno or client_order_key}:"
                    f"{previous_confirmed_fill_qty}->{confirmed_fill_qty}"
                ),
                code=code,
                market=order.get("market"),
                side=side,
                qty=incremental_fill_qty,
                price=float(fill_price or 0.0),
                fee=0.0,
                tax=0.0,
                # Holdings fallback has no authoritative execution timestamp.
                # Use this reconciliation observation time so distinct partial
                # fills do not collapse under the fallback uniqueness key.
                filled_at=tick_ts,
                raw_json={
                    "promotion_source": "kis_holdings_fallback",
                    "promoted_from_status": status,
                    "holding_qty": holding_qty,
                    "pre_order_holding_qty": pre_order_holding_qty,
                    "holding_delta": delta,
                    "submitted_qty": submitted_qty,
                    "requested_qty": requested_qty,
                    "previous_confirmed_fill_qty": previous_confirmed_fill_qty,
                    "confirmed_fill_qty": confirmed_fill_qty,
                    "confirmed_fill_notional": confirmed_fill_notional,
                    "incremental_fill_qty": incremental_fill_qty,
                    "ccld_status": "timeout",
                    "entry_ts": order_time.isoformat() if hasattr(order_time, "isoformat") else str(order_time),
                    "entry_meta": request_json.get("entry_meta") or {},
                    "entry_exit_plan": request_json.get("entry_exit_plan") or {},
                },
                fill_meta_json={
                    "fill_source": "BROKER_EXECUTION" if broker_fill_price is not None else "kis_holdings_fallback",
                    "price_confirmed": broker_fill_price is not None,
                    "promoted_from_status": status,
                    "ccld_status": "timeout",
                    "entry_ts": order_time.isoformat() if hasattr(order_time, "isoformat") else str(order_time),
                },
            )

            def _apply_promoted_buy_position(*, _conn=None):
                kwargs = dict(
                    env=env,
                    strategy=strategy,
                    sid=int(order.get("sid") or 1),
                    mode=int(order.get("mode") or 1),
                    code=code,
                    market=order.get("market"),
                    side="BUY",
                    qty=incremental_fill_qty,
                    price=float(fill_price or 0.0),
                    fee=0.0,
                    tax=0.0,
                    filled_at=tick_ts,
                    entry_meta_json=request_json.get("entry_meta") or {},
                    entry_exit_plan=request_json.get("entry_exit_plan") or {},
                    portfolio_epoch_id=str(order.get("portfolio_epoch_id") or "") or None,
                    position_cycle_id=str(order.get("position_cycle_id") or "") or None,
                    order_id=str(order.get("order_id") or "") or None,
                    buy_application_cumulative_qty=confirmed_fill_qty,
                )
                if _conn is not None:
                    kwargs["_conn"] = _conn
                return positions_repo.apply_fill(**kwargs)
            # Both records must commit or roll back together on the actual
            # production repository path, never on a fake broker endpoint.
            atomic_buy = bool(
                side == "BUY"
                and isinstance(fills_repo, FillsRepo)
                and isinstance(positions_repo, PositionsRepo)
                and isinstance(orders_repo, OrdersRepo)
                and fills_repo.engine is positions_repo.engine
                and fills_repo.engine is orders_repo.engine
            )
            if atomic_buy:
                with fills_repo.engine.begin() as conn:
                    fills_repo.upsert_fill(**fill_kwargs, _conn=conn)
                    _apply_promoted_buy_position(_conn=conn)
            else:
                fills_repo.upsert_fill(**fill_kwargs)
                if side == "BUY" and positions_repo is not None:
                    _apply_promoted_buy_position()
            if side == "BUY" and positions_repo is not None:
                logger.warning(
                    "[RECONCILE][BUY_POSITION_APPLY] code=%s incremental_qty=%s cumulative_qty=%s cycle=%s epoch=%s source=kis_holdings_fallback",
                    code,
                    incremental_fill_qty,
                    confirmed_fill_qty,
                    order.get("position_cycle_id"),
                    order.get("portfolio_epoch_id"),
                )
                if (
                    is_pyramid_add
                    and confirmed_fill_qty >= int(submitted_qty or 0) > 0
                    and next_status == "FILLED"
                ):
                    stage_avg_fill_price = (
                        confirmed_fill_notional / float(confirmed_fill_qty)
                        if confirmed_fill_notional > 0 and confirmed_fill_qty > 0
                        else float(fill_price or 0.0)
                    )
                    positions_repo.mark_pyramid_add_fill(
                        env=env,
                        strategy=strategy,
                        sid=int(order.get("sid") or 1),
                        mode=int(order.get("mode") or 1),
                        code=code,
                        position_cycle_id=str(order.get("position_cycle_id") or ""),
                        portfolio_epoch_id=str(order.get("portfolio_epoch_id") or "") or None,
                        target_level=int(request_json.get("level") or 0),
                        client_order_key=client_order_key,
                        filled_qty=confirmed_fill_qty,
                        requested_qty=int(submitted_qty or 0),
                        fill_price=float(stage_avg_fill_price or 0.0),
                        filled_at=tick_ts,
                        pre_order_avg_buy_price=_to_float(request_json.get("pre_order_avg_buy_price")),
                        pre_order_stop_price=_to_float(request_json.get("pre_order_stop_price")),
                    )
            promoted_fills += 1
            promoted_codes.append(code)
            logger.warning(
                "[RECONCILE][PROMOTE_FILL] env=%s source=kis_holdings_fallback ccld_status=timeout code=%s kis_odno=%s from=%s to=%s incremental_qty=%s cumulative_qty=%s holding_qty=%s delta=%s submitted_qty=%s",
                env,
                code,
                kis_odno,
                status,
                next_status,
                incremental_fill_qty,
                confirmed_fill_qty,
                holding_qty,
                delta,
                submitted_qty,
            )
        else:
            logger.info(
                "[RECONCILE][PROMOTE_HOLD] env=%s code=%s from=%s to=%s holding_qty=%s pre_order_holding_qty=%s delta=%s submitted_qty=%s",
                env,
                code,
                status,
                next_status,
                holding_qty,
                pre_order_holding_qty,
                delta,
                submitted_qty,
            )
        logger.info(
            "[POSITION_AGE][ENTRY_TS] code=%s source=promote_fill.detected_time entry_ts=%s",
            code,
            order_time.isoformat() if hasattr(order_time, "isoformat") else str(order_time),
        )
    logger.info(
        "[KR_RECONCILE][PROMOTION_LANE] elapsed_ms=%.1f open_candidates=%s "
        "terminal_candidates=%s proof_pruned=%s holding_pruned=%s "
        "promoted_orders=%s promoted_fills=%s",
        1000.0 * (time.monotonic() - promotion_started),
        current_open_orders,
        max(0, len(candidate_orders) - current_open_orders),
        terminal_proof_pruned,
        terminal_holding_pruned,
        promoted_orders,
        promoted_fills,
    )
    return {"orders": promoted_orders, "fills": promoted_fills, "codes": promoted_codes}


def _restore_entry_meta_for_promoted_positions(
    *,
    env: str,
    strategy: str,
    engine,
    orders_repo: OrdersRepo,
    positions_repo: PositionsRepo,
    ledger_repo: LedgerEventsRepo,
) -> int:
    """KIS holdings 복구 포지션에 entry_meta를 복원한다 (PB1_RECONCILE_RESTORE_ENTRY_META=1 시).

    복원 우선순위:
    1. orders.entry_meta_json (BUY order 중 code와 매칭되는 최신)
    2. ledger ORDER_INTENT payload
    3. 없으면 POLICY_MISSING 유지 (SWING_SAFE fallback 금지)
    """
    import json as _json

    if os.getenv("PB1_RECONCILE_RESTORE_ENTRY_META", "1") != "1":
        return 0

    try:
        import sqlalchemy as _sa
        with engine.connect() as _conn:
            rows = _conn.execute(
                _sa.text(
                    "SELECT code, position_meta, entry_meta_json, position_cycle_id, portfolio_epoch_id, position_origin FROM positions "
                    "WHERE env = :env AND strategy = :strategy AND status = 'OPEN' AND qty > 0"
                ),
                {"env": env, "strategy": strategy},
            ).fetchall()
    except Exception as exc:
        logger.warning("[RECONCILE][META_RESTORE][ERROR] step=load_positions err=%s", exc)
        return 0

    restored_count = 0
    for row in rows or []:
        _row = _as_dict(row) if not isinstance(row, tuple) else None
        code = _normalize_code(row[0] if isinstance(row, tuple) else _row.get("code"))
        existing_meta = row[1] if isinstance(row, tuple) else _row.get("position_meta")
        existing_entry_meta = row[2] if isinstance(row, tuple) else _row.get("entry_meta_json")
        position_cycle_id = row[3] if isinstance(row, tuple) else _row.get("position_cycle_id")
        portfolio_epoch_id = row[4] if isinstance(row, tuple) else _row.get("portfolio_epoch_id")
        position_origin = row[5] if isinstance(row, tuple) else _row.get("position_origin")

        if isinstance(existing_meta, str):
            try:
                existing_meta = _json.loads(existing_meta)
            except Exception:
                existing_meta = {}
        existing_meta = existing_meta or {}

        if isinstance(existing_entry_meta, str):
            try:
                existing_entry_meta = _json.loads(existing_entry_meta)
            except Exception:
                existing_entry_meta = {}
        existing_entry_meta = existing_entry_meta or {}

        # Imported/recovery cycles have no inherited historical provenance.
        # However a strictly verified, explicitly recovered frozen BUY contract
        # must not be reset to POLICY_MISSING by the periodic metadata lane.
        # This does NOT confer SYSTEM ownership or enable symbol-level fallback.
        if position_origin in {"IMPORTED", "RECOVERY"}:
            recovered = existing_meta.get("contract_recovery_20261027")
            frozen_hash = str(existing_entry_meta.get("entry_contract_sha256") or "")
            frozen_plan = existing_entry_meta.get("exit_policy_family")
            if (isinstance(recovered, dict)
                    and recovered.get("source_buy_order_id")
                    and len(frozen_hash) == 64
                    and frozen_plan
                    and recovered.get("imported_cycle_id") == position_cycle_id):
                logger.info(
                    "[RECONCILE][META_RESTORE][VERIFIED_IMPORT_PRESERVE] "
                    "code=%s cycle=%s action=KEEP_FROZEN_POLICY",
                    code, position_cycle_id,
                )
            continue

        # PR261: once the verified imported lot is rebound to its original
        # SYSTEM BUY cycle, this legacy metadata repair lane is NOT the plan
        # owner. In particular, its no-metadata fallback clears
        # force_eod_close=False, which would violate frozen DAY_TRADE policy.
        proof = existing_meta.get("frozen_contract_recovery")
        if position_origin == "SYSTEM" and isinstance(proof, dict):
            source_hash = str(proof.get("entry_contract_sha256") or "")
            entry_hash = str(existing_entry_meta.get("entry_contract_sha256") or "")
            if len(source_hash) == 64 and entry_hash == source_hash and proof.get("source_buy_order_id"):
                logger.info(
                    "[RECONCILE][META_RESTORE][FROZEN_BUY_SKIP] code=%s cycle=%s "
                    "action=PRESERVE_ENTRY_EXIT_PLAN",
                    code, position_cycle_id,
                )
                continue

        # A SYSTEM position can already contain same-lifecycle entry metadata
        # from an earlier reconcile/fill.  Do not skip it merely because
        # book/horizon exists: older code may have restored JSON metadata while
        # leaving top-level POLICY_MISSING sentinels behind.
        entry_meta_from_position = None
        if existing_entry_meta.get("book") or existing_entry_meta.get("trade_horizon"):
            entry_meta_from_position = existing_entry_meta

        # 1. 동일 cycle/epoch의 orders.entry_meta_json만 조회
        entry_meta_from_order = None
        try:
            import sqlalchemy as _sa
            with engine.connect() as _conn:
                order_row = _conn.execute(
                    _sa.text(
                        "SELECT entry_meta_json FROM orders "
                        "WHERE env = :env AND strategy = :strategy AND code = :code AND side = 'BUY' "
                        "AND position_cycle_id = :cycle_id AND portfolio_epoch_id = :epoch_id "
                        "AND entry_meta_json IS NOT NULL "
                        "ORDER BY created_at DESC LIMIT 1"
                    ),
                    {"env": env, "strategy": strategy, "code": code, "cycle_id": position_cycle_id, "epoch_id": portfolio_epoch_id},
                ).fetchone()
            if order_row:
                raw = order_row[0]
                if isinstance(raw, str):
                    try:
                        raw = _json.loads(raw)
                    except Exception:
                        raw = {}
                if isinstance(raw, dict) and (raw.get("book") or raw.get("trade_horizon")):
                    entry_meta_from_order = raw
        except Exception as exc:
            logger.warning(
                "[RECONCILE][META_RESTORE] code=%s step=orders err=%s", code, exc
            )

        # Ledger rows have no cycle/epoch columns and cannot prove current-cycle
        # ownership; they are diagnostic only, never a restoration source.
        entry_meta_from_ledger = None

        resolved_meta = entry_meta_from_position or entry_meta_from_order or entry_meta_from_ledger
        if not resolved_meta:
            logger.warning(
                "[RECONCILE][META_RESTORE][POLICY_MISSING] code=%s action=keep_policy_missing_no_swing_safe_fallback",
                code,
            )
            try:
                import sqlalchemy as _sa
                with engine.begin() as _conn:
                    _conn.execute(
                        _sa.text(
                            "UPDATE positions SET entry_thesis = COALESCE(entry_thesis, 'POLICY_MISSING'), "
                            "exit_policy_family = COALESCE(exit_policy_family, 'POLICY_MISSING'), "
                            "force_eod_close = FALSE, policy_source = COALESCE(policy_source, 'missing') "
                            "WHERE env = :env AND strategy = :strategy AND code = :code "
                            "AND position_cycle_id = :cycle_id AND portfolio_epoch_id = :epoch_id "
                            "AND status = 'OPEN' AND qty > 0"
                        ),
                        {
                            "env": env,
                            "strategy": strategy,
                            "code": code,
                            "cycle_id": position_cycle_id,
                            "epoch_id": portfolio_epoch_id,
                        },
                    )
            except Exception as exc:
                logger.warning("[RECONCILE][META_RESTORE][POLICY_MISSING_UPDATE_FAIL] code=%s err=%s", code, exc)
            continue

        try:
            import sqlalchemy as _sa
            update_payload = {
                **existing_meta,
                "book": resolved_meta.get("book"),
                "trade_horizon": resolved_meta.get("trade_horizon"),
            }
            if resolved_meta.get("exit_policy_family"):
                update_payload["exit_policy_family"] = resolved_meta["exit_policy_family"]
            source = resolved_meta.get("meta_source") or (
                "position_entry_meta" if entry_meta_from_position is not None else "order_meta"
            )
            update_payload["meta_source"] = source

            # Same-cycle/epoch BUY metadata is authoritative enough to clear a
            # stale POLICY_MISSING sentinel.  Keep the two horizon vocabularies
            # explicit: entry_meta uses DAY_PROTECT/SWING_CARRY/CORE_CARRY,
            # while the EntryExitPlan top-level contract uses DAY_TRADE/SWING/CORE.
            recovered_horizon_raw = str(resolved_meta.get("trade_horizon") or "").strip().upper()
            recovered_horizon = {
                "DAY_PROTECT": "DAY_TRADE",
                "SWING_CARRY": "SWING",
                "CORE_CARRY": "CORE",
            }.get(recovered_horizon_raw, recovered_horizon_raw or None)
            recovered_exit_family = str(resolved_meta.get("exit_policy_family") or "").strip() or None
            recovered_policy_source = str(resolved_meta.get("policy_source") or "").strip() or "recovered_order_meta"

            with engine.begin() as _conn:
                _conn.execute(
                    _sa.text(
                        "UPDATE positions SET "
                        "position_meta = :meta, entry_meta_json = :emeta, "
                        "entry_thesis = CASE "
                        "  WHEN :entry_thesis IS NOT NULL THEN :entry_thesis "
                        "  WHEN entry_thesis = 'POLICY_MISSING' THEN NULL "
                        "  ELSE entry_thesis END, "
                        "trade_horizon = COALESCE(:trade_horizon, trade_horizon), "
                        "exit_policy_family = CASE "
                        "  WHEN :exit_policy_family IS NOT NULL THEN :exit_policy_family "
                        "  WHEN exit_policy_family = 'POLICY_MISSING' THEN NULL "
                        "  ELSE exit_policy_family END, "
                        "eod_action = COALESCE(:eod_action, eod_action), "
                        "force_eod_close = COALESCE(:force_eod_close, force_eod_close), "
                        "policy_source = :policy_source, "
                        "policy_version = COALESCE(:policy_version, policy_version), "
                        "entry_reason = COALESCE(:entry_reason, entry_reason), "
                        "entry_style_selected = COALESCE(:entry_style_selected, entry_style_selected) "
                        "WHERE env = :env AND strategy = :strategy AND code = :code "
                        "AND position_cycle_id = :cycle_id AND portfolio_epoch_id = :epoch_id "
                        "AND status = 'OPEN'"
                    ),
                    {
                        "meta": _json.dumps(update_payload),
                        "emeta": _json.dumps(resolved_meta),
                        "entry_thesis": resolved_meta.get("entry_thesis"),
                        "trade_horizon": recovered_horizon,
                        "exit_policy_family": recovered_exit_family,
                        "eod_action": resolved_meta.get("eod_action"),
                        "force_eod_close": resolved_meta.get("force_eod_close"),
                        "policy_source": recovered_policy_source,
                        "policy_version": resolved_meta.get("policy_version"),
                        "entry_reason": resolved_meta.get("entry_reason"),
                        "entry_style_selected": resolved_meta.get("entry_style_selected"),
                        "env": env,
                        "strategy": strategy,
                        "code": code,
                        "cycle_id": position_cycle_id,
                        "epoch_id": portfolio_epoch_id,
                    },
                )
            restored_count += 1
            logger.info(
                "[RECONCILE][META_RESTORE][OK] env=%s code=%s book=%s horizon=%s source=%s",
                env,
                code,
                resolved_meta.get("book"),
                resolved_meta.get("trade_horizon"),
                source,
            )
        except Exception as exc:
            logger.warning(
                "[RECONCILE][META_RESTORE][FAIL] code=%s err=%s", code, exc
            )

    return restored_count



def _verified_kr_cumulative_sell_evidence(
    row: dict[str, Any], *,
    source_order: dict[str, Any] | None,
    side: str,
    trade_date: date,
    kis_odno: str | None,
    env: str,
) -> dict[str, Any] | None:
    """Order-level KIS cumulative execution proof, never an invented trade.

    VTTC0081R practice returns tot_ccld_qty + tot_ccld_amt without
    ccld_no/ccld_qty/ccld_prc. Only an EXACT, FULL, positive cumulative
    SELL (full or partial) with a durable (date, code, side, ODNO)
    matched source may produce one synthetic *identifier* for a real
    broker aggregate. The stable ID represents an evolving cumulative
    snapshot, never a new individual broker trade; no automatic re-sell.
    """
    from decimal import Decimal, InvalidOperation
    import hashlib

    if side != "SELL" or not source_order or not kis_odno:
        return None
    if _first_value(row, ["ccld_no", "trade_id", "exec_id"]):
        return None  # Individual executions use the original exact-fill route.
    if _parse_side(row) != "SELL":
        return None
    code = _normalize_code(_first_value(row, ["pdno", "stck_shrn_iscd", "code"]))
    if (
        code != _normalize_code(source_order.get("code"))
        or str(source_order.get("side") or "").upper() != "SELL"
        or str(source_order.get("kis_odno") or source_order.get("broker_order_id") or "").strip() != str(kis_odno).strip()
        or str(_first_value(row, ["odno", "ODNO", "ordno"]) or "").strip() != str(kis_odno).strip()
        or _parse_date_time(row).date() != trade_date
    ):
        return None
    if env == "practice" and source_order.get("strategy") == "pb1_pullback_close":
        from trader.kr.native_cumulative_amount import exact_pair
        pair = exact_pair(row, source_order.get("qty"))
        if pair is None:
            return None
        actual, total = pair
    else:
        requested = _to_int(source_order.get("qty"))
        actual = _to_int(row.get("tot_ccld_qty"))
        if not requested or requested <= 0 or actual is None or not (0 < actual <= requested):
            return None
        try:
            total = Decimal(str(row.get("tot_ccld_amt") or ""))
        except (InvalidOperation, ValueError):
            return None
        if not total.is_finite() or total <= 0:
            return None
    # Price is derived solely from actual KIS executed notional and quantity,
    # never from an order limit or displayed market quote.
    avg = total / Decimal(actual)
    if not avg.is_finite() or avg <= 0:
        return None
    # KIS publishes both executed total and avg_prvs. A contradictory
    # monetary pair is not authoritative economic evidence.
    try:
        broker_avg = Decimal(str(row.get("avg_prvs") or ""))
    except (InvalidOperation, ValueError):
        return None
    if not broker_avg.is_finite() or broker_avg <= 0:
        return None
    if abs(avg - broker_avg) > max(Decimal("1"), broker_avg * Decimal("0.001")):
        return None
    # Scope this aggregate fill identifier to account/date/order/symbol.
    # It is a deterministic database evidence key, NOT a KIS trade number.
    account_scope = hashlib.sha256(get_account_key(env=env).encode("utf-8")).hexdigest()
    evidence = f"KR_KIS_CUM:{account_scope}:{trade_date:%Y%m%d}:{kis_odno}:{code}:SELL"
    return {
        "qty": actual,
        "notional": float(total),
        "avg_price": float(avg),
        "evidence_id": evidence,
        "kind": "KIS_ORDER_CUMULATIVE_EXECUTION",
    }



def _verified_kr_cumulative_buy_evidence(
    row: dict[str, Any], *, source_order: dict[str, Any] | None,
    side: str, trade_date: date, kis_odno: str | None, env: str,
) -> dict[str, Any] | None:
    """A BUY order cumulative snapshot is not an individual execution.

    Source identity, date, monotonic quantity and executed notional are
    mandatory. Never fill from a displayed quote or unscoped symbol.
    """
    from decimal import Decimal, InvalidOperation
    import hashlib

    if side != "BUY" or not source_order or not kis_odno:
        return None
    if _first_value(row, ["ccld_no", "trade_id", "exec_id"]):
        return None
    if _parse_side(row) != "BUY":
        return None
    code = _normalize_code(_first_value(row, ["pdno", "stck_shrn_iscd", "code"]))
    if (
        code != _normalize_code(source_order.get("code"))
        or str(source_order.get("side") or "").upper() != "BUY"
        or str(source_order.get("kis_odno") or source_order.get("broker_order_id") or "").strip() != str(kis_odno).strip()
        or str(_first_value(row, ["odno", "ODNO", "ordno"]) or "").strip() != str(kis_odno).strip()
        or _parse_date_time(row).date() != trade_date
    ):
        return None
    requested = _to_int(source_order.get("qty"))
    actual = _to_int(row.get("tot_ccld_qty"))
    if not requested or not actual or not (0 < actual <= requested):
        return None
    try:
        total = Decimal(str(row.get("tot_ccld_amt") or ""))
    except (InvalidOperation, ValueError):
        return None
    if not total.is_finite() or total <= 0:
        return None
    avg = total / Decimal(actual)
    if not avg.is_finite() or avg <= 0:
        return None
    if row.get("avg_prvs") not in (None, ""):
        try:
            displayed_avg = Decimal(str(row["avg_prvs"]))
        except (InvalidOperation, ValueError):
            return None
        if not displayed_avg.is_finite() or displayed_avg <= 0:
            return None
        if abs(avg - displayed_avg) > max(Decimal("1"), displayed_avg * Decimal("0.001")):
            return None
    account_scope = hashlib.sha256(get_account_key(env=env).encode("utf-8")).hexdigest()
    return {
        "qty": actual, "notional": float(total), "avg_price": float(avg),
        "evidence_id": f"KR_KIS_CUM:{account_scope}:{trade_date:%Y%m%d}:{kis_odno}:{code}:BUY",
        "kind": "KIS_ORDER_CUMULATIVE_EXECUTION",
    }



def _kr_source_has_individual_sell_fills(
    *, fills_repo: FillsRepo, source_order: dict[str, Any], env: str,
    side: str = "SELL",
) -> bool:
    """Never duplicate individual executions with a cumulative BUY or SELL snapshot."""
    order_id = str(source_order.get("order_id") or "").strip()
    if not order_id:
        return True  # fail closed
    schema = schema_for_engine(fills_repo.engine)
    with fills_repo.engine.connect() as conn:
        rows = conn.execute(sa.select(
            schema.fills.c.fill_meta_json,
        ).where(sa.and_(
            schema.fills.c.env == env,
            schema.fills.c.order_id == uuid_value_for_url(str(fills_repo.engine.url), order_id),
            schema.fills.c.side == side,
        ))).all()
    for item in rows:
        meta = _json_dict(item[0])
        if str(meta.get("fill_source") or "") != "daily_ccld_order_cumulative":
            return True
    return False


def _kr_atomic_execution_evidence(
    *, cumulative_sell_evidence: dict[str, Any] | None,
    cumulative_buy_evidence: dict[str, Any] | None,
    filled_price: float | None, filled_qty: int,
) -> dict[str, Any]:
    """Map verified KIS evidence to the existing atomic settlement contract.

    Aggregate order-average price is not an individual execution: never pass
    its cumulative quantity as execution_qty (which would double-count).
    """
    if cumulative_sell_evidence and cumulative_buy_evidence:
        raise ValueError("KR_ATOMIC_AMBIGUOUS_CUMULATIVE_SIDE")
    aggregate = cumulative_sell_evidence or cumulative_buy_evidence
    if aggregate is not None:
        avg = _to_float(aggregate.get("avg_price"))
        qty = _to_int(aggregate.get("qty"))
        notional = _to_float(aggregate.get("notional"))
        if avg is None or avg <= 0 or not qty or qty <= 0 or notional is None or notional <= 0:
            raise ValueError("KR_ATOMIC_CUMULATIVE_PRICE_PROOF_INVALID")
        return {
            "evidence_type": "KIS_ORDER_CUMULATIVE_ACTUAL",
            "execution_price": avg,
            "execution_qty": None,
        }
    return {
        "evidence_type": "KIS_EXECUTION_ACTUAL",
        "execution_price": filled_price,
        "execution_qty": int(filled_qty),
    }


def _defer_native_priced_buy_claim(
    *, atomic_writer_active: bool, side: str, source_order: dict | None,
    request_json: dict, filled_qty: int | None, filled_price: float | None,
) -> bool:
    """Never satisfy an owned BUY before its native-priced fill is durable.

    This applies even to a *price-only* late recovery where a prior holdings
    promotion already applied all quantity (incremental quantity = 0).
    """
    return bool(
        not atomic_writer_active
        and side == "BUY"
        and source_order
        and request_json.get("enforce_entry_contract") is True
        and filled_qty
        and filled_price is not None
    )


def reconcile_today(*, engine, kis: KisAPI, ctx: RunContext, trade_date: date | None = None, require_authoritative: bool = False, strict_sell_targets: dict[str, tuple[str, int]] | None = None, strict_sell_order_ids: dict[str, str] | None = None, strict_sell_epoch_id: str | None = None, target_ack: tuple[str, str, str, str] | None = None, _inbox_evidence: tuple[dict, dict] | None = None, _current_only: bool = False) -> dict[str, object]:
    # Target is (symbol, side, native ODNO, durable client key). This is
    # positive-only fast settlement, NOT a complete account truth result.
    if target_ack is not None and (require_authoritative or strict_sell_targets is not None or strict_sell_order_ids is not None):
        raise ValueError("KR_TARGET_ACK_SCOPE_CONFLICT")
    if strict_sell_order_ids is not None and (
        strict_sell_targets is None or not strict_sell_epoch_id
        or set(strict_sell_order_ids) != set(strict_sell_targets)
    ):
        raise RuntimeError("KR_CUMULATIVE_REPAIR_STRICT_SOURCE_CONTRACT_INVALID")
    env = ctx.env
    env_run_id = (os.getenv("TRADER_RUN_ID") or "").strip() or None
    reconcile_run_id = _resolve_reconcile_run_id(
        engine,
        getattr(ctx, "run_id", None),
        env_run_id,
    )
    strategy = ctx.strategy
    # One authenticated KIS account/ACTIVE trading-epoch boundary for the
    # entire KR reconciliation. Legacy offline fixtures may have no enforced
    # epoch; production must never silently downgrade a failed lookup.
    from trader.kr.recovery_scope_20261104 import (
        resolve_kr_recovery_scope, order_matches_recovery_scope,
    )
    kr_scope = resolve_kr_recovery_scope(engine=engine, env=env, kis=kis)
    if trade_date is not None and not isinstance(trade_date, date):
        raise TypeError("trade_date must be a datetime.date")
    today = (trade_date or now_kst().date()).strftime("%Y%m%d")
    if target_ack is not None:
        if (env != "practice" or strategy != "pb1_pullback_close" or kr_scope is None
                or today != now_kst().strftime("%Y%m%d")
                or len(target_ack) != 4
                or target_ack[0] == "122630" or len(target_ack[0]) != 6
                or not target_ack[0].isdigit() or target_ack[1] not in {"BUY", "SELL"}
                or not target_ack[2].isdigit() or not target_ack[3]):
            raise ValueError("KR_TARGET_ACK_SCOPE_UNPROVEN")
    if _inbox_evidence is not None and target_ack is None:
        raise ValueError("KR_INBOX_TARGET_REQUIRED")
    if (target_ack is None and not require_authoritative and strict_sell_targets is None
            and trade_date is None and env == "practice" and strategy == "pb1_pullback_close"
            and kr_scope is not None and os.getenv("WSL_RUN_MARKET") == "KR"
            and os.getenv("KR_FILL_EVIDENCE_COLLECTOR_ENABLED", "1") == "1"):
        _inbox_started = time.monotonic()
        _inbox_committed = None
        try:
            from trader.kr.fill_evidence_inbox import drain
            _inbox_committed = drain(engine=engine,kis=kis,ctx=ctx,scope=kr_scope,day=now_kst().date())
        except Exception as exc:
            logger.warning("[KR_FILL_INBOX][REPLAY_DEFERRED] type=%s action=CANONICAL_FULL_RECONCILE",type(exc).__name__)
        finally:
            logger.info("[KR_LATENCY][CCLD_INBOX_DRAIN] elapsed_ms=%.3f committed=%s",
                        1000.0 * (time.monotonic() - _inbox_started), _inbox_committed)
    degraded_reason: str | None = None
    _ccld_started = time.monotonic()
    try:
        if _inbox_evidence is not None:
            from trader.kr.fill_evidence_inbox import native_economics, scope_key
            ident, raw = _inbox_evidence
            if (ident.get("scope") != scope_key(kr_scope,now_kst().date())
                    or native_economics(raw,ident) is None):
                raise ValueError("KR_INBOX_EVIDENCE_SCOPE")
            resp = {"rt_cd":"0","output1":[raw]}
        elif require_authoritative:
            # Complete pagination is required for a replay claiming to repair
            # missing KIS SELL economics. A partial page/HTTP timeout is never
            # proof that an order did not fill; retain its unresolved fence.
            from trader.kr.runtime_integrity_20260929 import _daily_ccld_all_pages_for_date
            resp = _daily_ccld_all_pages_for_date(
                kis, trade_date or now_kst().date(),
            )
        elif target_ack is not None:
            resp = kis.inquire_daily_ccld(start_date=today, end_date=today,
                                         exact_symbol=target_ack[0], exact_order_no=target_ack[2])
        else:
            resp = kis.inquire_daily_ccld(start_date=today, end_date=today)
    except KisTemporaryError as exc:
        logger.warning("[RECONCILE][DEGRADED] temporary error: %s", exc)
        degraded_reason = "temporary"
        resp = {"output1": [], "output2": []}
    _ccld_fetch_ms = (time.monotonic() - _ccld_started) * 1000.0
    logger.info(
        "[KR_LATENCY][CCLD_FETCH] date=%s elapsed_ms=%.3f authoritative=%s degraded=%s",
        today, _ccld_fetch_ms, int(require_authoritative), degraded_reason,
    )
    if not isinstance(resp, dict):
        degraded_reason = degraded_reason or "invalid_response"
        resp = {"output1": [], "output2": []}
    if target_ack is not None and (
        str(resp.get("rt_cd") or "") != "0" or resp.get("_diag_stub")
        or resp.get("_stub") or resp.get("_ccld_status")
    ):
        return {"ok": False, "target_only": True, "fills": 0, "orders": 0,
                "reason": "KR_TARGET_ACK_BROKER_UNVERIFIED"}
    if require_authoritative and (
        str(resp.get("rt_cd") or "") != "0"
        or not resp.get("_sep29_complete")
        or resp.get("_diag_stub")
        or resp.get("_ccld_status")
    ):
        raise RuntimeError("KR_KIS_EXECUTION_EVIDENCE_NOT_AUTHORITATIVE")
    # KIS domestic daily-ccld contract: output1 contains order/execution rows.
    # output2 is an aggregate summary and must never be promoted into an order.
    rows = resp.get("output1") or []
    ccld_status = str(resp.get("_ccld_status") or ("ok" if isinstance(resp, dict) else "unknown"))
    if isinstance(rows, dict):
        rows = [rows]
    if strict_sell_targets is not None:
        if not require_authoritative or env != "practice" or trade_date is None:
            raise RuntimeError("KR_CUMULATIVE_REPAIR_NEEDS_PRACTICE_FULL_PAGES_AND_DAY")
        if not strict_sell_targets:
            raise RuntimeError("KR_CUMULATIVE_REPAIR_EMPTY_ALLOWLIST")
        # Preflight ALL required targets before the first DB write. Never
        # attempt a subset because a KIS page was dropped or incomplete.
        from scripts.kr244_kis_readonly_probe import evaluate_broker_sell_evidence
        proof = evaluate_broker_sell_evidence(
            rows, trade_date, expected=strict_sell_targets,
        )
        if (
            int(proof.get("orders_checked") or 0) != len(strict_sell_targets)
            or int(proof.get("orders_verified") or 0) != len(strict_sell_targets)
        ):
            raise RuntimeError("KR_CUMULATIVE_REPAIR_KIS_EVIDENCE_INCOMPLETE")
    orders_repo = OrdersRepo(engine)
    fills_repo = FillsRepo(engine)
    positions_repo = PositionsRepo(engine)
    ledger_repo = LedgerEventsRepo(engine)
    reconcile_repo = ReconcileLogRepo(engine)

    # P0-E: one scoped read for repeated historical KIS rows in the
    # canonical CURRENT-DAY PB1 reconciliation. This does NOT skip daily
    # KIS proof, owner attribution, source/ACK health or economic writes.
    # If bulk proof is absent, truncated or inapplicable, retain the exact
    # per-row fail-closed lookup. Original-day repairs/target inbox stay
    # untouched.
    _bulk_source_index = None
    _bulk_source_stats = {
        "source_hits": 0, "source_misses": 0,
        "source_ambiguous": 0, "exact_lookup_calls": 0,
        "bulk_read_ms": 0.0,
    }
    _bulk_source_day = trade_date or now_kst().date()
    if (env == "practice" and kr_scope is not None
            and _bulk_source_day == now_kst().date()
            and not require_authoritative and strict_sell_targets is None
            and target_ack is None and _inbox_evidence is None
            and len(rows or []) >= 4
            and os.getenv("KR_RECONCILE_BULK_SOURCE_LOOKUP_ENABLED", "1") == "1"
            and hasattr(orders_repo, "index_original_orders_for_kr_reconcile")):
        _bulk_started = time.monotonic()
        try:
            _bulk_source_index = orders_repo.index_original_orders_for_kr_reconcile(
                env, trade_date=_bulk_source_day,
                account_id=kr_scope.account_key,
                trading_epoch_id=kr_scope.trading_epoch_id,
            )
            _bulk_source_stats["bulk_read_ms"] = round(
                (time.monotonic() - _bulk_started) * 1000, 3,
            )
            logger.info(
                "[KR_LATENCY][BULK_ORDER_SOURCE] keys=%s elapsed_ms=%.3f "
                "order_authorization=0",
                len(_bulk_source_index) if _bulk_source_index is not None else -1,
                _bulk_source_stats["bulk_read_ms"],
            )
        except Exception as exc:
            logger.warning(
                "[KR_RECONCILE][BULK_SOURCE_UNAVAILABLE] type=%s "
                "action=PER_ROW_EXACT_LOOKUP", type(exc).__name__,
            )
            _bulk_source_index = None
    order_count = 0
    fill_count = 0
    terminal_replay_skips = 0
    verified_infinite_owner_orders = 0
    filled_codes: list[str] = []
    execution_claim_observation_failures: list[dict[str, str]] = []
    # Read-only per-row attribution: includes every early-continue path.
    from trader.kr.reconcile_latency import ReconcileLatency
    _kr_reconcile_latency = ReconcileLatency()
    _ccld_apply_started = time.monotonic()
    for row in rows or []:
        _kr_reconcile_latency.new_row()
        broker_row = dict(row or {}) if isinstance(row, dict) else {"kis_row": row}
        raw_code = _first_value(broker_row, ["pdno", "stck_shrn_iscd", "code"])
        code = _normalize_code(raw_code)
        side = _parse_side(broker_row)
        if target_ack is not None:
            actual_odno = str(_first_value(broker_row, ["odno", "ODNO", "ordno"]) or "").strip()
            actual_date = str(_first_value(broker_row, ["ord_dt", "trd_dt", "ccld_dt", "ord_date", "date"]) or "").replace("-", "")
            positive_qty = _to_int(_first_value(broker_row, ["tot_ccld_qty", "ccld_qty", "filled_qty"])) or 0
            positive_price = _to_float(_first_value(broker_row, ["ccld_prc", "avg_prvs", "filled_price"])) or 0.0
            positive_notional = _to_float(_first_value(broker_row, ["tot_ccld_amt"])) or 0.0
            # The fast ACK probe stays positive-only. The durable inbox may
            # carry an exact zero-fill DAY SELL terminal cancellation, never
            # an ACK/absence or generic zero-quantity row.
            zero_day_cancel = bool(_inbox_evidence is not None
                and _inbox_evidence[0].get("day_v2_cancel") is True
                and side == "SELL" and positive_qty == 0)
            if (code != target_ack[0] or side != target_ack[1]
                    or not actual_odno.isdigit() or actual_odno.zfill(10) != target_ack[2].zfill(10)
                    or actual_date != today or (not zero_day_cancel and (
                        positive_qty <= 0 or not (positive_price > 0 or positive_notional > 0)))):
                continue
        if strict_sell_targets is not None:
            expected_target = strict_sell_targets.get(code)
            source_no = str(_first_value(broker_row, ["odno", "ODNO", "ordno"]) or "").strip().zfill(10)
            if (
                side != "SELL" or expected_target is None
                or source_no != str(expected_target[0]).zfill(10)
                or _parse_date_time(broker_row).date() != trade_date
            ):
                continue
        if raw_code is None or not str(raw_code).strip() or code == "000000" or side not in {"BUY", "SELL"}:
            logger.warning(
                "[RECONCILE][DAILY_CCLD][INVALID_ROW_SKIP] raw_code=%s normalized_code=%s side=%s "
                "keys=%s action=SKIP_NO_DB_WRITE",
                raw_code,
                code,
                side,
                sorted(str(key) for key in broker_row.keys()),
            )
            continue
        qty = _to_int(_first_value(broker_row, ["ord_qty", "qty", "tot_ccld_qty", "ord_qty_sum"])) or 0
        price = _to_float(_first_value(broker_row, ["ord_unpr", "ord_price", "avg_prvs", "ccld_prc"])) or 0.0
        kis_odno = str(_first_value(broker_row, ["odno", "ODNO", "ordno"]) or "").strip() or None
        status = str(_first_value(broker_row, ["ord_stat_cd", "ord_stat", "status"]) or "RECONCILED").strip().upper()
        market = MARKET_MAP.get(code) or str(_first_value(broker_row, ["excg_dvsn_cd", "market"]) or "").strip() or None
        order_time = _parse_date_time(broker_row)
        execution_time, execution_time_source = _parse_execution_time_with_source(broker_row)
        client_order_key = f"{env}:{strategy}:{today}:{code}:{side}:{kis_odno or 'reconcile'}"
        request_json = dict(broker_row)
        source_order = None
        source_response: dict[str, Any] = {}
        _kr_source_lookup_started = time.monotonic()
        if kis_odno:
            try:
                if hasattr(orders_repo, "get_order_by_kis_odno_scoped"):
                    _bulk_hit = False
                    if (_bulk_source_index is not None
                            and order_time.date() == _bulk_source_day):
                        from trader.kr.reconcile_source_bulk import (
                            canonical_order_no,
                        )
                        _source_key = (
                            code, side, order_time.date(),
                            canonical_order_no(kis_odno),
                        )
                        if _source_key in _bulk_source_index:
                            _cached_source = _bulk_source_index[_source_key]
                            if _cached_source is not None:
                                source_order = _cached_source
                                _bulk_hit = True
                                _bulk_source_stats["source_hits"] += 1
                            else:
                                # Ambiguity needs authoritative fresh exact
                                # confirmation, never one arbitrarily selected
                                # source order from a stale/colliding cache.
                                _bulk_source_stats["source_ambiguous"] += 1
                        else:
                            _bulk_source_stats["source_misses"] += 1
                    if not _bulk_hit:
                        _bulk_source_stats["exact_lookup_calls"] += 1
                        source_order = orders_repo.get_order_by_kis_odno_scoped(
                            env, kis_odno,
                            trade_date=order_time.date(), code=code, side=side,
                            **({
                                "account_id": kr_scope.account_key,
                                "trading_epoch_id": kr_scope.trading_epoch_id,
                            } if kr_scope is not None else {}),
                        )
                else:
                    # Compatibility with isolated legacy/mock repositories;
                    # production OrdersRepo must use exact source matching.
                    source_order = orders_repo.get_order_by_kis_odno(env, kis_odno)
            except Exception as exc:
                logger.warning(
                    "[RECONCILE][SOURCE_LOOKUP_FAIL] side=%s code=%s kis_odno=%s err=%s",
                    side, code, kis_odno, exc,
                )
                if kr_scope is not None:
                    raise RuntimeError("KR_RECONCILE_SOURCE_LOOKUP_UNVERIFIED") from exc
        _kr_reconcile_latency.source_lookup(_kr_source_lookup_started)
        if target_ack is not None and (
            not source_order or source_order.get("client_order_key") != target_ack[3]
            or source_order.get("strategy") != "pb1_pullback_close"
            or not source_order.get("position_cycle_id") or not source_order.get("portfolio_epoch_id")
        ):
            raise RuntimeError("KR_TARGET_ACK_DURABLE_SOURCE_MISMATCH")
        if _inbox_evidence is not None:
            from trader.kr.fill_evidence_inbox import native_identity
            if native_identity(source_order,kr_scope,now_kst().date()) != _inbox_evidence[0]:
                raise RuntimeError("KR_INBOX_DURABLE_IDENTITY_CHANGED")
        # KR_INFINITE writes an independent durable intent/fill journal. A
        # fully authenticated KIS row owned by that sleeve must not be
        # synthesized into the PB1 orders/fills ledger. Conversely, any
        # unknown owner, contradictory native quantity, or double claim
        # must preserve the existing fail-closed account boundary.
        if kr_scope is not None and strict_sell_targets is None:
            from trader.kr.infinite.daily_ccld_owner import (
                prove_kr_infinite_daily_owner,
            )
            verified_infinite = prove_kr_infinite_daily_owner(
                engine=engine, scope=kr_scope,
                broker_row=broker_row, code=code, side=side,
                kis_odno=kis_odno, order_date=order_time.date(),
                broker_authenticated=(
                    str(resp.get("rt_cd") or "") == "0"
                    and not resp.get("_diag_stub")
                    and str(resp.get("_ccld_status") or "ok").lower() == "ok"
                ),
            )
            if verified_infinite is not None:
                if source_order is not None:
                    raise RuntimeError("KR_RECONCILE_DOUBLE_OWNER_CLAIM_BLOCK")
                verified_infinite_owner_orders += 1
                logger.info(
                    "[KR_RECONCILE][CROSS_OWNER_VERIFIED] "
                    "owner=%s code=%s side=%s odno=%s filled_qty=%s "
                    "action=SKIP_PB1_ECONOMIC_WRITE",
                    verified_infinite["owner"], code, side,
                    verified_infinite["kis_odno"],
                    verified_infinite["filled_qty"],
                )
                continue
        # Exact dedicated proof above is the only route that can classify a
        # KODEX native execution for the common caller. A lingering PB1 source
        # row is a conflict, not a grant to apply economic fills to a replica.
        from trader.kr.infinite.pb1_write_boundary import reserved_pb1_symbol
        if ((source_order is not None or kr_scope is None or strict_sell_targets is not None)
                and (reserved_pb1_symbol(env=env, strategy=strategy, code=code)
                     or reserved_pb1_symbol(env=env, strategy=(source_order or {}).get("strategy"), code=code))):
            logger.error("[KR_OWNER][PB1_NATIVE_CCLD_WRITE_BLOCK] code=122630 "
                         "reason=DEDICATED_OWNER_UNPROVEN_OR_CONFLICT action=KEEP_UNRESOLVED")
            raise RuntimeError("KR_RECONCILE_KODEX_DEDICATED_OWNER_UNPROVEN")
        if strict_sell_targets is not None and not source_order:
            # A KIS ACK may have succeeded while orders.kis_odno failed to
            # persist (2026-10-30 NeoSem). The strict original-day all-pages
            # broker proof has already passed. Use only a unique successful
            # durable response with exact ODNO/date/symbol/qty/current epoch.
            from trader.kr.cross_day_sell_auto_reconcile import find_strict_original_ack_source
            source_order = find_strict_original_ack_source(
                engine=engine, env=env, strategy=strategy, code=code,
                odno=str(kis_odno or "").zfill(10),
                trade_date=order_time.date(),
                requested_qty=int(strict_sell_targets[code][1]),
            )
            if source_order is not None:
                # The durable ACK (unique source order, original day, code,
                # SELL, qty, current epoch) establishes only the missing
                # broker-order identity. Authoritative KIS execution proof
                # above establishes the quantity and notional separately.
                # Carry this ODNO IN MEMORY for the strict cumulative proof;
                # do not persist an unproven fill or mutate the source row.
                verified_ack_odno = str(kis_odno or "").strip().zfill(10)
                source_order = {
                    **dict(source_order),
                    "kis_odno": verified_ack_odno,
                    "broker_order_id": verified_ack_odno,
                }
        if strict_sell_targets is not None and not source_order:
            raise RuntimeError("KR_CUMULATIVE_REPAIR_DURABLE_SELL_ORDER_NOT_FOUND")
        if kr_scope is not None:
            # Never synthesize a current-account source identity from only a
            # symbol/ODNO; in particular, a prior-account order is not ours.
            if source_order is None:
                logger.error(
                    "[KR_RECONCILE][SOURCE_UNATTRIBUTED] "
                    "code=%s side=%s kis_odno=%s order_date=%s "
                    "epoch=%s action=KEEP_UNRESOLVED_BLOCK_BUY",
                    code, side, str(kis_odno or "MISSING"),
                    order_time.date().isoformat(),
                    kr_scope.trading_epoch_id,
                )
                raise RuntimeError("KR_RECONCILE_SOURCE_UNATTRIBUTED_KEEP_UNRESOLVED")
            with engine.connect() as owner_conn:
                if not order_matches_recovery_scope(
                    conn=owner_conn, schema=schema_for_engine(engine),
                    order=dict(source_order),
                    strategy=str(source_order.get("strategy") or ""),
                    scope=kr_scope,
                ):
                    raise RuntimeError("KR_RECONCILE_SOURCE_OWNER_EPOCH_CHANGED")
        if strict_sell_order_ids is not None:
            if (
                str((source_order or {}).get("order_id") or "") !=
                str(strict_sell_order_ids.get(code) or "")
                or str((source_order or {}).get("trading_epoch_id") or "") !=
                str(strict_sell_epoch_id)
            ):
                raise RuntimeError("KR_CUMULATIVE_REPAIR_ORIGINAL_ORDER_OR_EPOCH_MISMATCH")
            # Epoch can change while the historical KIS GET is in progress.
            # Check the currently active account generation again before writes.
            active_now = active_trading_epoch_id(
                engine, env=env, account_id=get_account_key(env=env, kis=kis),
                required=True,
            )
            if str(active_now) != str(strict_sell_epoch_id):
                raise RuntimeError("KR_CUMULATIVE_REPAIR_ACTIVE_EPOCH_CHANGED")
        if source_order:
            # Native daily-ccld often omits the listing market or supplies
            # the exchange (KRX), not KOSPI/KOSDAQ. The exact scoped durable
            # order is authoritative for the listing market.
            source_market = str(source_order.get("market") or "").strip()
            if source_market:
                market = source_market
            source_request = _json_dict(source_order.get("request_json"))
            source_response = _json_dict(source_order.get("response_json"))
            if side == "BUY":
                source_request = _recover_kr_buy_request_from_response(
                    order=source_order,
                    request_json=source_request,
                    response_json=source_response,
                )
            request_json = {**source_request, "kis_row": broker_row}
            client_order_key = str(source_order.get("client_order_key") or client_order_key)
            if side == "BUY" and source_request.get("entry_exit_plan"):
                request_json["entry_exit_plan_source"] = "exact_source_buy_order"
                logger.info(
                    "[RECONCILE][DAILY_CCLD][ENTRY_EXIT_PLAN_MERGE] code=%s source=exact_source_buy_order cycle=%s epoch=%s",
                    code,
                    source_order.get("position_cycle_id"),
                    source_order.get("portfolio_epoch_id"),
                )
        elif side == "BUY":
            # A symbol-only historical order cannot prove ownership of this fill.
            # Keep it unbound instead of attaching a possibly stale BUY policy.
            logger.warning(
                "[RECONCILE][DAILY_CCLD][BUY_SOURCE_MISSING] code=%s kis_odno=%s action=keep_unbound",
                code,
                kis_odno,
            )

        # Broker recent-history can supply an exact full-order cumulative
        # quantity/amount WITHOUT any individual execution-id/price fields.
        # Only a uniquely attributed SELL and a complete, positive broker
        # executed notional may restore economic truth.
        # A malformed positive native aggregate must not fall through to
        # the generic status/claim writer as a priced SELL. Zero executed
        # quantity and genuine individual executions retain existing paths.
        if (env == "practice" and side == "SELL" and source_order
                and source_order.get("strategy") == "pb1_pullback_close"
                and not _first_value(broker_row, ["ccld_no", "trade_id", "exec_id"])
                and broker_row.get("tot_ccld_qty") not in (None, "")):
            from trader.kr.native_cumulative_amount import exact_decimal, exact_pair
            native_qty = exact_decimal(broker_row.get("tot_ccld_qty"))
            if native_qty != 0 and exact_pair(broker_row, source_order.get("qty")) is None:
                logger.warning(
                    "[RECONCILE][KIS_CUMULATIVE][INVALID_ORIGINAL_AMOUNT] code=%s "
                    "action=KEEP_ORDER_AND_CLAIM_PENDING_NO_RETRY", code,
                )
                execution_claim_observation_failures.append({
                    "client_order_key": client_order_key,
                    "error": "KR_NATIVE_CUMULATIVE_AMOUNT_UNVERIFIED",
                })
                continue
        cumulative_sell_evidence = _verified_kr_cumulative_sell_evidence(
            broker_row,
            source_order=source_order,
            side=side,
            trade_date=order_time.date(),
            kis_odno=kis_odno,
            env=env,
        )
        # Explicit selected scratch-only raw receipt protocol. Default DA
        # source/reconcile and economic paths remain unchanged.
        _selected_native_mode = getattr(engine, "_validation_da_hard_initial", None)
        _selected_native_row = None
        if callable(getattr(_selected_native_mode, "precheck_native", None)) and side == "SELL":
            _selected_native_row = _selected_native_mode.precheck_native(code, source_order, broker_row, cumulative_sell_evidence)
            if _selected_native_row is False:
                execution_claim_observation_failures.append({
                    "client_order_key": str((source_order or {}).get("client_order_key") or ""),
                    "error": "DA_SELECTED_NATIVE_SOURCE_UNPROVEN",
                })
                continue
        cumulative_buy_evidence = _verified_kr_cumulative_buy_evidence(
            broker_row, source_order=source_order, side=side,
            trade_date=order_time.date(), kis_odno=kis_odno, env=env,
        )
        # Only the current-only canonical pass can use the read-only
        # terminal projection proof. Full historical/recovery, exact target,
        # page-gap, new/partial/cancel and uncertain observations are not skipped.
        if (_selected_native_row is None and _current_only and env == "practice" and strategy == "pb1_pullback_close"
                and kr_scope is not None and target_ack is None and _inbox_evidence is None
                and trade_date is None and strict_sell_targets is None
                and not require_authoritative and degraded_reason is None
                and ccld_status == "ok" and str(resp.get("rt_cd")) == "0"
                and not resp.get("_diag_stub") and not resp.get("_stub")
                and not str(resp.get("ctx_area_fk100") or "").strip()
                and not str(resp.get("ctx_area_nk100") or "").strip()
                and order_time.date() == now_kst().date()
                and os.getenv("NULLIM_KR_SETTLEMENT_ACTIVATE", "0").strip() != "1"
                and os.getenv("KR_CURRENT_TERMINAL_CCLD_REPLAY_ENABLED", "1") == "1"
                and (cumulative_buy_evidence or cumulative_sell_evidence)):
            try:
                from trader.kr.terminal_ccld_replay import can_skip_terminal_replay
                if side == "BUY":
                    # Do not hide a broken frozen policy or a contract that the
                    # normal recovery path would need to restore.
                    _assert_kr_buy_entry_contract(source_request)
                    if source_request != _json_dict(source_order.get("request_json")):
                        raise ValueError("KR_TERMINAL_REPLAY_BUY_CONTRACT_CHANGED")
                if can_skip_terminal_replay(
                    engine=engine, scope=kr_scope, day=order_time.date(),
                    order=source_order, raw=broker_row,
                    evidence=cumulative_buy_evidence or cumulative_sell_evidence,
                    expected_raw={
                        "kis_response": row,
                        "entry_meta": request_json.get("entry_meta") or {},
                        "entry_exit_plan": request_json.get("entry_exit_plan") or {},
                        "entry_exit_plan_source": request_json.get("entry_exit_plan_source"),
                    },
                    expected_meta={
                        "fill_source": "daily_ccld_order_cumulative",
                        "evidence_kind": "KIS_ORDER_CUMULATIVE_EXECUTION",
                        "has_broker_individual_trade_id": False,
                        "ccld_status": ccld_status,
                        "entry_ts": execution_time.isoformat(),
                        "filled_at_source": execution_time_source,
                        "filled_at_confidence": (
                            "BROKER_EXECUTION" if execution_time_source == "KIS_EXECUTION_TIMESTAMP"
                            else "ORDER_TIME_PROXY"
                        ),
                    },
                ):
                    order_count += 1
                    terminal_replay_skips += 1
                    logger.info(
                        "[KR_RECONCILE][COMPLETED_REPLAY] code=%s side=%s "
                        "durable_proof=1 writes=0 order_authorization=0",
                        code, side,
                    )
                    continue
            except Exception as _terminal_proof_error:
                logger.warning(
                    "[KR_RECONCILE][COMPLETED_REPLAY][FALLBACK] type=%s action=CANONICAL",
                    type(_terminal_proof_error).__name__,
                )
        if cumulative_buy_evidence is not None and isinstance(
            getattr(fills_repo, "engine", None), sa.engine.Engine
        ):
            if _kr_source_has_individual_sell_fills(
                fills_repo=fills_repo, source_order=source_order,
                env=env, side="BUY",
            ):
                logger.warning(
                    "[RECONCILE][KIS_BUY_CUMULATIVE][INDIVIDUAL_FILLS_EXIST] "
                    "code=%s action=KEEP_INDIVIDUAL_FILLS_NO_AGGREGATE", code,
                )
                cumulative_buy_evidence = None
        if cumulative_buy_evidence is not None and status in {
            "RECONCILED", "ACK", "ACKED", "ACCEPTED",
        }:
            # Only an exact attributed broker cumulative qty + notional can
            # upgrade a status inferred from a missing broker state field.
            # Explicit CANCELLED/REJECTED and partial-cancel semantics remain
            # unchanged; do not infer a fill from a quote or holdings alone.
            source_requested_qty = int((source_order or {}).get("qty") or 0)
            verified_buy_qty = int(cumulative_buy_evidence["qty"])
            if not 0 < verified_buy_qty <= source_requested_qty:
                raise RuntimeError("KR_BUY_CUMULATIVE_ORDER_QTY_CONFLICT")
            status = (
                "FILLED" if verified_buy_qty == source_requested_qty
                else "PARTIAL_FILLED"
            )
        if strict_sell_targets is not None and cumulative_sell_evidence is None:
            raise RuntimeError("KR_CUMULATIVE_REPAIR_ECONOMIC_PROOF_MISSING")
        tp_cancel_proof = None
        day_cancel_proof = None
        if cumulative_sell_evidence is not None:
            if _kr_source_has_individual_sell_fills(
                fills_repo=fills_repo, source_order=source_order, env=env,
            ):
                logger.warning(
                    "[RECONCILE][KIS_CUMULATIVE][INDIVIDUAL_FILLS_EXIST] code=%s action=KEEP_INDIVIDUAL_FILLS",
                    code,
                )
                cumulative_sell_evidence = None
            else:
                status = ("FILLED" if cumulative_sell_evidence["qty"] == int(source_order.get("qty") or 0)
                          else "PARTIAL_FILLED")
                # Only a uniquely attributed original PB1 TP order, with
                # exact terminal cancellation and cumulative native amounts,
                # may reopen a remaining-stage attempt.
                if (env == "practice" and source_order.get("strategy") == "pb1_pullback_close"
                        and request_json.get("kr_us_tp_stage") in {
                            "TP1", "TP2", "TP3", "PROFIT_DEFENSE_PARTIAL", "RUNNER_FINAL",
                        }
                        and cumulative_sell_evidence["qty"] >= int(source_response.get("confirmed_fill_qty") or 0)):
                    from trader.kr.us_profit_stage_journal import verified_native_tp_cancellation
                    from trader.kr.us_standard_profit_parity import verified_contract
                    if (verified_contract(request_json.get("kr_us_tp_contract"))
                            and request_json["kr_us_tp_contract"].get("activation_mode") == "ACTIVE_PRACTICE"
                            and (request_json["kr_us_tp_stage"] in {"TP1", "TP2", "TP3"}
                                 or request_json["kr_us_tp_contract"].get("runner_version") == "US_V3")):
                        tp_cancel_proof = verified_native_tp_cancellation(
                            broker_row, code=code, broker_odno=kis_odno,
                            trade_date=order_time.date(),
                            requested_qty=int(source_order["qty"]),
                            filled_qty=int(cumulative_sell_evidence["qty"]),
                        )
                        if tp_cancel_proof is not None:
                            status = "CANCELLED"
                logger.info(
                    "[RECONCILE][KIS_CUMULATIVE][VERIFIED] code=%s qty=%s "
                    "notional=%s price_from=tot_ccld_amt_div_tot_ccld_qty",
                    code, cumulative_sell_evidence["qty"], cumulative_sell_evidence["notional"],
                )
        if kr_scope is not None and source_order is not None:
            # Recheck exact ownership immediately before the first write.
            with engine.connect() as owner_conn:
                if not order_matches_recovery_scope(
                    conn=owner_conn, schema=schema_for_engine(engine),
                    order=dict(source_order),
                    strategy=str(source_order.get("strategy") or ""),
                    scope=kr_scope,
                ):
                    raise RuntimeError("KR_RECONCILE_SOURCE_SCOPE_PREWRITE_REJECTED")
        # A delayed native cumulative observation cannot overwrite an already
        # confirmed higher watermark (qty, gross and average are one tuple).
        # Keep the evidence unresolved for retry; do not acknowledge a stale
        # inbox observation or change the order, fill, position or claim.
        if (
            cumulative_sell_evidence is not None
            and env == "practice" and kr_scope is not None
            and source_order.get("strategy") == "pb1_pullback_close"
            and int(cumulative_sell_evidence["qty"])
                < max(0, _to_int(source_response.get("confirmed_fill_qty")) or 0)
        ):
            logger.warning(
                "[KR_RECONCILE][NATIVE_SELL_CUMULATIVE_REGRESSION] "
                "code=%s prior_qty=%s observed_qty=%s action=RETAIN_WATERMARK_NO_ECONOMIC_WRITE",
                code, source_response.get("confirmed_fill_qty"),
                cumulative_sell_evidence["qty"],
            )
            execution_claim_observation_failures.append({
                "client_order_key": client_order_key,
                "error": "KR_NATIVE_SELL_CUMULATIVE_REGRESSION",
            })
            continue
        # DAY V2 cancellation uses the same native KIS quantity validator,
        # but never the US-aligned TP strategy journal. The canonical claim
        # and exact-cycle SELL writer remain authoritative.
        from trader.kr.day_trade_cancel import (
            is_day_v2_sell, exact_cancel_proof, terminalize_applied_cancel,
        )
        if (source_order and side == "SELL"
                and is_day_v2_sell(source_order, request_json)
                and (status in {"CANCELLED", "CANCELED", "CANCEL"}
                     or (_to_int(broker_row.get("cncl_cfrm_qty")) or 0) > 0)):
            from decimal import Decimal, InvalidOperation
            try:
                if (kr_scope is None or not isinstance(engine, sa.engine.Engine)
                        or str(resp.get("rt_cd") or "") != "0"
                        or resp.get("_diag_stub") or resp.get("_stub")
                        or str(ccld_status).lower() != "ok"):
                    raise ValueError("KR_DAY_CANCEL_BROKER_SCOPE_UNVERIFIED")
                proof = exact_cancel_proof(broker_row, order=source_order, trade_date=order_time.date())
                if proof is None:
                    raise ValueError("KR_DAY_CANCEL_NATIVE_PROOF_INVALID")
                native_qty = int(proof["filled_qty"])
                previous = int(source_response.get("confirmed_fill_qty") or 0)
                if native_qty < previous:
                    raise ValueError("KR_DAY_CANCEL_CUMULATIVE_REGRESSION")
                if native_qty == previous:
                    terminalize_applied_cancel(
                        engine=engine, orders_repo=orders_repo, scope=kr_scope,
                        source_order=source_order, source_response=source_response,
                        request_json=request_json, broker_row=broker_row, proof=proof,
                        order_time=order_time, reconcile_run_id=reconcile_run_id,
                    )
                    order_count += 1
                    logger.info("[KR_DAY_V2][TERMINAL_CANCEL] code=%s qty=%s", code, native_qty)
                    continue
                if cumulative_sell_evidence is not None:
                    # Positive cumulative delta and terminal claim transition
                    # use the existing shared atomic/legacy transaction.
                    if int(cumulative_sell_evidence["qty"]) != native_qty:
                        raise ValueError("KR_DAY_CANCEL_CUMULATIVE_MISMATCH")
                    day_cancel_proof = proof
                    status = "CANCELLED"
                else:
                    # With an individual execution, commit the new fill
                    # before releasing its cancelled remainder on replay.
                    fill_id = str(broker_row.get("ccld_no") or "").strip()
                    execution_qty = _to_int(broker_row.get("ccld_qty"))
                    execution_price = Decimal(str(broker_row.get("ccld_prc")))
                    native_amount = Decimal(str(broker_row["tot_ccld_amt"]))
                    prior_amount = Decimal(str(source_response.get("confirmed_fill_notional") or 0))
                    if (execution_qty != native_qty-previous or not fill_id
                            or fill_id in (source_response.get("applied_broker_fill_ids") or [])
                            or not execution_price.is_finite() or execution_price <= 0
                            or not prior_amount.is_finite() or prior_amount < 0
                            or not native_amount.is_finite()
                            or native_amount != prior_amount + execution_qty*execution_price):
                        raise ValueError("KR_DAY_CANCEL_NEW_INDIVIDUAL_UNVERIFIED")
                    status = "PARTIAL_FILLED"
            except Exception as exc:
                logger.exception("[KR_DAY_V2][TERMINAL_CANCEL_BLOCK] code=%s", code)
                execution_claim_observation_failures.append({
                    "client_order_key": client_order_key,
                    "error": "kr_day_terminal_cancel:" + type(exc).__name__,
                })
                continue
        # A cancellation and its last previously unseen individual fill can
        # arrive in the same row. First settle only the exactly proven new
        # execution using the existing atomic priced-fill lane. On replay,
        # finalize the cancellation against that now-durable watermark.
        terminal_new_individual = False
        if (
            cumulative_sell_evidence is None and side == "SELL" and source_order
            and env == "practice" and kr_scope is not None and strict_sell_targets is None
            and source_order.get("strategy") == "pb1_pullback_close"
            and request_json.get("kr_us_tp_stage") in {
                "TP1", "TP2", "TP3", "PROFIT_DEFENSE_PARTIAL", "RUNNER_FINAL",
            }
            and (status in {"CANCELLED", "CANCELED", "CANCEL"}
                 or (_to_int(broker_row.get("cncl_cfrm_qty")) or 0) > 0)
            and str(resp.get("rt_cd") or "") == "0" and not resp.get("_diag_stub")
            and str(ccld_status).lower() == "ok"
        ):
            from decimal import Decimal, InvalidOperation
            from trader.kr.us_profit_stage_journal import verified_native_tp_cancellation
            from trader.kr.us_standard_profit_parity import verified_contract
            try:
                c = request_json.get("kr_us_tp_contract")
                native_qty = _to_int(broker_row.get("tot_ccld_qty"))
                previous = int(source_response.get("confirmed_fill_qty") or 0)
                fill_id = str(broker_row.get("ccld_no") or "").strip()
                execution_qty = _to_int(broker_row.get("ccld_qty"))
                execution_price = Decimal(str(broker_row.get("ccld_prc")))
                native_amount = Decimal(str(broker_row.get("tot_ccld_amt")))
                previous_amount = Decimal(str(source_response.get("confirmed_fill_notional") or 0))
                terminal_new_individual = bool(
                    verified_contract(c) and c.get("activation_mode") == "ACTIVE_PRACTICE"
                    and (request_json["kr_us_tp_stage"] in {"TP1", "TP2", "TP3"}
                         or c.get("runner_version") == "US_V3")
                    and request_json.get("kr_us_tp_trade_date") == order_time.date().isoformat()
                    and str(source_order.get("position_cycle_id") or "") == c.get("position_cycle_id")
                    and str(source_order.get("trading_epoch_id") or "") == c.get("trading_epoch_id")
                    and verified_native_tp_cancellation(
                        broker_row, code=code,
                        broker_odno=str(source_order.get("kis_odno") or source_order.get("broker_order_id") or ""),
                        trade_date=order_time.date(), requested_qty=source_order["qty"],
                        filled_qty=native_qty,
                    )
                    and native_qty is not None and native_qty > previous >= 0
                    and execution_qty == native_qty-previous
                    and fill_id and fill_id not in (source_response.get("applied_broker_fill_ids") or [])
                    and execution_price.is_finite() and execution_price > 0
                    and native_amount.is_finite() and previous_amount.is_finite()
                    and previous_amount >= 0
                    and native_amount == previous_amount + execution_qty*execution_price
                )
            except (ValueError, TypeError, KeyError, InvalidOperation, OverflowError):
                terminal_new_individual = False
            if terminal_new_individual:
                status = "PARTIAL_FILLED"  # cancellation is NOT released yet
        # A terminal cancellation with no new economic delta must not enter
        # the priced-fill path: zero fills have no execution price, and an
        # already applied individual execution must never be counted twice.
        # Keep order, durable claim and stage transition in one transaction.
        if (
            not terminal_new_individual and cumulative_sell_evidence is None and side == "SELL" and source_order
            and env == "practice" and strict_sell_targets is None
            and source_order.get("strategy") == "pb1_pullback_close"
            and request_json.get("kr_us_tp_stage") in {
                "TP1", "TP2", "TP3", "PROFIT_DEFENSE_PARTIAL", "RUNNER_FINAL",
            }
            and (status in {"CANCELLED", "CANCELED", "CANCEL"}
                 or (_to_int(broker_row.get("cncl_cfrm_qty")) or 0) > 0)
        ):
            from decimal import Decimal
            from trader.kr.us_profit_stage_journal import (
                observe_broker_stage, verified_native_tp_cancellation,
            )
            from trader.kr.us_standard_profit_parity import verified_contract
            contract = request_json.get("kr_us_tp_contract")
            tp_stage = request_json["kr_us_tp_stage"]
            try:
                if not (
                    isinstance(engine, sa.engine.Engine)
                    and kr_scope is not None
                    and str(resp.get("rt_cd") or "") == "0"
                    and not resp.get("_diag_stub")
                    and str(ccld_status).lower() == "ok"
                    and verified_contract(contract)
                    and contract.get("activation_mode") == "ACTIVE_PRACTICE"
                    and (tp_stage in {"TP1", "TP2", "TP3"}
                         or contract.get("runner_version") == "US_V3")
                    and request_json.get("kr_us_tp_trade_date") == order_time.date().isoformat()
                    and str(source_order.get("position_cycle_id") or "") == contract.get("position_cycle_id")
                    and str(source_order.get("trading_epoch_id") or "") == contract.get("trading_epoch_id")
                ):
                    raise ValueError("KR_TP_TERMINAL_CANCEL_SCOPE_UNVERIFIED")
                native_qty = _to_int(broker_row.get("tot_ccld_qty"))
                proof = verified_native_tp_cancellation(
                    broker_row, code=code,
                    broker_odno=str(source_order.get("kis_odno") or source_order.get("broker_order_id") or ""),
                    trade_date=order_time.date(), requested_qty=source_order["qty"],
                    filled_qty=native_qty,
                )
                if proof is None:
                    raise ValueError("KR_TP_TERMINAL_CANCEL_NATIVE_PROOF_INVALID")
                schema = schema_for_engine(engine)
                with engine.begin() as conn:
                    current = conn.execute(sa.select(schema.orders).where(
                        schema.orders.c.order_id == uuid_value_for_url(
                            str(engine.url), str(source_order["order_id"]))
                    ).with_for_update()).mappings().one()
                    current_response = _json_dict(current["response_json"])
                    if (str(current.get("status")) != str(source_order.get("status"))
                            or any(current_response.get(k) != source_response.get(k)
                                   for k in ("confirmed_fill_qty", "confirmed_fill_notional",
                                             "applied_broker_fill_ids"))
                            or not order_matches_recovery_scope(
                                conn=conn, schema=schema, order=dict(current),
                                strategy="pb1_pullback_close", scope=kr_scope)):
                        raise ValueError("KR_TP_TERMINAL_CANCEL_STALE_SCOPE")
                    if int(current_response.get("confirmed_fill_qty") or 0) != native_qty:
                        raise ValueError("KR_TP_TERMINAL_CANCEL_UNAPPLIED_EXECUTION")
                    native_amount = Decimal(str(broker_row["tot_ccld_amt"]))
                    stored_amount = Decimal(str(current_response.get("confirmed_fill_notional") or 0))
                    fills = conn.execute(sa.select(schema.fills).where(sa.and_(
                        schema.fills.c.env == env,
                        schema.fills.c.order_id == current["order_id"],
                    ))).mappings().all()
                    # All stored rows must be individually proven executions,
                    # with unique native ids and the same original cycle.
                    fill_ids, fill_qty, fill_amount = set(), 0, Decimal(0)
                    for item in fills:
                        meta = _json_dict(item.get("fill_meta_json"))
                        execution_id = str(item.get("broker_fill_id") or item.get("trade_id") or "")
                        q = int(item.get("qty") or 0)
                        px = Decimal(str(item.get("price")))
                        if (meta.get("fill_source") != "daily_ccld"
                                or item.get("side") != "SELL"
                                or str(item.get("position_cycle_id") or "") != contract["position_cycle_id"]
                                or not execution_id or execution_id in fill_ids
                                or q <= 0 or not px.is_finite() or px <= 0):
                            raise ValueError("KR_TP_TERMINAL_CANCEL_INDIVIDUAL_FILL_INVALID")
                        fill_ids.add(execution_id)
                        fill_qty += q
                        fill_amount += q * px
                    if (fill_qty != native_qty or not stored_amount.is_finite()
                            or stored_amount != native_amount or fill_amount != native_amount
                            or fill_ids != set(current_response.get("applied_broker_fill_ids") or [])):
                        raise ValueError("KR_TP_TERMINAL_CANCEL_ECONOMICS_UNVERIFIED")
                    result = observe_broker_stage(
                        engine=engine, contract=contract,
                        account_id=get_account_key(env=env, kis=kis),
                        trading_epoch_id=str(current["trading_epoch_id"]),
                        position_cycle_id=str(current["position_cycle_id"]),
                        code=code, stage=tp_stage, client_order_key=client_order_key,
                        broker_odno=str(broker_row["odno"]), cumulative_filled_qty=native_qty,
                        broker_order_accepted=True, broker_fill_source="KIS_DAILY_CCLD_VERIFIED",
                        source_trade_date=order_time.date(), cancellation_row=broker_row, _conn=conn,
                    )
                    if not result.accepted:
                        raise ValueError("KR_TP_TERMINAL_CANCEL_JOURNAL:" + result.reason)
                    orders_repo.record_execution_claim_for_order(
                        client_order_key, state="CANCELLED", cumulative_filled_qty=native_qty,
                        authoritative=True, _conn=conn,
                    )
                    orders_repo.upsert_reconciled_order(
                        env=env, run_id=reconcile_run_id, strategy="pb1_pullback_close",
                        sid=int(current.get("sid") or 1), mode=int(current.get("mode") or 1),
                        code=code, market=current.get("market") or market, side="SELL",
                        ord_type=str(current.get("ord_type") or "RECONCILED"),
                        qty=int(current["qty"]), limit_price=current.get("limit_price"),
                        stage=current.get("stage"), client_order_key=client_order_key,
                        kis_odno=kis_odno, status="CANCELLED", request_json=request_json,
                        response_json={**current_response, **broker_row,
                                       "confirmed_fill_qty": native_qty,
                                       "confirmed_fill_notional": float(native_amount),
                                       "tp_terminal_cancellation_proof": proof},
                        submitted_at=current.get("submitted_at") or order_time,
                        acked_at=current.get("acked_at") or order_time, _conn=conn,
                    )
                order_count += 1
                logger.info("[KR_PROFIT_PARITY][TERMINAL_CANCEL_NO_NEW_FILL] code=%s stage=%s qty=%s",
                            code, tp_stage, native_qty)
            except Exception as exc:
                # Do not fall through to generic CANCELLED claim release
                # when economic or native proof has not been established.
                logger.exception("[KR_PROFIT_PARITY][TERMINAL_CANCEL_BLOCK] code=%s stage=%s", code, tp_stage)
                execution_claim_observation_failures.append({
                    "client_order_key": client_order_key,
                    "error": "kr_tp_terminal_cancel:" + type(exc).__name__,
                })
            continue
        # Exact priced SELLs commit the broker status with their economic projection.
        preview_qty = (_to_int(_first_value(row, ["ccld_qty", "tot_ccld_qty", "filled_qty"]))
                       if cumulative_sell_evidence is None else int(cumulative_sell_evidence["qty"]))
        preview_price = (_to_float(_first_value(row, ["ccld_prc", "avg_prvs", "filled_price"]))
                         if cumulative_sell_evidence is None else float(cumulative_sell_evidence["avg_price"]))
        preview_id = _first_value(row, ["ccld_no", "trade_id", "exec_id"])
        preview_buy_price = (
            float(cumulative_buy_evidence["avg_price"])
            if cumulative_buy_evidence is not None else preview_price
        )
        preview_cumulative_qty = _to_int(
            _first_value(row, ["tot_ccld_qty", "cumulative_filled_qty"])
        )
        preview_previous_qty = max(
            0, _to_int(source_response.get("confirmed_fill_qty")) or 0
        )
        defer_sell_order = bool(
            isinstance(engine, sa.engine.Engine) and side == "SELL" and source_order
            and preview_qty and preview_price is not None
            and (preview_id or cumulative_sell_evidence is not None)
        )
        preview_buy_applied_ids = set(source_response.get("applied_broker_fill_ids") or [])
        preview_buy_previous_notional = _to_float(
            source_response.get("confirmed_fill_notional")
        ) or 0.0
        if cumulative_buy_evidence is not None:
            preview_buy_evidence_id = str(cumulative_buy_evidence.get("evidence_id") or "")
            preview_buy_new_evidence = bool(
                preview_cumulative_qty is not None
                and preview_cumulative_qty > preview_previous_qty
            ) or bool(
                _to_float(cumulative_buy_evidence.get("notional")) is not None
                and float(cumulative_buy_evidence["notional"]) > preview_buy_previous_notional
            ) or bool(
                preview_buy_evidence_id and preview_buy_evidence_id not in preview_buy_applied_ids
            )
        else:
            preview_buy_new_evidence = bool(
                preview_id and str(preview_id) not in preview_buy_applied_ids
            )
        defer_signed_buy_order = bool(
            isinstance(engine, sa.engine.Engine)
            and side == "BUY" and source_order
            and request_json.get("enforce_entry_contract") is True
            and preview_buy_price is not None
            and preview_buy_new_evidence
        )
        if not (defer_sell_order or defer_signed_buy_order):
            orders_repo.upsert_reconciled_order(
                env=env,
                run_id=reconcile_run_id,
                strategy=strategy,
                sid=1,
                mode=1,
                code=code,
                market=market,
                side=side,
                ord_type=str(_first_value(row, ["ord_dvsn_cd", "ord_type"]) or "RECONCILED"),
                qty=qty,
                limit_price=price,
                stage="RECONCILE",
                client_order_key=client_order_key,
                kis_odno=kis_odno,
                status=status,
                request_json=request_json,
                response_json={
                    **source_response,
                    **broker_row,
                    "source_order_id": (source_order or {}).get("order_id"),
                    "source_client_order_key": (source_order or {}).get("client_order_key"),
                },
                submitted_at=order_time,
                acked_at=order_time,
            )
        order_count += 1

        filled_qty = _to_int(_first_value(row, ["ccld_qty", "tot_ccld_qty", "filled_qty"]))
        filled_price = _to_float(_first_value(row, ["ccld_prc", "avg_prvs", "filled_price"]))
        trade_id = str(_first_value(row, ["ccld_no", "trade_id", "exec_id"]) or "") or None
        if cumulative_sell_evidence is not None:
            filled_qty = int(cumulative_sell_evidence["qty"])
            filled_price = float(cumulative_sell_evidence["avg_price"])
            trade_id = str(cumulative_sell_evidence["evidence_id"])
        elif cumulative_buy_evidence is not None:
            filled_qty = int(cumulative_buy_evidence["qty"])
            filled_price = float(cumulative_buy_evidence["avg_price"])
            trade_id = str(cumulative_buy_evidence["evidence_id"])
        elif side == "BUY" and not trade_id:
            # An unverified order aggregate must not be recorded as an
            # individual execution (the prior 15+17 and 22+48 defect).
            filled_price = None
        elif side == "SELL" and not trade_id:
            # avg_prvs or a quote alone is not trustworthy economic truth.
            # Keep any partial/zero-amount SELL unresolved until order-level
            # notional proof or individual broker fills arrive.
            filled_price = None
        applied_fill_ids = {
            str(item) for item in (source_response.get("applied_broker_fill_ids") or [])
            if str(item or "").strip()
        }
        already_applied = bool(trade_id and trade_id in applied_fill_ids)
        broker_cumulative_qty = _to_int(
            _first_value(row, ["tot_ccld_qty", "cumulative_filled_qty"])
        )
        previous_confirmed_qty = max(0, _to_int(source_response.get("confirmed_fill_qty")) or 0)
        previous_confirmed_notional = max(
            0.0, _to_float(source_response.get("confirmed_fill_notional")) or 0.0
        )
        if broker_cumulative_qty is not None:
            incremental_daily_qty = max(0, broker_cumulative_qty - previous_confirmed_qty)
            next_confirmed_qty = max(previous_confirmed_qty, broker_cumulative_qty)
        else:
            # An older KIS holdings-based promotion already proves the
            # cumulative quantity. A per-fill daily-ccld row without an
            # explicit broker cumulative total must not count it again.
            if (
                previous_confirmed_qty > 0
                and source_response.get("promotion_source") == "kis_holdings"
            ):
                incremental_daily_qty = 0
            else:
                incremental_daily_qty = 0 if already_applied else int(filled_qty or 0)
            next_confirmed_qty = previous_confirmed_qty + incremental_daily_qty
        next_confirmed_notional = previous_confirmed_notional
        # A cancellation can only be finalized from an explicit broker
        # cumulative field; prior/per-fill quantities do not prove the total.
        claim_filled_qty = broker_cumulative_qty
        if (
            claim_filled_qty is None
            and status not in {"CANCELLED", "CANCELED", "CANCEL"}
            and filled_qty is not None
        ):
            # The raw per-fill row can describe quantity already confirmed
            # through holdings; it must not inflate the execution claim.
            claim_filled_qty = next_confirmed_qty
        if cumulative_sell_evidence is not None:
            next_confirmed_notional = float(cumulative_sell_evidence["notional"])
        elif cumulative_buy_evidence is not None:
            next_confirmed_notional = float(cumulative_buy_evidence["notional"])
        elif incremental_daily_qty > 0 and filled_price is not None:
            next_confirmed_notional = (
                previous_confirmed_notional
                + float(filled_price) * float(incremental_daily_qty)
            )
        atomic_observation = None
        atomic_release = None
        atomic_writer_active = False
        if (
            source_order
            and trade_id
            and filled_qty
            and filled_price is not None
            and next_confirmed_qty > 0
        ):
            try:
                from trader.settlement.kr_cutover import (
                    build_kr_broker_observation,
                    load_kr_runtime_release,
                )
                atomic_observation = build_kr_broker_observation(
                    order=source_order,
                    request_json=request_json,
                    broker_trade_date=(
                        order_time.date()
                        if isinstance(order_time, datetime)
                        else now_kst().date()
                    ),
                    requested_qty=_to_int(source_order.get("qty")) or qty,
                    cumulative_qty=next_confirmed_qty,
                    evidence_digest=(
                        f"daily_ccld_cumulative:{trade_id}:cancelled:{tp_cancel_proof['cancelled_qty']}"
                        if tp_cancel_proof is not None else
                        f"daily_ccld_cumulative:{trade_id}:cancelled:{day_cancel_proof['cancelled_qty']}"
                        if day_cancel_proof is not None else
                        f"daily_ccld_cumulative:{trade_id}" if (cumulative_sell_evidence or cumulative_buy_evidence)
                        else f"daily_ccld:{trade_id}"
                    ),
                    **_kr_atomic_execution_evidence(
                        cumulative_sell_evidence=cumulative_sell_evidence,
                        cumulative_buy_evidence=cumulative_buy_evidence,
                        filled_price=filled_price,
                        filled_qty=int(filled_qty),
                    ),
                )
                atomic_release = load_kr_runtime_release(engine, atomic_observation)
                atomic_writer_active = bool(atomic_release.writer_allowed)
            except Exception as exc:
                logger.warning(
                    "[SETTLEMENT_CUTOVER][KR][OBSERVATION_NOT_ELIGIBLE] code=%s err=%s",
                    code, exc,
                )
                atomic_observation = None
                atomic_release = None
                atomic_writer_active = False

        # A priced native BUY claim must not become SATISFIED before its
        # fill and exact-cycle position are durable. Previously, claim
        # observation ran first: a subsequent fills.upsert_fill SQL error
        # could leave SATISFIED with zero priced fills (2026-10-29 Mico).
        # Other observations and atomic-writer claims keep their own lanes.
        defer_priced_buy_claim = _defer_native_priced_buy_claim(
            atomic_writer_active=atomic_writer_active,
            side=side, source_order=source_order,
            request_json=request_json,
            filled_qty=filled_qty, filled_price=filled_price,
        )
        defer_native_sell_claim = bool(
            isinstance(engine, sa.engine.Engine) and side == "SELL" and source_order
            and filled_qty and filled_price is not None and next_confirmed_qty > 0
        )
        if _selected_native_row is not None and (not defer_native_sell_claim or atomic_writer_active):
            # This isolated protocol only qualifies the actual original LEGACY
            # priced native SELL writer. No silent generic/atomic fallback.
            execution_claim_observation_failures.append({
                "client_order_key": str((source_order or {}).get("client_order_key") or ""),
                "error": "DA_SELECTED_NATIVE_WRITER_UNPROVEN",
            })
            continue
        observation_error = None
        if not atomic_writer_active and not defer_priced_buy_claim and not defer_native_sell_claim:
            observation_error = _record_execution_claim_observation(
                orders_repo=orders_repo,
                source_order=source_order,
                broker_status=status,
                cumulative_filled_qty=claim_filled_qty,
                requested_qty=_to_int((source_order or {}).get("qty")) or qty,
            )
            if observation_error:
                execution_claim_observation_failures.append(
                    {
                        "client_order_key": str((source_order or {}).get("client_order_key") or ""),
                        "error": observation_error,
                    }
                )
        execution_meta_update = request_json.get("execution_meta_update")
        execution_action = str(request_json.get("semantic_action") or "").strip()
        if (
            side == "SELL" and source_order and execution_action
            and isinstance(execution_meta_update, dict)
            and not defer_native_sell_claim
            and not (request_json.get("kr_us_tp_contract") or request_json.get("kr_us_tp_stage"))
        ):
            try:
                _project_pb1_exit_stage_truth(
                    orders_repo=orders_repo,
                    positions_repo=positions_repo,
                    env=env,
                    code=code,
                    strategy=str(source_order.get("strategy") or strategy),
                    source_order=source_order,
                    request_json=request_json,
                )
            except Exception as exc:
                logger.exception(
                    "[RECONCILE][EXECUTION_CLAIM][STAGE_PROJECTION_FAILED] key=%s action=%s",
                    source_order.get("client_order_key"), execution_action,
                )
                execution_claim_observation_failures.append(
                    {
                        "client_order_key": str(source_order.get("client_order_key") or ""),
                        "error": f"stage_projection:{type(exc).__name__}",
                    }
                )
        native_fill_kwargs = None
        if filled_qty and filled_price is not None and side != "UNKNOWN":
            native_fill_kwargs = dict(
                env=env,
                run_id=reconcile_run_id,
                order_id=str((source_order or {}).get("order_id") or "") or None,
                kis_odno=kis_odno,
                trade_id=trade_id,
                code=code,
                market=market,
                side=side,
                qty=filled_qty,
                price=filled_price,
                fee=0.0,
                tax=0.0,
                filled_at=execution_time,
                raw_json={
                    "kis_response": row,
                    "entry_meta": (request_json.get("entry_meta") if isinstance(request_json, dict) else {}) or {},
                    "entry_exit_plan": (request_json.get("entry_exit_plan") if isinstance(request_json, dict) else {}) or {},
                    "entry_exit_plan_source": request_json.get("entry_exit_plan_source") if isinstance(request_json, dict) else None,
                },
                fill_meta_json={
                    "fill_source": (
                        "daily_ccld_order_cumulative" if (cumulative_sell_evidence or cumulative_buy_evidence)
                        else "daily_ccld"
                    ),
                    "evidence_kind": (
                        "KIS_ORDER_CUMULATIVE_EXECUTION" if (cumulative_sell_evidence or cumulative_buy_evidence)
                        else "KIS_INDIVIDUAL_EXECUTION"
                    ),
                    "has_broker_individual_trade_id": not bool(cumulative_sell_evidence or cumulative_buy_evidence),
                    "ccld_status": ccld_status,
                    "entry_ts": execution_time.isoformat(),
                    "filled_at_source": execution_time_source,
                    "filled_at_confidence": (
                        "BROKER_EXECUTION" if execution_time_source == "KIS_EXECUTION_TIMESTAMP"
                        else "ORDER_TIME_PROXY"
                    ),
                },
            )
            # Signed PB1 BUY fill, position, claim and order watermark are one
            # physical transaction. The order-row lock rejects stale concurrent
            # KIS snapshots before any economic write.
            buy_notional_delta = next_confirmed_notional - previous_confirmed_notional
            buy_fill_identity_new = bool(
                trade_id and str(trade_id) not in applied_fill_ids
            )
            signed_native_buy = bool(
                side == "BUY" and source_order
                and request_json.get("enforce_entry_contract") is True
                and (
                    incremental_daily_qty > 0
                    or buy_notional_delta > 0
                    or buy_fill_identity_new
                    or atomic_writer_active
                )
            )
            buy_claim_applied = False
            is_pyramid_add = bool(
                str((source_order or {}).get("stage") or "").upper() == "PB1-ADD"
                or str(request_json.get("entry_reason") or "").upper() == "ENTRY_PYRAMID"
            )
            requested_buy_qty = int((source_order or {}).get("qty") or qty or 0)

            def _save_buy_order(conn):
                buy_applied_ids = set(applied_fill_ids)
                if trade_id:
                    buy_applied_ids.add(trade_id)
                confirmed_average = (
                    float(next_confirmed_notional) / float(next_confirmed_qty)
                    if next_confirmed_qty > 0 and next_confirmed_notional > 0
                    else source_response.get("confirmed_fill_price")
                )
                orders_repo.upsert_reconciled_order(
                    env=env,
                    run_id=reconcile_run_id,
                    strategy=str((source_order or {}).get("strategy") or strategy),
                    sid=int((source_order or {}).get("sid") or 1),
                    mode=int((source_order or {}).get("mode") or 1),
                    code=code,
                    market=(source_order or {}).get("market") or market,
                    side="BUY",
                    ord_type=str(_first_value(row, ["ord_dvsn_cd", "ord_type"]) or "RECONCILED"),
                    qty=qty,
                    limit_price=price,
                    stage=str((source_order or {}).get("stage") or "RECONCILE"),
                    client_order_key=client_order_key,
                    kis_odno=kis_odno,
                    status=status,
                    request_json=request_json,
                    response_json={
                        **source_response,
                        **broker_row,
                        "confirmed_fill_qty": next_confirmed_qty,
                        "confirmed_fill_notional": next_confirmed_notional,
                        "confirmed_fill_price": confirmed_average,
                        "broker_cumulative_evidence_type": (
                            "KIS_ORDER_CUMULATIVE_EXECUTION"
                            if cumulative_buy_evidence
                            else source_response.get("broker_cumulative_evidence_type")
                        ),
                        "applied_broker_fill_ids": sorted(buy_applied_ids),
                        "source_order_id": (source_order or {}).get("order_id"),
                        "source_client_order_key": (source_order or {}).get("client_order_key"),
                    },
                    submitted_at=(source_order or {}).get("submitted_at") or order_time,
                    acked_at=(source_order or {}).get("acked_at") or order_time,
                    _conn=conn,
                )

            def _lock_buy_order_watermark(conn):
                table = schema_for_engine(engine).orders
                current = conn.execute(
                    sa.select(table.c.status, table.c.response_json).where(
                        table.c.order_id == uuid_value_for_url(
                            str(engine.url), str(source_order.get("order_id") or "")
                        )
                    ).with_for_update()
                ).one_or_none()
                if current is None:
                    raise RuntimeError("KR_NATIVE_BUY_SOURCE_ORDER_MISSING")
                current_status = str(current[0] or "").upper()
                current_response = _json_dict(current[1])
                fields = ("confirmed_fill_qty", "confirmed_fill_notional", "applied_broker_fill_ids")
                if (
                    current_status != str(source_order.get("status") or "").upper()
                    or any(current_response.get(k) != source_response.get(k) for k in fields)
                ):
                    raise RuntimeError("KR_NATIVE_BUY_STALE_ORDER_RETRY")

            if not signed_native_buy and not defer_native_sell_claim and native_fill_kwargs is not None:
                fills_repo.upsert_fill(**native_fill_kwargs)

            # KIS cumulative BUY average is the whole-order average. Convert
            # only the newly proven notional delta into the incremental price.
            buy_delta_price = float(filled_price)
            if cumulative_buy_evidence is not None and incremental_daily_qty > 0:
                if buy_notional_delta <= 0 or (
                    previous_confirmed_qty > 0 and previous_confirmed_notional <= 0
                ):
                    raise RuntimeError("KR_BUY_CUMULATIVE_NOTIONAL_WATERMARK_MISSING")
                buy_delta_price = buy_notional_delta / float(incremental_daily_qty)

            if (
                side == "BUY"
                and source_order
                and request_json.get("enforce_entry_contract") is True
                and (
                    incremental_daily_qty > 0
                    or buy_notional_delta > 0
                    or buy_fill_identity_new
                    or atomic_writer_active
                )
            ):
                def _legacy_buy_apply():
                    nonlocal buy_claim_applied

                    def _apply_buy_position(*, _conn=None):
                        kwargs = dict(
                            env=env,
                            strategy=str(source_order.get("strategy") or strategy),
                            sid=int(source_order.get("sid") or 1),
                            mode=int(source_order.get("mode") or 1),
                            code=code,
                            market=source_order.get("market") or market,
                            side="BUY",
                            qty=incremental_daily_qty,
                            price=float(buy_delta_price),
                            fee=0.0,
                            tax=0.0,
                            filled_at=order_time,
                            entry_meta_json=request_json.get("entry_meta") or _json_dict(source_order.get("entry_meta_json")),
                            entry_exit_plan=request_json.get("entry_exit_plan") or {},
                            portfolio_epoch_id=str(source_order.get("portfolio_epoch_id") or "") or None,
                            position_cycle_id=str(source_order.get("position_cycle_id") or "") or None,
                            order_id=str(source_order.get("order_id") or "") or None,
                            buy_application_cumulative_qty=(
                                next_confirmed_qty if cumulative_buy_evidence is not None else None
                            ),
                            buy_application_previous_confirmed_qty=(
                                previous_confirmed_qty if cumulative_buy_evidence is not None else None
                            ),
                            buy_cost_delta_override=(
                                buy_notional_delta if cumulative_buy_evidence is not None else None
                            ),
                        )
                        if _conn is not None:
                            kwargs["_conn"] = _conn
                        return positions_repo.apply_fill(**kwargs)

                    if not (
                        isinstance(fills_repo, FillsRepo)
                        and isinstance(positions_repo, PositionsRepo)
                        and fills_repo.engine is positions_repo.engine
                        and fills_repo.engine is engine
                    ):
                        if kr_scope is not None:
                            raise RuntimeError("KR_NATIVE_BUY_SHARED_DB_REQUIRED")
                        logger.warning(
                            "[KR][NATIVE_BUY][NONATOMIC_ADAPTER] code=%s reason=NO_SHARED_REPOS",
                            code,
                        )
                        if native_fill_kwargs is not None:
                            fills_repo.upsert_fill(**native_fill_kwargs)
                        result = _apply_buy_position()
                        if defer_priced_buy_claim or atomic_writer_active:
                            observation_error = _record_execution_claim_observation(
                                orders_repo=orders_repo, source_order=source_order,
                                broker_status=status, cumulative_filled_qty=claim_filled_qty,
                                requested_qty=_to_int((source_order or {}).get("qty")) or qty,
                            )
                            if observation_error:
                                raise RuntimeError(
                                    "KR_NATIVE_BUY_CLAIM_UPDATE_FAILED:" + observation_error
                                )
                            buy_claim_applied = True
                        _save_buy_order(None)
                        return result

                    with fills_repo.engine.begin() as conn:
                        _lock_buy_order_watermark(conn)
                        if native_fill_kwargs is not None:
                            fills_repo.upsert_fill(**native_fill_kwargs, _conn=conn)
                        result = _apply_buy_position(_conn=conn)
                        if defer_priced_buy_claim or atomic_writer_active:
                            observation_error = _record_execution_claim_observation(
                                orders_repo=orders_repo,
                                source_order=source_order,
                                broker_status=status,
                                cumulative_filled_qty=claim_filled_qty,
                                requested_qty=_to_int((source_order or {}).get("qty")) or qty,
                                _conn=conn,
                            )
                            if observation_error:
                                raise RuntimeError(
                                    "KR_NATIVE_BUY_CLAIM_UPDATE_FAILED:" + observation_error
                                )
                            buy_claim_applied = True
                        if (
                            is_pyramid_add
                            and next_confirmed_qty >= requested_buy_qty > 0
                        ):
                            stage_avg_fill_price = (
                                next_confirmed_notional / float(next_confirmed_qty)
                                if next_confirmed_notional > 0 and next_confirmed_qty > 0
                                else float(filled_price or 0.0)
                            )
                            if not positions_repo.mark_pyramid_add_fill(
                                env=env,
                                strategy=str(source_order.get("strategy") or strategy),
                                sid=int(source_order.get("sid") or 1),
                                mode=int(source_order.get("mode") or 1),
                                code=code,
                                position_cycle_id=str(source_order.get("position_cycle_id") or ""),
                                portfolio_epoch_id=str(source_order.get("portfolio_epoch_id") or "") or None,
                                target_level=int(request_json.get("level") or 0),
                                client_order_key=client_order_key,
                                filled_qty=next_confirmed_qty,
                                requested_qty=requested_buy_qty,
                                fill_price=float(stage_avg_fill_price or 0.0),
                                filled_at=order_time,
                                pre_order_avg_buy_price=_to_float(request_json.get("pre_order_avg_buy_price")),
                                pre_order_stop_price=_to_float(request_json.get("pre_order_stop_price")),
                                _conn=conn,
                            ):
                                raise RuntimeError("KR_PYRAMID_ADD_STAGE_WRITE_FAILED")
                        _save_buy_order(conn)
                        return result

                atomic_buy_applied = False
                if atomic_observation is not None and atomic_release is not None:
                    from trader.settlement.kr_cutover import route_kr_settlement

                    def _atomic_buy_apply(conn, _obs, decision):
                        if (
                            not isinstance(fills_repo, FillsRepo)
                            or fills_repo.engine is not engine
                        ):
                            raise RuntimeError("KR_NATIVE_BUY_WRITER_SHARED_DB_REQUIRED")
                        _lock_buy_order_watermark(conn)
                        if native_fill_kwargs is not None:
                            fills_repo.upsert_fill(**native_fill_kwargs, _conn=conn)
                        if decision.qty_delta > 0 or decision.notional_delta != 0:
                            positions_repo.apply_fill(
                                env=env,
                                strategy=str(source_order.get("strategy") or strategy),
                                sid=int(source_order.get("sid") or 1),
                                mode=int(source_order.get("mode") or 1),
                                code=code,
                                market=source_order.get("market") or market,
                                side="BUY",
                                qty=int(decision.qty_delta),
                                price=float(buy_delta_price),
                                fee=0.0,
                                tax=0.0,
                                filled_at=order_time,
                                entry_meta_json=request_json.get("entry_meta") or _json_dict(source_order.get("entry_meta_json")),
                                entry_exit_plan=request_json.get("entry_exit_plan") or {},
                                portfolio_epoch_id=str(source_order.get("portfolio_epoch_id") or "") or None,
                                position_cycle_id=str(source_order.get("position_cycle_id") or "") or None,
                                order_id=str(source_order.get("order_id") or "") or None,
                                buy_application_cumulative_qty=int(decision.cumulative_qty),
                                buy_application_previous_confirmed_qty=(
                                    int(decision.cumulative_qty) - int(decision.qty_delta)
                                ),
                                buy_cost_delta_override=float(decision.notional_delta),
                                _conn=conn,
                            )
                        orders_repo.record_execution_claim_for_order(
                            str(source_order.get("client_order_key") or ""),
                            state=(
                                "FILLED"
                                if next_confirmed_qty >= int(source_order.get("qty") or qty or 0)
                                else "PARTIALLY_FILLED"
                            ),
                            cumulative_filled_qty=next_confirmed_qty,
                            authoritative=True,
                            _conn=conn,
                        )
                        atomic_is_pyramid_add = bool(
                            str((source_order or {}).get("stage") or "").upper() == "PB1-ADD"
                            or str(request_json.get("entry_reason") or "").upper() == "ENTRY_PYRAMID"
                        )
                        atomic_requested_buy_qty = int((source_order or {}).get("qty") or qty or 0)
                        if (
                            atomic_is_pyramid_add
                            and next_confirmed_qty >= atomic_requested_buy_qty > 0
                            and decision.price_status == "CONFIRMED"
                        ):
                            from trader.settlement.schema import applications as settlement_applications
                            prior_notional = conn.execute(
                                sa.select(settlement_applications.c.applied_notional).where(
                                    settlement_applications.c.settlement_key == decision.settlement_key
                                )
                            ).scalar_one()
                            cumulative_atomic_notional = (
                                float(prior_notional or 0.0)
                                + float(decision.notional_delta)
                            )
                            atomic_stage_avg_fill_price = (
                                cumulative_atomic_notional / float(decision.cumulative_qty)
                                if cumulative_atomic_notional > 0 and decision.cumulative_qty > 0
                                else float(filled_price or 0.0)
                            )
                            if not positions_repo.mark_pyramid_add_fill(
                                env=env,
                                strategy=str(source_order.get("strategy") or strategy),
                                sid=int(source_order.get("sid") or 1),
                                mode=int(source_order.get("mode") or 1),
                                code=code,
                                position_cycle_id=str(source_order.get("position_cycle_id") or ""),
                                portfolio_epoch_id=str(source_order.get("portfolio_epoch_id") or "") or None,
                                target_level=int(request_json.get("level") or 0),
                                client_order_key=client_order_key,
                                filled_qty=next_confirmed_qty,
                                requested_qty=atomic_requested_buy_qty,
                                fill_price=float(atomic_stage_avg_fill_price or 0.0),
                                filled_at=order_time,
                                pre_order_avg_buy_price=_to_float(request_json.get("pre_order_avg_buy_price")),
                                pre_order_stop_price=_to_float(request_json.get("pre_order_stop_price")),
                                _conn=conn,
                            ):
                                raise RuntimeError("KR_PYRAMID_ADD_STAGE_WRITE_FAILED")
                        _save_buy_order(conn)

                    route_result = route_kr_settlement(
                        engine=engine,
                        observation=atomic_observation,
                        release=atomic_release,
                        apply_atomic_economic_delta=_atomic_buy_apply,
                        apply_legacy=_legacy_buy_apply,
                    )
                    atomic_buy_applied = route_result.mode == "ATOMIC_SETTLEMENT"
                    logger.info(
                        "[SETTLEMENT_CUTOVER][KR][BUY] code=%s mode=%s cumulative=%s delta=%s",
                        code,
                        route_result.mode,
                        next_confirmed_qty,
                        (
                            route_result.atomic_decision.qty_delta
                            if route_result.atomic_decision is not None
                            else incremental_daily_qty
                        ),
                    )
                else:
                    _legacy_buy_apply()
                logger.info(
                    "[RECONCILE][BUY_POSITION_APPLY] code=%s incremental_qty=%s cumulative_qty=%s cycle=%s epoch=%s source=daily_ccld",
                    code,
                    incremental_daily_qty,
                    next_confirmed_qty,
                    source_order.get("position_cycle_id"),
                    source_order.get("portfolio_epoch_id"),
                )
            if defer_priced_buy_claim and not buy_claim_applied:
                # Price-only replay or a non-production adapter reaches this
                # path only after its economic evidence has been persisted.
                observation_error = _record_execution_claim_observation(
                    orders_repo=orders_repo,
                    source_order=source_order,
                    broker_status=status,
                    cumulative_filled_qty=claim_filled_qty,
                    requested_qty=_to_int((source_order or {}).get("qty")) or qty,
                )
                if observation_error:
                    execution_claim_observation_failures.append(
                        {
                            "client_order_key": str(
                                (source_order or {}).get("client_order_key") or ""
                            ),
                            "error": observation_error,
                        }
                    )
            # Reconstruct cumulative economics from *all* exactly attributed
            # KIS execution rows. This handles the case where holdings
            # confirmed quantity first and daily-ccld returns late executions
            # one at a time. Do not treat a per-execution price as a cumulative
            # order average or overwrite a confirmed cost with a guess.
            verified_cumulative_sell_price = None
            if side == "SELL" and source_order and next_confirmed_qty > 0:
                if cumulative_sell_evidence is not None:
                    verified_cumulative_sell_price = float(cumulative_sell_evidence["avg_price"])
                # A single exact KIS execution for the whole broker-confirmed
                # order is itself complete execution-price proof.
                if (
                    verified_cumulative_sell_price is None
                    and broker_cumulative_qty == next_confirmed_qty
                    and filled_qty == next_confirmed_qty
                    and filled_price is not None and filled_price > 0
                ):
                    verified_cumulative_sell_price = float(filled_price)
                elif verified_cumulative_sell_price is None and not defer_native_sell_claim and isinstance(getattr(fills_repo, "engine", None), sa.engine.Engine):
                    # For multiple partial executions, derive the weighted
                    # average from exact order-linked persisted broker fills.
                    # Test/diagnostic repositories without an engine cannot
                    # prove prior partial prices; leave PnL unresolved.
                    verified_cumulative_sell_price = _verified_order_sell_average_from_ccld_fills(
                        fills_repo=fills_repo, source_order=source_order,
                        env=env, confirmed_cumulative_qty=next_confirmed_qty,
                    )
            def _save_sell_order(conn):
                sell_applied_ids = set(applied_fill_ids)
                if trade_id:
                    sell_applied_ids.add(trade_id)
                orders_repo.upsert_reconciled_order(
                    env=env,
                    run_id=reconcile_run_id,
                    strategy=str((source_order or {}).get("strategy") or strategy),
                    sid=int((source_order or {}).get("sid") or 1),
                    mode=int((source_order or {}).get("mode") or 1),
                    code=code,
                    market=(source_order or {}).get("market") or market,
                    side=side,
                    ord_type=str(_first_value(row, ["ord_dvsn_cd", "ord_type"]) or "RECONCILED"),
                    qty=qty,
                    limit_price=price,
                    stage=str((source_order or {}).get("stage") or "RECONCILE"),
                    client_order_key=client_order_key,
                    kis_odno=kis_odno,
                    status=status,
                    request_json=request_json,
                    response_json={
                        **source_response,
                        **broker_row,
                        "confirmed_fill_qty": next_confirmed_qty,
                        "confirmed_fill_notional": next_confirmed_notional,
                        "confirmed_fill_price": (
                            float(next_confirmed_notional) / float(next_confirmed_qty)
                            if next_confirmed_qty > 0 and next_confirmed_notional > 0
                            else source_response.get("confirmed_fill_price")
                        ),
                        "broker_cumulative_evidence_type": (
                            "KIS_ORDER_CUMULATIVE_EXECUTION"
                            if cumulative_sell_evidence else source_response.get("broker_cumulative_evidence_type")
                        ),
                        "applied_broker_fill_ids": sorted(sell_applied_ids),
                        **({"day_v2_terminal_cancellation_proof": day_cancel_proof,
                            "day_v2_cancellation_row": dict(broker_row)}
                           if day_cancel_proof is not None else {}),
                        "source_order_id": (source_order or {}).get("order_id"),
                        "source_client_order_key": (source_order or {}).get("client_order_key"),
                    },
                    submitted_at=(source_order or {}).get("submitted_at") or order_time,
                    acked_at=(source_order or {}).get("acked_at") or order_time,
                    _conn=conn,
                )
            def _lock_sell_order_watermark(conn):
                table = schema_for_engine(engine).orders
                current = conn.execute(
                    sa.select(table.c.status, table.c.response_json).where(
                        table.c.order_id == uuid_value_for_url(str(engine.url), str(source_order.get("order_id") or ""))
                    ).with_for_update()
                ).one_or_none()
                if current is None:
                    raise RuntimeError("KR_NATIVE_SELL_SOURCE_ORDER_MISSING")
                current_status = str(current[0] or "").upper()
                current_response = _json_dict(current[1])
                fields = ("confirmed_fill_qty", "confirmed_fill_notional", "applied_broker_fill_ids")
                if (
                    current_status != str(source_order.get("status") or "").upper()
                    or any(current_response.get(k) != source_response.get(k) for k in fields)
                ):
                    raise RuntimeError("KR_NATIVE_SELL_STALE_ORDER_RETRY")
            if side == "SELL" and source_order and (
                incremental_daily_qty > 0 or verified_cumulative_sell_price is not None or defer_native_sell_claim
            ):
                def _legacy_sell_apply():
                    if not defer_native_sell_claim:
                        return _apply_sell_position()
                    if not (getattr(fills_repo, "engine", None) is engine and getattr(positions_repo, "engine", None) is engine):
                        raise RuntimeError("KR_NATIVE_SELL_SHARED_DB_REQUIRED")
                    with fills_repo.engine.begin() as conn:
                        _selected_native_write = None
                        if _selected_native_row is not None:
                            _selected_native_mode.writer_budget(conn)
                        _lock_sell_order_watermark(conn)
                        if _selected_native_row is not None:
                            _selected_native_write = _selected_native_mode.before_native_apply(
                                conn, _selected_native_row, source_order, cumulative_sell_evidence, native_fill_kwargs,
                            )
                        if native_fill_kwargs is not None:
                            fills_repo.upsert_fill(**native_fill_kwargs, _conn=conn)
                        result = _apply_sell_position(conn)
                        if _selected_native_write is not None and callable(getattr(_selected_native_mode,"native_claim_grant",None)):
                            with _selected_native_mode.native_claim_grant(conn,_selected_native_write):
                                _apply_sell_claim(conn)
                        else:
                            _apply_sell_claim(conn)
                        _save_sell_order(conn)
                        if _selected_native_write is not None:
                            _selected_native_mode.after_native_apply(conn, _selected_native_write)
                        return result

                def _apply_kr_tp_stage_journal(conn):
                    tp_contract = request_json.get("kr_us_tp_contract")
                    tp_stage = str(request_json.get("kr_us_tp_stage") or "").upper()
                    if not tp_contract and not tp_stage:
                        return None
                    if not tp_contract or not tp_stage:
                        reason = "KR_TP_STAGE_CONTRACT_INCOMPLETE"
                        execution_claim_observation_failures.append({
                            "client_order_key": str(source_order.get("client_order_key") or ""),
                            "error": reason,
                        })
                        logger.error(
                            "[KR_PROFIT_PARITY][KIS_PROOF_FAIL_CLOSED] code=%s stage=%s reason=%s",
                            code, tp_stage or "UNKNOWN", reason,
                        )
                        return False
                    try:
                        from datetime import date as _tp_date
                        from trader.account_state import get_account_key as _tp_account_key
                        from trader.kr.us_profit_stage_journal import observe_broker_stage
                        from trader.kr.us_standard_profit_parity import verified_contract
    
                        original_trade_date = _tp_date.fromisoformat(
                            str(request_json.get("kr_us_tp_trade_date") or "")
                        )
                        source_odno = str(
                            source_order.get("kis_odno") or source_order.get("broker_order_id") or ""
                        ).lstrip("0") or "0"
                        original_odno = str(row.get("odno") or "").lstrip("0") or "0"
                        if not (
                            verified_contract(tp_contract)
                            and str(tp_contract.get("activation_mode")) == "ACTIVE_PRACTICE"
                            and str(row.get("sll_buy_dvsn_cd") or "") == "01"
                            and str(row.get("pdno") or "").zfill(6) == str(code).zfill(6)
                            and str(row.get("ord_dt") or "") == original_trade_date.strftime("%Y%m%d")
                            and source_odno != "0" and source_odno == original_odno
                            and str(row.get("cncl_yn") or "N").upper() == "N"
                            and str(source_order.get("position_cycle_id") or "") == tp_contract.get("position_cycle_id")
                            and str(source_order.get("trading_epoch_id") or "") == tp_contract.get("trading_epoch_id")
                            and str(source_order.get("strategy") or "") == "pb1_pullback_close"
                        ):
                            reason = "KR_TP_KIS_ORIGINAL_ORDER_PROOF_MISMATCH"
                            execution_claim_observation_failures.append({
                                "client_order_key": str(source_order.get("client_order_key") or ""),
                                "error": reason,
                            })
                            logger.error(
                                "[KR_PROFIT_PARITY][KIS_PROOF_FAIL_CLOSED] code=%s stage=%s reason=%s",
                                code, tp_stage, reason,
                            )
                            return False
                        tp_update = observe_broker_stage(
                            engine=engine, contract=tp_contract,
                            account_id=_tp_account_key(env=env, kis=kis),
                            trading_epoch_id=str(source_order.get("trading_epoch_id") or ""),
                            position_cycle_id=str(source_order.get("position_cycle_id") or ""),
                            code=str(code).zfill(6), stage=tp_stage,
                            client_order_key=str(source_order.get("client_order_key") or ""),
                            broker_odno=str(row.get("odno") or ""),
                            cumulative_filled_qty=int(next_confirmed_qty or 0),
                            broker_order_accepted=True,
                            broker_fill_source="KIS_DAILY_CCLD_VERIFIED",
                            source_trade_date=original_trade_date,
                            **({"cancellation_row": broker_row} if tp_cancel_proof is not None else {}),
                            _conn=conn,
                        )
                        if not tp_update.accepted:
                            reason = "KR_TP_STAGE_BROKER_PROOF_NOT_STORED:" + tp_update.reason
                            execution_claim_observation_failures.append({
                                "client_order_key": str(source_order.get("client_order_key") or ""),
                                "error": reason,
                            })
                            logger.error(
                                "[KR_PROFIT_PARITY][KIS_PROOF_FAIL_CLOSED] code=%s stage=%s reason=%s",
                                code, tp_stage, reason,
                            )
                            return False
                        logger.info(
                            "[KR_PROFIT_PARITY][KIS_PROVEN_STAGE] code=%s stage=%s "
                            "status=%s cumulative=%s order=%s",
                            code, tp_stage, tp_update.status, next_confirmed_qty, original_odno,
                        )
                        return True
                    except Exception as exc:
                        reason = "KR_TP_STAGE_OBSERVATION_FAILED:" + type(exc).__name__
                        execution_claim_observation_failures.append({
                            "client_order_key": str(source_order.get("client_order_key") or ""),
                            "error": reason,
                        })
                        logger.exception(
                            "[KR_PROFIT_PARITY][KIS_PROOF_FAIL_CLOSED] code=%s stage=%s reason=%s",
                            code, tp_stage, reason,
                        )
                        return False

                def _apply_sell_claim(conn):
                    # TP stage proof is part of the same transaction as native
                    # SELL fill, position, execution claim and order watermark.
                    # A journal failure must roll back the economic projection.
                    tp_stage_accepted = _apply_kr_tp_stage_journal(conn)
                    cancelled = status in {"CANCELLED", "CANCELED", "CANCEL"}
                    try:
                        snapshot = orders_repo.record_execution_claim_for_order(
                            str(source_order.get("client_order_key") or ""),
                            state=("CANCELLED" if cancelled else
                                   "FILLED" if next_confirmed_qty >= int(source_order.get("qty") or qty or 0)
                                   else "PARTIALLY_FILLED"),
                            cumulative_filled_qty=(broker_cumulative_qty if cancelled else next_confirmed_qty),
                            authoritative=(broker_cumulative_qty is not None if cancelled else True), _conn=conn,
                        )
                    except LookupError:
                        return
                    claim_state = str(getattr(snapshot, "action_state", "") or "").upper()
                    if not getattr(snapshot, "active_attempt_id", None) and claim_state in {"RETRYABLE", "PARTIALLY_SATISFIED", "SATISFIED"}:
                        fields = {}
                        if (
                            claim_state == "SATISFIED"
                            and isinstance(execution_meta_update, dict)
                            and tp_stage_accepted is not False
                        ):
                            fields.update(execution_meta_update)
                        stage_name = str(request_json.get("profit_capture_stage") or "").lower()
                        if stage_name in {"tp1", "tp2", "tp3"} and tp_stage_accepted is not False:
                            fields[f"kr_{stage_name}_pending"] = False
                        if fields:
                            positions_repo.update_position_fields(
                                env=env, strategy=str(source_order.get("strategy") or strategy),
                                sid=int(source_order.get("sid") or 1), mode=int(source_order.get("mode") or 1),
                                code=code, fields={"position_meta": fields},
                                position_cycle_id=str(source_order.get("position_cycle_id") or ""),
                                portfolio_epoch_id=str(source_order.get("portfolio_epoch_id") or "") or None, _conn=conn,
                            )

                def _apply_sell_position(conn=None):
                    sell_price = verified_cumulative_sell_price
                    if sell_price is None and conn is not None:
                        sell_price = _verified_order_sell_average_from_ccld_fills(
                            fills_repo=fills_repo, source_order=source_order, env=env,
                            confirmed_cumulative_qty=next_confirmed_qty, _conn=conn,
                        )
                    kwargs = {} if conn is None else {"_conn": conn}
                    return positions_repo.reconcile_sell_execution(
                        env=env,
                        strategy=str(source_order.get("strategy") or strategy),
                        sid=int(source_order.get("sid") or 1),
                        mode=int(source_order.get("mode") or 1),
                        code=code,
                        market=source_order.get("market") or market,
                        confirmed_cumulative_qty=next_confirmed_qty,
                        fill_price=sell_price,
                        filled_at=order_time,
                        position_cycle_id=str(source_order.get("position_cycle_id") or ""),
                        portfolio_epoch_id=str(source_order.get("portfolio_epoch_id") or "") or None,
                        order_id=str(source_order.get("order_id") or ""),
                        pre_order_holding_qty=_to_int(request_json.get("pre_order_holding_qty")),
                        broker_holding_qty=None,
                        # An exact ORIGINAL-day cumulative KIS SELL amount is
                        # the only authority permitted to supersede a historic
                        # manually entered provisional MTS execution price.
                        native_original_order_price_proof=(cumulative_sell_evidence is not None),
                        **kwargs,
                    )

                if atomic_observation is not None and atomic_release is not None:
                    from trader.settlement.kr_cutover import route_kr_settlement

                    def _atomic_sell_apply(conn, _obs, _decision):
                        _lock_sell_order_watermark(conn)
                        if native_fill_kwargs is not None:
                            fills_repo.upsert_fill(**native_fill_kwargs, _conn=conn)
                        tp_stage_accepted = _apply_kr_tp_stage_journal(conn)
                        sell_price = verified_cumulative_sell_price
                        if sell_price is None:
                            sell_price = _verified_order_sell_average_from_ccld_fills(
                                fills_repo=fills_repo, source_order=source_order, env=env,
                                confirmed_cumulative_qty=next_confirmed_qty, _conn=conn,
                            )
                        claim_snapshot = orders_repo.record_execution_claim_for_order(
                            str(source_order.get("client_order_key") or ""),
                            state=(
                                "CANCELLED" if (tp_cancel_proof is not None or day_cancel_proof is not None) else
                                "FILLED"
                                if next_confirmed_qty >= int(source_order.get("qty") or qty or 0)
                                else "PARTIALLY_FILLED"
                            ),
                            cumulative_filled_qty=next_confirmed_qty,
                            authoritative=True,
                            _conn=conn,
                        )
                        claim_state = str(getattr(claim_snapshot, "action_state", "") or "").upper()
                        claim_active_attempt = getattr(claim_snapshot, "active_attempt_id", None)
                        if (
                            not claim_active_attempt
                            and claim_state in {"RETRYABLE", "PARTIALLY_SATISFIED", "SATISFIED"}
                        ):
                            atomic_meta_fields: dict[str, Any] = {}
                            if claim_state == "SATISFIED" and tp_stage_accepted is not False:
                                execution_meta_update = request_json.get("execution_meta_update")
                                if isinstance(execution_meta_update, dict):
                                    atomic_meta_fields.update(execution_meta_update)
                            profit_capture_stage = str(
                                request_json.get("profit_capture_stage") or ""
                            ).lower()
                            if (
                                profit_capture_stage in {"tp1", "tp2", "tp3"}
                                and tp_stage_accepted is not False
                            ):
                                atomic_meta_fields[f"kr_{profit_capture_stage}_pending"] = False
                            if atomic_meta_fields:
                                positions_repo.update_position_fields(
                                    env=env,
                                    strategy=str(source_order.get("strategy") or strategy),
                                    sid=int(source_order.get("sid") or 1),
                                    mode=int(source_order.get("mode") or 1),
                                    code=code,
                                    fields={"position_meta": atomic_meta_fields},
                                    position_cycle_id=str(source_order.get("position_cycle_id") or ""),
                                    portfolio_epoch_id=str(source_order.get("portfolio_epoch_id") or "") or None,
                                    _conn=conn,
                                )
                        positions_repo.reconcile_sell_execution(
                            env=env,
                            strategy=str(source_order.get("strategy") or strategy),
                            sid=int(source_order.get("sid") or 1),
                            mode=int(source_order.get("mode") or 1),
                            code=code,
                            market=source_order.get("market") or market,
                            confirmed_cumulative_qty=next_confirmed_qty,
                            fill_price=sell_price,
                            filled_at=order_time,
                            position_cycle_id=str(source_order.get("position_cycle_id") or ""),
                            portfolio_epoch_id=str(source_order.get("portfolio_epoch_id") or "") or None,
                            order_id=str(source_order.get("order_id") or ""),
                            pre_order_holding_qty=_to_int(request_json.get("pre_order_holding_qty")),
                            broker_holding_qty=None,
                            native_original_order_price_proof=(cumulative_sell_evidence is not None),
                            _conn=conn,
                        )
                        _save_sell_order(conn)

                    route_result = route_kr_settlement(
                        engine=engine,
                        observation=atomic_observation,
                        release=atomic_release,
                        apply_atomic_economic_delta=_atomic_sell_apply,
                        apply_legacy=_legacy_sell_apply,
                    )
                    logger.info(
                        "[SETTLEMENT_CUTOVER][KR][SELL] code=%s mode=%s cumulative=%s",
                        code, route_result.mode, next_confirmed_qty,
                    )
                else:
                    _legacy_sell_apply()
                logger.info(
                    "[RECONCILE][SELL_POSITION_APPLY] code=%s incremental_qty=%s "
                    "cumulative_qty=%s cycle=%s epoch=%s source=daily_ccld",
                    code,
                    incremental_daily_qty,
                    next_confirmed_qty,
                    source_order.get("position_cycle_id"),
                    source_order.get("portfolio_epoch_id"),
                )
            if incremental_daily_qty > 0 or cumulative_sell_evidence is not None:
                if incremental_daily_qty > 0:
                    fill_count += 1
                    filled_codes.append(code)
                if trade_id:
                    applied_fill_ids.add(trade_id)
                # Persist actual KIS notional even if qty was already confirmed
                # by a prior holdings-only observation (price-only recovery).
                # Keep the historical strategy/position provenance unchanged.
                if not defer_native_sell_claim:
                    _save_sell_order(None)
            # Do not advance KR US-standard TP on ACK/holdings inference.
            # Only the exact native KIS daily-ccld original order, with matching
            # date, side, symbol, ODNO and durable stage claim, is stage truth.
            tp_contract = request_json.get("kr_us_tp_contract")
            tp_stage = str(request_json.get("kr_us_tp_stage") or "").upper()
            if (
                side == "SELL" and source_order and not defer_native_sell_claim
                and bool(tp_contract) != bool(tp_stage)
            ):
                reason = "KR_TP_STAGE_CONTRACT_INCOMPLETE"
                execution_claim_observation_failures.append({
                    "client_order_key": str(source_order.get("client_order_key") or ""),
                    "error": reason,
                })
                logger.error(
                    "[KR_PROFIT_PARITY][KIS_PROOF_FAIL_CLOSED] code=%s stage=%s reason=%s",
                    code, tp_stage or "UNKNOWN", reason,
                )
            if side == "SELL" and source_order and tp_contract and tp_stage and not defer_native_sell_claim:
                try:
                    from datetime import date as _tp_date
                    from trader.account_state import get_account_key as _tp_account_key
                    from trader.kr.us_profit_stage_journal import observe_broker_stage
                    from trader.kr.us_standard_profit_parity import verified_contract
                    original_trade_date = _tp_date.fromisoformat(
                        str(request_json.get("kr_us_tp_trade_date") or "")
                    )
                    source_odno = str(
                        source_order.get("kis_odno") or source_order.get("broker_order_id") or ""
                    ).lstrip("0") or "0"
                    original_odno = str(row.get("odno") or "").lstrip("0") or "0"
                    if not (
                        verified_contract(tp_contract)
                        and str(tp_contract.get("activation_mode")) == "ACTIVE_PRACTICE"
                        and str(row.get("sll_buy_dvsn_cd") or "") == "01"
                        and str(row.get("pdno") or "").zfill(6) == str(code).zfill(6)
                        and str(row.get("ord_dt") or "") == original_trade_date.strftime("%Y%m%d")
                        and source_odno != "0" and source_odno == original_odno
                        and str(row.get("cncl_yn") or "N").upper() == "N"
                        and str(source_order.get("position_cycle_id") or "") == tp_contract.get("position_cycle_id")
                        and str(source_order.get("trading_epoch_id") or "") == tp_contract.get("trading_epoch_id")
                        and str(source_order.get("strategy") or "") == "pb1_pullback_close"
                    ):
                        raise RuntimeError("KR_TP_KIS_ORIGINAL_ORDER_PROOF_MISMATCH")
                    tp_update = observe_broker_stage(
                        engine=engine, contract=tp_contract,
                        account_id=_tp_account_key(env=env, kis=kis),
                        trading_epoch_id=str(source_order.get("trading_epoch_id") or ""),
                        position_cycle_id=str(source_order.get("position_cycle_id") or ""),
                        code=str(code).zfill(6), stage=tp_stage,
                        client_order_key=str(source_order.get("client_order_key") or ""),
                        broker_odno=str(row.get("odno") or ""),
                        cumulative_filled_qty=int(next_confirmed_qty or 0),
                        broker_order_accepted=True,
                        broker_fill_source="KIS_DAILY_CCLD_VERIFIED",
                        source_trade_date=original_trade_date,
                        **({"cancellation_row": broker_row} if tp_cancel_proof is not None else {}),
                    )
                    if not tp_update.accepted:
                        raise RuntimeError("KR_TP_STAGE_BROKER_PROOF_NOT_STORED:" + tp_update.reason)
                    logger.info(
                        "[KR_PROFIT_PARITY][KIS_PROVEN_STAGE] code=%s stage=%s "
                        "status=%s cumulative=%s order=%s",
                        code, tp_stage, tp_update.status, next_confirmed_qty, original_odno,
                    )
                    if execution_action and isinstance(execution_meta_update, dict):
                        _project_pb1_exit_stage_truth(
                            orders_repo=orders_repo,
                            positions_repo=positions_repo,
                            env=env,
                            code=code,
                            strategy=str(source_order.get("strategy") or strategy),
                            source_order=source_order,
                            request_json=request_json,
                        )
                except Exception as tp_err:
                    logger.exception(
                        "[KR_PROFIT_PARITY][KIS_PROOF_FAIL_CLOSED] code=%s stage=%s "
                        "reason=%s",
                        code, tp_stage, type(tp_err).__name__,
                    )
                    execution_claim_observation_failures.append({
                        "client_order_key": str(source_order.get("client_order_key") or ""),
                        "error": "kr_tp_kis_stage:" + type(tp_err).__name__,
                    })
            profit_capture_stage = str(request_json.get("profit_capture_stage") or "").lower()
            requested_sell_qty = int((source_order or {}).get("qty") or 0)
            cumulative_filled_qty = (
                _to_int(_first_value(row, ["tot_ccld_qty", "filled_qty", "cumulative_filled_qty"]))
                or int(filled_qty or 0)
            )
            if (
                side == "SELL"
                and source_order
                and profit_capture_stage in {"tp1", "tp2", "tp3"}
                and cumulative_filled_qty >= requested_sell_qty > 0
            ):
                positions_repo.mark_profit_capture_fill(
                    env=env,
                    strategy=strategy,
                    sid=int(source_order.get("sid") or 1),
                    mode=int(source_order.get("mode") or 1),
                    code=code,
                    position_cycle_id=str(source_order.get("position_cycle_id") or ""),
                    stage=profit_capture_stage,
                    client_order_key=client_order_key,
                    filled_qty=cumulative_filled_qty,
                )

    _kr_reconcile_row_timing = _kr_reconcile_latency.snapshot()
    if target_ack is not None:
        # Do not run account-wide historical claim recovery/health for an
        # individual positive probe. Regular reconciliation still owns that
        # work and every normal BUY authorization uses its complete evidence.
        logger.info(
            "[KR_LATENCY][ACK_TARGET_SETTLEMENT] code=%s side=%s odno=%s fetch_ms=%.3f apply_ms=%.3f orders=%s fills=%s",
            target_ack[0], target_ack[1], target_ack[2], _ccld_fetch_ms,
            (time.monotonic() - _ccld_apply_started) * 1000.0, order_count, fill_count,
        )
        return {
            "ok": bool(order_count and not execution_claim_observation_failures),
            "target_only": True, "orders": order_count, "fills": fill_count,
            "filled_codes": filled_codes, "execution_claim_observation_failures": len(execution_claim_observation_failures),
        }

    _kr_claim_recovery_started = time.monotonic()
    # Repair only claims with a durable, explicit before-KIS-request error.
    # The normal submit path already attempts release_before_submit, but a DB
    # failure there may leave the action IN_FLIGHT across restart.  Missing
    # broker IDs, EXPIRED rows, and ambiguous ACKs are never sufficient proof.
    if (
        strict_sell_targets is None
        and strategy == "pb1_pullback_close"
        and degraded_reason is None
        and str(ccld_status).lower() == "ok"
        and hasattr(orders_repo, "recover_proven_kr_pb1_prebroker_claims")
    ):
        try:
            recovered_claims = orders_repo.recover_proven_kr_pb1_prebroker_claims(env=env)
            if recovered_claims:
                logger.info(
                    "[RECONCILE][KR_PB1][PROVEN_PREBROKER_CLAIMS_RECOVERED] count=%s",
                    recovered_claims,
                )
            # 2026-10-13's source SHA proves five historical SELL errors
            # occurred in get_positions() BEFORE order HTTP. Their old handler
            # wrongly called them UNRESOLVED_ACK. This source-proven migration
            # is tightly scoped to practice / original SHA / exact code/date/
            # exception; true ambiguous broker orders retain their fence.
            if hasattr(orders_repo, "recover_audited_oct13_kr_pb1_prehttp_sells"):
                recovered_legacy_sells = orders_repo.recover_audited_oct13_kr_pb1_prehttp_sells(env=env)
                if recovered_legacy_sells:
                    logger.warning(
                        "[RECONCILE][KR_PB1][OCT13_LEGACY_PREHTTP_SELLS_CORRECTED] count=%s",
                        recovered_legacy_sells,
                    )
        except Exception as exc:
            degraded_reason = "prebroker_claim_recovery_failed"
            logger.warning(
                "[RECONCILE][KR_PB1][PREBROKER_CLAIM_RECOVERY_FAIL] err_type=%s action=RETAIN_FENCE",
                type(exc).__name__,
            )

    reasons = [f"orders:{order_count}", f"fills:{fill_count}"]
    if execution_claim_observation_failures:
        degraded_reason = degraded_reason or "execution_claim_observation_failed"
    _kr_claim_recovery_ms = 1000.0 * (time.monotonic() - _kr_claim_recovery_started)
    # Execution claims store SHA256(account_key) and the exact active epoch.
    # A global KR-only count includes unresolved orders belonging to an older
    # practice account, creating an incorrect current-account DEGRADED signal.
    # If the enforced account boundary cannot be established, fail closed;
    # never silently fall back to an unscoped success/health report.
    _kr_claim_health_started = time.monotonic()
    try:
        account_key = get_account_key(env=env, kis=kis)
        claim_epoch_id = active_trading_epoch_id(
            engine, env=env, account_id=account_key,
            required=trading_epoch_enforced(),
        )
        claim_scope = (
            {
                "env": env,
                "account_id": hashlib.sha256(account_key.encode("utf-8")).hexdigest(),
                "trading_epoch_id": str(claim_epoch_id),
            }
            if claim_epoch_id else {}
        )
        execution_claim_health = _execution_claim_health(
            orders_repo, market="KR", trade_date=now_kst().date(),
            **claim_scope,
        )
    except Exception as exc:
        logger.error(
            "[RECONCILE][EXECUTION_CLAIM][SCOPE_UNAVAILABLE] type=%s action=FAIL_CLOSED",
            type(exc).__name__,
        )
        degraded_reason = degraded_reason or "execution_claim_scope_unavailable"
        execution_claim_health = {
            "available": False,
            "error": "execution_claim_scope_unavailable",
        }
    integrity_reason = _execution_claim_integrity_reason(
        execution_claim_health,
        observation_failures=len(execution_claim_observation_failures),
    )
    degraded_reason = degraded_reason or integrity_reason
    execution_claim_health["integrity_status"] = (
        "DEGRADED" if degraded_reason else "OK"
    )
    if degraded_reason:
        execution_claim_health["integrity_reason"] = degraded_reason
    if execution_claim_observation_failures:
        execution_claim_health["observation_persistence_failures"] = len(
            execution_claim_observation_failures
        )
    if degraded_reason:
        reasons.append(f"degraded:{degraded_reason}")
    _kr_claim_health_ms = 1000.0 * (time.monotonic() - _kr_claim_health_started)
    _kr_ledger_started = time.monotonic()
    ledger_repo.append_event(
        env=env,
        run_id=reconcile_run_id,
        strategy=strategy,
        event_type="RECONCILE",
        ts=now_kst(),
        ok=not bool(degraded_reason),
        reasons=reasons,
        payload_json={
            "orders": order_count,
            "fills": fill_count,
            "degraded": degraded_reason,
            "execution_claim_observation_failures": execution_claim_observation_failures,
        },
    )
    _kr_ledger_ms = 1000.0 * (time.monotonic() - _kr_ledger_started)
    _ccld_apply_ms = (time.monotonic() - _ccld_apply_started) * 1000.0
    _kr_known_ms = (
        _kr_reconcile_row_timing["row_total_ms"]
        + _kr_claim_recovery_ms + _kr_claim_health_ms + _kr_ledger_ms
    )
    _kr_reconcile_breakdown = {
        **_kr_reconcile_row_timing,
        "claim_recovery_ms": round(_kr_claim_recovery_ms, 3),
        "claim_health_ms": round(_kr_claim_health_ms, 3),
        "ledger_event_ms": round(_kr_ledger_ms, 3),
        "apply_total_ms": round(_ccld_apply_ms, 3),
        "unattributed_apply_ms": round(max(0.0, _ccld_apply_ms - _kr_known_ms), 3),
        "broker_fetch_ms": round(_ccld_fetch_ms, 3),
        "terminal_replay_skips": terminal_replay_skips,
    }
    logger.info(
        "[KR_LATENCY][CCLD_BREAKDOWN] %s",
        json.dumps(_kr_reconcile_breakdown, sort_keys=True),
    )
    logger.info(
        "[KR_LATENCY][BULK_SOURCE_APPLY] rows=%s scope_enabled=%s "
        "hits=%s misses=%s ambiguous=%s exact_lookups=%s bulk_read_ms=%.3f "
        "claim_health_preserved=1 order_authorization=0",
        len(rows or []), int(_bulk_source_index is not None),
        _bulk_source_stats["source_hits"], _bulk_source_stats["source_misses"],
        _bulk_source_stats["source_ambiguous"],
        _bulk_source_stats["exact_lookup_calls"],
        _bulk_source_stats["bulk_read_ms"],
    )
    logger.info(
        "[KR_LATENCY][CCLD_APPLY] date=%s rows=%s orders=%s new_fills=%s elapsed_ms=%.3f",
        today, len(rows or []), order_count, fill_count, _ccld_apply_ms,
    )
    logger.info("[RECONCILE][DONE] env=%s orders=%s fills=%s source=%s", env, order_count, fill_count, "daily_ccld")
    reconcile_repo.append_log(
        env=env,
        strategy=strategy,
        tick_ts=now_kst(),
        action="reconcile_today",
        details_json={
            "orders": order_count,
            "fills": fill_count,
            "ccld_fetch_ms": round(_ccld_fetch_ms, 3),
            "ccld_apply_and_health_ms": round(_ccld_apply_ms, 3),
            "ccld_latency_breakdown": dict(_kr_reconcile_breakdown),
            "source_bulk_lookup": dict(_bulk_source_stats),
            "degraded": degraded_reason,
            "execution_claim_observation_failures": execution_claim_observation_failures,
        },
    )
    return {
        "ok": not bool(degraded_reason),
        "orders": order_count,
        "fills": fill_count,
        "verified_infinite_owner_orders": verified_infinite_owner_orders,
        "terminal_replay_skips": terminal_replay_skips,
        "degraded": degraded_reason,
        "ccld_status": ccld_status,
        "filled_codes": filled_codes,
        "fill_source": "daily_ccld",
        "execution_claim_observation_failures": len(execution_claim_observation_failures),
        "execution_claim_observation_failure_details": execution_claim_observation_failures,
        "execution_claim_health": execution_claim_health,
    }


def reconcile_kis(
    *,
    engine,
    kis: KisAPI,
    env: str,
    run_id: str | None,
    strategy: str,
    tick_ts: datetime,
    balance_snapshot: dict | None = None,
    runtime_dir: str | None = None,
    historical_recovery: bool = True,
) -> dict[str, object]:
    # CURRENT_ONLY reconciles today's actual KIS originals/fills and verifies
    # current account truth; it NEVER repairs historical BUYs/positions/meta.
    # The calling lane must prove a durable same-account/epoch full recovery
    # before using this mode for any new BUY.
    reconcile_run_id = _resolve_reconcile_run_id(
        engine,
        run_id,
        (os.getenv("TRADER_RUN_ID") or "").strip() or None,
    )
    holdings_error = None
    holdings_rows: list[dict] = []
    _kr_reconcile_started = time.monotonic()
    fresh_balance_proven = False
    try:
        # An injected cached balance without a trusted verified timestamp is
        # never promoted to today's broker truth. Conversely, explicitly
        # expose WHY all current-only ticks fail the provenance check; a
        # boolean alone obscures missing KIS timestamps vs a true API outage.
        snapshot = balance_snapshot if balance_snapshot is not None else kis.get_balance_cached(force=True)
        if not isinstance(snapshot, dict):
            raise RuntimeError("KR_BALANCE_SNAPSHOT_NOT_DICT")
        native_status = snapshot.get("rt_cd")
        broker_response_ok = native_status is None or str(native_status) == "0"
        has_holdings = isinstance(snapshot.get("output1"), list)
        has_summary = bool(snapshot.get("output2"))
        proof_source = "INJECTED_TICK_SNAPSHOT" if balance_snapshot is not None else "FORCED_KIS_BALANCE"
        age = None
        if balance_snapshot is None:
            fresh_balance_proven = bool(broker_response_ok and has_holdings and has_summary)
            proof_reason = "VERIFIED_FORCED_KIS" if fresh_balance_proven else "BROKER_BALANCE_RESPONSE_INVALID"
        else:
            try:
                at = datetime.fromisoformat(str(snapshot.get("_kr_verified_fresh_at_kst") or ""))
                if at.tzinfo is None:
                    proof_reason = "INJECTED_FRESH_TIMESTAMP_UNATTESTED"
                else:
                    age = (now_kst() - at).total_seconds()
                    proof_reason = ("VERIFIED_INJECTED_FRESH"
                                    if 0 <= age <= 20 and broker_response_ok and has_holdings
                                    else "INJECTED_FRESHNESS_OR_RESPONSE_INVALID")
                fresh_balance_proven = bool(
                    at.tzinfo and age is not None and 0 <= age <= 20
                    and broker_response_ok and has_holdings
                )
            except (TypeError, ValueError, OverflowError):
                proof_reason = "INJECTED_FRESH_TIMESTAMP_MISSING_OR_INVALID"
                fresh_balance_proven = False
            if not fresh_balance_proven:
                # 2026-11-18: an authentic injected balance became 22.684s
                # old while DB reads were running. Never extend its 20s
                # freshness allowance, and never infer freshness from the
                # aged cached payload. Instead obtain a NEW KIS balance now.
                # On API failure/invalid response the BUY gate remains closed.
                stale_reason = proof_reason
                try:
                    refreshed = kis.get_balance_cached(force=True)
                    if isinstance(refreshed, dict):
                        ref_status = refreshed.get("rt_cd")
                        ref_ok = ref_status is None or str(ref_status) == "0"
                        ref_rows_ok = isinstance(refreshed.get("output1"), list)
                        ref_summary_ok = bool(refreshed.get("output2"))
                    else:
                        ref_ok = ref_rows_ok = ref_summary_ok = False
                    if ref_ok and ref_rows_ok and ref_summary_ok:
                        snapshot = refreshed
                        fresh_balance_proven = True
                        broker_response_ok, has_holdings, has_summary = True, True, True
                        proof_source = "FORCED_KIS_BALANCE_AFTER_STALE_INJECTION"
                        proof_reason = "NEW_AUTHENTICATED_BROKER_RESPONSE"
                        logger.info(
                            "[KR_RECONCILE][INJECTED_STALE_REFRESH][RECOVERED] "
                            "previous_reason=%s action=USE_NEW_KIS_BALANCE",
                            stale_reason,
                        )
                    else:
                        proof_reason = "FORCED_KIS_BALANCE_RESPONSE_INVALID"
                        logger.warning(
                            "[KR_RECONCILE][INJECTED_STALE_REFRESH][REJECTED] "
                            "previous_reason=%s native_ok=%s holdings_valid=%s "
                            "summary_valid=%s action=BLOCK_NEW_BUY",
                            stale_reason, int(ref_ok), int(ref_rows_ok),
                            int(ref_summary_ok),
                        )
                except Exception as refresh_exc:
                    proof_reason = "FORCED_KIS_BALANCE_FETCH_FAILED"
                    logger.warning(
                        "[KR_RECONCILE][INJECTED_STALE_REFRESH][FAILED] "
                        "previous_reason=%s error_type=%s action=BLOCK_NEW_BUY",
                        stale_reason, type(refresh_exc).__name__,
                    )
        logger.info(
            "[KR_RECONCILE][CURRENT_ONLY_BALANCE_PROVENANCE] source=%s fresh=%s "
            "reason=%s native_status_ok=%s holdings_type_valid=%s "
            "summary_present=%s injected_age_sec=%s historical_recovery=%s",
            proof_source, int(fresh_balance_proven), proof_reason,
            int(broker_response_ok), int(has_holdings), int(has_summary),
            round(age, 3) if age is not None else None,
            int(bool(historical_recovery)),
        )
        holdings_rows = snapshot.get("output1") or []
    except KisTemporaryError as exc:
        holdings_error = str(exc)
        logger.error("[KIS][HTTP][FAIL_SOFT] step=holdings err=%s", exc, exc_info=True)
        holdings_rows = []
    except Exception as exc:
        holdings_error = str(exc)
        logger.error("[KIS][HTTP][FAIL_SOFT] step=holdings err=%s", exc, exc_info=True)
        holdings_rows = []

    ctx: RunContext | None = None
    try:
        exec_mode = "LIVE" if env == "real" else "DIAG"
        ctx = RunContext(
            account_env=env,
            exec_mode=exec_mode,
            strategy=strategy,
            dry_run=False,
            run_id=reconcile_run_id,
        )
        if historical_recovery:
            reconcile_result = reconcile_today(engine=engine, kis=kis, ctx=ctx)
        else:
            reconcile_result = reconcile_today(engine=engine, kis=kis, ctx=ctx, _current_only=True)
    except Exception as exc:
        logger.error("[KIS][HTTP][FAIL_SOFT] step=reconcile_today err=%s", exc, exc_info=True)
        reconcile_result = {"ok": False, "reason": "reconcile_today_failed", "err": str(exc)}
    logger.info("[KR_RECONCILE][BROKER_CRITICAL] elapsed_ms=%.1f run_id=%s",
                1000 * (time.monotonic() - _kr_reconcile_started), reconcile_run_id)
    orders_count = int(reconcile_result.get("orders") or 0)
    fills_count = int(reconcile_result.get("fills") or 0)
    reset_mode = bool(env == "practice" and account_reset_mode())
    account_key = get_account_key(env=env, kis=kis)
    masked_account = get_masked_account_key(env=env, kis=kis)

    orders_repo = OrdersRepo(engine)
    fills_repo = FillsRepo(engine)
    positions_repo = PositionsRepo(engine)
    _kr_promotion_started = time.monotonic()
    # Freshness alone cannot prove a complete authenticated holdings list.
    # Never infer execution quantities from a DIAG stub or a partial page.
    promotion_balance_complete = bool(
        not holdings_error and fresh_balance_proven
        and isinstance(snapshot, dict)
        and not snapshot.get("_diag_stub") and not snapshot.get("_stub")
        and not str(snapshot.get("ctx_area_fk100") or "").strip()
        and not str(snapshot.get("ctx_area_nk100") or "").strip()
    )
    if historical_recovery and not promotion_balance_complete:
        logger.warning(
            "[KR_RECONCILE][HOLDINGS_PROMOTION_DEFERRED] reason=INCOMPLETE_OR_UNVERIFIED_BALANCE "
            "action=EXACT_CCLD_ONLY"
        )
    promoted = (
        _promote_open_buy_orders_from_holdings(
            env=env, strategy=strategy, ctx_run_id=reconcile_run_id,
            tick_ts=tick_ts, holdings_rows=holdings_rows,
            orders_repo=orders_repo, fills_repo=fills_repo,
            positions_repo=positions_repo,
        ) if historical_recovery and promotion_balance_complete
        else {"orders": 0, "fills": 0, "codes": []}
    )
    logger.info(
        "[KR_RECONCILE][PROMOTION_AFTER_BROKER] elapsed_ms=%.1f",
        1000.0 * (time.monotonic() - _kr_promotion_started),
    )
    orders_count += int(promoted.get("orders") or 0)
    fills_count += int(promoted.get("fills") or 0)
    refresh_codes = sorted(
        {
            str(code).zfill(6)
            for code in (list(reconcile_result.get("filled_codes") or []) + list(promoted.get("codes") or []))
            if str(code).strip()
        }
    )
    if refresh_codes:
        try:
            kis.invalidate_balance_cache(reason="reconcile_fill", codes=refresh_codes)
            refreshed_snapshot = kis.get_balance_cached(force=True)
            refreshed_holdings = refreshed_snapshot.get("output1") or []
            logger.info("[POSITIONS][REFRESH_AFTER_FILL] source=kis_balance holdings=%s", len(refreshed_holdings))
            logger.info("[PNL][SNAPSHOT] source=refreshed_holdings after_fills=1")
            holdings_rows = refreshed_holdings
        except Exception as exc:
            logger.warning("[POSITIONS][REFRESH_AFTER_FILL][FAIL] err=%s", exc)
    if int(promoted.get("fills") or 0) > 0:
        logger.info(
            "[RECONCILE][DONE] env=%s orders=%s fills=%s source=holdings_fallback",
            env,
            orders_count,
            fills_count,
        )
    # P1: restore exact source BUY lifecycle before any historical holdings
    # import or exit-policy evaluation. Only fresh KIS holdings + unique BUY
    # order + broker-satisfied PB1 claim + verified SHA authorize recovery.
    if historical_recovery and not reset_mode and fresh_balance_proven:
        try:
            from trader.kr.frozen_contract_recovery_260 import restore_verified_imported_buy_contracts
            recovered_contracts = restore_verified_imported_buy_contracts(
                engine=engine, env=env, strategy=strategy,
                trade_date=tick_ts.astimezone(ZoneInfo("Asia/Seoul")).date(),
                holdings_rows=holdings_rows,
                fresh_balance_proven=fresh_balance_proven,
                account_id=account_key,
            )
            if recovered_contracts:
                logger.warning(
                    "[KR_RECONCILE][FROZEN_BUY_CONTRACT][RECOVERED] count=%s",
                    recovered_contracts,
                )
        except Exception as exc:
            logger.exception(
                "[KR_RECONCILE][FROZEN_BUY_CONTRACT][FAIL_CLOSED] type=%s",
                type(exc).__name__,
            )
    # All broker order observations, fills and claims are checked above.
    # Skip historical import/meta repair ONLY on exact active-cycle parity;
    # unknown/partial/stale proofs retain the old fail-closed recovery.
    repair_fastpath = False
    repair_fastpath_reason = (
        "STALE_OR_UNPROVEN_BALANCE" if historical_recovery
        else "CURRENT_ONLY_NO_HISTORICAL_PARITY_SCAN"
    )
    # Current-only already skips all historical position/meta repair.
    # Repeating the full historical parity scan (and its unresolved-activity
    # DB query) here cannot authorize or change that repair. Keep the later
    # current broker activity, frozen-contract and claim checks intact.
    if (historical_recovery
            and os.getenv("KR_EXACT_PARITY_HISTORICAL_REPAIR_FASTPATH", "1") == "1"
            and not reset_mode and fresh_balance_proven):
        try:
            from trader.kr.reconcile_parity_fastpath import historical_repair_unnecessary
            _current_active = positions_repo.list_active_positions_for_exit(env, strategy)
            _unresolved_for_fastpath = _has_unresolved_broker_activity(
                engine=engine, orders_repo=orders_repo, env=env,
                trade_date=tick_ts.date(),
            )
            repair_fastpath, repair_fastpath_reason = historical_repair_unnecessary(
                holdings=holdings_rows, positions=_current_active,
                reconcile_ok=bool(reconcile_result.get("ok", False)),
                holdings_error=holdings_error,
                order_or_fill_changes=fills_count,
                unresolved=_unresolved_for_fastpath,
                expected_strategy=strategy,
            )
        except Exception as _parity_exc:
            repair_fastpath = False
            repair_fastpath_reason = "PARITY_READ_FAILED"
            logger.warning("[KR_RECONCILE][HISTORICAL_PARITY][FAIL_CLOSED] type=%s", type(_parity_exc).__name__)
    logger.info("[KR_RECONCILE][HISTORICAL_PARITY] fastpath=%s reason=%s fresh_balance=%s",
                int(repair_fastpath), repair_fastpath_reason, int(fresh_balance_proven))
    _kr_history_started = time.monotonic()
    restored = 0
    if not historical_recovery:
        logger.info("[KR_RECONCILE][HISTORICAL_REPAIR][SKIP] reason=CURRENT_ORDERS_ONLY")
        # Legacy imported historical positions may disagree with current broker
        # quantity forever. They are disclosed at AM/CLOSE, not a per-tick
        # account-wide veto. A fresh authenticated KIS balance is still
        # mandatory for new orders and every exact-order fence remains live.
        reconcile_result["current_only_fresh_broker_proven"] = bool(
            fresh_balance_proven and not holdings_error
        )
        if not reconcile_result["current_only_fresh_broker_proven"]:
            reconcile_result["ok"] = False
            reconcile_result["reason"] = "CURRENT_ONLY_FRESH_BROKER_UNVERIFIED"
            reconcile_result["degraded"] = "CURRENT_ONLY_FRESH_BROKER_UNVERIFIED"
    elif repair_fastpath:
        logger.info("[KR_RECONCILE][HISTORICAL_REPAIR][SKIP] reason=EXACT_BROKER_ACTIVE_CYCLE_PARITY")
    elif reset_mode:
        allow_holdings = env_flag("RESET_ALLOW_KIS_HOLDINGS", default=False)
        if holdings_rows and not allow_holdings:
            logger.warning(
                "[RECONCILE][POSITIONS][RESTORE_BLOCKED] env=%s account=%s reset_mode=1 holdings=%s reason=reset_mode_kis_holdings_present",
                env,
                masked_account,
                len(holdings_rows),
            )
        else:
            logger.info(
                "[RECONCILE][POSITIONS][RESTORE_SKIP] env=%s account=%s reset_mode=1 holdings=%s",
                env,
                masked_account,
                len(holdings_rows),
            )
    else:
        restored = positions_repo.restore_missing_from_holdings(
            env=env,
            strategy=strategy,
            sid=1,
            mode=1,
            holdings=holdings_rows,
            fills_repo=fills_repo,
            orders_repo=orders_repo,
            account_id=account_key,
        )

        # KIS holdings가 있고 DB positions가 0이면 upsert 복구
        if holdings_rows and env in {"practice", "live"}:
            db_positions_count = 0
            try:
                import sqlalchemy as _sa
                with engine.connect() as _conn:
                    result = _conn.execute(
                        _sa.text(
                            "SELECT COUNT(*) FROM positions WHERE env = :env AND status = 'OPEN' AND qty > 0"
                        ),
                        {"env": env},
                    )
                    db_positions_count = int(result.scalar() or 0)
            except Exception:
                pass
            kis_holdings_count = len([h for h in holdings_rows if int(float(h.get("hldg_qty") or h.get("qty") or 0)) > 0])
            if kis_holdings_count > 0 and db_positions_count == 0:
                logger.warning(
                    "[RECONCILE][POSITIONS_EMPTY_BUT_KIS_HAS_HOLDINGS] env=%s kis_holdings=%s db_positions=%s action=upsert_from_kis",
                    env,
                    kis_holdings_count,
                    db_positions_count,
                )
                account_key = get_account_key(env=env, kis=kis)
                positions_repo.upsert_positions_from_kis_holdings(
                    env=env,
                    account_key=account_key,
                    holdings=holdings_rows,
                )
    if restored:
        logger.warning("[RECONCILE][POSITIONS][RESTORE] env=%s restored=%s", env, restored)

    # [2026-05-21] entry meta 복원 (KIS holdings 복구 포지션 대상)
    meta_restored = 0
    try:
        if not historical_recovery:
            logger.info("[KR_RECONCILE][META_RESTORE][SKIP] reason=CURRENT_ORDERS_ONLY")
        elif repair_fastpath:
            logger.info("[KR_RECONCILE][META_RESTORE][SKIP] reason=FROZEN_CONTRACT_ALREADY_VERIFIED")
        else:
            ledger_repo = LedgerEventsRepo(engine)
            meta_restored = _restore_entry_meta_for_promoted_positions(
                env=env,
                strategy=strategy,
                engine=engine,
                orders_repo=orders_repo,
                positions_repo=positions_repo,
                ledger_repo=ledger_repo,
            )
        if meta_restored:
            logger.info("[RECONCILE][META_RESTORE][DONE] env=%s count=%s", env, meta_restored)
    except Exception as _meta_exc:
        logger.warning("[RECONCILE][META_RESTORE][SKIP] err=%s", _meta_exc)

    logger.info("[KR_RECONCILE][HISTORICAL_REPAIR] elapsed_ms=%.1f skipped=%s current_only=%s",
                1000 * (time.monotonic() - _kr_history_started),
                int(repair_fastpath or not historical_recovery), int(not historical_recovery))
    guard_result = None
    guard_reason = None
    allow_purge = None
    broker_activity_evidence = {}
    unresolved_broker_activity = _has_unresolved_broker_activity(
        engine=engine,
        orders_repo=orders_repo,
        env=env,
        trade_date=tick_ts.date(),
        **({"diagnostic": broker_activity_evidence} if historical_recovery else {}),
    )
    if historical_recovery:
        reconcile_result["broker_activity_evidence"] = broker_activity_evidence
    runtime_dir = Path(runtime_dir) if runtime_dir else runtime_root()
    allow_purge, guard_reason, guard_result = evaluate_stale_db_guard(
        runtime_dir=runtime_dir,
        tick_ts=tick_ts,
        kis_holdings_empty=len(holdings_rows) == 0,
        orders_count=orders_count,
        fills_count=fills_count,
        had_kis_error=holdings_error is not None,
    )
    if holdings_error:
        allow_purge = False
        guard_reason = guard_reason or "holdings_error"
        logger.warning(
            "[RECONCILE][STALE_DB_GUARD] allow_purge=0 reason=holdings_error err=%s",
            holdings_error,
        )
    if not holdings_rows and unresolved_broker_activity:
        allow_purge = False
        guard_reason = "unresolved_broker_activity"
        logger.error(
            "[RECONCILE][STALE_DB_GUARD] allow_purge=0 reason=unresolved_broker_activity "
            "holdings=0 action=PRESERVE_DB_AND_BLOCK_DUPLICATE"
        )
    if allow_purge:
        logger.warning(
            "[RECONCILE][STALE_DB_GUARD] allow_purge=1 empty_streak=%s",
            guard_result.get("empty_streak") if isinstance(guard_result, dict) else None,
        )
    else:
        logger.info(
            "[RECONCILE][STALE_DB_GUARD] allow_purge=0 reason=%s empty_streak=%s",
            guard_reason,
            guard_result.get("empty_streak") if isinstance(guard_result, dict) else None,
        )

    reconcile_repo = ReconcileLogRepo(engine)
    reconcile_repo.append_log(
        env=env,
        strategy=strategy,
        tick_ts=now_kst(),
        action="reconcile_kis",
        details_json={
            "orders": orders_count,
            "fills": fills_count,
            "promoted_orders": int(promoted.get("orders") or 0),
            "promoted_fills": int(promoted.get("fills") or 0),
            "filled_codes": refresh_codes,
            "holdings": len(holdings_rows),
            "restored_positions": restored,
            "historical_repair_fastpath": repair_fastpath,
            "historical_recovery_executed": bool(historical_recovery),
            "historical_repair_reason": repair_fastpath_reason,
            "account_key": account_key,
            "masked_account": masked_account,
            "reset_mode": reset_mode,
            "holdings_error": holdings_error,
            "current_only_fresh_broker_proven": bool(
                fresh_balance_proven and not holdings_error
            ),
            "historical_unresolved_claims": int(
                (reconcile_result.get("execution_claim_health") or {}).get(
                    "unresolved_source_date_prior"
                ) or 0
            ),
            "unresolved_broker_activity": unresolved_broker_activity,
            "guard_reason": guard_reason,
            "allow_purge": allow_purge,
            "run_id": run_id,
        },
    )
    reconcile_result.update(
        {
            "holdings": len(holdings_rows),
            "promoted_orders": int(promoted.get("orders") or 0),
            "promoted_fills": int(promoted.get("fills") or 0),
            "filled_codes": refresh_codes,
            "restored_positions": restored,
            "historical_repair_fastpath": repair_fastpath,
            "historical_recovery_executed": bool(historical_recovery),
            "historical_repair_reason": repair_fastpath_reason,
            "account_key": account_key,
            "masked_account": masked_account,
            "reset_mode": reset_mode,
            "holdings_error": holdings_error,
            "current_only_fresh_broker_proven": bool(
                fresh_balance_proven and not holdings_error
            ),
            "historical_unresolved_claims": int(
                (reconcile_result.get("execution_claim_health") or {}).get(
                    "unresolved_source_date_prior"
                ) or 0
            ),
            "unresolved_broker_activity": unresolved_broker_activity,
            "guard_reason": guard_reason,
            "allow_purge": allow_purge,
        }
    )
    # Transient caller-only broker truth.  When daily-ccld observes a fill,
    # holdings_rows has already been force-refreshed above; expose that final
    # authoritative view so post-tick policy/health checks do not fall back to
    # the stale balance snapshot captured near the beginning of the tick.
    reconcile_result["_final_holdings_rows"] = list(holdings_rows)
    # Read back frozen BUY contracts after the *entire* reconciliation pass.
    # Never make a second unproven policy write; emit health evidence instead.
    frozen_contract_violations = 0
    try:
        from trader.kr.frozen_contract_recovery_260 import verify_recovered_contract_invariants
        frozen_contract_violations = verify_recovered_contract_invariants(
            engine=engine, env=env, strategy=strategy,
        )
    except Exception as exc:
        frozen_contract_violations = 1
        logger.exception("[KR_CONTRACT_RECOVERY][POST_RECONCILE_VERIFY_FAILED] err=%s", exc)
    reconcile_result["frozen_contract_invariant_violations"] = frozen_contract_violations
    # Production must never read a global KR claim total after account-specific
    # reconciliation; old practice accounts may retain independent ACTIVE epochs.
    try:
        if trading_epoch_enforced():
            from trader.kr.recovery_scope_20261104 import resolve_kr_recovery_scope
            recovery_scope = resolve_kr_recovery_scope(
                engine=engine, env=env, kis=kis,
            )
            # Historical maintenance only. Current-only trading ticks must
            # never scan closed lifecycles or issue extra broker calls.
            if (historical_recovery and env == "practice"
                    and strategy == "pb1_pullback_close"
                    and fresh_balance_proven and not holdings_error
                    and not unresolved_broker_activity
                    and reconcile_result.get("ok") is True):
                try:
                    from trader.kr.closed_cycle_claim_recovery import retire_closed_pb1_rejected_claims
                    retired = retire_closed_pb1_rejected_claims(
                        engine=engine, scope=recovery_scope,
                        holdings_rows=holdings_rows, now=now_kst(),
                    )
                    reconcile_result["closed_cycle_claims_superseded"] = retired
                except Exception as retirement_error:
                    logger.exception(
                        "[KR_RECONCILE][CLOSED_CYCLE_CLAIM_RECOVERY_FAIL] "
                        "type=%s action=RETAIN_ORIGINAL_CLAIM",
                        type(retirement_error).__name__,
                    )
                    reconcile_result["closed_cycle_claim_recovery_error"] = type(retirement_error).__name__
            execution_claim_health = _execution_claim_health(
                orders_repo, market="KR", env=env,
                account_id=hashlib.sha256(
                    recovery_scope.account_key.encode("utf-8")
                ).hexdigest(),
                trading_epoch_id=recovery_scope.trading_epoch_id,
                trade_date=tick_ts.date(),
            )
        else:
            # Diagnostic/legacy fixtures only. Canonical WSL KR always enforces.
            execution_claim_health = _execution_claim_health(
                orders_repo, market="KR", trade_date=tick_ts.date(),
            )
    except Exception as exc:
        logger.error(
            "[KR_RECONCILE][EXECUTION_CLAIM][SCOPE_UNAVAILABLE] "
            "err_type=%s action=FAIL_CLOSED", type(exc).__name__,
        )
        execution_claim_health = {
            "available": False, "error": "execution_claim_scope_unavailable",
        }
    observation_failure_count = int(reconcile_result.get("execution_claim_observation_failures") or 0)
    integrity_reason = _execution_claim_integrity_reason(
        execution_claim_health,
        observation_failures=observation_failure_count,
    )
    if frozen_contract_violations:
        integrity_reason = integrity_reason or "frozen_buy_contract_invariant_broken"
    if reconcile_result.get("unresolved_broker_activity"):
        integrity_reason = integrity_reason or "unresolved_broker_activity"
    # Stale-DB purge guard and broker order/fill safety are distinct.
    # KIS holdings are NORMAL and only forbid deleting DB positions;
    # unresolved claims, daily-ccld failure and unproven parity still block.
    from trader.kr.reconcile_guard_classification import broker_reconcile_guard_blocks
    if broker_reconcile_guard_blocks(reconcile_result):
        integrity_reason = integrity_reason or str(reconcile_result.get("guard_reason") or "broker_guard_unproven")
    if reconcile_result.get("ok") is not True:
        # A failed daily-ccld pass is degraded even when balance parity appears
        # healthy. Accepted broker orders are not economic settlement evidence.
        integrity_reason = integrity_reason or str(
            reconcile_result.get("degraded") or reconcile_result.get("reason")
            or "reconcile_today_unverified"
        )
    if integrity_reason:
        reconcile_result["ok"] = False
        reconcile_result["degraded"] = (
            reconcile_result.get("degraded") or integrity_reason
        )
    execution_claim_health["integrity_status"] = (
        "DEGRADED" if integrity_reason or not reconcile_result.get("ok", True) else "OK"
    )
    if integrity_reason:
        execution_claim_health["integrity_reason"] = integrity_reason
    if observation_failure_count:
        execution_claim_health["observation_persistence_failures"] = observation_failure_count
    reconcile_result["execution_claim_health"] = execution_claim_health
    logger.info("[KR_RECONCILE][TOTAL] elapsed_ms=%.1f mode=%s run_id=%s",
                1000 * (time.monotonic() - _kr_reconcile_started),
                "CURRENT_ONLY" if not historical_recovery else
                "PROVEN_PARITY_FASTPATH" if repair_fastpath else "FULL_RECOVERY", reconcile_run_id)
    return reconcile_result
