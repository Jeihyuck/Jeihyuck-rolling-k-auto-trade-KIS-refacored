"""KR PB1 practice US-standard TP activation through existing SELL owner.

The result is a policy candidate, never an order permit. Durable stage claim,
semantic SELL dedupe, execution claim, live KIS submit and exact original KIS
fill reconciliation all remain mandatory in pb1_engine / reconcile_kis.
"""
from __future__ import annotations

import re

import hashlib
import math
from typing import Any, Mapping

from trader.account_state import get_account_key
from trader.db.repos import active_trading_epoch_id
from trader.kr.us_profit_stage_journal import load_frozen_stage_states
from trader.kr.us_standard_profit_parity import calculate_next_tp_stage, verified_contract


def _meta(value: Any) -> dict:
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, str):
        import json
        try:
            decoded = json.loads(value)
            return decoded if isinstance(decoded, dict) else {}
        except (TypeError, ValueError):
            return {}
    return {}


def active_tp_durable_intent_permitted(
    *, dry_run: bool, intended_live: bool, force_block_live: bool,
) -> bool:
    """No diagnostic/disabled PB1 TP SELL may reserve real DB inventory.

    Decision evaluation is allowed in dry-run; writing a CREATED/ACK-less
    order is not: it would block the next live cross-owner SELL reconciliation.
    """
    return not (dry_run or not intended_live or force_block_live)


def frozen_kr_profit_contract(position: Mapping[str, Any]) -> dict | None:
    """Never adopt an unrelated historical contract by symbol-only lookup."""
    for source in ("position_meta", "entry_meta_json"):
        contract = _meta(position.get(source)).get("kr_us_profit_contract")
        if contract is not None:
            return _meta(contract)
    return None


_PROVEN_PRE_HTTP_ERROR_CODES = frozenset({
    "EXECUTION_CLAIM_UNAVAILABLE",
    "EXECUTION_ACTION_ALREADY_CLAIMED",
    "KR_US_TP_STAGE_NOT_DURABLE",
    "KR_US_TP_PRETRADE_DENIED",
})


def _unresolved_sell_row(row: Mapping[str, Any], *, allow_close_no_send: bool = False) -> bool:
    """A positive, broker-free pre-HTTP failure does not reserve KIS shares.

    ERROR alone is NOT proof of no submission. Missing response, ambiguous
    HTTP exception, broker number or submit timestamp remains unresolved.
    """
    status = str(row.get("status") or "").strip().upper()
    if status in {"FILLED", "RECONCILED", "CANCELLED", "REJECTED"}:
        return False
    response = _meta(row.get("response_json"))
    if allow_close_no_send and status == "ERROR" and row.get("stage") == "CLOSE_POLICY":
        request = _meta(row.get("request_json"))
        key = str(row.get("client_order_key") or "")
        cycle = str(row.get("position_cycle_id") or "")
        code = str(row.get("code") or "")
        reason = str(request.get("reason") or "")
        parts = key.split(":", 5)
        if (
            len(parts) == 6
            and parts[:2] == ["kr-close", "practice"]
            and re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", parts[2])
            and parts[3:] == [code, cycle, reason]
            and re.fullmatch(r"[0-9]{6}", code)
            and cycle and reason
            and request.get("position_lifecycle_id") == cycle
            and request.get("position_cycle_id") == cycle
            and request.get("code") == code
            and type(request.get("qty")) is int
            and request["qty"] == row.get("qty") and request["qty"] > 0
            and request.get("client_order_key") == key
            and request.get("strategy_owner") == "PB1"
            and request.get("semantic_action") == f"SELL:CLOSE_POLICY:{reason}"
            and request.get("source") == response.get("source") == "tagged_close_policy"
            and set(response) == {"msg_cd", "rt_cd", "source", "order_http_attempted"}
            and response.get("msg_cd") == "KR_CLOSE_PROVEN_NOT_SENT"
            and response.get("rt_cd") == "1"
            and response.get("order_http_attempted") is False
            and not any(row.get(k) for k in ("kis_odno","broker_order_id","submitted_at","acked_at"))
        ):
            return False
    if (
        allow_close_no_send and status == "ERROR"
        and response.get("rt_cd") == "KR_PB1_SELL_PRETRADE_DENIED"
        and response.get("broker_submit") is False
        and response.get("order_http_attempted") is False
        and row.get("position_cycle_id")
        and row.get("strategy") == "pb1_pullback_close"
        and _meta(row.get("request_json")).get("strategy_owner") == "PB1"
        and not any(row.get(k) for k in (
            "kis_odno", "broker_order_id", "submitted_at", "acked_at"
        ))
    ):
        return False
    # A native KIS explicit business reject may have submitted_at set by
    # mark_submitted() and a local client key copied into broker_order_id.
    # Neither is a real KIS ODNO. Permit exclusion from unresolved SELLs only
    # when the original response explicitly denies acceptance and the exact
    # ERROR row has no native broker number or ACK.
    if status == "ERROR" and not row.get("kis_odno") and not row.get("acked_at"):
        from trader.kr.us_profit_stage_journal import _explicit_kis_preack_reject
        client_key = str(row.get("client_order_key") or "")
        synthetic_broker_id = row.get("broker_order_id") in (None, "", client_key)
        request = _meta(row.get("request_json"))
        if (
            client_key and synthetic_broker_id
            and str(request.get("kr_us_tp_stage") or "")
            and _explicit_kis_preack_reject(
                response, code=str(row.get("code") or ""),
                qty=row.get("qty"),
                allow_rate_limit=(allow_close_no_send and
                                  request.get("kr_us_tp_stage") in {"TP1", "TP2", "TP3"}),
            )
        ):
            return False
    if (
        status == "ERROR"
        and response.get("broker_submit") is False
        and str(response.get("rt_cd") or "") in _PROVEN_PRE_HTTP_ERROR_CODES
        and not any(row.get(k) for k in (
            "kis_odno", "broker_order_id", "submitted_at", "acked_at"
        ))
    ):
        return False
    return True


def has_unresolved_kr_sell_orders(*, engine: Any, env: str, code: str,
                                  trading_epoch_id: str,
                                  position_cycle_id: str | None = None,
                                  diagnostic: dict | None = None) -> bool:
    """Cross-owner SELL/ACK fence; inspect the same scoped DB result once.

    Contradictory local fills invalidate broker-free proof; execution attempts
    also invalidate historical/pre-claim no-send proof.
    Diagnostics identify actual blocking rows, not unrelated historical data.
    """
    import sqlalchemy as sa
    from trader.db.schema import schema_for_engine
    from trader.kr.historical_pretrade_sell_repair import durable_no_send_proof_matches

    schema = schema_for_engine(engine)
    orders, fills = schema.orders, schema.fills
    claims, attempts = schema.execution_claims, schema.execution_attempts
    duplicate = orders.alias("unresolved_sell_duplicate")
    duplicate_exists = sa.exists(sa.select(duplicate.c.order_id).where(
        duplicate.c.env == orders.c.env,
        duplicate.c.trading_epoch_id == orders.c.trading_epoch_id,
        duplicate.c.client_order_key == orders.c.client_order_key,
        duplicate.c.order_id != orders.c.order_id)).correlate(orders)
    fill_exists = sa.exists(sa.select(fills.c.order_id).where(
        fills.c.order_id == orders.c.order_id)).correlate(orders)
    attempt_exists = sa.exists(sa.select(attempts.c.attempt_id).select_from(
        attempts.join(claims, claims.c.action_key == attempts.c.action_key)).where(
        attempts.c.client_order_key == orders.c.client_order_key,
        claims.c.env == env, claims.c.market == "KR")).correlate(orders)

    with engine.connect() as conn:
        rows = conn.execute(sa.select(
            orders.c.status, orders.c.response_json, orders.c.request_json,
            orders.c.stage, orders.c.position_cycle_id,
            orders.c.code, orders.c.qty, orders.c.client_order_key,
            orders.c.kis_odno, orders.c.broker_order_id,
            orders.c.submitted_at, orders.c.acked_at,
            *(getattr(orders.c, name, sa.literal(None).label(name)) for name in (
                "order_id", "env", "strategy", "side", "created_at", "portfolio_epoch_id", "trading_epoch_id"
            )),
            fill_exists.label("local_fill_exists"),
            attempt_exists.label("local_execution_attempt_exists"),
            duplicate_exists.label("local_key_conflict"),
        ).where(
            sa.and_(
                orders.c.env == env,
                orders.c.trading_epoch_id == trading_epoch_id,
                orders.c.code == str(code).zfill(6),
                sa.func.upper(orders.c.side).like("SELL%"),
                sa.or_(
                    orders.c.status.is_(None),
                    sa.func.upper(orders.c.status).not_in(
                        ["FILLED", "RECONCILED", "CANCELLED", "REJECTED"]
                    ),
                ),
            )
        )).mappings().all()
    pending = []
    for row in rows:
        proof = not _unresolved_sell_row(row, allow_close_no_send=env == "practice")
        historical_proof = env == "practice" and not proof and durable_no_send_proof_matches(row)
        proof = proof or historical_proof
        # A certified *pre-claim* denial cannot have even an attempt.
        # Existing explicit KIS rejects may legitimately have an attempt;
        # preserve their original native denial policy unless a fill exists.
        preclaim_proof = (_meta(row.get("response_json")).get("rt_cd")
                          in {"KR_PB1_SELL_PRETRADE_DENIED", "KR_US_TP_PRETRADE_DENIED"})
        local_contradiction = bool(row["local_key_conflict"] or row["local_fill_exists"] or
                                   (row["local_execution_attempt_exists"] and (historical_proof or preclaim_proof)))
        if proof and not local_contradiction:
            continue
        if diagnostic is None:
            return True
        created = row.get("created_at")
        pending.append({
            "order_id": str(row.get("order_id") or ""),
            "client_order_key": str(row.get("client_order_key") or ""),
            "strategy": row.get("strategy"), "status": row.get("status"),
            "created_at": str(created or ""),
            "position_cycle_id": str(row.get("position_cycle_id") or ""),
            "same_position": (str(row.get("position_cycle_id") or "") == str(position_cycle_id)
                              if position_cycle_id and row.get("position_cycle_id") else None),
            "broker_number_present": bool(row.get("kis_odno") or row.get("broker_order_id")),
            "submitted": bool(row.get("submitted_at")),
            "acknowledged": bool(row.get("acked_at")),
            "local_fill_exists": bool(row["local_fill_exists"]),
            "local_execution_attempt_exists": bool(row["local_execution_attempt_exists"]),
            "local_key_conflict": bool(row["local_key_conflict"]),
            "reason": ("CONTRADICTORY_LOCAL_EXECUTION_EVIDENCE" if local_contradiction
                       else "NO_VERIFIED_NO_SEND_OR_TERMINAL_PROOF"),
        })
    if diagnostic is not None:
        pending.sort(key=lambda row: (not bool(row["created_at"]), row["created_at"], row["order_id"]))
        diagnostic.update(blocking_order_count=len(pending),
                          first_blocking_created_at=pending[0]["created_at"] if pending else None,
                          blocking_orders=pending[:10],
                          evidence_status="LOCAL_DB_ONLY_NATIVE_BOOK_NOT_REQUERIED")
    return bool(pending)


def persist_practice_sell_pretrade_denial(*, repo: Any, order_id: str,
                                          client_order_key: str, code: str,
                                          position_cycle_id: str) -> dict:
    """Called only after a newly allocated row's final pretrade DENY and before claim/HTTP.

    If the DB rejects the proof, retain the unresolved row and emit an exact
    repair identity in the persisted runtime log/exit summary. No retry/send.
    """
    import logging

    status = "PERSISTED"
    try:
        if not repo.mark_practice_sell_pretrade_not_sent(
            order_id=order_id, client_order_key=client_order_key, code=code,
            position_cycle_id=position_cycle_id,
        ):
            status = "NOT_PERSISTED"
    except Exception as exc:
        status = "WRITE_FAILED:" + type(exc).__name__
    result = {
        "status": status,
        "order_id": str(order_id or ""), "client_order_key": str(client_order_key or ""),
        "code": str(code), "position_cycle_id": str(position_cycle_id or ""),
        "reason": "FINAL_PRETRADE_DENIED_BEFORE_EXECUTION_CLAIM",
        "submit_attempted": False,
        "next_action": ("NORMAL_REEVALUATION" if status == "PERSISTED"
                        else "KEEP_SELL_FENCE_VERIFY_EXACT_ORDER_AND_NATIVE_EVIDENCE"),
    }
    logging.getLogger(__name__).log(logging.INFO if status == "PERSISTED" else logging.WARNING,
                                    "[KR_SELL][PRETRADE_NO_SEND_RESULT] %s", result)
    return result


def evaluate_active_kr_tp(
    *, position: Mapping[str, Any], engine: Any, kis: Any, env: str, code: str,
    balance_snapshot: Any,
    allow_amendment: bool = False,
) -> dict | None:
    """Return None only for a position with no ACTIVE frozen parity policy.

    Return BLOCK for any bad lifecycle, missing KIS proof or DB failure.
    A broker error never turns into an empty/clean stage list.
    """
    contract = frozen_kr_profit_contract(position)
    if (
        contract is None and allow_amendment
        and str(code).zfill(6) == "028050" and env == "practice"
    ):
        # One explicitly scoped existing v1 holding: broker-proof amendment
        # may attach a NEW versioned overlay. A failure preserves v1 exactly
        # and does NOT claim that a new TP strategy is active.
        try:
            from trader.kr.us_profit_existing_amendment import (
                maybe_amend_samsung_ea_position,
            )
            amended = maybe_amend_samsung_ea_position(
                engine=engine, kis=kis, env=env,
                position_cycle_id=str(position.get("position_cycle_id") or ""),
            )
            if amended:
                contract = amended
        except Exception as exc:
            import logging
            logging.getLogger(__name__).warning(
                "[KR_PROFIT_PARITY][SAMSUNG_AMENDMENT_NOT_VERIFIED] code=%s reason=%s",
                code, type(exc).__name__,
            )
    if contract is None or contract.get("activation_mode") != "ACTIVE_PRACTICE":
        return None

    def block(reason: str) -> dict:
        return {"action": "BLOCK", "reason": reason, "contract": contract}

    if not verified_contract(contract):
        return block("KR_TP_INVALID_FROZEN_CONTRACT")
    if contract.get("position_action") == "EXPLICIT_POSITION_AMENDMENT":
        try:
            from trader.kr.us_profit_existing_amendment import (
                verified_amendment_readback,
            )
            if not verified_amendment_readback(engine=engine, contract=contract):
                return block("KR_TP_EXISTING_POSITION_AMENDMENT_NOT_DURABLE")
        except Exception:
            return block("KR_TP_EXISTING_POSITION_AMENDMENT_DB_UNAVAILABLE")
    if env != "practice" or str(getattr(kis, "env", "")).lower() != "practice":
        return block("KR_TP_NOT_PRACTICE")
    owner = str(position.get("owner_strategy") or position.get("strategy") or "").lower()
    if owner not in {"pb1", "kr_standard", "pb1_pullback_close"}:
        return block("KR_TP_OWNER_NOT_PB1")
    if (
        str(position.get("status") or "OPEN").upper() != "OPEN"
        or position.get("lifecycle_blocked")
        or str(position.get("exit_policy_family") or "") != "SWING_STAGED_EXIT"
        or str(position.get("trade_horizon") or "").upper() not in {"SWING", "SWING_CARRY"}
        or str(position.get("policy_source") or "") == "kr_policy_missing_profit_capture_adoption"
        or str(code).zfill(6) != contract.get("code")
        or str(code).zfill(6) == "122630"
    ):
        return block("KR_TP_POLICY_OWNER_OR_CYCLE_CONFLICT")
    cycle = str(position.get("position_cycle_id") or "")
    if not cycle or cycle != contract.get("position_cycle_id"):
        return block("KR_TP_POSITION_CYCLE_UNVERIFIED")
    if position.get("holding_source") != "kis_balance":
        return block("KR_TP_KIS_HOLDING_SOURCE_UNVERIFIED")
    try:
        qty = position.get("kis_qty")
        orderable = position.get("orderable_qty")
        if isinstance(qty, bool) or isinstance(orderable, bool):
            return block("KR_TP_QUANTITY_INVALID")
        if not (
            (isinstance(qty, int) or isinstance(qty, str) and qty.isascii() and qty.isdecimal())
            and (isinstance(orderable, int) or isinstance(orderable, str) and orderable.isascii() and orderable.isdecimal())
        ):
            return block("KR_TP_QUANTITY_INVALID")
        qty, orderable = int(qty), int(orderable)
        if qty <= 0 or orderable <= 0 or orderable > qty or qty != int(position.get("qty") or -1):
            return block("KR_TP_KIS_DB_QTY_MISMATCH")
        if orderable != qty:
            # Partial sell reservation / unsettled broker order may consume
            # available inventory without being recorded in our DB yet.
            # Do not manufacture a smaller TP target from that inventory.
            return block("KR_TP_BROKER_RESERVED_INVENTORY_RECONCILE_REQUIRED")
        # The immutable BUY contract is not sufficient: compare the current
        # broker balance avg, qty and orderable shares to DB every exit tick.
        from trader.execution_state import BrokerBalanceSnapshot, BalanceFreshness
        from trader.kis_wrapper import kr_tick_remaining_sec
        from datetime import datetime, timezone
        from logging import getLogger
        log = getLogger(__name__)

        def is_fresh_verified_balance(snap: Any) -> bool:
            if (
                snap is None
                or getattr(snap, "freshness", None) != BalanceFreshness.FRESH
                or not callable(getattr(snap, "position", None))
            ):
                return False
            fetched_at = getattr(snap, "fetched_at", None)
            if not isinstance(fetched_at, datetime) or fetched_at.tzinfo is None:
                return False
            seconds = (datetime.now(timezone.utc)
                       - fetched_at.astimezone(timezone.utc)).total_seconds()
            return 0 <= seconds <= 180

        if not is_fresh_verified_balance(balance_snapshot):
            # The 2026-11-16 first TP evaluation had a stale inherited
            # snapshot. ONE bounded native refresh is permitted for an ACTIVE
            # protected SELL. No stale cache, fake DIAG payload or missing
            # orderable quantity may be promoted to fresh broker authority.
            remaining = kr_tick_remaining_sec()
            if math.isfinite(remaining) and remaining < 15.0:
                log.warning(
                    "[KR_PROFIT_PARITY][BALANCE_REFRESH_SKIP] code=%s "
                    "reason=INSUFFICIENT_TICK_BUDGET remaining_sec=%.2f",
                    code, remaining,
                )
                return block("KR_TP_BALANCE_REFRESH_NO_BUDGET")
            try:
                raw, source = kis.get_balance_cached(force=True, return_source=True)
                if (
                    source != "api" or not isinstance(raw, dict)
                    or raw.get("rt_cd") not in (None, "0")
                    or raw.get("_diag_stub")
                    or not isinstance(raw.get("output1"), list)
                    or not raw.get("output2")
                ):
                    return block("KR_TP_BALANCE_REFRESH_NATIVE_UNVERIFIED")
                balance_snapshot = BrokerBalanceSnapshot.from_kis(
                    raw, source="api", fetched_at=datetime.now(timezone.utc),
                )
                log.info(
                    "[KR_PROFIT_PARITY][BALANCE_REFRESH_OK] code=%s "
                    "snapshot_id=%s source=KIS_FORCE_API",
                    code, balance_snapshot.snapshot_id,
                )
            except Exception as exc:
                log.warning(
                    "[KR_PROFIT_PARITY][BALANCE_REFRESH_FAIL] code=%s type=%s "
                    "action=BLOCK_AND_RETRY_NEXT_TICK",
                    code, type(exc).__name__,
                )
                return block("KR_TP_BALANCE_REFRESH_FAILED")
        if not is_fresh_verified_balance(balance_snapshot):
            return block("KR_TP_KIS_BALANCE_NOT_FRESH")
        broker = balance_snapshot.position(code)
        broker_avg = float(broker.avg_price or 0)
        db_avg = float(position.get("avg_buy_price") or 0)
        if (
            broker.qty != qty or broker.orderable_qty != orderable
            or broker_avg <= 0 or not math.isfinite(broker_avg)
            or not math.isfinite(db_avg) or db_avg <= 0
            or abs(broker_avg - db_avg) / broker_avg > 0.005
        ):
            return block("KR_TP_KIS_AVG_OR_QTY_MISMATCH")
        account = get_account_key(env=env, kis=kis)
        if hashlib.sha256(str(account).encode("utf-8")).hexdigest() != contract["account_sha256"]:
            return block("KR_TP_ACCOUNT_MISMATCH")
        epoch = active_trading_epoch_id(engine, env=env, account_id=account, required=True)
        if str(epoch or "") != contract.get("trading_epoch_id"):
            return block("KR_TP_TRADING_EPOCH_MISMATCH")
        # Fresh native KIS quote. No OHLCV, PREP close or cached synthetic price.
        snapshot = kis.get_price_snapshot(code, market="J")
        if not isinstance(snapshot, dict):
            return block("KR_TP_FRESH_QUOTE_UNAVAILABLE")
        raw = snapshot.get("raw") if isinstance(snapshot.get("raw"), dict) else {}
        px = snapshot.get("bid") or snapshot.get("bidp") or snapshot.get("bidp1")
        px = px or snapshot.get("stck_prpr") or snapshot.get("prpr") or snapshot.get("last")
        px = px or raw.get("bidp1") or raw.get("stck_prpr")
        price = float(px or 0)
        basis = broker_avg
        if not math.isfinite(price) or price <= 0 or not math.isfinite(basis) or basis <= 0:
            return block("KR_TP_PRICE_OR_BASIS_UNVERIFIED")
        states = load_frozen_stage_states(
            engine=engine, contract=contract, account_id=str(account),
            trading_epoch_id=str(epoch), position_cycle_id=cycle, code=str(code).zfill(6),
        )
        unresolved_diagnostic = {}
        unresolved_sell = has_unresolved_kr_sell_orders(
            engine=engine, env=env, code=code,
            trading_epoch_id=str(epoch), position_cycle_id=cycle,
            diagnostic=unresolved_diagnostic,
        )
        if unresolved_sell:
            import logging
            logging.getLogger(__name__).warning(
                "[KR_PROFIT_PARITY][BLOCKING_SELL_EVIDENCE] code=%s cycle=%s details=%s",
                code, cycle, unresolved_diagnostic,
            )
        retry_pending = any(
            state.get("status") == "RETRY_READY"
            for state in states.values() if isinstance(state, Mapping)
        )

        # Exact pre-ACK rate-limit releases deliberately reset the stage to
        # NOT_TRIGGERED. Keep the retry quote guard tied to the latest durable
        # release, not to old attempts or to the next unaffected stage.
        rate_limit_recheck = any(
            state.get("status") == "NOT_TRIGGERED"
            and state.get("broker_rejection_proven") is True
            and bool(state.get("rejected_client_order_key"))
            and any(
                isinstance(attempt, Mapping)
                and attempt.get("client_order_key") == state["rejected_client_order_key"]
                and attempt.get("msg_cd") == "EGW00201"
                for attempt in (state.get("explicit_rejected_attempts") or [])
            )
            for state in states.values() if isinstance(state, Mapping)
        )

        def fresh_retry_bid():
            # A cancelled attempt can only become a fresh order proposal
            # from native executable bid evidence. A last-price-only cache
            # hit is not an executable bid, and a daily chart may take time.
            import time
            from trader.kr.executable_quote import (
                verified_price, complete_book, valid_book_supplement,
            )
            def checked(row):
                now = time.time()
                if (verified_price(row, str(code).zfill(6), now=now)
                        and complete_book(row)
                        and valid_book_supplement(row, str(code).zfill(6), now=now)):
                    return float(row["bid"])
                return None
            refreshed = checked(snapshot)
            if refreshed is not None:
                return refreshed
            fetch = getattr(kis, "get_kr_entry_executable_quote", None)
            return checked(fetch(str(code).zfill(6), max_age_sec=5.0)) if callable(fetch) else None

        if retry_pending or rate_limit_recheck:
            if unresolved_sell:
                return {**block("KR_TP_RETRY_UNRESOLVED_SELL_OR_ACK"),
                        "unresolved_sell_diagnostic": unresolved_diagnostic}
            price = fresh_retry_bid()
            if price is None:
                return block("KR_TP_RETRY_EXECUTABLE_BID_UNVERIFIED")
        d = calculate_next_tp_stage(
            contract=contract, stage_states=states,
            holding_qty=qty, orderable_qty=orderable,
            verified_entry_price=basis, executable_price=price,
            unresolved_sell=unresolved_sell,
        )
        if d.action == "RUNNER" and contract.get("runner_version") == "US_V3":
            from datetime import datetime
            from zoneinfo import ZoneInfo
            from trader.kr.us_v3_runner_active import (
                load_kr_kis_native_completed_daily, evaluate_kr_v3_runner,
            )
            today = datetime.now(ZoneInfo("Asia/Seoul")).date()
            native_daily, native_source = load_kr_kis_native_completed_daily(
                kis=kis, code=code, today=today,
            )
            if retry_pending or rate_limit_recheck:
                price = fresh_retry_bid()
                if price is None:
                    return block("KR_V3_RETRY_EXECUTABLE_BID_UNVERIFIED")
            runner = evaluate_kr_v3_runner(
                contract=contract, stage_states=states,
                position=position, verified_entry_price=basis,
                executable_price=price, holding_qty=qty,
                orderable_qty=orderable, completed_daily=native_daily,
                completed_daily_source=native_source,
                today=today, unresolved_sell=unresolved_sell,
            )
            return {
                **runner,
                "contract": contract,
                "account_id": str(account), "epoch_id": str(epoch),
                "position_cycle_id": cycle, "code": str(code).zfill(6),
                "fresh_bid_or_last": price, "verified_entry_price": basis,
                "balance_snapshot_id": balance_snapshot.snapshot_id,
            }
        return {
            "action": d.action, "reason": d.reason, "stage": d.stage,
            **({"unresolved_sell_diagnostic": unresolved_diagnostic} if unresolved_sell else {}),
            "qty": d.target_qty, "contract": contract,
            "account_id": str(account), "epoch_id": str(epoch),
            "position_cycle_id": cycle, "code": str(code).zfill(6),
            "fresh_bid_or_last": price, "verified_entry_price": basis,
            "balance_snapshot_id": balance_snapshot.snapshot_id,
        }
    except Exception as exc:
        return block("KR_TP_EVIDENCE_UNAVAILABLE:" + type(exc).__name__)

