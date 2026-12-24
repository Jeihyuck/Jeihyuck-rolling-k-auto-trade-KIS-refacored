"""Final PR125 review guards for durable broker-truth application.

Two remaining crash-window defects are closed here without changing any trading
policy:

* OrdersRepo reconciliation must preserve broker-truth application watermarks
  already stored in ``response_json``.
* BUY reconciliation must retry fills that are already linked to an order but
  are not yet reflected in the exact position lifecycle.  The BUY application
  watermark is persisted in ``entry_meta_json`` by ``PositionsRepo.apply_fill``
  in the same transaction as quantity/cost accounting.
"""
from __future__ import annotations

import functools
import logging
from datetime import timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
from zoneinfo import ZoneInfo
from typing import Any

import sqlalchemy as sa

from trader.db.repos import FillsRepo, OrdersRepo, PositionsRepo
from trader.db.schema import schema_for_engine
from trader.time_utils import now_kst
import trader.kr.broker_truth_hardening as base
import trader.kr.broker_truth_review_fixes as review

logger = logging.getLogger(__name__)
_INSTALLED = False
_BUY_APPLIED_KEY = "broker_truth_buy_applied_orders"


def _deep_merge_one_level(existing: Any, incoming: Any) -> dict[str, Any]:
    merged = base._json_dict(existing)
    for key, value in base._json_dict(incoming).items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            nested = dict(merged.get(key) or {})
            nested.update(value)
            merged[key] = nested
        else:
            merged[key] = value
    return merged


def _install_order_response_merge_guard() -> None:
    if getattr(OrdersRepo, "_pr125_response_merge_guard_installed", False):
        return
    original = OrdersRepo.upsert_reconciled_order

    @functools.wraps(original)
    def _merged_upsert(self, *args, **kwargs):
        from contextlib import nullcontext
        shared_conn = kwargs.get("_conn")
        env = str(kwargs.get("env") or "")
        kis_odno = str(kwargs.get("kis_odno") or "").strip()
        client_order_key = str(kwargs.get("client_order_key") or "").strip()
        existing_response: dict[str, Any] = {}
        try:
            schema = self._schema
            # Prefer the immutable client intent; never merge an older day's
            # response_json merely because KIS recycled its numeric ODNO.
            existing = None
            if client_order_key:
                with (nullcontext(shared_conn) if shared_conn is not None else self.engine.connect()) as conn:
                    existing = conn.execute(
                        sa.select(schema.orders)
                        .where(sa.and_(
                            schema.orders.c.env == env,
                            schema.orders.c.client_order_key == client_order_key,
                        )).limit(1)
                    ).mappings().first()
            if existing is None and kis_odno:
                if shared_conn is not None:
                    raise RuntimeError("KR_RECONCILE_SHARED_ORDER_SOURCE_NOT_FOUND")
                submitted = kwargs.get("submitted_at") or kwargs.get("acked_at")
                if submitted is not None:
                    from datetime import datetime
                    from zoneinfo import ZoneInfo
                    day = (
                        submitted.astimezone(ZoneInfo("Asia/Seoul")).date()
                        if isinstance(submitted, datetime) and submitted.tzinfo
                        else submitted.date()
                    )
                    existing = OrdersRepo(self.engine).get_order_by_kis_odno_scoped(
                        env, kis_odno, trade_date=day,
                        code=str(kwargs.get("code") or ""),
                        side=str(kwargs.get("side") or ""),
                    )
                    if existing is not None:
                        # A same-day ODNO from another account generation is
                        # not authority to copy its fill/P&L watermarks.
                        from trader.db import repos as repo_module
                        from trader.db.trading_epoch import active_trading_epoch_id
                        current_epoch = active_trading_epoch_id(
                            self.engine, env=env,
                            account_id=repo_module.get_account_key(env=env),
                            required=False,
                        )
                        if str(existing.get("trading_epoch_id") or "") != str(current_epoch or ""):
                            existing = None
            if existing is not None:
                existing_response = base._json_dict(existing.get("response_json"))
        except Exception as exc:
            if shared_conn is not None:
                raise
            logger.warning(
                "[KR_BROKER_TRUTH][ORDER_RESPONSE_MERGE][READ_FAIL] kis_odno=%s err_type=%s err=%s",
                kis_odno,
                type(exc).__name__,
                exc,
            )
        kwargs["response_json"] = _deep_merge_one_level(
            existing_response,
            kwargs.get("response_json") or {},
        )
        return original(self, *args, **kwargs)

    OrdersRepo.upsert_reconciled_order = _merged_upsert
    OrdersRepo._pr125_response_merge_guard_installed = True


def _baseline_qty(order: dict[str, Any]) -> int | None:
    """Require an explicit, finite integral pre-order balance observation.

    None, bool, NaN and fractional values must never be silently coerced to
    the zero baseline needed to resurrect a missing BUY lifecycle.
    """
    from decimal import Decimal, InvalidOperation
    import json

    def _stored_json_dict(value: Any) -> dict[str, Any]:
        # public.orders.request_json is TEXT containing serialized JSON in
        # production. _json_dict intentionally rejects strings; do not lose
        # an explicit zero pre-order balance merely due to storage encoding.
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except (ValueError, TypeError):
                return {}
        return dict(value) if isinstance(value, dict) else {}

    request = _stored_json_dict(order.get("request_json"))
    meta = _stored_json_dict(request.get("entry_meta"))
    order_meta = _stored_json_dict(order.get("entry_meta_json"))
    for source in (request, meta, order_meta):
        if "pre_order_holding_qty" in source:
            value = source["pre_order_holding_qty"]
            if value is None or isinstance(value, bool) or str(value).strip() == "":
                return None
            try:
                quantity = Decimal(str(value))
                if not quantity.is_finite() or quantity < 0 or quantity != quantity.to_integral_value():
                    return None
                return int(quantity)
            except (InvalidOperation, TypeError, ValueError, OverflowError):
                return None
    return None


def _all_buy_fills_by_odno(*, engine, env: str) -> dict[str, list[dict[str, Any]]]:
    rows = [dict(row) for row in (FillsRepo(engine).list_today_fills(env) or [])]
    result: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        if str(row.get("side") or "").upper() != "BUY":
            continue
        odno = str(row.get("kis_odno") or "").strip()
        if not odno:
            continue
        result.setdefault(odno, []).append(row)
    return result


_NATIVE_CUM = "KIS_ORDER_CUMULATIVE_EXECUTION"


def _stored_obj(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (ValueError, TypeError):
            return {}
    return dict(value) if isinstance(value, dict) else {}


def _native_cumulative_row(row: dict[str, Any]) -> bool:
    return (
        _stored_obj(row.get("fill_meta_json")).get("evidence_kind") == _NATIVE_CUM
        or str(row.get("broker_fill_id") or row.get("trade_id") or "").startswith("KR_KIS_CUM:")
    )


def _exact_decimal(value: Any) -> Decimal | None:
    if isinstance(value, bool):
        return None
    try:
        result = Decimal(str(value))
        return result if result.is_finite() and result >= 0 else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def _exact_kr_buy_cumulative(conn, schema, order, attributed) -> tuple[int, Decimal, Decimal, Decimal] | None:
    """Read one signed native cumulative snapshot; displayed price is not money proof.

    The native writer uses one stable account/day/order/code/side identifier.
    Refuse mixed or multiple records, mismatched lifecycle, and inconsistent
    order watermark. A correction is not a new execution.
    """
    from trader.account_state import get_account_key

    if len(attributed) != 1:
        return None
    row = attributed[0]
    meta = _stored_obj(row.get("fill_meta_json"))
    if meta.get("evidence_kind") != _NATIVE_CUM or meta.get("fill_source") != "daily_ccld_order_cumulative":
        return None
    scope = ("order_id", "env", "code", "market", "side", "trading_epoch_id",
             "portfolio_epoch_id", "position_cycle_id", "kis_odno")
    if any(not str(order.get(k) or "") or str(row.get(k) or "") != str(order.get(k)) for k in scope):
        return None
    account = get_account_key(env="practice")
    if "unknown" in account.split(":"):
        return None
    portfolio = conn.execute(sa.select(schema.portfolio_epochs.c.portfolio_epoch_id)
        .select_from(schema.portfolio_epochs.join(schema.trading_epochs,
            schema.portfolio_epochs.c.trading_epoch_id == schema.trading_epochs.c.trading_epoch_id))
        .where(sa.and_(
        schema.trading_epochs.c.env == "practice",
        schema.trading_epochs.c.account_id == account,
        schema.trading_epochs.c.status == "ACTIVE",
        schema.portfolio_epochs.c.portfolio_epoch_id == order.get("portfolio_epoch_id"),
        schema.portfolio_epochs.c.trading_epoch_id == order.get("trading_epoch_id"),
        schema.portfolio_epochs.c.account_id == account,
        schema.portfolio_epochs.c.env == "practice",
        schema.portfolio_epochs.c.strategy == "pb1_pullback_close",
        schema.portfolio_epochs.c.status == "ACTIVE",
    ))).scalar_one_or_none()
    if portfolio is None:
        return None
    submitted = order.get("submitted_at") or order.get("created_at")
    if not hasattr(submitted, "astimezone"):
        return None
    if submitted.tzinfo is None:
        submitted = submitted.replace(tzinfo=timezone.utc)
    day = submitted.astimezone(ZoneInfo("Asia/Seoul")).strftime("%Y%m%d")
    odno = str(order["kis_odno"])
    code = str(order["code"])
    if len(code) != 6 or not code.isascii() or not code.isdigit() or not odno.isascii() or not odno.isdigit():
        return None
    expected = f"KR_KIS_CUM:{hashlib.sha256(account.encode()).hexdigest()}:{day}:{odno}:{code}:BUY"
    if row.get("broker_fill_id") != expected or row.get("trade_id") != expected:
        return None
    native = _stored_obj(_stored_obj(row.get("raw_json")).get("kis_response"))
    if (str(native.get("ord_dt") or "") != day or str(native.get("odno") or "") != odno
            or str(native.get("pdno") or "") != code or str(native.get("sll_buy_dvsn_cd") or "") != "02"):
        return None
    qty = _exact_decimal(native.get("tot_ccld_qty"))
    amount = _exact_decimal(native.get("tot_ccld_amt"))
    fee = _exact_decimal(row.get("fee"))
    tax = _exact_decimal(row.get("tax"))
    ack = _stored_obj(order.get("response_json"))
    if (qty is None or qty <= 0 or qty != qty.to_integral_value()
            or qty != _exact_decimal(row.get("qty")) or qty > base._qty(order.get("qty"))
            or amount is None or amount <= 0 or amount != amount.to_integral_value()
            or fee is None or tax is None
            or _exact_decimal(ack.get("confirmed_fill_qty")) != qty
            or _exact_decimal(ack.get("confirmed_fill_notional")) != amount):
        return None
    if ack.get("broker_cumulative_evidence_type") != _NATIVE_CUM:
        from trader.kr.native_cumulative_amount import legacy_buy_marker_bound, native_buy_display_proven
        if not (legacy_buy_marker_bound(order, expected, qty, amount)
                and native_buy_display_proven(native, row, qty, amount)):
            return None
    return int(qty), amount, fee, tax


def _link_buy_fills_retry_safe(*, engine, env: str, strategy: str) -> dict[str, int]:
    """Reconcile BUY fills with a durable retry path for already-owned fills."""
    schema = schema_for_engine(engine)
    grouped = _all_buy_fills_by_odno(engine=engine, env=env)
    if not grouped:
        return {"linked_fills": 0, "positions_promoted": 0}

    linked = 0
    promoted = 0
    for kis_odno, observed_rows in grouped.items():
        with engine.begin() as conn:
            order_row = conn.execute(
                sa.select(schema.orders)
                .where(
                    sa.and_(
                        schema.orders.c.env == env,
                        schema.orders.c.strategy == strategy,
                        sa.or_(
                            schema.orders.c.kis_odno == kis_odno,
                            schema.orders.c.broker_order_id == kis_odno,
                        ),
                    )
                )
                .order_by(schema.orders.c.created_at.desc())
                .limit(1)
            ).mappings().first()
            if not order_row:
                continue
            order = dict(order_row)
            if str(order.get("side") or "").upper() != "BUY":
                continue
            order_id = order.get("order_id")
            cycle = order.get("position_cycle_id")
            epoch = order.get("portfolio_epoch_id")
            code = base._normalize_code(order.get("code"))
            if not order_id or not cycle or not epoch or not code:
                logger.error(
                    "[KR_BROKER_TRUTH][BUY_RETRY][BLOCK] kis_odno=%s reason=ORDER_PROVENANCE_MISSING",
                    kis_odno,
                )
                continue

            from trader.account_state import env_flag
            native_guard = (
                env == "practice" and strategy == "pb1_pullback_close"
                and env_flag("KR_NATIVE_BUY_EXACT_CUMULATIVE_AMOUNT", default=True)
            )
            native_hint = native_guard and (
                _stored_obj(order.get("response_json")).get("broker_cumulative_evidence_type") == _NATIVE_CUM
                or any(_native_cumulative_row(fill) for fill in observed_rows)
            )
            if native_hint and any(str(fill.get("order_id") or "") != str(order_id) for fill in observed_rows):
                # A cumulative proof is never attributed here by numeric ODNO
                # alone. The native writer owns exact linkage and recovery.
                logger.error("[KR_BROKER_TRUTH][BUY_RETRY][BLOCK] code=%s order_id=%s reason=NATIVE_CUMULATIVE_ECONOMICS_UNVERIFIED", code, order_id)
                continue

            # Claim only still-unowned executions. Already-owned rows are kept in
            # scope so a prior crash after attribution can be repaired here.
            for fill in observed_rows:
                if fill.get("order_id"):
                    continue
                result = conn.execute(
                    sa.update(schema.fills)
                    .where(
                        sa.and_(
                            schema.fills.c.fill_id == fill.get("fill_id"),
                            schema.fills.c.order_id.is_(None),
                        )
                    )
                    .values(
                        order_id=order_id,
                        position_cycle_id=cycle,
                        portfolio_epoch_id=epoch,
                    )
                )
                if int(result.rowcount or 0) == 1:
                    linked += 1

            attributed = [
                dict(row)
                for row in conn.execute(
                    sa.select(schema.fills)
                    .where(schema.fills.c.order_id == order_id)
                    .order_by(schema.fills.c.filled_at.asc())
                ).mappings().all()
            ]
            cumulative_qty = sum(base._qty(row.get("qty")) for row in attributed)
            cumulative_notional = sum(
                base._qty(row.get("qty")) * base._px(row.get("price")) for row in attributed
            )
            cumulative_fee = sum(base._px(row.get("fee")) for row in attributed)
            cumulative_tax = sum(base._px(row.get("tax")) for row in attributed)
            exact_native = native_guard and (
                native_hint or any(_native_cumulative_row(row) for row in attributed)
            )
            if exact_native:
                proof = _exact_kr_buy_cumulative(conn, schema, order, attributed)
                if proof is None:
                    logger.error(
                        "[KR_BROKER_TRUTH][BUY_RETRY][BLOCK] code=%s order_id=%s "
                        "reason=NATIVE_CUMULATIVE_ECONOMICS_UNVERIFIED",
                        code, order_id,
                    )
                    continue
                cumulative_qty, cumulative_notional, cumulative_fee, cumulative_tax = proof
            order_qty = base._qty(order.get("qty"))
            # A prior cumulative snapshot may already have been written as a
            # separate fill. Summing 22+48 for a 48-share order is NOT 70
            # independently executed shares; never replay such economics.
            if order_qty <= 0 or cumulative_qty > order_qty:
                logger.error(
                    "[KR_BROKER_TRUTH][BUY_RETRY][BLOCK] code=%s order_id=%s "
                    "reason=BROKER_FILL_CUMULATIVE_OVERCOUNT observed=%s ordered=%s "
                    "action=KEEP_RAW_EVIDENCE_NO_POSITION_WRITE",
                    code, order_id, cumulative_qty, order_qty,
                )
                continue
            canonical_status = (
                "FILLED" if order_qty > 0 and cumulative_qty >= order_qty else "PARTIAL_FILLED"
            )
            # Do not rewrite a terminal/unchanged status every normal tick.
            # This changes no economics and retains the original audit time.
            if exact_native and str(order.get("status") or "").upper() != canonical_status:
                logger.error("[KR_BROKER_TRUTH][BUY_RETRY][BLOCK] code=%s order_id=%s reason=NATIVE_CUMULATIVE_STATUS_CONFLICT", code, order_id)
                continue
            if str(order.get("status") or "").upper() != canonical_status:
                conn.execute(
                    sa.update(schema.orders)
                    .where(schema.orders.c.order_id == order_id)
                    .values(status=canonical_status, updated_at=sa.func.now())
                )

        if cumulative_qty <= 0 or cumulative_notional <= 0:
            continue

        with engine.connect() as conn:
            exact_rows = [
                dict(row)
                for row in conn.execute(
                    sa.select(schema.positions).where(
                        sa.and_(
                            schema.positions.c.env == env,
                            schema.positions.c.strategy == strategy,
                            schema.positions.c.code == code,
                            schema.positions.c.position_cycle_id == cycle,
                            schema.positions.c.portfolio_epoch_id == epoch,
                            schema.positions.c.status == "OPEN",
                        )
                    )
                ).mappings().all()
            ]
        if len(exact_rows) > 1:
            logger.error(
                "[KR_BROKER_TRUTH][BUY_RETRY][BLOCK] code=%s order_id=%s reason=MULTIPLE_EXACT_OPEN_LIFECYCLES rows=%s",
                code,
                order_id,
                len(exact_rows),
            )
            continue

        position = exact_rows[0] if exact_rows else None
        if position is None:
            # An earlier completed BUY/SELL lifecycle is never reconstructed
            # by inserting the same position_cycle_id a second time. That
            # produced uq_positions_cycle_id for 086450 on 2026-10-21.
            with engine.connect() as conn:
                historical = conn.execute(
                    sa.select(schema.positions.c.status).where(sa.and_(
                        schema.positions.c.env == env,
                        schema.positions.c.strategy == strategy,
                        schema.positions.c.position_cycle_id == cycle,
                        schema.positions.c.portfolio_epoch_id == epoch,
                    )).limit(1)
                ).scalar_one_or_none()
            if historical is not None:
                logger.error(
                    "[KR_BROKER_TRUTH][BUY_RETRY][BLOCK] code=%s cycle=%s "
                    "status=%s reason=EXISTING_NONOPEN_CYCLE "
                    "action=KEEP_BROKER_PROOF_DO_NOT_RECREATE",
                    code, cycle, historical,
                )
                continue
        entry_json = base._json_dict((position or {}).get("entry_meta_json"))
        legacy_pos_meta = base._json_dict((position or {}).get("position_meta"))
        applied_map = base._json_dict(entry_json.get(_BUY_APPLIED_KEY))
        if not applied_map:
            # Compatibility with the earlier PR125 marker location.
            applied_map = base._json_dict(legacy_pos_meta.get(review._APPLIED_META_KEY))
        applied = base._json_dict(applied_map.get(str(order_id)))
        applied_qty = base._qty(applied.get("qty"))
        applied_notional = base._px(applied.get("notional"))
        applied_fee = base._px(applied.get("fee"))
        applied_tax = base._px(applied.get("tax"))

        if position and not applied:
            baseline = _baseline_qty(order)
            current_qty = int(position.get("qty") or 0)
            if baseline is None or current_qty != baseline:
                logger.error(
                    "[KR_BROKER_TRUTH][BUY_RETRY][REVIEW_REQUIRED] code=%s order_id=%s current_qty=%s baseline_qty=%s cumulative_fill_qty=%s reason=MISSING_APPLICATION_WATERMARK",
                    code,
                    order_id,
                    current_qty,
                    baseline,
                    cumulative_qty,
                )
                continue

        if exact_native:
            if position and str(position.get("trading_epoch_id") or "") != str(order.get("trading_epoch_id") or ""):
                logger.error("[KR_BROKER_TRUTH][BUY_RETRY][BLOCK] code=%s order_id=%s reason=NATIVE_POSITION_EPOCH_MISMATCH", code, order_id)
                continue
            marker_qty = _exact_decimal(applied.get("qty", 0))
            if marker_qty is None or marker_qty != applied_qty:
                logger.error("[KR_BROKER_TRUTH][BUY_RETRY][BLOCK] code=%s order_id=%s reason=NATIVE_APPLICATION_WATERMARK_INVALID", code, order_id)
                continue
            # Do not convert exact original KRW through a REAL display price
            # or through a floating-point application watermark.
            stored_amounts = [_exact_decimal(applied.get(key, 0)) for key in ("notional", "fee", "tax")]
            if any(value is None for value in stored_amounts):
                logger.error("[KR_BROKER_TRUTH][BUY_RETRY][BLOCK] code=%s order_id=%s reason=NATIVE_APPLICATION_WATERMARK_INVALID", code, order_id)
                continue
            applied_notional, applied_fee, applied_tax = stored_amounts
            if _stored_obj(order.get("response_json")).get("broker_cumulative_evidence_type") is None:
                # The legacy NULL exception is replay-only. Never use it
                # to repair a missing watermark or apply a new economic delta.
                if (not position or not applied or not all(k in applied for k in ("qty", "notional", "fee", "tax"))
                        or applied_qty != cumulative_qty or applied_notional != cumulative_notional
                        or applied_fee != cumulative_fee or applied_tax != cumulative_tax):
                    logger.error("[KR_BROKER_TRUTH][BUY_RETRY][REVIEW_REQUIRED] code=%s order_id=%s "
                                 "reason=NATIVE_CUMULATIVE_CORRECTION_REQUIRED source=LEGACY_NATIVE_MARKER_NULL", code, order_id)
                    continue
                continue
            if applied and cumulative_qty == applied_qty and (
                cumulative_notional != applied_notional or cumulative_fee != applied_fee or cumulative_tax != applied_tax
            ):
                logger.error(
                    "[KR_BROKER_TRUTH][BUY_RETRY][REVIEW_REQUIRED] code=%s order_id=%s "
                    "reason=NATIVE_CUMULATIVE_CORRECTION_REQUIRED source=KIS_CUMULATIVE_V1 "
                    "delta_qty=0 delta_amount=%s delta_fee=%s delta_tax=%s",
                    code, order_id, cumulative_notional-applied_notional,
                    cumulative_fee-applied_fee, cumulative_tax-applied_tax,
                )
                continue

        delta_qty = cumulative_qty - applied_qty
        delta_notional = cumulative_notional - applied_notional
        delta_fee = cumulative_fee - applied_fee
        delta_tax = cumulative_tax - applied_tax
        threshold = Decimal(0) if exact_native else -1e-9
        if delta_qty < 0 or delta_notional < threshold or delta_fee < threshold or delta_tax < threshold:
            logger.error(
                "[KR_BROKER_TRUTH][BUY_RETRY][BLOCK] code=%s order_id=%s reason=CUMULATIVE_REGRESSION cumulative=%s applied=%s",
                code,
                order_id,
                cumulative_qty,
                applied_qty,
            )
            continue
        if delta_qty == 0:
            continue
        if delta_notional <= 0:
            logger.error(
                "[KR_BROKER_TRUTH][BUY_RETRY][BLOCK] code=%s order_id=%s reason=NOTIONAL_MISSING delta_qty=%s",
                code,
                order_id,
                delta_qty,
            )
            continue

        entry_meta, entry_plan = base._entry_contract(order)
        new_applied_map = dict(applied_map)
        new_applied_map[str(order_id)] = {
            "qty": cumulative_qty,
            "notional": int(cumulative_notional) if exact_native else cumulative_notional,
            "fee": float(cumulative_fee) if exact_native else cumulative_fee,
            "tax": float(cumulative_tax) if exact_native else cumulative_tax,
        }
        # apply_fill merges entry_meta_json in the same transaction as the
        # quantity/cost update (or position insert). The watermark therefore
        # cannot be committed separately from position accounting.
        entry_meta = dict(entry_meta)
        entry_meta[_BUY_APPLIED_KEY] = new_applied_map
        filled_at = (
            attributed[-1].get("filled_at")
            or order.get("acked_at")
            or order.get("submitted_at")
            or now_kst()
        )
        PositionsRepo(engine).apply_fill(
            env=env,
            strategy=strategy,
            sid=int(order.get("sid") or 1),
            mode=int(order.get("mode") or 1),
            code=code,
            market=order.get("market"),
            side="BUY",
            qty=delta_qty,
            price=float(delta_notional / delta_qty),
            fee=float(max(delta_fee, 0)),
            tax=float(max(delta_tax, 0)),
            filled_at=filled_at,
            entry_meta=entry_meta,
            entry_exit_plan=entry_plan,
            portfolio_epoch_id=str(epoch),
            position_cycle_id=str(cycle),
            order_id=str(order_id),
        )

        # Verify the atomic marker made it to the exact lifecycle. If it did not,
        # fail loud; a later tick will retry already-owned fills rather than lose
        # the execution silently.
        with engine.connect() as conn:
            verified = conn.execute(
                sa.select(schema.positions.c.entry_meta_json).where(
                    sa.and_(
                        schema.positions.c.env == env,
                        schema.positions.c.strategy == strategy,
                        schema.positions.c.code == code,
                        schema.positions.c.position_cycle_id == cycle,
                        schema.positions.c.portfolio_epoch_id == epoch,
                        schema.positions.c.status == "OPEN",
                    )
                ).limit(1)
            ).scalar()
        verified_map = base._json_dict(base._json_dict(verified).get(_BUY_APPLIED_KEY))
        verified_applied = base._json_dict(verified_map.get(str(order_id)))
        if base._qty(verified_applied.get("qty")) != cumulative_qty:
            logger.error(
                "[KR_BROKER_TRUTH][BUY_RETRY][VERIFY_FAIL] code=%s order_id=%s expected_qty=%s marker=%s",
                code,
                order_id,
                cumulative_qty,
                verified_applied,
            )
            continue
        promoted += 1
        logger.warning(
            "[KR_BROKER_TRUTH][BUY_RETRY][OK] code=%s order_id=%s cumulative_qty=%s delta_qty=%s status=%s",
            code,
            order_id,
            cumulative_qty,
            delta_qty,
            canonical_status,
        )

    return {"linked_fills": linked, "positions_promoted": promoted}


def install_final_review_guards() -> None:
    global _INSTALLED
    if _INSTALLED:
        return
    _install_order_response_merge_guard()
    # broker_truth_sell_fixes delegates BUY work through this module attribute at
    # runtime, so replacing it here upgrades the active linker without touching
    # strategy decisions or the SELL atomic path.
    review._link_unowned_daily_fills_fixed = _link_buy_fills_retry_safe
    # The last installed health guard must use only this account's active epoch.
    from trader.kr.epoch_scoped_health_20261026 import health_after_reconcile
    base._health_after_reconcile = health_after_reconcile
    _INSTALLED = True
    logger.info("[KR_BROKER_TRUTH][FINAL_REVIEW_GUARDS][INSTALLED]")
