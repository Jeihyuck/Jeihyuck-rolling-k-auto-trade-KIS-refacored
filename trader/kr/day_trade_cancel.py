"""Exact native cancellation for frozen KR PB1 DAY V2 SELLs.

No order POST/cancel is issued here. The existing canonical writer alone may
record terminal cancellation after all executed economics have been applied.
"""
from __future__ import annotations

from datetime import date, datetime
from zoneinfo import ZoneInfo
from decimal import Decimal, InvalidOperation
from typing import Mapping

from trader.kr.day_trade_v2 import frozen_plan


def is_day_v2_sell(order: Mapping, request: Mapping) -> bool:
    if (order.get("env") != "practice" or order.get("strategy") != "pb1_pullback_close"
            or order.get("side") != "SELL" or str(order.get("code") or "").zfill(6) == "122630"
            # OrdersRepo persists KR_STANDARD request ownership as PB1.
            # Both spellings denote this exact PB1 sleeve; neither permits
            # KR_INFINITE or an unknown owner through the other scope gates.
            or request.get("strategy_owner") not in {"PB1", "KR_STANDARD"}
            or not all(order.get(k) for k in ("order_id", "client_order_key",
                         "position_cycle_id", "portfolio_epoch_id", "trading_epoch_id"))):
        return False
    try:
        return frozen_plan({"entry_exit_plan_json": request.get("entry_exit_plan")}) is not None
    except ValueError:
        return False


def exact_cancel_proof(row: Mapping, *, order: Mapping, trade_date: date) -> dict | None:
    """Share only the existing KIS raw-row quantity validator, not US strategy."""
    from trader.kr.us_profit_stage_journal import verified_native_tp_cancellation
    try:
        return verified_native_tp_cancellation(
            row, code=str(order["code"]), broker_odno=str(order.get("kis_odno") or order.get("broker_order_id") or ""),
            trade_date=trade_date, requested_qty=int(order["qty"]),
            filled_qty=int(row["tot_ccld_qty"]),
        )
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def persisted_cancel_proof(order: Mapping, response: Mapping) -> dict | None:
    """Read back immutable raw evidence and bind it to the original order day."""
    try:
        raw = response["day_v2_cancellation_row"]
        if not isinstance(raw, Mapping):
            return None
        at = order.get("submitted_at") or order.get("acked_at") or order.get("created_at")
        if not isinstance(at, datetime):
            at = datetime.fromisoformat(str(at))
        day = at.astimezone(ZoneInfo("Asia/Seoul")).date() if at.tzinfo else at.date()
        proof = exact_cancel_proof(raw, order=order, trade_date=day)
        if (proof is None or proof != response.get("day_v2_terminal_cancellation_proof")
                or int(response.get("confirmed_fill_qty") or 0) != proof["filled_qty"]):
            return None
        return proof
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def applied_economics_match(order: Mapping, response: Mapping, fills: list,
                            row: Mapping, proof: Mapping) -> bool:
    """Check exact original-order economics; no inferred position delta."""
    try:
        expected_qty = int(proof["filled_qty"])
        native_amount = Decimal(str(row["tot_ccld_amt"]))
        stored_amount = Decimal(str(response.get("confirmed_fill_notional") or 0))
        if (not native_amount.is_finite() or not stored_amount.is_finite()
                or int(response.get("confirmed_fill_qty") or 0) != expected_qty
                or stored_amount != native_amount):
            return False
        seen = set()
        qty, amount = 0, Decimal(0)
        for fill in fills:
            meta = fill.get("fill_meta_json")
            if not isinstance(meta, Mapping):
                return False
            ident = str(fill.get("broker_fill_id") or fill.get("trade_id") or "")
            q, px = int(fill["qty"]), Decimal(str(fill["price"]))
            if (meta.get("fill_source") not in {"daily_ccld", "daily_ccld_order_cumulative"}
                    or not ident or ident in seen or q <= 0 or not px.is_finite() or px <= 0
                    or any(str(fill.get(k) or "") != str(order.get(k) or "")
                           for k in ("order_id", "env", "code", "side", "kis_odno",
                                     "position_cycle_id", "portfolio_epoch_id", "trading_epoch_id"))):
                return False
            seen.add(ident)
            qty += q
            amount += px * q
        # DB prices are stored as floats. Allow at most one won of rounding,
        # and never accept an absent execution for a positive native quantity.
        return qty == expected_qty and abs(amount-native_amount) <= Decimal("1")
    except (KeyError, TypeError, ValueError, InvalidOperation, OverflowError):
        return False


def terminalize_applied_cancel(*, engine, orders_repo, scope, source_order,
                              source_response, request_json, broker_row,
                              proof, order_time, reconcile_run_id):
    """One transaction for exact cancellation and claim, no new fill/PnL."""
    import sqlalchemy as sa
    from trader.db.schema import schema_for_engine
    from trader.kr.recovery_scope_20261104 import order_matches_recovery_scope

    schema = schema_for_engine(engine)
    with engine.begin() as conn:
        current = conn.execute(sa.select(schema.orders).where(
            schema.orders.c.order_id == source_order["order_id"]
        ).with_for_update()).mappings().one()
        response = current.get("response_json")
        if not isinstance(response, Mapping):
            response = {}
        if (current.get("status") != source_order.get("status")
                or any(response.get(k) != source_response.get(k) for k in (
                    "confirmed_fill_qty", "confirmed_fill_notional", "applied_broker_fill_ids"))
                or not order_matches_recovery_scope(conn=conn, schema=schema,
                    order=dict(current), strategy="pb1_pullback_close", scope=scope)):
            raise RuntimeError("KR_DAY_CANCEL_STALE_SOURCE")
        fills = conn.execute(sa.select(schema.fills).where(
            schema.fills.c.order_id == current["order_id"],
            schema.fills.c.env == current["env"],
        )).mappings().all()
        if not applied_economics_match(current, response, fills, broker_row, proof):
            raise RuntimeError("KR_DAY_CANCEL_ECONOMICS_UNVERIFIED")
        qty = int(proof["filled_qty"])
        key = str(current["client_order_key"])
        orders_repo.record_execution_claim_for_order(
            key, state="CANCELLED", cumulative_filled_qty=qty,
            authoritative=True, _conn=conn,
        )
        orders_repo.upsert_reconciled_order(
            env=current["env"], run_id=reconcile_run_id, strategy=current["strategy"],
            sid=int(current["sid"]), mode=int(current["mode"]),
            code=current["code"], market=current.get("market"), side="SELL",
            ord_type=current["ord_type"], qty=int(current["qty"]),
            limit_price=current.get("limit_price"), stage=current.get("stage"),
            client_order_key=key, kis_odno=current.get("kis_odno") or current.get("broker_order_id"),
            status="CANCELLED", request_json=request_json,
            response_json={**response, **broker_row, "confirmed_fill_qty": qty,
                           "confirmed_fill_notional": float(Decimal(str(broker_row["tot_ccld_amt"]))),
                           "day_v2_terminal_cancellation_proof": proof,
                           "day_v2_cancellation_row": dict(broker_row)},
            submitted_at=current.get("submitted_at") or order_time,
            acked_at=current.get("acked_at") or order_time, _conn=conn,
        )
