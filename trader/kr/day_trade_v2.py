"""Frozen KR PB1 DAY_TRADE v2. No broker POST or stage advancement on ACK."""
from __future__ import annotations

import json
import math
from datetime import date, datetime
from typing import Any, Mapping
from zoneinfo import ZoneInfo

VERSION = "kr_pb1_day_trade_v2"
STAGES = ((1.5, 30), (3.0, 30), (5.0, 20))
REASONS = ("EXIT_DAY_TP1", "EXIT_DAY_TP2", "EXIT_DAY_TP3")
KST = ZoneInfo("Asia/Seoul")


def _mapping(value: Any) -> dict:
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, str):
        try:
            obj = json.loads(value)
            return obj if isinstance(obj, dict) else {}
        except (ValueError, TypeError):
            pass
    return {}


def policy() -> dict:
    return {
        "version": VERSION, "stages": [
            {"trigger_pct": pct, "initial_qty_pct": size} for pct, size in STAGES
        ],
        "runner_pct": 20, "hard_stop_pct": 2.0,
        "tp1_floor_pct": 0.2, "tp2_floor_pct": 1.0,
        "tp2_giveback_pct_points": 1.0,
        "new_buy_cutoff_hhmm": 1500, "liquidate_hhmm": 1505,
        "final_exit_hhmm": 1520,
    }


def freeze_plan(plan: Mapping[str, Any]) -> dict:
    """Called before original BUY contract signature, never for existing positions."""
    result = dict(plan)
    if result.get("trade_horizon") != "DAY_TRADE":
        return result
    result["day_trade_v2"] = policy()
    result["risk_plan"] = {
        **_mapping(result.get("risk_plan")),
        # Keep the original technical/sizing stop unchanged. The DAY exit
        # uses the stricter actual-fill -2% stop and existing hard risk gates.
        "execution_hard_stop_pct_from_actual_avg": 2.0,
    }
    result["profit_plan"] = {
        **_mapping(result.get("profit_plan")),
        "tp1_trigger_type": "PCT", "tp1_r": None, "tp1_profit_pct": 1.5,
        "tp1_sell_pct": 0.30, "tp2_trigger_type": "PCT", "tp2_r": None,
        "tp2_profit_pct": 3.0, "tp2_sell_pct": 0.30,
        "tp3_trigger_type": "PCT", "tp3_profit_pct": 5.0,
        "tp3_sell_pct": 0.20, "runner_enabled": True,
    }
    result["protection_plan"] = {
        **_mapping(result.get("protection_plan")),
        "trail_enabled": True, "activate_profit_pct": 1.5,
        "giveback_pct": 1.0, "floor_profit_pct": 0.2,
        "trail_after_confirmed_tp2": True,
    }
    return result


def frozen_plan(position: Mapping[str, Any]) -> dict | None:
    plan = _mapping(position.get("entry_exit_plan_json"))
    if not plan:
        plan = _mapping(_mapping(position.get("position_meta")).get("entry_exit_plan"))
    if "day_trade_v2" not in plan:
        return None
    if plan.get("trade_horizon") != "DAY_TRADE" or plan["day_trade_v2"] != policy():
        raise ValueError("KR_DAY_V2_CONTRACT_INVALID")
    return plan


def buy_cutoff_reached(now: datetime) -> bool:
    """Fail closed for naive clocks; the frozen cutoff is always KST."""
    if now.tzinfo is None or now.utcoffset() is None:
        return True
    local = now.astimezone(KST)
    return local.hour * 100 + local.minute >= policy()["new_buy_cutoff_hhmm"]


def stage_targets(initial_qty: int) -> tuple[int, int, int]:
    return tuple(initial_qty * size // 100 for _, size in STAGES)


def decide(*, qty: int, orderable: int, ret_pct: float, peak_pct: float,
           now: datetime, entry_day: date | None, stop_hit: bool,
           evidence: tuple[int, tuple[int, int, int]] | None) -> dict:
    """Economic decisions only. Existing PB1 risk/claim/submit fences remain."""
    hold = {"exit_ok": False, "qty": 0, "reason": "DAY_V2_HOLD", "full_exit": False}
    sellable = max(0, min(qty, orderable))
    def full(reason):
        return {"exit_ok": sellable > 0, "reason": reason,
                "qty": sellable, "full_exit": True, "sell_pct": None}
    if stop_hit or ret_pct <= -2.0:
        return full("EXIT_DAY_STOP_LOSS")
    hhmm = now.hour * 100 + now.minute
    if entry_day is not None and entry_day < now.date():
        return full("EXIT_DAY_FORCE_CLOSE")
    if hhmm >= 1505:
        return full("EXIT_DAY_FORCE_CLOSE")
    if evidence is None or not math.isfinite(ret_pct) or not math.isfinite(peak_pct):
        return {**hold, "reason": "DAY_V2_NATIVE_FILL_EVIDENCE_PENDING"}
    initial, executed = evidence
    targets = stage_targets(initial)
    if (initial <= 0 or len(executed) != 3
            or any(q < 0 or q > t for q, t in zip(executed, targets))
            or any(executed[i] > 0 and any(executed[j] < targets[j] for j in range(i)) for i in range(3))):
        return {**hold, "reason": "DAY_V2_STAGE_EVIDENCE_INVALID"}
    tp1 = targets[0] > 0 and executed[0] == targets[0]
    tp2 = targets[1] > 0 and executed[1] == targets[1]
    if tp2 and (ret_pct <= 1.0 or peak_pct - ret_pct >= 1.0):
        return full("EXIT_DAY_TRAIL_PROTECT")
    if tp1 and ret_pct <= 0.2:
        return full("EXIT_DAY_BREAKEVEN_PROTECT")
    for idx, (trigger, _) in enumerate(STAGES):
        remaining = targets[idx] - executed[idx]
        if remaining <= 0:
            continue
        if ret_pct >= trigger and sellable > 0:
            return {"exit_ok": True, "reason": REASONS[idx],
                    "qty": min(remaining, sellable), "sell_pct": None,
                    "full_exit": False}
        break
    return hold


def native_quantities(engine, *, position: Mapping[str, Any], env: str,
                      plan: Mapping[str, Any]) -> tuple[int, tuple[int, int, int]] | None:
    """Read only exact scoped native fill rows. Refuse unknown economic evidence."""
    import sqlalchemy as sa
    from trader.db.schema import schema_for_engine
    from trader.kr.recovery_scope_20261104 import resolve_kr_recovery_scope
    cycle = str(position.get("position_cycle_id") or "")
    epoch = str(position.get("portfolio_epoch_id") or "")
    code = str(position.get("code") or "").zfill(6)
    if not cycle or not epoch or code == "122630" or env != "practice":
        return None
    scope = resolve_kr_recovery_scope(engine=engine, env=env)
    if scope is None:
        return None
    if position.get("trading_epoch_id") and str(position["trading_epoch_id"]) != scope.trading_epoch_id:
        return None
    schema = schema_for_engine(engine)
    o, f, p = schema.orders, schema.fills, schema.portfolio_epochs
    with engine.connect() as conn:
        verified_portfolio = conn.execute(sa.select(p.c.portfolio_epoch_id).where(
            sa.cast(p.c.portfolio_epoch_id, sa.String) == epoch,
            p.c.env == env, p.c.account_id == scope.account_key,
            sa.cast(p.c.trading_epoch_id, sa.String) == scope.trading_epoch_id,
            p.c.strategy == "pb1_pullback_close", p.c.status == "ACTIVE",
        )).scalar_one_or_none()
        if verified_portfolio is None:
            return None
        orders = conn.execute(sa.select(o).where(
            o.c.env == env, o.c.strategy == "pb1_pullback_close",
            o.c.code == code, sa.cast(o.c.position_cycle_id, sa.String) == cycle,
            sa.cast(o.c.portfolio_epoch_id, sa.String) == epoch,
            sa.cast(o.c.trading_epoch_id, sa.String) == scope.trading_epoch_id,
        )).mappings().all()
        if not orders:
            return None
        fills = conn.execute(sa.select(f).where(
            f.c.env == env, f.c.code == code,
            f.c.order_id.in_([row["order_id"] for row in orders]),
        )).mappings().all()
    by_order: dict[str, list] = {}
    for fill in fills:
        by_order.setdefault(str(fill["order_id"]), []).append(fill)
    initial = total_bought = sold = 0
    stage_qty = [0, 0, 0]
    seen = set()
    for row in orders:
        request = _mapping(row.get("request_json"))
        response = _mapping(row.get("response_json"))
        side = str(row.get("side") or "").upper()
        status = str(row.get("status") or "").upper()
        items = by_order.get(str(row["order_id"]), [])
        if side == "SELL" and status == "CANCELLED":
            from trader.kr.day_trade_cancel import exact_cancel_proof
            # The receipt's original order date is taken from the native
            # cancellation row; verify the persisted proof again before TP.
            try:
                raw_day = datetime.strptime(str(response["ord_dt"]), "%Y%m%d").date()
                cancel = exact_cancel_proof(response, order=row, trade_date=raw_day)
            except (KeyError, TypeError, ValueError):
                return None
            if (cancel is None or cancel != response.get("day_v2_terminal_cancellation_proof")
                    or cancel["filled_qty"] != int(response.get("confirmed_fill_qty") or 0)):
                return None
        if not items:
            if status not in {"CANCELLED", "REJECTED", "ERROR"}:
                return None
            if status == "ERROR" and response.get("broker_submit") is not False:
                return None
            if int(response.get("confirmed_fill_qty") or 0):
                return None
            continue
        if status not in {"FILLED", "CANCELLED"}:
            return None
        if not row.get("trading_epoch_id"):
            return None
        quantity = 0
        for item in items:
            meta = _mapping(item.get("fill_meta_json"))
            ident = str(item.get("broker_fill_id") or item.get("trade_id") or "")
            q, px = int(item.get("qty") or 0), float(item.get("price") or 0)
            if (meta.get("fill_source") not in {"daily_ccld", "daily_ccld_order_cumulative"}
                    or not ident or ident in seen or q <= 0 or not math.isfinite(px) or px <= 0
                    or str(item.get("side") or "").upper() != side
                    or str(item.get("position_cycle_id") or "") != cycle
                    or str(item.get("portfolio_epoch_id") or "") != epoch
                    or item.get("trading_epoch_id") != row.get("trading_epoch_id")
                    or not row.get("kis_odno") or item.get("kis_odno") != row.get("kis_odno")):
                return None
            seen.add(ident)
            quantity += q
        requested = int(row.get("qty") or 0)
        # A terminal FILLED order must have exactly its requested quantity.
        # A CANCELLED order may have a verified partial execution, but never
        # an overfill. Do not advance a TP stage using contradictory evidence.
        if (requested <= 0 or quantity > requested
                or (status == "FILLED" and quantity != requested)
                or quantity != int(response.get("confirmed_fill_qty") or 0)):
            return None
        if side == "BUY":
            if request.get("entry_exit_plan") != dict(plan):
                return None
            total_bought += quantity
            if str(row.get("stage") or "").upper() == "PB1-ADD":
                if (request.get("entry_reason") != "ENTRY_PYRAMID"
                        or str(request.get("parent_position_cycle_id") or "") != cycle
                        or str(request.get("parent_portfolio_epoch_id") or "") != epoch):
                    return None
                # ADD fills change holdings, not the original TP denominator.
            else:
                initial += quantity
        elif side == "SELL":
            sold += quantity
            reason = request.get("exit_reason")
            if reason in REASONS:
                stage_qty[REASONS.index(reason)] += quantity
        else:
            return None
    if initial <= 0 or total_bought - sold != int(position.get("qty") or 0):
        return None
    return initial, tuple(stage_qty)
