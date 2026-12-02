from datetime import datetime, date
from zoneinfo import ZoneInfo

import pytest

from trader.kr.day_trade_v2 import decide, freeze_plan, policy, frozen_plan, stage_targets
from trader.execution_state import exit_stage_for_reason


def eval_day(ret, peak=None, *, evidence=(7, (0, 0, 0)), qty=7,
             hh=10, mm=30, prior=False, stop=False):
    now = datetime(2026, 12, 2, hh, mm, tzinfo=ZoneInfo("Asia/Seoul"))
    return decide(qty=qty, orderable=qty, ret_pct=ret,
                  peak_pct=ret if peak is None else peak, now=now,
                  entry_day=date(2026, 12, 1 if prior else 2),
                  stop_hit=stop, evidence=evidence)


def test_frozen_day_policy_is_explicit_and_does_not_modify_swing():
    original = {"trade_horizon": "DAY_TRADE", "profit_plan": {"tp1_r": 1.5},
                "protection_plan": {"trail_enabled": False}}
    p = freeze_plan(original)
    assert "day_trade_v2" not in original
    assert p["day_trade_v2"] == policy()
    assert frozen_plan({"entry_exit_plan_json": p}) == p
    assert p["profit_plan"]["tp1_r"] is None
    assert p["profit_plan"]["tp2_profit_pct"] == 3.0
    assert p["profit_plan"]["tp3_profit_pct"] == 5.0
    swing = {"trade_horizon": "SWING"}
    assert freeze_plan(swing) == swing
    assert frozen_plan({"entry_exit_plan_json": original}) is None
    p["day_trade_v2"]["hard_stop_pct"] = 5
    with pytest.raises(ValueError, match="KR_DAY_V2_CONTRACT_INVALID"):
        frozen_plan({"entry_exit_plan_json": p})


def test_robotis_replay_does_not_full_sell_at_old_trailing_signal():
    assert stage_targets(7) == (2, 2, 1)
    tp1 = eval_day(2.13)
    assert tp1["reason"] == "EXIT_DAY_TP1" and tp1["qty"] == 2
    assert not eval_day(0.82, 2.13)["exit_ok"]
    assert not eval_day(0.82, 2.13, qty=5, evidence=(7, (2, 0, 0)))["exit_ok"]
    assert eval_day(0.2, 2.13, qty=5, evidence=(7, (2, 0, 0)))["qty"] == 5


@pytest.mark.parametrize("qty", range(1, 101))
def test_integer_stage_allocations_leave_runner(qty):
    targets = stage_targets(qty)
    assert sum(targets) < qty
    assert all(q >= 0 for q in targets)


def test_sequential_stages_use_original_qty_and_partial_remaining():
    assert eval_day(5.1)["reason"] == "EXIT_DAY_TP1"
    assert eval_day(3.1, evidence=(7, (1, 0, 0)), qty=6)["qty"] == 1
    two = eval_day(3.0, evidence=(7, (2, 0, 0)), qty=5)
    assert two["reason"] == "EXIT_DAY_TP2" and two["qty"] == 2
    three = eval_day(5.0, evidence=(7, (2, 2, 0)), qty=3)
    assert three["reason"] == "EXIT_DAY_TP3" and three["qty"] == 1
    assert eval_day(3.9, 5.0, evidence=(7, (2, 2, 1)), qty=2)["qty"] == 2


def test_no_native_evidence_never_authorizes_profit_sale():
    assert not eval_day(8.0, evidence=None)["exit_ok"]
    assert not eval_day(4.0, evidence=(7, (3, 0, 0)))["exit_ok"]


def test_hard_stop_and_close_do_not_wait_for_evidence():
    assert eval_day(-2.0, evidence=None)["reason"] == "EXIT_DAY_STOP_LOSS"
    assert eval_day(-0.3, evidence=None, hh=15, mm=5)["qty"] == 7
    assert eval_day(0.0, evidence=None, hh=9, mm=0, prior=True)["reason"] == "EXIT_DAY_FORCE_CLOSE"
    assert not eval_day(-0.3, evidence=None, hh=15, mm=4)["exit_ok"]


@pytest.mark.parametrize("stage", (1, 2, 3))
def test_stage_names_feed_existing_durable_claim(stage):
    assert exit_stage_for_reason(f"EXIT_DAY_TP{stage}", requested_sell_qty=2,
                                 broker_qty_before=7) == f"TP{stage}"

def test_native_stage_progression_requires_exact_active_cycle_and_fill(monkeypatch):
    from types import SimpleNamespace
    from uuid import uuid4
    import sqlalchemy as sa
    from trader.db.schema import schema_for_engine
    from trader.kr.day_trade_v2 import native_quantities
    from trader.kr import recovery_scope_20261104 as recovery

    engine = sa.create_engine("sqlite:///:memory:")
    schema = schema_for_engine(engine)
    schema.metadata.create_all(engine)
    trading_epoch, portfolio, cycle, buy_id, sell_id = (str(uuid4()) for _ in range(5))
    account = "practice:test:01"
    monkeypatch.setattr(recovery, "resolve_kr_recovery_scope",
                        lambda **kw: SimpleNamespace(account_key=account, trading_epoch_id=trading_epoch))
    plan = freeze_plan({"trade_horizon": "DAY_TRADE", "code": "108490"})
    pos = {"code": "108490", "qty": 7, "position_cycle_id": cycle,
           "portfolio_epoch_id": portfolio, "trading_epoch_id": trading_epoch}
    at = datetime(2026, 12, 2, 10, 2, tzinfo=ZoneInfo("Asia/Seoul"))
    def add_order(conn, oid, side, qty, odno, status, request, confirmed):
        conn.execute(sa.insert(schema.orders).values(
            order_id=oid, position_cycle_id=cycle, portfolio_epoch_id=portfolio,
            trading_epoch_id=trading_epoch, env="practice",
            strategy="pb1_pullback_close", sid=1, mode=1, code="108490",
            side=side, ord_type="MARKET", qty=qty, stage="PB1-AM" if side=="BUY" else "TP1",
            client_order_key=oid, kis_odno=odno, broker_order_id=odno, status=status,
            request_json=request, response_json={"confirmed_fill_qty": confirmed}, created_at=at,
        ))
    def add_fill(conn, oid, side, qty, odno):
        conn.execute(sa.insert(schema.fills).values(
            fill_id=str(uuid4()), order_id=oid, position_cycle_id=cycle,
            portfolio_epoch_id=portfolio, trading_epoch_id=trading_epoch,
            env="practice", code="108490", side=side, qty=qty, price=304500,
            kis_odno=odno, trade_id=oid, broker_fill_id=oid, filled_at=at,
            fill_meta_json={"fill_source": "daily_ccld"},
        ))
    with engine.begin() as conn:
        conn.execute(sa.insert(schema.trading_epochs).values(
            trading_epoch_id=trading_epoch, env="practice", account_id=account, status="ACTIVE",
            reason="TEST_DAY_V2_NATIVE_FILL",
        ))
        conn.execute(sa.insert(schema.portfolio_epochs).values(
            portfolio_epoch_id=portfolio, trading_epoch_id=trading_epoch,
            env="practice", account_id=account, sid=1, mode=1,
            strategy="pb1_pullback_close", status="ACTIVE",
        ))
        add_order(conn, buy_id, "BUY", 7, "0000000001", "FILLED", {"entry_exit_plan": plan}, 7)
        add_fill(conn, buy_id, "BUY", 7, "0000000001")
    assert native_quantities(engine, position=pos, env="practice", plan=plan) == (7,(0,0,0))
    with engine.begin() as conn:
        add_order(conn, sell_id, "SELL", 2, "0000000002", "ACKED", {"exit_reason":"EXIT_DAY_TP1"}, 0)
    assert native_quantities(engine, position=pos, env="practice", plan=plan) is None
    with engine.begin() as conn:
        add_fill(conn, sell_id, "SELL", 2, "0000000002")
        conn.execute(sa.update(schema.orders).where(schema.orders.c.order_id==sell_id).values(
            status="FILLED", response_json={"confirmed_fill_qty":2},
        ))
    assert native_quantities(engine, position={**pos,"qty":5}, env="practice", plan=plan) == (7,(2,0,0))
    assert native_quantities(engine, position={**pos,"qty":5,"trading_epoch_id":str(uuid4())}, env="practice", plan=plan) is None
    # A FILLED marker cannot advance TP when native cumulative fills disagree
    # with the submitted quantity, even if response and position agree.
    with engine.begin() as conn:
        conn.execute(sa.update(schema.orders).where(schema.orders.c.order_id==sell_id).values(qty=3))
    assert native_quantities(engine, position={**pos,"qty":5}, env="practice", plan=plan) is None
    with engine.begin() as conn:
        conn.execute(sa.update(schema.orders).where(schema.orders.c.order_id==sell_id).values(status="CANCELLED"))
    assert native_quantities(engine, position={**pos,"qty":5}, env="practice", plan=plan) == (7,(2,0,0))
    with engine.begin() as conn:
        conn.execute(sa.update(schema.orders).where(schema.orders.c.order_id==sell_id).values(qty=1))
    assert native_quantities(engine, position={**pos,"qty":5}, env="practice", plan=plan) is None


def test_out_of_order_stage_evidence_cannot_enable_profit_sale():
    assert not eval_day(5.1, evidence=(7,(0,2,0)), qty=5)["exit_ok"]
