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
