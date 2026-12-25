"""12/24 actual AM cutoff replay, no KIS/network/orders."""
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
import pytest

from trader.us.runner.trade_session_runner import _session_end_dt,effective_child_tick_budget
from trader.us.runner.session_restart_window import remaining_session_minutes
from trader.us.runner.session_protection_window import plan_am_protection_tail

NY=ZoneInfo("America/New_York")

def at(day,hh,mm,ss=0):
    return datetime.fromisoformat(day).replace(hour=hh,minute=mm,second=ss,tzinfo=NY)

def plan(day="2026-12-24",*,enabled=True,minutes=210,session="am",start=None):
    start=start or at(day,9,30)
    original=min(_session_end_dt(session,start),start+timedelta(minutes=minutes))
    return plan_am_protection_tail(session=session,now=start,existing_hard_end=original,
        maximum_end=start+timedelta(minutes=minutes),entry_stop=original-timedelta(seconds=600),
        scheduled_practice=enabled,cleanup_seconds=5,termination_seconds=10)

@pytest.mark.parametrize("day",["2026-12-24","2026-12-23","2026-07-01","2026-11-27"])
def test_original_am_entry_cutoff_preserved_single_owner_protection_until_handoff(day):
    p=plan(day);assert p is not None
    assert p.entry_stop==at(day,12,20)
    assert p.hard_end==at(day,13,0)
    # Existing normal slot stops at 12:20; tail now evaluates five-minute
    # slots through 12:55 and can accept a late protective wakeup.
    for h,m,s in [(12,20,0),(12,30,0),(12,55,0),(12,59,0)]:
        clock=at(day,h,m,s);base=dict(session_entry_allowed=True,entry_can_proceed=True,
               tqqq_policy_override_allowed=True,exit_can_proceed=True,kis_order_allowed=True,hot_focus={"symbol":"A"})
        result=p.restrict_entry(clock,base)
        assert not any(result[k] for k in ("session_entry_allowed","entry_can_proceed","tqqq_policy_override_allowed"))
        assert result["exit_can_proceed"] and result["kis_order_allowed"] and "hot_focus" not in result
        watchdog=p.watchdog_seconds(clock,355)
        budget=effective_child_tick_budget(watchdog_sec=watchdog,configured_deadline_sec=350,cleanup_reserve_sec=5)
        assert budget>0 and clock+timedelta(seconds=watchdog+10)<=p.hard_end
    assert p.watchdog_seconds(at(day,12,59,59),355)==0
    assert p.watchdog_seconds(at(day,13,0),355)==0
    before=dict(entry_can_proceed=False,session_entry_allowed=True,tqqq_policy_override_allowed=False)
    assert p.restrict_entry(at(day,12,19),before.copy())==before
    assert remaining_session_minutes(session="am",at=at(day,13,0),configured_minutes=210,expected_trade_date=day)==0
    if day in ("2026-12-24","2026-11-27"):
        assert remaining_session_minutes(session="afternoon",at=at(day,13,0),configured_minutes=185,expected_trade_date=day)==0

def test_explicit_short_cap_holiday_offline_and_pm_untouched():
    assert plan(minutes=180) is None
    assert plan(minutes=200) is None
    assert plan(enabled=False) is None
    assert plan(session="afternoon") is None
    assert plan("2026-12-25") is None

def test_restart_guard_floor_preserved_and_late_restart_no_buy():
    day="2026-12-24";start=at(day,12,31,5)
    remain=remaining_session_minutes(session="am",at=start,configured_minutes=210,expected_trade_date=day)
    p=plan(day,start=start,minutes=remain)
    assert p is not None and p.hard_end==start+timedelta(minutes=remain)
    assert p.protection_only(start)
    assert p.watchdog_seconds(p.hard_end,355)==0

def test_deadline_does_not_widen_existing_child_budget_or_sell_authority():
    p=plan(); now=at("2026-12-24",12,58)
    result=p.restrict_entry(now,dict(session_entry_allowed=False,entry_can_proceed=False,
        tqqq_policy_override_allowed=False,exit_can_proceed=False,kis_order_allowed=False))
    assert not result["exit_can_proceed"] and not result["kis_order_allowed"]
    assert p.watchdog_seconds(now,30)==30
    assert p.watchdog_seconds(now,355)==110

def test_actual_runner_forwarding_path_injected_fake_tick():
    """Inject the verified schedule plan in offline runner; no broker calls."""
    from unittest.mock import patch
    from trader.us.runner import trade_session_runner as runner
    day="2026-12-24";clock=at(day,12,25);p=plan(day)
    calls=[]
    def fake_tick(**kwargs):
        calls.append(kwargs)
        return {"status":"OK","orders":[]}
    with (patch.object(runner,"_now_ny",return_value=clock),
          patch("trader.us.runner.session_protection_window.plan_am_protection_tail",return_value=p),
          patch("trader.us.runner.trade_tick_runner.run_trade_tick",side_effect=fake_tick),
          patch("trader.us.budget.resolve_us_order_budget",return_value={"capital_usd_cap":10000.0})):
        result=runner.run_trade_session(session="am",env="practice",offline=True,
             force_now=clock.isoformat(),max_ticks=1,max_minutes=60,interval_sec=300)
    assert result["tick_count"]==1 and len(calls)==1
    forwarded=calls[0]
    assert forwarded["entry_can_proceed"] is False
    assert forwarded["session_entry_allowed"] is False
    assert forwarded["tqqq_policy_override_allowed"] is False
    assert forwarded["entry_block_reason"]=="AM_PROTECTION_ONLY_TAIL"
