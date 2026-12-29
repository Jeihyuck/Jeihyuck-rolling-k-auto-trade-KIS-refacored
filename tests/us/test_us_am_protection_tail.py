"""12/28 AM and PM cutoff regression: existing worker, no broker I/O."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

NY = ZoneInfo("America/New_York")


@pytest.mark.parametrize(("session", "stamp", "minutes", "hard", "old_entry", "protect"), [
    # Original 12/28 US log: 12:20 & 15:40 graceful stops. New tails
    # preserve the prior BUY stop and the full 600-second cleanup reserve.
    ("am", "2026-12-28T09:30:00", 210, "13:00", "12:20", "12:50"),
    ("afternoon", "2026-12-28T13:00:00", 185, "16:00", "15:40", "15:50"),
    ("am", "2026-07-01T09:30:00", 210, "13:00", "12:20", "12:50"),
    ("afternoon", "2026-07-01T13:00:00", 185, "16:00", "15:40", "15:50"),
    ("am", "2026-12-24T09:30:00", 210, "13:00", "12:20", "12:50"),
    ("am", "2026-12-28T10:00:00", 40, "10:40", "10:30", "10:30"),
    ("am", "2026-12-28T12:31:00", 29, "13:00", "12:20", "12:50"),
])
def test_runner_and_launcher_share_hard_end_without_extending_buy(
    session, stamp, minutes, hard, old_entry, protect,
):
    from trader.us.runner.trade_session_runner import _session_end_dt
    from trader.us.runner.session_restart_window import (
        original_session_window, scheduled_protection_deadlines,
    )
    at = datetime.fromisoformat(stamp).replace(tzinfo=NY)
    window = original_session_window(
        session=session, at=at, expected_trade_date=at.date().isoformat())
    assert window is not None
    hard_end, protection_stop, entry_stop = scheduled_protection_deadlines(
        window=window, legacy_end=_session_end_dt(session, at), at=at,
        configured_minutes=minutes, shutdown_buffer_sec=600)
    assert (hard_end.strftime("%H:%M"), entry_stop.strftime("%H:%M"),
            protection_stop.strftime("%H:%M")) == (hard, old_entry, protect)
    assert (hard_end - protection_stop).total_seconds() == 600


@pytest.mark.parametrize(("session", "stamp"), [
    ("afternoon", "2026-12-28T12:30:00"),  # stale installed PM trigger
    ("am", "2026-12-28T13:00:00"),         # never restart AM into PM
    ("afternoon", "2026-12-28T16:00:00"),
    ("afternoon", "2026-12-24T13:00:00"),  # early close; no PM
    ("am", "2026-12-25T09:30:00"),        # exchange holiday
])
def test_outside_window_runner_never_acquires_lock_or_stage4(monkeypatch, session, stamp):
    from trader.us.runner import trade_session_runner
    from trader.us.utils import session_guard
    at = datetime.fromisoformat(stamp).replace(tzinfo=NY)
    monkeypatch.setenv("NULLIM_SCHEDULER_OWNER", "WINDOWS_TASK_SCHEDULER")
    monkeypatch.setenv("US_RUN_SOURCE", "WINDOWS_SCHEDULE")
    monkeypatch.setenv("NULLIM_TRADE_DATE", at.date().isoformat())
    monkeypatch.setenv("US_SIGNAL_ONLY", "0")
    monkeypatch.setattr(trade_session_runner, "_now_ny", lambda *_: at)
    # No Stage4 process, broker I/O, or account lock should be attempted.
    def forbidden(*args, **kwargs):
        raise AssertionError("out-of-window session attempted authority acquisition")
    monkeypatch.setattr(session_guard, "acquire_us_session_running_lock", forbidden)
    monkeypatch.setattr(trade_session_runner.signal, "signal", lambda *_: None)
    result = trade_session_runner.run_trade_session(
        session=session, env="practice", run_mode="TRADE")
    assert result["status"] == "SKIP"
    assert result["tick_count"] == 0


def test_added_tail_never_authorizes_any_buy_owner_or_disables_protective_sell():
    from trader.us.runner.session_restart_window import apply_protection_tail_buy_fence
    gate = dict(entry_can_proceed=True, session_entry_allowed=True,
                tqqq_policy_override_allowed=True, exit_can_proceed=True,
                kis_order_allowed=True, entry_block_reason="original")
    assert apply_protection_tail_buy_fence(gate, active=False) is None
    assert gate["entry_can_proceed"] is True
    apply_protection_tail_buy_fence(gate, active=True)
    assert not any(gate[k] for k in (
        "entry_can_proceed", "session_entry_allowed", "tqqq_policy_override_allowed"))
    assert gate["exit_can_proceed"] is True
    assert gate["kis_order_allowed"] is True
    assert gate["entry_block_reason"] == "SESSION_PROTECTION_ONLY_TAIL"


def test_extension_requires_full_cap_verified_calendar_worker_and_cleanup():
    from trader.us.runner.session_restart_window import (
        original_session_window, scheduled_extension_permitted,
    )
    at = datetime(2026, 12, 28, 9, 30, tzinfo=NY)
    window = original_session_window(
        session="am", at=at, expected_trade_date="2026-12-28")
    args = dict(window=window, maximum_end=at + timedelta(minutes=210),
        calendar_verified=True, worker_profile=True, order_allowed=True,
        isolated_child=True, shutdown_buffer_sec=600,
        tick_watchdog_sec=360, termination_grace_sec=10)
    assert scheduled_extension_permitted(**args)
    assert scheduled_extension_permitted(**(args | {
        "maximum_end": window[1] - timedelta(seconds=59)}))
    for bad in (
        {"maximum_end": at + timedelta(minutes=200)},
        {"calendar_verified": False}, {"worker_profile": False},
        {"order_allowed": False}, {"isolated_child": False},
        {"shutdown_buffer_sec": 399}, {"tick_watchdog_sec": 600},
    ):
        assert not scheduled_extension_permitted(**(args | bad))


def test_expected_tail_policy_is_not_false_failure_or_failure_mask():
    from trader.us.runner.status_contract import (
        is_policy_entry_block_reason, classify_runtime_integrity,
    )
    reason = "SESSION_PROTECTION_ONLY_TAIL"
    assert is_policy_entry_block_reason(reason)
    healthy = dict(entry_can_proceed=False, entry_block_reason=reason)
    assert classify_runtime_integrity(healthy) == "POLICY_ENTRY_BLOCKED"
    assert classify_runtime_integrity(healthy | {
        "exit_route_liveness_failure": True}) == "LIVENESS_DEGRADED"
    assert classify_runtime_integrity(healthy | {
        "entry_degraded": True}) == "LIVENESS_DEGRADED"
    assert classify_runtime_integrity(healthy | {
        "reconcile_entry_block": True}) == "RECONCILE_REQUIRED"
    assert classify_runtime_integrity(healthy | {
        "system_invariant_failure": True}) == "INTEGRITY_DEGRADED"
    assert not is_policy_entry_block_reason("SESSION_PROTECTION_ONLY_TAIL_UNVERIFIED")
