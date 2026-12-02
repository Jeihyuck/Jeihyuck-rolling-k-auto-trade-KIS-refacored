"""P09 scheduled US AM/Afternoon coverage must not report a premature exit OK."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from trader.us.runner.trade_session_runner import (
    calc_expected_min_ticks, scheduled_session_coverage_breach,
)

NY = ZoneInfo("America/New_York")


def test_seven_tick_am_gap_is_failed_liveness_not_a_success():
    start = datetime(2026, 12, 1, 9, 30, tzinfo=NY)
    deadline = start + timedelta(minutes=170)
    expected = calc_expected_min_ticks(
        session="am", start_dt=start, graceful_deadline=deadline,
        interval_sec=300,
    )
    assert expected >= 30
    assert scheduled_session_coverage_breach(
        real_schedule=True, observed_normal_ticks=7,
        expected_normal_ticks=expected, final_reason="stage4_evidence_paused",
    )


def test_graceful_boundary_and_explicit_smoke_do_not_fail_liveness():
    for reason in ("graceful_shutdown", "max_ticks",
                   "force_now_single_tick", "market_skip"):
        assert not scheduled_session_coverage_breach(
            real_schedule=True, observed_normal_ticks=7,
            expected_normal_ticks=34, final_reason=reason,
        )
    assert not scheduled_session_coverage_breach(
        real_schedule=False, observed_normal_ticks=7,
        expected_normal_ticks=34, final_reason="unexpected_exit",
    )
    assert not scheduled_session_coverage_breach(
        real_schedule=True, observed_normal_ticks=34,
        expected_normal_ticks=34, final_reason="unexpected_exit",
    )


def test_zero_tick_regular_schedule_is_a_failure():
    assert scheduled_session_coverage_breach(
        real_schedule=True, observed_normal_ticks=0,
        expected_normal_ticks=34, final_reason="stage4_worker_unavailable",
    )
