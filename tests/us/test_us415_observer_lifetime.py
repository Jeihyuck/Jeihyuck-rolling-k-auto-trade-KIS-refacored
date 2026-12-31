"""P0 regression: a PREP-launched minute observer must not time out at midday."""
from datetime import date, datetime
from inspect import signature
from zoneinfo import ZoneInfo

import pytest

from trader.us.entry_timing.opening_observer import run_observer
from trader.us.market_calendar import regular_close_time_for_date


@pytest.mark.parametrize("session_date", [date(2026, 6, 1), date(2026, 12, 1)])
def test_default_observer_runtime_covers_prep_until_normal_close(session_date):
    """Live PREP launch at 08:30 ET must survive US regular close.

    The daemon also enforces the exact market close, trade date, and epoch.
    This is a bounded lifetime guard only, not a KIS streaming acceptance test.
    """
    now = datetime.combine(session_date, datetime.min.time(), ZoneInfo("America/New_York"))
    prep = now.replace(hour=8, minute=30)
    close = datetime.combine(session_date, regular_close_time_for_date(session_date), ZoneInfo("America/New_York"))
    remaining_seconds = (close - prep).total_seconds()
    cap_seconds = signature(run_observer).parameters["max_runtime_sec"].default
    assert remaining_seconds >= 7 * 60 * 60
    assert cap_seconds > remaining_seconds
    assert cap_seconds <= 24 * 60 * 60
