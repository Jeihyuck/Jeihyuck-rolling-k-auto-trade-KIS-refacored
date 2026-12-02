"""US P09 bounded scheduled restart: market cutovers, DST and no session overlap.

No broker, DB, WSL or Windows Task Scheduler side effects.
"""
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from trader.us.runner.session_restart_window import remaining_session_minutes

NY = ZoneInfo("America/New_York")


@pytest.mark.parametrize(("session", "stamp", "expected"), [
    ("am", "2026-12-01T09:30:00", 180),
    ("am", "2026-12-01T10:15:00", 135),
    ("am", "2026-12-01T12:29:30", 0),
    ("am", "2026-12-01T12:30:00", 0),
    ("afternoon", "2026-12-01T12:59:59", 0),
    ("afternoon", "2026-12-01T13:00:00", 180),
    ("afternoon", "2026-12-01T15:59:30", 0),
    ("afternoon", "2026-12-01T16:00:00", 0),
    ("am", "2026-07-01T09:30:00", 180),
    ("am", "2026-11-27T10:01:00", 149),
    ("afternoon", "2026-11-27T13:00:00", 0),
    ("am", "2026-12-05T10:00:00", 0),
])
def test_retry_never_extends_original_ny_exchange_session(session, stamp, expected):
    at = datetime.fromisoformat(stamp).replace(tzinfo=NY)
    assert remaining_session_minutes(
        session=session, at=at, configured_minutes=180,
        expected_trade_date=at.date().isoformat(),
    ) == expected


def test_operator_shorter_session_cap_is_not_expanded():
    at = datetime(2026, 12, 1, 10, 15, tzinfo=NY)
    assert remaining_session_minutes(
        session="am", at=at, configured_minutes=40,
        expected_trade_date="2026-12-01",
    ) == 40


@pytest.mark.parametrize("kwargs", [
    {"session": "close"},
    {"expected_trade_date": "2026-11-30"},
    {"configured_minutes": 0},
])
def test_unverified_or_invalid_retry_fails_closed(kwargs):
    data = {
        "session": "am",
        "at": datetime(2026, 12, 1, 10, 15, tzinfo=NY),
        "configured_minutes": 180,
        "expected_trade_date": "2026-12-01",
    }
    data.update(kwargs)
    with pytest.raises(ValueError):
        remaining_session_minutes(**data)


def test_missing_timezone_fails_closed():
    with pytest.raises(ValueError, match="UNVERIFIED_NY_TIMEZONE"):
        remaining_session_minutes(
            session="am", at=datetime(2026, 12, 1, 10, 15),
            configured_minutes=180, expected_trade_date="2026-12-01",
        )


def test_scheduler_retry_is_scope_limited_to_us_am_afternoon():
    from pathlib import Path
    root = Path(__file__).resolve().parents[2]
    installer = (root / "scripts/windows/update-nullim-scheduler.ps1").read_text()
    verifier = (root / "scripts/windows/verify-scheduler.ps1").read_text()
    guarded = '("PB1 US AM WSL", "PB1 US Afternoon WSL")'
    assert guarded in installer and guarded in verifier
    assert 'RestartCount $restart' in installer
    for session in ("am", "afternoon"):
        script = (root / f"scripts/wsl/run-us-{session}.sh").read_text()
        assert "session_restart_window" in script
        assert "NULLIM_SCHEDULER_OWNER" in script
        assert "SKIP_SESSION_CUTOFF" in script
