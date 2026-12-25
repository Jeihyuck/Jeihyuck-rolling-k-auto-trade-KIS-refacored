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
    ("am", "2026-12-01T10:15:00", 165),
    ("am", "2026-12-01T12:29:30", 30),
    ("am", "2026-12-01T12:30:00", 30),
    ("am", "2026-12-01T12:45:00", 15),
    ("am", "2026-12-01T12:59:59", 0),
    ("am", "2026-12-01T13:00:00", 0),
    ("afternoon", "2026-12-01T12:59:59", 0),
    ("afternoon", "2026-12-01T13:00:00", 180),
    ("afternoon", "2026-12-01T15:59:30", 0),
    ("afternoon", "2026-12-01T16:00:00", 0),
    ("am", "2026-07-01T09:30:00", 180),
    ("am", "2026-11-27T10:01:00", 179),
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


def test_am_full_default_protective_coverage_and_pm_no_overlap():
    am_start = datetime(2026, 12, 1, 9, 30, tzinfo=NY)
    am_last = datetime(2026, 12, 1, 12, 45, tzinfo=NY)
    pm_open = datetime(2026, 12, 1, 13, 0, tzinfo=NY)
    kwargs = {"expected_trade_date": "2026-12-01"}
    assert remaining_session_minutes(
        session="am", at=am_start, configured_minutes=210, **kwargs) == 210
    assert remaining_session_minutes(
        session="am", at=am_last, configured_minutes=210, **kwargs) == 15
    assert remaining_session_minutes(
        session="am", at=pm_open, configured_minutes=210, **kwargs) == 0
    assert remaining_session_minutes(
        session="afternoon", at=pm_open,
        configured_minutes=185, **kwargs) == 180


def test_am_wsl_default_and_env_template_cover_full_210_minutes():
    from pathlib import Path
    root = Path(__file__).resolve().parents[2]
    script = (root / "scripts/wsl/run-us-am.sh").read_text()
    template = (root / ".env.example").read_text()
    assert 'US_AM_MAX_MINUTES:-210' in script
    assert "US_AM_MAX_MINUTES=210" in template


def test_cutover_cli_emits_actual_newline_before_shell_marker(monkeypatch,capsys):
    import sys
    from trader.us.runner.session_restart_window import main
    from trader.us import market_calendar
    monkeypatch.setattr(market_calendar,"now_ny",lambda:datetime(2026,12,24,13,0,tzinfo=NY))
    monkeypatch.setattr(sys,"argv",["guard","--session","afternoon","--trade-date","2026-12-24","--configured-minutes","185"])
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code==10
    assert capsys.readouterr().err=="[US_RESTART_GUARD][CUTOVER] remaining_minutes=0 no_broker_submit=1\n"
