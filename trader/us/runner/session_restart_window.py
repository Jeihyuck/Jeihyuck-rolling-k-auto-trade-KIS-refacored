"""NYSE session-boundary guard for bounded Windows Task Scheduler retries.

This module performs no order, DB, lock mutation or KIS I/O. The existing
launch script MUST finish original account/epoch/code-pin and process locks.
A restart never extends AM into Afternoon or a regular close into after-hours.
"""
from __future__ import annotations

import argparse
from datetime import datetime, time, timedelta
from zoneinfo import ZoneInfo

from trader.us.market_calendar import (
    is_us_trading_day, regular_close_time_for_date,
)

_NY = ZoneInfo("America/New_York")
_AM_START = time(9, 30)
# NYSE has no 12:30-13:00 lunch close; keep protective SELL active to PM handoff.
_AM_END = time(13, 0)
_PM_START = time(13, 0)


def remaining_session_minutes(
    *, session: str, at: datetime, configured_minutes: int,
    expected_trade_date: str,
) -> int:
    """Return safe remaining integer minutes or zero outside the original window.

    Floor, rather than ceil, ensures that --max-minutes cannot extend the
    initial scheduled session past its immutable US exchange-time boundary.
    Unexpected identity/calendar inputs are rejected instead of proceeding.
    """
    if session not in {"am", "afternoon"}:
        raise ValueError("UNSUPPORTED_US_SESSION")
    if at.tzinfo is None:
        raise ValueError("UNVERIFIED_NY_TIMEZONE")
    if configured_minutes < 1:
        raise ValueError("INVALID_SESSION_DURATION")
    now = at.astimezone(_NY)
    if now.date().isoformat() != expected_trade_date:
        raise ValueError("US_SESSION_TRADE_DATE_MISMATCH")
    if not is_us_trading_day(now.date()):
        return 0
    start = _AM_START if session == "am" else _PM_START
    end = min(_AM_END, regular_close_time_for_date(now.date())) if session == "am" else regular_close_time_for_date(now.date())
    if not start <= now.time() < end:
        return 0
    deadline = datetime.combine(now.date(), end, tzinfo=_NY)
    seconds = (deadline - now).total_seconds()
    return max(0, min(int(configured_minutes), int(seconds // 60)))


def main() -> None:
    parser = argparse.ArgumentParser(description="US safe scheduled retry deadline")
    parser.add_argument("--session", required=True, choices=("am", "afternoon"))
    parser.add_argument("--trade-date", required=True)
    parser.add_argument("--configured-minutes", type=int, required=True)
    args = parser.parse_args()
    from trader.us.market_calendar import now_ny
    try:
        remaining = remaining_session_minutes(
            session=args.session, at=now_ny(),
            configured_minutes=args.configured_minutes,
            expected_trade_date=args.trade_date,
        )
    except ValueError as exc:
        parser.exit(42, f"[US_RESTART_GUARD][BLOCK] reason={exc}\\n")
    if remaining < 1:
        parser.exit(10, "[US_RESTART_GUARD][CUTOVER] remaining_minutes=0 no_broker_submit=1\\n")
    print(remaining)


if __name__ == "__main__":
    main()
