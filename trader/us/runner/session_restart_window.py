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


def original_session_window(
    *, session: str, at: datetime, expected_trade_date: str,
) -> tuple[datetime, datetime] | None:
    """One canonical window for the Windows launch guard AND runner.

    No PM window on a 13:00 early-close day. Half-open bounds prevent
    overlapping AM/PM admission and honor the exchange trading date.
    """
    if session not in {"am", "afternoon"}:
        raise ValueError("UNSUPPORTED_US_SESSION")
    if at.tzinfo is None:
        raise ValueError("UNVERIFIED_NY_TIMEZONE")
    now = at.astimezone(_NY)
    if now.date().isoformat() != expected_trade_date:
        raise ValueError("US_SESSION_TRADE_DATE_MISMATCH")
    if not is_us_trading_day(now.date()):
        return None
    start = _AM_START if session == "am" else _PM_START
    end = min(_AM_END, regular_close_time_for_date(now.date())) if session == "am" else regular_close_time_for_date(now.date())
    if not start <= now.time() < end:
        return None
    return (datetime.combine(now.date(), start, tzinfo=_NY),
            datetime.combine(now.date(), end, tzinfo=_NY))


def remaining_session_minutes(
    *, session: str, at: datetime, configured_minutes: int,
    expected_trade_date: str,
) -> int:
    """Return safe remaining integer minutes, rounded down, or zero."""
    if configured_minutes < 1:
        raise ValueError("INVALID_SESSION_DURATION")
    window = original_session_window(
        session=session, at=at, expected_trade_date=expected_trade_date)
    if window is None:
        return 0
    seconds = (window[1] - at.astimezone(_NY)).total_seconds()
    return max(0, min(int(configured_minutes), int(seconds // 60)))


def scheduled_extension_permitted(
    *, window: tuple[datetime, datetime], maximum_end: datetime,
    calendar_verified: bool, worker_profile: bool, order_allowed: bool,
    isolated_child: bool, shutdown_buffer_sec: int,
    tick_watchdog_sec: float, termination_grace_sec: float,
) -> bool:
    """Retain the original cap unless a full, isolated Worker tail is safe."""
    return bool(
        calendar_verified and worker_profile and order_allowed and isolated_child
        and maximum_end >= window[1] - timedelta(seconds=60)
        and shutdown_buffer_sec >= tick_watchdog_sec + termination_grace_sec + 30
    )


def scheduled_protection_deadlines(
    *, window: tuple[datetime, datetime], legacy_end: datetime, at: datetime,
    configured_minutes: int, shutdown_buffer_sec: int,
) -> tuple[datetime, datetime, datetime]:
    """Return hard end, protection stop, and *unchanged* entry stop.

    Extending monitoring must not silently extend BUY evaluation. Keep the
    existing graceful-shutdown buffer for Stage4 teardown/session handoff.
    """
    if configured_minutes < 1 or shutdown_buffer_sec < 0:
        raise ValueError("INVALID_SESSION_BUDGET")
    if at.tzinfo is None or legacy_end.tzinfo is None or any(
        value.tzinfo is None for value in window
    ):
        raise ValueError("UNVERIFIED_NY_TIMEZONE")
    now = at.astimezone(_NY)
    if not window[0] <= now < window[1]:
        raise ValueError("US_ORIGINAL_SESSION_WINDOW_ENDED")
    cap = now + timedelta(minutes=configured_minutes)
    hard_end = min(window[1], cap)
    buffer = timedelta(seconds=shutdown_buffer_sec)
    return hard_end, hard_end - buffer, min(hard_end, legacy_end) - buffer


def apply_protection_tail_buy_fence(tick_kwargs: dict, *, active: bool) -> None:
    """Only remove permission, for all existing BUY owners including TQQQ."""
    if active:
        tick_kwargs.update(
            entry_can_proceed=False, session_entry_allowed=False,
            tqqq_policy_override_allowed=False,
            entry_block_reason="SESSION_PROTECTION_ONLY_TAIL",
        )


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
        parser.exit(42, f"[US_RESTART_GUARD][BLOCK] reason={exc}\n")
    if remaining < 1:
        parser.exit(10, "[US_RESTART_GUARD][CUTOVER] remaining_minutes=0 no_broker_submit=1\n")
    print(remaining)


if __name__ == "__main__":
    main()
