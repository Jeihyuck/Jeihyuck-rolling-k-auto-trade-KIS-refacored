"""Calendar-bounded protection-only continuation of the single AM owner.

This is deliberately not a new worker, order gateway or scheduler. The
existing scheduler's AM restart window ends at the PM handoff. Preserve
the engine's old entry cutoff and all existing order permissions.
"""
from dataclasses import dataclass
from datetime import datetime, timedelta
from math import isfinite
from zoneinfo import ZoneInfo

from trader.us.market_calendar import (
    is_us_trading_day, regular_close_time_for_date,
    us_calendar_load_error, us_calendar_supported_years,
)
from trader.us.runner.session_restart_window import _AM_END

NY = ZoneInfo("America/New_York")


@dataclass(frozen=True)
class AMProtectionTail:
    entry_stop: datetime
    hard_end: datetime
    cleanup_seconds: float
    termination_seconds: float

    @property
    def last_start(self):
        return self.hard_end - timedelta(seconds=self.cleanup_seconds+self.termination_seconds+1)

    def protection_only(self, at):
        return at >= self.entry_stop

    def watchdog_seconds(self, at, configured):
        """Bound the entire child including its existing termination grace."""
        if at >= self.last_start:
            return 0.0
        return max(0.0,min(float(configured),(self.hard_end-at).total_seconds()-self.termination_seconds))

    def restrict_entry(self, at, kwargs):
        if self.protection_only(at):
            kwargs.update(session_entry_allowed=False,entry_can_proceed=False,
                tqqq_policy_override_allowed=False,entry_block_reason="AM_PROTECTION_ONLY_TAIL")
            # A queued entry-focused wakeup cannot narrow a SELL-only tail.
            kwargs.pop("hot_focus",None)
        return kwargs


def plan_am_protection_tail(*, session, now, existing_hard_end, maximum_end,
                            entry_stop, scheduled_practice, cleanup_seconds,
                            termination_seconds):
    """Return None for explicit short caps, unknown calendars and other modes.

    The native restart guard floors remaining minutes, so a cap less than
    one minute before the canonical handoff may be the guard's integer
    rounding. Never extend past the provided maximum_end.
    """
    if session!="am" or not scheduled_practice:
        return None
    if any(not isinstance(x,datetime) or x.tzinfo is None or x.utcoffset() is None
           for x in (now,existing_hard_end,maximum_end,entry_stop)):
        return None
    local=now.astimezone(NY);day=local.date()
    if us_calendar_load_error() or day.year not in us_calendar_supported_years() or not is_us_trading_day(day):
        return None
    close=min(_AM_END,regular_close_time_for_date(day))
    boundary=datetime.combine(day,close,tzinfo=NY)
    if not (local < boundary and existing_hard_end < boundary
            and maximum_end >= boundary-timedelta(seconds=60)):
        return None
    if not all(isfinite(float(v)) and float(v)>=0 for v in (cleanup_seconds,termination_seconds)):
        return None
    result=AMProtectionTail(entry_stop,min(boundary,maximum_end),
                           max(5.0,float(cleanup_seconds)),float(termination_seconds))
    return result if result.last_start>existing_hard_end else None
