"""Calendar-bound US event and fake-send lane, independent of AM tick end.

No scheduler, broker or production authority. The native calendar is required
and the original entry cutoff and explicit owner cap must come from the
existing validated session configuration. The same scope and clock are used
at each isolated boundary; no additional order permission is created.
"""
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from .decision_events import Lane, Scope
from .decision_inputs import bind_quote, bind_completed_bar

NY = ZoneInfo("America/New_York")


def _aware(at):
    return isinstance(at, datetime) and at.tzinfo is not None and at.utcoffset() is not None


@dataclass(frozen=True)
class USSessionWindow:
    scope: Scope
    owner: str
    entry_stop: datetime
    owner_cap: datetime
    start: datetime = field(init=False)
    hard_end: datetime = field(init=False)
    market_close: datetime = field(init=False)
    last_start: datetime = field(init=False)

    def __post_init__(self):
        from trader.us.market_calendar import (is_us_trading_day, regular_close_time_for_date,
            us_calendar_load_error, us_calendar_supported_years)
        from trader.us.runner.session_restart_window import _AM_START, _AM_END, _PM_START
        if (not isinstance(self.scope, Scope) or self.scope.market != "US"
                or self.owner not in ("am", "afternoon", "protection_day")
                or not all(_aware(v) for v in (self.entry_stop, self.owner_cap))):
            raise ValueError("unproven US window")
        day = self.scope.trading_date
        if (us_calendar_load_error() or day.year not in us_calendar_supported_years()
                or not is_us_trading_day(day)):
            raise ValueError("unverified or closed native US calendar")
        close = regular_close_time_for_date(day)
        start = datetime.combine(day, _PM_START if self.owner == "afternoon" else _AM_START, NY)
        boundary = datetime.combine(day, min(_AM_END, close) if self.owner == "am" else close, NY)
        end = min(self.owner_cap, boundary)
        # On a half-day the afternoon window is empty. Explicit short caps
        # and the old buy cutoff can only restrict, never extend, the window.
        if (start >= end or self.owner_cap.astimezone(NY).date() != day
                or self.entry_stop.astimezone(NY).date() != day
                or self.entry_stop < start
                or (self.owner == "protection_day" and self.entry_stop != start)):
            raise ValueError("empty or inconsistent US window")
        object.__setattr__(self, "start", start)
        object.__setattr__(self, "hard_end", end)
        object.__setattr__(self, "market_close", datetime.combine(day,close,NY))
        # Existing #531 cleanup 5s + terminate 10s + strict 1s reserve.
        object.__setattr__(self, "last_start", end - timedelta(seconds=16))

    def allows(self, scope, lane, at):
        if (scope != self.scope or not isinstance(lane, Lane) or not _aware(at)
                or not self.start <= at < self.last_start):
            return False
        return lane is not Lane.ENTRY or (self.owner != "protection_day" and at < self.entry_stop)


@dataclass(frozen=True)
class IsolatedUSSessionGate:
    """Same immutable session on ingress, arm and last fake-send check."""
    window: USSessionWindow
    clock: object

    def __post_init__(self):
        if not isinstance(self.window, USSessionWindow) or not callable(self.clock):
            raise ValueError("isolated native session and clock required")

    def allows(self, scope, *, entry):
        return self.window.allows(scope, Lane.ENTRY if entry else Lane.PB1_PROTECTION, self.clock())

    def allows_buy(self, scope, *, infinite):
        """The dedicated full-day protective owner never creates BUY authority.

        Legacy AM/PM retains its original PB1 cutoff and dedicated TQQQ
        timing policy. An INFINITE_PROTECTION quote is not a buy permission.
        """
        return (self.window.owner != "protection_day"
                and self.allows(scope, entry=not infinite))

    def allows_item(self, item):
        from .decision_inputs import BoundDecisionInput
        if not isinstance(item, BoundDecisionInput):
            return False
        now = self.clock()
        return (self.window.allows(item.event.scope, item.lane, now)
                and self.window.start <= item.event.source_at <= item.event.observed_at <= now
                and self.window.allows(item.event.scope, item.lane, item.event.observed_at))

    def prior_session_item(self, item):
        """Only a verified same-day prior-owner event can be retired."""
        from .decision_inputs import BoundDecisionInput
        return (isinstance(item, BoundDecisionInput)
                and item.event.scope == self.window.scope
                and self.window.owner == "afternoon"
                and self.window.allows(item.event.scope, item.lane, self.clock())
                and item.event.source_at < self.window.start)

    def _filter(self, items):
        return tuple(i for i in items if self.allows_item(i))

    def quote(self, observation, workset):
        return self._filter(bind_quote(observation, workset))

    def bar(self, completed, window, workset):
        return self._filter(bind_completed_bar(completed, window, workset))


class SessionReservationExpired(RuntimeError):
    """Rollback an uncommitted advisory reservation when its session ends."""
