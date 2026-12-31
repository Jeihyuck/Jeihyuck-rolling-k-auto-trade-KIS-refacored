"""S05: incremental completed-bar state, with explicit coverage gaps.

No price synthesis, assumed no-trade bars or strategy changes. The native
adapter must provide the exact session opening, completed bars and corrections.
Raw full-history archival and correction/rebuild are deliberately separate.
"""
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from threading import RLock
from zoneinfo import ZoneInfo

from .decision_events import DecisionEvent, EventKind, Scope

MINUTE = timedelta(minutes=1)


def _aware(value):
    return isinstance(value, datetime) and value.tzinfo is not None and value.utcoffset() is not None


def _positive(value):
    return isinstance(value, Decimal) and value.is_finite() and value > 0


@dataclass(frozen=True)
class CompletedBar:
    event: DecisionEvent
    start: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int
    turnover: Decimal | None = None

    def __post_init__(self):
        if not isinstance(self.event, DecisionEvent) or self.event.kind is not EventKind.MINUTE_COMPLETED:
            raise ValueError("completed-minute event required")
        if not _aware(self.start) or self.start.second or self.start.microsecond or self.start + MINUTE > self.event.source_at:
            raise ValueError("bar not completed or minute clock unproven")
        local = ZoneInfo("Asia/Seoul" if self.event.scope.market == "KR" else "America/New_York")
        if self.start.astimezone(local).date() != self.event.scope.trading_date:
            raise ValueError("bar belongs to another date")
        if not all(_positive(x) for x in (self.open, self.high, self.low, self.close)) or not self.low <= min(self.open, self.close) <= max(self.open, self.close) <= self.high:
            raise ValueError("invalid OHLC")
        if type(self.volume) is not int or self.volume < 0:
            raise ValueError("invalid volume")
        if self.turnover is not None and (not isinstance(self.turnover, Decimal) or not self.turnover.is_finite() or self.turnover < 0):
            raise ValueError("invalid source turnover")


@dataclass(frozen=True)
class BarWindow:
    opening_bars: tuple[CompletedBar, ...]
    recent_bars: tuple[CompletedBar, ...]
    count: int
    volume: int
    turnover: Decimal | None
    opening_complete: bool
    coverage_has_gap: bool


class IncrementalBarWindow:
    """One symbol/session, bounded decision memory; never silently repair gaps.

    Exact duplicates in retained data are no-ops. Old/nonidentical corrections
    require independent authoritative rebuild; no totals are modified. Opening
    and recent windows are separate and no volume is double-counted.
    """
    def __init__(self, scope: Scope, symbol: str, source_id: str, generation: str,
                 *, session_open: datetime, recent_limit: int = 30):
        if not isinstance(scope, Scope) or any(not isinstance(v, str) or not v for v in (symbol, source_id, generation)):
            raise ValueError("bar scope/identity required")
        if not _aware(session_open) or session_open.second or session_open.microsecond or type(recent_limit) is not int or not 1 <= recent_limit <= 390:
            raise ValueError("explicit opening and bounded window required")
        local = ZoneInfo("Asia/Seoul" if scope.market == "KR" else "America/New_York")
        if session_open.astimezone(local).date() != scope.trading_date:
            raise ValueError("opening belongs to another session date")
        self._scope, self._symbol, self._source, self._generation = scope, symbol, source_id, generation
        self._open = session_open
        self._opening_end = session_open + 30 * MINUTE
        self._recent = deque(maxlen=recent_limit)
        # Bounded timestamp index alongside the deque. Repeated overlapping
        # native REST pages are common: duplicates must not scan both windows.
        self._recent_by_start = {}
        self._opening = {}
        self._count = self._volume = 0
        self._turnover = Decimal(0)
        self._last = None
        self._gap = False
        self._lock = RLock()

    def add(self, bar: CompletedBar) -> str:
        if not isinstance(bar, CompletedBar):
            raise ValueError("completed source bar required")
        e = bar.event
        if (e.scope, e.symbol, e.source_id, e.generation) != (self._scope, self._symbol, self._source, self._generation) or bar.start < self._open:
            return "SCOPE_REJECTED"
        with self._lock:
            if self._last is not None and bar.start <= self._last.start:
                prior=self._opening.get(bar.start)
                if prior is None:prior=self._recent_by_start.get(bar.start)
                return "DUPLICATE" if prior is not None and prior==bar else "REBUILD_REQUIRED"
            if self._last is not None and (e.sequence <= self._last.event.sequence or e.source_at < self._last.event.source_at or e.observed_at < self._last.event.observed_at):
                return "REBUILD_REQUIRED"
            expected = self._open if self._last is None else self._last.start + MINUTE
            if bar.start != expected:
                self._gap = True  # cannot infer whether absent interval had no trades
            if bar.start < self._opening_end:
                self._opening[bar.start] = bar
            if len(self._recent)==self._recent.maxlen:
                self._recent_by_start.pop(self._recent[0].start)
            self._recent.append(bar)
            self._recent_by_start[bar.start]=bar
            self._count += 1
            self._volume += bar.volume
            self._turnover = (self._turnover + bar.turnover
                              if self._turnover is not None and bar.turnover is not None else None)
            self._last = bar
            return "ADDED"

    def snapshot(self) -> BarWindow:
        with self._lock:
            return BarWindow(tuple(self._opening.values()), tuple(self._recent), self._count,
                             self._volume, self._turnover, len(self._opening) == 30, self._gap)
