"""KR session admission for isolated runtime; no broker/scheduler authority.

The legacy KRX calendar's fail-open status is scheduling metadata, never
trading proof. A separately verified same-day regular-hours witness and
explicit owner/entry limits are required. The known exceptional hours are
pinned in a data-only file, not inferred from the weekday or AM defaults.
"""
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
import json
from pathlib import Path
from zoneinfo import ZoneInfo

from .decision_events import Lane, Scope
from .decision_inputs import bind_quote, bind_completed_bar, BoundDecisionInput
from .completed_bars import CompletedBar, BarWindow, MINUTE
from .us_session_gate import IsolatedUSSessionGate

KST = ZoneInfo("Asia/Seoul")
_OVERRIDE_FILE = Path(__file__).resolve().parents[2] / "config" / "compact_core_v4_krx_session_overrides.json"


def _aware(at):
    return isinstance(at, datetime) and at.tzinfo is not None and at.utcoffset() is not None


@dataclass(frozen=True)
class KRRegularHoursWitness:
    """Normalized fixture; authentic exchange source verification is external."""
    trade_date: date
    regular_open: time
    regular_close: time
    source: str
    verified: bool

    def __post_init__(self):
        from trader.time_utils import MARKET_OPEN, MARKET_CLOSE
        if (type(self.trade_date) is not date or self.verified is not True
                or type(self.regular_open) is not time or type(self.regular_close) is not time
                or self.regular_open.tzinfo is not None or self.regular_close.tzinfo is not None
                or self.regular_open.second or self.regular_open.microsecond
                or self.regular_close.second or self.regular_close.microsecond
                or not MARKET_OPEN <= self.regular_open < self.regular_close <= MARKET_CLOSE
                or not isinstance(self.source, str) or not self.source.strip()
                or self.source.strip().upper() == "UNKNOWN"):
            raise ValueError("unproven KR regular hours")


def _known_exception(day):
    try:
        data = json.loads(_OVERRIDE_FILE.read_text(encoding="utf-8"))
        if type(data) is not dict:
            raise ValueError("invalid KR hours exceptions")
        for key, row in data.items():
            if (date.fromisoformat(key).isoformat() != key or type(row) is not dict
                    or set(row) != {"regular_open", "regular_close", "source"}):
                raise ValueError("invalid KR hours exception")
            KRRegularHoursWitness(date.fromisoformat(key),
                time.fromisoformat(row["regular_open"]), time.fromisoformat(row["regular_close"]),
                row["source"], True)
        return data.get(day.isoformat())
    except (OSError, ValueError, TypeError, KeyError) as exc:
        raise ValueError("unverified KR hours exception source") from exc


@dataclass(frozen=True)
class KRSessionWindow:
    scope: Scope
    owner: str
    hours: KRRegularHoursWitness
    entry_stop: datetime
    owner_cap: datetime
    entry_enabled: bool
    market_open: datetime = field(init=False)
    market_close: datetime = field(init=False)
    start: datetime = field(init=False)
    hard_end: datetime = field(init=False)

    def __post_init__(self):
        from trader.time_utils import resolve_krx_trading_day_strict
        from trader.kr.runner.session_policy import kr_am_policy
        if (not isinstance(self.scope, Scope) or self.scope.market != "KR"
                or self.owner not in ("am", "afternoon", "close", "protection_day")
                or not isinstance(self.hours, KRRegularHoursWitness)
                or self.hours.trade_date != self.scope.trading_date
                or not all(_aware(v) for v in (self.entry_stop,self.owner_cap))
                or type(self.entry_enabled) is not bool or (self.owner in ("close","protection_day") and self.entry_enabled)):
            raise ValueError("unproven KR owner window")
        day = self.scope.trading_date
        # The original helper deliberately fail-opens unsupported dates for
        # scheduling; only its complete recognized holiday config is admitted.
        if resolve_krx_trading_day_strict(day) != ("OPEN","KRX_HOLIDAY_CONFIG_FALLBACK"):
            raise ValueError("unverified or closed native KR calendar")
        exception = _known_exception(day)
        if exception is not None and (self.hours.regular_open != time.fromisoformat(exception["regular_open"])
                or self.hours.regular_close != time.fromisoformat(exception["regular_close"])
                or self.hours.source != exception["source"]):
            raise ValueError("KR regular hours contradict official exception")
        market_open = datetime.combine(day, self.hours.regular_open, KST)
        market_close = datetime.combine(day, self.hours.regular_close, KST)
        # Source scripts use AM 12:55, afternoon 13:00-15:10, Close to
        # 15:30. Do not implicitly extend an owner's authority into a gap.
        # The new explicit protection_day lane is independently owned in
        # the isolated runtime; it never admits BUY and spans the regular
        # day under its explicit owner cap, not an extension of AM or PM.
        # Preserve the native AM +5-second start offset on delayed opens.
        native_am = kr_am_policy(datetime.combine(day,time(9),KST)).target
        delay = native_am - datetime.combine(day,time(9),KST)
        start = market_open + delay if self.owner in ("am","protection_day") else max(market_open, datetime.combine(day,time(13) if self.owner=="afternoon" else time(15,10),KST))
        end_default = datetime.combine(day,time(12,55) if self.owner=="am" else time(15,10) if self.owner=="afternoon" else time(15,30),KST)
        end = min(self.owner_cap,end_default,market_close)
        if (self.entry_stop.astimezone(KST).date()!=day or self.owner_cap.astimezone(KST).date()!=day
                or start>=end):
            raise ValueError("empty or inconsistent KR window")
        object.__setattr__(self,"market_open",market_open)
        object.__setattr__(self,"market_close",market_close)
        object.__setattr__(self,"start",start)
        object.__setattr__(self,"hard_end",end)

    def allows(self,scope,lane,at):
        if (scope!=self.scope or not isinstance(lane,Lane) or not _aware(at)
                or not self.start<=at<self.hard_end):
            return False
        return lane is not Lane.ENTRY or (self.entry_enabled and at<self.entry_stop)


@dataclass(frozen=True)
class IsolatedKRSessionGate:
    window: KRSessionWindow
    clock: object

    def __post_init__(self):
        if not isinstance(self.window,KRSessionWindow) or not callable(self.clock):
            raise ValueError("isolated native KR session and clock required")

    def allows(self,scope,*,entry):
        return self.window.allows(scope,Lane.ENTRY if entry else Lane.PB1_PROTECTION,self.clock())

    def allows_item(self,item):
        if not isinstance(item,BoundDecisionInput):
            return False
        now=self.clock()
        if not (self.window.allows(item.event.scope,item.lane,now)
                and self.window.start<=item.event.source_at<=item.event.observed_at<=now
                and self.window.allows(item.event.scope,item.lane,item.event.observed_at)):
            return False
        if item.lane is not Lane.ENTRY:
            return True
        # The opening 30 bars must belong to the actual regular open, even
        # if the item was constructed through a legacy ungated producer.
        start=self.window.market_open
        opening=item.window.opening_bars
        if any(not start<=b.start<start+30*MINUTE for b in opening):
            return False
        if item.window.opening_complete and tuple(b.start for b in opening)!=tuple(start+i*MINUTE for i in range(30)):
            return False
        return all(start<=b.start and b.event.source_at<=item.event.source_at
                   and b.event.source_at<=b.event.observed_at<=now
                   for b in (*opening,*item.window.recent_bars))

    def prior_session_item(self,item):
        return (isinstance(item,BoundDecisionInput) and item.lane is Lane.ENTRY
                and item.event.scope==self.window.scope and self.window.owner=="afternoon"
                and self.window.allows(item.event.scope,item.lane,self.clock())
                and item.event.source_at<self.window.start)

    def quote(self,observation,workset):
        return tuple(i for i in bind_quote(observation,workset) if self.allows_item(i))

    def bar(self,completed,window,workset):
        if not isinstance(completed,CompletedBar) or not isinstance(window,BarWindow):
            raise ValueError("completed bar and window required")
        from .kr_opening_admission import native_opening_observation_reason
        # Collection keeps all native observations. Only a structurally
        # non-actionable immutable packet is excluded from the durable BUY
        # queue; UNKNOWN/partial proof remains visible to its normal policy.
        return tuple(i for i in bind_completed_bar(completed,window,workset)
                     if self.allows_item(i) and native_opening_observation_reason(i) is None)


def select_isolated_session_gate(us_session_gate,kr_session_gate):
    """Typed mutually exclusive gates. Legacy isolated callers remain intact."""
    if (us_session_gate is not None and not isinstance(us_session_gate,IsolatedUSSessionGate)
            or kr_session_gate is not None and not isinstance(kr_session_gate,IsolatedKRSessionGate)
            or us_session_gate is not None and kr_session_gate is not None):
        raise ValueError("one typed isolated market session required")
    return kr_session_gate if kr_session_gate is not None else us_session_gate


def session_fence_status(gate,kind):
    return f"{kind}_KR_SESSION_FENCED" if isinstance(gate,IsolatedKRSessionGate) else f"{kind}_US_SESSION_FENCED"


def advisory_fence_status(gate):
    return "KR_SESSION_ADVISORY_FENCED" if isinstance(gate,IsolatedKRSessionGate) else "US_SESSION_ADVISORY_FENCED"
