"""S04/S05: immutable read-only input and independent decision wakeups.

A wakeup is deliberately not an order intent/permission. Existing strategy,
quote validity, account authority, reservation and execution checks belong to
later adapters. This module performs no I/O and cannot reach a broker/DB.
"""
from dataclasses import dataclass
from datetime import date, datetime
from enum import Enum
from zoneinfo import ZoneInfo


class EventKind(str, Enum):
    QUOTE = "QUOTE"
    MINUTE_COMPLETED = "MINUTE_COMPLETED"


class ClockSource(str, Enum):
    NATIVE_EXCHANGE = "NATIVE_EXCHANGE"
    LOCAL_RECEIPT_PROXY = "LOCAL_RECEIPT_PROXY"


class Lane(str, Enum):
    PB1_PROTECTION = "PB1_PROTECTION"
    INFINITE_PROTECTION = "INFINITE_PROTECTION"
    ENTRY = "ENTRY"


@dataclass(frozen=True)
class Scope:
    market: str
    account: str
    trading_date: date
    epoch: str

    def __post_init__(self):
        if self.market not in {"KR", "US"} or not isinstance(self.account, str) or not self.account or not isinstance(self.epoch, str) or not self.epoch:
            raise ValueError("unproven market/account/epoch")
        if type(self.trading_date) is not date:
            raise ValueError("invalid trading date")


@dataclass(frozen=True)
class DecisionEvent:
    scope: Scope
    symbol: str
    kind: EventKind
    source_id: str
    generation: str
    sequence: int
    source_at: datetime
    observed_at: datetime
    clock_source: ClockSource = ClockSource.NATIVE_EXCHANGE

    def __post_init__(self):
        if not isinstance(self.scope, Scope) or any(not isinstance(value, str) or not value for value in (self.symbol, self.source_id, self.generation)):
            raise ValueError("unproven event identity")
        if not isinstance(self.kind, EventKind) or type(self.sequence) is not int or self.sequence < 0:
            raise ValueError("invalid event kind or sequence")
        for clock in (self.source_at, self.observed_at):
            if not isinstance(clock, datetime) or clock.tzinfo is None or clock.utcoffset() is None:
                raise ValueError("timezone-aware clock required")
        if not isinstance(self.clock_source, ClockSource):
            raise ValueError("explicit clock provenance required")
        if self.clock_source is ClockSource.LOCAL_RECEIPT_PROXY and (self.kind is not EventKind.QUOTE or self.source_at != self.observed_at):
            raise ValueError("receipt proxy cannot stand for a completed bar or a different source clock")
        if self.source_at > self.observed_at:
            raise ValueError("source clock after observation")
        local = ZoneInfo("Asia/Seoul" if self.scope.market == "KR" else "America/New_York")
        if self.source_at.astimezone(local).date() != self.scope.trading_date:
            raise ValueError("source clock outside trading date")


@dataclass(frozen=True)
class DecisionWorkset:
    scope: Scope
    pb1_holdings: frozenset[str]
    infinite_holdings: frozenset[str]
    observation_candidates: frozenset[str]
    entry_candidates: frozenset[str] = frozenset()
    infinite_entry_candidates: frozenset[str] = frozenset()

    def __post_init__(self):
        if not isinstance(self.scope, Scope):
            raise ValueError("unproven workset scope")
        for values in (self.pb1_holdings, self.infinite_holdings, self.observation_candidates, self.entry_candidates,self.infinite_entry_candidates):
            if not isinstance(values, frozenset) or any(not isinstance(v, str) or not v for v in values):
                raise ValueError("workset must be an immutable set of symbols")
        if not self.entry_candidates <= self.observation_candidates:
            raise ValueError("entry candidate missing from frozen observation set")
        if self.pb1_holdings & self.infinite_holdings:
            raise ValueError("ambiguous strategy ownership")
        dedicated=frozenset({"122630"} if self.scope.market=="KR" else {"TQQQ"})
        if not self.infinite_entry_candidates<=dedicated or self.infinite_entry_candidates&(self.pb1_holdings|self.entry_candidates):
            raise ValueError("independent strategy entry candidate conflicts with PB1")


@dataclass(frozen=True)
class DecisionWakeup:
    lane: Lane
    event: DecisionEvent


def route_event(event: DecisionEvent, workset: DecisionWorkset) -> tuple[DecisionWakeup, ...]:
    """Route same-scope events, never await another lane or authorize orders.

    A price event wakes only the owning protective evaluator; a completed
    minute wakes only a candidate evaluator in the explicitly eligible
    subset; observation-only candidates are collected separately. A decision adapter must independently enforce existing
    strategy and Risk-Off, source freshness, event dedupe, and order guards.
    No coalescing, inferred executions, candidate expansion or policy changes.
    """
    if event.scope != workset.scope:
        return ()
    if event.kind is EventKind.QUOTE:
        if event.symbol in workset.pb1_holdings:
            return (DecisionWakeup(Lane.PB1_PROTECTION, event),)
        if event.symbol in workset.infinite_holdings|workset.infinite_entry_candidates:
            return (DecisionWakeup(Lane.INFINITE_PROTECTION, event),)
    elif event.kind is EventKind.MINUTE_COMPLETED:
        if event.symbol in workset.entry_candidates:
            return (DecisionWakeup(Lane.ENTRY, event),)
    return ()


@dataclass(frozen=True)
class ReplayPlan:
    pb1_protection: tuple[DecisionWakeup, ...]
    infinite_protection: tuple[DecisionWakeup, ...]
    entry_evaluation: tuple[DecisionWakeup, ...]


def plan_replay(events, workset: DecisionWorkset) -> ReplayPlan:
    """Offline integration entry point: split a finite input into independent lanes.

    This preserves event order and does not execute evaluators or submit orders.
    A later runtime supplies independently scheduled consumers and durable dedupe.
    """
    lanes = {lane: [] for lane in Lane}
    for event in events:
        for wakeup in route_event(event, workset):
            lanes[wakeup.lane].append(wakeup)
    return ReplayPlan(tuple(lanes[Lane.PB1_PROTECTION]), tuple(lanes[Lane.INFINITE_PROTECTION]), tuple(lanes[Lane.ENTRY]))
