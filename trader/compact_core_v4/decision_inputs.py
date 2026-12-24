"""S05/S06 integration: attach immutable source data to independent wakeups.

The queued event never substitutes a later mutable quote/bar for its source.
This is advisory evaluation evidence, not a trading strategy or order permit.
A consumer must revalidate freshness and current sellable quantity at execution.
"""
from dataclasses import dataclass

from .completed_bars import BarWindow, CompletedBar
from .decision_events import DecisionWakeup, DecisionWorkset, EventKind, Lane, route_event
from .shared_quotes import QuoteSnapshot


@dataclass(frozen=True)
class BoundDecisionInput(DecisionWakeup):
    quote: QuoteSnapshot | None = None
    bar: CompletedBar | None = None
    window: BarWindow | None = None

    def __post_init__(self):
        if self.event.kind is EventKind.QUOTE:
            if (self.lane not in (Lane.PB1_PROTECTION, Lane.INFINITE_PROTECTION)
                    or not isinstance(self.quote, QuoteSnapshot) or self.quote.event != self.event
                    or self.bar is not None or self.window is not None):
                raise ValueError("quote decision input identity mismatch")
        elif self.event.kind is EventKind.MINUTE_COMPLETED:
            if (self.lane is not Lane.ENTRY or self.quote is not None
                    or not isinstance(self.bar, CompletedBar) or self.bar.event != self.event
                    or not isinstance(self.window, BarWindow) or not self.window.recent_bars
                    or self.window.recent_bars[-1] != self.bar):
                raise ValueError("bar decision input identity mismatch")
            if (not isinstance(self.window.opening_bars, tuple) or not isinstance(self.window.recent_bars, tuple)
                    or len(self.window.opening_bars) > 30 or self.window.count < len(self.window.recent_bars)
                    or self.window.opening_complete != (len(self.window.opening_bars) == 30)):
                raise ValueError("invalid immutable window")
            identity = (self.event.scope, self.event.symbol, self.event.source_id, self.event.generation)
            for bar in (*self.window.opening_bars, *self.window.recent_bars):
                if not isinstance(bar, CompletedBar):
                    raise ValueError("invalid window bar")
                e = bar.event
                if (e.scope, e.symbol, e.source_id, e.generation) != identity:
                    raise ValueError("mixed window scope or generation")
        else:
            raise ValueError("unknown input event")


def bind_quote(quote: QuoteSnapshot, workset: DecisionWorkset) -> tuple[BoundDecisionInput, ...]:
    """Use the exact immutable quote observation from the producer, not a later lookup."""
    if not isinstance(quote, QuoteSnapshot):
        raise ValueError("quote snapshot required")
    return tuple(BoundDecisionInput(w.lane, w.event, quote=quote) for w in route_event(quote.event, workset))


def bind_completed_bar(bar: CompletedBar, window: BarWindow, workset: DecisionWorkset) -> tuple[BoundDecisionInput, ...]:
    """Retain the exact bounded read-only window. Incomplete data remains explicit."""
    if not isinstance(bar, CompletedBar) or not isinstance(window, BarWindow):
        raise ValueError("completed bar and window required")
    return tuple(BoundDecisionInput(w.lane, w.event, bar=bar, window=window) for w in route_event(bar.event, workset))
