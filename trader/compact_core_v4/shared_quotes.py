"""S05: independent shared quote snapshot contract, no broker or DB adapter.

This cache serves immutable observations to independent consumers. Explicit
feed-generation ownership must be provided by the later native adapter. It does
not establish that source ownership, grant order permission or synthesize bid/ask.
"""
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from threading import RLock
from zoneinfo import ZoneInfo

from .decision_events import ClockSource, DecisionEvent, EventKind, Scope


def _aware(value):
    return isinstance(value, datetime) and value.tzinfo is not None and value.utcoffset() is not None


def _positive(value):
    return isinstance(value, Decimal) and value.is_finite() and value > 0


@dataclass(frozen=True)
class QuoteSnapshot:
    event: DecisionEvent
    last: Decimal | None = None
    bid: Decimal | None = None
    ask: Decimal | None = None
    native_cumulative_volume: Decimal | None = None
    native_weighted_average: Decimal | None = None

    def __post_init__(self):
        if not isinstance(self.event, DecisionEvent) or self.event.kind is not EventKind.QUOTE:
            raise ValueError("quote event required")
        for value in (self.last, self.bid, self.ask):
            if value is not None and not _positive(value):
                raise ValueError("quote values must be positive finite Decimal")
        if any(v is not None for v in (self.native_cumulative_volume, self.native_weighted_average)):
            if (self.event.scope.market != "KR" or self.event.source_id != "KR_WS_SHARED"
                    or self.event.clock_source is not ClockSource.NATIVE_EXCHANGE or self.last is None):
                raise ValueError("native KR trade provenance required")
            for value in (self.native_cumulative_volume, self.native_weighted_average):
                if value is not None and not _positive(value):
                    raise ValueError("native proof requires positive finite Decimal")
            if (self.native_cumulative_volume is not None and
                    self.native_cumulative_volume != self.native_cumulative_volume.to_integral_value()):
                raise ValueError("native cumulative share quantity must be integral")
        if self.bid is not None and self.ask is not None and self.bid > self.ask:
            raise ValueError("crossed quote")
        if all(v is None for v in (self.last, self.bid, self.ask)):
            raise ValueError("empty quote")

    @property
    def has_two_sided_quote(self) -> bool:
        return self.bid is not None and self.ask is not None


class SharedQuoteStore:
    """Scoped per-feed generation; no automatic fallback or freshness default.

    Generation changes must be explicit, monotonic, and authority-verified by the
    caller. A single lock covers in-process publish/read only; this is not a
    cross-process owner fence. Times are caller-supplied so that each existing
    strategy can preserve its policy; a quote can never be returned as fresh
    when its source or observation clock is in the future.
    """
    def __init__(self):
        self._lock = RLock()
        self._generation = {}
        self._seen_generations = {}
        self._quotes = {}
        # Native exchange and receive-proxy clocks are separate domains.
        # Native US timestamps commonly have only whole-second precision.
        self._us_exchange_watermark = {}

    def activate(self, scope: Scope, source_id: str, generation: str, term: int) -> bool:
        if not isinstance(scope, Scope) or not isinstance(source_id, str) or not source_id or not isinstance(generation, str) or not generation or type(term) is not int or term < 0:
            raise ValueError("invalid generation identity")
        key = (scope, source_id)
        with self._lock:
            prior = self._generation.get(key)
            if prior == (term, generation):
                return True
            if prior is not None and term <= prior[0]:
                return False
            if generation in self._seen_generations.get(key, set()):
                return False
            self._generation[key] = (term, generation)
            self._seen_generations.setdefault(key, set()).add(generation)
            # New source generation invalidates all old symbols, not other feeds/scopes.
            for quote_key in tuple(self._quotes):
                if quote_key[:2] == key:
                    del self._quotes[quote_key]
                    self._us_exchange_watermark.pop(quote_key,None)
            return True

    def publish(self, snapshot: QuoteSnapshot) -> bool:
        if not isinstance(snapshot, QuoteSnapshot):
            raise ValueError("quote snapshot required")
        event = snapshot.event
        source = (event.scope, event.source_id)
        key = (*source, event.symbol)
        with self._lock:
            generation = self._generation.get(source)
            if generation is None or generation[1] != event.generation:
                return False
            prior = self._quotes.get(key)
            if prior is not None:
                if snapshot == prior:
                    return True  # exact duplicate observation; no replacement
                if (event.sequence <= prior.event.sequence or event.observed_at < prior.event.observed_at):
                    return False
                mixed_us=(event.scope.market=="US" and event.source_id=="US_WS_COLLECTOR")
                if not mixed_us and event.source_at < prior.event.source_at:return False
            if event.scope.market=="US" and event.source_id=="US_WS_COLLECTOR" and event.clock_source is ClockSource.NATIVE_EXCHANGE:
                prior_native=self._us_exchange_watermark.get(key)
                if prior_native is not None and event.source_at<prior_native:return False
                self._us_exchange_watermark[key]=event.source_at
            self._quotes[key] = snapshot
            return True

    def read(self, scope: Scope, source_id: str, symbol: str, *, now: datetime,
             max_source_age: timedelta, max_observed_age: timedelta,
             require_two_sided: bool, require_exchange_clock: bool = False) -> QuoteSnapshot | None:
        if not _aware(now) or not isinstance(max_source_age, timedelta) or not isinstance(max_observed_age, timedelta) or min(max_source_age, max_observed_age) < timedelta(0):
            raise ValueError("explicit aware freshness bounds required")
        if type(require_two_sided) is not bool or type(require_exchange_clock) is not bool:
            raise ValueError("explicit quote requirement required")
        if not isinstance(scope, Scope) or not isinstance(source_id, str) or not source_id or not isinstance(symbol, str) or not symbol:
            raise ValueError("explicit quote scope and identity required")
        local = ZoneInfo("Asia/Seoul" if scope.market == "KR" else "America/New_York")
        if now.astimezone(local).date() != scope.trading_date:
            return None
        with self._lock:
            quote = self._quotes.get((scope, source_id, symbol))
            if quote is None:
                return None
            source_age = now - quote.event.source_at
            observed_age = now - quote.event.observed_at
            if not (timedelta(0) <= source_age <= max_source_age and timedelta(0) <= observed_age <= max_observed_age):
                return None
            if require_exchange_clock and quote.event.clock_source is not ClockSource.NATIVE_EXCHANGE:
                return None
            if require_two_sided and not quote.has_two_sided_quote:
                return None
            return quote
