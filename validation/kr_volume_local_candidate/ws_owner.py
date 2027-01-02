"""One isolated, explicit WS owner per account/date/epoch and source.

PREP scanning cannot acquire the publisher, even if subscription is enabled.
The read-only supervisor supplies independently verified owner/generation and
native subscription evidence; this in-process contract does not authenticate
a PID, API key, broker ACK or cross-process lock. No broker or order I/O.
"""
from dataclasses import dataclass
from enum import Enum
from threading import RLock

from .decision_events import Scope, DecisionEvent, EventKind
from .native_quote_adapter import adapt_native_quote
from .shared_quotes import SharedQuoteStore, QuoteSnapshot


class WSPhase(str, Enum):
    PREP_SCAN = "PREP_SCAN"
    OPENING_OBSERVER = "OPENING_OBSERVER"
    TRADE_AM = "TRADE_AM"
    TRADE_PM = "TRADE_PM"


@dataclass(frozen=True)
class WSOwner:
    scope: Scope
    owner_id: str
    generation: str
    term: int

    def __post_init__(self):
        if (not isinstance(self.scope, Scope)
                or any(not isinstance(x, str) or not x for x in (self.owner_id, self.generation))
                or type(self.term) is not int or self.term < 1):
            raise ValueError("explicit owner and monotonically increasing term required")

    @property
    def source_id(self):
        return "KR_WS_SHARED" if self.scope.market == "KR" else "US_WS_COLLECTOR"


@dataclass(frozen=True)
class _KRNativeVolumeObservation:
    # Local accepted-source evidence only. Prior max is not a fresh quote,
    # a correction witness, broker authentication or order authority.
    owner: WSOwner
    quote: QuoteSnapshot
    prior_high: QuoteSnapshot|None
    high: QuoteSnapshot|None

    @property
    def state(self):
        v=self.quote.native_cumulative_volume
        if v is None:return "CURRENT_VOLUME_UNPROVEN"
        if self.prior_high is None:return "NO_COMPARABLE_PRIOR"
        return ("KNOWN_REGRESSION" if v<self.prior_high.native_cumulative_volume
                else "NOT_LOWER_THAN_RETAINED_HIGH")


class ScopedWSOwner:
    """Single coordinator for isolated read paths; caller verifies native identity.

    AM/PM reuse keeps the same verified owner. A disconnected generation is
    retired, never resurrected; a replacement requires a newer term and new
    generation. A positive native ACK for the same symbol/exchange is required
    before any observation. Requests alone are not ACKs.
    """
    def __init__(self):
        self._lock = RLock()
        self._active = {}
        self._last_term = {}
        self._seen = {}
        self._acks = {}
        self._awaiting_trade = {}
        self._sequence_floor = {}
        self._sequence_ceiling = {}
        self._quotes = SharedQuoteStore()
        self._kr_volume = {}

    def acquire(self, owner: WSOwner, *, phase: WSPhase, subscriber_enabled: bool,
                native_network_allowed: bool, verified_owner: bool) -> bool:
        if (not isinstance(owner, WSOwner) or not isinstance(phase, WSPhase)
                or any(type(x) is not bool for x in
                       (subscriber_enabled, native_network_allowed, verified_owner))):
            raise ValueError("explicit owner and eligibility required")
        if phase is WSPhase.PREP_SCAN or not all((subscriber_enabled, native_network_allowed, verified_owner)):
            return False
        scope = owner.scope
        with self._lock:
            current = self._active.get(scope)
            if current is not None:
                return current == owner
            if owner.term <= self._last_term.get(scope, 0) or owner.generation in self._seen.get(scope, set()):
                return False
            if not self._quotes.activate(scope, owner.source_id, owner.generation, owner.term):
                return False
            self._active[scope] = owner
            self._last_term[scope] = owner.term
            self._seen.setdefault(scope, set()).add(owner.generation)
            self._acks[scope] = {}
            self._awaiting_trade[scope] = set()
            self._sequence_floor[scope] = {}
            self._sequence_ceiling[scope] = {}
            if scope.market=="KR":self._kr_volume[scope]={}
            return True

    def is_current(self, owner: WSOwner) -> bool:
        if not isinstance(owner,WSOwner):return False
        with self._lock:
            return self._active.get(owner.scope)==owner

    def acknowledge(self, owner: WSOwner, symbol: str, *, exchange: str | None,
                    native_ack_verified: bool) -> bool:
        if not isinstance(owner, WSOwner) or not isinstance(symbol, str) or not symbol or type(native_ack_verified) is not bool:
            raise ValueError("explicit subscription identity required")
        if (not native_ack_verified or (owner.scope.market == "US" and
                (not isinstance(exchange, str) or not exchange)) or
                (owner.scope.market == "KR" and exchange is not None)):
            return False
        with self._lock:
            if self._active.get(owner.scope) != owner:
                return False
            acks = self._acks[owner.scope]
            if symbol in acks:
                return acks[symbol] == exchange
            acks[symbol] = exchange
            return True

    def revoke_subscription(self, owner: WSOwner, symbol: str) -> bool:
        """Fence one rejected symbol but retain its old sequence/time watermark."""
        with self._lock:
            if self._active.get(owner.scope)!=owner:
                return False
            self._acks[owner.scope].pop(symbol,None)
            self._awaiting_trade[owner.scope].add(symbol)
            self._sequence_floor[owner.scope].pop(symbol,None)
            self._sequence_ceiling[owner.scope].pop(symbol,None)
            return True

    def publish_native(self, owner: WSOwner, symbol: str, row, *, local_sequence: int):
        return self.publish_native_snapshot(owner, symbol, row, local_sequence=local_sequence) is not None

    def publish_native_snapshot(self, owner: WSOwner, symbol: str, row, *, local_sequence: int):
        """Return the exact accepted immutable observation, not a later cache read."""
        with self._lock:
            if self._active.get(owner.scope) != owner or symbol not in self._acks[owner.scope]:
                return None
            quote = adapt_native_quote(row, scope=owner.scope, symbol=symbol,
                                       expected_generation=owner.generation, local_sequence=local_sequence,
                                       expected_exchange=self._acks[owner.scope][symbol])
            if quote is None or not self._quotes.publish(quote):
                return None
            self._sequence_floor[owner.scope].setdefault(symbol,quote.event.sequence)
            self._sequence_ceiling[owner.scope][symbol]=quote.event.sequence
            self._awaiting_trade[owner.scope].discard(symbol)
            if owner.scope.market=="KR":
                # Only AFTER exact current native packet acceptance, under
                # this same owner lock. Invalid volume cannot clear a prior.
                rows=self._kr_volume[owner.scope]
                before=rows.get(symbol)
                # SharedQuoteStore accepts exact equal replay without
                # replacing its stored object. Keep that prior witness.
                if before is not None and before.quote==quote:return quote
                prior=before.high if before is not None else None
                high=prior
                if (quote.native_cumulative_volume is not None and
                        (prior is None or quote.native_cumulative_volume>prior.native_cumulative_volume)):
                    high=quote
                rows[symbol]=_KRNativeVolumeObservation(owner,quote,prior,high)
            return quote

    def is_event_current(self,owner:WSOwner,event:DecisionEvent)->bool:
        """Local generation/subscription fence; not order authority or a freshness claim."""
        if not isinstance(owner,WSOwner) or not isinstance(event,DecisionEvent):return False
        with self._lock:
            if self._active.get(owner.scope)!=owner or event.scope!=owner.scope or event.kind is not EventKind.QUOTE or event.source_id!=owner.source_id or event.generation!=owner.generation:
                return False
            floor=self._sequence_floor[owner.scope].get(event.symbol)
            return (floor is not None and floor<=event.sequence<=self._sequence_ceiling[owner.scope][event.symbol] and event.symbol in self._acks[owner.scope]
                    and event.symbol not in self._awaiting_trade[owner.scope])

    def read(self, scope: Scope, symbol: str, **freshness):
        with self._lock:
            current = self._active.get(scope)
            if current is None or symbol not in self._acks[scope] or symbol in self._awaiting_trade[scope]:
                return None
            return self._quotes.read(scope, current.source_id, symbol, **freshness)

    def _read_kr_volume_observation(self,owner:WSOwner,symbol:str,**freshness):
        # Private diagnostic read; never accepted as caller execution proof.
        if type(owner) is not WSOwner or owner.scope.market!="KR":return None
        with self._lock:
            if self._active.get(owner.scope)!=owner:return None
            q=self.read(owner.scope,symbol,**freshness)
            if q is None:return None
            witness=self._kr_volume[owner.scope].get(symbol)
            if (witness is None or witness.owner!=owner or witness.quote is not q
                    or not self.is_event_current(owner,q.event)):return None
            return witness

    def retire(self, owner: WSOwner, *, verified_disconnect: bool) -> bool:
        if not isinstance(owner, WSOwner) or type(verified_disconnect) is not bool:
            raise ValueError("explicit disconnect evidence required")
        return self.quarantine(owner) if verified_disconnect else False

    def quarantine(self, owner: WSOwner) -> bool:
        """Fence local consumption on feed fault; NOT proof of durable owner stop."""
        if not isinstance(owner, WSOwner):
            raise ValueError("explicit owner required")
        with self._lock:
            if self._active.get(owner.scope) != owner:
                return False
            del self._active[owner.scope]
            del self._acks[owner.scope]
            del self._awaiting_trade[owner.scope]
            del self._sequence_floor[owner.scope]
            del self._sequence_ceiling[owner.scope]
            self._kr_volume.pop(owner.scope,None)
            # Quotes are inaccessible immediately; next generation invalidates
            # them at activation. No read can race retirement inside this gate.
            return True
