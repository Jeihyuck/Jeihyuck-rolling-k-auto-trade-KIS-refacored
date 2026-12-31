"""S06: independent bounded decision-lane inboxes, no order authority.

Only in-process advisory decision work. Durable event/claim storage and explicit
native policy adapters are separate integration gates. In particular, consumer
acknowledgement is not broker ACK or permission to send an order.
"""
from collections import OrderedDict, deque
from dataclasses import dataclass
from threading import Lock
from uuid import uuid4

from .decision_events import DecisionWakeup, Lane, Scope


def _identity(wakeup):
    e = wakeup.event
    return (e.scope, e.symbol, e.kind, e.source_id, e.generation, e.sequence)


@dataclass(frozen=True)
class DecisionClaim:
    lane: Lane
    token: str
    wakeup: DecisionWakeup


class DecisionInbox:
    """One lane, independent lock/backpressure/retry; explicit completion.

    No implicit time expiration or event loss. Once a bounded exact-replay
    history is evicted, deduplication is no longer guaranteed. Durable execution
    reservation and order idempotency must remain independently enforced.
    """
    def __init__(self, scope: Scope, lane: Lane, *, capacity: int, replay_history: int):
        if not isinstance(scope, Scope) or not isinstance(lane, Lane) or any(type(n) is not int or n < 1 for n in (capacity, replay_history)):
            raise ValueError("explicit scope, lane and positive capacity required")
        self._scope, self._lane, self._capacity, self._history = scope, lane, capacity, replay_history
        self._lock = Lock()
        self._queue = deque()
        self._pending = {}
        self._done = OrderedDict()
        self._claim = None

    def offer(self, wakeup: DecisionWakeup) -> str:
        if not isinstance(wakeup, DecisionWakeup) or wakeup.lane is not self._lane or wakeup.event.scope != self._scope:
            return "SCOPE_REJECTED"
        key = _identity(wakeup)
        with self._lock:
            old = self._pending.get(key, self._done.get(key))
            if old is not None:
                return "DUPLICATE" if old == wakeup else "IDENTITY_CONFLICT"
            if len(self._pending) >= self._capacity:
                return "BACKPRESSURE"  # caller retains evidence, retries; never drop silently
            self._pending[key] = wakeup
            self._queue.append(key)
            return "QUEUED"

    def claim_next(self) -> DecisionClaim | None:
        with self._lock:
            if self._claim is not None or not self._queue:
                return None
            item = self._pending[self._queue.popleft()]
            self._claim = DecisionClaim(self._lane, uuid4().hex, item)
            return self._claim

    def complete(self, claim: DecisionClaim) -> bool:
        with self._lock:
            if self._claim is None or claim != self._claim:
                return False
            key = _identity(claim.wakeup)
            self._done[key] = self._pending.pop(key)
            while len(self._done) > self._history:
                self._done.popitem(last=False)
            self._claim = None
            return True

    def retry(self, claim: DecisionClaim) -> bool:
        with self._lock:
            if self._claim is None or claim != self._claim:
                return False
            self._queue.appendleft(_identity(claim.wakeup))
            self._claim = None
            return True

    def pending_count(self) -> int:
        with self._lock:
            return len(self._pending)


class DecisionInboxes:
    """One separately bounded inbox for each advisory decision lane."""
    def __init__(self, scope: Scope, *, protection_capacity: int,
                 entry_capacity: int, replay_history: int):
        self.pb1_protection = DecisionInbox(scope, Lane.PB1_PROTECTION, capacity=protection_capacity, replay_history=replay_history)
        self.infinite_protection = DecisionInbox(scope, Lane.INFINITE_PROTECTION, capacity=protection_capacity, replay_history=replay_history)
        self.entry_evaluation = DecisionInbox(scope, Lane.ENTRY, capacity=entry_capacity, replay_history=replay_history)

    def offer(self, wakeup: DecisionWakeup) -> str:
        if not isinstance(wakeup, DecisionWakeup):
            return "SCOPE_REJECTED"
        lane = wakeup.lane
        if lane is Lane.PB1_PROTECTION:
            return self.pb1_protection.offer(wakeup)
        if lane is Lane.INFINITE_PROTECTION:
            return self.infinite_protection.offer(wakeup)
        if lane is Lane.ENTRY:
            return self.entry_evaluation.offer(wakeup)
        return "SCOPE_REJECTED"
