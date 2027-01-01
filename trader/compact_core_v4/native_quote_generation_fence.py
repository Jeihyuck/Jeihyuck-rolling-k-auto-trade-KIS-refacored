"""One scoped isolated native feed binding; no price or order authority."""
from threading import RLock
from datetime import datetime
from hashlib import sha256
from .decision_payload import _dump
import sqlalchemy as sa
from .decision_payload import decode,event_identity
from .decision_events import Scope,EventKind
from .ws_owner import ScopedWSOwner,WSOwner


class NativeGenerationExpired(RuntimeError):
    """Roll back uncommitted advisory economics after a source fault."""


class NativeQuoteGenerationFence:
    def __init__(self,scope):
        if not isinstance(scope,Scope):raise ValueError("explicit scope required")
        self.scope=scope
        self._bound=None
        self._guard=RLock()

    def bind(self,gate,owner):
        if not isinstance(gate,ScopedWSOwner) or not isinstance(owner,WSOwner) or owner.scope!=self.scope:
            return False
        with self._guard:
            if not gate.is_current(owner):return False
            if self._bound is not None:
                old_gate,old_owner=self._bound
                if old_gate is gate and old_owner==owner:return True
                if owner.term<=old_owner.term or owner.generation==old_owner.generation or old_gate.is_current(old_owner):
                    return False
            self._bound=(gate,owner)
            return True

    def applies(self,event):
        return event.kind is EventKind.QUOTE and event.source_id in ("KR_WS_SHARED","US_WS_COLLECTOR")

    def current(self,event):
        # Other source/entry routes keep their own existing verification.
        if not self.applies(event):return True
        with self._guard:
            if self._bound is None:return False
            gate,owner=self._bound
            return event.scope==self.scope and gate.is_event_current(owner,event)

    def prepared_us_pb1_coverage_current(self, events):
        """Existing prepared coverage only; exact local generation and known loss."""
        if self.scope.market!="US" or type(events) is not tuple:return False
        if not events:return True # existing verified empty ordinary roster
        with self._guard:
            if self._bound is None:return False
            gate,owner=self._bound
            return gate._us_pb1_coverage_events_current(owner,events)

    def read_bound_observation(self,gate,owner,symbol,**freshness):
        """Read exact current native source for an independent observer.

        Matching generation/sequence alone cannot prove a packet was from
        this runtime's bound publisher. No broker or order authority.
        """
        with self._guard:
            if (self._bound is None or self._bound[0] is not gate
                    or self._bound[1]!=owner or owner.scope!=self.scope):
                return None
            quote=gate.read(self.scope,symbol,**freshness)
            return quote if quote is not None and self.current(quote.event) else None

    @staticmethod
    def deadline_digest(event_id,event_digest,action_key,attempt_id,deadline):
        return sha256(_dump([event_id,event_digest,action_key,attempt_id,deadline]).encode()).hexdigest()

    def linked_item(self,conn,outcomes,events,*,identity,attempt_id,symbol):
        """Exact indexed reservation-to-advisory proof, not a cache-wide scan."""
        row=conn.execute(sa.select(events.c.identity,events.c.payload,events.c.digest,events.c.symbol,
            outcomes.c.native_quote_deadline,outcomes.c.native_quote_deadline_digest).select_from(outcomes.join(events,events.c.identity==outcomes.c.identity)).where(
            outcomes.c.attempt_id==attempt_id,outcomes.c.action_key==identity.action_key,
            events.c.state=="DONE",events.c.digest==outcomes.c.digest,events.c.symbol==symbol)).mappings().one_or_none()
        if row is None:return None
        try:
            item=decode(row["payload"],row["digest"])
            if item.event.scope!=self.scope or item.event.symbol!=symbol or event_identity(item)!=row["identity"]:return None
            if self.applies(item.event) or row["native_quote_deadline"] is not None:
                expected=self.deadline_digest(row["identity"],row["digest"],identity.action_key,attempt_id,row["native_quote_deadline"])
                if row["native_quote_deadline_digest"]!=expected:return None
            deadline=datetime.fromisoformat(row["native_quote_deadline"]) if row["native_quote_deadline"] is not None else None
            return item,deadline
        except (ValueError,TypeError,KeyError):return None

    def linked_current(self,proof,now):
        if proof is None:return False
        item,deadline=proof
        if not self.applies(item.event) and deadline is None:return True
        return (isinstance(deadline,datetime) and deadline.tzinfo is not None and deadline.utcoffset() is not None
                and isinstance(now,datetime) and now.tzinfo is not None and now.utcoffset() is not None
                and item.event.observed_at<=now<=deadline and self.current(item.event))
