"""One scoped isolated native feed binding; no price or order authority."""
from threading import RLock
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
