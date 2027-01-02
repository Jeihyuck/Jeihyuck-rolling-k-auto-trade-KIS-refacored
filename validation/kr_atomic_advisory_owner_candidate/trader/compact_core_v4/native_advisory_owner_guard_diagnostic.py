"""Validation-only native ordinary KR advisory owner claim fence.
Exact cooperating local bridge and durable registry. No final order, source
authentication, mixed-version deployment, generic/urgent or recovery authority.
"""
import sqlalchemy as sa
from .decision_events import Lane
from .durable_ws_owner import IsolatedWSLeaseRegistry
from .ws_owner import ScopedWSOwner,WSOwner

class _NativeAdvisoryOwnerDenied(RuntimeError):
    def __init__(self,boundary,reason):
        self.boundary=boundary;self.reason=reason
        super().__init__("native advisory owner "+boundary+" "+reason)
    @property
    def status(self):
        return "NATIVE_DURABLE_OWNER_"+self.boundary.upper()+"_"+self.reason

class _NativeAdvisoryOwnerFixture:
    """Exact private fixture attached while the original ordinary bridge
    owns actual local+durable native source. Installs no DB schema or authority.
    """
    def __init__(self,bridge):
        from .native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
        from .kr_session_runtime import IsolatedKRSessionRuntime
        if type(bridge) is not IsolatedNativeQuoteRuntimeBridge or type(bridge._runtime) is not IsolatedKRSessionRuntime:
            raise ValueError("exact isolated KR native bridge required")
        rt=bridge._runtime;sup=bridge._supervisor;reg=sup.registry;owner=sup.owner;gate=sup.gate
        if (type(reg) is not IsolatedWSLeaseRegistry or type(owner) is not WSOwner or type(gate) is not ScopedWSOwner
                or rt._scope.market!="KR" or owner.scope!=rt._scope
                or reg.engine is not rt._gateway.engine or reg.engine is not rt._inbox.engine
                or reg.engine.dialect.name!="postgresql" or reg.engine.url.host!="127.0.0.1"
                or reg.engine.url.database!="cc_v4_isolated"):
            raise ValueError("exact private original native lease")
        self.bridge=bridge;self.rt=rt;self.inbox=rt._inbox;self.sup=sup;self.reg=reg
        self.owner=owner;self.gate=gate;self.token=reg.token(owner);self.key=reg.key(owner.scope)
        self.fingerprint=reg._fingerprint(sup.credential_fingerprint)
        if not self._local() or not reg.is_current(owner,credential_fingerprint=self.fingerprint):
            raise ValueError("fixture requires existing exact current owner")
    def _local(self):
        # No coordinator, driver or supervisor guard inside a lane/registry
        # transaction: original stop can hold those guards while waiting for
        # registry row updates. The original short gate check is local only.
        b,s=self.bridge,self.sup
        return (b._supervisor is s and b._runtime is self.rt and self.rt._inbox is self.inbox
            and s.registry is self.reg and s.gate is self.gate and s.owner is self.owner
            and s.credential_fingerprint==self.fingerprint and s._running is True
            and s._claimed is True and s._terminated is not True
            and self.gate.is_current(self.owner))
    def verify_runtime(self,rt,lane,term):
        return rt is self.rt and lane is Lane.PB1_PROTECTION and type(term) is int and term==rt._writer_term
    def lock_current(self,c,inbox,scope,lane,term,*,boundary):
        if (inbox is not self.inbox or scope!=self.owner.scope or
                not self.verify_runtime(self.rt,lane,term) or boundary not in ("claim","finish")
                or c.engine is not self.reg.engine or c.dialect.name!="postgresql" or not c.in_transaction()):
            raise _NativeAdvisoryOwnerDenied(boundary,"FENCED")
        if not self._local():raise _NativeAdvisoryOwnerDenied(boundary,"FENCED")
        # Work-bearing original lane already locked. Same credential→owner
        # order as original registry. SHARE (not KEY SHARE) conflicts with
        # original UPDATE; NOWAIT makes busy a typed denial with full txn
        # rollback in original caller. No registry lock held waiting for lane
        # and no physical source or policy callback under these locks.
        try:
            cred=self.reg.credentials
            current=c.execute(sa.select(cred.c.token).where(cred.c.fingerprint==self.fingerprint)
                .with_for_update(read=True,nowait=True)).one_or_none()
            if current is None or current[0]!=self.token:raise _NativeAdvisoryOwnerDenied(boundary,"FENCED")
            o=self.reg.owners
            row=c.execute(sa.select(o.c.active,o.c.term,o.c.token,o.c.credential_fingerprint).where(o.c.key==self.key)
                .with_for_update(read=True,nowait=True)).one_or_none()
            if row is None or tuple(row)!=(True,self.owner.term,self.token,self.fingerprint):
                raise _NativeAdvisoryOwnerDenied(boundary,"FENCED")
        except sa.exc.DBAPIError as exc:
            if getattr(exc.orig,"pgcode",None)=="55P03":
                raise _NativeAdvisoryOwnerDenied(boundary,"BUSY") from None
            raise
        if not self._local():raise _NativeAdvisoryOwnerDenied(boundary,"FENCED")
