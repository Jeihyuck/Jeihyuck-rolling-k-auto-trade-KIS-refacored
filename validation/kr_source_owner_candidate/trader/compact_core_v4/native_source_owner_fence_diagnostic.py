"""Private disposable source ownership sample. Not authentication, no lock
across physical source, no final order or mixed-version entitlement."""
import sqlalchemy as sa

from .durable_ws_owner import IsolatedWSLeaseRegistry
from .ws_owner import WSOwner,ScopedWSOwner

_NEW=object()
_BOUNDARIES=frozenset(("startup","minute_before_read","minute_after_read","minute_before_apply","minute_before_offer",
    "minute_before_claim","minute_before_evaluate","balance_before_poll","balance_before_read","balance_after_read","balance_before_hints"))

class _SourceOwnerFenceFixture:
    """Explicit KR selected isolated diagnostic; ordinary callers unchanged."""
    def __init__(self,driver):
        from .isolated_kr_session_driver import IsolatedKRSessionDriver
        if (type(driver) is not IsolatedKRSessionDriver or driver._rt._scope.market!="KR"
                or driver._minute_entry is None and driver._balance_cadence is None):
            raise ValueError("exact selected KR source driver")
        sup=driver._bridge._supervisor;reg=sup.registry;owner=sup.owner;gate=sup.gate
        if (type(reg) is not IsolatedWSLeaseRegistry or type(owner) is not WSOwner or type(gate) is not ScopedWSOwner
                or reg.engine is not driver._rt._gateway.engine or reg.engine.dialect.name!="postgresql"
                or reg.engine.url.host!="127.0.0.1" or reg.engine.url.database!="cc_v4_isolated"
                or owner.scope!=driver._rt._scope
                or driver._coordinator.registry is not reg or driver._coordinator.gate is not gate):
            raise ValueError("exact private source registry")
        self.driver=driver;self.bridge=driver._bridge;self.co=driver._coordinator
        self.sup=sup;self.reg=reg;self.gate=gate;self.owner=owner
        self.fingerprint=reg._fingerprint(sup.credential_fingerprint)
        self.token=reg.token(owner);self.key=reg.key(owner.scope)
        if self._local(starting=True) is not _NEW:raise ValueError("source fixture requires original NEW driver")
    def _local(self,*,starting):
        d=self.driver;co=self.co;sup=self.sup
        # Sequential short snapshots; none is held during DB or source.
        with d._guard:
            if d._stop.is_set() or d._bridge is not self.bridge or d._coordinator is not co:return None
            token=d._driver_token
            if starting:
                if d._state!="NEW" or token is not None:return None
                sample=_NEW
            else:
                if d._state!="ACTIVE_THREADS" or token is None:return None
                sample=token
        with co._lock:
            if (co.bridge is not self.bridge or co.supervisor is not sup or co.registry is not self.reg
                    or co.gate is not self.gate or co._driver_token is not token):return None
        if (self.bridge._supervisor is not sup or sup.registry is not self.reg or sup.gate is not self.gate
                or sup.owner is not self.owner or sup.credential_fingerprint!=self.fingerprint
                or sup._running is not True or sup._claimed is not True or sup._terminated is True
                or d._rt._scope!=self.owner.scope or not self.gate.is_current(self.owner)
                or not d._native_active()):return None
        return sample
    def _read(self):
        # Exact same durable identity predicates as existing is_current,
        # combined in one fresh statement (no split owner/credential read).
        o,c=self.reg.owners,self.reg.credentials
        stmt=sa.select(o.c.key).select_from(o.join(c,sa.and_(
            c.c.fingerprint==o.c.credential_fingerprint,c.c.token==o.c.token))).where(
            o.c.key==self.key,o.c.active.is_(True),o.c.term==self.owner.term,
            o.c.token==self.token,o.c.credential_fingerprint==self.fingerprint,
            c.c.fingerprint==self.fingerprint,c.c.token==self.token)
        with self.reg.engine.connect() as db:return db.execute(stmt).scalar_one_or_none()==self.key
    def current(self,driver,boundary,*,starting=False):
        if driver is not self.driver or type(boundary) is not str or boundary not in _BOUNDARIES or (boundary=="startup") is not starting:return False
        before=self._local(starting=starting)
        if before is None:return False
        try:current=self._read()
        except (sa.exc.SQLAlchemyError,OSError,RuntimeError,ValueError,TypeError):return False
        return current and self._local(starting=starting) is before
