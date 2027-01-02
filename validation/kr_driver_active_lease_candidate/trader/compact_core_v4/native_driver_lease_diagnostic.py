"""Disposable selected native driver-active marker and exact local join/close
proof. This is fixture consistency, not broker/process auth or mixed-version
production permission. No event/order schema or TTL recovery.
"""
from threading import Lock,Thread
from uuid import uuid4
import sqlalchemy as sa
from .durable_ws_owner import IsolatedWSLeaseRegistry
from .isolated_ws_supervisor import FixtureNativeSocket

class _NativeDriverLeaseFixture:
    def __init__(self,driver):
        from .isolated_kr_session_driver import IsolatedKRSessionDriver
        if type(driver) is not IsolatedKRSessionDriver or driver._state!="NEW" or driver._driver_token is not None:
            raise ValueError("exact selected NEW isolated KR driver")
        b=driver._bridge;sup=b._supervisor;reg=sup.registry;engine=reg.engine
        if (type(reg) is not IsolatedWSLeaseRegistry or type(sup.transport) is not FixtureNativeSocket
                or engine is not driver._rt._gateway.engine or engine.dialect.name!="postgresql"
                or engine.url.host!="127.0.0.1" or engine.url.database!="cc_v4_isolated"
                or sup.owner.scope!=driver._rt._scope or driver._coordinator.registry is not reg
                or not sup._running or not reg.is_current(sup.owner,credential_fingerprint=sup.credential_fingerprint)):
            raise ValueError("exact private fixture registry and current physical owner")
        self.driver=driver;self.co=driver._coordinator;self.bridge=b;self.sup=sup
        self.reg=reg;self.engine=engine;self.owner=sup.owner;self.transport=sup.transport
        self.owner_key=reg.key(self.owner.scope);self.owner_token=reg.token(self.owner)
        self.fingerprint=reg._fingerprint(sup.credential_fingerprint);self.nonce=uuid4().hex
        self.metadata=sa.MetaData()
        self.markers=sa.Table("cc_v4_iso_driver_lease_diag",self.metadata,
            sa.Column("nonce",sa.String(32),primary_key=True),
            sa.Column("owner_key",sa.String(64),nullable=False),
            sa.Column("owner_token",sa.Text,nullable=False),
            sa.Column("credential_fingerprint",sa.String(64),nullable=False),
            sa.Column("owner_term",sa.BigInteger,nullable=False),
            sa.Column("version",sa.String(32),nullable=False),
            sa.Column("state",sa.String(16),nullable=False),
            sa.Column("retired_reason",sa.String(64)),
            sa.CheckConstraint("version='KR_DRIVER_LEASE_V1' AND owner_term>0 AND length(nonce)=32 AND nonce COLLATE \"C\" !~ '[^0-9a-f]' AND ((state='ACTIVE' AND retired_reason IS NULL) OR (state='RETIRED' AND retired_reason='JOINED_PHYSICAL_CLOSED')) IS TRUE",name="ck_cc_v4_driver_lease_shape"))
        sa.Index("ix_cc_v4_driver_active_owner",self.markers.c.owner_key,unique=True,postgresql_where=self.markers.c.state=="ACTIVE")
        sa.Index("ix_cc_v4_driver_active_credential",self.markers.c.credential_fingerprint,unique=True,postgresql_where=self.markers.c.state=="ACTIVE")
        self._guard=Lock();self._state="NEW";self._token=None;self._handles=None;self._started={}
        self._launch_complete=False;self._launch_unproven=False;self._closed=None;self._installed=False
        self._fixture_before_activation_commit=None;self._fixture_after_activation_commit=None
        self._fixture_after_marker_terminal=None;self._fixture_before_terminal_commit=None;self._fixture_after_terminal_commit=None
    def install(self):
        if self._installed:raise ValueError("fixture installed already")
        # Explicit CI-only detached local DB. No existing deployed schema.
        if self.reg.owners.name!="cc_v4_iso_ws_owner" or self.reg.credentials.name!="cc_v4_iso_ws_credential":raise ValueError("exact tables")
        with self.engine.begin() as c:
            if tuple(c.exec_driver_sql("SELECT current_database(),current_user,inet_server_port()").one())!=("cc_v4_isolated","postgres",5432):
                raise ValueError("private fixture")
            self.metadata.create_all(c)
            c.exec_driver_sql("""CREATE FUNCTION cc_v4_driver_guard_owner() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
              IF EXISTS(SELECT 1 FROM cc_v4_iso_driver_lease_diag WHERE owner_key=OLD.key AND state='ACTIVE') THEN
                IF TG_OP='DELETE' THEN RAISE EXCEPTION 'selected driver active' USING ERRCODE='23514'; END IF;
                IF ROW(NEW.key,NEW.term,NEW.active,NEW.token,NEW.credential_fingerprint) IS DISTINCT FROM
                   ROW(OLD.key,OLD.term,OLD.active,OLD.token,OLD.credential_fingerprint) THEN
                  RAISE EXCEPTION 'selected driver active' USING ERRCODE='23514';
                END IF;
              END IF;
              IF TG_OP='DELETE' THEN RETURN OLD; END IF; RETURN NEW;
            END $$""")
            c.exec_driver_sql("""CREATE FUNCTION cc_v4_driver_guard_credential() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
              IF EXISTS(SELECT 1 FROM cc_v4_iso_driver_lease_diag WHERE credential_fingerprint=OLD.fingerprint AND state='ACTIVE') THEN
                IF TG_OP='DELETE' THEN RAISE EXCEPTION 'selected driver active' USING ERRCODE='23514'; END IF;
                IF ROW(NEW.fingerprint,NEW.token) IS DISTINCT FROM ROW(OLD.fingerprint,OLD.token) THEN
                  RAISE EXCEPTION 'selected driver active' USING ERRCODE='23514';
                END IF;
              END IF;
              IF TG_OP='DELETE' THEN RETURN OLD; END IF; RETURN NEW;
            END $$""")
            c.exec_driver_sql("""CREATE FUNCTION cc_v4_driver_guard_marker() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
              IF TG_OP='DELETE' THEN RAISE EXCEPTION 'retain driver marker' USING ERRCODE='23514'; END IF;
              IF ROW(NEW.nonce,NEW.owner_key,NEW.owner_token,NEW.credential_fingerprint,NEW.owner_term,NEW.version)
                 IS DISTINCT FROM ROW(OLD.nonce,OLD.owner_key,OLD.owner_token,OLD.credential_fingerprint,OLD.owner_term,OLD.version)
                 OR OLD.state<>'ACTIVE' OR NEW.state<>'RETIRED' OR NEW.retired_reason IS DISTINCT FROM 'JOINED_PHYSICAL_CLOSED' THEN
                 RAISE EXCEPTION 'immutable driver marker' USING ERRCODE='23514';
              END IF; RETURN NEW;
            END $$""")
            for trigger,table,fn in (("cc_v4_driver_owner_guard","cc_v4_iso_ws_owner","cc_v4_driver_guard_owner"),
                    ("cc_v4_driver_credential_guard","cc_v4_iso_ws_credential","cc_v4_driver_guard_credential"),
                    ("cc_v4_driver_marker_guard","cc_v4_iso_driver_lease_diag","cc_v4_driver_guard_marker")):
                c.exec_driver_sql("CREATE TRIGGER "+trigger+" BEFORE UPDATE OR DELETE ON "+table+" FOR EACH ROW EXECUTE FUNCTION "+fn+"()")
        self._installed=True
    def _identity(self):
        return dict(nonce=self.nonce,owner_key=self.owner_key,owner_token=self.owner_token,
            credential_fingerprint=self.fingerprint,owner_term=self.owner.term,version="KR_DRIVER_LEASE_V1")
    def _local(self,driver,token,*,state):
        if driver is not self.driver or token is None:return False
        # Short sequential snapshots, no local guard retained across DB.
        with driver._guard:
            if (driver._state!=state or driver._driver_token is not token or driver._coordinator is not self.co
                    or driver._bridge is not self.bridge):return False
        with self.co._lock:
            current=(self.co._driver_token is token and self.co.bridge is self.bridge and self.co.supervisor is self.sup)
        return (current and self.sup.owner is self.owner and self.sup.transport is self.transport and self.sup.registry is self.reg)
    def _registry_locked(self,c):
        t=self.reg.credentials;o=self.reg.owners
        cred=c.execute(sa.select(t.c.token).where(t.c.fingerprint==self.fingerprint).with_for_update()).one_or_none()
        if cred is None or cred[0]!=self.owner_token:raise RuntimeError("driver credential unproven")
        owner=c.execute(sa.select(o.c.active,o.c.term,o.c.token,o.c.credential_fingerprint).where(o.c.key==self.owner_key)
            .with_for_update()).one_or_none()
        if owner is None or tuple(owner)!=(True,self.owner.term,self.owner_token,self.fingerprint):raise RuntimeError("driver owner unproven")
    def activate(self,driver,token):
        if not self._installed or not self._local(driver,token,state="STARTING"):return False
        with self._guard:
            if self._state!="NEW":return False
            self._state="ACTIVATING";self._token=token
        try:
            with self.engine.begin() as c:
                self._registry_locked(c)
                # SELECT locks alone do not invalidate a legitimate older
                # PostgreSQL REPEATABLE READ registry snapshot. Advance both
                # exact registry MVCC tuple versions under original order
                # before marker insertion, with unchanged semantic identity
                # and original cooldown/metadata untouched.
                cred=self.reg.credentials;o=self.reg.owners
                if c.execute(cred.update().where(cred.c.fingerprint==self.fingerprint,
                        cred.c.token==self.owner_token).values(token=self.owner_token)).rowcount!=1:
                    raise RuntimeError("driver credential version fence unproven")
                if c.execute(o.update().where(o.c.key==self.owner_key,o.c.active.is_(True),
                        o.c.term==self.owner.term,o.c.token==self.owner_token,
                        o.c.credential_fingerprint==self.fingerprint).values(term=self.owner.term)).rowcount!=1:
                    raise RuntimeError("driver owner version fence unproven")
                got=c.execute(self.markers.insert().values(**self._identity(),state="ACTIVE",retired_reason=None))
                if got.rowcount!=1:raise RuntimeError("driver marker insert uncertain")
                hook=self._fixture_before_activation_commit
                if hook is not None:hook(c,self)
            hook=self._fixture_after_activation_commit
            if hook is not None:hook(self)
        except Exception:
            with self._guard:self._state="START_UNPROVEN"
            return False
        with self._guard:self._state="ACTIVE"
        return True
    def record_threads(self,driver,token,threads):
        # Called by selected actual original thread constructor BEFORE launch,
        # while driver's own guard is held. No DB or supervisor/control locks.
        if driver is not self.driver or token is not self._token:return False
        pairs=tuple(threads.items())
        if any(type(t) is not Thread or t.ident is not None for _,t in pairs):return False
        with self._guard:
            if self._state!="ACTIVE" or self._handles is not None:return False
            self._handles=pairs;return True
    def note_started(self,thread):
        with self._guard:
            if self._state!="ACTIVE" or self._handles is None or not any(t is thread for _,t in self._handles) or thread.ident is None:
                raise RuntimeError("driver launch proof unproven")
            self._started[id(thread)]=thread.ident
    def note_launch_complete(self):
        with self._guard:
            if self._handles is None or set(self._started)!={id(t) for _,t in self._handles}:
                raise RuntimeError("driver launch incomplete")
            self._launch_complete=True
    def note_launch_unproven(self):
        with self._guard:self._launch_unproven=True
    def note_physical_closed(self,supervisor,transport):
        # Called ONLY after the actual original FixtureNativeSocket.close
        # returned true on this SAME physical object, no caller bool.
        if (supervisor is not self.sup or transport is not self.transport or type(transport) is not FixtureNativeSocket
                or transport.closed is not True or supervisor._running is not False or supervisor._terminated is not True):
            return False
        with self._guard:self._closed=transport
        return True
    def _joined(self,driver,token):
        if not self._local(driver,token,state="STOP_PENDING") or not driver._stop.is_set():return False
        with driver._guard:actual=tuple(driver._threads.items())
        with self._guard:
            handles=self._handles;started=dict(self._started)
            if (self._state!="ACTIVE" or token is not self._token or not self._launch_complete
                    or self._launch_unproven or handles is None):return False
        if len(actual)!=len(handles) or any(a!=b or x is not y for (a,x),(b,y) in zip(actual,handles)):return False
        return all(type(t) is Thread and t.ident==started.get(id(t)) and t.ident is not None and not t.is_alive()
                   for _,t in handles)
    def retire_after_join(self,driver,token):
        if not self._joined(driver,token):return False
        # Actual original supervisor local stop/quarantine/contention/close.
        # Selected original stop records closure and deliberately doesn't release
        # registry. No driver/coordinator guard held across it.
        try:self.sup.stop()
        except Exception:return False
        with self._guard:physical=self._closed is self.transport
        if (not physical or self.transport.closed is not True or self.sup._pending_contention
                or not self._joined(driver,token)):return False
        with self._guard:
            if self._state!="ACTIVE":return False
            self._state="RETIRING"
        try:
            with self.engine.begin() as c:
                self._registry_locked(c)
                m=self.markers;exact=sa.and_(*(m.c[k]==v for k,v in self._identity().items()))
                row=c.execute(sa.select(m).where(exact,m.c.state=="ACTIVE",m.c.retired_reason.is_(None)).with_for_update()).mappings().one_or_none()
                if row is None:raise RuntimeError("driver marker unproven")
                if c.execute(m.update().where(exact,m.c.state=="ACTIVE").values(state="RETIRED",retired_reason="JOINED_PHYSICAL_CLOSED")).rowcount!=1:
                    raise RuntimeError("driver terminal marker uncertain")
                hook=self._fixture_after_marker_terminal
                if hook is not None:hook(c,self)
                o=self.reg.owners
                if c.execute(o.update().where(o.c.key==self.owner_key,o.c.active.is_(True),o.c.term==self.owner.term,
                        o.c.token==self.owner_token,o.c.credential_fingerprint==self.fingerprint).values(active=False)).rowcount!=1:
                    raise RuntimeError("driver owner retirement uncertain")
                hook=self._fixture_before_terminal_commit
                if hook is not None:hook(c,self)
                cred=self.reg.credentials
                if c.execute(cred.update().where(cred.c.fingerprint==self.fingerprint,cred.c.token==self.owner_token).values(token=None)).rowcount!=1:
                    raise RuntimeError("driver credential retirement uncertain")
            hook=self._fixture_after_terminal_commit
            if hook is not None:hook(self)
        except Exception:
            # Ambiguous terminal commit may already have released durable
            # rows; local never claims success or retries automatically.
            with self._guard:self._state="RETIRE_UNPROVEN"
            return False
        with self._guard:self._state="RETIRED"
        # Known exact DB terminal, old workers actually joined and same
        # transport closed. Original coordinator cleanup sees terminal
        # unclaimed supervisor and never reissues registry.retire.
        with self.sup._guard:
            if self.sup.transport is not self.transport or self.transport.closed is not True or not self.sup._terminated:return False
            self.sup._claimed=False
        try:return self.co._retire_driver_bridge(self.bridge,token)
        except Exception:return False
