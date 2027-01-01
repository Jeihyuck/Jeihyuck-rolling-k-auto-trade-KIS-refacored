"""Automatic isolated native-feed recovery, no live KIS access.

One step per monotonic scheduling event. The durable registry, not a stale
local PID or remembered flag, chooses the next owner term. A verified close
is mandatory and credential-wide cooldown remains authoritative.
"""
from math import isfinite
from uuid import uuid4
from threading import RLock
import sqlalchemy as sa
from .durable_ws_owner import IsolatedWSLeaseRegistry
from .isolated_ws_supervisor import IsolatedNativeSocketSupervisor,FixtureNativeSocket
from .loopback_ws_transport import LoopbackKISQuoteTransport
from .native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
from .kr_session_runtime import IsolatedKRSessionRuntime
from .us_session_runtime import IsolatedUSSessionRuntime
from .us_prepared_session import IsolatedPreparedUSSessionRuntime
from .ws_owner import ScopedWSOwner,WSOwner,WSPhase


class IsolatedWSReconnectCoordinator:
    def __init__(self,*,registry,gate,runtime,subscriptions,transport_factory,owner_id,
            credential_fingerprint,max_subscriptions,capacity_per_symbol,retry_base=1,retry_cap=15):
        if (type(registry) is not IsolatedWSLeaseRegistry or type(gate) is not ScopedWSOwner
            or type(runtime) not in (IsolatedKRSessionRuntime,IsolatedUSSessionRuntime,IsolatedPreparedUSSessionRuntime)
            or registry.engine is not runtime._gateway.engine or not callable(transport_factory)
            or not isinstance(owner_id,str) or not owner_id or type(max_subscriptions) is not int or max_subscriptions<=0
            or type(capacity_per_symbol) is not int or not 1<=capacity_per_symbol<=4096
            or type(retry_base) not in (int,float) or type(retry_cap) not in (int,float)
            or not isfinite(retry_base) or not isfinite(retry_cap) or not 0<retry_base<=retry_cap<=300):
            raise ValueError("isolated recovery scope and bounded retry required")
        self.registry,self.gate,self.runtime=registry,gate,runtime
        self.subscriptions=tuple(subscriptions)
        self.transport_factory=transport_factory
        self.owner_id=owner_id
        self.fingerprint=registry._fingerprint(credential_fingerprint)
        self.max_subscriptions=max_subscriptions;self.capacity_per_symbol=capacity_per_symbol
        self.retry_base,self.retry_cap=retry_base,retry_cap
        self.supervisor=None;self.bridge=None;self.phase=None
        self.initial_holding_priority=None
        self.retry_at=0.;self.failures=0;self.last_mono=None;self._started_mono=None;self._retired_handled=True
        self._lock=RLock()

    def _backoff(self,now,result):
        self.failures=min(self.failures+1,16)
        self.retry_at=now+min(self.retry_cap,self.retry_base*2**(self.failures-1))
        return result

    def step(self,*,phase,subscriber_enabled,native_network_allowed,verified_owner,now_mono):
        with self._lock:
            return self._step(phase=phase,subscriber_enabled=subscriber_enabled,native_network_allowed=native_network_allowed,
                verified_owner=verified_owner,now_mono=now_mono)

    @staticmethod
    def _stop(supervisor):
        try:return supervisor.stop()
        except (sa.exc.SQLAlchemyError,OSError,RuntimeError):return False

    def _step(self,*,phase,subscriber_enabled,native_network_allowed,verified_owner,now_mono):
        if (not isinstance(phase,WSPhase) or any(type(x) is not bool for x in
            (subscriber_enabled,native_network_allowed,verified_owner)) or type(now_mono) not in (int,float)
            or not isfinite(now_mono) or now_mono<0 or self.last_mono is not None and now_mono<self.last_mono):
            raise ValueError("explicit monotonic recovery decision required")
        self.last_mono=now_mono
        eligible=phase is not WSPhase.PREP_SCAN and subscriber_enabled and native_network_allowed and verified_owner
        s=self.supervisor
        if s is not None and s._running:
            if not eligible:
                if not self._stop(s):return self._backoff(now_mono,"DISCONNECT_UNPROVEN")
                self.bridge=None;self._retired_handled=True;return "SUSPENDED"
            if self._started_mono is not None and now_mono-self._started_mono>=30 and s.pump._acked:
                self.failures=0
            if phase==self.phase:return "ACTIVE"
            try:transition=s.transition(phase)
            except (sa.exc.SQLAlchemyError,OSError,RuntimeError):transition=False
            if not transition:
                self._stop(s);self.bridge=None
                return self._backoff(now_mono,"SESSION_TRANSITION_UNPROVEN")
            self.phase=phase;return "ACTIVE_REUSED"
        if s is not None and not self._retired_handled:
            self._retired_handled=True;self.bridge=None
            if eligible:return self._backoff(now_mono,"RECONNECT_BACKOFF")
        if now_mono<self.retry_at:return "BACKOFF"
        if s is not None and s._claimed:
            # Explicit disconnect or physical close failure. Never move
            # credential ownership to a second socket while closure is unknown.
            if not self._stop(s):return self._backoff(now_mono,"DISCONNECT_UNPROVEN")
        self.bridge=None
        if not eligible:return "SUSPENDED"
        try:status,term=self.registry.reconnect_admission(self.runtime._scope,credential_fingerprint=self.fingerprint)
        except (sa.exc.SQLAlchemyError,OSError,RuntimeError):return self._backoff(now_mono,"LEASE_READ_UNCERTAIN")
        if status!="RECONNECT_ELIGIBLE":return self._backoff(now_mono,status)
        owner=WSOwner(self.runtime._scope,self.owner_id,uuid4().hex,term+1)
        try:transport=self.transport_factory()
        except (OSError,RuntimeError):return self._backoff(now_mono,"FIXTURE_TRANSPORT_UNAVAILABLE")
        if type(transport) not in (FixtureNativeSocket,LoopbackKISQuoteTransport):
            raise ValueError("only isolated fixture or loopback quote transport")
        supervisor=IsolatedNativeSocketSupervisor(self.registry,self.gate,owner,transport,self.subscriptions,
            max_subscriptions=self.max_subscriptions,credential_fingerprint=self.fingerprint)
        self.supervisor=supervisor
        self.initial_holding_priority=None
        prepared_priority=(type(self.runtime) is IsolatedPreparedUSSessionRuntime and self.registry.engine.dialect.name=="postgresql")
        try:
            started=supervisor.start(phase=phase,subscriber_enabled=True,native_network_allowed=True,verified_owner=True,
                **({"_capture_priority_predecessor":True} if term>0 and prepared_priority else {}))
        except (sa.exc.SQLAlchemyError,OSError,RuntimeError):started=False
        if not started:
            return self._backoff(now_mono,"OWNER_ACQUIRE_OR_SOCKET_UNPROVEN")
        try:
            self.bridge=IsolatedNativeQuoteRuntimeBridge(supervisor,self.runtime,capacity_per_symbol=self.capacity_per_symbol)
        except (ValueError,TypeError):
            self._stop(supervisor)
            return self._backoff(now_mono,"RUNTIME_GENERATION_BIND_UNPROVEN")
        if prepared_priority:
            predecessor=supervisor._take_first_priority_predecessor()
            if term==0 or predecessor is not None:
                from .initial_prepared_ws_priority import apply_first_prepared_priority
                self.initial_holding_priority=apply_first_prepared_priority(self.runtime,supervisor,self.bridge,
                    predecessor=predecessor)
        self.phase=phase;self._started_mono=now_mono;self._retired_handled=False;self.retry_at=now_mono
        return "RECONNECTED" if term else "STARTED"
