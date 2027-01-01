"""One physical read-only fixture socket per durable lease; no broker I/O.

The fixture transport explicitly models send, receive and proven closure.
It cannot authenticate to KIS. Real transport and reconnect scheduling are
separate integration gates. Scope/term never derives from inherited PREP env.
"""
from collections import deque
from threading import RLock

from .durable_ws_owner import IsolatedWSLeaseRegistry
from .loopback_ws_transport import LoopbackKISQuoteTransport
from .native_ws_ingress import NativeWSIngress, IngressResult
from .ws_owner import ScopedWSOwner, WSOwner, WSPhase
from .ws_retry import NativeSubscriptionPump,HoldingSubscriptionPriority


class FixtureNativeSocket:
    """In-memory read-only transport: typed native subscriptions and wire frames."""
    def __init__(self, *, close_proven=True):
        if type(close_proven) is not bool:
            raise ValueError("explicit fixture closure outcome")
        self.close_proven=close_proven
        self.opened=False
        self.closed=False
        self.submitted=[]
        self.incoming=deque()
        self.echoes=[]
        self.open_calls=0
        self._open_guard=RLock()

    def open(self):
        with self._open_guard:
            if self.opened or self.closed:
                return False
            self.opened=True
            self.open_calls+=1
            return True

    def send_subscription(self,key):
        if not self.opened or self.closed:
            return False
        self.submitted.append(key)
        return True

    def receive(self):
        return self.incoming.popleft() if self.opened and not self.closed and self.incoming else None

    def echo(self,frame):
        if not self.opened or self.closed:
            return False
        self.echoes.append(frame)
        return True

    def close(self):
        if not self.close_proven:
            return False
        self.closed=True
        return True


class IsolatedNativeSocketSupervisor:
    def __init__(self,registry,gate,owner,transport,subscriptions,*,max_subscriptions,credential_fingerprint,**pump_policy):
        if (not isinstance(registry,IsolatedWSLeaseRegistry) or not isinstance(gate,ScopedWSOwner)
            or not isinstance(owner,WSOwner) or type(transport) not in (FixtureNativeSocket,LoopbackKISQuoteTransport)):
            raise ValueError("isolated registry, owner, and exact isolated transport required")
        self.registry=registry
        self.credential_fingerprint=registry._fingerprint(credential_fingerprint)
        self.gate=gate
        self.owner=owner
        self.transport=transport
        subs=tuple(subscriptions)
        self.ingress=NativeWSIngress(gate,owner,subs)
        if type(transport) is LoopbackKISQuoteTransport and (transport.market!=owner.scope.market or transport._keys!=frozenset(self.ingress._wanted)):
            raise ValueError('loopback market/roster must match owner')
        self.pump=NativeSubscriptionPump(self.ingress,subs,max_subscriptions=max_subscriptions,**pump_policy)
        self._guard=RLock()
        self._claimed=False
        self._running=False
        self._terminated=False
        self._pending_contention=False
        self._priority_predecessor=None

    def start(self,*,phase,subscriber_enabled,native_network_allowed,verified_owner,_capture_priority_predecessor=False):
        flags=dict(phase=phase,subscriber_enabled=subscriber_enabled,native_network_allowed=native_network_allowed,verified_owner=verified_owner)
        with self._guard:
            if self._terminated or self._claimed:
                return False
            self._priority_predecessor=None
            if type(_capture_priority_predecessor) is not bool:raise ValueError("explicit optional predecessor selection")
            predecessor=None
            if _capture_priority_predecessor:
                acquired,predecessor=self.registry._acquire_fresh_with_priority_predecessor(
                    self.owner,credential_fingerprint=self.credential_fingerprint,**flags)
            else:
                acquired=self.registry.acquire_fresh(self.owner,credential_fingerprint=self.credential_fingerprint,**flags)
            if not acquired:return False
            self._claimed=True
            if not self.gate.acquire(self.owner,**flags):
                self.registry.retire(self.owner,verified_disconnect=True,credential_fingerprint=self.credential_fingerprint) # no transport opened
                self._claimed=False
                self._terminated=True
                return False
            try:opened=self.transport.open()
            except Exception:
                # Never release a lease after an unproven physical open failure.
                self.gate.quarantine(self.owner)
                self._terminated=True
                return False
            if not opened:
                self.gate.quarantine(self.owner)
                self.registry.retire(self.owner,verified_disconnect=True,credential_fingerprint=self.credential_fingerprint) # no transport opened by this supervisor
                self._claimed=False
                self._terminated=True
                return False
            self._running=True
            self._priority_predecessor=predecessor
            return True

    def _take_first_priority_predecessor(self):
        """Single local handoff after actual physical open and bound bridge."""
        with self._guard:
            proof=self._priority_predecessor
            self._priority_predecessor=None
            return proof if self._running and self._claimed else None

    def transition(self,phase):
        with self._guard:
            return (self._running and phase in (WSPhase.TRADE_AM,WSPhase.TRADE_PM)
                    and self.registry.is_current(self.owner,credential_fingerprint=self.credential_fingerprint) and self.gate.is_current(self.owner))

    def prioritize_holdings(self,owner,proof):
        """Read-only priority hint under the same durable socket owner."""
        with self._guard:
            if not self._running or owner!=self.owner:
                return HoldingSubscriptionPriority("GENERATION_FENCED")
            try:current=self.registry.is_current(owner,credential_fingerprint=self.credential_fingerprint)
            except Exception:
                return HoldingSubscriptionPriority("OWNER_UNVERIFIED")
            if not current or not self.gate.is_current(owner):
                return HoldingSubscriptionPriority("GENERATION_FENCED")
            return self.pump.prioritize_holdings(owner,proof)

    def send_step(self,*,now_mono):
        with self._guard:
            if not self._running:
                return None
            key=self.pump.claim_next(now_mono=now_mono)
            if key is None:
                return None
            sent=self.transport.send_subscription(key)
            return key if self.pump.complete_send(key,now_mono=now_mono,sent=sent) else None

    def receive_step(self,*,received_at,now_mono):
        with self._guard:
            if not self._running:
                return IngressResult("GENERATION_FENCED")
            try:frame=self.transport.receive()
            except Exception:
                self.stop()
                return IngressResult('SOCKET_DISCONNECTED')
            if frame is None:
                return IngressResult("NO_FRAME")
            result=self.pump.ingest(self.owner,frame,received_at=received_at,now_mono=now_mono)
            if result.status=="HEARTBEAT":
                if not self.transport.echo(frame):
                    self.stop()
            elif result.status=="FEED_QUARANTINED":
                self._pending_contention=result.fault_reason=="APPKEY_CONTENTION"
                self.stop()
            return result

    def health(self,*,now,max_source_age,max_observed_age):
        """Per-symbol observed feed health, not REST success or process existence."""
        with self._guard:
            out={}
            for key,sub in self.ingress._wanted.items():
                if self._pending_contention:
                    out[sub.symbol]="COOLDOWN_PERSISTENCE_UNPROVEN"
                elif not self._running or not self.gate.is_current(self.owner):
                    out[sub.symbol]="DISCONNECTED"
                elif key in self.pump.excess:
                    out[sub.symbol]="NOT_SUBSCRIBED_CAPACITY"
                elif key not in self.pump._acked:
                    out[sub.symbol]="ACK_PENDING"
                else:
                    f=dict(now=now,max_source_age=max_source_age,max_observed_age=max_observed_age)
                    q=self.gate.read(self.owner.scope,sub.symbol,require_two_sided=False,**f)
                    out[sub.symbol]=("NO_FRESH_TRADE" if q is None else
                                      "FRESH_TWO_SIDED" if q.has_two_sided_quote else "NO_EXECUTABLE_BOOK")
            return out

    def stop(self):
        with self._guard:
            self._priority_predecessor=None
            if not self._claimed:
                return False
            self._running=False
            self._terminated=True
            self.gate.quarantine(self.owner)
            # Persist credential-wide cooldown before release, including after
            # restart/DB error. Failure keeps the token held and local quote fenced.
            if self._pending_contention:
                try:
                    if not self.registry.mark_appkey_contention(self.owner,credential_fingerprint=self.credential_fingerprint):
                        return False
                except Exception:
                    return False
                self._pending_contention=False
            # Unknown physical closure keeps the durable token reserved.
            if not self.transport.close():
                return False
            retired=self.registry.retire(self.owner,verified_disconnect=True,credential_fingerprint=self.credential_fingerprint)
            if retired:
                self._claimed=False
            return retired
