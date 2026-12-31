"""Bounded, paced subscription retry for one native connection generation.

Existing source defaults: subscription base 1s/cap 15s, pacing 0.5s.
A rejected symbol cannot starve later eligible subscriptions. Global
APPKEY/unknown rejection fences the generation and stops all sends; durable
retirement and cross-generation cooldown are separate supervisor decisions.
No network, sleeping, credentials, order I/O or timer threads.
"""
from dataclasses import dataclass
from math import isfinite
from threading import RLock

from .native_ws_ingress import NativeWSIngress, NativeSubscription
from .holding_ownership import HoldingProof, ProvenHolding


def _finite(x):
    return type(x) in (float,int) and isfinite(x)


@dataclass(frozen=True)
class HoldingSubscriptionPriority:
    status: str
    admitted_holdings: tuple[str,...] = ()
    capacity_wait: tuple[str,...] = ()
    unrostered_holdings: tuple[str,...] = ()
    blocked_holdings: tuple[tuple[str,str],...] = ()


class NativeSubscriptionPump:
    def __init__(self, ingress, subscriptions, *, max_subscriptions,
                 interval=0.5,retry_base=1.0,retry_cap=15.0,ack_timeout=10.0):
        if (not isinstance(ingress,NativeWSIngress) or type(max_subscriptions) is not int
                or max_subscriptions<=0 or not all(_finite(x) for x in (interval,retry_base,retry_cap,ack_timeout))
                or interval<0 or retry_base<0.1 or retry_cap<retry_base or ack_timeout<=0):
            raise ValueError("explicit bounded subscription policy required")
        keys=[]
        for s in subscriptions:
            if not isinstance(s,NativeSubscription):
                raise ValueError("explicit native subscription roster required")
            keys.append(s.key(ingress.owner.scope.market))
        if not keys or len(set(keys))!=len(keys) or tuple(keys)!=tuple(ingress._wanted):
            raise ValueError("pump roster must match frozen ingress")
        self.ingress=ingress
        self._roster=tuple(keys)
        self.keys=tuple(keys[:max_subscriptions])
        self.excess=tuple(keys[max_subscriptions:])
        self._capacity=len(self.keys)
        self.interval=interval
        self.retry_base=retry_base
        self.retry_cap=retry_cap
        self.ack_timeout=ack_timeout
        self._lock=RLock()
        self._clock=None
        self._next_send=0.0
        self._pending=None
        self._sent=set()
        self._acked=set()
        self._sent_at={}
        self._attempts={}
        self._retry_after={}
        self._faulted=False

    def prioritize_holdings(self,owner,proof):
        """Promote verified current holdings within the already authorized roster.

        Reorder only safe unsent capacity. Every claimed, sent, ACKed or
        retrying key stays admitted for this generation. A new holding not in
        the frozen roster requires separate roster authority, never a new
        subscription by implication. Holding evidence grants no price/order
        authority; native ACK and actual trade are still independently needed.
        """
        with self._lock:
            if (self._faulted or owner!=self.ingress.owner
                    or not self.ingress.gate.is_current(owner)):
                return HoldingSubscriptionPriority("GENERATION_FENCED")
            if (type(proof) is not HoldingProof or proof.scope!=owner.scope
                    or proof.account_proven is not True or type(proof.proven) is not tuple
                    or type(proof.blocked) is not tuple):
                return HoldingSubscriptionPriority("HOLDINGS_UNPROVEN")
            held=set()
            for row in proof.proven:
                if (type(row) is not ProvenHolding or not isinstance(row.symbol,str)
                        or not row.symbol or row.symbol in held
                        or not isinstance(row.cycle_id,str) or not row.cycle_id
                        or type(row.quantity) is not int or row.quantity<=0
                        or type(row.orderable) is not int or not 0<=row.orderable<=row.quantity):
                    return HoldingSubscriptionPriority("HOLDINGS_UNPROVEN")
                expected=("KR_INFINITE" if row.symbol=="122630" else "PB1") if owner.scope.market=="KR" else (
                    "TQQQ_INFINITE" if row.symbol=="TQQQ" else "US_STANDARD")
                if row.owner!=expected:
                    return HoldingSubscriptionPriority("HOLDINGS_UNPROVEN")
                held.add(row.symbol)
            for blocked in proof.blocked:
                if (type(blocked) is not tuple or len(blocked)!=2
                        or any(not isinstance(v,str) or not v for v in blocked)
                        or blocked[0] in held or blocked[0]=="*"):
                    return HoldingSubscriptionPriority("HOLDINGS_UNPROVEN")
            roster=self.ingress._wanted
            if tuple(roster)!=self._roster:
                return HoldingSubscriptionPriority("ROSTER_STATE_CONFLICT")
            known={sub.symbol for sub in roster.values()}
            unrostered=tuple(sorted(held-known))
            # A prior send/retry may still own broker capacity. Never displace
            # it solely because a newer holdings snapshot arrived.
            pinned=self._sent|self._acked|set(self._sent_at)|set(self._attempts)|set(self._retry_after)
            if self._pending is not None:
                pinned.add(self._pending)
            if not pinned<=set(self.keys) or len(pinned)>self._capacity:
                return HoldingSubscriptionPriority("ROSTER_STATE_CONFLICT")
            ordered=tuple(key for key in self._roster if roster[key].symbol in held)+tuple(
                key for key in self._roster if roster[key].symbol not in held)
            spare=self._capacity-len(pinned)
            selected=pinned|set(tuple(key for key in ordered if key not in pinned)[:spare])
            admitted=tuple(key for key in ordered if key in selected)
            changed=admitted!=self.keys
            self.keys=admitted
            self.excess=tuple(key for key in self._roster if key not in selected)
            return HoldingSubscriptionPriority(
                "PRIORITY_APPLIED" if changed else "PRIORITY_UNCHANGED",
                tuple(roster[key].symbol for key in admitted if roster[key].symbol in held),
                tuple(roster[key].symbol for key in self.excess if roster[key].symbol in held),
                unrostered, proof.blocked)

    def _time(self,now_mono):
        if not _finite(now_mono) or now_mono<0 or (self._clock is not None and now_mono<self._clock):
            raise ValueError("monotonic time required")
        self._clock=now_mono

    def claim_next(self,*,now_mono):
        """Claim one request before I/O, only one in-flight send per pump."""
        with self._lock:
            self._time(now_mono)
            if (self._faulted or not self.ingress.gate.is_current(self.ingress.owner)
                    or self._pending is not None or now_mono<self._next_send):
                return None
            for key, sent_at in tuple(self._sent_at.items()):
                if key not in self._acked and now_mono-sent_at>=self.ack_timeout:
                    if not self.ingress.forget_unacknowledged(self.ingress.owner,key):
                        self._faulted=True
                        return None
                    self._retry(key,now_mono)
            for key in self.keys:
                if key not in self._sent and now_mono>=self._retry_after.get(key,0):
                    self._pending=key
                    self._next_send=now_mono+self.interval
                    return key
            return None

    def _retry(self,key,now_mono):
        n=self._attempts.get(key,0)+1
        self._attempts[key]=n
        self._sent.discard(key)
        self._sent_at.pop(key,None)
        self._acked.discard(key)
        self._retry_after[key]=now_mono+min(self.retry_cap,self.retry_base*2**min(n-1,60))

    def complete_send(self,key,*,now_mono,sent):
        """Confirm actual send or schedule a bounded retry after send failure."""
        if type(sent) is not bool:raise ValueError("actual send result required")
        with self._lock:
            self._time(now_mono)
            if self._faulted or self._pending is None or self._pending!=key:
                return False
            self._pending=None
            self._next_send=max(self._next_send,now_mono+self.interval)
            if not sent:
                self._retry(key,now_mono)
                return False
            if not self.ingress.record_sent(self.ingress.owner,*key):
                self._faulted=True
                return False
            self._sent.add(key)
            self._sent_at[key]=now_mono
            return True

    def ingest(self,owner,frame,*,received_at,now_mono):
        with self._lock:
            self._time(now_mono)
            result=self.ingress.ingest(owner,frame,received_at=received_at)
            if result.status=="SUBSCRIPTION_REJECTED" and result.subscription in self._sent:
                self._retry(result.subscription,now_mono)
            elif result.status=="ACK" and result.subscription in self._sent:
                self._acked.add(result.subscription)
                self._sent_at.pop(result.subscription,None)
                self._attempts.pop(result.subscription,None)
                self._retry_after.pop(result.subscription,None)
            elif result.status=="FEED_QUARANTINED":
                self._faulted=True
                self._pending=None
                self._acked.clear()
            return result
