"""Isolated native quote receiver and independent decision inbox workers.

No DB I/O while admitting a native frame to bounded in-memory queues. Each
symbol preserves FIFO; no same-symbol coalescing, and the receiver never
waits for a durable inbox worker. Overflow is explicit degraded health,
not a claim of reliable delivery. A new generation fences old observations.
This bridge does not authorize orders and is not a live scheduler.
"""
from collections import deque
from dataclasses import dataclass
from threading import RLock
from .decision_events import Lane,route_event
from .isolated_ws_supervisor import IsolatedNativeSocketSupervisor
from .kr_session_runtime import IsolatedKRSessionRuntime,KRInfiniteJointOutcome
from .durable_decision_inbox import DurableDecisionClaim
from .decision_inputs import BoundDecisionInput
from .us_session_runtime import IsolatedUSSessionRuntime
from .us_prepared_session import IsolatedPreparedUSSessionRuntime


@dataclass(frozen=True)
class ReceiveOutcome:
    ingress_status:str
    queued:int=0
    unrouted:int=0
    overflow:int=0
    fenced:int=0


@dataclass(frozen=True)
class BridgeClaim:
    status:str
    claim:object|None=None


class IsolatedNativeQuoteRuntimeBridge:
    def __init__(self,supervisor,runtime,*,capacity_per_symbol):
        if (type(supervisor) is not IsolatedNativeSocketSupervisor or
            type(runtime) not in (IsolatedKRSessionRuntime,IsolatedUSSessionRuntime,IsolatedPreparedUSSessionRuntime) or
            supervisor.owner.scope!=runtime._scope or
            type(capacity_per_symbol) is not int or not 1<=capacity_per_symbol<=4096):
            raise ValueError("one isolated native feed and same-scope runtime required")
        if not runtime._native_quote_fence.bind(supervisor.gate,supervisor.owner):
            raise ValueError("active native source binding required")
        self._supervisor=supervisor
        self._runtime=runtime
        self._capacity=capacity_per_symbol
        self._queues={}
        self._inflight=set()
        self._overflow={}
        self._fenced={}
        self._blocked={}
        self._stale_claims={}  # scheduling hints only; exact durable proof on each retry
        self._stale_preclaim_backoff={} # per-symbol structural unknown pacing only, no authority
        self._lock=RLock()
        # Single receiver lock preserves arrival order without covering DB work.
        self._receiver=RLock()

    def _current(self,event):
        return self._supervisor.gate.is_event_current(self._supervisor.owner,event)

    def receive_step(self,*,received_at,now_mono):
        with self._receiver:
            r=self._supervisor.receive_step(received_at=received_at,now_mono=now_mono)
            queued=unrouted=overflow=fenced=0
            with self._lock:
                for q in r.quotes:
                    symbol=q.event.symbol
                    if not self._current(q.event):
                        self._fenced[symbol]=self._fenced.get(symbol,0)+1;fenced+=1
                        continue
                    if not route_event(q.event,self._runtime._workset):
                        unrouted+=1;continue
                    buf=self._queues.setdefault(symbol,deque())
                    if len(buf)>=self._capacity:
                        self._overflow[symbol]=self._overflow.get(symbol,0)+1;overflow+=1
                        continue
                    buf.append(q);queued+=1
            return ReceiveOutcome(r.status,queued,unrouted,overflow,fenced)

    def _try_retained_us_stale(self,symbol,quote):
        from time import monotonic
        with self._lock:
            hint=self._stale_claims.get(symbol)
            if hint is None:return
            claim,previous,due=hint
            current=(quote.event.generation,quote.event.sequence)
            now=monotonic()
            if previous==current or previous is not None and now<due:return
            self._stale_claims[symbol]=(claim,current,now+.25)
        from .us_stale_generation_advisory import retire_old_us_native
        if retire_old_us_native(self,symbol,claim=claim):
            with self._lock:
                stored=self._stale_claims.get(symbol)
                if stored is not None and stored[0].token==claim.token:
                    self._stale_claims.pop(symbol,None)

    def dispatch_one(self,symbol):
        """One isolated worker step, no lock held during durable offer()."""
        with self._lock:
            buf=self._queues.get(symbol)
            if not buf:return "EMPTY"
            if symbol in self._inflight:return "SYMBOL_WORKER_BUSY"
            q=buf[0]
            if not self._current(q.event):
                buf.popleft()
                self._fenced[symbol]=self._fenced.get(symbol,0)+1
                return "GENERATION_OR_SUBSCRIPTION_FENCED"
            self._inflight.add(symbol)
        try:
            if self._runtime._scope.market=="US" and symbol!="TQQQ":self._try_retained_us_stale(symbol,q)
            result=self._runtime.offer_quote(q)
            if result==("SYMBOL_BACKPRESSURE",) and self._runtime._scope.market=="US" and symbol!="TQQQ":
                from .us_stale_generation_advisory import retire_old_us_native
                # Only an already-buffered current native successor can
                # trigger bounded stale unstarted advisory cleanup.
                if retire_old_us_native(self,symbol):
                    result=self._runtime.offer_quote(q)
            if result not in (("QUEUED",),("DUPLICATE",)):
                status=result[0] if len(result)==1 else "RUNTIME_REJECTED"
                with self._lock:self._blocked[symbol]=status
                return status
            with self._lock:
                self._queues[symbol].popleft()
                self._blocked.pop(symbol,None)
            # A disconnect may have happened during I/O. Claim guard below
            # independently fences any just-journaled old generation.
            return result[0] if self._current(q.event) else "JOURNALED_BUT_FENCED"
        except Exception:
            with self._lock:self._blocked[symbol]="DB_OFFER_UNCERTAIN"
            return "DB_OFFER_UNCERTAIN"
        finally:
            with self._lock:self._inflight.discard(symbol)

    def claim_urgent_native_hard_stop(self,symbol,*,term,holdings,position,evidence,max_quote_age,native_price_field):
        """Independent US hard-stop worker reads the shared current quote.

        A full FIFO or an old symbol DB offer cannot hide a fresh native
        price. No second socket, REST call, coalescing of admitted events or
        receiver-held DB lock. Existing quote ownership/freshness and order
        safety remain enforced by the runtime and common gateway.
        """
        rt=self._runtime
        if type(rt) not in (IsolatedUSSessionRuntime,IsolatedPreparedUSSessionRuntime) or symbol not in rt._workset.pb1_holdings:
            return BridgeClaim("US_URGENT_SCOPE_FENCED")
        if not self._supervisor.gate.is_current(self._supervisor.owner):
            return BridgeClaim("GENERATION_FENCED")
        try:
            q=self._supervisor.gate.read(rt._scope,symbol,now=rt._gate.clock(),
                max_source_age=max_quote_age,max_observed_age=max_quote_age,require_two_sided=False)
            if q is None or not self._current(q.event):return BridgeClaim("US_URGENT_NATIVE_QUOTE_UNAVAILABLE")
            result=rt.claim_urgent_hard_stop(q,term=term,holdings=holdings,position=position,evidence=evidence,
                max_quote_age=max_quote_age,native_price_field=native_price_field)
            return BridgeClaim(result.status,result.claim)
        except (ValueError,TypeError,AttributeError):return BridgeClaim("US_URGENT_NATIVE_QUOTE_UNPROVEN")

    def claim_urgent_native_kr_hard_stop(self,symbol,*,term,holdings,position,native_tick_id,native_price_field,
                                        max_quote_age,verified_quote_owner,verified_native_policy,order_type):
        """Independent native KR hard-stop worker reads the same shared quote."""
        rt=self._runtime
        if type(rt) is not IsolatedKRSessionRuntime or symbol not in rt._workset.pb1_holdings:
            return BridgeClaim("KR_URGENT_SCOPE_FENCED")
        if not self._supervisor.gate.is_current(self._supervisor.owner):return BridgeClaim("GENERATION_FENCED")
        try:
            q=self._supervisor.gate.read(rt._scope,symbol,now=rt._protection.clock(),
                max_source_age=max_quote_age,max_observed_age=max_quote_age,require_two_sided=False)
            if q is None or not self._current(q.event):return BridgeClaim("KR_URGENT_NATIVE_QUOTE_UNAVAILABLE")
            result=rt.claim_urgent_hard_stop(q,term=term,holdings=holdings,position=position,
                native_tick_id=native_tick_id,native_price_field=native_price_field,max_quote_age=max_quote_age,
                verified_quote_owner=verified_quote_owner,verified_native_policy=verified_native_policy,order_type=order_type)
            return BridgeClaim(result.status,result.claim)
        except (ValueError,TypeError,AttributeError):return BridgeClaim("KR_URGENT_NATIVE_QUOTE_UNPROVEN")

    def claim_protection(self,lane,*,term):
        if lane not in (Lane.PB1_PROTECTION,Lane.INFINITE_PROTECTION):
            return BridgeClaim("PROTECTION_ONLY")
        if not self._supervisor.gate.is_current(self._supervisor.owner):
            return BridgeClaim("GENERATION_FENCED")
        rt=self._runtime
        if rt._scope.market=="US" and lane is Lane.PB1_PROTECTION:
            from .us_stale_generation_advisory import IsolatedUSNativePreclaim
            result=rt.claim_next(lane,term=term,_native_preclaim=IsolatedUSNativePreclaim(self))
        else:
            result=rt.claim_next_infinite(term=term) if type(rt) is IsolatedKRSessionRuntime and lane is Lane.INFINITE_PROTECTION else rt.claim_next(lane,term=term)
        if result.status=="STALE_NATIVE_UNSTARTED_EXPIRED":
            with self._lock:self._fenced[result.retired_symbol]=self._fenced.get(result.retired_symbol,0)+1
            return BridgeClaim("STALE_NATIVE_CLAIM_RETIRED")
        if result.status=="STALE_NATIVE_UNSTARTED_DEFERRED":
            return BridgeClaim(result.status+":"+result.retirement_reason)
        if result.claim is None:return BridgeClaim(result.status)
        if result.claim.item.event.source_id!=self._supervisor.owner.source_id:
            try:returned=rt._inbox.finish(result.claim,retry=True)
            except Exception:returned=False
            return BridgeClaim("NON_NATIVE_CLAIM_RETURNED" if returned else "NON_NATIVE_CLAIM_UNCERTAIN")
        if not self._current(result.claim.item.event):
            symbol=result.claim.item.event.symbol
            if rt._scope.market=="US" and result.claim.lane is Lane.PB1_PROTECTION:
                from .us_stale_generation_advisory import retire_old_us_native
                # A prior started, urgent or adversarially requeued advisory
                # is not a proven never-sent event merely because the socket
                # generation changed. Keep unknown claims fenced.
                retired=bool(retire_old_us_native(self,symbol,claim=result.claim))
                if not retired:
                    with self._lock:self._stale_claims[symbol]=(result.claim,None,0.)
            else:
                # Existing independent KR/dedicated route is unchanged.
                try:retired=rt._inbox.finish(result.claim,retry=False)
                except Exception:retired=False
            with self._lock:self._fenced[symbol]=self._fenced.get(symbol,0)+1
            return BridgeClaim("STALE_NATIVE_CLAIM_RETIRED" if retired else "STALE_NATIVE_CLAIM_UNCERTAIN")
        if rt._scope.market=="US" and result.claim.lane is Lane.PB1_PROTECTION:
            with self._lock:
                hint=self._stale_claims.get(result.claim.item.event.symbol)
                if hint is not None and hint[0].token!=result.claim.token:
                    self._stale_claims.pop(result.claim.item.event.symbol,None)
        return BridgeClaim(result.status,result.claim)

    def reserve_kr_infinite_joint(self,claim,*,attempt_id,client_order_key,writer_term,
            holdings,witness,config,market_state,max_quote_age,
            custody_snapshot_id,verified_fresh_custody,verified_entry_authorized,
            cash_witness=None,cash_snapshot_id=None,fee_buffer=None,max_cash_age=None,
            verified_fresh_cash=False):
        """Native claimed KODEX event → one sell-first runtime reservation route."""
        rt=self._runtime
        if (type(rt) is not IsolatedKRSessionRuntime or not isinstance(claim,DurableDecisionClaim)
                or claim.lane is not Lane.INFINITE_PROTECTION or claim.scope!=rt._scope
                or not isinstance(claim.item,BoundDecisionInput) or claim.item.event.symbol!="122630"
                or claim.item.event.source_id!=self._supervisor.owner.source_id
                or not self._current(claim.item.event)):
            return KRInfiniteJointOutcome("KR_INF_JOINT_NATIVE_CLAIM_FENCED",attempt_id)
        return rt.reserve_infinite_joint(claim,attempt_id=attempt_id,client_order_key=client_order_key,
            writer_term=writer_term,holdings=holdings,witness=witness,config=config,market_state=market_state,
            max_quote_age=max_quote_age,verified_quote_owner=True,custody_snapshot_id=custody_snapshot_id,
            verified_fresh_custody=verified_fresh_custody,verified_entry_authorized=verified_entry_authorized,
            cash_witness=cash_witness,cash_snapshot_id=cash_snapshot_id,fee_buffer=fee_buffer,
            max_cash_age=max_cash_age,verified_fresh_cash=verified_fresh_cash)

    def health(self):
        with self._lock:
            symbols=set(self._queues)|set(self._overflow)|set(self._fenced)|set(self._blocked)
            return {s:dict(pending=len(self._queues.get(s,())),overflow=self._overflow.get(s,0),
                           fenced=self._fenced.get(s,0),blocked=self._blocked.get(s),
                           degraded=bool(self._overflow.get(s) or self._blocked.get(s)))
                    for s in sorted(symbols)}
