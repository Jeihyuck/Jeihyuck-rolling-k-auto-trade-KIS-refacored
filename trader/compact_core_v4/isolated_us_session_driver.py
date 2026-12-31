"""Owned isolated US protection/recovery worker composition.

This does not implement a policy, authenticated source, real order transport,
or production scheduler. All protection authority stays in the existing
prepared runtime, bridge and order gateway. A caller supplies already
verified native policy witnesses and an isolated decision executor; a return
value from that executor is never treated as a fill or successful evaluation.
"""
from dataclasses import dataclass
from math import isfinite
from threading import Event, Lock, Thread, current_thread
from time import monotonic
from hashlib import sha256

import sqlalchemy as sa

from .decision_events import Lane
from .decision_payload import encode
from .native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
from .recovery_cadence import IsolatedRecoveryCadence
from .us_prepared_session import IsolatedPreparedUSSessionRuntime
from .ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
from .us_prepared_protection import _digest


@dataclass(frozen=True)
class DriverStop:
    status: str
    pending: tuple[str,...]=()


class IsolatedUSSessionDriver:
    """One explicit, bounded isolated session owner; no TTL takeover.

    Receiver never runs a DB worker. A fixed worker per originally subscribed
    symbol drains that symbol's existing FIFO; newly admitted holdings can
    use an existing subscription. The ordinary protection pool is separate
    from independent urgent price checks and the dedicated strategy lane.
    Current receipt, historical audit and boundary recovery each have their
    own worker. No lock is held during a callback or source read.
    """
    def __init__(self, *, coordinator, bridge, recovery, evaluate, urgent_inputs,
                 term, interval=.05, protection_workers=2):
        if (type(coordinator) is not IsolatedWSReconnectCoordinator or coordinator.bridge is not bridge
                or type(bridge) is not IsolatedNativeQuoteRuntimeBridge or type(recovery) is not IsolatedRecoveryCadence):
            raise ValueError("exact isolated bridge and recovery cadence required")
        rt=bridge._runtime
        if (type(rt) is not IsolatedPreparedUSSessionRuntime or rt._gateway.engine.dialect.name!="postgresql"
                or recovery._runtime is not rt.receipts
                or recovery._scope!=rt._scope or type(term) is not int or term!=rt._writer_term
                or not callable(evaluate) or not callable(urgent_inputs)
                or type(interval) not in (int,float) or not isfinite(interval) or not .01<=interval<=5
                or type(protection_workers) is not int or not 1<=protection_workers<=4):
            raise ValueError("same exact session writer and bounded worker contract required")
        names=self._subscription_symbols(bridge)
        if not 1<=len(names)<=29:
            raise ValueError("bounded existing native subscription owner required")
        self._coordinator=coordinator;self._driver_token=None
        self._bridge=bridge;self._rt=rt;self._recovery=recovery
        self._evaluate=evaluate;self._urgent_inputs=urgent_inputs;self._term=term
        self._interval=interval;self._symbols=names;self._workers=protection_workers
        self._stop=Event();self._guard=Lock();self._stop_guard=Lock();self._threads={}
        self._state="NEW";self._lanes={};self._coverage={};self._symbol_faults={};self._urgent_schedule={}
        self._wake={lane:Event() for lane in (Lane.PB1_PROTECTION,Lane.INFINITE_PROTECTION)}
        self._versions={lane:0 for lane in self._wake}
        for ev in self._wake.values():ev.set()

    @staticmethod
    def _subscription_symbols(bridge):
        wanted=bridge._supervisor.ingress._wanted
        return tuple(sorted({sub.symbol for sub in wanted.values()}))

    def _active(self):
        rt=self._rt
        return (not self._stop.is_set() and rt._protection_gate.window.allows(
            rt._scope,Lane.PB1_PROTECTION,rt._protection_gate.clock()))

    def _native_active(self):
        return (self._active() and self._bridge._supervisor.gate.is_current(self._bridge._supervisor.owner)
                and self._subscription_symbols(self._bridge)==self._symbols)

    def _wake_lane(self,lane):
        with self._guard:
            self._versions[lane]+=1
            self._wake[lane].set()

    def _receive(self):
        if not self._native_active():return "NATIVE_OR_SESSION_FENCED"
        rt=self._rt
        outcome=self._bridge.receive_step(received_at=rt._gate.clock(),now_mono=monotonic())
        return outcome.ingress_status

    def _dispatch(self,symbol):
        if not self._native_active():return "NATIVE_OR_SESSION_FENCED"
        status=self._bridge.dispatch_one(symbol)
        if status in ("QUEUED","DUPLICATE"):
            lane=Lane.INFINITE_PROTECTION if symbol=="TQQQ" else Lane.PB1_PROTECTION
            self._wake_lane(lane)
        return status

    def _claim(self,lane):
        if not self._native_active():return "NATIVE_OR_SESSION_FENCED"
        with self._guard:
            version=self._versions[lane]
            if not self._wake[lane].is_set():return "WAIT_NATIVE_INPUT"
        claim=self._bridge.claim_protection(lane,term=self._term)
        if claim.claim is None:
            if claim.status=="EMPTY_OR_BUSY":
                with self._guard:
                    if self._versions[lane]==version:self._wake[lane].clear()
            return claim.status
        try:return self._execute(claim.claim)
        finally:
            # An older same-symbol row can become eligible after a completion.
            # Claim-level uncertainty remains in the durable inbox; never
            # manufacture a retirement, retry or takeover on an exception.
            self._wake_lane(lane)

    def _urgent(self,symbol):
        if not self._native_active():return "NATIVE_OR_SESSION_FENCED"
        if symbol not in self._rt._workset.pb1_holdings:return "NOT_PB1_HOLDING"
        # The input callback supplies already available native policy proof,
        # not an independent quote, cash or order authorization.
        inputs=self._urgent_inputs(symbol)
        if inputs is None:return "URGENT_INPUT_UNPROVEN"
        expected={"holdings","position","evidence","max_quote_age","native_price_field"}
        if not isinstance(inputs,dict) or set(inputs)!=expected:return "URGENT_INPUT_UNPROVEN"
        # Memory-only scheduling hint. A newly published event is checked
        # immediately; repeated busy/unproven checks on the same fresh event
        # are paced, not turned into cached authority. The actual bridge
        # independently rereads and validates the native source.
        gate=self._bridge._supervisor.gate;rt=self._rt
        q=gate.read(rt._scope,symbol,now=rt._gate.clock(),max_source_age=inputs["max_quote_age"],
            max_observed_age=inputs["max_quote_age"],require_two_sided=False)
        if q is None:return "US_URGENT_NATIVE_QUOTE_UNAVAILABLE"
        key=(q.event.generation,q.event.sequence);now=monotonic()
        with self._guard:
            old=self._urgent_schedule.get(symbol)
            if old is not None and old[0]==key:
                if old[2]:return "URGENT_EVENT_ALREADY_LINKED"
                if now<old[1]:return "URGENT_RECHECK_NOT_DUE"
            self._urgent_schedule[symbol]=(key,now+max(.25,self._interval),False)
        claim=self._bridge.claim_urgent_native_hard_stop(symbol,term=self._term,**inputs)
        if claim.claim is None:return claim.status
        try:
            status=self._execute(claim.claim)
            if status=="EXACT_SELL_RESERVATION_LINK":
                event=claim.claim.item.event
                with self._guard:self._urgent_schedule[symbol]=((event.generation,event.sequence),now,True)
            return status
        finally:self._wake_lane(Lane.PB1_PROTECTION)

    def _exact_completion(self,claim):
        """Read-only diagnostic; never an authorization or economic result."""
        rt=self._rt;inbox=rt._inbox;e=inbox.events;o=rt._sell.outcomes
        r=rt._gateway.reservations
        body,digest=encode(claim.item)
        key=inbox.key(claim.scope,claim.lane);symbol=claim.item.event.symbol
        account=sha256(claim.scope.account.encode()).hexdigest()
        with inbox.engine.connect() as db:
            row=db.execute(sa.select(e.c.state,e.c.no_order_reason,e.c.coverage_proof,e.c.coverage_digest,
                o.c.digest.label("outcome_digest"),o.c.action_key.label("action_key"),o.c.qty.label("qty"),
                r.c.attempt_id.label("reservation_attempt"),r.c.client_key.label("reservation_client"),
                r.c.action_key.label("reservation_action"),r.c.requested.label("reservation_qty"),
                r.c.market.label("reservation_market"),r.c.account.label("reservation_account"),
                r.c.symbol.label("reservation_symbol"),r.c.writer_term.label("reservation_term"),
                o.c.attempt_id.label("outcome_attempt"),o.c.client_key.label("outcome_client")
            ).select_from(e.outerjoin(o,o.c.identity==e.c.identity).outerjoin(r,r.c.attempt_id==o.c.attempt_id)
            ).where(e.c.identity==claim.identity,e.c.lane_key==key,e.c.symbol==symbol,
                     e.c.digest==digest,e.c.payload==body)).mappings().one_or_none()
        if row is None:return "EXACT_EVENT_UNPROVEN"
        if row["state"]=="NO_ORDER" and claim.lane is Lane.PB1_PROTECTION:
            proof=row["coverage_proof"]
            try:
                if (isinstance(proof,dict) and _digest(proof)==row["coverage_digest"]
                        and proof["kind"]=="US_STANDARD_HOLD_COVERAGE_V1" and proof["event_id"]==claim.identity
                        and proof["event_digest"]==digest and proof["account"]==account
                        and proof["epoch"]==claim.scope.epoch and proof["date"]==claim.scope.trading_date.isoformat()
                        and proof["symbol"]==symbol and proof["lane_term"]==claim.term
                        and proof["writer_term"]==self._term and proof["reason"]==row["no_order_reason"]):
                    return "CANONICAL_HOLD_RECORDED"
            except (TypeError,ValueError,KeyError):pass
            return "NO_ORDER_WITHOUT_CANONICAL_COVERAGE"
        if row["state"]=="DONE":
            if (row["outcome_digest"]==digest and row["reservation_attempt"] is not None
                    and row["outcome_attempt"]==row["reservation_attempt"] and row["outcome_client"]==row["reservation_client"]
                    and row["action_key"]==row["reservation_action"] and row["qty"]==row["reservation_qty"]
                    and row["reservation_market"]=="US" and row["reservation_account"]==account
                    and row["reservation_symbol"]==symbol and row["reservation_term"]==self._term):
                return "EXACT_SELL_RESERVATION_LINK"
            return "DONE_WITHOUT_EXACT_SELL_LINK"
        return "CLAIM_UNRESOLVED"

    def _execute(self,claim):
        symbol=claim.item.event.symbol
        # Existing decision executor owns all policy, reservation, final
        # freshness and fake-transport fences. The driver never calls a
        # transport, invents an identity, or uses a callback's string as proof.
        if not self._native_active():return "CLAIM_RETAINED_SESSION_OR_NATIVE_FENCED"
        try:
            self._evaluate(claim)
            status=self._exact_completion(claim)
        except Exception as exc:
            with self._guard:self._symbol_faults[symbol]=type(exc).__name__
            raise
        if status in ("CANONICAL_HOLD_RECORDED","EXACT_SELL_RESERVATION_LINK"):
            now=monotonic()
            with self._guard:
                record=self._coverage.setdefault(symbol,dict(count=0,last=None,max_gap_ms=None,last_status=None,sequence=-1))
                # Health counts only a newer exact event in this fixed native
                # owner generation. An older/stale retry completed by another
                # worker cannot extend the observed decision cadence.
                if claim.item.event.sequence>record["sequence"]:
                    prior=record["last"]
                    if prior is not None:
                        record["max_gap_ms"]=max(record["max_gap_ms"] or 0.,(now-prior)*1000)
                    record.update(count=record["count"]+1,last=now,last_status=status,sequence=claim.item.event.sequence)
                    self._symbol_faults.pop(symbol,None)
        else:
            with self._guard:self._symbol_faults[symbol]=status
        return status

    def _recovery_step(self,method):
        result=method()
        if result.status!="RAN":return result.status
        detail=result.result
        if hasattr(detail,"finalization"):
            return "RAN_"+str(detail.finalization or detail.selection)
        if hasattr(detail,"attempts") and any(getattr(a,"status",None)!="APPLIED" for a in detail.attempts):
            return "RAN_WITH_DEFER_OR_REVIEW"
        return "RAN_INVOCATION"

    def _loop(self,name,callback):
        # Completion-based pacing; no missed-slot catch-up.
        while not self._stop.is_set():
            started=monotonic()
            with self._guard:
                rec=self._lanes[name];rec["calls"]+=1;rec["last_start"]=started;rec["active"]=True
            try:
                status=callback()
                fault=None
            except Exception as exc:
                # A failed source/evaluator does not clear any claim and
                # cannot terminate another lane. Exception class only.
                status="WORKER_ERROR";fault=type(exc).__name__
            ended=monotonic()
            with self._guard:
                rec=self._lanes[name];rec["active"]=False;rec["last_finish"]=ended;rec["last_status"]=status
                if fault is not None:rec["errors"]+=1;rec["last_error"]=fault
            if self._stop.wait(self._interval):break

    def start(self):
        with self._guard:
            if self._state!="NEW" or not self._native_active():return False
            token=self._coordinator._claim_driver_bridge(self._bridge)
            if token is None:return False
            self._driver_token=token
            steps={"receiver":self._receive,"infinite":lambda:self._claim(Lane.INFINITE_PROTECTION),
                "current_receipts":lambda:self._recovery_step(self._recovery.run_current),
                "historical_audit":lambda:self._recovery_step(self._recovery.run_audit),
                "boundary":lambda:self._recovery_step(self._recovery.run_boundary)}
            steps.update({f"dispatch:{s}":lambda s=s:self._dispatch(s) for s in self._symbols})
            steps.update({f"urgent:{s}":lambda s=s:self._urgent(s) for s in self._symbols})
            steps.update({f"pb1:{i}":lambda:self._claim(Lane.PB1_PROTECTION) for i in range(self._workers)})
            self._lanes={name:dict(calls=0,errors=0,last_start=None,last_finish=None,
                last_status=None,last_error=None,active=False) for name in steps}
            self._threads={name:Thread(target=self._loop,args=(name,fn),name="cc-v4-"+name,daemon=True)
                for name,fn in steps.items()}
            self._state="RUNNING"
            try:
                for t in self._threads.values():t.start()
            except Exception:
                self._stop.set();self._state="STOP_PENDING"
                return False
        return True

    def stop(self,*,timeout=5.):
        if not self._stop_guard.acquire(blocking=False):return DriverStop("STOP_IN_PROGRESS")
        try:return self._stop_owned(timeout)
        finally:self._stop_guard.release()

    def _stop_owned(self,timeout):
        if type(timeout) not in (int,float) or not isfinite(timeout) or not 0<=timeout<=30:
            raise ValueError("bounded owned worker stop wait required")
        with self._guard:
            if self._state=="NEW":return DriverStop("NOT_STARTED")
            if self._state=="STOPPED":return DriverStop("STOPPED")
            self._stop.set();self._state="STOP_PENDING"
            threads=tuple(self._threads.items())
        deadline=monotonic()+timeout
        for _,thread in threads:
            if thread.ident is not None and thread is not current_thread():thread.join(max(0.,deadline-monotonic()))
        pending=tuple(name for name,thread in threads if thread.is_alive())
        if pending:return DriverStop("STOP_PENDING",pending)
        # Only actual thread termination permits trying the exact socket
        # closure/lease retirement, never cancellation or clock takeover.
        try:retired=self._coordinator._retire_driver_bridge(self._bridge,self._driver_token)
        except Exception:retired=False
        with self._guard:
            self._state="STOPPED" if retired else "STOP_UNPROVEN"
            return DriverStop(self._state)

    def health(self):
        now=monotonic()
        try:
            native=self._native_active();roster=self._subscription_symbols(self._bridge)==self._symbols
        except Exception:
            native=False;roster=False
        with self._guard:
            return dict(state=self._state,native_current=native,
                roster_current=roster,
                lanes={k:dict(v) for k,v in self._lanes.items()},
                symbol_faults=dict(self._symbol_faults),
                protection={k:dict(v,age_ms=(now-v["last"])*1000 if v["last"] is not None else None)
                    for k,v in self._coverage.items()})
