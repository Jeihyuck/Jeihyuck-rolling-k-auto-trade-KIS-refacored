"""Owned isolated US protection/recovery worker composition.

This does not implement a policy, authenticated source, real order transport,
or production scheduler. All protection authority stays in the existing
prepared runtime, bridge and order gateway. A caller supplies already
verified native policy witnesses and an isolated decision executor; a return
value from that executor is never treated as a fill or successful evaluation.
"""
from dataclasses import dataclass
from datetime import timedelta
from math import isfinite
from threading import Event, Lock, Thread, current_thread
from time import monotonic
from hashlib import sha256

import sqlalchemy as sa

from .decision_events import Lane, ClockSource
from .decision_payload import encode
from .native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
from .recovery_cadence import IsolatedRecoveryCadence
from .owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
from .owned_legacy_v2_observer import IsolatedOwnedLegacyV2Observer
from .owned_native_minute_entry import IsolatedOwnedNativeMinuteEntry
from .owned_terminal_buy_cash import IsolatedOwnedTerminalBuyCashCadence
from .us_prepared_session import IsolatedPreparedUSSessionRuntime
from .ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
from .us_prepared_protection import _digest
from . import owned_writer_defer as writer_defer


@dataclass(frozen=True)
class DriverStop:
    status: str
    pending: tuple[str,...]=()


class _IsolatedOwnedProtectionDriver:
    """One explicit, bounded isolated session owner; no TTL takeover.

    Receiver never runs a DB worker. A fixed worker per originally subscribed
    symbol drains that symbol's existing FIFO; newly admitted holdings can
    use an existing subscription. The ordinary protection pool is separate
    from independent urgent price checks and the dedicated strategy lane.
    Current receipt, historical audit and boundary recovery each have their
    own worker. No lock is held during a callback or source read.
    """
    _runtime_type=IsolatedPreparedUSSessionRuntime
    _dedicated_symbol="TQQQ"
    _market="US"
    _additional_completion_health=frozenset()
    _urgent_expected=frozenset({"holdings","position","evidence","max_quote_age","native_price_field"})

    def __init__(self, *, coordinator, bridge, recovery, evaluate, urgent_inputs,
                 term, interval=.05, protection_workers=2,balance_cadence=None,minute_entry=None,terminal_cash_cadence=None,tqqq_terminal_cash_cadence=None,
                 kodex_terminal_cash_cadence=None,legacy_observer=None):
        if (type(coordinator) is not IsolatedWSReconnectCoordinator or coordinator.bridge is not bridge
                or type(bridge) is not IsolatedNativeQuoteRuntimeBridge or type(recovery) is not IsolatedRecoveryCadence):
            raise ValueError("exact isolated bridge and recovery cadence required")
        rt=bridge._runtime
        if (type(rt) is not self._runtime_type or rt._scope.market!=self._market or rt._gateway.engine.dialect.name!="postgresql"
                or recovery._runtime is not rt.receipts
                or recovery._scope!=rt._scope or type(term) is not int or term!=rt._writer_term
                or not callable(evaluate) or not callable(urgent_inputs)
                or balance_cadence is not None and (type(balance_cadence) is not IsolatedOwnedNativeBalanceCadence
                    or balance_cadence._rt is not rt)
                or minute_entry is not None and (type(minute_entry) is not IsolatedOwnedNativeMinuteEntry or minute_entry._rt is not rt)
                or terminal_cash_cadence is not None and (type(terminal_cash_cadence) is not IsolatedOwnedTerminalBuyCashCadence
                    or terminal_cash_cadence._rt is not rt or terminal_cash_cadence._dedicated_tqqq or terminal_cash_cadence._dedicated_kodex)
                or tqqq_terminal_cash_cadence is not None and (self._market!="US"
                    or type(tqqq_terminal_cash_cadence) is not IsolatedOwnedTerminalBuyCashCadence
                    or tqqq_terminal_cash_cadence._rt is not rt or not tqqq_terminal_cash_cadence._dedicated_tqqq
                    or tqqq_terminal_cash_cadence is terminal_cash_cadence)
                or kodex_terminal_cash_cadence is not None and (self._market!="KR"
                    or type(kodex_terminal_cash_cadence) is not IsolatedOwnedTerminalBuyCashCadence
                    or kodex_terminal_cash_cadence._rt is not rt or not kodex_terminal_cash_cadence._dedicated_kodex
                    or kodex_terminal_cash_cadence is terminal_cash_cadence)
                or legacy_observer is not None and (self._market!="US" or type(legacy_observer) is not IsolatedOwnedLegacyV2Observer
                    or legacy_observer._rt is not rt or legacy_observer._balance is not balance_cadence)
                or type(interval) not in (int,float) or not isfinite(interval) or not .01<=interval<=5
                or type(protection_workers) is not int or not 1<=protection_workers<=4):
            raise ValueError("same exact session writer and bounded worker contract required")
        names=self._subscription_symbols(bridge)
        if not 1<=len(names)<=29:
            raise ValueError("bounded existing native subscription owner required")
        self._coordinator=coordinator;self._driver_token=None;self._close_controller_owner=None
        self._bridge=bridge;self._rt=rt;self._recovery=recovery;self._balance_cadence=balance_cadence
        self._terminal_cash_cadence=terminal_cash_cadence;self._tqqq_terminal_cash_cadence=tqqq_terminal_cash_cadence
        self._kodex_terminal_cash_cadence=kodex_terminal_cash_cadence
        if terminal_cash_cadence is not None and not terminal_cash_cadence._bind(self):
            raise ValueError("one terminal cash cadence per owned driver")
        if tqqq_terminal_cash_cadence is not None and not tqqq_terminal_cash_cadence._bind(self):
            raise ValueError("one dedicated TQQQ terminal cash cadence per owned driver")
        if kodex_terminal_cash_cadence is not None and not kodex_terminal_cash_cadence._bind(self):
            raise ValueError("one dedicated KODEX terminal cash cadence per owned driver")
        if balance_cadence is not None and not balance_cadence._bind(self):
            raise ValueError("one balance cadence per owned driver")
        self._legacy_observer=legacy_observer
        if legacy_observer is not None and not legacy_observer._bind(self):
            raise ValueError("one US missing-only legacy observer per owned driver")
        self._minute_entry=minute_entry;self._entry_wait_status="ENTRY_WAIT_NATIVE_SOURCE"
        if minute_entry is not None and not minute_entry._bind(self):raise ValueError("one minute producer per owned driver")
        self._evaluate=evaluate;self._urgent_inputs=urgent_inputs;self._term=term
        self._interval=interval;self._symbols=names;self._workers=protection_workers
        self._stop=Event();self._guard=Lock();self._stop_guard=Lock();self._threads={}
        self._state="NEW";self._lanes={};self._coverage={};self._symbol_faults={};self._urgent_schedule={}
        self._stop_bookkeeping_thread=None;self._stop_bookkeeping_status="NOT_REQUESTED"
        self._roster_checked=None;self._roster_due=0.;self._durable_held=()
        self._writer_deferred={};self._writer_retry_inflight=set();self._writer_retry_turn=True;self._writer_hint_identity={}
        self._wake={lane:Event() for lane in (Lane.PB1_PROTECTION,Lane.INFINITE_PROTECTION)}
        if minute_entry is not None:self._wake[Lane.ENTRY]=Event()
        self._versions={lane:0 for lane in self._wake}
        for ev in self._wake.values():ev.set()

    @staticmethod
    def _subscription_symbols(bridge):
        wanted=bridge._supervisor.ingress._wanted
        return tuple(sorted({sub.symbol for sub in wanted.values()}))

    def _protection_gate(self):return self._rt._protection_gate

    def _source_clock(self):return self._rt._gate.clock()

    def _active(self):
        rt=self._rt;gate=self._protection_gate()
        return (not self._stop.is_set() and gate.window.allows(
            rt._scope,Lane.PB1_PROTECTION,gate.clock()))

    def _native_active(self):
        return self._active() and self._bridge._supervisor.gate.is_current(self._bridge._supervisor.owner)

    def _owned_balance_active(self):
        """Native balance work requires this started exact driver lease.

        _native_active is also used before start, so it alone is not
        worker ownership. Snapshot guards release before any source call.
        """
        with self._guard:
            token=self._driver_token
            active=self._state=="ACTIVE_THREADS" and token is not None and not self._stop.is_set()
        if not active:return False
        with self._coordinator._lock:
            owns=(token is self._coordinator._driver_token and self._coordinator.bridge is self._bridge
                  and self._coordinator.supervisor is self._bridge._supervisor)
        return owns and self._native_active()

    def _wake_lane(self,lane):
        with self._guard:
            self._versions[lane]+=1
            self._wake[lane].set()

    def _receive(self):
        if not self._native_active():return "NATIVE_OR_SESSION_FENCED"
        rt=self._rt
        # Existing native subscription pump owns send pacing and retry. This
        # one receiver lane now owns both paced requests and correlated ACKs.
        # No quote is eligible before the gate accepts an actual native ACK.
        self._bridge._supervisor.send_step(now_mono=monotonic())
        outcome=self._bridge.receive_step(received_at=self._source_clock(),now_mono=monotonic())
        return outcome.ingress_status

    def _dispatch(self,symbol):
        if not self._native_active():return "NATIVE_OR_SESSION_FENCED"
        status=self._bridge.dispatch_one(symbol)
        if status in ("QUEUED","DUPLICATE"):
            lane=Lane.INFINITE_PROTECTION if symbol==self._dedicated_symbol else Lane.PB1_PROTECTION
            self._wake_lane(lane)
        return status

    def _writer_worker(self):
        with self._guard:
            return any(current_thread() is t for name,t in self._threads.items()
                if name.startswith(('pb1:','urgent:')))

    def _schedule_writer_retry(self,marker,previous):
        if marker is None or not self._writer_worker() or not writer_defer.retained(self,marker):return False
        now=writer_defer.fresh(self,marker)
        if now is None:return False
        stamp=monotonic();expiry=stamp+min(5.,(marker.deadline-now).total_seconds());count=0
        if previous is not None:
            old,_,prior_expiry,prior_count=previous
            if marker!=old:return False
            expiry=min(expiry,prior_expiry);count=prior_count+1
        due=stamp+max(.25,self._interval)
        if count>=12 or due>=expiry:return False
        symbol=marker.claim.item.event.symbol
        with self._guard:
            if self._stop.is_set() or self._state!='ACTIVE_THREADS':return False
            if self._coverage.get(symbol,{}).get('sequence',-1)>=marker.claim.item.event.sequence:return False
            other=self._writer_deferred.get(symbol)
            if other is not None and other[0].claim.token!=marker.claim.token:
                if other[0].claim.item.event.sequence>=marker.claim.item.event.sequence:return False
            self._writer_deferred[symbol]=(marker,due,expiry,count)
            self._writer_hint_identity[symbol]=(marker.claim.token,marker.claim.item.event.sequence)
            self._symbol_faults[symbol]='WRITER_DEFER_RETRY_SCHEDULED'
        return True

    def _writer_status_locked(self,marker,status):
        symbol=marker.claim.item.event.symbol;seq=marker.claim.item.event.sequence
        other=self._writer_hint_identity.get(symbol)
        if self._coverage.get(symbol,{}).get('sequence',-1)>=seq:return
        if other is not None and other!=(marker.claim.token,seq) and other[1]>=seq:return
        if status!='WRITER_DEFER_RETRY_SCHEDULED':self._symbol_faults[symbol]=status

    def _writer_debt_locked(self,marker,status):
        symbol=marker.claim.item.event.symbol;seq=marker.claim.item.event.sequence
        if self._writer_hint_identity.get(symbol)!=(marker.claim.token,seq):return
        self._writer_hint_identity.pop(symbol,None)
        if (self._coverage.get(symbol,{}).get('sequence',-1)<seq
                and self._symbol_faults.get(symbol)=='WRITER_DEFER_RETRY_SCHEDULED'):
            self._symbol_faults[symbol]=status

    def _take_writer_retry(self):
        if not self._writer_worker():return None
        stamp=monotonic()
        with self._guard:
            if not self._writer_retry_turn and self._wake[Lane.PB1_PROTECTION].is_set():
                self._writer_retry_turn=True;return None
            for symbol,hint in tuple(self._writer_deferred.items()):
                if hint[2]<=stamp:
                    self._writer_deferred.pop(symbol,None)
                    self._writer_debt_locked(hint[0],'WRITER_DEFER_EXPIRED_RETAINED')
            due=[(v[1],s,v) for s,v in self._writer_deferred.items() if v[1]<=stamp and s not in self._writer_retry_inflight]
            if not due:return None
            _,symbol,hint=min(due,key=lambda row:(row[0],row[1]))
            self._writer_deferred.pop(symbol);self._writer_retry_inflight.add(symbol)
            self._writer_retry_turn=False
            return hint

    def _run_writer_retry(self,hint):
        marker=hint[0];symbol=marker.claim.item.event.symbol
        status='WRITER_DEFER_RETRY_UNPROVEN_RETAINED'
        try:
            if monotonic()>=hint[2] or not writer_defer.retained(self,marker) or monotonic()>=hint[2]:return status
            if not self._owned_balance_active() or writer_defer.fresh(self,marker) is None or monotonic()>=hint[2]:return status
            status=self._execute(marker.claim,writer_retry=hint)
            return status
        finally:
            with self._guard:
                self._writer_retry_inflight.discard(symbol)
                if status!='WRITER_DEFER_RETRY_SCHEDULED':self._writer_debt_locked(marker,status)

    def _claim(self,lane):
        if not self._native_active():return "NATIVE_OR_SESSION_FENCED"
        if lane is Lane.PB1_PROTECTION:
            hint=self._take_writer_retry()
            if hint is not None:return self._run_writer_retry(hint)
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

    def _claim_entry(self):
        if self._minute_entry is None or not self._owned_balance_active():return "ENTRY_OWNER_FENCED"
        with self._guard:
            version=self._versions[Lane.ENTRY]
            if not self._wake[Lane.ENTRY].is_set():return self._entry_wait_status
        head=self._minute_entry.pending_head(self)
        if head not in ("ENTRY_NATIVE_HEAD_VERIFIED","ENTRY_EXACT_EXPIRED_HEAD_REVIEW","ENTRY_EXACT_PRIOR_SESSION_REVIEW"):
            with self._guard:
                if self._versions[Lane.ENTRY]==version:
                    self._entry_wait_status=head;self._wake[Lane.ENTRY].clear()
            return head
        claim=self._rt.claim_next(Lane.ENTRY,term=self._term)
        if claim.claim is None:
            if claim.status in ("PRIOR_SESSION_EXPIRED","US_ENTRY_MINUTE_EXPIRED_NO_ORDER"):
                # Existing exact retirement completed; bounded next loop, not catch-up.
                self._wake_lane(Lane.ENTRY)
            else:
                with self._guard:
                    if self._versions[Lane.ENTRY]==version:
                        self._entry_wait_status=claim.status;self._wake[Lane.ENTRY].clear()
            return claim.status
        try:return self._minute_entry.evaluate(self,claim.claim)
        finally:self._wake_lane(Lane.ENTRY)

    def _claim_urgent(self,symbol,inputs):
        return self._bridge.claim_urgent_native_hard_stop(symbol,term=self._term,**inputs)

    def _urgent(self,symbol):
        if not self._native_active():return "NATIVE_OR_SESSION_FENCED"
        if symbol not in self._rt._workset.pb1_holdings:return "NOT_PB1_HOLDING"
        # The input callback supplies already available native policy proof,
        # not an independent quote, cash or order authorization.
        inputs=self._urgent_inputs(symbol)
        if inputs is None:return "URGENT_INPUT_UNPROVEN"
        if not isinstance(inputs,dict) or set(inputs)!=self._urgent_expected:return "URGENT_INPUT_UNPROVEN"
        # Memory-only scheduling hint. A newly published event is checked
        # immediately; repeated busy/unproven checks on the same fresh event
        # are paced, not turned into cached authority. The actual bridge
        # independently rereads and validates the native source.
        gate=self._bridge._supervisor.gate;rt=self._rt
        q=gate.read(rt._scope,symbol,now=self._source_clock(),max_source_age=inputs["max_quote_age"],
            max_observed_age=inputs["max_quote_age"],require_two_sided=False)
        if q is None:return self._market+"_URGENT_NATIVE_QUOTE_UNAVAILABLE"
        key=(q.event.generation,q.event.sequence);now=monotonic()
        with self._guard:
            old=self._urgent_schedule.get(symbol)
            if old is not None and old[0]==key:
                if old[2]:return "URGENT_EVENT_ALREADY_LINKED"
                if now<old[1]:return "URGENT_RECHECK_NOT_DUE"
            self._urgent_schedule[symbol]=(key,now+max(.25,self._interval),False)
        claim=self._claim_urgent(symbol,inputs)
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
        rt=self._rt
        if claim.lane is Lane.INFINITE_PROTECTION:
            from .tqqq_health_evidence import dedicated_completion
            dedicated=dedicated_completion(rt,claim,self._term)
            if dedicated is not None:return dedicated
        inbox=rt._inbox;e=inbox.events;o=rt._sell.outcomes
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
        if row["state"]=="NO_ORDER" and claim.lane is Lane.INFINITE_PROTECTION:
            return "DEDICATED_NO_ORDER_HEALTH_UNVERIFIED"
        if row["state"]=="DONE":
            if (row["outcome_digest"]==digest and row["reservation_attempt"] is not None
                    and row["outcome_attempt"]==row["reservation_attempt"] and row["outcome_client"]==row["reservation_client"]
                    and row["action_key"]==row["reservation_action"] and row["qty"]==row["reservation_qty"]
                    and row["reservation_market"]=="US" and row["reservation_account"]==account
                    and row["reservation_symbol"]==symbol and row["reservation_term"]==self._term):
                return "EXACT_SELL_RESERVATION_LINK"
            return ("DEDICATED_BUY_OR_OTHER_HEALTH_UNVERIFIED" if claim.lane is Lane.INFINITE_PROTECTION
                    else "DONE_WITHOUT_EXACT_SELL_LINK")
        return "CLAIM_UNRESOLVED"

    def _execute(self,claim,*,writer_retry=None):
        symbol=claim.item.event.symbol
        # Existing decision executor owns all policy, reservation, final
        # freshness and fake-transport fences. The driver never calls a
        # transport, invents an identity, or uses a callback's string as proof.
        if not self._native_active():return ("WRITER_DEFER_RETRY_UNPROVEN_RETAINED" if writer_retry is not None else "CLAIM_RETAINED_SESSION_OR_NATIVE_FENCED")
        writer_marker=writer_retry[0] if writer_retry is not None else None
        try:
            capture,token=(writer_defer.begin(self._rt._sell,claim)
                if claim.lane is Lane.PB1_PROTECTION and self._writer_worker() and self._owned_balance_active()
                else (None,None))
            try:
                if writer_retry is not None and (capture is None or writer_defer.fresh(self,writer_retry[0]) is None
                        or not self._owned_balance_active() or monotonic()>=writer_retry[2]):
                    return 'WRITER_DEFER_RETRY_UNPROVEN_RETAINED'
                self._evaluate(claim)
            finally:writer_defer.end(token)
            status=self._exact_completion(claim)
            if status=='CLAIM_UNRESOLVED' and capture is not None and capture.count==1 and capture.marker is not None:
                writer_marker=capture.marker
                if self._schedule_writer_retry(capture.marker,writer_retry):
                    status='WRITER_DEFER_RETRY_SCHEDULED'
                else:status='WRITER_DEFER_RETRY_UNPROVEN_RETAINED'
        except Exception as exc:
            with self._guard:
                if writer_marker is None:self._symbol_faults[symbol]=type(exc).__name__
                else:self._writer_status_locked(writer_marker,'WRITER_DEFER_RETRY_EVALUATOR_ERROR_RETAINED')
            raise
        if status in ("CANONICAL_HOLD_RECORDED","EXACT_SELL_RESERVATION_LINK",
                      "CANONICAL_DEDICATED_HOLD_RECORDED","EXACT_DEDICATED_BUY_RESERVATION_LINK") or status in self._additional_completion_health:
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
            with self._guard:
                if writer_marker is None:self._symbol_faults[symbol]=status
                else:self._writer_status_locked(writer_marker,status)
        return status

    def _monitor_roster(self):
        """Independent read-only health, never an economic/entry proof."""
        now=monotonic()
        with self._guard:
            if now<self._roster_due:return "ROSTER_NOT_DUE"
            self._roster_due=now+.5
        rt=self._rt;g=rt._gateway;w=g.writer;c=g.custody
        key=dict(market=self._market,account=sha256(rt._scope.account.encode()).hexdigest())
        try:
            with g.engine.connect() as db:
                rows=db.execute(sa.select(w.c.epoch,w.c.term,c.c.symbol).select_from(w.outerjoin(c,
                    sa.and_(w.c.market==c.c.market,w.c.account==c.c.account,c.c.holding>0))).where(g._where(w,key))).all()
            if not rows or any(x.epoch!=rt._scope.epoch or x.term!=self._term for x in rows):
                raise ValueError("roster writer unproven")
            held=tuple(sorted({x.symbol for x in rows if x.symbol is not None}))
        except Exception:
            with self._guard:self._roster_checked=None
            raise
        with self._guard:
            self._durable_held=held;self._roster_checked=now  # conservative query-start age, not completion
        return "DURABLE_ROSTER_OBSERVED"

    def _recovery_step(self,method,*,current=False):
        result=method()
        if result.status!="RAN":return result.status
        detail=result.result
        if (current and self._balance_cadence is not None and hasattr(detail,"attempts")
                and any(getattr(a,"status",None)=="APPLIED" for a in detail.attempts)):
            self._balance_cadence.note_current_receipt(self)
        if (current and self._terminal_cash_cadence is not None and hasattr(detail,"attempts")
                and any(getattr(a,"status",None)=="APPLIED" for a in detail.attempts)):
            self._terminal_cash_cadence.note_current_receipt(self)
        if (current and self._tqqq_terminal_cash_cadence is not None and hasattr(detail,"attempts")
                and any(getattr(a,"status",None)=="APPLIED" for a in detail.attempts)):
            self._tqqq_terminal_cash_cadence.note_current_receipt(self)
        if (current and self._kodex_terminal_cash_cadence is not None and hasattr(detail,"attempts")
                and any(getattr(a,"status",None)=="APPLIED" for a in detail.attempts)):
            self._kodex_terminal_cash_cadence.note_current_receipt(self)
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
            if self._state!="NEW" or self._recovery.stop_requested or not self._native_active():return False
            if not self._recovery._claim_driver(self):return False
            try:token=self._coordinator._claim_driver_bridge(self._bridge)
            except Exception:
                self._recovery._release_unstarted_driver(self)
                raise
            if token is None:
                self._recovery._release_unstarted_driver(self)
                return False
            self._driver_token=token
            steps={"receiver":self._receive,"durable_roster_health":self._monitor_roster,
                "infinite":lambda:self._claim(Lane.INFINITE_PROTECTION),
                "current_receipts":lambda:self._recovery_step(self._recovery.run_current,current=True),
                "historical_audit":lambda:self._recovery_step(self._recovery.run_audit),
                "boundary":lambda:self._recovery_step(self._recovery.run_boundary)}
            if self._balance_cadence is not None:
                steps["native_balance"]=lambda:self._balance_cadence.step(self)
            if self._legacy_observer is not None:
                steps["legacy_v2_observer"]=lambda:self._legacy_observer.step(self)
            if self._minute_entry is not None:
                steps["entry"]=self._claim_entry
                steps.update({f"minute:{i}":lambda:self._minute_entry.step(self) for i in range(self._minute_entry._workers)})
            if self._terminal_cash_cadence is not None:
                steps["native_terminal_cash"]=lambda:self._terminal_cash_cadence.step(self)
            if self._tqqq_terminal_cash_cadence is not None:
                steps["native_tqqq_terminal_cash"]=lambda:self._tqqq_terminal_cash_cadence.step(self)
            if self._kodex_terminal_cash_cadence is not None:
                steps["native_kodex_terminal_cash"]=lambda:self._kodex_terminal_cash_cadence.step(self)
            steps.update({f"dispatch:{s}":lambda s=s:self._dispatch(s) for s in self._symbols})
            steps.update({f"urgent:{s}":lambda s=s:self._urgent(s) for s in self._symbols})
            steps.update({f"pb1:{i}":lambda:self._claim(Lane.PB1_PROTECTION) for i in range(self._workers)})
            self._lanes={name:dict(calls=0,errors=0,last_start=None,last_finish=None,
                last_status=None,last_error=None,active=False) for name in steps}
            self._threads={name:Thread(target=self._loop,args=(name,fn),name="cc-v4-"+name,daemon=True)
                for name,fn in steps.items()}
            self._state="ACTIVE_THREADS"
            try:
                for t in self._threads.values():t.start()
            except Exception:
                self._stop.set();self._state="STOP_PENDING";self._writer_deferred.clear();self._writer_hint_identity.clear()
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
            self._stop.set();self._state="STOP_PENDING";self._writer_deferred.clear();self._writer_hint_identity.clear()
            if not self._recovery.request_stop(self):
                return DriverStop("STOP_PENDING",("boundary_stop_owner_unproven",))
            threads=tuple(self._threads.items())
        deadline=monotonic()+timeout
        for _,thread in threads:
            if thread.ident is not None and thread is not current_thread():thread.join(max(0.,deadline-monotonic()))
        pending=tuple(name for name,thread in threads if thread.is_alive())
        if pending:return DriverStop("STOP_PENDING",pending)
        if not self._finish_stop_bookkeeping(deadline):
            return DriverStop("STOP_PENDING",("boundary_stop_bookkeeping",))
        # Only actual thread termination and discharge of any known owned
        # boundary metadata permits trying the exact socket
        # closure/lease retirement, never cancellation or clock takeover.
        try:retired=self._coordinator._retire_driver_bridge(self._bridge,self._driver_token)
        except Exception:retired=False
        with self._guard:
            self._state="STOPPED" if retired else "STOP_UNPROVEN"
            return DriverStop(self._state)

    def _finish_stop_bookkeeping(self,deadline):
        """Preserve exact old handle across bounded stop calls.

        Only one metadata-only finalizer may be alive. Caller timeout is
        independent of database bookkeeping time; no source worker or new
        recovery batch is launched after the cadence stop seal.
        """
        thread=self._stop_bookkeeping_thread
        if thread is not None and thread.is_alive():
            thread.join(max(0.,deadline-monotonic()))
            if thread.is_alive():return False
        if not self._recovery.stop_bookkeeping_pending(self):
            with self._guard:self._stop_bookkeeping_status="STOP_BOOKKEEPING_CLEAR"
            return True
        if monotonic()>=deadline:return False
        def finish():
            try:status=self._recovery.finalize_stop_bookkeeping(self).status
            except Exception:status="STOP_BOOKKEEPING_UNPROVEN"
            with self._guard:self._stop_bookkeeping_status=status
        with self._guard:self._stop_bookkeeping_status="STOP_BOOKKEEPING_PENDING"
        thread=Thread(target=finish,name="cc-v4-boundary-stop-bookkeeping",daemon=True)
        self._stop_bookkeeping_thread=thread
        try:thread.start()
        except Exception:
            self._stop_bookkeeping_thread=None
            with self._guard:self._stop_bookkeeping_status="STOP_BOOKKEEPING_UNPROVEN"
            return False
        thread.join(max(0.,deadline-monotonic()))
        if thread.is_alive():return False
        return not self._recovery.stop_bookkeeping_pending(self)

    def _health_clock(self):
        """Diagnostic only; the runtime still owns all order-policy clocks."""
        return self._source_clock()

    def _feed_health(self):
        """Memory-only diagnostics; no caller clock under the publisher lock."""
        rt=self._rt;s=self._bridge._supervisor;gate=s.gate
        expected={x.symbol:x.exchange for x in s.ingress._wanted.values()}
        workers=set(self._symbols)
        # Gather local immutable quotes, then take one final cheap gate
        # snapshot for ACK/event-current. The caller clock may stall: invoke
        # it OUTSIDE the publisher lock and conservatively include the wall
        # delay before the final snapshot in the diagnostic age.
        sampled={}
        for symbol in sorted(set(expected)&workers):
            sampled[symbol]=gate.read(rt._scope,symbol,now=self._health_clock(),max_source_age=timedelta(seconds=5),
                max_observed_age=timedelta(seconds=5),require_two_sided=True)
        clock_started=monotonic()
        post=self._health_clock()
        with gate._lock:
            owner_current=gate._active.get(s.owner.scope)==s.owner
            acks=dict(gate._acks.get(s.owner.scope,{})) if owner_current else {}
            current={symbol: q is not None and gate.is_event_current(s.owner,q.event) for symbol,q in sampled.items()}
            gate_snapshot=monotonic()
        clock_delay=timedelta(seconds=max(0.,gate_snapshot-clock_started))
        # Re-read the current runtime and latest independently observed
        # positive durable holdings after the potentially slow local reads.
        final_expected={x.symbol:x.exchange for x in s.ingress._wanted.values()}
        runtime_required=set(rt._workset.pb1_holdings)|set(rt._workset.infinite_holdings)
        with self._guard:
            durable=set(self._durable_held);checked=self._roster_checked
        required=runtime_required|durable
        runtime_missing=tuple(sorted(durable-runtime_required))
        missing=tuple(sorted(required-(workers&set(final_expected))))
        unchanged=expected==final_expected and set(final_expected)==workers
        ack_ready=owner_current and unchanged and all(acks.get(k)==v and k in acks for k,v in final_expected.items())
        feed={}
        for symbol in sorted(set(final_expected)|required):
            if symbol not in workers or symbol not in final_expected:feed[symbol]="MISSING_SUBSCRIPTION_WORKER";continue
            if symbol not in acks or acks[symbol]!=final_expected[symbol]:feed[symbol]="ACK_PENDING";continue
            q=sampled.get(symbol)
            fresh=(q is not None and current.get(symbol,False) and q.event.clock_source is ClockSource.NATIVE_EXCHANGE
                and q.event.source_at<=q.event.observed_at<=post
                and post-q.event.source_at+clock_delay<=timedelta(seconds=5)
                and post-q.event.observed_at+clock_delay<=timedelta(seconds=5))
            feed[symbol]="FRESH_NATIVE_TWO_SIDED" if fresh else "FRESH_NATIVE_UNPROVEN"
        owner_current=owner_current and gate.is_current(s.owner)
        ack_ready=ack_ready and owner_current
        end=monotonic();durable_current=checked is not None and end-checked<=2.
        snapshot_recent=end-gate_snapshot<=1.
        roster_current=durable_current and unchanged and not missing and not runtime_missing and required<=set(final_expected)
        # No second caller-clock invocation after final measurement. Use
        # the already observed clock with conservative elapsed time for the
        # pure session-window check and every captured quote age.
        conservative_now=post+timedelta(seconds=max(0.,end-clock_started))
        session_active=not self._stop.is_set() and self._protection_gate().window.allows(
            rt._scope,Lane.PB1_PROTECTION,conservative_now)
        for symbol,q in sampled.items():
            if feed.get(symbol)=="FRESH_NATIVE_TWO_SIDED" and (
                    conservative_now-q.event.source_at>timedelta(seconds=5)
                    or conservative_now-q.event.observed_at>timedelta(seconds=5)):
                feed[symbol]="FRESH_NATIVE_UNPROVEN"
        ready=owner_current and session_active and ack_ready and roster_current and snapshot_recent and all(v=="FRESH_NATIVE_TWO_SIDED" for v in feed.values())
        return dict(owner_current=owner_current,subscription_ready=ack_ready,roster_current=roster_current,
            roster_unchanged=unchanged,missing_required=missing,required_symbols=tuple(sorted(required)),
            durable_roster_current=durable_current,durable_held=tuple(sorted(durable)),runtime_missing=runtime_missing,
            roster_checked_age_ms=(end-checked)*1000 if checked is not None else None,
            feed_snapshot_age_ms=(end-gate_snapshot)*1000,
            native_current=ready,feed=feed)

    def health(self):
        now=monotonic()
        try:feed=self._feed_health()
        except Exception:
            feed=dict(owner_current=False,subscription_ready=False,roster_current=False,roster_unchanged=False,
                missing_required=(),required_symbols=(),durable_roster_current=False,durable_held=(),runtime_missing=(),
                roster_checked_age_ms=None,feed_snapshot_age_ms=None,native_current=False,feed={})
        balance=self._balance_cadence.health() if self._balance_cadence is not None else None
        legacy=self._legacy_observer.health() if self._legacy_observer is not None else None
        minutes=self._minute_entry.health() if self._minute_entry is not None else None
        with self._guard:
            now=monotonic();state=self._state
            if state=="ACTIVE_THREADS":
                state="NATIVE_READY" if feed["native_current"] else ("NATIVE_OR_SESSION_FENCED" if not feed["owner_current"] else
                    "ROSTER_UNPROVEN" if not feed["durable_roster_current"] else
                    "DEGRADED_REQUIRED_ROSTER" if not feed["roster_current"] else
                    "ACK_PENDING" if not feed["subscription_ready"] else "WAIT_FRESH_NATIVE")
            statuses={}
            for symbol in feed["required_symbols"]:
                record=self._coverage.get(symbol)
                if symbol in feed["runtime_missing"]:statuses[symbol]="UNADMITTED_DURABLE_HOLDING"
                elif symbol in feed["missing_required"]:statuses[symbol]="MISSING_SUBSCRIPTION_WORKER"
                elif symbol in self._symbol_faults:statuses[symbol]=self._symbol_faults[symbol]
                elif symbol in self._rt._workset.infinite_holdings and record is None:statuses[symbol]="DEDICATED_HEALTH_UNVERIFIED"
                elif record is None:statuses[symbol]="NO_VERIFIED_COMPLETION"
                else:statuses[symbol]="LAST_"+record["last_status"]
            return dict(state=state,worker_state=self._state,**feed,protection_status=statuses,balance_cadence=balance,legacy_v2_observer=legacy,minute_entry=minutes,
                recovery_stop_bookkeeping=self._stop_bookkeeping_status,
                lanes={k:dict(v) for k,v in self._lanes.items()},
                symbol_faults=dict(self._symbol_faults),
                protection={k:dict(v,age_ms=(now-v["last"])*1000 if v["last"] is not None else None)
                    for k,v in self._coverage.items()})


class IsolatedUSSessionDriver(_IsolatedOwnedProtectionDriver):
    """Exact audited US owner; common pacing/ownership reused by KR only."""
