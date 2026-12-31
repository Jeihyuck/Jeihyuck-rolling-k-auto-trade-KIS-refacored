"""Explicit isolated US AM→PM immutable owner handoff.

No live source, scheduler or extra economics. An admitted old boundary is
sealed/drained using the exact #858 handle while healthy full-day protection
continues. New runtime and socket are constructed only after actual joined
closure; native account proof is acquired afresh, not copied from AM.
"""
from dataclasses import replace
from datetime import timedelta
import json
from math import isfinite
from threading import Lock
from time import monotonic
from uuid import uuid4

import sqlalchemy as sa

from .decision_events import Lane
from .us_session_gate import USSessionWindow
from .us_prepared_session import IsolatedPreparedUSSessionRuntime
from .durable_us_prep import IsolatedUSPrepJournal
from .holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from .balance_custody_evidence import account_source_digest
from .balance_poll import IsolatedBalancePoll
from .native_ws_ingress import NativeSubscription
from .ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
from .ws_owner import WSPhase
from .isolated_us_session_driver import IsolatedUSSessionDriver
from .owned_native_minute_entry import IsolatedOwnedNativeMinuteEntry
from .owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
from .owned_terminal_buy_cash import IsolatedOwnedTerminalBuyCashCadence
from .boundary_recovery import IsolatedBoundaryRecovery
from .recovery_cadence import IsolatedRecoveryCadence


class IsolatedUSPhaseHandoff:
    """One explicit lawful AM→PM handoff; no arbitrary runtime/driver factory.

    Adapter functions remain isolated synchronous sources/policy callbacks.
    New source, custody and order checks retain the actual existing gates.
    """
    def __init__(self,*,old,target,prep_journal,commitments,subscriptions,read_balance,
                 transport_factory,read_minutes,evaluate_entry,evaluate,urgent_inputs,
                 read_boundary_balance,read_original,terminal_book=None,terminal_cash=None,tqqq_book=None,tqqq_cash=None):
        rt=getattr(old,"_rt",None)
        if (type(old) is not IsolatedUSSessionDriver or type(rt) is not IsolatedPreparedUSSessionRuntime
                or type(target) is not USSessionWindow or target.owner!="afternoon" or target.scope!=rt._scope
                or rt._gate.window.owner!="am" or rt._protection_gate.window.owner!="protection_day"
                or target.market_close!=rt._gate.window.market_close or old._minute_entry is None
                or type(prep_journal) is not IsolatedUSPrepJournal or prep_journal.engine is not rt._gateway.engine
                or type(commitments) is not dict or rt.frozen_prep is None
                or type(subscriptions) is not tuple or not subscriptions
                or any(type(s) is not NativeSubscription for s in subscriptions)
                or len({s.symbol for s in subscriptions})!=len(subscriptions)
                or len(subscriptions)>old._coordinator.max_subscriptions
                or not set(old._coordinator.subscriptions)<=set(subscriptions)
                or not all(callable(f) for f in (read_balance,transport_factory,read_minutes,evaluate_entry,
                    evaluate,urgent_inputs,read_boundary_balance,read_original))
                or (old._terminal_cash_cadence is not None)!=(callable(terminal_book) and callable(terminal_cash))
                or (old._tqqq_terminal_cash_cadence is not None)!=(callable(tqqq_book) and callable(tqqq_cash))
                or old._kodex_terminal_cash_cadence is not None or not old._owned_balance_active()):
            raise ValueError("exact isolated lawful AM to PM handoff required")
        self._old=old;self._target=target;self._journal=prep_journal;self._commitments=dict(commitments)
        self._subs=subscriptions;self._balance=read_balance;self._transport=transport_factory;self._minutes=read_minutes
        self._entry=evaluate_entry;self._eval=evaluate;self._urgent=urgent_inputs
        self._boundary_balance=read_boundary_balance;self._original=read_original
        self._terminal_book=terminal_book;self._terminal_cash=terminal_cash
        self._tqqq_book=tqqq_book;self._tqqq_cash=tqqq_cash
        self._lock=Lock()
        self._candidate=None;self._coordinator=None;self._successor=None;self._stopped=False
        self._result=None;self._holding=None;self._result_started=None
        self._old_owner=old._bridge._supervisor.owner;self._last_retired_term=self._old_owner.term

    @property
    def successor(self):return self._successor

    @property
    def runtime(self):return self._candidate

    @property
    def coordinator(self):return self._coordinator

    def _now(self):return self._old._source_clock()

    def _window(self):
        try:return self._target.allows(self._target.scope,Lane.PB1_PROTECTION,self._now())
        except (ValueError,TypeError,AttributeError,ArithmeticError):return False

    def _prep_current(self):
        try:return self._journal.restore(**self._commitments)==self._old._rt.frozen_prep
        except (ValueError,TypeError,KeyError,sa.exc.SQLAlchemyError):return False

    def _pre_drain(self,deadline):
        old=self._old
        if not old._stop_guard.acquire(blocking=False):return "PM_OLD_STOP_BUSY"
        try:
            with old._guard:state=old._state
            if state=="STOPPED":return "PM_OLD_STOPPED"
            if state!="ACTIVE_THREADS":return "PM_OLD_STOP_PENDING"
            if not old._owned_balance_active() or not old._recovery.request_stop(old):
                return "PM_OLD_OWNER_UNPROVEN"
            # #858 tracked metadata-only finalizer, not stop(): healthy
            # protection/current receipts/audit still own their old lanes.
            if not old._finish_stop_bookkeeping(deadline):return "PM_OLD_BOUNDARY_DRAIN_PENDING"
            return "PM_OLD_BOUNDARY_DRAIN_CLEAR"
        finally:old._stop_guard.release()

    def _holding_proof(self,result,started=None):
        old=self._old;rt=old._rt;g=rt._gateway;scope=rt._scope;account=rt.receipts.account
        if result is None or result.status!="BALANCE_SOURCE_VERIFIED" or result.balance is None:return None
        native=result.balance;token=result.source_token
        started=self._result_started if started is None else started
        if type(started) not in (int,float) or not isfinite(started):return None
        key=dict(market="US",account=account)
        roster=dict(observed=native.observed_at.isoformat(),rows_sha256=native.rows_sha256,
            rows=[[r.symbol,r.holding,r.orderable] for r in native.rows])
        digest=account_source_digest(scope,rt._writer_term,token,roster["observed"],roster["rows_sha256"])
        with g.engine.connect() as db:
            writer=db.execute(sa.select(g.writer).where(g._where(g.writer,key))).mappings().one_or_none()
            poll=db.execute(sa.select(g.balance_poll_state).where(g._where(g.balance_poll_state,key))).mappings().one_or_none()
            if (writer is None or (writer["epoch"],writer["term"])!=(scope.epoch,rt._writer_term)
                    or poll is None or poll["failures"]!=0 or poll["active_token"] is not None
                    or any(poll[k] is not None for k in ("lease_until_ms","physical_token","physical_epoch","physical_term","physical_kind","physical_process_owner"))
                    or poll["verified_token"]!=token or poll["verified_source_digest"]!=digest
                    or json.dumps(poll["verified_roster"],sort_keys=True,allow_nan=False)!=json.dumps(roster,sort_keys=True,allow_nan=False)):return None
            c,b=g.custody,g.binding
            holdings=db.execute(sa.select(c.c.symbol,c.c.holding).where(g._where(c,key),c.c.holding>0)).all()
            bindings=db.execute(sa.select(b.c.symbol,b.c.owner,b.c.lifecycle).where(
                g._where(b,{**key,"epoch":scope.epoch}))).all()
        now=self._now()
        if not self._target.allows(scope,Lane.PB1_PROTECTION,now) or not now<native.observed_at+timedelta(seconds=30) or not native.verified(market="US",account_scope=account,epoch=scope.epoch,trade_date=scope.trading_date,
                started=now-timedelta(seconds=30),ended=now):return None
        local={r.symbol:r.holding for r in holdings}
        proof=verify_holdings(scope=scope,
            broker_rows=tuple(BrokerHolding(scope,r.symbol,r.holding,r.orderable) for r in native.rows),
            ledger_rows=tuple(OwnershipWitness(scope,b.symbol,b.owner,b.lifecycle,local[b.symbol])
                for b in bindings if b.symbol in local),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        required=set(local)|{r.symbol for r in native.rows if r.holding>0}
        if not proof.account_proven or not required<={s.symbol for s in self._subs}:return None
        # A positive local holding without even an exact binding is not
        # silently dropped if the original account lacks that symbol.
        if any(s not in {b.symbol for b in bindings} for s in local):return None
        # A phase reopen is not native BUY admission. Only the exact still
        # admitted old roster can become a protection owner here. New
        # positives (including partial and full-not-cash BUYs) remain
        # subscribed/visible and explicitly unadmitted; #853 must prove
        # actual terminal cash and then a fresh native admission separately.
        admitted=rt._workset.pb1_holdings|rt._workset.infinite_holdings
        prior={(p.symbol,p.owner,p.cycle_id) for p in rt.verified_workset.holding_proof.proven if p.symbol in admitted}
        # Provisional unmatched but otherwise verified holdings are not hard
        # ownership conflicts. Leave them absent from the admitted proof;
        # the existing driver durable roster health labels them
        # UNADMITTED_DURABLE_HOLDING. Only #853's exact native terminal
        # cash+fresh owned admission may later enroll them. Genuine
        # verify_holdings.blocked reasons remain untouched and cannot be
        # bypassed by the existing automatic source.
        proof=replace(proof,proven=tuple(p for p in proof.proven if (p.symbol,p.owner,p.cycle_id) in prior))
        elapsed=monotonic()-started
        return proof if isfinite(elapsed) and 0<=elapsed<30 else None

    def _transport_once(self):
        transport=self._transport()
        if transport is self._old._bridge._supervisor.transport:
            raise ValueError("new isolated physical transport required")
        return transport

    def _build(self):
        old=self._old;rt=old._rt;c=old._coordinator
        started=monotonic()
        source=IsolatedBalancePoll(rt._gateway,self._now).poll(scope=rt._scope,writer_term=rt._writer_term,read_balance=self._balance)
        proof=self._holding_proof(source,started)
        if proof is None:return "PM_CURRENT_HOLDING_UNPROVEN"
        if not self._window() or not self._prep_current():return "PM_SESSION_OR_PREP_FENCED"
        candidate=IsolatedPreparedUSSessionRuntime(gateway=rt._gateway,cash_gate=rt._cash_gate,
            window=self._target,protection_window=rt._protection_gate.window,holdings=proof,
            prep_journal=self._journal,commitments=self._commitments,clock=rt._gate.clock,
            writer_term=rt._writer_term,infinite_entry_candidates=rt._workset.infinite_entry_candidates)
        work=candidate._workset
        if (candidate.frozen_prep!=rt.frozen_prep or work.observation_candidates!=rt._workset.observation_candidates
                or work.entry_candidates!=rt._workset.entry_candidates or work.infinite_entry_candidates!=rt._workset.infinite_entry_candidates
                or self._holding_proof(source,started)!=proof):return "PM_CURRENT_HOLDING_OR_PREP_CHANGED"
        self._candidate=candidate;self._result=source;self._holding=proof;self._result_started=started
        self._coordinator=IsolatedWSReconnectCoordinator(registry=c.registry,gate=c.gate,runtime=candidate,
            subscriptions=self._subs,transport_factory=self._transport_once,owner_id=c.owner_id,
            credential_fingerprint=c.fingerprint,max_subscriptions=c.max_subscriptions,
            capacity_per_symbol=c.capacity_per_symbol,retry_base=c.retry_base,retry_cap=c.retry_cap)
        return "PM_NEW_OWNER_CONSTRUCTED"

    def _retire_failed(self,deadline):
        # Only this controller's exact new coordinator/driver may be retired.
        d=self._successor;c=self._coordinator
        try:
            if d is not None and d._state!="NEW":
                if d.stop(timeout=max(0.,min(30.,deadline-monotonic()))).status!="STOPPED":return False
                term=d._bridge._supervisor.owner.term
                if term==self._last_retired_term+1:self._last_retired_term=term
            elif c is not None and c.supervisor is not None:
                if c._driver_token is not None:return False
                s=c.supervisor
                if not ((not s._claimed and not s._running and not c.gate.is_current(s.owner)) or s.stop()):return False
                if s._terminated and s.owner.term==self._last_retired_term+1:self._last_retired_term=s.owner.term
        except (ValueError,TypeError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError,RuntimeError,OSError):
            return False
        self._candidate=None;self._coordinator=None;self._successor=None;self._result=None;self._holding=None;self._result_started=None
        return True

    def _start_successor(self):
        old=self._old;c=self._coordinator;rt=self._candidate;rec=old._recovery
        worker=IsolatedBoundaryRecovery(rt._gateway,read_balance=self._boundary_balance,
            read_original=self._original,now=rt._gate.clock)
        recovery=IsolatedRecoveryCadence(receipt_runtime=rt.receipts,boundary_worker=worker,
            owner_generation="pm-"+uuid4().hex,phase="AM_START",current_interval=rec._current.interval,
            audit_interval=rec._audit.interval,boundary_interval=rec._boundary.interval,
            bookkeeping_seconds=rec._bookkeeping_seconds,clock=rec._clock,
            supervise_boundary_process=rec._supervisor is not None)
        m=old._minute_entry
        minute=IsolatedOwnedNativeMinuteEntry(runtime=rt,read_minutes=self._minutes,
            evaluate_entry=lambda claim:self._entry(rt,claim),workers=m._workers,interval=m._interval,clock=m._clock)
        balance=terminal=tqqq=None
        if old._balance_cadence is not None:
            b=old._balance_cadence
            balance=IsolatedOwnedNativeBalanceCadence(runtime=rt,read_balance=self._balance,interval=b._interval,
                initial_delay=b._initial_delay,clock=b._clock,initial_pb1_capacity_per_symbol=b._initial_pb1_capacity_per_symbol)
        if old._terminal_cash_cadence is not None:
            b=old._terminal_cash_cadence
            terminal=IsolatedOwnedTerminalBuyCashCadence(runtime=rt,read_book_fee=self._terminal_book,
                read_cash_account=self._terminal_cash,interval=b._interval,initial_delay=b._initial_delay,clock=b._clock)
        if old._tqqq_terminal_cash_cadence is not None:
            b=old._tqqq_terminal_cash_cadence
            tqqq=IsolatedOwnedTerminalBuyCashCadence(runtime=rt,read_book_fee=self._tqqq_book,
                read_cash_account=self._tqqq_cash,interval=b._interval,initial_delay=b._initial_delay,clock=b._clock,dedicated_tqqq=True)
        self._successor=IsolatedUSSessionDriver(coordinator=c,bridge=c.bridge,recovery=recovery,
            evaluate=lambda claim:self._eval(rt,claim),urgent_inputs=lambda s:self._urgent(rt,s),
            term=old._term,interval=old._interval,protection_workers=old._workers,
            balance_cadence=balance,terminal_cash_cadence=terminal,tqqq_terminal_cash_cadence=tqqq,minute_entry=minute)
        if not self._prep_current() or self._holding_proof(self._result)!=self._holding:return False
        return self._successor.start()

    def step(self,*,timeout=0.):
        if type(timeout) not in (int,float) or not isfinite(timeout) or not 0<=timeout<=30:
            raise ValueError("bounded phase handoff wait")
        if not self._lock.acquire(blocking=False):return "PM_HANDOFF_BUSY"
        try:
            deadline=monotonic()+timeout
            if self._successor is not None and self._successor._state=="ACTIVE_THREADS":
                return "PM_OWNED_STARTED" if self._successor._owned_balance_active() else "PM_NEW_SOURCE_FENCED"
            if not self._window() or (self._coordinator is None and not self._prep_current()):
                if self._coordinator is not None and not self._retire_failed(deadline):return "PM_NEW_STOP_PENDING"
                return "PM_SESSION_OR_PREP_FENCED"
            if not self._stopped:
                if self._old._state=="ACTIVE_THREADS":
                    if not self._target.allows(self._target.scope,Lane.ENTRY,self._now()):return "PM_ENTRY_WINDOW_CLOSED"
                    status=self._pre_drain(deadline)
                    if status!="PM_OLD_BOUNDARY_DRAIN_CLEAR":return status
                elif self._old._state not in ("STOP_PENDING","STOP_UNPROVEN","STOPPED"):
                    return "PM_OLD_OWNER_UNPROVEN"
                if self._old.stop(timeout=max(0.,min(30.,deadline-monotonic()))).status!="STOPPED":
                    return "PM_OLD_STOP_PENDING"
                if self._old._coordinator.gate.is_current(self._old_owner):return "PM_OLD_CLOSURE_UNPROVEN"
                self._stopped=True
            if self._successor is not None:
                return "PM_NEW_START_RETIRED" if self._retire_failed(deadline) else "PM_NEW_STOP_PENDING"
            if self._coordinator is None:
                status=self._build()
                if status!="PM_NEW_OWNER_CONSTRUCTED":return status
            c=self._coordinator
            # Recheck current original holding proof before physical open
            # and before starting a new order worker after ACK.
            if c.supervisor is not None and not c.supervisor._running:
                return "PM_NEW_SOURCE_RETRY" if self._retire_failed(deadline) else "PM_NEW_STOP_PENDING"
            if c.supervisor is None:
                if not self._prep_current() or self._holding_proof(self._result)!=self._holding:
                    return "PM_NEW_SOURCE_RETRY" if self._retire_failed(deadline) else "PM_NEW_STOP_PENDING"
                eligible,last=c.registry.reconnect_admission(self._target.scope,credential_fingerprint=c.fingerprint)
                if eligible!="RECONNECT_ELIGIBLE":return "PM_NEW_OWNER_PENDING:"+eligible
                if last!=self._last_retired_term:return "PM_INTERVENING_OWNER_FENCED"
                status=c.step(phase=WSPhase.TRADE_PM,subscriber_enabled=True,native_network_allowed=True,
                    verified_owner=True,now_mono=monotonic(),expected_previous_term=self._last_retired_term)
                if status=="EXPECTED_PREVIOUS_TERM_MISMATCH":return "PM_INTERVENING_OWNER_FENCED"
                if status!="RECONNECTED":return "PM_NEW_OWNER_PENDING:"+status
            s=c.supervisor
            if (s.owner.term!=self._last_retired_term+1 or s.owner.generation==self._old_owner.generation
                    or not c.gate.is_current(s.owner)):
                return "PM_NEW_OWNER_UNPROVEN" if self._retire_failed(deadline) else "PM_NEW_STOP_PENDING"
            s.send_step(now_mono=monotonic())
            c.bridge.receive_step(received_at=self._now(),now_mono=monotonic())
            if not set(s.ingress._wanted)<=set(s.pump._acked):
                if self._now()>=self._result.balance.observed_at+timedelta(seconds=30) or monotonic()-self._result_started>=30:
                    return "PM_NEW_SOURCE_RETRY" if self._retire_failed(deadline) else "PM_NEW_STOP_PENDING"
                return "PM_NEW_ACK_PENDING"
            if not self._prep_current() or self._holding_proof(self._result)!=self._holding:
                return "PM_NEW_SOURCE_RETRY" if self._retire_failed(deadline) else "PM_NEW_STOP_PENDING"
            if not self._start_successor():
                return "PM_NEW_START_RETIRED" if self._retire_failed(deadline) else "PM_NEW_STOP_PENDING"
            return "PM_OWNED_STARTED"
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError,RuntimeError):
            # Do not lose a partially opened exact new source.
            if self._coordinator is not None and not self._retire_failed(monotonic()+timeout):
                return "PM_NEW_STOP_PENDING"
            return "PM_HANDOFF_UNPROVEN"
        finally:self._lock.release()
