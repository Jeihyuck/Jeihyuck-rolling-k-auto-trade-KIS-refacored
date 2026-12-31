"""Independent isolated recovery worker cadence; never a trading Tick barrier.

This is a bounded invocation adapter, not a production process supervisor:
the caller runs each lane from its own worker. No transport, async cancellation,
clock-based takeover or economic authority is added. A blocked synchronous
source keeps its exact lease until it actually returns or the owner is proved
stopped by the existing scheduler API. Explicit isolated process mode binds
the boundary lane to an owned child and actual wait result, not a live
scheduler or an external owner lookup.
"""
from dataclasses import dataclass
from math import isfinite
from threading import Event,Lock
from time import monotonic

from .boundary_recovery import IsolatedBoundaryRecovery
from .kr_receipt_runtime import IsolatedKRReceiptRuntime
from .us_receipt_runtime import IsolatedUSReceiptRuntime
from .receipt_recovery_lanes import IsolatedReceiptRecoveryLanes
from .recovery_budget import BoundaryRecoveryBudget
from .recovery_scheduler import IsolatedRecoveryScheduler,ScheduledRecoveryResult
from .recovery_process_supervisor import IsolatedRecoveryProcessSupervisor


@dataclass(frozen=True)
class RecoveryInvocation:
    status: str
    result: object = None


class _Cadence:
    def __init__(self,interval,clock):
        if type(interval) not in (int,float) or not isfinite(interval) or interval<=0:
            raise ValueError("positive bounded cadence interval required")
        self.interval=interval;self.clock=clock;self.next_at=None;self._lock=Lock()

    def run(self,callback):
        if not self._lock.acquire(blocking=False):
            return RecoveryInvocation("LANE_BUSY")
        try:
            at=self.clock()
            if type(at) not in (int,float) or not isfinite(at):
                raise ValueError("finite monotonic clock required")
            if self.next_at is not None and at<self.next_at:
                return RecoveryInvocation("NOT_DUE")
            try:return RecoveryInvocation("RAN",callback())
            finally:
                # Advance from actual completion, not prior missed slots.
                # A 123-minute gap never launches 123 minutes of catch-up.
                try:end=self.clock()
                except Exception:end=float("nan")
                if type(end) not in (int,float) or not isfinite(end) or end<at:
                    # Fail closed on a broken monotonic source.
                    self.next_at=float("inf")
                else:self.next_at=end+self.interval
        finally:self._lock.release()


class IsolatedRecoveryCadence:
    def __init__(self,*,receipt_runtime,boundary_worker,owner_generation,phase,
                 current_interval,audit_interval,boundary_interval,
                 bookkeeping_seconds=2.0,clock=monotonic,supervise_boundary_process=False):
        if (type(receipt_runtime) not in (IsolatedKRReceiptRuntime,IsolatedUSReceiptRuntime)
                or type(boundary_worker) is not IsolatedBoundaryRecovery
                or boundary_worker.g is not receipt_runtime.g
                or not isinstance(owner_generation,str) or not owner_generation
                or phase not in ("AM_START","CLOSE") or not callable(clock)
                or type(bookkeeping_seconds) not in (int,float) or not isfinite(bookkeeping_seconds)
                or not .25<bookkeeping_seconds<=10
                or type(supervise_boundary_process) is not bool
                or (supervise_boundary_process and clock is not monotonic)):
            raise ValueError("one isolated native scope, owner and boundary budget required")
        self._scope=receipt_runtime.scope
        self._runtime=receipt_runtime;self._worker=boundary_worker
        self._owner=owner_generation;self._phase=phase;self._bookkeeping_seconds=bookkeeping_seconds
        self._clock=clock;self._lanes=IsolatedReceiptRecoveryLanes(receipt_runtime)
        self._scheduler=IsolatedRecoveryScheduler(receipt_runtime.g)
        # Explicit isolated process mode. The child owns only boundary
        # recovery; current receipt and audit lanes are unchanged. Never
        # combine a virtual caller clock with a physical process deadline.
        self._supervisor=(IsolatedRecoveryProcessSupervisor(self._scheduler,scope=self._scope,
            phase=phase,bookkeeping_seconds=bookkeeping_seconds) if supervise_boundary_process else None)
        self._current=_Cadence(current_interval,clock)
        self._audit=_Cadence(audit_interval,clock)
        self._boundary=_Cadence(boundary_interval,clock)
        self._pending_completion=None
        self._stop_requested=Event();self._driver_lock=Lock();self._driver_owner=None

    def _check_scope(self):
        if self._runtime.scope!=self._scope:
            raise ValueError("reopen recovery cadence for changed scope")

    def run_current(self):
        self._check_scope()
        return self._current.run(self._lanes.current.run_page)

    def run_audit(self):
        self._check_scope()
        return self._audit.run(self._lanes.audit.run_page)

    def _bookkeeping_budget(self):
        return BoundaryRecoveryBudget(self._clock()+self._bookkeeping_seconds,self._clock)

    @property
    def stop_requested(self):
        return self._stop_requested.is_set()

    def _claim_driver(self,driver):
        # Bound only at an actual start attempt, never construction. A
        # failed coordinator claim may release its unstarted reservation.
        from .isolated_us_session_driver import IsolatedUSSessionDriver
        from .isolated_kr_session_driver import IsolatedKRSessionDriver
        if (type(driver) not in (IsolatedUSSessionDriver,IsolatedKRSessionDriver)
                or driver._recovery is not self or driver._rt.receipts is not self._runtime
                or driver._driver_token is not None):return False
        with self._driver_lock:
            if self._driver_owner is not None or self._stop_requested.is_set():return False
            self._driver_owner=driver
            return True

    def _release_unstarted_driver(self,driver):
        with self._driver_lock:
            if self._driver_owner is driver and driver._driver_token is None and not self._stop_requested.is_set():
                self._driver_owner=None

    def _owner_is(self,driver):
        with self._driver_lock:return self._driver_owner is driver and driver is not None

    def request_stop(self,driver):
        """Seal only the exact started owner's boundary; admitted work unwinds."""
        with self._driver_lock:
            if self._driver_owner is not driver or driver is None or driver._driver_token is None:return False
            self._stop_requested.set()
            return True

    def stop_bookkeeping_pending(self,driver):
        """Nonblocking exact local ownership snapshot, not a lease takeover."""
        if not self._owner_is(driver) or not self._stop_requested.is_set():return True
        if not self._boundary._lock.acquire(blocking=False):return True
        try:
            if self._supervisor is not None:
                # The cadence alone invokes this exact supervisor. Never
                # wait on its lock from the caller's bounded driver.stop.
                if not self._supervisor._lock.acquire(blocking=False):return True
                try:return self._supervisor._active is not None
                finally:self._supervisor._lock.release()
            return self._pending_completion is not None
        finally:self._boundary._lock.release()

    def finalize_stop_bookkeeping(self,driver):
        """One exact pending-owner metadata retry, no new boundary source."""
        self._check_scope()
        if not self._owner_is(driver) or not self._stop_requested.is_set():
            return RecoveryInvocation("STOP_BOOKKEEPING_NOT_REQUESTED")
        if not self._boundary._lock.acquire(blocking=False):
            return RecoveryInvocation("STOP_BOOKKEEPING_PENDING")
        try:
            if self._supervisor is not None:
                # poll_stopped itself is nonblocking with respect to another
                # supervisor invocation. It can only use the original owned
                # handle/wait/group proof; it never selects a new batch.
                detail=self._supervisor.poll_stopped()
                if detail.selection=="PROCESS_LANE_BUSY":
                    return RecoveryInvocation("STOP_BOOKKEEPING_PENDING",detail)
                if not self._supervisor._lock.acquire(blocking=False):
                    return RecoveryInvocation("STOP_BOOKKEEPING_PENDING",detail)
                try:pending=self._supervisor._active is not None
                finally:self._supervisor._lock.release()
                return RecoveryInvocation("STOP_BOOKKEEPING_PENDING" if pending else "STOP_BOOKKEEPING_CLEAR",detail)
            pending=self._pending_completion
            if pending is None:return RecoveryInvocation("STOP_BOOKKEEPING_CLEAR")
            finish=self._scheduler.complete(batch=pending.batch,outcomes=pending.outcomes,
                budget=self._bookkeeping_budget())
            detail=ScheduledRecoveryResult("COMPLETE_DEFERRED_BATCH",pending.batch,pending.outcomes,finish)
            # Only the known exact completion can discharge the local
            # pending result. Any identity mismatch stays unproven.
            if finish!="RECOVERY_BATCH_RECORDED":
                return RecoveryInvocation("STOP_BOOKKEEPING_PENDING",detail)
            self._pending_completion=None
            return RecoveryInvocation("STOP_BOOKKEEPING_CLEAR",detail)
        finally:self._boundary._lock.release()

    def run_boundary(self):
        self._check_scope()
        if self._stop_requested.is_set():return RecoveryInvocation("STOP_REQUESTED")
        def invoke():
            # Recheck after acquiring the cadence lane. An invocation
            # admitted before stop may finish; do not admit another one.
            if self._stop_requested.is_set():return ScheduledRecoveryResult("STOP_REQUESTED",None)
            if self._supervisor is not None:
                if self._supervisor.pending:
                    # Retry only wait/closure or exact terminal bookkeeping,
                    # never select a second recovery batch during ambiguity.
                    return self._supervisor.poll_stopped()
                return self._supervisor.run(read_balance=self._worker.read_balance,
                    read_original=self._worker.read_original,now=self._worker.now)
            if self._pending_completion is not None:
                pending=self._pending_completion
                try:finish=self._scheduler.complete(batch=pending.batch,outcomes=pending.outcomes,
                    budget=self._bookkeeping_budget())
                except Exception:finish="BOOKKEEPING_UNPROVEN"
                result=ScheduledRecoveryResult("COMPLETE_DEFERRED_BATCH",pending.batch,pending.outcomes,finish)
                if finish=="RECOVERY_BATCH_RECORDED":self._pending_completion=None
                return result
            result=self._scheduler.run(scope=self._scope,owner_generation=self._owner,worker=self._worker,
                budget=BoundaryRecoveryBudget.start(self._phase,clock=self._clock),
                completion_budget=self._bookkeeping_budget,_retain_returned_completion=True)
            if result.batch is not None and result.finalization!="RECOVERY_BATCH_RECORDED":
                # Only this exact completed synchronous result may retry
                # bookkeeping; never launch source reads while it is pending.
                self._pending_completion=result
            return result
        return self._boundary.run(invoke)
