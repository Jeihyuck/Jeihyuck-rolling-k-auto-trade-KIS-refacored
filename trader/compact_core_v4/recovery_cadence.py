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
from threading import Lock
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
                or (supervise_boundary_process and (clock is not monotonic or boundary_worker.capture_original_ack_supplements))):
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

    def run_boundary(self):
        self._check_scope()
        def invoke():
            if self._supervisor is not None:
                if self._supervisor.pending:
                    # Retry only wait/closure or exact terminal bookkeeping,
                    # never select a second recovery batch during ambiguity.
                    return self._supervisor.poll_stopped()
                return self._supervisor.run(read_balance=self._worker.read_balance,
                    read_original=self._worker.read_original,now=self._worker.now)
            if self._pending_completion is not None:
                pending=self._pending_completion
                finish=self._scheduler.complete(batch=pending.batch,outcomes=pending.outcomes,
                    budget=self._bookkeeping_budget())
                result=ScheduledRecoveryResult("COMPLETE_DEFERRED_BATCH",pending.batch,pending.outcomes,finish,pending.original_ack_supplements)
                if finish!="DEFERRED_BUDGET":self._pending_completion=None
                return result
            result=self._scheduler.run(scope=self._scope,owner_generation=self._owner,worker=self._worker,
                budget=BoundaryRecoveryBudget.start(self._phase,clock=self._clock),
                completion_budget=self._bookkeeping_budget)
            if result.batch is not None and result.finalization=="DEFERRED_BUDGET":
                # Only this exact completed synchronous result may retry
                # bookkeeping; never launch source reads while it is pending.
                self._pending_completion=result
            return result
        return self._boundary.run(invoke)
