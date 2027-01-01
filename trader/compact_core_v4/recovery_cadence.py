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
from .receipt_recovery import ReceiptDrainPage,ReceiptDrainAttempt,ReceiptRecoveryCursor
from .recovery_budget import BoundaryRecoveryBudget
from .recovery_scheduler import IsolatedRecoveryScheduler,ScheduledRecoveryResult
from .recovery_process_supervisor import IsolatedRecoveryProcessSupervisor


@dataclass(frozen=True)
class RecoveryInvocation:
    status: str
    result: object = None


class _Cadence:
    def __init__(self,interval,clock,*,forward_current=False):
        if type(interval) not in (int,float) or not isfinite(interval) or interval<=0:
            raise ValueError("positive bounded cadence interval required")
        self.interval=interval;self.clock=clock;self.next_at=None;self._lock=Lock()
        self._forward_current=forward_current
        self._forward_count=0;self._forward_started=None;self._forward_end=None

    def _cancel_forward(self):
        if self._forward_end is not None:self.next_at=self._forward_end+self.interval
        self._forward_count=0;self._forward_started=None;self._forward_end=None

    def _after(self,at,end,forward):
        # A completed forward page is work, not a missed cadence slot.
        # Limit one burst to three additional scheduled pages and two elapsed
        # seconds of *scheduling* (not a SQL/transaction wall deadline).
        # No in-method loop: the independent caller invokes each page.
        if self._forward_current and forward and self.interval>.25:
            if self._forward_started is None:self._forward_started=at
            if self._forward_count<3 and end+.25-self._forward_started<=2:
                self._forward_count+=1;self._forward_end=end
                return end+.25
        self._forward_count=0;self._forward_started=None;self._forward_end=None
        return end+self.interval

    def run(self,callback,*,forward_check=None):
        if not self._lock.acquire(blocking=False):
            return RecoveryInvocation("LANE_BUSY")
        try:
            try:at=self.clock()
            except Exception:
                self._cancel_forward();raise
            if type(at) not in (int,float) or not isfinite(at):
                self._cancel_forward()
                raise ValueError("finite monotonic clock required")
            if self._forward_end is not None and (at<self._forward_end
                    or at-self._forward_started>2):
                # The caller may have paused after a short due was scheduled.
                # Do not consume that shortcut after its chain age expires.
                self._cancel_forward()
            if self.next_at is not None and at<self.next_at:
                return RecoveryInvocation("NOT_DUE")
            forward=False
            try:
                result=callback()
                if self._forward_current and forward_check is not None:
                    try:forward=forward_check(result) is True
                    except Exception:forward=False
                return RecoveryInvocation("RAN",result)
            finally:
                # Advance from actual completion, not prior missed slots.
                # A 123-minute gap never launches 123 minutes of catch-up.
                try:end=self.clock()
                except Exception:end=float("nan")
                if type(end) not in (int,float) or not isfinite(end) or end<at:
                    # Fail closed on a broken monotonic source.
                    self._forward_count=0;self._forward_started=None;self._forward_end=None
                    self.next_at=float("inf")
                else:self.next_at=self._after(at,end,forward)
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
        self._current=_Cadence(current_interval,clock,forward_current=True)
        self._audit=_Cadence(audit_interval,clock)
        self._boundary=_Cadence(boundary_interval,clock)
        self._pending_completion=None

    def _check_scope(self):
        if self._runtime.scope!=self._scope:
            raise ValueError("reopen recovery cadence for changed scope")

    def _forward_page(self,page,prior):
        # Intentionally only the existing full four-attempt current page,
        # completely APPLIED, with a strictly forward continuation cursor.
        # Discovery remains advisory; no results/economic proof are reused.
        if (type(page) is not ReceiptDrainPage or page.limit_reached is not False
                or type(page.attempts) is not tuple or len(page.attempts)!=4
                or type(page.next_cursor) is not ReceiptRecoveryCursor
                or page.next_cursor.scope!=self._scope or page.next_cursor.current_only is not True
                or self._lanes.current._cursor!=page.next_cursor):
            return False
        if prior is not None and (type(prior) is not ReceiptRecoveryCursor
                or prior.scope!=self._scope or prior.current_only is not True
                or not isinstance(prior.after_attempt,str)):
            return False
        ids=[];digests=[]
        for a in page.attempts:
            if (type(a) is not ReceiptDrainAttempt or a.status!="APPLIED"
                    or type(a.attempt_id) is not str or not a.attempt_id
                    or type(a.results) is not tuple or not a.results):
                return False
            ids.append(a.attempt_id)
            for pair in a.results:
                if (type(pair) is not tuple or len(pair)!=2 or pair[1]!="APPLIED"
                        or type(pair[0]) is not str or not pair[0]):
                    return False
                digests.append(pair[0])
        return (ids==sorted(set(ids)) and (prior is None or prior.after_attempt<ids[0])
                and page.next_cursor.after_attempt==ids[-1]
                and len(digests)<=8 and len(set(digests))==len(digests))

    def run_current(self):
        self._check_scope()
        prior=None
        def invoke():
            nonlocal prior
            prior=self._lanes.current._cursor
            return self._lanes.current.run_page()
        return self._current.run(invoke,forward_check=lambda page:self._forward_page(page,prior))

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
                result=ScheduledRecoveryResult("COMPLETE_DEFERRED_BATCH",pending.batch,pending.outcomes,finish)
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
