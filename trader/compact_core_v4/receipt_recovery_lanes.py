"""Session-owned current settlement and read-only full-debt scan entry points.

Call the two lanes independently from the recovery workers, never from order
judgment. Each has its own cursor and nonblocking in-process reentry guard.
This does not start threads, provide a cross-process lease, or bound individual
DB calls. Durable receipt/settlement locks remain the economic authority.
A restart intentionally rescans from the beginning; no debt is acknowledged by
advancing the audit cursor, and a completed pass wraps on its next invocation.
"""
from threading import Lock

from .receipt_recovery import drain_pending_receipts


class _ReceiptLane:
    def __init__(self, runtime):
        from .kr_receipt_runtime import IsolatedKRReceiptRuntime
        from .us_receipt_runtime import IsolatedUSReceiptRuntime
        if type(runtime) not in (IsolatedKRReceiptRuntime, IsolatedUSReceiptRuntime):
            raise ValueError("isolated native receipt runtime required")
        self._runtime = runtime
        self._scope = runtime.scope
        self._cursor = None
        self._active = Lock()

    def _run(self, read_page):
        # Never wait on another call to this lane. A separate audit worker has
        # its own lock, so a slow audit is not an in-process prerequisite for
        # the current recovery worker. Cross-process DB protections remain.
        if not self._active.acquire(blocking=False):
            raise RuntimeError("receipt lane already active")
        try:
            if self._runtime.scope != self._scope:
                raise ValueError("receipt lane scope changed; reopen session")
            page = read_page(self._cursor)
            # An exception leaves the cursor unchanged. Any already committed
            # receipts are independently idempotent and rediscoverable.
            self._cursor = page.next_cursor
            return page
        finally:
            self._active.release()


class CurrentReceiptRecovery(_ReceiptLane):
    def run_page(self, *, attempt_limit=4, receipt_limit=32, max_drains=8):
        """Revalidate and apply only current-date/epoch receipt candidates."""
        return self._run(lambda cursor: drain_pending_receipts(
            self._runtime, cursor=cursor, attempt_limit=attempt_limit,
            receipt_limit=receipt_limit, max_drains=max_drains, current_only=True,
            _fair_large_current=self._scope.market=="US" and (attempt_limit,receipt_limit,max_drains)==(4,32,8)))


class ReceiptDebtAudit(_ReceiptLane):
    def run_page(self, *, attempt_limit=4, receipt_limit=32):
        """Review all outstanding debt, including malformed and old scopes.

        Even a READY_FOR_REVALIDATION item is just a candidate in this lane:
        no drain, authority, custody change, or acknowledgement can occur.
        """
        return self._run(lambda cursor: self._runtime.discover_pending(
            cursor=cursor, attempt_limit=attempt_limit,
            receipt_limit=receipt_limit, current_only=False))


class IsolatedReceiptRecoveryLanes:
    def __init__(self, runtime):
        self.current = CurrentReceiptRecovery(runtime)
        self.audit = ReceiptDebtAudit(runtime)
