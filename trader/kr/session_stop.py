"""Cooperative stop for the owning KR practice PB1 entry lane only.

A stop is a prohibition on new entry work, never a receipt, order status, or
cancellation. Once native POST might have begun, normal outcome/ACK/fill
handling still owns the result. Other strategies have no bound callback.
"""
from contextlib import contextmanager
from contextvars import ContextVar
import time

STOP_REASON = "KR_SESSION_STOP_REQUESTED"

class PB1SessionStopBeforeBuy(RuntimeError):
    """Only raised before the native BUY transport has begun."""

class PB1SessionStopOrderOutcomeUnknown(RuntimeError):
    """A prior native boundary may have been crossed in this BUY adapter."""

class PB1SessionStopBeforeRead(RuntimeError):
    """Optional candidate data work was stopped before another HTTP request."""

_buy_stop = ContextVar("kr_pb1_buy_stop", default=None)
_scan_stop = ContextVar("kr_pb1_scan_stop", default=None)
_session_drain = ContextVar("kr_pb1_session_drain", default=None)

# GNU timeout grants 30s after TERM. Reserve 5s for existing ledger/lock
# cleanup; do not arm a second asynchronous alarm or interrupt an admitted POST.
SESSION_DRAIN_IO_BUDGET_SEC = 25.0
_DRAIN_CCLD_PATH = "/uapi/domestic-stock/v1/trading/inquire-daily-ccld"

@contextmanager
def session_drain_scope(stop_requested, signal_monotonic):
    """Owner-local canonical PB1 tick only; observer/US/real are unbound."""
    scope = (stop_requested, signal_monotonic) if callable(stop_requested) else None
    token = _session_drain.set(scope)
    try:
        yield
    finally:
        _session_drain.reset(token)

def session_drain_scope_active():
    return _session_drain.get() is not None

def session_drain_deadline():
    scope = _session_drain.get()
    if scope is None or not stopped(scope[0]):
        return None
    received = scope[1]()
    # An incomplete signal snapshot must not grant more native I/O.
    return float(received) + SESSION_DRAIN_IO_BUDGET_SEC if received is not None else 0.0

def session_drain_sleep(seconds, *, monotonic, sleep):
    """Bound optional waits while owned by PB1, without altering other callers."""
    scope = _session_drain.get()
    if scope is None:
        sleep(seconds)
        return True
    deadline = monotonic() + max(0.0, float(seconds))
    while not stopped(scope[0]):
        remaining = deadline - monotonic()
        if remaining <= 0:
            return True
        sleep(min(1.0, remaining))
    return False

def stopped(callback):
    return callable(callback) and callback() is True

@contextmanager
def scan_stop_scope(callback):
    token = _scan_stop.set(callback)
    try:
        yield
    finally:
        _scan_stop.reset(token)

def call_pb1_buy(callback, call, *args, **kwargs):
    # Before calling the adapter, and again after its rate/quote/hash gates
    # at the actual HTTP boundary. Never abort an already-started transport.
    if stopped(callback):
        raise PB1SessionStopBeforeBuy(STOP_REASON)
    token = _buy_stop.set({"callback": callback, "native_possible": False})
    try:
        return call(*args, **kwargs)
    finally:
        _buy_stop.reset(token)

def check_native_http_stop(*, environment, method, path, native_boundary=False, monotonic=time.monotonic):
    if environment != "practice":
        return
    if method.upper() == "POST" and path == "/uapi/domestic-stock/v1/trading/order-cash":
        scope = _buy_stop.get()
        if scope is not None:
            if stopped(scope["callback"]):
                if scope["native_possible"]:
                    raise PB1SessionStopOrderOutcomeUnknown(STOP_REASON)
                raise PB1SessionStopBeforeBuy(STOP_REASON)
            if native_boundary:
                # Never retrospectively label an admitted native attempt as
                # no-send if TERM arrives after this final check.
                scope["native_possible"] = True
    if method.upper() == "GET":
        if stopped(_scan_stop.get()):
            raise PB1SessionStopBeforeRead(STOP_REASON)
        drain_deadline = session_drain_deadline()
        if drain_deadline is not None:
            # No new balance/price/indicator requests after TERM. Only the
            # existing exact receipt reconciliation read can use remaining
            # budget; incomplete/late evidence remains unresolved.
            if path != _DRAIN_CCLD_PATH or drain_deadline - monotonic() <= 0.10:
                raise PB1SessionStopBeforeRead(STOP_REASON)

def stop_aware_sleep(seconds, *, stop_requested, monotonic, sleep):
    """Do not restart a long idle sleep after TERM. No change to tick budget."""
    if not callable(stop_requested):
        sleep(seconds)
        return
    deadline = monotonic() + max(0.0, float(seconds))
    while not stopped(stop_requested):
        remaining = deadline - monotonic()
        if remaining <= 0:
            break
        sleep(min(1.0, remaining))
