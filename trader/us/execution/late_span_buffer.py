"""Bounded practice diagnostics: no log output from the measured path."""
from collections import deque
from hashlib import sha256
from threading import Lock
from time import monotonic_ns

CAPACITY = 128
STAGES = frozenset({"QUOTE_GET", "AUTH_RECHECK", "INITIAL_QUOTE_GET", "CREATED_AUTHORITY", "CREATED_REFRESH_GET"})
_rows = deque(maxlen=CAPACITY)
_lock = Lock()

def take_rows():
    """Use only outside order handling, or discard on worker startup."""
    try:
        if not _lock.acquire(blocking=False):
            return ()
        try:
            rows = tuple(_rows)
            _rows.clear()
            return rows
        finally:
            _lock.release()
    except Exception:
        return ()

def emit_rows(logger, rows):
    try:
        for stage, outcome, elapsed, ref in rows[:CAPACITY]:
            logger.info("[US_TP_LATE_SPAN] phase=%s outcome=%s elapsed_ns=%s attempt_ref=%s",
                        stage, outcome, elapsed, ref)
    except Exception:
        pass

def observe(attempt_id, stage, operation, *, env, enabled):
    if env != "practice" or not enabled or stage not in STAGES:
        return operation()
    try:
        start = monotonic_ns()
    except Exception:
        return operation()
    outcome = "ERROR"
    try:
        result = operation()
        outcome = "RETURN"
        return result
    finally:
        try:
            elapsed = monotonic_ns() - start
            if (elapsed >= 0 and isinstance(attempt_id, str) and 0 < len(attempt_id) <= 128
                    and _lock.acquire(blocking=False)):
                try:
                    ref = sha256(("us-tp-expiry:" + attempt_id).encode()).hexdigest()[:24]
                    _rows.append((stage, outcome, elapsed, ref))
                finally:
                    _lock.release()
        except Exception:
            pass

def reset_child_rows():
    """A forked child must neither retain parent samples nor inherit a held lock."""
    global _lock, _rows
    _lock = Lock()
    _rows = deque(maxlen=CAPACITY)
