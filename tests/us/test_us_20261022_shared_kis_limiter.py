"""Cross-process KIS shared pacing contract (no KIS requests)."""
from concurrent.futures import ThreadPoolExecutor
import time

import pytest

from trader.us.execution.shared_kis_limiter import (
    SharedLimiterUnavailable, wait_for_shared_slot,
)


def _budget_sleep(delay):
    time.sleep(delay)
    return True


def test_shared_pacing_serializes_same_account_across_client_instances(tmp_path):
    scope = "hashed-synthetic-account"
    def reserve_slot(_):
        return wait_for_shared_slot(
            scope, min_interval_sec=0.085,
            root=str(tmp_path), sleep_with_budget=_budget_sleep,
        )
    with ThreadPoolExecutor(max_workers=3) as executor:
        completed = list(executor.map(reserve_slot, range(3)))
    ordered = sorted(completed)
    # Assert reserved HTTP start times under the lock, not thread wakeup times.
    assert ordered[1] - ordered[0] >= 0.060, ordered
    assert ordered[2] - ordered[1] >= 0.060, ordered
    files = list(tmp_path.glob("*.slot"))
    assert len(files) == 1
    assert "hashed-synthetic-account" not in files[0].name


def test_shared_pacing_fails_closed_when_deadline_budget_exhausted(tmp_path):
    wait_for_shared_slot(
        "budget-test-account", min_interval_sec=1.0,
        root=str(tmp_path), sleep_with_budget=_budget_sleep,
    )
    with pytest.raises(SharedLimiterUnavailable, match="budget_exceeded"):
        wait_for_shared_slot(
            "budget-test-account", min_interval_sec=1.0,
            root=str(tmp_path), sleep_with_budget=lambda _: False,
        )


def test_shared_pacing_requires_valid_scope_and_interval(tmp_path):
    with pytest.raises(SharedLimiterUnavailable, match="scope_missing"):
        wait_for_shared_slot(
            "", min_interval_sec=1.0,
            root=str(tmp_path), sleep_with_budget=_budget_sleep,
        )
    with pytest.raises(SharedLimiterUnavailable, match="interval_invalid"):
        wait_for_shared_slot(
            "test", min_interval_sec=0,
            root=str(tmp_path), sleep_with_budget=_budget_sleep,
        )


def test_observer_defers_without_consuming_shared_slot(tmp_path):
    scope = "observer-background"
    kwargs = dict(min_interval_sec=5.0, root=str(tmp_path))
    wait_for_shared_slot(scope, sleep_with_budget=_budget_sleep, **kwargs)
    slot_file = next(tmp_path.glob("*.slot"))
    original = slot_file.read_text()
    def forbidden_sleep(_):
        pytest.fail("background request must not wait with account lock")
    with pytest.raises(SharedLimiterUnavailable, match="background_deferred"):
        wait_for_shared_slot(scope, sleep_with_budget=forbidden_sleep,
                             defer_if_busy=True, **kwargs)
    assert slot_file.read_text() == original


def test_observer_defers_when_execution_holds_shared_lock(tmp_path):
    import fcntl
    import hashlib
    scope = "observer-lock"
    path = tmp_path / (hashlib.sha256(scope.encode()).hexdigest() + ".slot")
    with path.open("w+") as held:
        fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        def forbidden_sleep(_):
            pytest.fail("observer must not wait behind execution")
        with pytest.raises(SharedLimiterUnavailable, match="background_deferred"):
            wait_for_shared_slot(scope, min_interval_sec=1.0, root=str(tmp_path),
                                 sleep_with_budget=forbidden_sleep, defer_if_busy=True)
        assert path.read_text() == ""
    assert wait_for_shared_slot(scope, min_interval_sec=1.0, root=str(tmp_path),
                                sleep_with_budget=_budget_sleep, defer_if_busy=True) > 0


def test_observer_cannot_jump_waiting_foreground_even_when_slot_free(tmp_path):
    import fcntl
    import hashlib
    scope = "foreground-waiter"
    path = tmp_path / (hashlib.sha256(scope.encode()).hexdigest() + ".foreground")
    with path.open("w+") as marker:
        fcntl.flock(marker.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
        with pytest.raises(SharedLimiterUnavailable, match="background_deferred"):
            wait_for_shared_slot(scope, min_interval_sec=.1, root=str(tmp_path),
                                 sleep_with_budget=lambda _: pytest.fail("background waited"),
                                 defer_if_busy=True)
        assert not list(tmp_path.glob("*.slot"))
    assert wait_for_shared_slot(scope, min_interval_sec=.1, root=str(tmp_path),
                                sleep_with_budget=_budget_sleep, defer_if_busy=True) > 0


def test_urgent_sell_waiter_preempts_ordinary_future_reservation(tmp_path):
    import threading
    from unittest.mock import patch
    import trader.us.execution.shared_kis_limiter as limiter

    # Real flock and contention, deterministic limiter clock. The old test
    # could miss its intended wait boundary if runner scheduling/fsync took
    # longer than .16 seconds after the initial reservation. Thread event
    # watchdogs still use real time and still fail if a lock/wait deadlocks.
    class Clock:
        def __init__(self):
            self.now = 100.0
            self.lock = threading.Lock()
        def monotonic(self):
            with self.lock:
                return self.now
        def sleep_with_budget(self, delay):
            with self.lock:
                self.now += delay
            return True

    clock = Clock()
    scope = "urgent-preemption"
    kw = dict(min_interval_sec=.16, root=str(tmp_path))
    waiting = threading.Event()
    urgent_reserved = threading.Event()
    def ordinary_sleep(delay):
        waiting.set()
        # Hold ordinary at a real wait boundary until urgent starts.
        assert urgent_reserved.wait(3)
        return clock.sleep_with_budget(delay)
    def urgent_request():
        assert waiting.wait(3)
        slot = wait_for_shared_slot(scope, urgent=True, sleep_with_budget=clock.sleep_with_budget, **kw)
        urgent_reserved.set()
        return slot
    # Replace only the limiter module's time dependency; do NOT monkeypatch
    # global time.monotonic (threading/Future timeout safety stays real).
    with patch.object(limiter, "time", clock):
        initial = wait_for_shared_slot(scope, sleep_with_budget=clock.sleep_with_budget, **kw)
        with ThreadPoolExecutor(max_workers=2) as executor:
            ordinary = executor.submit(wait_for_shared_slot, scope, sleep_with_budget=ordinary_sleep, **kw)
            urgent = executor.submit(urgent_request)
            first = urgent.result(timeout=4)
            second = ordinary.result(timeout=4)
    assert first-initial>=.13
    assert second-first>=.13

def test_kis_priority_exact_registry_never_treats_buy_as_sell():
    from trader.us.execution.kis_us_client import _urgent_kis_request
    from trader.us.execution.kis_us_registry import get_tr_info
    for name, expected in (("us_sell_order", True),("us_order_cancel",True),
                           ("us_fills_today",True),("us_buy_order",False),
                           ("us_price",False),("us_orderable_cash",False)):
        tr=get_tr_info(name)
        assert _urgent_kis_request(tr["method"],tr["path"],{"tr_id":tr["tr_id"]}) is expected
    tr=get_tr_info("us_sell_order")
    assert not _urgent_kis_request("POST",tr["path"],{"tr_id":"UNKNOWN"})
