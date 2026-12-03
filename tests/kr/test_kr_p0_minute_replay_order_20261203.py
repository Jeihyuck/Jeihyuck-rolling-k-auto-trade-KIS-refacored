"""KR P0-C: replay and out-of-order native bar hints never trigger extra rechecks."""
from datetime import datetime

from trader.kr.minute_event_monitor import LockedMinuteMonitor
from trader.kr.opening_bar_contract import KST


def at(h, m, s=0):
    return datetime(2026, 12, 1, h, m, s, tzinfo=KST)


def event(code, candle, *, tier="HOT"):
    return {
        "code": code, "tier": tier, "bar_ts": candle.isoformat(),
        "is_order_authorization": False, "proof_sha256": "test-native-evidence",
    }


def test_bar_replay_older_then_duplicate_never_regresses_symbol_cursor():
    seq = [
        [event("000001", at(9, 31))],
        [event("000001", at(9, 30))],
        [event("000001", at(9, 31))],
        [event("000001", at(9, 32))],
    ]
    mon = LockedMinuteMonitor(date="2026-12-01", account_scope="practice:account:01",
                              reader=lambda **_: seq.pop(0))
    assert mon.observe_once(at(9, 32, 5)) == 1
    assert mon.observe_once(at(9, 32, 6)) == 0
    assert mon.observe_once(at(9, 32, 7)) == 0
    assert mon.observe_once(at(9, 33, 5)) == 1
    metrics = mon.snapshot()
    assert metrics["verified"] == 2
    assert metrics["out_of_order_notifications"] == 1
    assert metrics["duplicate_notifications"] == 1
    delivered = mon.take_fresh(at(9, 33, 10))
    assert [e["bar_ts"] for e in delivered] == [
        at(9, 31).isoformat(), at(9, 32).isoformat()
    ]
    assert mon.snapshot()["delivered"] == 2


def test_equal_native_bar_with_different_timezone_offset_is_duplicate():
    bar = at(9, 31)
    equivalent_utc = bar.astimezone(__import__("datetime").timezone.utc)
    seq = [[event("000001", bar)], [event("000001", equivalent_utc)]]
    mon = LockedMinuteMonitor(date="2026-12-01", account_scope="practice:account:01",
                              reader=lambda **_: seq.pop(0))
    assert mon.observe_once(at(9, 32, 5)) == 1
    assert mon.observe_once(at(9, 32, 6)) == 0
    assert mon.snapshot()["duplicate_notifications"] == 1


def test_reject_non_hot_warm_and_infinite_and_authorization_hints():
    seq = [[event("122630", at(9, 31)),
            event("000001", at(9, 31), tier="COLD"),
            {**event("000002", at(9, 31)), "is_order_authorization": True}]]
    mon = LockedMinuteMonitor(date="2026-12-01", account_scope="practice:account:01",
                              reader=lambda **_: seq.pop(0))
    assert mon.observe_once(at(9, 32, 5)) == 0
    assert mon.snapshot()["verified"] == 0
    assert mon.take_fresh(at(9, 32, 10)) == []
