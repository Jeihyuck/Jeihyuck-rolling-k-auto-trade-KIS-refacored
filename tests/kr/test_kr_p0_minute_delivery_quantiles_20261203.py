"""P0-A minute monitor: delivery quantiles only, not canonical evaluation SLA."""
from datetime import datetime

from trader.kr.minute_event_monitor import LockedMinuteMonitor
from trader.kr.opening_bar_contract import KST


def _at(h, m, s=0):
    return datetime(2026, 12, 1, h, m, s, tzinfo=KST)


def _event(code, bar):
    return {
        "code": code, "tier": "HOT", "bar_ts": bar.isoformat(),
        "is_order_authorization": False,
    }


def test_no_event_keeps_latency_quantiles_unknown():
    monitor = LockedMinuteMonitor(date="2026-12-01",
                                  account_scope="practice:test:01",
                                  reader=lambda **_: [])
    snap = monitor.snapshot()
    assert snap["delivery_sample_count"] == 0
    assert snap["delivery_p50_ms"] is None
    assert snap["delivery_p95_ms"] is None
    assert snap["delivery_p99_ms"] is None


def test_actual_serial_delivery_quantiles_are_not_confused_with_bar_close_lag():
    bar1 = _at(9, 30)
    bar2 = _at(9, 31)
    events = [[_event("123456", bar1)],
              [_event("654321", bar2)]]
    monitor = LockedMinuteMonitor(
        date="2026-12-01", account_scope="practice:test:01",
        reader=lambda **_: events.pop(0),
    )
    assert monitor.observe_once(_at(9, 31, 5)) == 1
    assert monitor.observe_once(_at(9, 32, 5)) == 1
    assert len(monitor.take_fresh(_at(9, 32, 10))) == 2
    snap = monitor.snapshot()
    assert snap["delivery_measured"] == 2
    assert snap["delivery_sample_count"] == 2
    assert snap["delivery_p50_ms"] == 5000
    assert snap["delivery_p95_ms"] == 65000
    assert snap["delivery_p99_ms"] == 65000
    assert snap["delivery_ms_max"] == 65000


def test_native_bar_close_to_monitor_delay_counts_each_bar_not_revision():
    from datetime import datetime
    from trader.kr.minute_event_monitor import LockedMinuteMonitor
    from trader.kr.opening_bar_contract import KST

    dt = lambda h, m, s=0: datetime(2026, 12, 3, h, m, s, tzinfo=KST)
    def e(code, bar, proof):
        return {
            "code": code, "tier": "HOT", "bar_ts": bar.isoformat(),
            "proof_sha256": proof, "trading_epoch_id": "epoch",
            "is_order_authorization": False,
        }
    seq = [
        [e("000001", dt(9, 31), "a" * 64)],
        [e("000001", dt(9, 31), "b" * 64)],
        [e("000001", dt(9, 32), "c" * 64)],
    ]
    mon = LockedMinuteMonitor(
        date="2026-12-03", account_scope="practice:acct:01",
        reader=lambda **_: seq.pop(0),
    )
    assert mon.observe_once(dt(9, 32, 3)) == 1
    assert mon.observe_once(dt(9, 32, 4)) == 1
    assert mon.observe_once(dt(9, 33, 5)) == 1
    s = mon.snapshot()
    assert s["revised_native_proofs"] == 1
    assert s["bar_close_to_monitor_count"] == 2
    assert s["bar_close_to_monitor_p50_ms"] == 3000
    assert s["bar_close_to_monitor_p95_ms"] == 5000
    assert s["bar_close_to_monitor_p99_ms"] == 5000
    assert s["delivered"] == 0
