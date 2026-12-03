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
