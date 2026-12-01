"""KR416 concurrent read-only native minute monitor regression."""
from datetime import datetime, timedelta
from pathlib import Path

from trader.kr.minute_event_monitor import LockedMinuteMonitor
from trader.kr.opening_bar_contract import KST

DAY = "2026-12-01"
SCOPE = "practice:12345678:01"


def at(h, m, s=0):
    return datetime(2026, 12, 1, h, m, s, tzinfo=KST)


def verified(symbol, minute):
    return {"code": symbol, "tier": "WARM",
            "bar_ts": minute.isoformat(),
            "is_order_authorization": False, "proof_sha256": "native-verified"}


def test_observes_two_distinct_minutes_while_canonical_tick_is_busy():
    """The independent monitor does not need the canonical loop to poll."""
    bar1, bar2 = at(9, 30), at(9, 31)
    sequence = [
        [verified("000006", bar1)],
        [verified("000006", bar2)],
        [],
    ]
    def reader(**kwargs):
        return sequence.pop(0)
    monitor = LockedMinuteMonitor(date=DAY, account_scope=SCOPE,
                                  reader=reader, clock=lambda: at(9, 32, 10))
    assert monitor.observe_once(at(9, 31, 5)) == 1
    # No canonical buyer wake occurs between these observations.
    assert monitor.observe_once(at(9, 32, 5)) == 1
    stats = monitor.snapshot()
    assert stats["verified"] == 2 and stats["delivered"] == 0
    delivered = monitor.take_fresh(at(9, 32, 10))
    assert [x["bar_ts"] for x in delivered] == [bar1.isoformat(), bar2.isoformat()]
    assert monitor.take_fresh(at(9, 32, 10)) == []
    assert monitor.snapshot()["delivered"] == 2


def test_stale_bar_never_enters_canonical_recheck():
    monitor = LockedMinuteMonitor(date=DAY, account_scope=SCOPE,
                                  reader=lambda **_: [verified("000001", at(9, 30))])
    monitor.observe_once(at(9, 31, 5))
    assert monitor.take_fresh(at(9, 34)) == []
    assert monitor.snapshot()["expired"] == 1


def test_monitor_never_promotes_out_of_scope_or_order_authority():
    fake = [verified("000006", at(9, 30)),
            {**verified("000007", at(9, 30)), "is_order_authorization": True}]
    monitor = LockedMinuteMonitor(date=DAY, account_scope=SCOPE,
                                  reader=lambda **_: fake)
    assert monitor.observe_once(at(9, 25)) == 0
    assert monitor.observe_once(at(9, 31, 10)) == 1
    rows = monitor.take_fresh(at(9, 31, 10))
    assert len(rows) == 1 and rows[0]["code"] == "000006"
    assert all(x["is_order_authorization"] is False for x in rows)


def test_duplicate_native_bar_not_reprocessed():
    monitor = LockedMinuteMonitor(date=DAY, account_scope=SCOPE,
                                  reader=lambda **_: [verified("000006", at(9, 30))])
    assert monitor.observe_once(at(9, 31)) == 1
    assert monitor.observe_once(at(9, 31, 1)) == 0
    assert monitor.snapshot()["verified"] == 1


def test_reader_exception_is_no_order_not_fail_open():
    def bad(**kwargs):
        raise ConnectionError("native proof missing")
    monitor = LockedMinuteMonitor(date=DAY, account_scope=SCOPE, reader=bad)
    assert monitor.observe_once(at(9, 31)) == 0
    assert monitor.take_fresh(at(9, 31)) == []
    assert monitor.snapshot()["errors"] == 1


def test_runner_monitor_only_assists_serial_writer_and_has_protective_priority():
    monitor = Path("trader/kr/minute_event_monitor.py").read_text()
    runner = Path("trader/pb1_runner.py").read_text()
    quote_wake = Path("trader/kr/quote_wake.py").read_text()
    assert "submit_order" not in monitor and "place_order" not in monitor
    assert "get_intraday_candles_today" not in monitor
    assert "_kr416_monitor.start()" in runner
    assert "_kr416_monitor.stop()" in runner
    assert "tick_total_api_submitted" in runner
    assert "event_to_order_attribution=UNVERIFIED" in runner
    assert "if protective_targets:" in quote_wake
    assert "if minute_probe is not None:" in quote_wake
