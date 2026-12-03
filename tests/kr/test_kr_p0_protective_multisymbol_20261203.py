"""KR P0-D read-only protective hard-stop fairness and single-writer fences.

No KIS POST, durable claim, position, database or independent SELL path.
The canonical PB1 SELL-first engine remains the only order authority.
"""
from datetime import datetime, timedelta
from pathlib import Path
from threading import Event
from zoneinfo import ZoneInfo

import trader.kr.quote_wake as w

KST = ZoneInfo("Asia/Seoul")
NOW = datetime(2026, 12, 3, 10, 17, 0, tzinfo=KST)


def _hint(code):
    return {"code": code, "kind": "PROTECTIVE_HARD_STOP_HINT",
            "is_order_authorization": False}


def test_bounded_scan_collects_two_independent_stop_hints():
    symbols = [{"code": "111111"}, {"code": "222222"}]
    called = []
    def probe(targets, now):
        assert len(targets) == 1
        code = targets[0]["code"]
        called.append(code)
        return _hint(code)
    result = w.probe_protective_targets_all(symbols, NOW, probe=probe)
    assert [x["code"] for x in result] == ["111111", "222222"]
    assert called == ["111111", "222222"]
    assert all(x["is_order_authorization"] is False for x in result)


def test_scan_rejects_wrong_owner_and_malformed_duplicate_targets():
    symbols = [{"code": "111111"}, {"code": "111111"}, {"code": "222222"}]
    def probe(targets, now):
        return _hint("999999")
    assert w.probe_protective_targets_all(symbols, NOW, probe=probe) == []


def test_monitor_retains_multiple_hints_without_new_writer(monkeypatch):
    class FakeDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW
    monkeypatch.setattr(w, "datetime", FakeDateTime)
    started = Event()
    def probe(targets, observed):
        started.set()
        return [_hint("111111"), _hint("222222")]
    monitor = w.ConcurrentProtectiveYield(
        [{"code": "111111"}, {"code": "222222"}],
        probe=probe, interval=.05, max_runtime_sec=.4,
    ).start()
    try:
        assert started.wait(1.0)
        assert monitor._ready.wait(1.0)
        # Concurrent hints are read-only: one canonical SELL-first pass
        # will reevaluate all holdings, not two independent order submitters.
        assert monitor.check(now=NOW, monotonic=0)["code"] in {"111111", "222222"}
        assert monitor._signals_by_code.keys() == {"111111", "222222"}
        assert monitor._observations >= 2
        assert monitor.check(now=NOW + timedelta(seconds=11), monotonic=0) is None
    finally:
        monitor.close()
    assert monitor.check(now=NOW, monotonic=0) is None


def test_monitor_does_not_accept_foreign_symbols_or_authorizing_payload(monkeypatch):
    class FakeDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW
    monkeypatch.setattr(w, "datetime", FakeDateTime)
    touched = Event()
    def probe(targets, observed):
        touched.set()
        return [_hint("999999"),
                {"code": "111111", "kind": "PROTECTIVE_HARD_STOP_HINT",
                 "is_order_authorization": True}]
    monitor = w.ConcurrentProtectiveYield(
        [{"code": "111111"}], probe=probe,
        interval=.05, max_runtime_sec=.3,
    ).start()
    try:
        assert touched.wait(1.0)
        assert monitor.check(now=NOW, monotonic=0) is None
        assert monitor._signals_by_code == {}
    finally:
        monitor.close()


def test_scoped_protective_monitor_remains_optional_single_writer_checkpoint():
    root = Path(__file__).resolve().parents[2]
    engine = (root / "trader" / "pb1_engine.py").read_text("utf-8")
    runner = (root / "trader" / "pb1_runner.py").read_text("utf-8")
    start = engine.index("self._kr_protective_yield_monitor = None")
    stop = engine.index("def _yield_to_kr_protection():", start)
    body = engine[start:stop]
    assert "KR_PB1_CONCURRENT_PROTECTIVE_POLL_ENABLED" in body
    assert "ConcurrentProtectiveYield" in body
    assert 'self._kr_protective_yield_monitor = ConcurrentProtectiveYield(_hints).start()' in body
    assert "KR_PROTECTIVE_REEVALUATION_REQUIRED" in engine
    assert "result = engine_runner.run()" in runner
    assert "order_authorization=0" in body


def test_infinite_reserved_owner_is_never_an_eligible_protective_target():
    assert w.probe_protective_targets_all(
        [{"code": "122630"}], NOW, probe=lambda *args: _hint("122630")
    ) == []


def test_max_one_readonly_protective_worker_with_no_unbounded_restart(monkeypatch):
    import threading

    class FakeClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return NOW

    monkeypatch.setattr(w, "datetime", FakeClock)
    monkeypatch.setattr(w, "_PROTECTIVE_WS_WATCH_SLOT",
                        threading.BoundedSemaphore(1))
    entered, release = threading.Event(), threading.Event()

    def blocked(targets, when):
        entered.set()
        assert release.wait(2)
        return [_hint("111111")]

    first = w.ConcurrentProtectiveYield(
        [{"code": "111111"}], probe=blocked,
        interval=.05, max_runtime_sec=1.5,
    ).start()
    second = w.ConcurrentProtectiveYield(
        [{"code": "222222"}],
        probe=lambda *_: [_hint("222222")],
        interval=.05, max_runtime_sec=.5,
    )
    try:
        assert entered.wait(1)
        assert first.started is True
        assert second.start().started is False
        assert second._thread is None
        assert second.check(now=NOW, monotonic=0) is None
        # The original worker must release the slot, not close's caller:
        # otherwise a stuck old quote read could overlap a new watcher.
        first.close()
        assert second.start().started is False
    finally:
        first.close()
        second.close()
        release.set()
        assert first._thread is not None
        first._thread.join(timeout=2)
        assert not first._thread.is_alive()

    fresh = w.ConcurrentProtectiveYield(
        [{"code": "333333"}], probe=lambda *_: [_hint("333333")],
        interval=.05, max_runtime_sec=.2,
    )
    try:
        assert fresh.start().started is True
    finally:
        fresh.close()
        fresh._thread.join(timeout=2)


def test_practice_protective_watcher_is_active_but_falls_back_to_serial():
    root = Path(__file__).resolve().parents[2]
    engine = (root / "trader" / "pb1_engine.py").read_text("utf-8")
    section = engine[
        engine.index('KR_PB1_CONCURRENT_PROTECTIVE_POLL_ENABLED'):
        engine.index('def _yield_to_kr_protection():')
    ]
    assert 'KR_PB1_CONCURRENT_PROTECTIVE_POLL_ENABLED", "1"' in section
    assert "WATCHER_SLOT_OCCUPIED" in section
    assert "self._kr_protective_yield_monitor = ProtectiveYield(_hints)" in section
    assert "order_authorization=0" in section
