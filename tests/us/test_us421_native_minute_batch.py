"""US P02 locked native minute fanout: no fake bars, no broker, one DB writer."""
from datetime import datetime
import threading
from zoneinfo import ZoneInfo

from trader.us.entry_timing import opening_observer as obs


def _native_page(symbol):
    import hashlib
    return {
        "requested_at": datetime(2026, 12, 1, 10, 1, 10,
                                 tzinfo=ZoneInfo("America/New_York")),
        "rows": [{
            "xymd": "20261201", "xhms": "100000",
            "open": "100.00", "high": "101.00", "low": "99.00",
            "last": "100.50", "evol": "100", "eamt": "10000",
        }],
        "observation_id": hashlib.sha256(symbol.encode()).hexdigest(),
        "observed_epoch": 1796148070.0,
    }


def test_all_eight_native_pairs_persist_in_single_scoped_store(tmp_path):
    pairs = [(f"Q{i}", "NYSE") for i in range(8)]
    db = obs.open_store(tmp_path / "native.sqlite3")
    created = []
    lock = threading.Lock()

    class FakeNative:
        def __init__(self):
            with lock:
                created.append(self)

        def get_us_intraday_1m_page(self, symbol, exchange, **kwargs):
            assert kwargs["deadline_monotonic"] is not None
            assert (symbol, exchange) in pairs
            return _native_page(symbol)

    try:
        result = obs.collect_locked_native_minute_batch(
            pairs=pairs, client_factory=FakeNative,
            db=db, trade_date="2026-12-01",
            still_eligible=lambda pair: pair in pairs,
            max_workers=2,
        )
        assert result["status"] == "OK"
        assert result["requested"] == result["persisted"] == 8
        assert len(created) == 8  # no shared mutable native deadline client
        assert db.execute(
            "SELECT COUNT(DISTINCT symbol) FROM verified_bars"
        ).fetchone()[0] == 8
        assert db.execute(
            "SELECT COUNT(*) FROM verified_bars WHERE owner='US_STANDARD'"
            " AND source='KIS_OVERSEAS_1M'"
        ).fetchone()[0] == 8
    finally:
        db.close()


def test_failed_or_changed_scope_never_fabricates_a_bar(tmp_path):
    pairs = [("GOOD", "NYSE"), ("BAD", "NYSE"), ("REVOKED", "NYSE")]
    db = obs.open_store(tmp_path / "native.sqlite3")

    class Native:
        def get_us_intraday_1m_page(self, symbol, exchange, **kwargs):
            if symbol == "BAD":
                raise RuntimeError("rate_limiter_deferred")
            return _native_page(symbol)

    try:
        result = obs.collect_locked_native_minute_batch(
            pairs=pairs, client_factory=Native, db=db,
            trade_date="2026-12-01",
            still_eligible=lambda pair: pair[0] != "REVOKED",
        )
        assert result["status"] == "PARTIAL"
        assert result["failed"] == 1
        assert result["requested"] == 1
        assert result["persisted"] == 1
        assert db.execute(
            "SELECT GROUP_CONCAT(symbol) FROM verified_bars"
        ).fetchone()[0] == "GOOD"
    finally:
        db.close()


def test_unlocked_or_overcap_batch_must_not_call_broker(tmp_path):
    db = obs.open_store(tmp_path / "native.sqlite3")
    try:
        def forbidden():
            raise AssertionError("broker access forbidden on invalid batch")
        for pairs in ([], [(f"C{i}", "NYSE") for i in range(9)]):
            result = obs.collect_locked_native_minute_batch(
                pairs=pairs, client_factory=forbidden, db=db,
                trade_date="2026-12-01", still_eligible=lambda _: True,
            )
            assert result["status"] == "INVALID_LOCKED_BATCH"
            assert result["requested"] == 0
    finally:
        db.close()


def test_background_limiter_deferral_recovers_without_bypassing_shared_gate(tmp_path):
    from trader.us.execution.shared_kis_limiter import SharedLimiterUnavailable

    class Native:
        def __init__(self):
            self.calls = 0

        def get_us_intraday_1m_page(self, symbol, exchange, **kwargs):
            self.calls += 1
            if self.calls <= 2:
                try:
                    raise SharedLimiterUnavailable("shared_KIS_background_deferred")
                except SharedLimiterUnavailable as upstream:
                    raise RuntimeError("wrapped_pre_http_defer") from upstream
            return _native_page(symbol)

    db = obs.open_store(tmp_path / "native.sqlite3")
    clients = []
    def factory():
        client = Native()
        clients.append(client)
        return client
    try:
        result = obs.collect_locked_native_minute_batch(
            pairs=[("RETRY", "NYSE")], client_factory=factory,
            db=db, trade_date="2026-12-01",
            still_eligible=lambda _: True, deadline_sec=2.0,
        )
        assert result["status"] == "OK"
        assert result["persisted"] == 1
        assert len(clients) == 1  # retry keeps the native request client local
        assert clients[0].calls == 3
    finally:
        db.close()


def test_slow_member_never_holds_entire_batch_or_causes_overlap(tmp_path):
    import time
    stopped = threading.Event()
    entered = threading.Event()
    db = obs.open_store(tmp_path / "native.sqlite3")

    class SlowOrFast:
        def get_us_intraday_1m_page(self, symbol, exchange, **kwargs):
            if symbol == "SLOW":
                entered.set()
                stopped.wait(timeout=3.0)
            return _native_page(symbol)

    try:
        start = time.monotonic()
        result = obs.collect_locked_native_minute_batch(
            pairs=[("FAST", "NYSE"), ("SLOW", "NYSE")],
            client_factory=SlowOrFast, db=db, trade_date="2026-12-01",
            still_eligible=lambda _: True, max_workers=2, deadline_sec=1.0,
        )
        elapsed = time.monotonic() - start
        assert entered.is_set()
        assert result["status"] == "PARTIAL"
        assert result["persisted"] == 1
        assert result["overdue"] == 1
        assert elapsed < 2.5
        # While the physical request remains active, do not permit a fresh
        # HOT/WARM native burst that doubles account-wide KIS request load.
        blocked = obs.collect_locked_native_minute_batch(
            pairs=[("FAST", "NYSE")], client_factory=SlowOrFast,
            db=db, trade_date="2026-12-01",
            still_eligible=lambda _: True,
        )
        assert blocked["status"] == "PRIOR_BATCH_STILL_IN_FLIGHT"
        assert db.execute(
            "SELECT COUNT(*) FROM verified_bars WHERE symbol='SLOW'"
        ).fetchone()[0] == 0
    finally:
        stopped.set()
        db.close()
    # Callback must release the physical-request guard after slow GET exits.
    for _ in range(40):
        if not obs._NATIVE_BATCH_INFLIGHT.locked():
            break
        time.sleep(0.025)
    assert not obs._NATIVE_BATCH_INFLIGHT.locked()
