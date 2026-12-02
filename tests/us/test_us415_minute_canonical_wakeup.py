"""US415: independent completed native minute readiness -> serial canonical tick hint."""
from datetime import datetime
from zoneinfo import ZoneInfo

from trader.us.entry_timing import hot_event_evaluator as hot
from trader.us.entry_timing import opening_observer as observer


def test_readonly_minute_event_one_wakeup_per_verified_bar(tmp_path, monkeypatch):
    from trader.us import market_calendar
    from trader.us.entry_timing import opportunity
    now = [datetime(2026, 12, 1, 10, 7, 20, tzinfo=ZoneInfo("America/New_York"))]
    monkeypatch.setattr(market_calendar, "now_ny", lambda: now[0])
    monkeypatch.setattr(market_calendar, "is_us_regular_market_open", lambda at: True)
    monkeypatch.setattr(opportunity, "effective_mode", lambda: "ENFORCE")
    monkeypatch.setattr(observer, "locked_prep_entry_pairs",
                        lambda **kw: {("AAA", "NYSE")})
    # No READY quote event is required for a completed native 1m wake.
    monkeypatch.setattr(hot, "read_hot_retry_hints",
                        lambda **kw: __import__("pytest").fail("WS READY must not gate native minute"))
    day = "2026-12-01"
    manifest_path = observer.priority_manifest_path(
        env="practice", scope="account:epoch",
        trade_date=day, base=tmp_path).with_suffix(".prep.json")
    import json
    manifest_path.write_text(json.dumps({
        "schema": "US_PREP_COLLECTION_PRIORITY_V2",
        "generation": "g", "is_order_authorization": False,
        "hot": [{"symbol": "AAA", "exchange": "NYSE"}], "warm": [],
    }), encoding="utf-8")
    db = observer.open_store(observer.store_path(
        env="practice", account_scope="account:epoch", trade_date=day, base=tmp_path))
    def persist(minute):
        row = {"xymd": "20261201", "xhms": minute.replace(":", "") + "00",
               "open": "100.00", "high": "100.50", "low": "99.50",
               "last": "100.00", "evol": "1000", "eamt": "100000"}
        assert observer.persist_bars(
            db, trade_date=day, symbol="AAA", owner="US_STANDARD",
            native_rows=[row], now_et=now[0]) == 1
    try:
        persist("10:05")
        consumed = {}
        poll = hot.make_locked_minute_slot_poll(
            env="practice", scope="account:epoch", trade_date=day,
            base=tmp_path, clock=lambda: now[0].timestamp(), monotonic=lambda: 10,
            consumed=consumed)
        first = poll()
        first_minute = db.execute(
            "SELECT minute_et FROM verified_bars WHERE symbol='AAA' ORDER BY minute_et DESC LIMIT 1"
        ).fetchone()[0]
        assert first == {"kind": "minute_slot", "generation": "g",
                         "pairs": [["AAA", "NYSE", first_minute]]}
        assert poll() is None  # same completed native minute cannot spin
        # A new focused canonical Tick must not reset the same-day event ID.
        same_session_poll = hot.make_locked_minute_slot_poll(
            env="practice", scope="account:epoch", trade_date=day,
            base=tmp_path, clock=lambda: now[0].timestamp(), monotonic=lambda: 10,
            consumed=consumed)
        assert same_session_poll() is None
        assert hot.acknowledge_locked_minute_slot(
            first, consumed, {"minute_focus_symbol_results": [
                {"symbol": p[0], "exchange": p[1], "minute": p[2],
                 "status": "EVALUATED_WAIT"} for p in first["pairs"]
            ]}
        ) == "COMPLETED"
        now[0] = datetime(2026, 12, 1, 10, 8, 10,
                          tzinfo=ZoneInfo("America/New_York"))
        persist("10:07")
        second = poll()
        assert second["kind"] == "minute_slot"
        assert second["pairs"][0][:2] == ["AAA", "NYSE"]
        assert second["pairs"][0][2] != first_minute
        assert poll() is None
    finally:
        db.close()


def test_no_order_wakeup_before_opening_window_or_outside_practice(tmp_path, monkeypatch):
    from trader.us import market_calendar
    from trader.us.entry_timing import opportunity
    at = datetime(2026, 12, 1, 9, 59, 59,
                  tzinfo=ZoneInfo("America/New_York"))
    monkeypatch.setattr(market_calendar, "now_ny", lambda: at)
    monkeypatch.setattr(market_calendar, "is_us_regular_market_open", lambda x: True)
    monkeypatch.setattr(opportunity, "effective_mode", lambda: "ENFORCE")
    assert hot.make_locked_minute_slot_poll(
        env="live", scope="account", trade_date="2026-12-01") is None
    poll = hot.make_locked_minute_slot_poll(
        env="practice", scope="account:epoch", trade_date="2026-12-01",
        base=tmp_path, clock=lambda: at.timestamp(), monotonic=lambda: 1)
    assert poll() is None
