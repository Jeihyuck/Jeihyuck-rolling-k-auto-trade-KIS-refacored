"""US-P03 independently test minute dispatch -> child ACK -> consumption.

SQLite native bars only; no KIS order or real account side effects.
"""
from datetime import datetime
from zoneinfo import ZoneInfo

from trader.us.entry_timing import hot_event_evaluator as hot
from trader.us.entry_timing import opening_observer as observer


def _poll_case(tmp_path, monkeypatch):
    from trader.us import market_calendar
    from trader.us.entry_timing import opportunity
    import json

    clock = [datetime(2026, 12, 1, 10, 7, 20,
                      tzinfo=ZoneInfo("America/New_York"))]
    monkeypatch.setattr(market_calendar, "now_ny", lambda: clock[0])
    monkeypatch.setattr(market_calendar, "is_us_regular_market_open", lambda _: True)
    monkeypatch.setattr(opportunity, "effective_mode", lambda: "ENFORCE")
    monkeypatch.setattr(observer, "locked_prep_entry_pairs",
                        lambda **kw: {("AAA", "NYSE")})
    manifest = observer.priority_manifest_path(
        env="practice", scope="account:epoch", trade_date="2026-12-01",
        base=tmp_path,
    ).with_suffix(".prep.json")
    manifest.write_text(json.dumps({
        "schema": "US_PREP_COLLECTION_PRIORITY_V2",
        "generation": "locked-generation", "is_order_authorization": False,
        "hot": [{"symbol": "AAA", "exchange": "NYSE"}], "warm": [],
    }), encoding="utf-8")
    db = observer.open_store(observer.store_path(
        env="practice", account_scope="account:epoch",
        trade_date="2026-12-01", base=tmp_path,
    ))
    bar = {"xymd": "20261201", "xhms": "100500",
           "open": "100.00", "high": "101.00", "low": "99.00",
           "last": "100.50", "evol": "100", "eamt": "10000"}
    assert observer.persist_bars(
        db, trade_date="2026-12-01", symbol="AAA", owner="US_STANDARD",
        native_rows=[bar], now_et=clock[0],
    ) == 1
    consumed = {}
    poll = hot.make_locked_minute_slot_poll(
        env="practice", scope="account:epoch", trade_date="2026-12-01",
        base=tmp_path, clock=lambda: clock[0].timestamp(),
        monotonic=lambda: 10.0, consumed=consumed,
    )
    return clock, db, consumed, poll


def test_dispatch_not_consumed_until_child_completes(tmp_path, monkeypatch):
    clock, db, state, poll = _poll_case(tmp_path, monkeypatch)
    try:
        focus = poll()
        assert focus["kind"] == "minute_slot"
        assert state[("AAA", "NYSE")]["state"] == "IN_FLIGHT"
        assert poll() is None
        assert hot.acknowledge_locked_minute_slot(
            focus, state, {"minute_focus_symbol_results": [
                {"symbol": "AAA", "exchange": "NYSE",
                 "minute": focus["pairs"][0][2], "status": "EVALUATED_WAIT"}
            ]},
            env="practice", scope="account:epoch", trade_date="2026-12-01",
            base=tmp_path,
        ) == "COMPLETED"
        assert state[("AAA", "NYSE")]["state"] == "DONE"
        assert poll() is None
        assert hot.acknowledge_locked_minute_slot(
            focus, state, {"minute_focus_decision_completed": True}
        ) == "IDENTITY_MISMATCH"
    finally:
        db.close()


def test_proven_pre_order_failure_releases_bar_for_re_evaluation(tmp_path, monkeypatch):
    clock, db, state, poll = _poll_case(tmp_path, monkeypatch)
    try:
        first = poll()
        safe = {"minute_focus_decision_completed": False,
                "minute_focus_safe_retry": True,
                "minute_focus_pre_router_proof": "NO_ENTRY_ENGINE_CALL_NO_ROUTER",
                "minute_focus_symbol_results": [
                    {"symbol": "AAA", "exchange": "NYSE",
                     "minute": first["pairs"][0][2], "status": "SAFE_RETRY"},
                ],
                "orders": [],
                "entry_intents": 0, "exit_intents": 0,
                "orders_sent": 0, "orders_ack": 0,
                "exit_route_reconcile_required": False}
        assert hot.acknowledge_locked_minute_slot(
            first, state, safe, env="practice", scope="account:epoch",
            trade_date="2026-12-01", base=tmp_path,
        ) == "SAFE_RETRY"
        assert state == {}
        second = poll()
        assert second == first
        assert hot.acknowledge_locked_minute_slot(
            second, state, {"minute_focus_symbol_results": [
                {"symbol": "AAA", "exchange": "NYSE",
                 "minute": second["pairs"][0][2], "status": "EVALUATED_READY"},
            ]},
            env="practice", scope="account:epoch",
            trade_date="2026-12-01", base=tmp_path,
        ) == "COMPLETED"
    finally:
        db.close()


def test_unknown_or_order_bearing_failure_never_retries(tmp_path, monkeypatch):
    clock, db, state, poll = _poll_case(tmp_path, monkeypatch)
    try:
        focus = poll()
        assert hot.acknowledge_locked_minute_slot(focus, state) == "UNCERTAIN"
        assert state[("AAA", "NYSE")]["state"] == "UNCERTAIN"
        assert poll() is None
        # Child saying retry while showing broker/order activity is rejected.
        state[("AAA", "NYSE")]["state"] = "IN_FLIGHT"
        assert hot.acknowledge_locked_minute_slot(
            focus, state, {"minute_focus_safe_retry": True,
                           "orders_sent": 1, "orders": [{"status": "ACK"}]}
        ) == "UNCERTAIN"
        assert poll() is None
    finally:
        db.close()


def test_wrong_identity_never_consumes_other_inflight_minute(tmp_path, monkeypatch):
    clock, db, state, poll = _poll_case(tmp_path, monkeypatch)
    try:
        focus = poll()
        wrong = {**focus, "pairs": [["AAA", "NYSE", "wrong-minute"]]}
        assert hot.acknowledge_locked_minute_slot(
            wrong, state, {"minute_focus_decision_completed": True}
        ) == "IDENTITY_MISMATCH"
        assert state[("AAA", "NYSE")]["state"] == "IN_FLIGHT"
    finally:
        db.close()
