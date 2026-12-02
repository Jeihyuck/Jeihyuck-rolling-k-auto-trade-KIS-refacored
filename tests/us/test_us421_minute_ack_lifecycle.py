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


def test_old_uncertain_minute_does_not_block_next_minute_but_survives_restart(tmp_path, monkeypatch):
    clock, db, state, poll = _poll_case(tmp_path, monkeypatch)
    try:
        previous = poll()
        assert hot.acknowledge_locked_minute_slot(
            previous, state, None, env="practice", scope="account:epoch",
            trade_date="2026-12-01", base=tmp_path,
        ) == "UNCERTAIN"
        assert state[("AAA", "NYSE")]["state"] == "UNCERTAIN"
        clock[0] = datetime(2026, 12, 1, 10, 8, 20,
                            tzinfo=ZoneInfo("America/New_York"))
        next_bar = {"xymd": "20261201", "xhms": "100700",
                    "open": "100.0", "high": "101.0", "low": "99.0",
                    "last": "100.5", "evol": "100", "eamt": "10000"}
        assert observer.persist_bars(
            db, trade_date="2026-12-01", symbol="AAA", owner="US_STANDARD",
            native_rows=[next_bar], now_et=clock[0],
        ) == 1
        later = poll()
        assert later and later["pairs"][0][2] != previous["pairs"][0][2]
        row = db.execute("""
            SELECT state FROM minute_analysis_ledger WHERE symbol='AAA'
              AND minute_et=?""", (previous["pairs"][0][2],)).fetchone()
        assert row == ("UNCERTAIN",)
        # Restart with empty in-memory state: the exact newer bar is NOT
        # dispatched again; analysis proof and original broker claims persist.
        new_consumed = {}
        restarted = hot.make_locked_minute_slot_poll(
            env="practice", scope="account:epoch", trade_date="2026-12-01",
            base=tmp_path, clock=lambda: clock[0].timestamp(),
            monotonic=lambda: 10.0, consumed=new_consumed,
        )
        assert restarted() is None
    finally:
        db.close()


def test_partial_eight_member_ack_does_not_fake_done_for_unevaluated_members():
    focus = {"kind": "minute_slot", "generation": "g",
             "pairs": [[f"S{i}", "NYSE", f"minute_{i}"] for i in range(8)]}
    state = {(f"S{i}", "NYSE"): {
        "minute": f"minute_{i}", "state": "IN_FLIGHT"
    } for i in range(8)}
    outcomes = [{"symbol": f"S{i}", "exchange": "NYSE",
                 "minute": f"minute_{i}",
                 "status": "EVALUATED_WAIT" if i < 5 else "NOT_EVALUATED"}
                for i in range(8)]
    assert hot.acknowledge_locked_minute_slot(
        focus, state, {"minute_focus_symbol_results": outcomes},
    ) == "PARTIAL"
    assert sum(x["state"] == "DONE" for x in state.values()) == 5
    assert sum(x["state"] == "UNCERTAIN" for x in state.values()) == 3


def test_canonical_evaluation_classifier_marks_missing_and_preblocked_separately():
    focus = {"kind": "minute_slot", "generation": "g",
             "pairs": [["A", "NYSE", "min_A"], ["B", "NYSE", "min_B"],
                       ["C", "NYSE", "min_C"], ["D", "NYSE", "min_D"]]}
    rows = hot.classify_locked_minute_symbol_results(
        focus,
        eligible_rows=[{"symbol": "A"}, {"symbol": "B"}],
        blocked_rows=[{"symbol": "C", "reason": "risk_policy"}],
        entry_intents=[{"symbol": "B", "side": "BUY"}],
        evaluated_symbols=["A", "B"],
        engine_completed=True,
    )
    assert [x["status"] for x in rows] == [
        "EVALUATED_WAIT", "EVALUATED_READY",
        "EVALUATED_BLOCKED", "DATA_UNVERIFIED",
    ]
    assert all(row["minute"] == focus["pairs"][i][2]
               for i, row in enumerate(rows))


def test_generic_success_boolean_never_completes_unproven_symbol():
    focus = {"kind": "minute_slot", "generation": "g",
             "pairs": [["AAA", "NYSE", "m"]]}
    state = {("AAA", "NYSE"): {"minute": "m", "state": "IN_FLIGHT"}}
    assert hot.acknowledge_locked_minute_slot(
        focus, state, {"minute_focus_decision_completed": True}
    ) == "UNCERTAIN"
    assert state[("AAA", "NYSE")]["state"] == "UNCERTAIN"


def test_symbol_short_circuit_tail_is_not_reported_as_evaluated():
    focus = {"kind": "minute_slot", "generation": "same-locked",
             "pairs": [[f"M{i}", "NYSE", f"minute-{i}"] for i in range(8)]}
    eligible = [{"symbol": f"M{i}", "exchange": "NYSE"} for i in range(8)]
    rows = hot.classify_locked_minute_symbol_results(
        focus, eligible_rows=eligible,
        evaluated_symbols=[f"M{i}" for i in range(5)],
        entry_intents=[{"symbol": "M2", "side": "BUY"}],
        engine_completed=True,
    )
    assert [x["status"] for x in rows[:5]] == [
        "EVALUATED_WAIT", "EVALUATED_WAIT", "EVALUATED_READY",
        "EVALUATED_WAIT", "EVALUATED_WAIT",
    ]
    assert [x["status"] for x in rows[5:]] == ["NOT_EVALUATED"] * 3
