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


def _guard_kwargs():
    return dict(env="practice", scope="account:epoch", trade_date="2026-12-01",
                session_run_id="fixture-run", tick_id="fixture-tick", session_generation=7)


def _guard_child(focus, **overrides):
    kw = _guard_kwargs()
    proof = hot.minute_guard_skip_proof(
        focus, trade_date=kw["trade_date"], session_run_id=kw["session_run_id"],
        tick_id=kw["tick_id"], session_generation=kw["session_generation"],
        reason="PROTECTION_COVERAGE_UNVERIFIED", entry_guard_taken=True,
        entry_engine_called=False, ordinary_route_count=0)
    return {"minute_focus_guard_skip_proof": proof,
            "minute_focus_symbol_results": [
                dict(symbol=p[0], exchange=p[1], minute=p[2], status="SKIPPED_GUARD")
                for p in focus["pairs"]],
            "entry_intents": 0, "orders": [{"status": "ACK", "intent": {"side": "SELL"}}],
            **overrides}


def test_guard_skip_actual_trade_tick_with_independent_sell(tmp_path, monkeypatch):
    from tests.us.test_us_exit_first_routing import _patch_tick_basics
    from trader.us.db import repos
    from trader.us.runner.trade_tick_runner import run_trade_tick
    clock, db, state, poll = _poll_case(tmp_path, monkeypatch)
    try:
        focus = poll()
        calls = []
        repos.reset_memory_stores()
        _patch_tick_basics(monkeypatch, calls)
        monkeypatch.setenv("US_TQQQ_INFINITE_ENABLED", "0")
        monkeypatch.setenv("US_EARLY_HARD_STOP_PILOT_ENABLED", "0")
        def fake_route(intent, **kwargs):
            calls.append(("route_order", intent, kwargs))
            assert intent["side"] == "SELL"
            return {"status": "ACK", "side": "SELL", "symbol": intent["symbol"], "intent": intent}
        monkeypatch.setattr("trader.us.execution.order_router.route_order", fake_route)
        result = run_trade_tick(
            session="am", env="practice", offline=False,
            force_now="2026-12-01T10:07:20-05:00", kis_order_allowed=False,
            hot_focus=focus, entry_can_proceed=False,
            entry_block_reason="PROTECTION_COVERAGE_UNVERIFIED",
            session_run_id="fixture-run", tick_id="fixture-tick", session_generation=7,
        )
        assert result["orders_ack"] == 1 and result["entry_intents"] == 0, result
        assert result["minute_focus_guard_skip_proof"] == _guard_child(focus)["minute_focus_guard_skip_proof"]
        assert result["minute_focus_decision_completed"] is False
        assert result["minute_focus_safe_retry"] is False
        assert len([c for c in calls if c[0] == "route_order"]) == 1
        assert hot.acknowledge_locked_minute_slot(focus, state, result,
                    base=tmp_path, **_guard_kwargs()) == "SKIPPED_GUARD"
        assert db.execute("SELECT state FROM minute_analysis_ledger").fetchone() == ("SKIPPED_GUARD",)
        assert db.execute("""
            SELECT session_run_id,tick_id,session_generation,reason
            FROM minute_analysis_guard_skips
        """).fetchone() == ("fixture-run","fixture-tick",7,"PROTECTION_COVERAGE_UNVERIFIED")
        assert poll() is None
        restarted = hot.make_locked_minute_slot_poll(
            env="practice", scope="account:epoch", trade_date="2026-12-01",
            base=tmp_path, clock=lambda: clock[0].timestamp(),
            monotonic=lambda:10.0, consumed={})
        assert restarted() is None
        clock[0] = datetime(2026,12,1,10,8,20,tzinfo=ZoneInfo("America/New_York"))
        assert observer.persist_bars(db, trade_date="2026-12-01", symbol="AAA",
               owner="US_STANDARD", native_rows=[{"xymd":"20261201","xhms":"100700",
               "open":"100","high":"101","low":"99","last":"100.5","evol":"100","eamt":"10000"}],
               now_et=clock[0]) == 1
        newer = restarted()
        assert newer and newer["pairs"] != focus["pairs"]
        # Old proof cannot be applied to a new minute despite same run/tick.
        assert hot.acknowledge_locked_minute_slot(newer, {("AAA","NYSE"):
                {"minute":newer["pairs"][0][2],"state":"IN_FLIGHT"}}, result,
                base=tmp_path, **_guard_kwargs()) == "UNCERTAIN"
    finally:
        db.close()


def test_guard_skip_mixed_sell_no_ack_or_invalid_proof_fails_closed(tmp_path, monkeypatch):
    # One disposable SQLite store per independent child-result scenario.
    for n, mode in enumerate(("missing", "stale_tick", "generation", "wrong_session_generation",
                              "missing_member", "unknown_side", "buy", "contradictory_side",
                              "entry_intent", "child_lost")):
        path = tmp_path / str(n)
        path.mkdir()
        clock, db, state, poll = _poll_case(path, monkeypatch)
        try:
            focus = poll()
            result = _guard_child(focus)
            proof = result["minute_focus_guard_skip_proof"]
            if mode == "missing": result.pop("minute_focus_guard_skip_proof")
            elif mode == "stale_tick": proof["tick_id"] = "previous"
            elif mode == "generation": proof["generation"] = "old"
            elif mode == "wrong_session_generation": proof["session_generation"] = 6
            elif mode == "missing_member": result["minute_focus_symbol_results"] = []
            elif mode == "unknown_side": result["orders"] = [{"status": "ACK"}]
            elif mode == "buy": result["orders"] = [{"side": "BUY", "status": "ACK"}]
            elif mode == "contradictory_side": result["orders"] = [{"side": "BUY", "intent":{"side":"SELL"}, "status":"ACK"}]
            elif mode == "entry_intent": result["entry_intents"] = 1
            elif mode == "child_lost": result = None
            assert hot.acknowledge_locked_minute_slot(focus,state,result,
                         base=path, **_guard_kwargs()) == "UNCERTAIN", mode
            assert db.execute("SELECT state FROM minute_analysis_ledger").fetchone() == ("UNCERTAIN",)
            assert db.execute("SELECT count(*) FROM minute_analysis_guard_skips").fetchone() == (0,)
            assert poll() is None
        finally:
            db.close()


def test_producer_cannot_attest_entry_engine_or_router_called():
    focus={"kind":"minute_slot","generation":"locked","pairs":[["AAA","NYSE","m"]]}
    common=dict(trade_date="2026-12-01",session_run_id="r",tick_id="t",
                session_generation=1,reason="PROTECTION_COVERAGE_UNVERIFIED",
                entry_guard_taken=True, entry_engine_called=False,ordinary_route_count=0)
    assert hot.minute_guard_skip_proof(focus, **common)
    for bad in ({"entry_guard_taken":False},{"entry_engine_called":True},
                {"ordinary_route_count":1},{"reason":"TEMP_FILLS_UNAVAILABLE"},
                {"session_run_id":""},{"tick_id":""}):
        assert hot.minute_guard_skip_proof(focus, **{**common, **bad}) is None


def test_count_matched_synthetic_249_bundles_1913_members_never_reclassifies_without_proof(tmp_path):
    """Synthetic cardinality replay only; original native identities/attestations absent."""
    from datetime import timedelta
    import contextlib
    td = "2026-12-01"
    at = datetime(2026,12,1,9,30,tzinfo=ZoneInfo("America/New_York"))
    total = 0
    for mode in ("legacy_unproven", "new_attested"):
        scope = "fixture-" + mode
        with contextlib.closing(observer.open_store(observer.store_path(
                env="practice", account_scope=scope, trade_date=td, base=tmp_path))) as db:
            audit = hot.MinuteSessionAudit()
            for i in range(249):
                minute = (at + timedelta(minutes=i)).isoformat()
                pairs = [[f"S{j}","NYSE",minute] for j in range(8 if i<170 else 7)]
                focus = {"kind":"minute_slot","generation":"fixture-roster","pairs":pairs}
                state = {(p[0],p[1]):{"minute":p[2],"state":"IN_FLIGHT"} for p in pairs}
                with db:
                    db.executemany("""
                        INSERT INTO minute_analysis_ledger
                        (trade_date,generation,symbol,exchange,minute_et,state,dispatched_at_utc)
                        VALUES (?,?,?,?,?,'IN_FLIGHT',?)
                    """, [(td,"fixture-roster",*p,minute) for p in pairs])
                kw = dict(env="practice",scope=scope,trade_date=td,base=tmp_path,
                          session_run_id="fixture-run",tick_id=f"tick-{i}",session_generation=1)
                if mode == "legacy_unproven":
                    # Exact old classifier branch: no engine call, no eligible
                    # rows, no real strategy evaluation. No retroactive proof.
                    rows = hot.classify_locked_minute_symbol_results(focus)
                    assert {x["status"] for x in rows} == {"DATA_UNVERIFIED"}
                    result = {"minute_focus_symbol_results":rows,
                              "entry_intents":0,"orders":[{"side":"SELL","status":"ACK"}]}
                    expected = "UNCERTAIN"
                else:
                    proof = hot.minute_guard_skip_proof(
                        focus,trade_date=td,session_run_id=kw["session_run_id"],
                        tick_id=kw["tick_id"],session_generation=1,
                        reason="PROTECTION_COVERAGE_UNVERIFIED",entry_guard_taken=True,
                        entry_engine_called=False,ordinary_route_count=0)
                    result = {"minute_focus_guard_skip_proof":proof,
                              "minute_focus_symbol_results":[dict(symbol=p[0],exchange=p[1],
                                  minute=p[2],status="SKIPPED_GUARD") for p in pairs],
                              "entry_intents":0,"orders":[{"side":"SELL","status":"ACK"}]}
                    expected = "SKIPPED_GUARD"
                audit.dispatch(kw["tick_id"], focus)
                assert hot.acknowledge_locked_minute_slot(focus,state,result,audit=audit,**kw) == expected
                assert all(r["state"] == expected for r in state.values())
            report = audit.report()
            partition_class = "SKIPPED_GUARD" if mode == "new_attested" else "SUBMIT_UNCERTAIN"
            assert report["attempted_bundles"] == 249
            assert report["input_members"] == report["distinct_members"] == 1913
            assert report["counts"][partition_class] == 1913
            assert sum(report["counts"].values()) == 1913
            assert db.execute("SELECT classification,count(*) FROM minute_analysis_outcomes GROUP BY classification").fetchall() == [(partition_class,1913)]
            assert db.execute("SELECT state,count(*) FROM minute_analysis_ledger GROUP BY state").fetchall() == [(expected,1913)]
            count = db.execute("SELECT count(*) FROM minute_analysis_guard_skips").fetchone()[0]
            assert count == (1913 if mode=="new_attested" else 0)
            total += count
    assert total == 1913


def _scoped_result(focus, *, statuses, attempts=(), orders=(),
                   engine_called=True, **overrides):
    kw = _guard_kwargs()
    return {
        "minute_focus_result_scope": hot.minute_result_scope_proof(
            focus, trade_date=kw["trade_date"], session_run_id=kw["session_run_id"],
            tick_id=kw["tick_id"], session_generation=kw["session_generation"],
            entry_engine_called=engine_called, entry_engine_completed=engine_called,
            ordinary_route_count=len(attempts),
            attempted_buy_symbols=list(attempts)),
        "minute_focus_symbol_results": [
            dict(symbol=p[0], exchange=p[1], minute=p[2], status=status)
            for p, status in zip(focus["pairs"], statuses)],
        "orders": list(orders), "entry_intents": len(attempts),
        **overrides,
    }


def test_scoped_ack_loss_cannot_be_evaluated_done_or_retried(tmp_path, monkeypatch):
    clock, db, state, poll = _poll_case(tmp_path, monkeypatch)
    try:
        focus = poll()
        audit = hot.MinuteSessionAudit()
        audit.dispatch("fixture-tick", focus)
        child = _scoped_result(focus, statuses=["EVALUATED_READY"], attempts=["AAA"],
            orders=[{"status":"BROKER_SUBMIT_RESULT_UNKNOWN", "side":"BUY",
                     "symbol":"AAA", "requires_reconcile":True}])
        assert hot.acknowledge_locked_minute_slot(focus, state, child,
                 base=tmp_path, audit=audit, **_guard_kwargs()) == "UNCERTAIN"
        assert state[("AAA", "NYSE")]["state"] == "UNCERTAIN"
        assert db.execute("SELECT state FROM minute_analysis_ledger").fetchone() == ("UNCERTAIN",)
        assert db.execute("SELECT classification FROM minute_analysis_outcomes").fetchone() == (
            "SUBMIT_UNCERTAIN",)
        assert audit.report()["counts"]["SUBMIT_UNCERTAIN"] == 1
        assert poll() is None
    finally:
        db.close()


def test_exact_eight_member_partition_preserves_ack_and_missing_route(tmp_path):
    focus = {"kind":"minute_slot", "generation":"locked",
             "pairs":[[f"S{i}","NYSE","2026-12-01T10:05:00-05:00"] for i in range(8)]}
    state = {(p[0],p[1]):{"minute":p[2],"state":"IN_FLIGHT"} for p in focus["pairs"]}
    kw = _guard_kwargs()
    db = observer.open_store(observer.store_path(
        env=kw["env"], account_scope=kw["scope"],trade_date=kw["trade_date"],base=tmp_path))
    try:
        with db:
            db.executemany("""INSERT INTO minute_analysis_ledger
              (trade_date,generation,symbol,exchange,minute_et,state,dispatched_at_utc)
              VALUES (?,?,?,?,?,'IN_FLIGHT','fixture')""",
              [(kw["trade_date"],focus["generation"],*p) for p in focus["pairs"]])
        child = _scoped_result(focus,
            statuses=["EVALUATED_WAIT","EVALUATED_READY","EVALUATED_READY",
                      "EVALUATED_BLOCKED","DATA_UNVERIFIED","EVALUATED_READY",
                      "EVALUATED_WAIT","EVALUATED_BLOCKED"],
            attempts=["S1","S2","S5","S6","S7"],
            orders=[
                {"side":"SELL","symbol":"HELD","status":"ACK"},
                {"side":"BUY","symbol":"S1","status":"ACK","kis_ack":True,
                 "ack_db_saved":True,"requires_reconcile":False,"order_no":"fixture-order"},
                {"side":"BUY","symbol":"S2","status":"BROKER_SUBMIT_RESULT_UNKNOWN",
                 "requires_reconcile":True},
                {"side":"BUY","symbol":"S6","status":"ACK_DB_FAILED",
                 "requires_reconcile":True},
            ])
        audit=hot.MinuteSessionAudit()
        audit.dispatch("fixture-tick",focus)
        assert hot.acknowledge_locked_minute_slot(focus,state,child,
                     base=tmp_path,audit=audit,**kw) == "PARTIAL"
        expected = {"STRATEGY_EVALUATED":2,"PRE_SEND_BLOCKED":1,
                    "PRE_SEND_DEFERRED":0,"COLLECTED_ONLY":0,
                    "SKIPPED_GUARD":0,"SUBMIT_UNCERTAIN":5}
        report = audit.report()
        assert report["input_members"] == report["distinct_members"] == 8
        assert report["counts"] == expected
        assert sum(report["counts"].values()) == 8
        assert dict(db.execute("SELECT classification,count(*) FROM minute_analysis_outcomes GROUP BY classification")) == {
            k:v for k,v in expected.items() if v}
        assert db.execute("SELECT state,count(*) FROM minute_analysis_ledger GROUP BY state ORDER BY state").fetchall() == [
            ("DONE",2),("PRE_SEND_BLOCKED",1),("UNCERTAIN",5)]
        audit.acknowledge("fixture-tick",focus,["STRATEGY_EVALUATED"]*8)
        assert audit.report()["counts"] == expected  # duplicate cannot overwrite
        assert hot.acknowledge_locked_minute_slot(focus,state,child,
                    base=tmp_path,audit=audit,**kw) == "IDENTITY_MISMATCH"
        assert db.execute("SELECT count(*) FROM minute_analysis_outcomes").fetchone() == (8,)
    finally:
        db.close()


def test_collected_only_and_child_loss_are_not_strategy_results(tmp_path,monkeypatch):
    for mode in ("collected", "lost", "stale", "duplicate_member", "unknown_side"):
        path=tmp_path/mode
        path.mkdir()
        clock,db,state,poll=_poll_case(path,monkeypatch)
        try:
            focus=poll()
            audit=hot.MinuteSessionAudit()
            audit.dispatch("fixture-tick",focus)
            child=_scoped_result(focus,statuses=["DATA_UNVERIFIED"],engine_called=False,
                    orders=[{"side":"SELL","status":"ACK"}])
            if mode=="lost":
                child=None
            elif mode=="stale":
                child["minute_focus_result_scope"]["tick_id"]="previous"
            elif mode=="duplicate_member":
                child["minute_focus_symbol_results"] *= 2
            elif mode=="unknown_side":
                child["orders"]=[{"status":"ACK"}]
            cls="COLLECTED_ONLY" if mode=="collected" else "SUBMIT_UNCERTAIN"
            expected="COLLECTED_ONLY" if mode=="collected" else "UNCERTAIN"
            assert hot.acknowledge_locked_minute_slot(focus,state,child,
                    base=path,audit=audit,**_guard_kwargs()) == expected
            report=audit.report()
            assert report["counts"][cls]==1 and report["counts"]["STRATEGY_EVALUATED"]==0
            assert poll() is None
        finally:
            db.close()


def test_scoped_pre_router_deferral_is_retryable_only_with_exact_current_proof(tmp_path,monkeypatch):
    clock,db,state,poll=_poll_case(tmp_path,monkeypatch)
    try:
        focus=poll()
        audit=hot.MinuteSessionAudit()
        audit.dispatch("fixture-tick",focus)
        child=_scoped_result(focus,statuses=["SAFE_RETRY"],engine_called=False,
            entry_intents=0,exit_intents=0,orders_sent=0,orders_ack=0,
            routing_intents_total=0,exit_route_reconcile_required=False,
            minute_focus_pre_router_proof="NO_ENTRY_ENGINE_CALL_NO_ROUTER")
        assert hot.acknowledge_locked_minute_slot(focus,state,child,base=tmp_path,
                    audit=audit,**_guard_kwargs()) == "SAFE_RETRY"
        assert state == {}
        assert poll() == focus
        # Same current minute new dispatch; old proof cannot release it again.
        kw=_guard_kwargs();kw["tick_id"]="second-tick"
        audit.dispatch("second-tick",focus)
        assert hot.acknowledge_locked_minute_slot(focus,state,child,base=tmp_path,
                    audit=audit,**kw) == "UNCERTAIN"
        report=audit.report()
        assert report["input_members"] == 2 and report["distinct_members"] == 1
        assert report["counts"]["PRE_SEND_DEFERRED"] == 1
        assert report["counts"]["SUBMIT_UNCERTAIN"] == 1
        assert db.execute("SELECT count(*) FROM minute_analysis_outcomes").fetchone() == (2,)
        assert poll() is None
    finally:
        db.close()


def test_session_dispatch_missing_parent_ack_is_never_success():
    focus={"kind":"minute_slot","generation":"gen","pairs":[["AAA","NYSE","m"]]}
    audit=hot.MinuteSessionAudit()
    audit.dispatch("tick",focus)
    audit.dispatch("tick",focus)
    report=audit.report()
    assert report["input_members"] == report["distinct_members"] == report["missing_ack_members"] == 1
    assert report["counts"]["SUBMIT_UNCERTAIN"] == 1
    assert report["counts"]["STRATEGY_EVALUATED"] == 0


def test_guard_recovery_only_latest_native_minute_reaches_real_buy_preflight(tmp_path, monkeypatch):
    """Use original native bar selector and canonical risk preflight, no transport/DB authority."""
    from tests.us.test_us_20261202_minute_to_canonical_entry import _case, _native_minute, NY
    from tests.us.test_us_order_preflight_backfill import _intent, _state
    from trader.us.execution.order_router import BuyPreflightSession
    rows, scope, clock, db = _case(tmp_path, monkeypatch)
    day = "2026-12-01"
    try:
        _native_minute(db,clock)
        consumed={}
        poll=hot.make_locked_minute_slot_poll(
            env="practice",scope=scope,trade_date=day,base=tmp_path,
            clock=lambda:clock[0].timestamp(),monotonic=lambda:50.0,consumed=consumed)
        prior=poll()
        kw=dict(env="practice",scope=scope,trade_date=day,
                session_run_id="fixture-run",tick_id="guard-tick",session_generation=1)
        proof=hot.minute_guard_skip_proof(
            prior, trade_date=day,session_run_id="fixture-run",tick_id="guard-tick",
            session_generation=1,reason="PROTECTION_COVERAGE_UNVERIFIED",
            entry_guard_taken=True,entry_engine_called=False,ordinary_route_count=0)
        child={"minute_focus_guard_skip_proof":proof,"entry_intents":0,
                "orders":[{"side":"SELL","status":"ACK"}],
                "minute_focus_symbol_results":[dict(symbol=p[0],exchange=p[1],
                    minute=p[2],status="SKIPPED_GUARD") for p in prior["pairs"]]}
        assert hot.acknowledge_locked_minute_slot(prior,consumed,child,
                    base=tmp_path,**kw) == "SKIPPED_GUARD"
        assert poll() is None
        clock[0]=datetime(2026,12,1,10,2,8,tzinfo=NY)
        for row in rows[:8]:
            assert observer.persist_bars(
                db,trade_date=day,symbol=row["symbol"],owner="US_STANDARD",
                native_rows=[{"xymd":"20261201","xhms":"100100","open":"100",
                  "high":"101","low":"99","last":"100.5","evol":"100","eamt":"10000"}],
                now_et=clock[0])==1
        later=poll()
        assert len(later["pairs"])==8
        assert all(p[2]!=prior["pairs"][0][2] for p in later["pairs"])
        eligible=hot.select_focused_minute_rows(
            rows,later,env="practice",scope=scope,trade_date=day,
            now_epoch=clock[0].timestamp(),base=tmp_path)
        assert len(eligible)==8

        # Same canonical preflight policy/environment as existing risk fixture.
        # All broker transport remains absent; only synthetic pending-order input.
        config={"TRADING_REGION":"US","US_AGENT_ENABLED":"1","KIS_ENV":"practice",
                "STRATEGY_ENV":"practice","US_PAPER_TRADING_ENABLED":"1","DRY_RUN":"1",
                "US_MAX_ORDER_USD":"10000","US_MAX_DAILY_NOTIONAL_USD":"50000",
                "US_MAX_POSITIONS":"30","US_MAX_POSITION_WEIGHT":"1",
                "US_MIN_CASH_BUFFER_USD":"0","US_ORDER_ACCEPTED_IS_NOT_FILLED":"1"}
        for key,value in config.items():monkeypatch.setenv(key,value)
        # US415 runs deliberately disarmed, whereas the older pure preflight
        # fixture leaves US_ORDER_ARMED unset. First verify the real disarmed
        # guard. Then use only its existing paper-unit input contract for the
        # side-effect-free preflight (never route_order / broker transport).
        monkeypatch.setenv("KIS_HTTP_BLOCK","1")
        monkeypatch.setenv("ALLOW_REAL_ORDER","0")
        monkeypatch.setenv("LIVE_TRADING_ENABLED","0")
        monkeypatch.setenv("US_ORDER_ARMED","0")
        def no_router(*_args,**_kwargs):
            raise AssertionError("Risk preflight must not enter order transport")
        monkeypatch.setattr("trader.us.execution.order_router.route_order",no_router)
        disarmed_state=_state(count=5);disarmed_state["now"]=clock[0]
        disarmed=BuyPreflightSession(target=1,projected_state=disarmed_state,
                     allowed_symbols={row["symbol"] for row in eligible})
        denied=disarmed.consider(_intent(eligible[0]["symbol"],
                     exchange=eligible[0]["exchange"],trade_date=day))
        assert not denied.allowed and denied.reason=="dry_run_enabled"
        monkeypatch.delenv("US_ORDER_ARMED",raising=False)
        monkeypatch.setattr("trader.us.budget.resolve_us_order_budget",lambda cash:{
            "effective_order_budget_usd":cash,"capital_usd_cap":max(cash,1)})
        # Current risk gate deliberately uses strict persistent-state APIs,
        # not the older repository fallback. Exercise real fail-closed risk
        # semantics on an unknown input before supplying disposable proof.
        monkeypatch.setenv("US_BLOCK_REBUY_AFTER_SELL_SAME_DAY","1")
        monkeypatch.setattr("trader.us.db.strict_order_state.load_today_symbols_sold_strict",
                            lambda **_:set())
        def unavailable(**_):
            raise RuntimeError("fixture_database_unavailable")
        monkeypatch.setattr("trader.us.db.strict_order_state.has_pending_order_for_symbol_side_strict",
                            unavailable)
        baseline_state=_state(count=5);baseline_state["now"]=clock[0]
        blocked=BuyPreflightSession(target=1,projected_state=baseline_state,
                    allowed_symbols={row["symbol"] for row in eligible})
        unknown=blocked.consider(_intent(eligible[0]["symbol"],
                    exchange=eligible[0]["exchange"],trade_date=day))
        assert not unknown.allowed and unknown.reason=="pending_order_state_unknown"
        def pending(symbol,side,trade_date=None,**_):
            assert side=="BUY" and trade_date==day
            return symbol==eligible[0]["symbol"]
        monkeypatch.setattr("trader.us.db.strict_order_state.has_pending_order_for_symbol_side_strict",
                            pending)
        for holdings in (5,10,15):
            projected=_state(count=holdings)
            projected["now"]=clock[0]
            positions=[{"symbol":f"H{i:02}"} for i in range(holdings)]
            risk=BuyPreflightSession(target=1,projected_state=projected,
                     allowed_symbols={row["symbol"] for row in eligible},
                     current_positions=positions,available_new_symbol_slots=30-holdings)
            for row in eligible:
                intent=_intent(row["symbol"],exchange=row["exchange"],trade_date=day)
                risk.consider(intent)
            assert risk.diagnostics()["attempted"]==2
            assert risk.rejected[0]["reason"]=="pending_order_exists"
            assert [i["symbol"] for i in risk.accepted]==[eligible[1]["symbol"]]
        assert db.execute("""SELECT state FROM minute_analysis_ledger
                   WHERE minute_et=?""",(prior["pairs"][0][2],)).fetchone()==("SKIPPED_GUARD",)
        assert db.execute("SELECT count(*) FROM minute_analysis_ledger WHERE state='IN_FLIGHT'").fetchone()==(8,)
        assert poll() is None
    finally:
        db.close()


def test_late_local_protection_guard_not_confused_with_attempted_broker_submit(tmp_path,monkeypatch):
    # Exact #811 local block certificate (one ordinary-loop visit, no router).
    # A generic BLOCKED or a possible-send row is deliberately insufficient.
    for mode in ("exact", "missing_flag", "missing_broker_submit",
                 "possible_send", "wrong_reason", "wrong_intent"):
        path=tmp_path/mode;path.mkdir()
        clock,db,state,poll=_poll_case(path,monkeypatch)
        try:
            focus=poll()
            row={"status":"BLOCKED","reason":"PROTECTION_COVERAGE_UNVERIFIED",
                 "intent":{"symbol":"AAA","side":"BUY"},"symbol":"AAA","side":"BUY",
                 "broker_submit":False,"kis_ack":False,"requires_reconcile":False,
                 "minute_local_pre_route_guard":True}
            if mode=="missing_flag":row.pop("minute_local_pre_route_guard")
            elif mode=="missing_broker_submit":row.pop("broker_submit")
            elif mode=="possible_send":row["broker_submit"]=True
            elif mode=="wrong_reason":row["reason"]="unknown_guard"
            elif mode=="wrong_intent":row["intent"]["symbol"]="OTHER"
            child=_scoped_result(focus,statuses=["NOT_EVALUATED"],
                        attempts=["AAA"],orders=[row])
            # Late coverage degradation means the aggregate engine completion
            # flag is false, despite the genuine local non-submission evidence.
            child["minute_focus_result_scope"]["entry_engine_completed"]=False
            audit=hot.MinuteSessionAudit();audit.dispatch("fixture-tick",focus)
            expected="PRE_SEND_BLOCKED" if mode=="exact" else "UNCERTAIN"
            assert hot.acknowledge_locked_minute_slot(focus,state,child,
                     base=path,audit=audit,**_guard_kwargs())==expected,mode
            assert audit.report()["counts"]["PRE_SEND_BLOCKED"]==int(mode=="exact")
            assert audit.report()["counts"]["SUBMIT_UNCERTAIN"]==int(mode!="exact")
            assert db.execute("SELECT state FROM minute_analysis_ledger").fetchone()==(expected,)
            assert poll() is None  # never releases same bar for retry
        finally:
            db.close()


# Exact native normal WAIT proof; no order authority.
from copy import deepcopy
import pytest

_WAIT_MINUTE="2026-12-29T10:20:00-05:00"
_WAIT_FOCUS={"kind":"minute_slot","generation":"native-generation","pairs":[["AAA","NYSE",_WAIT_MINUTE]]}
_WAIT_BLOCK={"symbol":"AAA","reason":"reversal_not_confirmed","state":"WAIT","block_stage":"intent_generation"}
_WAIT_OP={"symbol":"AAA","family":"ENTRY_PULLBACK","state":"WAIT","reason":"reversal_not_confirmed",
    "verified_bars":50,"last_completed_bar_et":_WAIT_MINUTE,"last_completed_bar_age_sec":82,"observed_at_et":"2026-12-29T10:21:22-05:00",
    "opening_coverage":{"observed_1m":30}}
def _typed_wait_status(**overrides):
    params=dict(eligible_rows=[{"symbol":"AAA"}],blocked_rows=[dict(_WAIT_BLOCK)],
      evaluated_symbols=["AAA"],engine_completed=True,entry_intents=[],opportunity_rows=[deepcopy(_WAIT_OP)])
    params.update(overrides)
    return hot.classify_locked_minute_symbol_results(_WAIT_FOCUS,**params)[0]["status"]

@pytest.mark.parametrize("family,reason",[("ENTRY_PULLBACK","reversal_not_confirmed"),("ENTRY_MOMENTUM","reversal_not_confirmed"),("ENTRY_BREAKOUT","breakout_not_confirmed")])
def test_typed_native_strategy_wait_exact(family,reason):
    assert _typed_wait_status(blocked_rows=[{**_WAIT_BLOCK,"reason":reason}],opportunity_rows=[{**_WAIT_OP,"family":family,"reason":reason}])=="EVALUATED_WAIT"

@pytest.mark.parametrize("change",[
    {"opportunity_rows":[]},{"opportunity_rows":[{k:v for k,v in _WAIT_OP.items() if k!="observed_at_et"}]},
    {"opportunity_rows":[{**_WAIT_OP,"observed_at_et":"2026-12-29T10:21:22"}]},
    {"opportunity_rows":[{**_WAIT_OP,"observed_at_et":"2026-12-29T10:23:01-05:00"}]},
    {"opportunity_rows":[{**_WAIT_OP,"observed_at_et":"2026-12-30T10:21:22-05:00"}]},
    {"opportunity_rows":[{**_WAIT_OP,"observed_at_et":"2026-12-29T10:21:59-05:00"}]},{"opportunity_rows":[{**_WAIT_OP,"last_completed_bar_et":"2026-12-29T10:21:00-05:00"}]},
    {"opportunity_rows":[{**_WAIT_OP,"last_completed_bar_et":"2026-12-29T10:20:00"}]},
    {"opportunity_rows":[{**_WAIT_OP,"last_completed_bar_age_sec":181}]},
    {"opportunity_rows":[{**_WAIT_OP,"last_completed_bar_age_sec":11}]},
    {"opportunity_rows":[{**_WAIT_OP,"verified_bars":29}]},
    {"opportunity_rows":[{**_WAIT_OP,"opening_coverage":{"observed_1m":29}}]},
    {"opportunity_rows":[{**_WAIT_OP,"family":"ENTRY_BREAKOUT"}]},
    {"opportunity_rows":[{**_WAIT_OP,"state":"WATCH"}]},
    {"opportunity_rows":[_WAIT_OP,_WAIT_OP]},
    {"blocked_rows":[]},
    {"blocked_rows":[{**_WAIT_BLOCK,"state":"UNKNOWN"}]},
    {"blocked_rows":[_WAIT_BLOCK,_WAIT_BLOCK]},
    {"blocked_rows":[{**_WAIT_BLOCK,"block_stage":"preflight"}]},
    {"eligible_rows":[]},
    {"evaluated_symbols":[]},
    {"engine_completed":False},
    {"entry_intents":[{"symbol":"AAA","side":"BUY"}]},
])
def test_missing_partial_or_contradictory_wait_proof_never_done(change):
    assert _typed_wait_status(**change)=="NOT_EVALUATED"

@pytest.mark.parametrize("reason",["spread_exceeds_limit","fresh_broker_quote_missing","recent_minute_bars_stale",
    "opening_minute_bars_insufficient","stop_reference_too_far","unfavorable_reference_reward_risk","entry_ceiling_below_ask"])
def test_real_risk_or_data_gate_remains_pre_send_blocked(reason):
    assert _typed_wait_status(blocked_rows=[{**_WAIT_BLOCK,"reason":reason}],opportunity_rows=[{**_WAIT_OP,"reason":reason}])=="EVALUATED_BLOCKED"

def test_other_actual_block_not_overridden_by_normal_wait():
    assert _typed_wait_status(blocked_rows=[_WAIT_BLOCK,{"symbol":"AAA","reason":"pending_order","block_stage":"preflight"}])=="EVALUATED_BLOCKED"

def test_strict_ack_requires_no_order_and_completed_engine():
    proof={"entry_engine_called":True,"entry_engine_completed":True,"ordinary_route_count":0,"attempted_buy_symbols":[]}
    assert hot._partition_scoped_minute("EVALUATED_WAIT","AAA",proof,{})==("DONE","STRATEGY_EVALUATED")
    assert hot._partition_scoped_minute("EVALUATED_WAIT","AAA",{**proof,"attempted_buy_symbols":["AAA"],"ordinary_route_count":1},{})==("UNCERTAIN","SUBMIT_UNCERTAIN")
    assert hot._partition_scoped_minute("EVALUATED_WAIT","AAA",proof,{"AAA":[{"status":"BROKER_SUBMIT_RESULT_UNKNOWN"}]})==("UNCERTAIN","SUBMIT_UNCERTAIN")
    assert hot._partition_scoped_minute("EVALUATED_WAIT","AAA",{**proof,"entry_engine_completed":False},{})==("UNCERTAIN","SUBMIT_UNCERTAIN")
