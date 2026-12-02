"""US-P03: real native bar -> parent wake -> exact focused canonical input.

All proof stays in a private disposable SQLite file. No broker calls or order
requests. Real strategy, portfolio and order gates stay in trade_tick_runner.
"""
from __future__ import annotations

from datetime import datetime
import json
from zoneinfo import ZoneInfo

from trader.us.entry_timing import opening_observer as observer
from trader.us.entry_timing import hot_event_evaluator as hot
from trader.us.prep_contract import _compute_final30_hash

DAY = "2026-12-01"
NY = ZoneInfo("America/New_York")


def _case(tmp_path, monkeypatch):
    from trader.us import market_calendar, path_contract
    from trader.us.db import repos
    from trader.us.entry_timing import opportunity

    rows = [
        {"symbol": f"X{i:02d}", "exchange": "NYSE", "rank_final30": i + 1,
         "score_final": float(90-i), "strategy_owner": "US_STANDARD",
         "entry_style_selected": "ENTRY_PULLBACK"} for i in range(9)
    ]
    contract = {
        "market": "US", "env": "practice", "trade_date": DAY,
        "contract_ok": True, "entry_can_proceed": 1,
        "run_revision": "a"*40,
        "final30_hash": _compute_final30_hash({"final30_scored": rows}),
    }
    contract_path = tmp_path/"prep_contract.json"
    final_path = tmp_path/"final30_scored.json"
    contract_path.write_text(json.dumps(contract), encoding="utf-8")
    final_path.write_text(json.dumps({
        "env": "practice", "trade_date": DAY, "final30_scored": rows,
    }), encoding="utf-8")
    monkeypatch.setattr(path_contract, "us_prep_contract_path", lambda _: contract_path)
    monkeypatch.setattr(path_contract, "us_final30_scored_path", lambda _: final_path)
    monkeypatch.setattr(repos, "load_us_prep_entry_admission_snapshot",
                        lambda **_: {"held": set(), "pending": set()})
    monkeypatch.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "1")
    monkeypatch.setattr(opportunity, "effective_mode", lambda: "ENFORCE")
    now = [datetime(2026, 12, 1, 10, 1, 8, tzinfo=NY)]
    monkeypatch.setattr(market_calendar, "now_ny", lambda: now[0])
    monkeypatch.setattr(market_calendar, "is_us_regular_market_open", lambda _: True)
    scope = "scope:epoch"
    stats = observer.publish_prep_collection_priority(
        env="practice", scope=scope, trade_date=DAY, rows=rows,
        contract=contract, base=tmp_path,
        now_epoch=datetime(2026,12,1,8,30,tzinfo=NY).timestamp(),
    )
    assert (stats["hot"], stats["warm"]) == (4,4)
    db = observer.open_store(observer.store_path(
        env="practice", account_scope=scope, trade_date=DAY, base=tmp_path,
    ))
    return rows, scope, now, db


def _native_minute(db, now, symbol="X00"):
    bar = {
        "xymd": "20261201", "xhms": "100000",
        "open": "100.00", "high": "100.50", "low": "99.00",
        "last": "100.25", "evol": "100", "eamt": "10000",
    }
    assert observer.persist_bars(
        db, trade_date=DAY, symbol=symbol, owner="US_STANDARD",
        native_rows=[bar], now_et=now[0],
    ) == 1


def test_completed_bar_wakes_canonical_input_without_ready_quote(tmp_path, monkeypatch):
    rows, scope, now, db = _case(tmp_path, monkeypatch)
    try:
        _native_minute(db, now)
        monkeypatch.setattr(hot, "read_hot_retry_hints",
                            lambda **_: (_ for _ in ()).throw(
                                AssertionError("Minute wake must not require WS READY")))
        consumed = {}
        poll = hot.make_locked_minute_slot_poll(
            env="practice", scope=scope, trade_date=DAY, base=tmp_path,
            clock=lambda: now[0].timestamp(), monotonic=lambda: 50.0,
            consumed=consumed,
        )
        focus = poll()
        assert focus["kind"] == "minute_slot"
        assert focus["pairs"][0][:2] == ["X00", "NYSE"]
        assert len(focus["pairs"][0]) == 3
        assert poll() is None  # same completed native minute cannot spin
        eligible = hot.select_focused_minute_rows(
            rows, focus, env="practice", scope=scope,
            trade_date=DAY, now_epoch=now[0].timestamp(), base=tmp_path,
        )
        assert [row["symbol"] for row in eligible] == ["X00"]
        assert hot.select_focused_minute_rows(
            rows, focus, env="practice", scope="different:epoch",
            trade_date=DAY, now_epoch=now[0].timestamp(), base=tmp_path,
        ) == []
        assert hot.select_focused_minute_rows(
            rows, focus, env="live", scope=scope,
            trade_date=DAY, now_epoch=now[0].timestamp(), base=tmp_path,
        ) == []
    finally:
        db.close()


def test_missing_or_stale_native_minute_never_authorizes_a_focus(tmp_path, monkeypatch):
    rows, scope, now, db = _case(tmp_path, monkeypatch)
    try:
        _native_minute(db, now)
        poll = hot.make_locked_minute_slot_poll(
            env="practice", scope=scope, trade_date=DAY, base=tmp_path,
            clock=lambda: now[0].timestamp(), monotonic=lambda: 50.0,
        )
        focus = poll()
        assert focus is not None
        # Existing COLD member cannot inherit an existing native event.
        forged = {**focus, "pairs": [["X08", "NYSE", focus["pairs"][0][2]]]}
        assert hot.select_focused_minute_rows(
            rows, forged, env="practice", scope=scope,
            trade_date=DAY, now_epoch=now[0].timestamp(), base=tmp_path,
        ) == []
        # The store's original minute is now too old to re-evaluate.
        now[0] = datetime(2026, 12, 1, 10, 8, 0, tzinfo=NY)
        assert hot.select_focused_minute_rows(
            rows, focus, env="practice", scope=scope,
            trade_date=DAY, now_epoch=now[0].timestamp(), base=tmp_path,
        ) == []
        assert poll() is None
    finally:
        db.close()


def test_native_bar_conflict_prevents_wakeup_and_focused_buy(tmp_path, monkeypatch):
    rows, scope, now, db = _case(tmp_path, monkeypatch)
    try:
        _native_minute(db, now)
        poll = hot.make_locked_minute_slot_poll(
            env="practice", scope=scope, trade_date=DAY,
            base=tmp_path, clock=lambda: now[0].timestamp(),
            monotonic=lambda: 50.0,
        )
        focus = poll()
        assert focus and len(focus["pairs"]) == 1
        minute = focus["pairs"][0][2]
        # Regression against a malicious event's forged generation or minute.
        assert hot.select_focused_minute_rows(
            rows, {**focus, "generation": "bogus"}, env="practice",
            scope=scope, trade_date=DAY,
            now_epoch=now[0].timestamp(), base=tmp_path,
        ) == []
        assert hot.select_focused_minute_rows(
            rows, {**focus, "pairs": [["X00", "NYSE", "2026-12-01T10:02:00-05:00"]]},
            env="practice", scope=scope, trade_date=DAY,
            now_epoch=now[0].timestamp(), base=tmp_path,
        ) == []
        # Mutating native storage to a missing proof is fenced in the child,
        # not trusted because the parent observed it earlier.
        db.execute("DELETE FROM verified_bars WHERE symbol='X00' AND minute_et=?", (minute,))
        db.commit()
        assert hot.select_focused_minute_rows(
            rows, focus, env="practice", scope=scope,
            trade_date=DAY, now_epoch=now[0].timestamp(), base=tmp_path,
        ) == []
    finally:
        db.close()



def test_one_candidate_blocked_by_canonical_filters_does_not_starve_others(
        tmp_path, monkeypatch):
    rows, scope, now, db = _case(tmp_path, monkeypatch)
    try:
        _native_minute(db, now, "X00")
        _native_minute(db, now, "X01")
        poll = hot.make_locked_minute_slot_poll(
            env="practice", scope=scope, trade_date=DAY,
            base=tmp_path, clock=lambda: now[0].timestamp(),
            monotonic=lambda: 50.0,
        )
        focus = poll()
        assert focus is not None and len(focus["pairs"]) == 2
        # Market/cluster filters rejected X01 BEFORE focused BUY evaluation.
        retained = hot.select_focused_minute_rows(
            rows[:1], focus, env="practice", scope=scope, trade_date=DAY,
            now_epoch=now[0].timestamp(), base=tmp_path,
        )
        assert [row["symbol"] for row in retained] == ["X00"]
    finally:
        db.close()
