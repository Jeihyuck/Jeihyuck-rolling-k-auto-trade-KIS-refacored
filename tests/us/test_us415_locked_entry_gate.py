"""US415: scoped PREP lock is a new-entry admission fence, never an order permit."""
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest


@pytest.mark.parametrize("locked", [True, False])
@pytest.mark.parametrize("publish_priority", [True, False])
@pytest.mark.parametrize("observer_enabled", [True, False])
def test_entry_engine_does_not_lookup_cold_or_unverified_new_candidates(
        monkeypatch, locked, publish_priority, observer_enabled):
    from trader.us.db import repos
    from trader.us.entry_timing import opening_observer
    from trader.us.pb1.us_entry_engine import generate_entry_intents

    monkeypatch.setenv("KIS_ENV", "practice")
    monkeypatch.setenv("US_OPENING_OBSERVER_ENABLED", "1" if observer_enabled else "0")
    monkeypatch.setenv("US_ENTRY_WINDOW_SCOPE", "account:epoch")
    monkeypatch.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "1")
    monkeypatch.setenv("US_MIN_ENTRY_SCORE", "0.01")
    monkeypatch.setattr(repos, "_get_engine_or_none", lambda: None)
    monkeypatch.setattr(repos, "has_pending_order_for_symbol_side", lambda **kwargs: False)
    monkeypatch.setattr(repos, "has_position", lambda symbol: False)
    monkeypatch.setattr(repos, "load_today_order_keys", lambda trade_date: set())
    candidates = [{"symbol": f"P{i:02d}", "exchange": "NYSE",
                   "rank_final30": i+1, "score": 1.0 - i * .01,
                   "entry_style_selected": "ENTRY_PULLBACK"}
                  for i in range(12)]
    requested=[]
    class Prices:
        def get_current_price(self, symbol, exchange):
            requested.append(symbol)
            return {"last": 0}
    if locked:
        monkeypatch.setattr(opening_observer, "locked_prep_entry_pairs", lambda **kw:
            {(f"P{i:02d}", "NYSE") for i in range(8)})
    else:
        def cannot_read(**kw):
            raise ValueError("PREP_SCOPE_INVALID")
        monkeypatch.setattr(opening_observer, "locked_prep_entry_pairs", cannot_read)
    monkeypatch.setattr(opening_observer,"publish_preminute_candidates",lambda **kw:
        {"generation":"test","hot":min(4,len(kw["candidates"])),
         "warm":max(0,min(4,len(kw["candidates"])-4))})
    diagnostics={}
    intents=generate_entry_intents(
        None, Prices(), set(), 10000, 0, 10000,
        now=datetime(2026,11,25,10,10,tzinfo=ZoneInfo("America/New_York")),
        watchlist_entries=candidates, current_position_symbols=set(),
        max_new_entries=3, diagnostics=diagnostics,
        publish_priority=publish_priority)
    assert intents == []
    assert requested == [f"P{i:02d}" for i in range(8)] if locked else requested == []
    blocked={x["symbol"] for x in diagnostics["blocked"]
             if x["reason"] == "outside_locked_prep_hot_warm"}
    assert blocked == ({f"P{i:02d}" for i in range(8,12)} if locked
                       else {f"P{i:02d}" for i in range(12)})


@pytest.mark.parametrize("observer_enabled", [True, False])
def test_explicit_locked_prep_flag_with_missing_scope_never_allows_cold_buy(
        monkeypatch, observer_enabled):
    """Collector health and session scope are inputs, not a toggle for BUY safety."""
    from trader.us.db import repos
    from trader.us.entry_timing import opening_observer
    from trader.us.pb1.us_entry_engine import generate_entry_intents

    monkeypatch.setenv("KIS_ENV", "practice")
    monkeypatch.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "1")
    monkeypatch.delenv("US_ENTRY_WINDOW_SCOPE", raising=False)
    monkeypatch.setenv("US_OPENING_OBSERVER_ENABLED", "1" if observer_enabled else "0")
    monkeypatch.setenv("US_MIN_ENTRY_SCORE", "0.01")
    monkeypatch.setattr(repos, "_get_engine_or_none", lambda: None)
    monkeypatch.setattr(repos, "has_pending_order_for_symbol_side", lambda **kw: False)
    monkeypatch.setattr(repos, "has_position", lambda symbol: False)
    monkeypatch.setattr(repos, "load_today_order_keys", lambda date: set())
    monkeypatch.setattr(opening_observer, "locked_prep_entry_pairs",
                        lambda **kw: (_ for _ in ()).throw(
                            AssertionError("missing scope must not be used for PREP reads")))
    requested = []
    class Prices:
        def get_current_price(self, symbol, exchange):
            requested.append(symbol)
            return {"last": 100}
    diagnostics = {}
    rows = [{"symbol": "AAA", "exchange": "NYSE", "rank_final30": 1,
             "score": 0.9, "entry_style_selected": "ENTRY_PULLBACK"}]
    intents = generate_entry_intents(
        None, Prices(), set(), 10000, 0, 10000,
        now=datetime(2026, 12, 1, 10, 10,
                     tzinfo=ZoneInfo("America/New_York")),
        watchlist_entries=rows, current_position_symbols=set(),
        max_new_entries=1, diagnostics=diagnostics, publish_priority=False)
    assert intents == []
    assert requested == []
    assert any(v["symbol"] == "AAA" and
               v["reason"] == "outside_locked_prep_hot_warm" and
               v.get("lock_state") == "PREP_SCOPE_MISSING"
               for v in diagnostics["blocked"])
