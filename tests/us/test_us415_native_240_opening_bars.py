"""US415: offline acceptance for 8 genuine KIS-native 1m feeds.

Synthetic fixtures verify *parser, storage, reader contracts only*. Passing
cannot be presented as proof of real KIS 240 native bars on WSL.
"""
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from trader.us.entry_timing.opening_observer import (
    load_bars, open_store, persist_bars, store_path, opening_locked_coverage,
)
from trader.us.entry_timing.opportunity import opening_coverage

DAY = "2026-12-01"
NY = ZoneInfo("America/New_York")
OPEN = datetime(2026, 12, 1, 9, 30, tzinfo=NY)
CLOSE = datetime(2026, 12, 1, 10, 0, tzinfo=NY)


def _native_minute(at, base):
    # Exactly the original documented KIS overseas 1m keys. Do not derive
    # OHLCV from WebSocket quotes or a local clock.
    return {
        "xymd": at.strftime("%Y%m%d"),
        "xhms": at.strftime("%H%M%S"),
        "open": str(base),
        "high": str(base + 1),
        "low": str(base - 1),
        "last": str(base),
        "evol": "100",
        "eamt": str(base * 100),
    }


def test_eight_locked_symbols_have_240_verified_completed_native_bars(tmp_path):
    store = store_path(env="practice", account_scope="account:epoch",
                       trade_date=DAY, base=tmp_path)
    symbols = [f"US{i:02d}" for i in range(8)]
    with open_store(store) as db:
        total = 0
        for i, symbol in enumerate(symbols):
            bars = [_native_minute(OPEN + timedelta(minutes=j), 100 + i)
                    for j in range(30)]
            # A row at 10:00 cannot be counted before 10:01.
            bars.append(_native_minute(CLOSE, 100 + i))
            inserted = persist_bars(
                db, trade_date=DAY, symbol=symbol, owner="US_STANDARD",
                native_rows=bars, now_et=CLOSE)
            assert inserted == 30
            total += inserted
        assert total == 240
        assert sum(len(load_bars(db, trade_date=DAY, symbol=s))
                   for s in symbols) == 240
        locked = {"HOT": [(s, "NYSE") for s in symbols[:4]],
                  "WARM": [(s, "NYSE") for s in symbols[4:]], "COLD": []}
        all_eight = opening_locked_coverage(db, trade_date=DAY, lanes=locked)
        assert all_eight["state"] == "COMPLETE_FOR_SELECTED"
        assert all_eight["selected"] == 8 and all_eight["observed"] == 240
        assert all_eight["missing"] == 0 and all_eight["target_8x30_met"]
        # Backfilled native bars are still complete but not low-latency live
        # observations. Don't silently report a false <5s collection SLA.
        assert all_eight["first_persist_lag_samples"] == 240
        assert all_eight["bar_close_to_first_persist_over_5s"] == 240
        assert all_eight["bar_close_to_first_persist_p95_ms"] > 5000
        assert all_eight["latency_measure"] == "BAR_CLOSE_TO_FIRST_NATIVE_BAR_PERSIST"
        # PREP may legitimately select fewer than eight; never fabricate
        # a replacement or call a 210-bar day a failed eight-symbol trade.
        seven = {**locked, "WARM": locked["WARM"][:-1]}
        partial = opening_locked_coverage(db, trade_date=DAY, lanes=seven)
        assert partial["state"] == "COMPLETE_FOR_SELECTED"
        assert partial["observed"] == 210 and not partial["target_8x30_met"]
        # Repeated native observations may not double-count a completed bar.
        duplicate = persist_bars(
            db, trade_date=DAY, symbol=symbols[0], owner="US_STANDARD",
            native_rows=[_native_minute(OPEN + timedelta(minutes=j), 100)
                         for j in range(30)], now_et=CLOSE)
        assert duplicate == 0
    with open_store(store) as reopened:
        for s in symbols:
            stored = load_bars(reopened, trade_date=DAY, symbol=s)
            assert len(stored) == 30
            coverage = opening_coverage(stored, DAY)
            assert coverage["observed_1m"] == 30
            assert coverage["missing_1m"] == 0
            assert coverage["first_bar"].startswith("2026-12-01T09:30")
            assert coverage["last_bar"].startswith("2026-12-01T09:59")


def test_missing_or_incomplete_native_minute_never_becomes_a_synthetic_bar(tmp_path):
    store = store_path(env="practice", account_scope="account:epoch",
                       trade_date=DAY, base=tmp_path)
    with open_store(store) as db:
        raw = [_native_minute(OPEN + timedelta(minutes=i), 100)
               for i in range(30) if i != 15]
        raw.append(_native_minute(CLOSE, 100))
        assert persist_bars(
            db, trade_date=DAY, symbol="US00", owner="US_STANDARD",
            native_rows=raw, now_et=CLOSE) == 29
        stored = load_bars(db, trade_date=DAY, symbol="US00")
        assert opening_coverage(stored, DAY)["observed_1m"] == 29
        assert opening_coverage(stored, DAY)["missing_1m"] == 1
        incomplete = opening_locked_coverage(db, trade_date=DAY,
            lanes={"HOT": [("US00", "NYSE")], "WARM": [], "COLD": []})
        assert incomplete["state"] == "DATA_WAIT"
        assert incomplete["observed"] == 29 and incomplete["missing"] == 1
        assert persist_bars(
            db, trade_date=DAY, symbol="TQQQ", owner="US_STANDARD",
            native_rows=raw, now_et=CLOSE) == 0


def test_rolling_coverage_never_expects_future_uncompleted_bars(tmp_path):
    # Complete replay data may be present in SQLite, but an earlier
    # 09:45 audit must not see the future 09:45-09:59 minutes.
    store = store_path(env="practice", account_scope="account:epoch",
                       trade_date=DAY, base=tmp_path)
    syms = [f"US{i:02d}" for i in range(8)]
    lanes = {"HOT": [(symbol, "NYSE") for symbol in syms[:4]],
             "WARM": [(symbol, "NYSE") for symbol in syms[4:]],
             "COLD": []}
    with open_store(store) as db:
        for i, symbol in enumerate(syms):
            raw = [_native_minute(OPEN + timedelta(minutes=j), 100 + i)
                   for j in range(30)]
            assert persist_bars(
                db, trade_date=DAY, symbol=symbol, owner="US_STANDARD",
                native_rows=raw, now_et=CLOSE) == 30

        opening = opening_locked_coverage(
            db, trade_date=DAY, lanes=lanes,
            now_et=OPEN + timedelta(seconds=15),
        )
        assert opening["completed_minutes_per_symbol"] == 0
        assert opening["expected_selected"] == 0
        assert opening["observed"] == opening["missing"] == 0
        assert opening["state"] == "OPENING_IN_PROGRESS"

        half = opening_locked_coverage(
            db, trade_date=DAY, lanes=lanes,
            now_et=OPEN + timedelta(minutes=15, seconds=12),
        )
        assert half["state"] == "OPENING_IN_PROGRESS"
        assert half["completed_minutes_per_symbol"] == 15
        assert half["expected_selected"] == 8 * 15
        assert half["expected_full_opening"] == 240
        assert half["observed"] == 8 * 15
        assert half["missing"] == 0
        assert half["first_persist_lag_samples"] == 8 * 15
        assert not half["target_8x30_met"]

        final = opening_locked_coverage(
            db, trade_date=DAY, lanes=lanes, now_et=CLOSE,
        )
        assert final["state"] == "COMPLETE_FOR_SELECTED"
        assert final["expected_selected"] == 240
        assert final["observed"] == 240
        assert final["missing"] == 0
        assert final["target_8x30_met"]


def test_rolling_coverage_reports_completed_missing_minutes_only(tmp_path):
    import pytest
    store = store_path(env="practice", account_scope="account:epoch",
                       trade_date=DAY, base=tmp_path)
    with open_store(store) as db:
        rows = [_native_minute(OPEN + timedelta(minutes=i), 100)
                for i in range(30) if i != 7]
        assert persist_bars(
            db, trade_date=DAY, symbol="US00", owner="US_STANDARD",
            native_rows=rows, now_et=CLOSE) == 29
        lanes = {"HOT": [("US00", "NYSE")], "WARM": [], "COLD": []}
        first = opening_locked_coverage(
            db, trade_date=DAY, lanes=lanes,
            now_et=OPEN + timedelta(minutes=7),
        )
        assert first["expected_selected"] == first["observed"] == 7
        assert first["missing"] == 0
        after_missing = opening_locked_coverage(
            db, trade_date=DAY, lanes=lanes,
            now_et=OPEN + timedelta(minutes=8),
        )
        assert after_missing["expected_selected"] == 8
        assert after_missing["observed"] == 7
        assert after_missing["missing"] == 1
        with pytest.raises(ValueError, match="US_OPENING_COVERAGE_TIME_UNVERIFIED"):
            opening_locked_coverage(
                db, trade_date=DAY, lanes=lanes,
                now_et=datetime(2026, 12, 1, 9, 40),
            )
