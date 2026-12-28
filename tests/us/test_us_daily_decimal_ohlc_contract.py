"""PostgreSQL NUMERIC -> provider -> native ATR regression (no real KIS)."""
from datetime import date, timedelta
from decimal import Decimal
from unittest.mock import patch

import pytest

from trader.us.data_provider import normalize_daily_row, USDataProvider
from trader.us.db.price_daily_repo import _to_provider_row
from trader.us.universe_builder import _compute_atr_pct


def native_rows(n=15):
    # Model psycopg's real NUMERIC return type, unlike a string-only raw fixture.
    return [_to_provider_row(dict(date=date(2026,12,23)-timedelta(days=n-1-i),
              open=Decimal("100.25")+i,high=Decimal("101.50")+i,
              low=Decimal("99.25")+i,close=Decimal("100.75")+i,
              volume=Decimal("1234567"),source="KIS_US_DAILY"),"V") for i in range(n)]


def test_db_numeric_completed_daily_provider_native_atr():
    rows=native_rows()
    # Exact public DB-first entry point. No HTTP synchronization should run.
    audit=dict(last_date="2026-12-23",invalid_close_count=0,duplicate_count=0)
    with patch("trader.us.db.price_daily_repo.load_recent_us_daily_bars",return_value=rows), \
         patch("trader.us.db.price_daily_repo.audit_us_daily_history",return_value=audit):
        result=USDataProvider(offline=True).get_completed_daily_prices_result(
            "V","NYSE",trade_date="2026-12-24",required_bars=15,allow_http_sync=False)
    assert result["quality"]=="OK" and not result["http_sync_attempted"]
    normalized=result["rows"]
    assert normalized[-1]["high"]==float(rows[-1]["high"])
    assert normalized[-1]["low"]==float(rows[-1]["low"])
    assert normalized[-1]["open"]==float(rows[-1]["open"])
    assert normalized[-1]["close"]==float(rows[-1]["close"])
    assert normalized[-1]["volume"]==1234567
    expected=round(2.25/float(rows[-1]["close"]),4)
    assert _compute_atr_pct(normalized,"V",return_status=True)==(expected,"OK")


@pytest.mark.parametrize("invalid",[None,"","bad",0,-1,True,Decimal("NaN"),Decimal("Infinity"),float("nan"),"inf"])
def test_invalid_ohlc_not_fabricated(invalid):
    for field in ("high","low","open","close"):
        row=normalize_daily_row({field:invalid})
        assert row[field] is None


def test_native_kis_strings_and_floats_unchanged():
    a=normalize_daily_row({"xymd":"20261223","clos":"101.25","open":"100.25","high":"102.50","low":"99.25","tvol":"1,234"})
    assert (a["open"],a["high"],a["low"],a["close"],a["volume"])==(100.25,102.50,99.25,101.25,1234)


def test_missing_high_or_low_still_fails_native_atr():
    rows=native_rows()
    for row in rows:row["high"]=None
    normalized=[normalize_daily_row(row) for row in rows]
    assert _compute_atr_pct(normalized,"V",return_status=True)==(None,"INSUFFICIENT_VALID_TR")
