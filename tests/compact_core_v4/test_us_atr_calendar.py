from datetime import date,timedelta
from dataclasses import replace
from decimal import Decimal
from unittest.mock import patch
import unittest
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.us_atr_daily_source import DailyATRSource,required_completed_sessions,freeze_daily_source

class USATRCalendar(unittest.TestCase):
    def setUp(self):
        calendar=patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None)
        calendar.start();self.addCleanup(calendar.stop)

    def test_thanksgiving_full_close_excluded_early_close_retained(self):
        scope=Scope("US","fixture",date(2026,11,30),"epoch")
        dates=required_completed_sessions(scope)
        self.assertEqual(15,len(dates))
        self.assertEqual(date(2026,11,27),dates[-1])
        self.assertNotIn(date(2026,11,26),dates)
        self.assertTrue(all(d.weekday()<5 for d in dates))
        source=DailyATRSource(scope,"fixture",dates,"KIS_US_DAILY",True,.25,.20)
        rows=lambda s:[dict(symbol=s,source="KIS_US_DAILY",date=d,open=Decimal("100")+i,high=Decimal("102")+i,
            low=Decimal("99")+i,close=Decimal("101")+i) for i,d in enumerate(dates)]
        bad=rows("BAD");bad[-1]=dict(bad[-1],date=date(2026,11,26))
        pool,_=freeze_daily_source(source,("GOOD","BAD"),{"GOOD":rows("GOOD"),"BAD":bad})
        self.assertTrue(pool._rows_by_symbol["GOOD"].valid)
        self.assertFalse(pool._rows_by_symbol["BAD"].valid)
        wrong=tuple(sorted((set(dates)-{dates[-1]})|{date(2026,11,26)}))
        with self.assertRaises(ValueError):replace(source,completed_sessions=wrong)

    def test_missing_calendar_unsupported_year_or_nontrading_day_fail_closed(self):
        scope=Scope("US","fixture",date(2026,12,24),"epoch")
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value="MISSING"):
            with self.assertRaises(ValueError):required_completed_sessions(scope)
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_supported_years",return_value={2026}):
            with self.assertRaises(ValueError):required_completed_sessions(replace(scope,trading_date=date(2027,1,4)))
            with self.assertRaises(ValueError):required_completed_sessions(replace(scope,trading_date=date(2026,1,2)))
        with self.assertRaises(ValueError):required_completed_sessions(replace(scope,trading_date=date(2026,12,25)))


    def test_2027_config_matches_official_equity_calendar(self):
        from pathlib import Path
        import re
        p=Path(__file__).resolve().parents[2]/"config/us_market_holidays.yaml"
        # Comments contain "early_close:" in the header, so split on YAML key.
        full,early=p.read_text().split("\nearly_close:",1)
        dates=lambda text:set(re.findall(r'^\s*- "(2027-\d{2}-\d{2})"',text,re.MULTILINE))
        self.assertEqual({"2027-01-01","2027-01-18","2027-02-15","2027-03-26","2027-05-31","2027-06-18",
            "2027-07-05","2027-09-06","2027-11-25","2027-12-24"},dates(full))
        self.assertEqual({"2027-11-26"},dates(early))
