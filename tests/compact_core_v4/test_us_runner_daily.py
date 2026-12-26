"""Exact native Runner cache envelope and Wilder/Chandelier parity."""
from copy import deepcopy
from dataclasses import replace
from datetime import date,datetime,timedelta,timezone
from unittest.mock import patch
import unittest
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.us_runner_daily import (build_runner_daily_feature,cache_digest,CACHE_CONTRACT,PROVIDER)
from trader.us.pb1.swing_runner_exit_v3 import chandelier_from_verified_completed_bars
from trader.us.market_calendar import is_us_trading_day
from tests.compact_core_v4.test_us_hard_stop_protection import fixture


class RunnerDailyFeature(unittest.TestCase):
    def setUp(self):
        self.scope=Scope("US","fake",date(2026,12,24),"epoch")
        self.now=datetime(2026,12,24,15,tzinfo=timezone.utc)
        _,args=fixture(self.scope)
        self.contract=args["position"]["entry_exit_contract"]
        self.cal=patch("trader.compact_core_v4.us_runner_daily.us_calendar_load_error",return_value=None)
        self.cal.start();self.addCleanup(self.cal.stop)
        day=self.scope.trading_date-timedelta(days=1);days=[]
        while len(days)<44:
            if is_us_trading_day(day):days.append(day)
            day-=timedelta(days=1)
        rows=[dict(trade_date=d.isoformat(),high=103+i*.2,low=99+i*.2,close=101+i*.2,
                   complete=True,source="KIS_DAILY_VERIFIED",adjustment_basis="RAW_KIS_MODP0")
              for i,d in enumerate(reversed(days))]
        facts=dict(contract=CACHE_CONTRACT,symbol="TMO",exchange="NASD",decision_date="2026-12-24",
            last_completed_date=rows[-1]["trade_date"],captured_utc=(self.now-timedelta(hours=2)).isoformat(),
            provider=PROVIDER,modp="0",bars=rows)
        self.cache=facts|{"sha256":cache_digest(facts)}
    def build(self,**changes):
        return build_runner_daily_feature(**(dict(scope=self.scope,symbol="TMO",exchange="NASD",
            contract=self.contract,cache=self.cache,verified_original_source=True,now=self.now)|changes))
    def signed(self,change):
        facts={k:deepcopy(v) for k,v in self.cache.items() if k!="sha256"}
        change(facts);return facts|{"sha256":cache_digest(facts)}
    def test_exact_native_result_and_1000_quote_reuses_without_recompute(self):
        p=self.contract["management"]["runner_exit"]
        native=chandelier_from_verified_completed_bars(self.cache["bars"],decision_date="2026-12-24",
            atr_period=p["atr_period"],lookback=p["chandelier_lookback"],multiplier=p["chandelier_atr_mult"],
            ratchet=p["chandelier_ratchet"])
        f=self.build();self.assertIsNotNone(f);self.assertEqual(44,f.rows_count)
        with patch("trader.compact_core_v4.us_runner_daily.chandelier_from_verified_completed_bars",side_effect=AssertionError("recompute")):
            for _ in range(1000):
                self.assertEqual(native,f.evidence(self.scope,"TMO","NASD",self.contract["sha256"],self.now))
        self.assertFalse(f.evidence(self.scope,"TMO","NASD",self.contract["sha256"],self.now+timedelta(days=1))["valid"])
        self.assertFalse(f.evidence(self.scope,"OTHER","NASD",self.contract["sha256"],self.now)["valid"])
        self.assertFalse(replace(f,result=(("valid",True),("atr14",0.01))).evidence(
            self.scope,"TMO","NASD",self.contract["sha256"],self.now)["valid"])
    def test_signed_but_invalid_cache_cannot_fabricate_atr(self):
        for change in (
            lambda d:d.update(symbol="OTHER"),lambda d:d.update(modp="1"),
            lambda d:d.update(captured_utc=(self.now+timedelta(seconds=1)).isoformat()),
            lambda d:d.update(last_completed_date="2026-12-22"),
            lambda d:d["bars"][-1].update(trade_date="2026-12-24"),
            lambda d:d["bars"][-1].update(complete=False),
            lambda d:d["bars"][-1].update(source="DB"),
            lambda d:d["bars"][-1].update(close=11,low=10,high=12),
            lambda d:d["bars"][-1].update(adjustment_basis="MODP1"),
            lambda d:d["bars"].pop(),
        ):
            self.assertIsNone(self.build(cache=self.signed(change)))
        self.assertIsNone(self.build(verified_original_source=False))
        self.assertIsNone(self.build(cache=self.cache|{"sha256":"a"*64}))
        self.assertIsNone(self.build(symbol="CL"))
        with patch("trader.compact_core_v4.us_runner_daily.us_calendar_load_error",return_value="unverified"):
            self.assertIsNone(self.build())
