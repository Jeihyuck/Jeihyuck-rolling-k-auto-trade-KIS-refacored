from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal
import unittest
from unittest.mock import patch

from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.prep_workset import PrepLockEvidence, build_workset
from trader.compact_core_v4.us_atr_evidence import USATRSelection
from trader.compact_core_v4.us_atr_daily_source import DailyATRSource, build_pool_from_daily
from trader.us_daily_atr import compute_atr_pct


class DailyATRSourceTest(unittest.TestCase):
    def setUp(self):
        # The pure CI suite has no YAML dependency. December 2026 fixture
        # dates are explicitly known exchange sessions; production loader
        # failure behavior is separately exercised by USATRCalendar.
        loaded=patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None)
        loaded.start();self.addCleanup(loaded.stop)
        scope = Scope("US", "fixture", date(2026, 12, 24), "epoch")
        days = tuple(d for d in (scope.trading_date-timedelta(days=i) for i in range(21,0,-1)) if d.weekday()<5)
        self.source = DailyATRSource(scope, "verified-generation", days, "KIS_US_DAILY", True, .25, .20)
        self.symbols = tuple(f"S{i}" for i in range(211))

    def batch(self, symbol):
        return [dict(symbol=symbol, market="US", source="KIS_US_DAILY", date=d,
                     open=Decimal("100.25")+i, high=Decimal("101.50")+i,
                     low=Decimal("99.25")+i, close=Decimal("100.75")+i)
                for i,d in enumerate(self.source.completed_sessions)]

    def test_actual_decimal_input_derived_not_caller_atr(self):
        rows = self.batch("S0")
        for row in rows:
            row.update(atr_pct=.99, atr_status="ERROR")
        pool = build_pool_from_daily(self.source, ["S0"], {"S0": rows})
        self.assertEqual((round(2.25/114.75,4),"OK"), (pool.rows[0].value,pool.rows[0].status))
        rows[-1]["high"] = Decimal("120")
        changed = build_pool_from_daily(self.source, ["S0"], {"S0": rows})
        self.assertNotEqual(pool.source_digest,changed.source_digest)
        self.assertNotEqual(pool.rows[0].value,changed.rows[0].value)

    def test_211_invalid_and_21_valid_keep_observation_and_protection(self):
        rows = {s: self.batch(s) for s in self.symbols}
        for batch in rows.values():
            for row in batch:
                row["high"] = Decimal("NaN")
        pool = build_pool_from_daily(self.source,self.symbols,rows)
        self.assertEqual((),pool.valid_symbols)
        lock = PrepLockEvidence(self.source.scope,self.symbols[:4],self.symbols[4:8],
                                frozenset(self.symbols[:8]),"a"*64,True)
        bad = USATRSelection(pool,self.symbols[:21],lock)
        work = build_workset(scope=self.source.scope,pb1_holdings=frozenset({"TMO"}),
                            infinite_holdings=frozenset({"TQQQ"}),verified_position_ownership=True,prep=bad.entry_lock)
        self.assertEqual("PREP_OBSERVATION_ONLY",work.prep_state)
        self.assertEqual(frozenset({"TMO"}),work.workset.pb1_holdings)
        self.assertEqual(frozenset({"TQQQ"}),work.workset.infinite_holdings)
        for s in self.symbols[:21]:
            rows[s] = self.batch(s)
        pool = build_pool_from_daily(self.source,self.symbols,rows)
        self.assertEqual(self.symbols[:21],pool.valid_symbols)
        selection = USATRSelection(pool,pool.valid_symbols,lock)
        cand = dict(symbol="S0",atr_pct=pool.rows[0].value,atr_status="OK",rank_final30=1)
        self.assertIsNotNone(selection.verify_candidate(lock,cand,21))
        self.assertIsNone(selection.verify_candidate(lock,cand|{"atr_pct":.99},21))
        self.assertFalse(USATRSelection(pool,self.symbols[:30],lock).entry_lock.entry_candidates)
        risk_off = replace(lock,entry_candidates=frozenset())
        self.assertFalse(USATRSelection(pool,pool.valid_symbols,risk_off).entry_lock.entry_candidates)

    def test_wrong_date_duplicate_source_identity_conflict_and_missing(self):
        valid = self.batch("S0")
        cases = [valid[:-1],valid[:-1]+[valid[0]],valid[:-1]+[valid[-1]|{"date":self.source.scope.trading_date}],
                 valid[:-1]+[valid[-1]|{"source":"OTHER"}],valid[:-1]+[valid[-1]|{"symbol":"OTHER"}],
                 valid[:-1]+[valid[-1]|{"market":"KR"}],valid[:-1]+[valid[-1]|{"clos":"999"}],
                 valid[:-1]+[valid[-1]|{"xymd":"20261201"}],
                 valid[:-1]+[valid[-1]|{"date":"2026-12-23T23:59:59"}]]
        for case in cases:
            with self.subTest(case=case[-1]):
                pool=build_pool_from_daily(self.source,["S0","S1"],{"S0":case,"S1":self.batch("S1")})
                self.assertEqual(("S1",),pool.valid_symbols)
        with self.assertRaises(ValueError):replace(self.source,verified=False)
        with self.assertRaises(ValueError):replace(self.source,completed_sessions=self.source.completed_sessions[:-1]+(self.source.scope.trading_date,))
        with self.assertRaises(ValueError):replace(self.source,max_atr_pct=float("inf"))
        with self.assertRaises(ValueError):build_pool_from_daily(self.source,["S0"],{"OTHER":valid})

    def test_explicit_native_incomplete_candle_is_not_a_completed_session(self):
        # Legacy canonical KIS/price_daily rows are attested by the exact
        # 15-session source envelope and need not carry the optional marker.
        for marker in (False,None,0,1,"true","false",{},[]):
            with self.subTest(marker=marker):
                partial=self.batch("S0")
                partial[-1]["complete"]=marker
                sibling=self.batch("S1")
                pool=build_pool_from_daily(self.source,["S0","S1"],{"S0":partial,"S1":sibling})
                self.assertEqual(("S1",),pool.valid_symbols)
                self.assertEqual("INVALID_DAILY_SOURCE",pool.rows[0].status)
        complete=self.batch("S0")
        for row in complete:row["complete"]=True
        self.assertEqual(build_pool_from_daily(self.source,["S0"],{"S0":self.batch("S0")}),
                         build_pool_from_daily(self.source,["S0"],{"S0":complete}))

    def test_shared_native_sanity_limits_and_freeze(self):
        rows=self.batch("S0")
        pool=build_pool_from_daily(self.source,["S0"],{"S0":rows})
        normalized=[dict(date=r["date"].isoformat(),**{k:float(r[k]) for k in ("open","high","low","close")}) for r in rows]
        self.assertEqual(compute_atr_pct(normalized,return_status=True),(pool.rows[0].value,pool.rows[0].status))
        strict=build_pool_from_daily(replace(self.source,max_atr_pct=.01),["S0"],{"S0":rows})
        self.assertEqual("ERROR_ATR_SANITY_FAILED",strict.rows[0].status)
        self.assertFalse(strict.valid_symbols)
        self.assertNotEqual(pool.source_digest,strict.source_digest)
        swapped=build_pool_from_daily(self.source,["S0"],{"S0":list(reversed(rows))})
        self.assertEqual(pool,swapped)

