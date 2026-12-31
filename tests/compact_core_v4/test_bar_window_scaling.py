"""Same-input KR/US 30–390 minute incremental window parity regression.

Counts refer to deterministic fixture work, not a live KIS or DB benchmark.
"""
from dataclasses import replace
from datetime import date,datetime,timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
import unittest
from trader.compact_core_v4.completed_bars import IncrementalBarWindow
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.decision_events import Scope,DecisionWorkset
from trader.compact_core_v4.decision_inputs import bind_completed_bar
from trader.compact_core_v4.decision_payload import encode,decode


class WindowScaling(unittest.TestCase):
    def inputs(self,market,n,symbol):
        day=date(2026,12,23);scope=Scope(market,"fixture",day,"epoch")
        zone=ZoneInfo("Asia/Seoul" if market=="KR" else "America/New_York")
        start=datetime(2026,12,23,9,0 if market=="KR" else 30,tzinfo=zone)
        stop=start+timedelta(minutes=390)
        source="KIS_FHKST03010200" if market=="KR" else "KIS_OVERSEAS_1M"
        field="timestamp" if market=="KR" else "time_et"
        w=IncrementalBarWindow(scope,symbol,source,"generation",session_open=start,recent_limit=30)
        bars=[]
        for i in range(n):
            at=start+timedelta(minutes=i);price=Decimal(100)+Decimal(i%11)/10;volume=100+i%13
            row={field:at.isoformat(),"open":price,"high":price+1,"low":price-1,"close":price,"volume":volume}
            if market=="US":row["turnover"]=price*volume
            b=adapt_verified_bar(row,scope=scope,symbol=symbol,source=source,generation="generation",local_sequence=i,
                observed_at=at+timedelta(minutes=1),session_open=start,session_close=stop,verified_native_scope=True)
            self.assertIsNotNone(b);bars.append(b)
        return w,bars,scope

    def test_same_input_full_scan_reference_parity_with_bounded_memory(self):
        for market,count in (("KR",10),("US",8)):
            for symbol in (f"symbol-{i:02}" for i in range(count)):
                window,bars,scope=self.inputs(market,390,symbol)
                work=DecisionWorkset(scope,frozenset(),frozenset(),frozenset({symbol}),frozenset({symbol}))
                checkpoints={30,120,240,390};sizes=[]
                for idx,bar in enumerate(bars,1):
                    self.assertEqual("ADDED",window.add(bar))
                    if idx not in checkpoints:continue
                    ref=bars[:idx];snap=window.snapshot()
                    self.assertEqual((idx,sum(b.volume for b in ref)),(snap.count,snap.volume))
                    self.assertEqual(None if market=="KR" else sum(b.turnover for b in ref),snap.turnover)
                    self.assertEqual((tuple(ref[:30]),tuple(ref[-30:])),(snap.opening_bars,snap.recent_bars))
                    self.assertTrue(snap.opening_complete);self.assertFalse(snap.coverage_has_gap)
                    self.assertEqual(30,len(window._opening));self.assertEqual(30,len(window._recent_by_start))
                    # Serialized decision is bounded even when raw archive grows.
                    item=bind_completed_bar(bar,snap,work)[0];payload,digest=encode(item)
                    self.assertEqual(item,decode(payload,digest));sizes.append(len(payload))
                self.assertLess(max(sizes)-min(sizes),500)

    def test_duplicate_index_exact_overlap_eviction_and_correction(self):
        for market in ("KR","US"):
            window,bars,_=self.inputs(market,390,"S")
            for i,bar in enumerate(bars):
                self.assertEqual("ADDED",window.add(bar))
                # Native overlapping pages can contain the last 30 bars.
                for prior in bars[max(0,i-29):i+1]:self.assertEqual("DUPLICATE",window.add(prior))
            snap=window.snapshot();self.assertEqual(390,snap.count)
            self.assertEqual("DUPLICATE",window.add(bars[0]))
            self.assertEqual("DUPLICATE",window.add(bars[-30]))
            self.assertEqual("REBUILD_REQUIRED",window.add(bars[100])) # evicted and not opening
            self.assertEqual("REBUILD_REQUIRED",window.add(replace(bars[-1],volume=999)))
            self.assertEqual(snap,window.snapshot())
            self.assertEqual(30,len(window._recent_by_start))
