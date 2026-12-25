"""Explicit paired full-input evidence, timings only for isolated replay."""
import unittest
from datetime import date,datetime,timedelta
from dataclasses import replace
from zoneinfo import ZoneInfo
from trader.compact_core_v4.entry_comparison import compare_kr_entry,compare_us_entry
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.decision_events import Scope
import test_kr_entry_advisory as kr_fixture
from unittest.mock import patch
from trader.compact_core_v4.decision_payload import encode,decode
from test_us_entry_advisory import build,PREP,THRESHOLDS


class PairedNativeEntry(unittest.TestCase):
    def fixture(self,market,n,skip=()):
        if market=="KR":
            item,q,now,rows,mark=kr_fixture.KRBoundedEntryParity().make(n,skip)
            start=datetime(2026,12,24,9,tzinfo=ZoneInfo("Asia/Seoul"))
            field="timestamp";kwargs=dict(vwap=99.,vwap_verified=True,pivot=110.,
                trigger_ok=True,setup_ok=True,order_price=mark,native_price_field="ask")
            compare=compare_kr_entry
        else:
            item,q,now,rows=build(Scope("US","fake",date(2026,12,24),"epoch"),n,skip)
            start=datetime(2026,12,24,9,30,tzinfo=ZoneInfo("America/New_York"))
            field="time_et";kwargs=dict(prep=PREP,thresholds=THRESHOLDS,
                        verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
            compare=compare_us_entry
        full=[]
        for r in rows:
            at=datetime.fromisoformat(r[field])
            full.append(adapt_verified_bar(r,scope=item.event.scope,symbol=item.event.symbol,
                source=item.event.source_id,generation=item.event.generation,
                local_sequence=int((at-start).total_seconds()//60),observed_at=at+timedelta(minutes=1),
                session_open=start,session_close=start+timedelta(minutes=390),verified_native_scope=True))
        return compare,item,dict(full_bars=tuple(full),session_open=start,quote=q,now=now,**kwargs)
    def test_kr_us_all_session_lengths_and_native_states(self):
        for market in ("KR","US"):
            for n in (30,120,240,365,390):
                compare,item,kwargs=self.fixture(market,n)
                for style in ("ENTRY_PULLBACK","ENTRY_MOMENTUM","ENTRY_BREAKOUT"):
                    result=compare(decode(*encode(item)),style=style,**kwargs)
                    self.assertTrue(result.identical,result.differences)
                    self.assertEqual(n,result.full_bar_count)
                    if n in (365,390):print(f"NATIVE_PAIR {market} {n} {style} {result.baseline_state} {result.baseline_ns/1e6:.3f}->{result.candidate_ns/1e6:.3f} ms",flush=True)
    def test_gap_replay_exact_not_padded(self):
        for market in ("KR","US"):
            compare,item,kwargs=self.fixture(market,120,(3,117))
            result=compare(item,style="ENTRY_PULLBACK",**kwargs)
            self.assertTrue(result.identical);self.assertEqual(118,result.full_bar_count)
    def test_missing_or_reordered_or_modified_bar_rejected(self):
        for market in ("KR","US"):
            compare,item,kwargs=self.fixture(market,120)
            original=kwargs["full_bars"]
            b=original[50]
            # Old middle bar not in retained price window; volume totals still
            # tie the queued window to the original source.
            for bad in (original[:-1],(original[1],original[0],*original[2:]),
                        (*original[:50],replace(b,volume=b.volume+1),*original[51:])):
                with self.assertRaises(ValueError):
                    compare(item,style="ENTRY_PULLBACK",**dict(kwargs,full_bars=bad))
    def test_retained_price_or_quote_context_mismatch_rejected(self):
        compare,item,kwargs=self.fixture("US",120)
        original=kwargs["full_bars"];b=original[-1]
        with self.assertRaises(ValueError):
            compare(item,style="ENTRY_PULLBACK",**dict(kwargs,full_bars=(*original[:-1],replace(b,volume=b.volume+1))))
        q=kwargs["quote"]
        with self.assertRaises(ValueError):
            compare(item,style="ENTRY_PULLBACK",**dict(kwargs,quote=replace(q,event=replace(q.event,symbol="OTHER"))))
    def test_differences_are_explicit_and_not_an_order(self):
        compare,item,kwargs=self.fixture("US",120)
        with patch("trader.compact_core_v4.entry_comparison.evaluate_us_entry_advisory",
                   return_value={"state":"UNEXPECTED"}):
            result=compare(item,style="ENTRY_PULLBACK",**kwargs)
        self.assertFalse(result.identical)
        self.assertIn("state",result.differences)
        self.assertEqual("UNEXPECTED",result.candidate_state)
