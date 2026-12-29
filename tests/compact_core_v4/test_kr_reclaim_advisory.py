import unittest
from datetime import datetime,date,timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
from trader.compact_core_v4.decision_events import Scope,DecisionEvent,DecisionWorkset,EventKind
from trader.compact_core_v4.decision_inputs import bind_completed_bar
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.completed_bars import IncrementalBarWindow
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.kr_reclaim_advisory import evaluate_kr_reclaim_advisory, native_reclaim_rows
from trader.kr.entry_opportunity_v2 import evaluate_reclaim
from trader.kr.entry_opportunity_v3 import evaluate_entry
from trader.kr.regular_opening_clock import opening_clock

KST=ZoneInfo("Asia/Seoul")
class KRReclaimParity(unittest.TestCase):
    def make(self,n,day=date(2026,12,29),skip=(),recent=30,hold=False):
        scope=Scope("KR","fake",day,"e")
        start=datetime.combine(day,opening_clock(day),KST)
        window=IncrementalBarWindow(scope,"005930","KIS_FHKST03010200","g",session_open=start,recent_limit=recent)
        rows=[]
        for i in range(n):
            if i in skip: continue
            at=start+timedelta(minutes=i)
            px=Decimal("1100") if i<30 else Decimal("1000")+Decimal(i%8)*10
            if hold and i==n-1: px=Decimal("1000")+Decimal((i-1)%8)*10
            raw=dict(timestamp=at.isoformat(),open=str(px),high=str(px+Decimal("4")),low=str(px-Decimal("4")),close=str(px),volume=100 if i<30 else 180)
            bar=adapt_verified_bar(raw,scope=scope,symbol="005930",source="KIS_FHKST03010200",generation="g",local_sequence=i,observed_at=at+timedelta(minutes=1),session_open=start,session_close=datetime.combine(day,datetime.min.time(),KST)+timedelta(hours=15,minutes=30),verified_native_scope=True)
            self.assertIsNotNone(bar);self.assertEqual("ADDED",window.add(bar))
            rows.append(dict(timestamp=at.isoformat(),**{k:float(raw[k]) for k in ("open","high","low","close","volume")}))
        now=start+timedelta(minutes=n)
        qe=DecisionEvent(scope,"005930",EventKind.QUOTE,"fake-ws","q",1,now,now)
        q=QuoteSnapshot(qe,px,px-Decimal(".01"),px)
        work=DecisionWorkset(scope,frozenset(),frozenset(),frozenset({"005930"}),frozenset({"005930"}))
        return bind_completed_bar(bar,window.snapshot(),work)[0],q,now,rows,float(px)
    def call(self,item,q,now,mark,adaptive=True,conflicts=(),family="PULLBACK",**kwargs):
        return evaluate_kr_reclaim_advisory(item,quote=q,now=now,env="practice",family=family,adaptive_v3=adaptive,source_conflicts=conflicts,vwap=990.,vwap_verified=True,setup_ok=True,trigger_ok=False,order_price=mark,native_price_field="ask",**kwargs)
    def test_full_and_bounded_exact_native_results(self):
        for day in (date(2026,12,29),date(2027,1,4)):
            for n in (34,38,120,240,300):
                for adaptive in (False,True):
                    for family in ("PULLBACK","MOMENTUM"):
                        with self.subTest(day=day,n=n,adaptive=adaptive,family=family):
                            item,q,now,rows,mark=self.make(n,day)
                            opening,post=rows[:30],rows[30:]
                            args=dict(family=family,opening=opening,post=post,now=now,order_price=mark,independent=False,trigger_ok=False)
                            expected=evaluate_entry(**args,payload={"vwap":990.,"vwap_source":"KIS_NATIVE_WEIGHTED_AVG"},conflict_keys=set(),setup_ok=True) if adaptive else evaluate_reclaim(**args,vwap=990.,vwap_verified=True)
                            self.assertEqual(expected,self.call(item,q,now,mark,adaptive=adaptive,family=family))
                            self.assertLessEqual(len(native_reclaim_rows(item,now,adaptive_v3=adaptive)),60 if adaptive else 45)
    def test_v3_requires_30_recent_and_preserves_v2_rollback(self):
        item,q,now,rows,mark=self.make(120,recent=15)
        with self.assertRaises(ValueError): self.call(item,q,now,mark)
        self.assertIn(self.call(item,q,now,mark,adaptive=False)["state"],("READY_SHADOW","WAIT"))
    def test_conflict_and_sparse_opening(self):
        item,q,now,rows,mark=self.make(120,skip=tuple(range(10)))
        expected=evaluate_entry(family="PULLBACK",opening=rows[:20],post=rows[20:],now=now,order_price=mark,independent=True,payload={"vwap":990.,"vwap_source":"KIS_NATIVE_WEIGHTED_AVG"},conflict_keys=set(),setup_ok=True,trigger_ok=False)
        self.assertEqual(expected,self.call(item,q,now,mark))
        item,q,now,rows,mark=self.make(120)
        self.assertEqual("UNKNOWN",self.call(item,q,now,mark,conflicts=(rows[-1]["timestamp"],))["state"])
        self.assertEqual("UNKNOWN",self.call(item,q,now,mark,conflicts=(rows[45]["timestamp"],))["state"])
        self.assertTrue(self.call(item,q,now,mark,conflicts=(rows[0]["timestamp"],))["not_order_authorization"])
    def test_no_early_signal_and_v3_hold_variant(self):
        item,q,now,rows,mark=self.make(20,date(2027,1,4))
        self.assertEqual("OUTSIDE_ENTRY_WINDOW",self.call(item,q,now,mark)["reason"])
        item,q,now,rows,mark=self.make(120,hold=True)
        old=self.call(item,q,now,mark,adaptive=False)
        new=self.call(item,q,now,mark)
        self.assertEqual("WAIT",old["state"])
        self.assertEqual("V3",new["entry_engine_revision"])
        self.assertEqual("READY_SHADOW",new["state"])
        self.assertEqual("ADAPTIVE_V3_RISE_AND_HOLD_CONFIRMED",new["reason"])
        self.assertTrue(new["not_order_authorization"])
    def test_bad_quote_context(self):
        item,q,now,rows,mark=self.make(120)
        with self.assertRaises(ValueError):self.call(item,q,now,mark+1)
        with self.assertRaises(ValueError):self.call(item,q,now-timedelta(seconds=1),mark)

if __name__=="__main__":unittest.main()
