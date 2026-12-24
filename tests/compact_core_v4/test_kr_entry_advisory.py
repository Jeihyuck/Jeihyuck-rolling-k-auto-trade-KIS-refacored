import unittest
from datetime import date,datetime,timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
from trader.compact_core_v4.decision_events import Scope,DecisionEvent,DecisionWorkset,EventKind
from trader.compact_core_v4.decision_inputs import bind_completed_bar
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.completed_bars import IncrementalBarWindow
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.kr_entry_advisory import evaluate_kr_entry_advisory,native_rows
from trader.kr.opening_bar_contract import evaluate_price_aware_entry

class KRBoundedEntryParity(unittest.TestCase):
    def make(self,n,skip=(),recent=15):
        scope=Scope("KR","fake",date(2026,12,24),"epoch");kst=ZoneInfo("Asia/Seoul")
        opening=datetime(2026,12,24,9,tzinfo=kst);close=opening+timedelta(minutes=390)
        source="KIS_FHKST03010200"
        window=IncrementalBarWindow(scope,"005930",source,"g",session_open=opening,recent_limit=recent)
        rows=[]
        for i in range(n):
            if i in skip:continue
            at=opening+timedelta(minutes=i)
            # deterministic rising final three bars with an earlier dip and a
            # true opening high; native strategy, not a proposed new policy.
            px=Decimal("110") if i<30 else Decimal("100")+Decimal(i%8)/10
            row=dict(timestamp=at.isoformat(),open=str(px),high=str(px+Decimal(".04")),low=str(px-Decimal(".04")),close=str(px),volume=100 if i<30 else 180)
            bar=adapt_verified_bar(row,scope=scope,symbol="005930",source=source,generation="g",local_sequence=i,observed_at=at+timedelta(minutes=1),session_open=opening,session_close=close,verified_native_scope=True)
            self.assertIsNotNone(bar);self.assertEqual("ADDED",window.add(bar))
            rows.append(dict(row,date=at.date().isoformat(),time=at.strftime("%H%M%S")))
        now=opening+timedelta(minutes=n);mark=float(px)
        qe=DecisionEvent(scope,"005930",EventKind.QUOTE,"fake-ws","q",1,now,now)
        quote=QuoteSnapshot(qe,px,px-Decimal(".01"),px)
        work=DecisionWorkset(scope,frozenset(),frozenset(),frozenset({"005930"}),frozenset({"005930"}))
        item=bind_completed_bar(bar,window.snapshot(),work)[0]
        return item,quote,now,rows,mark
    def compare(self,n,skip=(),style="ENTRY_PULLBACK",vwap_verified=True,setup_ok=True,trigger_ok=True):
        item,q,now,rows,mark=self.make(n,skip)
        args=dict(now=now,style=style,vwap=99.0,vwap_verified=vwap_verified,pivot=110.0,trigger_ok=trigger_ok,setup_ok=setup_ok,order_price=mark)
        expected=evaluate_price_aware_entry(rows=rows,**args)
        got=evaluate_kr_entry_advisory(item,quote=q,native_price_field="ask",**args)
        self.assertEqual(expected,got)
        self.assertLessEqual(len(native_rows(item)),38)
        return got
    def test_all_session_lengths_same_native_results(self):
        for n in (30,38,120,240,365,390):
            for s in ("ENTRY_PULLBACK","ENTRY_MOMENTUM","ENTRY_BREAKOUT"):
                with self.subTest(n=n,s=s):self.compare(n,style=s)
    def test_incomplete_opening_and_recent_gap_equivalence(self):
        for skip in (tuple(range(0,10)),(117,),(*range(0,10),117)):
            for s in ("ENTRY_PULLBACK","ENTRY_MOMENTUM","ENTRY_BREAKOUT"):
                with self.subTest(skip=skip,s=s):self.compare(120,skip,style=s)
    def test_setup_and_unknown_vwap_preserved(self):
        self.compare(120,style="ENTRY_MOMENTUM",vwap_verified=False)
        self.compare(120,setup_ok=False)
        self.assertEqual("READY_SHADOW",self.compare(120)["state"])
    def test_insufficient_window_and_wrong_quote_fail(self):
        item,q,now,rows,mark=self.make(120,recent=3)
        with self.assertRaises(ValueError):native_rows(item)
        item,q,now,rows,mark=self.make(120)
        with self.assertRaises(ValueError):
            evaluate_kr_entry_advisory(item,quote=q,now=now,style="ENTRY_PULLBACK",vwap=None,vwap_verified=False,pivot=None,trigger_ok=True,setup_ok=True,order_price=mark+1,native_price_field="ask")
if __name__=="__main__":unittest.main()
