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
    def make(self,n,skip=(),recent=15,*,late=False):
        day=date(2027,1,4) if late else date(2026,12,24)
        scope=Scope("KR","fake",day,"epoch");kst=ZoneInfo("Asia/Seoul")
        opening=datetime(day.year,day.month,day.day,10 if late else 9,tzinfo=kst)
        close=opening.replace(hour=15,minute=30)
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
    def test_late_open_wait_and_complete_range_preserve_normal_native_geometry(self):
        def advisory(n,style,late):
            item,q,now,rows,mark=self.make(n,late=late)
            args=dict(now=now,style=style,vwap=99.,vwap_verified=True,pivot=110.,
                      trigger_ok=True,setup_ok=True,order_price=mark)
            result=evaluate_kr_entry_advisory(item,quote=q,native_price_field="ask",**args)
            self.assertEqual(evaluate_price_aware_entry(rows=rows,**args),result)
            self.assertLessEqual(len(native_rows(item)),38)
            return result
        for style in ("ENTRY_PULLBACK","ENTRY_MOMENTUM","ENTRY_BREAKOUT"):
            with self.subTest(style=style):
                delay=advisory(20,style,True)
                self.assertEqual(("WAIT","OPENING_OBSERVATION"),(delay["state"],delay["reason"]))
                early=advisory(30,style,True)
                self.assertEqual(("WAIT","POST_OPENING_CONFIRMATION_PENDING"),(early["state"],early["reason"]))
            for n in (38,120,300):
                with self.subTest(n=n,style=style):
                    normal=advisory(n,style,False);late=advisory(n,style,True)
                    # Clock fields preserve their genuine native timestamps.
                    # All decisions and numeric features are unchanged.
                    for field in ("latest_bar_ts",):
                        if field in normal:
                            self.assertEqual(timedelta(hours=1),
                                datetime.fromisoformat(late[field]).replace(year=2026,month=12,day=24)
                                -datetime.fromisoformat(normal[field]))
                            normal.pop(field);late.pop(field)
                    self.assertEqual(normal,late)
        self.assertEqual("READY_SHADOW",advisory(38,"ENTRY_PULLBACK",True)["state"])

    def test_late_open_missing_minutes_and_preopen_do_not_contaminate_proof(self):
        from trader.kr.opening_bar_contract import inspect_completed_bar_coverage,diagnose_native_bar_rows,clean_completed_bars
        item,q,now,rows,mark=self.make(38,skip=(5,),late=True)
        preopen=dict(rows[0],time="095900",open="900",high="901",low="899",close="900")
        mixed=[preopen,*rows]
        clean=clean_completed_bars(mixed,now)
        self.assertEqual(37,len(clean))
        self.assertEqual("10:00",datetime.fromisoformat(clean[0]["timestamp"]).strftime("%H:%M"))
        info=inspect_completed_bar_coverage(rows=mixed,now=now)
        self.assertEqual(29,info["opening_count"])
        self.assertEqual(["10:05"],info["opening_unobserved_minutes"])
        self.assertEqual(1,diagnose_native_bar_rows(mixed,now)["excluded_by_reason"]["OUTSIDE_KRX_SESSION"])
        self.assertEqual("COVERED",info["state"])

    def test_insufficient_window_and_wrong_quote_fail(self):
        item,q,now,rows,mark=self.make(120,recent=3)
        with self.assertRaises(ValueError):native_rows(item)
        item,q,now,rows,mark=self.make(120)
        with self.assertRaises(ValueError):
            evaluate_kr_entry_advisory(item,quote=q,now=now,style="ENTRY_PULLBACK",vwap=None,vwap_verified=False,pivot=None,trigger_ok=True,setup_ok=True,order_price=mark+1,native_price_field="ask")
if __name__=="__main__":unittest.main()
