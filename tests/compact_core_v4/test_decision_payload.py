import unittest, hashlib,json
from dataclasses import replace
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
from trader.compact_core_v4.decision_events import Scope,DecisionEvent,DecisionWorkset,EventKind,ClockSource
from trader.compact_core_v4.decision_inputs import bind_quote,bind_completed_bar
from trader.compact_core_v4.completed_bars import IncrementalBarWindow,CompletedBar
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.decision_payload import encode,decode,event_identity

class DecisionJournalEncoding(unittest.TestCase):
    def setUp(self):
        self.scope=Scope("US","fake",date(2026,12,23),"epoch")
        self.at=datetime(2026,12,23,14,30,tzinfo=timezone.utc)
        self.work=DecisionWorkset(self.scope,frozenset({"TMO"}),frozenset(),frozenset({"AMGN"}),frozenset({"AMGN"}))
    def quote(self):
        e=DecisionEvent(self.scope,"TMO",EventKind.QUOTE,"feed","generation",1,self.at,self.at,ClockSource.LOCAL_RECEIPT_PROXY)
        return bind_quote(QuoteSnapshot(e,Decimal("100.001"),None,None),self.work)[0]
    def test_original_clock_price_and_missing_book_roundtrip(self):
        item=self.quote();payload,digest=encode(item)
        restored=decode(payload,digest)
        self.assertEqual(item,restored);self.assertEqual(encode(restored),(payload,digest))
        self.assertIsNone(restored.quote.ask);self.assertEqual(ClockSource.LOCAL_RECEIPT_PROXY,restored.event.clock_source)
    def test_exact_entry_window_roundtrip(self):
        w=IncrementalBarWindow(self.scope,"AMGN","bars","g",session_open=self.at,recent_limit=15)
        for n in range(60):
            at=self.at+timedelta(minutes=n);end=at+timedelta(minutes=1)
            e=DecisionEvent(self.scope,"AMGN",EventKind.MINUTE_COMPLETED,"bars","g",n,end,end)
            b=CompletedBar(e,at,Decimal(100),Decimal(101),Decimal(99),Decimal(100),10,Decimal(1000))
            self.assertEqual("ADDED",w.add(b))
        item=bind_completed_bar(b,w.snapshot(),self.work)[0]
        self.assertEqual(item,decode(*encode(item)))
    def test_identity_conflicting_payload_and_scope(self):
        old=self.quote();new=replace(old,quote=replace(old.quote,last=Decimal("101")))
        self.assertEqual(event_identity(old),event_identity(new))
        self.assertNotEqual(encode(old)[1],encode(new)[1])
        e=replace(old.event,generation="other")
        other=replace(old,event=e,quote=replace(old.quote,event=e))
        self.assertNotEqual(event_identity(old),event_identity(other))
    def test_digest_and_noncanonical_payload_rejected(self):
        p,d=encode(self.quote())
        with self.assertRaises(ValueError):decode(p+" ",d)
        bad=json.loads(p);bad["invented"]=True
        s=json.dumps(bad,sort_keys=True,separators=(",",":"))
        with self.assertRaises(ValueError):decode(s,hashlib.sha256(s.encode()).hexdigest())
if __name__=="__main__":unittest.main()
