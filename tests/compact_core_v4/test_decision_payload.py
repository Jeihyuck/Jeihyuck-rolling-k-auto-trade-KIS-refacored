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
    def entry_item(self,n,recent=15):
        w=IncrementalBarWindow(self.scope,"AMGN","bars","g",session_open=self.at,recent_limit=recent)
        for i in range(n):
            at=self.at+timedelta(minutes=i);end=at+timedelta(minutes=1)
            e=DecisionEvent(self.scope,"AMGN",EventKind.MINUTE_COMPLETED,"bars","g",i,end,end)
            b=CompletedBar(e,at,Decimal("100.00"),Decimal("101.0"),Decimal("99"),Decimal("100.00"),1,Decimal("1000.00"))
            self.assertEqual("ADDED",w.add(b))
        return bind_completed_bar(b,w.snapshot(),self.work)[0]

    def test_exact_overlap_serialization_and_parse_once_per_unique_bar(self):
        from unittest.mock import patch
        from trader.compact_core_v4 import decision_payload as codec
        for n,recent in ((30,15),(38,15),(120,15),(390,390)):
            with self.subTest(n=n,recent=recent):
                item=self.entry_item(n,recent);w=item.window
                old=codec._dump(dict(v=1,lane=item.lane.value,event=codec._event(item.event),quote=None,
                    bar=codec._bar(item.bar),window=[[codec._bar(b) for b in w.opening_bars],
                    [codec._bar(b) for b in w.recent_bars],w.count,w.volume,
                    codec._dec(w.turnover),w.opening_complete,w.coverage_has_gap]))
                expected=old,hashlib.sha256(old.encode()).hexdigest()
                unique=len({id(b) for b in (item.bar,*w.opening_bars,*w.recent_bars)})
                with patch.object(codec,"_bar",wraps=codec._bar) as bar:
                    got=encode(item)
                    self.assertEqual(expected,got)
                    self.assertEqual(unique,bar.call_count)
                with patch.object(codec,"_load_bar",wraps=codec._load_bar) as parse:
                    restored=decode(*got)
                    self.assertEqual(item,restored)
                    self.assertEqual(unique,parse.call_count)
                self.assertEqual(expected,encode(restored))

    def test_overlap_conflicts_and_noncanonical_boolean_not_collapsed(self):
        item=self.entry_item(30);w=item.window
        # A different value at the same timestamp remains independently
        # visible to the native evaluator. The codec must not resolve it.
        first=replace(w.recent_bars[0],volume=2)
        conflict=replace(item,window=replace(w,recent_bars=(first,*w.recent_bars[1:])))
        restored=decode(*encode(conflict))
        self.assertEqual(conflict,restored)
        self.assertEqual(1,restored.window.opening_bars[15].volume)
        self.assertEqual(2,restored.window.recent_bars[0].volume)
        # Two Decimals may compare equal but have different original text;
        # preserve both wire values and the original digest.
        scaled=replace(w.recent_bars[0],open=Decimal("100.000"))
        distinct=replace(item,window=replace(w,recent_bars=(scaled,*w.recent_bars[1:])))
        payload=encode(distinct)
        decoded=decode(*payload)
        self.assertEqual("100.00",str(decoded.window.opening_bars[15].open))
        self.assertEqual("100.000",str(decoded.window.recent_bars[0].open))
        self.assertEqual(payload,encode(decoded))
        # JSON booleans compare equal to integers in Python but are not
        # valid original native quantity/sequence or canonical journal data.
        p,d=encode(self.entry_item(16))
        for target in ("volume","sequence"):
            raw=json.loads(p)
            if target=="volume":raw["window"][1][0][6]=True
            else:
                raw["window"][1][0][0][5]=True
            bad=json.dumps(raw,sort_keys=True,separators=(",",":"),ensure_ascii=True)
            with self.assertRaises(ValueError):decode(bad,hashlib.sha256(bad.encode()).hexdigest())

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
