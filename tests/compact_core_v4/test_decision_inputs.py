from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import unittest

from trader.compact_core_v4.completed_bars import CompletedBar, IncrementalBarWindow
from trader.compact_core_v4.decision_events import DecisionEvent, DecisionWorkset, EventKind, Lane, Scope
from trader.compact_core_v4.decision_inbox import DecisionInboxes
from trader.compact_core_v4.decision_inputs import bind_quote, bind_completed_bar
from trader.compact_core_v4.shared_quotes import QuoteSnapshot, SharedQuoteStore


class BoundInputContract(unittest.TestCase):
    def setUp(self):
        self.scope = Scope("US", "fake", date(2026, 12, 23), "epoch")
        self.at = datetime(2026, 12, 23, 14, 30, tzinfo=timezone.utc)
        self.work = DecisionWorkset(self.scope, frozenset({"TMO"}), frozenset({"TQQQ"}), frozenset({"AMGN"}), frozenset({"AMGN"}))
        self.boxes = DecisionInboxes(self.scope, protection_capacity=4, entry_capacity=1, replay_history=20)

    def quote(self, symbol, seq, price):
        at = self.at + timedelta(seconds=seq)
        e = DecisionEvent(self.scope,symbol,EventKind.QUOTE,"ws","g1",seq,at,at)
        return QuoteSnapshot(e,Decimal(price),Decimal(price)-Decimal("0.01"),Decimal(price)+Decimal("0.01"))

    def bar(self, n):
        start = self.at + timedelta(minutes=n)
        end = start + timedelta(minutes=1)
        e = DecisionEvent(self.scope,"AMGN",EventKind.MINUTE_COMPLETED,"bars","g1",n,end,end)
        return CompletedBar(e,start,Decimal(100),Decimal(101),Decimal(99),Decimal(100),10,Decimal(1000))

    def test_queued_protection_reads_original_event_even_when_cache_advances(self):
        store = SharedQuoteStore()
        store.activate(self.scope,"ws","g1",1)
        a,b = self.quote("TQQQ",1,"53.24"),self.quote("TQQQ",2,"48.00")
        store.publish(a)
        self.assertEqual("QUEUED",self.boxes.offer(bind_quote(a,self.work)[0]))
        store.publish(b)
        self.assertEqual("QUEUED", self.boxes.offer(bind_quote(b,self.work)[0]))
        self.assertEqual(Decimal("48.00"), store.read(self.scope,"ws","TQQQ",now=b.event.observed_at,max_source_age=timedelta(seconds=1),max_observed_age=timedelta(seconds=1),require_two_sided=True).last)
        lane=self.boxes.infinite_protection
        first=lane.claim_next()
        self.assertIs(a,first.wakeup.quote)
        self.assertTrue(lane.complete(first))
        self.assertIs(b,lane.claim_next().wakeup.quote)

    def test_entry_window_is_exact_immutable_reference(self):
        w=IncrementalBarWindow(self.scope,"AMGN","bars","g1",session_open=self.at)
        a,b=self.bar(0),self.bar(1)
        w.add(a); snap=w.snapshot()
        entry=bind_completed_bar(a,snap,self.work)[0]
        self.boxes.offer(entry)
        w.add(b)
        claim=self.boxes.entry_evaluation.claim_next()
        self.assertEqual(1,claim.wakeup.window.count)
        self.assertFalse(claim.wakeup.window.opening_complete)
        self.assertEqual(2,w.snapshot().count)
        self.assertEqual(a,claim.wakeup.bar)

    def test_quote_conflict_not_collapsed_into_same_event(self):
        q=self.quote("TMO",1,"100")
        self.assertEqual("QUEUED",self.boxes.offer(bind_quote(q,self.work)[0]))
        other=replace(q,last=Decimal(101))
        self.assertEqual("IDENTITY_CONFLICT",self.boxes.offer(bind_quote(other,self.work)[0]))

    def test_binding_mismatch_and_mixed_window_rejected(self):
        a,b=self.bar(0),self.bar(1)
        w=IncrementalBarWindow(self.scope,"AMGN","bars","g1",session_open=self.at)
        w.add(a);w.add(b)
        with self.assertRaises(ValueError):
            bind_completed_bar(a,w.snapshot(),self.work)
        other=replace(a,event=replace(a.event,scope=replace(self.scope,account="other")))
        mixed=replace(w.snapshot(),opening_bars=(other,b))
        with self.assertRaises(ValueError):
            bind_completed_bar(b,mixed,self.work)
        with self.assertRaises(ValueError):
            bind_completed_bar(b,replace(w.snapshot(),recent_bars=[a,b]),self.work)
        q=self.quote("TMO",1,"100")
        item=bind_quote(q,self.work)[0]
        with self.assertRaises(ValueError):
            replace(item,quote=self.quote("TMO",2,"102"))

    def test_unowned_data_no_wakeup_and_last_only_not_upgraded(self):
        self.assertEqual((),bind_quote(self.quote("QQQ",1,"100"),self.work))
        q=replace(self.quote("TQQQ",1,"53.24"),bid=None,ask=None)
        item=bind_quote(q,self.work)[0]
        self.assertEqual(Lane.INFINITE_PROTECTION,item.lane)
        self.assertFalse(item.quote.has_two_sided_quote)

if __name__ == "__main__":
    unittest.main()
