from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from concurrent.futures import ThreadPoolExecutor
import unittest

from trader.compact_core_v4.decision_events import DecisionEvent, DecisionWorkset, EventKind, Lane, Scope, route_event
from trader.compact_core_v4.decision_inbox import DecisionInboxes


class IndependentInboxContract(unittest.TestCase):
    def setUp(self):
        self.scope = Scope("US", "fake", date(2026, 12, 23), "epoch")
        self.at = datetime(2026, 12, 23, 14, tzinfo=timezone.utc)
        self.work = DecisionWorkset(self.scope, frozenset({"TMO", "ABC", "DEF", "GHI", "JKL"}), frozenset({"TQQQ"}), frozenset({"AMGN"}), frozenset({"AMGN"}))
        self.boxes = DecisionInboxes(self.scope, protection_capacity=6, entry_capacity=1, replay_history=20)

    def wake(self, symbol, sequence=1, kind=EventKind.QUOTE):
        e = DecisionEvent(self.scope, symbol, kind, "feed", "g1", sequence, self.at, self.at)
        return route_event(e, self.work)[0]

    def test_full_entry_and_inflight_entry_do_not_block_protection(self):
        first = self.wake("AMGN", kind=EventKind.MINUTE_COMPLETED)
        self.assertEqual("QUEUED", self.boxes.offer(first))
        stalled = self.boxes.entry_evaluation.claim_next()
        self.assertEqual("BACKPRESSURE", self.boxes.offer(self.wake("AMGN", 2, EventKind.MINUTE_COMPLETED)))
        self.assertEqual("QUEUED", self.boxes.offer(self.wake("TMO")))
        self.assertEqual("QUEUED", self.boxes.offer(self.wake("TQQQ")))
        for lane in (self.boxes.pb1_protection, self.boxes.infinite_protection):
            self.assertTrue(lane.complete(lane.claim_next()))
        self.assertEqual(1, self.boxes.entry_evaluation.pending_count())
        self.assertTrue(self.boxes.entry_evaluation.retry(stalled))

    def test_five_protective_symbols_and_infinite_do_not_wait_on_entry(self):
        events = [self.wake(s, i) for i,s in enumerate(("TMO", "ABC", "DEF", "GHI", "JKL", "TQQQ"))]
        with ThreadPoolExecutor(max_workers=6) as pool:
            self.assertEqual(["QUEUED"]*6, list(pool.map(self.boxes.offer, events)))
        self.assertEqual(5, self.boxes.pb1_protection.pending_count())
        self.assertEqual(1, self.boxes.infinite_protection.pending_count())
        seen = set()
        for _ in range(5):
            c = self.boxes.pb1_protection.claim_next()
            seen.add(c.wakeup.event.symbol)
            self.assertTrue(self.boxes.pb1_protection.complete(c))
        self.assertEqual({"TMO", "ABC", "DEF", "GHI", "JKL"}, seen)

    def test_retry_retains_event_and_invalidates_stale_claim(self):
        q = self.wake("TMO")
        self.boxes.offer(q)
        lane = self.boxes.pb1_protection
        first = lane.claim_next()
        self.assertIsNone(lane.claim_next())
        self.assertTrue(lane.retry(first))
        second = lane.claim_next()
        self.assertEqual(first.wakeup, second.wakeup)
        self.assertNotEqual(first.token, second.token)
        self.assertFalse(lane.complete(first))
        self.assertTrue(lane.complete(second))
        self.assertEqual("DUPLICATE", lane.offer(q))

    def test_same_identity_conflicting_evidence_rejected(self):
        q = self.wake("TMO")
        lane = self.boxes.pb1_protection
        self.assertEqual("QUEUED", lane.offer(q))
        self.assertEqual("DUPLICATE", lane.offer(q))
        changed = replace(q, event=replace(q.event, observed_at=self.at + timedelta(seconds=1)))
        self.assertEqual("IDENTITY_CONFLICT", lane.offer(changed))
        self.assertEqual(1, lane.pending_count())

    def test_wrong_lane_or_scope_and_stale_claim_rejected(self):
        q = self.wake("TMO")
        self.assertEqual("SCOPE_REJECTED", self.boxes.entry_evaluation.offer(q))
        foreign = replace(q, event=replace(q.event, scope=replace(self.scope, account="else")))
        self.assertEqual("SCOPE_REJECTED", self.boxes.offer(foreign))
        self.boxes.offer(q)
        claim = self.boxes.pb1_protection.claim_next()
        self.assertFalse(self.boxes.infinite_protection.complete(claim))
        self.assertTrue(self.boxes.pb1_protection.complete(claim))
        self.assertFalse(self.boxes.pb1_protection.complete(claim))

    def test_same_lane_order_preserved(self):
        a,b = self.wake("TMO", 1),self.wake("TMO", 2)
        self.boxes.offer(a);self.boxes.offer(b)
        lane = self.boxes.pb1_protection
        for q in (a,b):
            c = lane.claim_next()
            self.assertEqual(q,c.wakeup)
            self.assertTrue(lane.complete(c))


if __name__ == "__main__":
    unittest.main()
