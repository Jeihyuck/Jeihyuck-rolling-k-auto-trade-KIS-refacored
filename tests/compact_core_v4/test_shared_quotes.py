from dataclasses import FrozenInstanceError, replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import unittest

from trader.compact_core_v4.decision_events import DecisionEvent, EventKind, Scope
from trader.compact_core_v4.shared_quotes import QuoteSnapshot, SharedQuoteStore


class SharedQuoteContract(unittest.TestCase):
    def setUp(self):
        self.scope = Scope("US", "fake", date(2026, 12, 23), "epoch")
        self.at = datetime(2026, 12, 23, 14, tzinfo=timezone.utc)
        self.store = SharedQuoteStore()
        self.assertTrue(self.store.activate(self.scope, "ws", "g1", 1))

    def snapshot(self, **changes):
        event = DecisionEvent(self.scope, "TQQQ", EventKind.QUOTE, "ws", "g1", 1, self.at, self.at)
        return QuoteSnapshot(replace(event, **changes), Decimal("53.24"), Decimal("53.23"), Decimal("53.25"))

    def read(self, **changes):
        args = dict(scope=self.scope, source_id="ws", symbol="TQQQ", now=self.at, max_source_age=timedelta(seconds=2), max_observed_age=timedelta(seconds=2), require_two_sided=True)
        return self.store.read(**(args | changes))

    def test_same_snapshot_shared_between_consumers(self):
        quote = self.snapshot()
        self.assertTrue(self.store.publish(quote))
        self.assertIs(quote, self.read())
        self.assertIs(self.read(), self.read())
        with self.assertRaises(FrozenInstanceError):
            quote.bid = Decimal("0")

    def test_last_price_not_executable_bid_ask(self):
        quote = replace(self.snapshot(), bid=None, ask=None)
        self.assertTrue(self.store.publish(quote))
        self.assertIsNone(self.read())
        self.assertIs(quote, self.read(require_two_sided=False))

    def test_old_generation_cannot_publish_after_rotation(self):
        quote = self.snapshot()
        self.assertTrue(self.store.publish(quote))
        self.assertTrue(self.store.activate(self.scope, "ws", "g2", 2))
        self.assertIsNone(self.read())
        self.assertFalse(self.store.publish(quote))
        self.assertFalse(self.store.activate(self.scope, "ws", "g1", 3))
        self.assertFalse(self.store.activate(self.scope, "ws", "g3", 1))
        self.assertTrue(self.store.publish(self.snapshot(generation="g2")))
        self.assertEqual("g2", self.read().event.generation)

    def test_exact_duplicates_and_conflict(self):
        q = self.snapshot()
        self.assertTrue(self.store.publish(q))
        self.assertTrue(self.store.publish(q))
        self.assertFalse(self.store.publish(replace(q, last=Decimal("99"))))
        self.assertFalse(self.store.publish(self.snapshot(sequence=0)))
        self.assertTrue(self.store.publish(self.snapshot(sequence=2)))
        self.assertEqual(2, self.read().event.sequence)

    def test_stale_future_and_independent_age_guards(self):
        q = self.snapshot()
        self.assertTrue(self.store.publish(q))
        self.assertIsNone(self.read(now=self.at + timedelta(seconds=3)))
        self.assertIsNone(self.read(now=self.at - timedelta(seconds=1)))
        self.assertIsNone(self.read(now=self.at + timedelta(seconds=1), max_source_age=timedelta(0)))
        self.assertIsNone(self.read(now=self.at + timedelta(seconds=1), max_observed_age=timedelta(0)))

    def test_next_session_cannot_reuse_old_quote_even_with_long_budget(self):
        self.assertTrue(self.store.publish(self.snapshot()))
        self.assertIsNone(self.read(now=self.at + timedelta(days=1), max_source_age=timedelta(days=2), max_observed_age=timedelta(days=2)))

    def test_cross_scope_feed_and_symbol_isolation(self):
        quote = self.snapshot()
        self.assertTrue(self.store.publish(quote))
        other = replace(self.scope, account="other")
        self.assertIsNone(self.read(scope=other))
        self.assertIsNone(self.read(source_id="rest"))
        self.assertIsNone(self.read(symbol="TMO"))
        self.assertFalse(self.store.publish(self.snapshot(scope=other)))
        self.assertTrue(self.store.activate(other, "ws", "g1", 1))
        self.assertTrue(self.store.publish(self.snapshot(scope=other)))
        self.assertTrue(self.store.activate(self.scope, "ws", "g2", 2))
        self.assertIsNotNone(self.read(scope=other))

    def test_invalid_quotes_rejected(self):
        for changes in ({"bid":Decimal("54")}, {"last":Decimal("NaN")}, {"ask":Decimal("0")}, {"bid":1.0}, {"last":None,"bid":None,"ask":None}):
            with self.subTest(changes=changes),self.assertRaises(ValueError):
                replace(self.snapshot(), **changes)

    def test_newer_sequence_older_clock_rejected(self):
        self.assertTrue(self.store.publish(self.snapshot()))
        old = self.at - timedelta(seconds=1)
        self.assertFalse(self.store.publish(self.snapshot(sequence=2,source_at=old,observed_at=old)))


if __name__ == "__main__":
    unittest.main()
