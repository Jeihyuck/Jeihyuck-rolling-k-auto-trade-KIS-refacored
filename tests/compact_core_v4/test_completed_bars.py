from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import unittest

from trader.compact_core_v4.completed_bars import CompletedBar, IncrementalBarWindow, MINUTE
from trader.compact_core_v4.decision_events import DecisionEvent, EventKind, Scope


class CompletedBarContract(unittest.TestCase):
    def setUp(self):
        self.scope = Scope("US", "fake", date(2026, 12, 23), "epoch")
        self.open = datetime(2026, 12, 23, 14, 30, tzinfo=timezone.utc)
        self.window = IncrementalBarWindow(self.scope, "TMO", "bars", "g1", session_open=self.open, recent_limit=15)

    def bar(self, n, *, scope=None, start=None, **kw):
        start = self.open + n * MINUTE if start is None else start
        end = start + MINUTE
        e = DecisionEvent(scope or self.scope, "TMO", EventKind.MINUTE_COMPLETED, "bars", "g1", n, end, end)
        base = dict(event=e, start=start, open=Decimal(100), high=Decimal(101), low=Decimal(99), close=Decimal(100), volume=10, turnover=Decimal(1000))
        return CompletedBar(**(base | kw))

    def test_bounded_decision_memory_full_session_exact_totals(self):
        for n in range(390):
            self.assertEqual("ADDED", self.window.add(self.bar(n)))
            if n in (29, 119, 239, 389):
                view = self.window.snapshot()
                self.assertEqual(30, len(view.opening_bars))
                self.assertEqual(15, len(view.recent_bars))
                self.assertEqual(n+1, view.count)
                self.assertEqual((n+1)*10, view.volume)
                self.assertEqual(Decimal((n+1)*1000), view.turnover)
                self.assertTrue(view.opening_complete)
                self.assertFalse(view.coverage_has_gap)

    def test_duplicate_no_double_count_and_correction_requires_rebuild(self):
        q = self.bar(0)
        self.assertEqual("ADDED", self.window.add(q))
        self.assertEqual("DUPLICATE", self.window.add(q))
        prior = self.window.snapshot()
        self.assertEqual("REBUILD_REQUIRED", self.window.add(replace(q, volume=11)))
        self.assertEqual(prior, self.window.snapshot())

    def test_missing_interval_not_synthesized(self):
        for n in range(30):
            if n != 7:
                self.assertEqual("ADDED", self.window.add(self.bar(n)))
        view = self.window.snapshot()
        self.assertFalse(view.opening_complete)
        self.assertTrue(view.coverage_has_gap)
        self.assertEqual(29, len(view.opening_bars))
        self.assertEqual("REBUILD_REQUIRED", self.window.add(self.bar(7)))
        self.assertEqual(view, self.window.snapshot())

    def test_missing_turnover_remains_unknown(self):
        self.window.add(self.bar(0, turnover=None))
        self.window.add(self.bar(1))
        self.assertIsNone(self.window.snapshot().turnover)
        self.assertEqual(20, self.window.snapshot().volume)

    def test_wrong_scope_generation_and_early_bar_rejected(self):
        self.assertEqual("SCOPE_REJECTED", self.window.add(self.bar(0, scope=replace(self.scope, account="other"))))
        b = self.bar(0)
        self.assertEqual("SCOPE_REJECTED", self.window.add(replace(b, event=replace(b.event, generation="old"))))
        earlier = self.open - MINUTE
        self.assertEqual("SCOPE_REJECTED", self.window.add(self.bar(0, start=earlier)))
        self.assertEqual(0, self.window.snapshot().count)

    def test_uncompleted_or_bad_ohlc_rejected(self):
        q = self.bar(0)
        for kw in ({"event":replace(q.event, source_at=q.start)}, {"high":Decimal(98)}, {"volume":-1}, {"turnover":Decimal("NaN")}):
            with self.subTest(kw=kw), self.assertRaises(ValueError):
                replace(q, **kw)

    def test_opening_still_complete_if_later_gap(self):
        for n in range(30):
            self.window.add(self.bar(n))
        self.window.add(self.bar(40))
        self.assertTrue(self.window.snapshot().opening_complete)
        self.assertTrue(self.window.snapshot().coverage_has_gap)

    def test_kr_session_same_contract(self):
        scope = replace(self.scope, market="KR")
        opening = datetime(2026, 12, 23, 0, tzinfo=timezone.utc)
        w = IncrementalBarWindow(scope, "TMO", "bars", "g1", session_open=opening)
        self.assertEqual("ADDED", w.add(self.bar(0, scope=scope, start=opening)))
        self.assertEqual(1, w.snapshot().count)

if __name__ == "__main__":
    unittest.main()
