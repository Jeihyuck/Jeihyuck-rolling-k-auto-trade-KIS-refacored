from dataclasses import FrozenInstanceError, replace
from datetime import date, datetime, timedelta, timezone
import unittest

from trader.compact_core_v4.decision_events import (
    DecisionEvent, DecisionWorkset, EventKind, Lane, Scope, route_event, plan_replay,
)


class RoutingContract(unittest.TestCase):
    def setUp(self):
        self.scope = Scope("US", "fake-account", date(2026, 12, 23), "epoch")
        self.at = datetime(2026, 12, 23, 14, tzinfo=timezone.utc)
        self.work = DecisionWorkset(self.scope, frozenset({"TMO"}), frozenset({"TQQQ"}), frozenset({"AMGN", "TMO"}), frozenset({"AMGN", "TMO"}))

    def event(self, symbol, kind=EventKind.QUOTE, **kw):
        params = dict(scope=self.scope, symbol=symbol, kind=kind, source_id="fake", generation="g1", sequence=1, source_at=self.at, observed_at=self.at)
        return DecisionEvent(**(params | kw))

    def test_protection_lanes_independent(self):
        self.assertEqual(Lane.PB1_PROTECTION, route_event(self.event("TMO"), self.work)[0].lane)
        self.assertEqual(Lane.INFINITE_PROTECTION, route_event(self.event("TQQQ"), self.work)[0].lane)
        self.assertEqual((), route_event(self.event("AMGN"), self.work))

    def test_entry_only_completed_minute_and_locked_observation(self):
        for s in ("AMGN", "TMO"):
            self.assertEqual(Lane.ENTRY, route_event(self.event(s, EventKind.MINUTE_COMPLETED), self.work)[0].lane)
        for s in ("QQQ", "TQQQ"):
            self.assertEqual((), route_event(self.event(s, EventKind.MINUTE_COMPLETED), self.work))

    def test_empty_entry_set_does_not_block_protection(self):
        work = replace(self.work, observation_candidates=frozenset(), entry_candidates=frozenset())
        self.assertEqual(Lane.PB1_PROTECTION, route_event(self.event("TMO"), work)[0].lane)
        self.assertEqual(Lane.INFINITE_PROTECTION, route_event(self.event("TQQQ"), work)[0].lane)

    def test_kr_same_contract(self):
        scope = replace(self.scope, market="KR")
        work = DecisionWorkset(scope, frozenset({"121600"}), frozenset({"122630"}), frozenset({"086280"}), frozenset({"086280"}))
        for symbol, lane in (("121600", Lane.PB1_PROTECTION), ("122630", Lane.INFINITE_PROTECTION)):
            self.assertEqual(lane, route_event(self.event(symbol, scope=scope), work)[0].lane)
        self.assertEqual(Lane.ENTRY, route_event(self.event("086280", EventKind.MINUTE_COMPLETED, scope=scope), work)[0].lane)

    def test_wrong_market_account_date_epoch_rejected(self):
        for scope in (replace(self.scope, market="KR"), replace(self.scope, account="foreign"), replace(self.scope, epoch="other")):
            with self.subTest(scope=scope):
                self.assertEqual((), route_event(self.event("TMO", scope=scope), self.work))

    def test_wrong_source_trading_day_fails(self):
        with self.assertRaises(ValueError):
            self.event("TMO", scope=replace(self.scope, trading_date=date(2026, 12, 24)))

    def test_ambiguous_owner_fails(self):
        with self.assertRaises(ValueError):
            replace(self.work, infinite_holdings=frozenset({"TMO"}))

    def test_bad_clock_or_identity_fails(self):
        for patch in ({"source_at": self.at.replace(tzinfo=None)}, {"source_at": self.at + timedelta(seconds=1)}, {"generation": ""}, {"sequence": -1}, {"sequence": True}, {"source_id": ""}, {"kind": "QUOTE"}):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                self.event("TMO", **patch)

    def test_immutable_workset_and_event(self):
        event = self.event("TMO")
        wake = route_event(event, self.work)[0]
        self.assertIs(event, wake.event)
        with self.assertRaises(FrozenInstanceError):
            event.symbol = "other"
        with self.assertRaises(ValueError):
            replace(self.work, pb1_holdings={"TMO"})
        with self.assertRaises(FrozenInstanceError):
            wake.lane = Lane.ENTRY

    def test_replay_entrypoint_preserves_independent_lanes(self):
        events = [self.event("AMGN", EventKind.MINUTE_COMPLETED), self.event("TMO", sequence=2), self.event("TQQQ", sequence=3), self.event("AMGN", EventKind.MINUTE_COMPLETED, sequence=4), self.event("TMO", sequence=5)]
        plan = plan_replay(events, self.work)
        self.assertEqual([2, 5], [w.event.sequence for w in plan.pb1_protection])
        self.assertEqual([3], [w.event.sequence for w in plan.infinite_protection])
        self.assertEqual([1, 4], [w.event.sequence for w in plan.entry_evaluation])
        self.assertEqual((), plan_replay(events, replace(self.work, observation_candidates=frozenset(), entry_candidates=frozenset())).entry_evaluation)

    def test_sequence_provenance_preserved_not_coalesced(self):
        a, b = self.event("TMO"), self.event("TMO", sequence=2)
        self.assertEqual([1, 2], [route_event(e, self.work)[0].event.sequence for e in (a, b)])


if __name__ == "__main__":
    unittest.main()
