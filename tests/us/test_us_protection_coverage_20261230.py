"""Broker-free virtual-clock replay of real 7390.931s liveness gap."""
import importlib.util
import unittest
from pathlib import Path

from trader.us.runner.protection_coverage import ProtectionCoverageEvidence, ProtectionCoverageTracker


def pos(**overrides):
    return dict({"env":"practice", "account_id":"fixture-account", "trading_epoch_id":"epoch",
        "portfolio_epoch_id":"portfolio","strategy_owner":"US_STANDARD","symbol":"ABC",
        "position_lifecycle_id":"life", "qty":10, "resolved_entry_price":100,
        "resolved_current_price":101,
        "exit_quote_evidence":{"price":101,"source":"KIS_WEBSOCKET_COLLECTOR",
            "quality":"fresh","asof_epoch":1000}}, **overrides)


def tick(at, rows=None, *, outcome="HOLD", authority=True, valid=True, order_state="PRECHECK_UNAVAILABLE", full_roster=True):
    rows=[pos()] if rows is None else rows
    proof=ProtectionCoverageEvidence(rows, authoritative=authority, observed_mono=at,
        env="practice", order_state=order_state, full_roster=full_roster)
    for row in rows:
        proof.evaluated(row, outcome=outcome, completed_mono=at+1,
            now_epoch=1001 if valid else 1020)
    return {"protection_coverage":proof.result()}


class Coverage(unittest.TestCase):
    def test_exact_gap_even_if_tick_count_passes(self):
        tracker=ProtectionCoverageTracker(0)
        start=tick(10)
        start["normal_count"]=44
        start["min_count"]=39
        self.assertEqual(tracker.observe_tick(start,11)["status"],"OK")
        self.assertTrue(tracker.snapshot(72)["entry_blocked"])
        self.assertEqual(tracker.snapshot(7391+11-.069)["status"],"VIOLATION")
        second=tick(11+7390.931-1)
        recovered=tracker.observe_tick(second,11+7390.931)
        self.assertAlmostEqual(recovered["max_gap_sec"],7390.931,places=6)
        self.assertEqual(recovered["status"],"OK")
        self.assertEqual(len(recovered["history"]),1)
        self.assertAlmostEqual(recovered["max_confirmed_gap_sec"],7390.931,places=6)
        self.assertEqual(recovered["history"][0]["gap_classification"],"EVALUATION_GAP_CONFIRMED")
        self.assertFalse(recovered["entry_blocked"])

    def test_hold_valid_order_right_unverified_and_no_quote_success(self):
        tracker=ProtectionCoverageTracker(0)
        r=tracker.observe_tick(tick(10),11)
        self.assertEqual(r["status"],"OK")
        self.assertEqual(r["order_state"],"PRECHECK_UNAVAILABLE")
        r=tracker.observe_tick(tick(20,valid=False),21)
        self.assertEqual(r["status"],"UNKNOWN_INPUT")
        self.assertTrue(r["entry_blocked"])
        # Unknown quote, heartbeat, or missing payload cannot reset the clock.
        tracker.observe_tick({"heartbeat":1},30)
        self.assertEqual(tracker.snapshot(72)["status"],"VIOLATION")

    def test_empty_and_unverified_rosters_preserve_prior_obligation(self):
        tracker=ProtectionCoverageTracker(0)
        self.assertEqual(tracker.observe_tick(tick(1,rows=[]),2)["status"],"NO_STANDARD_HOLDINGS")
        tracker.observe_tick(tick(10),11)
        self.assertEqual(tracker.observe_tick(tick(30,rows=[],authority=False),31)["active_count"],1)
        self.assertEqual(tracker.observe_tick(tick(40,rows=[],authority=True),41)["status"],"UNKNOWN_INPUT")
        self.assertTrue(tracker.snapshot(72)["entry_blocked"])

    def test_duplicate_and_missing_lifecycle_are_not_success(self):
        tracker=ProtectionCoverageTracker(0)
        for rows in ([pos(),pos()],[pos(position_lifecycle_id="")],[pos(account_id="")]):
            self.assertTrue(tracker.observe_tick(tick(1,rows=rows),2)["entry_blocked"])

    def test_handoff_same_monotonic_preserves_history_and_end_gap(self):
        tracker=ProtectionCoverageTracker(0)
        tracker.observe_tick(tick(10),11)
        tracker.snapshot(90)
        prior=tracker.export_state()
        receiver=ProtectionCoverageTracker.restore(prior,120)
        self.assertTrue(receiver.snapshot(120)["entry_blocked"])
        res=receiver.observe_tick(tick(130),131)
        self.assertAlmostEqual(res["max_gap_sec"],120)
        self.assertEqual(len(res["history"]),1)  # handoff unknown interval stayed below SLA
        receiver.snapshot(200)
        final=receiver.close(210)
        self.assertGreaterEqual(final["historical_violation_count"],2)

    def test_late_result_does_not_fabricate_actual_evaluation_gap(self):
        tracker=ProtectionCoverageTracker(0)
        tracker.observe_tick(tick(10),11)
        self.assertTrue(tracker.snapshot(80)["entry_blocked"])
        # Parent only receives this proof after a 95-second child. The
        # evaluator actually completed at31; the observed alarm is real
        # but it was a missing result rather than a 69-second evaluation gap.
        result=tracker.observe_tick(tick(30),81)
        self.assertEqual(result["history"][0]["gap_classification"],"RESULT_EVIDENCE_DELAY")
        self.assertEqual(result["max_confirmed_gap_sec"],20)
        self.assertEqual(result["max_gap_sec"],69)
        self.assertFalse(result["entry_blocked"])

    def test_partial_event_cannot_retire_other_holdings(self):
        tracker=ProtectionCoverageTracker(0)
        positions=[pos(),pos(symbol="XYZ",position_lifecycle_id="other")]
        tracker.observe_tick(tick(10,rows=positions),11)
        result=tracker.observe_tick(tick(40,rows=positions[:1],full_roster=False),41)
        self.assertEqual(result["active_count"],2)
        result=tracker.snapshot(72)
        self.assertEqual(result["active_count"],2)
        self.assertTrue(result["entry_blocked"])
        self.assertEqual(result["active_violations"][0]["key"][5],"XYZ")
        self.assertEqual(result["active_violations"][0]["max_gap_sec"],61)

    def test_boundary_and_dedicated_unknown(self):
        tracker=ProtectionCoverageTracker(0)
        tracker.observe_tick(tick(10),11)
        self.assertFalse(tracker.snapshot(71)["entry_blocked"])
        self.assertTrue(tracker.snapshot(71.001)["entry_blocked"])
        self.assertEqual(tracker.snapshot(71.001)["dedicated_protection"],"NOT_ASSESSED")


if __name__ == "__main__":
    unittest.main()
