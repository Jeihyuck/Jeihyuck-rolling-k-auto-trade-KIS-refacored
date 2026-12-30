"""Broker-free virtual-clock replay of real 7390.931s liveness gap."""
import importlib.util
import copy
import hashlib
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


class VerifiedLegacyCoverage(unittest.TestCase):
    @staticmethod
    def legacy(symbol="LGRA", qty=1, **overrides):
        row=pos(symbol=symbol,qty=qty, portfolio_epoch_id=None,
                position_lifecycle_id="legacy-original-"+symbol)
        digest="a"*64
        row.update({
            "position_cycle_id":None,
            "legacy_nine_decision_only_provisional":True,
            "lifecycle_identity_status":"VERIFIED_LEGACY_ORIGINAL",
            "_verified_legacy_runtime_lifecycle":{
                "env":"practice","account_id":"fixture-account",
                "trading_epoch_id":"epoch","strategy_owner":"US_STANDARD",
                "lifecycle_id":row["position_lifecycle_id"],"is_open":True,
                "opened_trade_date":"2026-10-27"},
            "_legacy_nine_db_original_provenance":{
                "symbol":symbol,"epoch":"epoch",
                "account_hash":hashlib.sha256(b"fixture-account").hexdigest(),
                "original_cycle":row["position_lifecycle_id"],
                "source_buy_day":"2026-10-27","v2_sha":digest,
                "verified_holding_qty":qty},
            "meta":{"entry_exit_contract_sha256":digest,
                    "entry_exit_contract":{"sha256":digest},
                    "position_lifecycle_id":row["position_lifecycle_id"]},
        })
        row.update(overrides)
        return row

    def roster(self):
        # Synthetic shape of full native balance: 7 canonical PB1,
        # 2 exactly verified legacy originals, separate TQQQ.
        return [pos(symbol=s,position_lifecycle_id="canonical-"+s) for s in
                ("AAA","BBB","CCC","DDD","EEE","FFF","GGG")]+[
                    self.legacy("LGRA",2),self.legacy("LGRB",3),
                    pos(symbol="TQQQ",strategy_owner="TQQQ_INFINITE")]

    def test_archive_shaped_ten_native_rows_nine_standard_observed(self):
        rows=self.roster()
        original=copy.deepcopy(rows)
        result=tick(10,rows)
        payload=result["protection_coverage"]
        self.assertEqual(payload["roster_unknown_count"],0)
        self.assertEqual(len(payload["roster"]),9)
        self.assertEqual(len(payload["evaluations"]),9)
        self.assertEqual(rows,original)
        by_symbol={k[5]:k for k in payload["roster"]}
        self.assertNotIn("TQQQ",by_symbol)
        for s in ("LGRA","LGRB"):
            self.assertTrue(by_symbol[s][3].startswith("COVERAGE_LEGACY_ORIGINAL_V2:"))
            self.assertNotIn("fixture-account",by_symbol[s])
            self.assertEqual(by_symbol[s][6],"legacy-original-"+s)
        tracker=ProtectionCoverageTracker(0)
        out=tracker.observe_tick(result,11)
        self.assertEqual((out["active_count"],out["status"]), (9,"OK"))
        self.assertEqual(out["dedicated_protection"],"NOT_ASSESSED")
        self.assertTrue(tracker.snapshot(72)["entry_blocked"])
        self.assertEqual(tracker.snapshot(72)["status"],"VIOLATION")

    def test_missing_conflicting_or_stale_quantity_proof_fails_closed(self):
        for change in (
            {"_verified_legacy_runtime_lifecycle":{}},
            {"_legacy_nine_db_original_provenance":{}},
            {"legacy_nine_decision_only_provisional":False},
            {"position_lifecycle_id":"different-cycle"},
            {"qty":2},
            {"portfolio_epoch_id":"foreign-portfolio"},
            {"meta":{"position_lifecycle_id":"foreign-original"}},
        ):
            with self.subTest(change=change):
                row=self.legacy()
                row.update(change)
                p=tick(10,[row])
                self.assertEqual(p["protection_coverage"]["roster_unknown_count"],1)
                self.assertTrue(ProtectionCoverageTracker(0).observe_tick(p,11)["entry_blocked"])
        row=self.legacy()
        row["_verified_legacy_runtime_lifecycle"]["account_id"]="other"
        self.assertEqual(tick(10,[row])["protection_coverage"]["roster_unknown_count"],1)
        row=self.legacy()
        row["_legacy_nine_db_original_provenance"]["verified_holding_qty"]=2
        self.assertEqual(tick(10,[row])["protection_coverage"]["roster_unknown_count"],1)

    def test_legacy_and_canonical_duplicate_symbol_is_ambiguous(self):
        rows=[self.legacy(),pos(symbol="LGRA",position_lifecycle_id="other")]
        payload=tick(10,rows)["protection_coverage"]
        self.assertEqual(payload["roster_unknown_count"],1)
        self.assertFalse(payload["evaluations"])
        self.assertTrue(ProtectionCoverageTracker(0).observe_tick(
            {"protection_coverage":payload},11)["entry_blocked"])

    def test_old_unknown_gap_preserved_on_proven_recovery_and_handoff(self):
        rows=self.roster()
        tracker=ProtectionCoverageTracker(0)
        tracker.observe_tick(tick(1,rows,authority=False),2)
        old=tracker.snapshot(90)
        self.assertEqual(old["status"],"UNKNOWN_INPUT")
        self.assertTrue(old["entry_blocked"])
        receiver=ProtectionCoverageTracker.restore(tracker.export_state(),100)
        self.assertTrue(receiver.snapshot(100)["entry_blocked"])
        out=receiver.observe_tick(tick(101,rows),102)
        self.assertEqual(out["active_count"],9)
        self.assertFalse(out["entry_blocked"])
        self.assertLessEqual(out["max_confirmed_gap_sec"],1.0)
        self.assertTrue(any(h["key"] is None and h["reason"]=="INPUT_PROOF_RESUMED"
                            for h in out["history"]))
        # Coverage is never retroactive. Unknown historical interval remains
        # and true per-symbol 60s breach continues to fence even after recovery.
        self.assertTrue(receiver.close(200)["entry_blocked"])
        next_receiver=ProtectionCoverageTracker.restore(receiver.export_state(),210)
        self.assertTrue(next_receiver.snapshot(210)["entry_blocked"])
        bad=copy.deepcopy(rows)
        bad[7].pop("_legacy_nine_db_original_provenance")
        result=next_receiver.observe_tick(tick(211,bad),212)
        self.assertTrue(result["entry_blocked"])
        self.assertEqual(result["active_count"],9)


if __name__ == "__main__":
    unittest.main()
