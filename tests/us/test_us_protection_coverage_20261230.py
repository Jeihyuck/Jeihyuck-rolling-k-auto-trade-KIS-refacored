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



class NativeCoverageProof(unittest.TestCase):
    def setUp(self):
        from trader.us.runner import protection_balance_observation as bo
        self.bo=bo
        self.scope={"env":"practice", "account_digest":hashlib.sha256(b"fixture-account").hexdigest(),
                    "epoch":"epoch", "session_run_id":"am", "session_generation":1,
                    "trade_date":"2026-12-30"}
        self.marker=["writer-1","health-receipt","OK",5,"digest"]
        self.rows=VerifiedLegacyCoverage().roster()
        for row in self.rows:
            row["exit_quote_evidence"]=dict(row["exit_quote_evidence"],collector_generation="collector-1",ws_connection_generation="connection-1")

    @staticmethod
    def native(rows):
        raw_rows=[{"ovrs_pdno":p["symbol"],"ovrs_cblc_qty":str(p["qty"]),"ovrs_excg_cd":"NASD"} for p in rows]
        return {"balance_parse_status":"OK", "positions":rows, "raw_balance":{
            "rt_cd":"0", "balance_complete":True, "balance_authoritative":True,
            "failed_exchanges":{}, "balance_conflicts":[],
            "queried_exchanges":["NASD","NYSE","AMEX"],
            "raw_by_exchange":{"NASD":{"rt_cd":"0","output1":raw_rows},
                               "NYSE":{"rt_cd":"0","output1":[]},
                               "AMEX":{"rt_cd":"0","output1":[]}},
            "exchange_result_counts":{"NASD":len(raw_rows),"NYSE":0,"AMEX":0},
            "output1":raw_rows}}

    def proof(self, at, rows=None, scope=None, marker=None, source="NATIVE_FULL_RECONCILE"):
        rows=self.rows if rows is None else rows
        return self.bo.make_proof(self.native(rows),rows,scope or self.scope,
            self.marker if marker is None else marker, started=at,received=at+1,
            now=at+1,source=source)

    def evidence(self, proof, rows=None, *, at=None, quote_age=1, reused=False):
        rows=self.rows if rows is None else rows
        observed=proof["observed_mono"] if proof else (at or 10)
        e=ProtectionCoverageEvidence(rows, authoritative=proof is not None,
            full_roster=proof is not None, observed_mono=observed,env="practice",
            order_state="PRECHECK_AVAILABLE",native_proof=proof,reused=reused)
        for row in rows:
            e.evaluated(row,outcome="HOLD",completed_mono=at if at is not None else observed+2,
                        now_epoch=1000+quote_age)
        return e

    def test_explicit_operational_98_full_178_skip_count(self):
        tracker=ProtectionCoverageTracker(0)
        prior=None; reused_count=full=skip=0
        for i in range(276):
            at=10+i*4
            if i % 3 == 0 or i in (1,2,4,5,7,8):
                full+=1
                proof=self.proof(at);reuse=False
            else:
                skip+=1
                proof=self.bo.reusable_proof(prior,self.rows,self.scope,self.marker,now=at)
                reuse=proof is not None
                reused_count+=int(reuse)
                if not proof:
                    proof=self.proof(at,source="NATIVE_READONLY_REFRESH")
            if reuse:
                self.assertEqual(proof["observed_mono"],prior["observed_mono"])
                self.assertEqual(proof["received_mono"],prior["received_mono"])
            e=self.evidence(proof,at=at+2,reused=reuse)
            self.assertTrue(e.current_ok(at+2))
            self.assertFalse(tracker.observe_tick({"protection_coverage":e.result()},at+2)["entry_blocked"])
            prior=e.reusable_native_proof(at+2)
        self.assertEqual((full,skip),(98,178))
        self.assertGreater(reused_count,0)

    def test_exact_original_scope_and_native_all_venues(self):
        for mutate in (
            lambda b:b["raw_balance"].pop("balance_complete"),
            lambda b:b["raw_balance"].update(balance_authoritative=False),
            lambda b:b["raw_balance"].update(queried_exchanges=["NASD"]),
            lambda b:b["raw_balance"]["exchange_result_counts"].update(NYSE=1),
            lambda b:b["raw_balance"].update(failed_exchanges={"AMEX":"TIMEOUT"}),
            lambda b:b["raw_balance"].update(balance_conflicts=["ABC"]),
            lambda b:b["raw_balance"]["output1"][0].update(ovrs_cblc_qty="11"),
            lambda b:b["raw_balance"]["output1"][0].update(qty="12"),
            lambda b:b["raw_balance"]["raw_by_exchange"].update(NYSE={"rt_cd":"0","output1":[{"ovrs_pdno":"OMITTED","ovrs_cblc_qty":"1","ovrs_excg_cd":"NYSE"}]}) or b["raw_balance"]["exchange_result_counts"].update(NYSE=1),
            lambda b:b["raw_balance"]["raw_by_exchange"].update(NASD={"rt_cd":"0","output1":[{**r,"ovrs_cblc_qty":"99"} for r in b["raw_balance"]["output1"]]}),
        ):
            with self.subTest(mutate=mutate):
                normalized=self.native(copy.deepcopy(self.rows))
                mutate(normalized)
                self.assertIsNone(self.bo.make_proof(normalized,self.rows,self.scope,self.marker,
                    started=10,received=11,now=11,source="NATIVE_FULL_RECONCILE"))
        foreign=self.proof(10,scope={**self.scope,"account_digest":"wrong"})
        self.assertEqual(foreign["roster"]["unknown_count"],9)
        self.assertFalse(self.evidence(foreign).current_ok(12))

    def test_original_venue_duplicate_and_distinct_custody_math(self):
        rows=copy.deepcopy(self.rows)
        b=self.native(rows)
        original=b["raw_balance"]["raw_by_exchange"]["NASD"]["output1"]
        # Identical repeated original page row may be deduplicated, but the
        # merged output must remain unchanged and exact.
        b["raw_balance"]["raw_by_exchange"]["NASD"]["output1"]=original+[dict(original[0])]
        b["raw_balance"]["exchange_result_counts"]["NASD"]+=1
        self.assertEqual(self.bo.native_quantities(b)["AAA"],10)
        b["raw_balance"]["raw_by_exchange"]["NASD"]["output1"][-1]["ovrs_cblc_qty"]="11"
        self.assertIsNone(self.bo.native_quantities(b))
        # A separately proven actual venue is additional custody, not a
        # duplicate. The merged total and normalized positive holdings agree.
        b=self.native(copy.deepcopy(rows))
        b["raw_balance"]["raw_by_exchange"]["NYSE"]["output1"]=[{
            "ovrs_pdno":"AAA","ovrs_cblc_qty":"2","ovrs_excg_cd":"NYSE"}]
        b["raw_balance"]["exchange_result_counts"]["NYSE"]=1
        # Preserve native original first venue before replacing merged row.
        b["raw_balance"]["output1"]=[dict(r) for r in b["raw_balance"]["output1"]]
        b["raw_balance"]["output1"][0]["ovrs_cblc_qty"]="12"
        b["positions"][0]["qty"]=12
        self.assertEqual(self.bo.native_quantities(b)["AAA"],12)

    def test_invalidation_uses_scope_quantity_lifecycle_fill_marker_generation_and_expiry(self):
        proof=self.evidence(self.proof(10)).reusable_native_proof(12)
        for scope in ({**self.scope,"session_generation":2}, {**self.scope,"session_run_id":"pm"},
                      {**self.scope,"epoch":"new-epoch"}, {**self.scope,"account_digest":"wrong"}):
            self.assertIsNone(self.bo.reusable_proof(proof,self.rows,scope,self.marker,now=20))
        for marker in (None, ["new-writer"]+self.marker[1:],self.marker[:-1]+["new-fill"]):
            self.assertIsNone(self.bo.reusable_proof(proof,self.rows,self.scope,marker,now=20))
        for field,value in (("qty",11),("position_lifecycle_id","re-buy")):
            changed=copy.deepcopy(self.rows);changed[0][field]=value
            self.assertIsNone(self.bo.reusable_proof(proof,changed,self.scope,self.marker,now=20))
        self.assertIsNone(self.bo.reusable_proof(proof,self.rows,self.scope,self.marker,now=41))
        changed=copy.deepcopy(self.rows)
        changed[0]["exit_quote_evidence"]["collector_generation"]="collector-2"
        self.assertFalse(self.evidence(proof,changed,at=20,reused=True).current_ok(20))

    def test_failed_partial_empty_and_expired_proof_cannot_authorize_buy(self):
        tracker=ProtectionCoverageTracker(0)
        fresh=self.evidence(self.proof(10))
        self.assertTrue(fresh.current_ok(12))
        tracker.observe_tick({"protection_coverage":fresh.result()},12)
        failed=self.evidence(None,[],at=15)
        self.assertFalse(failed.current_ok(16))
        self.assertTrue(tracker.observe_tick({"protection_coverage":failed.result()},16)["entry_blocked"])
        self.assertEqual(tracker.snapshot(16)["active_count"],9)
        verified_zero=self.evidence(self.proof(17,[]),[],at=19)
        out=tracker.observe_tick({"protection_coverage":verified_zero.result()},19)
        self.assertEqual(out["active_count"],0)
        self.assertTrue(verified_zero.current_ok(19))
        self.assertFalse(self.evidence(self.proof(20),quote_age=6).current_ok(22))
        self.assertFalse(self.evidence(self.proof(20),at=81).current_ok(81))
        receiver=ProtectionCoverageTracker(0)
        proof=self.evidence(self.proof(20),at=22)
        out=receiver.observe_tick({"protection_coverage":proof.result()},90)
        self.assertTrue(out["entry_blocked"])
        self.assertEqual(out["status"],"VIOLATION")

    def test_progress_retains_late_history_and_rejects_older_final(self):
        tracker=ProtectionCoverageTracker(0)
        older=self.evidence(self.proof(10),at=12)
        newer=self.evidence(self.proof(30),at=32)
        self.assertFalse(tracker.observe_tick({"protection_coverage":newer.result()},32)["entry_blocked"])
        tracker.observe_tick({"protection_coverage":older.result()},33)
        self.assertEqual(tracker._latest_native_roster_mono,31)
        self.assertEqual(tracker.snapshot(33)["max_confirmed_gap_sec"],2)
        restored=ProtectionCoverageTracker.restore(tracker.export_state(),100)
        self.assertTrue(restored.snapshot(100)["entry_blocked"])
        self.assertFalse(restored.observe_tick({"protection_coverage":self.evidence(self.proof(101)).result()},103)["entry_blocked"])
        self.assertTrue(restored.history)


    def test_observe_for_tick_fails_closed_and_reuses_only_exact_native(self):
        from unittest.mock import patch
        from types import SimpleNamespace
        context=SimpleNamespace(remaining_sec=lambda: 200.0, is_cancelled=lambda:False, metrics={})
        admitted={"env":"practice","account_digest":self.scope["account_digest"]}
        health={"worker_state":"READY","reconcile_status":"OK","replay_status":"OK",
                "pending_count":0,"unresolved_count":0,"filled_rows":0,
                "writer_generation":"generation","evidence_at":"source-clock"}
        arguments=dict(env="practice",offline=False,admitted_scope=admitted,
            trade_date=self.scope["trade_date"],session_run_id="am",session_generation=1,
            authoritative_recon=False,intentional_skip=True,native_balance=None,
            native_received=None,reconcile_started=10,positions=self.rows,stage4_health=health,
            fills=[],prior_proof=None,context=context)
        with patch("trader.us.utils.session_guard._child_fence_scope",return_value=admitted), \
             patch("trader.us.db.repos._us_execution_claim_scope",return_value={
                 "env":"practice","account_id":admitted["account_digest"],"trading_epoch_id":"epoch"}), \
             patch.object(self.bo.time,"monotonic",return_value=20), \
             patch.object(self.bo,"refresh_readonly",return_value=(self.native(self.rows),18,19)) as refresh:
            proof,status,reused=self.bo.observe_for_tick(**arguments)
            self.assertEqual(status,"INTERVAL_SKIP_NATIVE_REFRESH")
            self.assertFalse(reused)
            self.assertEqual(refresh.call_count,1)
            prior=self.evidence(proof,at=20).reusable_native_proof(20)
            proof,status,reused=self.bo.observe_for_tick(**dict(arguments,prior_proof=prior))
            self.assertEqual(status,"INTERVAL_SKIP_REUSED_NATIVE_PROOF")
            self.assertTrue(reused)
            self.assertEqual(proof["observed_mono"],18)
            self.assertEqual(refresh.call_count,1)
            failed=self.bo.observe_for_tick(**dict(arguments,intentional_skip=False,prior_proof=prior))
            self.assertEqual(failed,(None,"FAILED_OR_PARTIAL",False))
            self.assertEqual(refresh.call_count,1)
            changed=copy.deepcopy(self.rows);changed[0]["qty"]+=1
            bad=self.bo.observe_for_tick(**dict(arguments,prior_proof=prior,positions=changed))
            self.assertIsNone(bad[0])
            self.assertEqual(refresh.call_count,2)


def _progress_fixture_target(*, gate, protection_progress, tick_cancellation_event, **kwargs):
    protection_progress({"version":1,"sequence_fixture":"first"})
    if not gate.wait(3):
        return {"status":"FAILED_PROGRESS_NOT_DELIVERED"}
    protection_progress({"version":1,"sequence_fixture":"second"})
    return {"status":"OK","received_parent_ack":True}


class ChildCoverageProgress(unittest.TestCase):
    def test_real_child_pipe_delivers_progress_before_complete_result(self):
        import multiprocessing as mp
        from trader.us.runner.tick_process import run_tick_in_process
        ctx=mp.get_context("fork")
        gate=ctx.Event()
        received=[]
        def observe(event):
            received.append(event["protection_coverage"]["sequence_fixture"])
            gate.set()  # Child cannot complete until parent receives first proof.
        result=run_tick_in_process(_progress_fixture_target,
            kwargs={"gate":gate,"tick_id":"tick","session_run_id":"am","session_generation":1},
            timeout_sec=8,mp_context=ctx,observe_protection_progress=observe)
        self.assertEqual(result.result,{"status":"OK","received_parent_ack":True})
        self.assertEqual(received,["first","second"])


if __name__ == "__main__":
    unittest.main()
