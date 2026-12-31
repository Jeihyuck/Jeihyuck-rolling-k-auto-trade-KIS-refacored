"""Synthetic session boundary/coverage causality; no DB or broker."""
import unittest
from trader.us.runner.session_termination_evidence import termination_evidence,classify_schedule_end
from trader.us.runner.daily_report_runner import _apply_runtime_liveness_failures,_scheduled_session_ended_failed


def session_row(*, planned="2026-01-05T12:49:00-05:00",
                ended="2026-01-05T12:50:00-05:00",
                observed=44,expected=39,reason="graceful_shutdown",
                signal="",explicit=False,reconcile="OK",status="FAILED_PROTECTION_COVERAGE"):
    return {
        "final_status":status,
        "reason":"protection_coverage_unverified",
        "runtime_integrity_status":"RECONCILE_REQUIRED" if reconcile=="RECONCILE_REQUIRED" else "LIVENESS_DEGRADED",
        "reconcile_liveness_status":reconcile,
        "sell_liveness_status":"LIVENESS_DEGRADED",
        "entry_liveness_status":"LIVENESS_DEGRADED",
        "schedule_termination_evidence":termination_evidence(
            expected=True,planned_stop=planned,observed_end=ended,original_reason=reason,
            received_signal=signal,observed_slots=observed,expected_slots=expected,early_breach=explicit),
    }


class SessionTermination(unittest.TestCase):
    def test_both_boundaries_reached_but_close_still_fails(self):
        am=session_row(reconcile="RECONCILE_REQUIRED")
        pm=session_row(planned="2026-01-05T15:49:00-05:00",ended="2026-01-05T15:50:00-05:00",observed=37,expected=33)
        report={"errors":[],"report_consistency":"OK","close_integrity_status":"OK"}
        rows=_apply_runtime_liveness_failures(report,{"am":am,"afternoon":pm},session="close")
        self.assertEqual(len(rows),2)
        for r in rows:
            self.assertEqual(r["schedule_end_classification"],"BOUNDARY_REACHED")
            self.assertNotIn("scheduled_session_early_termination",r["all_failed_dimensions"])
            self.assertIn("session_failure_at_scheduled_boundary",r["all_failed_dimensions"])
            self.assertIn("protective_sell_liveness_failure",r["all_failed_dimensions"])
        self.assertEqual(am["final_status"],"FAILED_PROTECTION_COVERAGE")
        self.assertEqual(report["report_consistency"],"FAILED")
        self.assertEqual(report["close_integrity_status"],"RECONCILE_REQUIRED")
        self.assertIn("reconcile_liveness_failure",rows[0]["all_failed_dimensions"])
        self.assertNotIn("reconcile_liveness_failure",rows[1]["all_failed_dimensions"])
        self.assertFalse(_scheduled_session_ended_failed(am))

    def test_explicit_time_before_boundary_and_legacy_reason(self):
        early=session_row(ended="2026-01-05T12:00:00-05:00")
        self.assertEqual(classify_schedule_end(early),"CONFIRMED_EARLY")
        self.assertTrue(_scheduled_session_ended_failed(early))
        self.assertEqual(classify_schedule_end({"final_status":"FAILED_EARLY_TERMINATION"}),"REPORTED_EARLY")
        contradictory=session_row(explicit=True,observed=5,expected=39,status="FAILED_EARLY_TERMINATION")
        self.assertEqual(classify_schedule_end(contradictory),"SLOT_COVERAGE_BREACH_AT_BOUNDARY")
        report={"errors":[],"report_consistency":"OK"}
        rows=_apply_runtime_liveness_failures(report,{"am":contradictory},session="close")
        self.assertIn("scheduled_session_slot_coverage_breach",rows[0]["all_failed_dimensions"])
        self.assertNotIn("scheduled_session_early_termination",rows[0]["all_failed_dimensions"])
        self.assertEqual(report["report_consistency"],"FAILED")

    def test_missing_malformed_external_signal_or_non_graceful_is_unknown_and_fatal(self):
        for row in (
            {"final_status":"FAILED_PROTECTION_COVERAGE"},
            session_row(ended="malformed"),session_row(ended="2026-01-05T12:50:00"),
            session_row(signal="SIGTERM"),session_row(reason="loop_exception: diagnostic"),
            session_row(observed=5,expected=39),
        ):
            with self.subTest(row=row):
                self.assertEqual(classify_schedule_end(row),"UNVERIFIED")
                report={"errors":[],"report_consistency":"OK"}
                result=_apply_runtime_liveness_failures(report,{"am":row},session="close")
                self.assertEqual(report["report_consistency"],"FAILED")
                self.assertIn("scheduled_session_termination_unverified",result[0]["all_failed_dimensions"])
                self.assertNotIn("scheduled_session_early_termination",result[0]["all_failed_dimensions"])

    def test_success_skip_do_not_manufacture_early_failure(self):
        self.assertEqual(classify_schedule_end({"final_status":"OK"}),"NO_REPORTED_FAILURE")
        self.assertEqual(classify_schedule_end({"final_status":"SKIP"}),"NO_REPORTED_FAILURE")
        proof=session_row()
        proof={k:v for k,v in proof.items() if not k.endswith("_status")}
        proof["final_status"]="FAILED_PROTECTION_COVERAGE"
        report={"errors":[],"report_consistency":"OK"}
        rows=_apply_runtime_liveness_failures(report,{"am":proof},session="close")
        self.assertEqual(report["report_consistency"],"FAILED")
        self.assertIn("session_failure_at_scheduled_boundary",rows[0]["all_failed_dimensions"])


if __name__=="__main__":
    unittest.main()


def test_real_schedule_health_writer_carries_distinct_termination_evidence(tmp_path,monkeypatch):
    import json
    from trader.us.runner import trade_session_runner as session_runner
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(session_runner,"_runtime_provenance",lambda **k:{"run_id":k["run_id"]})
    for session,row in (
        ("am",session_row(reconcile="RECONCILE_REQUIRED")),
        ("afternoon",session_row(planned="2026-01-05T15:49:00-05:00",ended="2026-01-05T15:50:00-05:00")),
    ):
        session_runner._write_us_schedule_health(dict(row,trade_date="2026-01-05",
            run_id=session+"-fixture",session_run_id=session+"-fixture"),session=session)
    health=json.loads((tmp_path/"reports/us_schedule_health/2026-01-05.json").read_text())
    assert health["ok"] is False
    report={"errors":[],"report_consistency":"OK"}
    causes=_apply_runtime_liveness_failures(report,health["sessions"],session="close")
    assert all(row["schedule_end_classification"]=="BOUNDARY_REACHED" for row in causes)
    assert report["report_consistency"]=="FAILED"
    assert report["close_integrity_status"]=="RECONCILE_REQUIRED"


def test_close_keeps_native_phase_success_and_protection_failure_separate():
    from trader.us.runner.daily_report_runner import (
        _native_close_phase_diagnostics,_session_phase_diagnostics,
    )
    counts={"STRATEGY_EVALUATED":0,"PRE_SEND_BLOCKED":0,
            "PRE_SEND_DEFERRED":0,"COLLECTED_ONLY":0,
            "SKIPPED_GUARD":1913,"SUBMIT_UNCERTAIN":0}
    am=session_row()
    am.update(
        protection_coverage={"status":"UNKNOWN_INPUT","entry_blocked":True,
                             "max_confirmed_gap_sec":0,"scope":"US_STANDARD_ONLY"},
        entry_degraded=True,entry_degraded_reason="PROTECTION_COVERAGE_UNVERIFIED",
        minute_ack_partition={"schema":"US_MINUTE_SESSION_PARTITION_V1",
            "unit":"MEMBER_DISPATCH_ATTEMPT_NOT_ORDER",
            "attempted_bundles":249,"input_members":1913,
            "distinct_members":1913,"missing_ack_members":0,"counts":counts})
    phase=_native_close_phase_diagnostics({
        "fills_status":"OK","reconcile_status":"OK","ack_reconcile_status":"OK",
        "ack_failed_count":0,"ack_unresolved_count":0,
        "position_snapshot_error":False,"offline":False})
    assert phase["status"] == "REPORTED_PHASES_OK_NOT_FULL_SETTLEMENT_PROOF"
    assert phase["fills_status"] == phase["reconcile_status"] == "OK"
    report={"errors":[],"report_consistency":"OK","close_integrity_status":"OK"}
    breakdown=_apply_runtime_liveness_failures(report,{"am":am},session="close")
    sessions=_session_phase_diagnostics({"am":am})
    assert sessions["am"]["schedule_end_classification"] == "BOUNDARY_REACHED"
    assert sessions["am"]["protection_coverage"]["entry_blocked"] is True
    assert sessions["am"]["minute_ack_partition"]["counts"]["SKIPPED_GUARD"] == 1913
    assert sessions["am"]["reconcile_liveness_status"] == "OK"
    assert sessions["afternoon"]["minute_ack_partition"]["status"] == "NOT_RECORDED"
    assert "reconcile_liveness_failure" not in breakdown[0]["all_failed_dimensions"]
    assert report["close_integrity_status"] == "INTEGRITY_DEGRADED"
    assert report["report_consistency"] == "FAILED"
    # A distinct failure discovered by current-day accounting must not be
    # downgraded merely because the runtime failure was coverage-only.
    report["close_integrity_status"]="RECONCILE_REQUIRED"
    _apply_runtime_liveness_failures(report,{"am":am},session="close")
    assert report["close_integrity_status"] == "RECONCILE_REQUIRED"


def test_partition_rejects_bad_totals_old_payload_and_missing_native_ack_counts():
    from trader.us.runner.daily_report_runner import (
        _validated_minute_partition,_native_close_phase_diagnostics,
    )
    assert _validated_minute_partition(None) == {"status":"NOT_RECORDED"}
    assert _validated_minute_partition({"counts":{"DONE":0}}) == {"status":"UNVERIFIED"}
    partition={"schema":"US_MINUTE_SESSION_PARTITION_V1",
        "unit":"MEMBER_DISPATCH_ATTEMPT_NOT_ORDER",
        "attempted_bundles":1,"input_members":8,"distinct_members":8,
        "missing_ack_members":0,"counts":{
            "STRATEGY_EVALUATED":3,"PRE_SEND_BLOCKED":0,"PRE_SEND_DEFERRED":0,
            "COLLECTED_ONLY":0,"SKIPPED_GUARD":0,"SUBMIT_UNCERTAIN":4}}
    assert _validated_minute_partition(partition)=={"status":"UNVERIFIED"}
    partition["counts"]["SUBMIT_UNCERTAIN"]=5
    partition["missing_ack_members"]=6
    assert _validated_minute_partition(partition)=={"status":"UNVERIFIED"}
    value={"fills_status":"OK","reconcile_status":"OK","ack_reconcile_status":"OK",
           "position_snapshot_error":False,"offline":False}
    missing=_native_close_phase_diagnostics(value)
    assert missing["status"]=="UNVERIFIED" and missing["fills_status"]=="OK"
    value.update(ack_failed_count=0,ack_unresolved_count=1)
    assert _native_close_phase_diagnostics(value)["status"]=="REPORTED_PHASES_NOT_ALL_OK"
