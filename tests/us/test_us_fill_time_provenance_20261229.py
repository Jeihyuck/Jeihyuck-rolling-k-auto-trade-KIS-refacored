"""Dec-28 incident shape: audit actual order time and local receipt separately."""
import unittest
from copy import deepcopy

from trader.us.runner.order_chain_verification import audit_us_order_chains
from trader.us.runner.fill_time_provenance import (
    describe_us_fill_clocks, publish_us_report_fill_clocks,
)


def _row(symbol="TEST", n="0091", key="k", qty=2):
    return {
        "trade_date": "2026-12-01", "symbol": symbol, "side": "BUY",
        "order_no": n, "client_order_key": key, "qty": qty,
        "filled_at": None,
        "meta": {"fill_evidence_type": "KIS_ORDER_CUMULATIVE_ACTUAL",
                 "broker_execution_time_status": "UNKNOWN_KIS_ORDER_CUMULATIVE",
                 "broker_raw_row": {
                     "symbol": symbol, "side": "BUY", "order_no": n.lstrip("0"),
                     "us_trade_date": "2026-12-01", "normalization_result": "normalized",
                     "order_timestamp_source": "KIS_INQUIRE_CCNL_ORD_DT_ORD_TMD",
                     "submitted_at_utc": "2026-12-01T15:00:00Z",
                 }},
    }


def _chain(row, attempt="a"):
    return {
        "symbol": row["symbol"], "side": row["side"], "raw_order_no": row["order_no"],
        "client_order_key": row["client_order_key"], "submit_attempt_id": attempt,
        "filled_qty": row["qty"], "decision_evidence_status": "VERIFIED",
        "strategy_owner": "US_STANDARD",
    }, [{"client_order_key": row["client_order_key"], "submit_attempt_id": attempt,
         "symbol": row["symbol"], "side": row["side"], "session": "am",
         "event_type": event,
         # Legacy replay uses an observation here; must not become native time.
         "execution_timestamp": "2026-12-01T15:00:20Z", "timestamp": "2026-12-01T15:00:21Z"}
        for event in ("BROKER_CLAIM_PREPARED", "BROKER_SUBMIT_STARTED",
                      "BROKER_ACK_RECEIVED", "ORDER_FILLED")]


class TestUSFillTimeProvenance(unittest.TestCase):
    def test_actual_chain_recovers_nested_order_clock_without_forging_fill(self):
        a = _row(symbol="TEST1", n="0091", key="k1", qty=18)
        a["meta"].update(broker_order_at="2026-12-01T15:00:00+00:00",
                         order_timestamp_source="KIS_INQUIRE_CCNL_ORD_DT_ORD_TMD",
                         execution_received_at="2026-12-01T15:00:05Z",
                         broker_observed_at="2026-12-01T15:00:07Z",
                         observed_at="2026-12-01T21:00:00Z")
        b = _row(symbol="TEST2", n="0092", key="k2", qty=2)
        b["meta"]["broker_observed_at"] = "2026-12-01T15:00:10Z"
        oa, ja = _chain(a, "a1")
        ob, jb = _chain(b, "a2")
        prior = deepcopy((a,b,oa,ob,ja,jb))
        result = audit_us_order_chains([oa, ob], [a, b], ja + jb)
        self.assertEqual(2, result["kis_broker_chain_verified_count"])
        self.assertEqual(0, result["missing_5w1h_count"])
        self.assertEqual(2, result["verified_5w1h_policy_replay_pending_count"])
        self.assertEqual("AUDIT_INCOMPLETE", result["status"])
        p, q = (r["fill_time_provenance"] for r in result["orders"])
        self.assertEqual(p["broker_order_at"], q["broker_order_at"])
        self.assertEqual("2026-12-01T15:00:00.000000+00:00", q["broker_order_at"])
        self.assertEqual("2026-12-01T15:00:05.000000+00:00", p["earliest_retained_fill_receipt_at"])
        self.assertEqual("2026-12-01T15:00:07.000000+00:00", p["latest_retained_broker_observation_at"])
        self.assertIsNone(q["earliest_retained_fill_receipt_at"])
        for proof in (p,q):
            for k in ("broker_execution_at", "first_fill_observed_at", "fill_persisted_at", "reconciled_at"):
                self.assertIsNone(proof[k])
            self.assertEqual("UNKNOWN", proof["timestamp_quality"]["broker_execution_at"])
        self.assertEqual(prior, (a,b,oa,ob,ja,jb))

    def test_nested_original_scope_mismatch_no_order_clock(self):
        for changed in ({"symbol":"FOREIGN"}, {"side":"SELL"}, {"order_no":"092"},
                        {"us_trade_date":"2026-11-30"}, {"normalization_result":"quarantined"}):
            a = _row()
            a["meta"]["broker_raw_row"].update(changed)
            self.assertIsNone(describe_us_fill_clocks([a])["broker_order_at"], changed)

    def test_conflicting_or_unzoned_order_times_unknown(self):
        a = _row()
        a["meta"].update(order_timestamp_source="KIS_INQUIRE_CCNL_ORD_DT_ORD_TMD",
                         broker_order_at="2026-12-01T15:01:00Z")
        p = describe_us_fill_clocks([a])
        self.assertIsNone(p["broker_order_at"])
        self.assertEqual("CONFLICT", p["timestamp_quality"]["broker_order_at"])
        a = _row()
        a["meta"]["broker_raw_row"]["submitted_at_utc"] = "2026-12-01T15:00:00"
        self.assertIsNone(describe_us_fill_clocks([a])["broker_order_at"])

    def test_cumulative_and_legacy_clocks_never_promoted_to_native(self):
        a = _row()
        a["filled_at"] = "2026-12-01T15:00:05Z"
        a["meta"]["execution_timestamp"] = "2026-12-01T15:00:06Z"
        a["meta"]["broker_executed_at"] = "2026-12-01T15:00:07Z"
        a["meta"]["broker_execution_id"] = "fake"
        self.assertIsNone(describe_us_fill_clocks([a])["broker_execution_at"])

    def test_distinct_native_execution_clocks_and_conflicting_replay(self):
        a = _row()
        a["meta"].update(fill_evidence_type="KIS_EXECUTION_ACTUAL",
                         broker_execution_time_status="VERIFIED",
                         broker_execution_id="native1",
                         broker_executed_at="2026-12-01T15:00:02Z")
        p = describe_us_fill_clocks([a])
        self.assertEqual("2026-12-01T15:00:02.000000+00:00", p["broker_execution_at"])
        b = deepcopy(a)
        b["meta"].update(broker_execution_id="native2",
                         broker_executed_at="2026-12-01T15:00:03Z")
        p = describe_us_fill_clocks([a,b])
        self.assertEqual(2, len(p["native_execution_times"]))
        self.assertIsNone(p["broker_execution_at"])
        self.assertEqual("VERIFIED_MULTIPLE_NATIVE_EXECUTIONS",
                         p["timestamp_quality"]["broker_execution_at"])
        b["meta"]["broker_execution_id"] = "native1"
        p = describe_us_fill_clocks([a,b])
        self.assertEqual("CONFLICT", p["timestamp_quality"]["broker_execution_at"])
        self.assertIsNone(p["broker_execution_at"])
        self.assertEqual([], p["native_execution_times"])

    def test_synthetic_or_superseded_evidence_not_used(self):
        a,b = _row(),_row()
        a["meta"]["is_synthetic"] = True
        b["meta"]["accounting_active"] = False
        p = describe_us_fill_clocks([a,b])
        self.assertEqual(0, p["actual_evidence_rows"])
        self.assertIsNone(p["broker_order_at"])

    def test_missing_order_identity_cannot_attach_source_clocks(self):
        a = _row(key="")
        oa, ja = _chain(a, "")
        result = audit_us_order_chains([oa], [a], ja)
        self.assertIsNone(result["orders"][0]["fill_time_provenance"]["broker_order_at"])

    def test_conflicting_local_clock_is_not_a_zero_or_latest_guess(self):
        a = _row()
        a["execution_received_at"] = "2026-12-01T15:00:02Z"
        a["meta"]["execution_received_at"] = "2026-12-01T15:00:03Z"
        p = describe_us_fill_clocks([a])
        self.assertIsNone(p["earliest_retained_fill_receipt_at"])
        self.assertEqual("CONFLICT", p["timestamp_quality"]["earliest_retained_fill_receipt_at"])

    def test_publish_exact_attempt_without_legacy_timestamp_promotion(self):
        a = _row()
        oa, ja = _chain(a)
        chain = audit_us_order_chains([oa],[a],ja)
        report = {"order_chain_verification": chain, "order_audit": [dict(oa)],
                  "trade_pnl_analysis": {"trade_details": [
                      dict(oa, filled_at="2026-12-01T15:00:10Z"),
                      dict(oa, submit_attempt_id="different", filled_at="2026-12-01T15:00:10Z")]}}
        publish_us_report_fill_clocks(report)
        self.assertIsNone(report["order_audit"][0]["filled_at"])
        self.assertIsNone(report["trade_pnl_analysis"]["trade_details"][0]["filled_at"])
        self.assertIsNotNone(report["order_audit"][0]["fill_time_provenance"]["broker_order_at"])
        self.assertIsNone(report["trade_pnl_analysis"]["trade_details"][1]["fill_time_provenance"]["broker_order_at"])
        report["order_chain_verification"]["orders"] *= 2
        publish_us_report_fill_clocks(report)
        self.assertIsNone(report["order_audit"][0]["fill_time_provenance"]["broker_order_at"])


if __name__ == "__main__":
    unittest.main()
