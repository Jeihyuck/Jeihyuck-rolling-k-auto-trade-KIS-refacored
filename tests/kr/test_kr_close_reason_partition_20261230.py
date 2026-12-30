"""KR CLOSE reason partition is observational; no KIS or production DB."""
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
import ast
import json
import unittest
from unittest.mock import patch

import sqlalchemy as sa
import trader.kr.historical_recovery_journal as journal
from trader.kr.close_settlement_state_258 import (
    assess_close_economic_settlement, native_priced_sell_gap_partition,
)
from trader.kr.recovery_scope_20261104 import KRRecoveryScope, relevant_open_orders_for_scope

ROOT = Path(__file__).resolve().parents[2]


def proof(current=0, prior=0, unknown=0):
    return dict(ok=True, historical_recovery_executed=True,
        historical_repair_fastpath=True, holdings=3,
        current_only_fresh_broker_proven=True,
        holdings_error=None, unresolved_broker_activity=False, guard_reason="kis_has_holdings",
        frozen_contract_invariant_violations=0,
        execution_claim_health=dict(available=True, unresolved_execution_actions=current+prior+unknown,
            unresolved_source_date_current=current, unresolved_source_date_prior=prior,
            unresolved_source_date_other_or_unknown=unknown, execution_claim_conflicts=0),
        broker_activity_evidence=dict(open_orders_state="COMPLETE", unresolved_ack_count=0,
            unproven_owner_count=0, ownership_conflict_count=0))


class JournalReasonPartition(unittest.TestCase):
    def setUp(self):
        self.engine = sa.create_engine("sqlite:///:memory:")
        self.addCleanup(self.engine.dispose)
        md = sa.MetaData()
        self.table = sa.Table("job_checkpoints", md,
            sa.Column("job_key", sa.Text, primary_key=True),
            sa.Column("payload", sa.JSON, nullable=False),
            sa.Column("updated_ts", sa.DateTime(timezone=True)))
        md.create_all(self.engine)
        self.lane = journal.RecoveryLane("FULL", "target", "fixture-token")
        self.old = dict(status="CHECKING", version=journal.VERSION, fencing_token="fixture-token")
        self.other = dict(status="UNRESOLVED", verified=False, failed_reason="OTHER_DEBT")
        with self.engine.begin() as conn:
            conn.execute(sa.insert(self.table), [
                dict(job_key="target", payload=self.old), dict(job_key="other", payload=self.other)])
        self.addCleanup(patch.stopall)
        patch.object(journal, "schema_for_engine",
                     return_value=SimpleNamespace(job_checkpoints=self.table)).start()

    def payload(self,key="target"):
        with self.engine.connect() as conn:
            return conn.execute(sa.select(self.table.c.payload).where(self.table.c.job_key==key)).scalar_one()

    def reset(self):
        with self.engine.begin() as conn:
            conn.execute(sa.update(self.table).where(self.table.c.job_key=="target").values(payload=self.old))

    def run_record(self, result, expected=False, lane=None):
        self.assertIs(expected,journal.record_historical_result(engine=self.engine,lane=lane or self.lane,result=result))
        self.assertEqual(self.other,self.payload("other"))
        return self.payload()

    def test_mixed_current_historical_and_owner_reasons_not_raw_identifiers(self):
        p=proof(2,3,1)
        p.update(unresolved_broker_activity=True,holdings_error="PRIVATE_ACCOUNT",
                 frozen_contract_invariant_violations=2,degraded="PRIVATE_DETAIL",
                 broker_activity_evidence=dict(open_orders_state="COMPLETE",unresolved_ack_count=1,
                    unproven_owner_count=2,ownership_conflict_count=1))
        p["execution_claim_health"]["execution_claim_conflicts"]=6
        with self.assertLogs(journal.logger,level="INFO") as logs:
            v=self.run_record(p)
        self.assertEqual("UNRESOLVED",v["status"])
        self.assertFalse(v["verified"])
        self.assertFalse(p["historical_debt_only_recorded"])
        d=v["recovery_reason_partition"]
        self.assertEqual(dict(total=6,current=2,prior=3,other_or_unknown=1),d["unresolved_claims"])
        self.assertEqual("MATCHED",d["token_guard"])
        self.assertEqual("UNPROVEN",d["fresh_current_balance"])
        self.assertTrue({"CURRENT_CLAIMS_UNRESOLVED","HISTORICAL_DEBT_UNRESOLVED","CLAIM_ORIGIN_UNKNOWN",
            "CURRENT_UNRESOLVED_ACK_RECORDED","OWNERSHIP_CONFLICT_RECORDED","OWNERSHIP_UNPROVEN",
            "CLAIM_CONFLICT_RECORDED","FROZEN_CONTRACT_INVARIANT_VIOLATED"} <= set(d["reason_codes"]))
        self.assertNotIn("PRIVATE_",json.dumps(v))
        self.assertNotIn("PRIVATE_",str(logs.output))

    def test_valid_prior_only_and_normal_success_keep_exact_outcome(self):
        p=proof(prior=3)
        v=self.run_record(p)
        self.assertEqual("UNRESOLVED",v["status"])
        self.assertTrue(p["historical_debt_only_recorded"])
        self.assertTrue(journal.current_tick_reconcile_proves_buy_safe(lane=self.lane,result=p,durable_record_ok=False))
        self.assertEqual(["HISTORICAL_DEBT_UNRESOLVED"],v["recovery_reason_partition"]["reason_codes"])
        self.reset()
        p=proof()
        v=self.run_record(p,True)
        self.assertEqual("COMPLETE",v["status"])
        self.assertTrue(v["broker_reconcile_ok"])
        self.assertFalse(p["historical_debt_only_recorded"])

    def test_missing_or_malformed_counts_never_become_zero(self):
        for value in (None,True,0.0,"0",-1,"raw-account",2):
            with self.subTest(value=value):
                self.reset();p=proof()
                p["execution_claim_health"]["unresolved_execution_actions"]=value
                d=self.run_record(p)["recovery_reason_partition"]
                self.assertIn(d["claim_date_partition_state"],("MALFORMED_OR_MISSING","COUNT_MISMATCH"))
                self.assertEqual(set(d["unresolved_claims"].values()),{None})
                self.assertFalse(p["historical_debt_only_recorded"])
        for mutation in (
            {"execution_claim_health":{"available":False,"error":"execution_claim_scope_unavailable"}},
            {"frozen_contract_invariant_violations":None},
            {"ok":False,"broker_activity_evidence":{"open_orders_state":["PRIVATE_SCOPE"]}},
            {"current_only_fresh_broker_proven":False,"holdings_error":"unavailable","ok":False},
        ):
            self.reset();p=proof()|mutation
            v=self.run_record(p)
            self.assertEqual("UNRESOLVED",v["status"])

    def test_wrong_token_and_missing_token_do_not_mutate_target_or_debt(self):
        for lane in (journal.RecoveryLane("FULL","target","wrong"), journal.RecoveryLane("FULL","target")):
            with self.assertLogs(journal.logger,level="ERROR") as logs:
                self.assertEqual(self.old,self.run_record(proof(),lane=lane))
            self.assertIn("FENCE_",str(logs.output))

    def test_close_preserves_input_reason_when_secondary_check_fails(self):
        p=proof(prior=3)|{"ok":False}
        self.assertFalse(journal.record_historical_result(engine=self.engine,lane=self.lane,result=p,
            close_checks={"reconcile_ok":True,"close_stale_ok":False}))
        d=self.payload()["recovery_reason_partition"]
        self.assertEqual(3,d["unresolved_claims"]["prior"])
        self.assertEqual("PROVEN",d["close_checks"]["reconcile_ok"])
        self.assertEqual("UNPROVEN",d["close_checks"]["close_stale_ok"])
        self.assertIn("CLOSE_CLOSE_STALE_OK_UNPROVEN",d["reason_codes"])


class ReasonSourceAndPriceAudit(unittest.TestCase):
    def test_existing_owner_filter_diagnostics_do_not_change_relevant_rows(self):
        scope=KRRecoveryScope("practice","fixture-account","current")
        row=dict(order_id="A",position_cycle_id="C",portfolio_epoch_id="P",env="practice",strategy="PB1",trading_epoch_id="current",status="UNRESOLVED_ACK")
        portfolios={"P":dict(portfolio_epoch_id="P",env="practice",strategy="PB1",account_id="fixture-account",trading_epoch_id="current"),
                    "Q":dict(portfolio_epoch_id="Q",env="practice",strategy="OTHER",account_id="fixture-account",trading_epoch_id="current"),
                    "R":dict(portfolio_epoch_id="R",env="practice",strategy="PB1",account_id="other-account",trading_epoch_id="current")}
        rows=[row,row|dict(order_id="B",portfolio_epoch_id="Q"),row|dict(order_id="C",portfolio_epoch_id="NO_OWNER"),row|dict(order_id="D",portfolio_epoch_id="R")]
        d={}
        baseline=relevant_open_orders_for_scope(orders=rows,portfolios=portfolios,scope=scope)
        actual=relevant_open_orders_for_scope(orders=rows,portfolios=portfolios,scope=scope,diagnostic=d)
        self.assertEqual(baseline,actual)
        self.assertEqual(["A","B","C"],[r["order_id"] for r in actual])
        self.assertEqual(dict(unproven_owner_count=2,ownership_conflict_count=1),d)

    def test_exact_broker_activity_snapshot_no_extra_io(self):
        import trader.reconcile_kis as reconcile
        calls=[]
        rows=[dict(status="UNRESOLVED_ACK"),dict(status="ACKED")]
        orders=SimpleNamespace(get_open_orders=lambda *a,**kw: calls.append("orders") or rows)
        def scope(**kwargs):
            calls.append("owner")
            if kwargs.get("diagnostic") is not None:
                kwargs["diagnostic"].update(unproven_owner_count=1,ownership_conflict_count=0)
            return kwargs["preloaded_open_orders"]
        with patch("trader.kr.recovery_scope_20261104.current_scope_open_order_blockers",side_effect=scope):
            d={}
            self.assertTrue(reconcile._has_unresolved_broker_activity(engine=None,orders_repo=orders,env="practice",trade_date=None,diagnostic=d))
            self.assertEqual(["orders","owner"],calls)
            self.assertEqual(dict(open_orders_state="COMPLETE",unresolved_ack_count=1,unproven_owner_count=1,ownership_conflict_count=0),d)
        orders.get_open_orders=lambda *a,**kw: None
        d={}
        self.assertTrue(reconcile._has_unresolved_broker_activity(engine=None,orders_repo=orders,env="practice",trade_date=None,diagnostic=d))
        self.assertEqual({"open_orders_state":"UNAVAILABLE"},d)

    def test_native_gap_40_not_today_claims_or_new_order_failure(self):
        report=dict(status="ECONOMIC_SETTLEMENT_PENDING",gap_count=40,
            sell_orders_checked=90,today_sell_orders_checked=3,today_gap_count=0,
            historical_gap_count=40,undated_sell_orders_checked=0,undated_gap_count=0)
        m=assess_close_economic_settlement(accepted_policy_sells=0,postsubmit_reconcile_ok=False,audit_report=report,audit_attempted=True)
        self.assertEqual("ECONOMIC_SETTLEMENT_PENDING",m["economic_settlement_state"])
        self.assertEqual("NO_NEW_SELL_PRICED_EVIDENCE_MATCHED",m["today_economic_settlement_state"])
        self.assertEqual(("VERIFIED",0,40,0),(m["native_priced_sell_gap_partition_state"],m["native_priced_sell_gap_today"],m["native_priced_sell_gap_historical"],m["native_priced_sell_gap_undated"]))
        for bad in (None,report|dict(today_gap_count=True),report|dict(gap_count=41),report|dict(undated_gap_count=None)):
            d=native_priced_sell_gap_partition(bad)
            self.assertNotEqual("VERIFIED",d["state"])
            self.assertEqual((None,None,None,None),(d["total"],d["today"],d["historical"],d["undated"]))

    def test_actual_close_caller_uses_original_reconcile_result_and_separate_price_log(self):
        tree=ast.parse((ROOT/"trader/pb1_runner.py").read_text())
        calls=[node for node in ast.walk(tree) if isinstance(node,ast.Call) and isinstance(node.func,ast.Name) and node.func.id=="record_historical_result"]
        close=next(n for n in calls if "close_checks" in {k.arg for k in n.keywords})
        text=ast.unparse(close)
        self.assertIn("**reconcile_result",text)
        self.assertIn("CLOSE_SETTLEMENT_INCOMPLETE",text)
        self.assertIn("native_gap_scope=ALL_EPOCH",(ROOT/"trader/pb1_runner.py").read_text())


if __name__ == "__main__":
    unittest.main()
