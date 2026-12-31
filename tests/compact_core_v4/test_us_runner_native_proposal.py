"""Native V3 Runner parity and prior hard/soft protection precedence."""
from copy import deepcopy
from dataclasses import replace
from datetime import date,timedelta
import unittest
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.us_runner_native_proposal import USRunnerStageSnapshot,propose_us_runner,runner_identity
from trader.us.pb1.swing_runner_exit_v3 import evaluate_v3_runner
from tests.compact_core_v4.test_us_hard_stop_protection import fixture


def runner_inputs(scope,mark=104.5,high=110,trend="HEALTHY",partial="NOT_TRIGGERED",final="NOT_TRIGGERED",qty=10,orderable=10,symbol="TMO",cycle="cycle"):
    item,a=fixture(scope,mark=mark,qty=qty,orderable=orderable,symbol=symbol,cycle=cycle)
    p=a["position"];e=a["evidence"];now=a["now"]
    life=dict(is_open=True,account_id=scope.account,strategy_owner="US_STANDARD",trading_epoch_id=scope.epoch,
        portfolio_epoch_id=p["portfolio_epoch_id"],position_cycle_id=p["position_cycle_id"],
        lifecycle_id=p["position_lifecycle_id"],high_watermark=high,
        high_watermark_source="us_position_risk_state",high_watermark_at=(now-timedelta(seconds=2)).isoformat())
    t=dict(lifecycle_id=p["position_lifecycle_id"],last_daily_update_trade_date=scope.trading_date.isoformat(),
        trend_data_quality="ok",daily_history_quality="OK",trend_state=trend)
    p["exchange"]="NASD";p["risk_state"]={"state":{"lifecycle":life,"trend":t}}
    e["verified_native_runner_risk_snapshot"]=True
    stage=USRunnerStageSnapshot(scope,p["symbol"],p["position_cycle_id"],p["position_lifecycle_id"],
        p["portfolio_epoch_id"],e["contract_sha"],partial,final,"a"*64)
    return item,a|{"stage":stage}


class RunnerNativeProposal(unittest.TestCase):
    def setUp(self):self.scope=Scope("US","fake",date(2026,12,24),"epoch")
    def test_same_native_criteria_and_quantity_grid(self):
        for mark in (100,104.5,106,108,112,120):
            for high in (110,120):
                for trend in ("HEALTHY","TRIM","EXIT"):
                    for qty,available in ((1,1),(10,10),(10,5),(10,0)):
                        for partial in ("NOT_TRIGGERED","DONE","ACTIVE_ORDER"):
                            item,a=runner_inputs(self.scope,mark,high,trend,partial,qty=qty,orderable=available)
                            d=propose_us_runner(item,**a)
                            expected=evaluate_v3_runner(entry_price=100,verified_high=high,current_price=mark,
                                holding_qty=qty,orderable_qty=available,trend_state=trend,trend_verified=True,
                                high_verified=True,atr_evidence={"valid":False},partial_stage_status=partial,
                                final_stage_status="NOT_TRIGGERED",policy=a["position"]["entry_exit_contract"]["management"]["runner_exit"])
                            if expected["action"]=="SELL":
                                self.assertEqual("US_RUNNER_PROPOSED",d.status)
                                self.assertEqual((expected["stage"],expected["qty"],expected["reason"]),
                                    (d.proof.stage,d.proof.qty,d.proof.reason))
                                self.assertEqual(a["position"]["entry_exit_contract"]["sha256"],d.proof.identity.action_instance)
                            else:self.assertIsNone(d.proof)
    def test_hard_soft_first_legacy_partial_and_stage_scope(self):
        for mark,expect in ((93,"US_RUNNER_HARD_STOP_PRECEDENCE"),(95,"US_RUNNER_SOFT_STOP_PRECEDENCE")):
            item,a=runner_inputs(self.scope,mark,120,"EXIT")
            self.assertEqual(expect,propose_us_runner(item,**a).status)
        item,a=runner_inputs(self.scope,105,120,"EXIT")
        self.assertEqual("US_RUNNER_PROPOSED",propose_us_runner(item,**a).status)
        for stage in (replace(a["stage"],native_lifecycle="other"),replace(a["stage"],portfolio_epoch="other"),
                      replace(a["stage"],contract_sha="f"*64),replace(a["stage"],scope=replace(self.scope,epoch="other"))):
            self.assertEqual("US_RUNNER_STAGE_UNPROVEN",propose_us_runner(item,**(a|{"stage":stage})).status)
        p=deepcopy(a["position"]);p["risk_state"]["state"]["trend"]["trend_trim_done"]=True
        self.assertEqual("US_RUNNER_LEGACY_PARTIAL_REQUIRES_REVIEW",propose_us_runner(item,**(a|{"position":p})).status)
        p=deepcopy(a["position"]);p["risk_state"]["state"]["lifecycle"]["is_open"]=False
        self.assertIsNone(propose_us_runner(item,**(a|{"position":p})).proof)
        self.assertIsNone(propose_us_runner(item,**(a|{"now":a["now"]+timedelta(seconds=6)})).proof)
        self.assertIsNone(propose_us_runner(item,**(a|{"evidence":a["evidence"]|{"verified_native_runner_risk_snapshot":False}})).proof)
    def test_latest_matching_hwm_and_current_trend_no_invented_atr(self):
        item,a=runner_inputs(self.scope,104.5,110)
        d=propose_us_runner(item,**a)
        self.assertEqual(("PROFIT_DEFENSE_PARTIAL",5),(d.proof.stage,d.proof.qty))
        p=deepcopy(a["position"])
        p.update(high_watermark=120,high_watermark_lifecycle_id=p["position_lifecycle_id"],
            high_watermark_source="us_position_risk_state",high_watermark_at=(a["now"]-timedelta(seconds=1)).isoformat())
        self.assertEqual("RUNNER_FINAL",propose_us_runner(item,**(a|{"position":p})).proof.stage)
        p["high_watermark_lifecycle_id"]="old"
        self.assertEqual("PROFIT_DEFENSE_PARTIAL",propose_us_runner(item,**(a|{"position":p})).proof.stage)
        item,a=runner_inputs(self.scope,108,110,"EXIT")
        self.assertEqual("RUNNER_FINAL",propose_us_runner(item,**a).proof.stage)
        p=deepcopy(a["position"]);p["risk_state"]["state"]["trend"]["last_daily_update_trade_date"]="2026-12-23"
        self.assertIsNone(propose_us_runner(item,**(a|{"position":p})).proof)
        self.assertIsNone(propose_us_runner(item,**(a|{"daily":{"valid":True,"atr14":.01}})).proof)
    def test_contract_scoped_action_is_stable_across_days_but_not_cycles(self):
        s=self.scope;sha="a"*64
        self.assertEqual(runner_identity(s,"c",sha,"RUNNER_FINAL").action_key,
            runner_identity(replace(s,trading_date=date(2026,12,28)),"c",sha,"RUNNER_FINAL").action_key)
        self.assertNotEqual(runner_identity(s,"c",sha,"RUNNER_FINAL").action_key,
            runner_identity(s,"new",sha,"RUNNER_FINAL").action_key)
