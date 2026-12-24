import unittest
from datetime import date, datetime, timezone
from decimal import Decimal
from unittest.mock import patch
from trader.compact_core_v4.decision_events import Scope,DecisionEvent,DecisionWorkset,EventKind
from trader.compact_core_v4.decision_inputs import bind_quote
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.us_runner_protection import evaluate_us_runner_protection
from trader.us.entry_exit_contract import build_us_entry_exit_contract
from trader.us.pb1.swing_runner_exit_v3 import evaluate_v3_runner

class USRunnerParity(unittest.TestCase):
    def setUp(self):
        self.scope=Scope("US","fake",date(2026,12,23),"epoch")
        with patch.dict("os.environ",{"US_SWING_EXIT_MODE":"V3_ACTIVE_PRACTICE","US_SWING_V3_DEPLOY_APPROVED":"1","KIS_ENV":"practice"}):
            self.contract=build_us_entry_exit_contract(dict(symbol="TMO",strategy_owner="US_STANDARD",position_action="NEW_POSITION_BUY"))
        self.position=dict(symbol="TMO",strategy_owner="US_STANDARD",position_cycle_id="cycle",position_lifecycle_id="life",portfolio_epoch_id="portfolio",trading_epoch_id="epoch",qty=10,orderable_qty=10,entry_price=100.0,entry_exit_contract=self.contract)
        self.evidence=dict(scope=self.scope,symbol="TMO",position_cycle_id="cycle",position_lifecycle_id="life",portfolio_epoch_id="portfolio",contract_sha=self.contract["sha256"],verified_original_snapshot=True,verified_high=120.0,high_verified=True,trend_state="HEALTHY",trend_verified=True,atr_evidence={"valid":True,"atr14":2.0},partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED")
    def call(self,mark=114.0,*,position=None,evidence=None):
        p=self.position if position is None else position
        e=self.evidence if evidence is None else evidence
        proof=verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,"TMO",p["qty"],p["orderable_qty"]),),ledger_rows=(OwnershipWitness(self.scope,"TMO","US_STANDARD","cycle",p["qty"]),),broker_snapshot_complete=True,ledger_scope_verified=True)
        t=datetime(2026,12,23,15,tzinfo=timezone.utc)
        event=DecisionEvent(self.scope,"TMO",EventKind.QUOTE,"fake-ws","g",1,t,t)
        q=QuoteSnapshot(event,Decimal(str(mark)),Decimal(str(mark)),Decimal(str(mark))+Decimal(".01"))
        work=DecisionWorkset(self.scope,frozenset({"TMO"}),frozenset(),frozenset())
        return evaluate_us_runner_protection(bind_quote(q,work)[0],holdings=proof,position=p,evidence=e,native_mark=mark,native_price_field="bid")
    def parity(self,mark=114.0,*,position=None,evidence=None):
        p=self.position if position is None else position
        e=self.evidence if evidence is None else evidence
        expected=evaluate_v3_runner(entry_price=p["entry_price"],verified_high=e["verified_high"],current_price=mark,holding_qty=p["qty"],orderable_qty=p["orderable_qty"],trend_state=e["trend_state"],trend_verified=e["trend_verified"],high_verified=e["high_verified"],atr_evidence=e["atr_evidence"],partial_stage_status=e["partial_stage_status"],final_stage_status=e["final_stage_status"],policy=self.contract["management"]["runner_exit"])
        actual=self.call(mark,position=p,evidence=e)
        self.assertEqual(expected,actual);return actual
    def test_native_partial(self):
        self.assertEqual(5,self.parity()["qty"])
    def test_native_final_after_completed_partial(self):
        e={**self.evidence,"partial_stage_status":"DONE","trend_state":"EXIT"}
        self.assertEqual(10,self.parity(evidence=e)["qty"])
    def test_active_partial_and_reserved_inventory_prevent_final(self):
        e={**self.evidence,"partial_stage_status":"ACK","trend_state":"EXIT"}
        self.assertEqual("HOLD",self.parity(evidence=e)["action"])
        e["partial_stage_status"]="DONE"
        self.assertEqual("HOLD",self.parity(position={**self.position,"orderable_qty":6},evidence=e)["action"])
    def test_unverified_hwm_no_signal(self):
        self.assertEqual("HOLD",self.parity(evidence={**self.evidence,"high_verified":False})["action"])
    def test_contract_tamper_and_wrong_lifecycle_rejected(self):
        with self.assertRaises(ValueError):self.call(evidence={**self.evidence,"position_lifecycle_id":"old"})
        with self.assertRaises(ValueError):self.call(position={**self.position,"entry_exit_contract":{**self.contract,"sha256":"invalid"}})
    def test_zero_orderable_and_unknown_stage(self):
        self.assertEqual("HOLD",self.parity(position={**self.position,"orderable_qty":0})["action"])
        self.assertEqual("HOLD",self.parity(evidence={**self.evidence,"final_stage_status":"UNKNOWN"})["action"])

if __name__=="__main__":unittest.main()
