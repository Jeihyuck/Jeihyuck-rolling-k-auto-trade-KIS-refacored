from dataclasses import replace
from datetime import date, datetime, timezone
from decimal import Decimal
import os
from unittest.mock import patch
import unittest

from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract, calculate_next_tp_stage
from trader.compact_core_v4.decision_events import DecisionEvent, DecisionWorkset, EventKind, Scope
from trader.compact_core_v4.decision_inputs import bind_quote
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.kr_tp_protection import evaluate_kr_tp_protection


class NativeKRTPContract(unittest.TestCase):
    def setUp(self):
        self.scope=Scope("KR","practice:synthetic:01",date(2026,12,24),"epoch")
        at=datetime(2026,12,24,1,tzinfo=timezone.utc)
        event=DecisionEvent(self.scope,"005930",EventKind.QUOTE,"fake-ws","g1",1,at,at)
        self.quote=QuoteSnapshot(event,Decimal(109),Decimal(108),Decimal(110))
        self.work=DecisionWorkset(self.scope,frozenset({"005930"}),frozenset({"122630"}),frozenset())
        self.item=bind_quote(self.quote,self.work)[0]
        with patch.dict(os.environ,{"KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE","KIS_ENV":"practice"}):
            self.contract=build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=self.scope.account,trading_epoch_id=self.scope.epoch,position_cycle_id="cycle",runner_version="US_V2",code="005930")

    def check(self, **changes):
        args=dict(contract=self.contract,stage_states={},holding_qty=100,orderable_qty=100,verified_entry_price=100,native_decision_price=108,native_price_field="bid",unresolved_sell=False)|changes
        native_args={k:v for k,v in args.items() if k not in ("native_decision_price","native_price_field")}
        native=calculate_next_tp_stage(executable_price=args["native_decision_price"],**native_args)
        actual=evaluate_kr_tp_protection(self.item,scope=self.scope,position_cycle_id="cycle",authoritative_position=True,**args)
        self.assertEqual(native,actual);self.assertFalse(actual.order_authorized)
        return actual

    def test_native_stages_exact_25_18_11(self):
        states={};holding=100
        for stage,qty in (("TP1",25),("TP2",18),("TP3",11)):
            r=self.check(stage_states=states,holding_qty=holding,orderable_qty=holding)
            self.assertEqual((stage,qty),(r.stage,r.target_qty))
            self.assertEqual("ACTIVE_TP",r.action)
            states[stage]={"status":"FILLED","broker_fill_proven":True}
            holding-=qty
        self.assertEqual(46,holding)
        self.assertEqual("RUNNER",self.check(stage_states=states,holding_qty=holding,orderable_qty=holding).action)

    def test_historical_unresolved_and_ack_preserve_block(self):
        self.assertEqual("BLOCK",self.check(unresolved_sell=True).action)
        self.assertEqual("BLOCK",self.check(stage_states={"TP1":{"status":"ACK"}}).action)

    def test_canceled_stage_is_not_retry_without_proof(self):
        self.assertEqual("BLOCK",self.check(stage_states={"TP1":{"status":"CANCELLED"}}).action)

    def test_scope_cycle_contract_price_mismatch(self):
        common=dict(contract=self.contract,stage_states={},holding_qty=100,orderable_qty=100,verified_entry_price=100,native_decision_price=108,native_price_field="bid",unresolved_sell=False)
        for extra in ({"position_cycle_id":"new"},{"authoritative_position":False},{"native_decision_price":110},{"contract":{**self.contract,"code":"009999"}}):
            with self.subTest(extra=extra),self.assertRaises(ValueError):
                evaluate_kr_tp_protection(self.item,**(dict(scope=self.scope,position_cycle_id="cycle",authoritative_position=True)|common|extra))

    def test_exact_quote_fallback_is_advisory_only(self):
        self.assertEqual(25,self.check(native_price_field="last",native_decision_price=109).target_qty)
        self.assertEqual("HOLD",self.check(orderable_qty=0).action)

if __name__ == "__main__":
    unittest.main()
