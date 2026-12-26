from dataclasses import replace
from datetime import date
from decimal import Decimal
import unittest
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.kr_infinite_restart_policy import KRCompletedCycleWitness,propose_kr_restart
from trader.kr.infinite.config import InfiniteConfig
from trader.kr.infinite.models import State,Status,BrokerPosition,Action
from trader.kr.infinite.strategy import evaluate


class KRRestartPolicy(unittest.TestCase):
    def setUp(self):
        self.day=date(2026,12,28);self.exit=date(2026,12,24)
        self.scope=Scope("KR","test",self.day,"epoch")
        self.old=State(cycle_id="KRINF-20261201-01234567",cycle_start_date=date(2026,12,1),
            cycle_complete_date=self.exit,last_exit_date=self.exit,status=Status.COMPLETE,units_used=5,
            core_units_used=5,core_filled_notional=3574360,allocated_capital_krw=29701693,
            unit_krw=742542.325,last_buy_date=date(2026,12,18),last_buy_price=53000)
        self.w=KRCompletedCycleWitness(self.scope,self.old.cycle_id,self.exit,"portfolio","a"*64)
        self.args=dict(scope=self.scope,previous=self.old,state_proof=self.w,next_cycle="KRINF-20261228-abcdef01",
            equity=Decimal(100000000),config=InfiniteConfig(),market_state="KR_NORMAL",regime_quality="OK",
            holding=0,orderable=0,pending_buy=False,pending_sell=False,allow_entry=True)
    def propose(self,**changes):return propose_kr_restart(**(self.args|changes))
    def test_native_reset_keeps_previous_exit_date_and_does_not_inherit_economics(self):
        new=self.propose()
        self.assertEqual((Status.READY,0,Decimal(30000000),Decimal(750000),self.exit),
            (new.status,new.units_used,new.allocated_capital_krw,new.unit_krw,new.last_exit_date))
        self.assertEqual((0,0,None,None),(new.core_filled_notional,new.reserve_filled_notional,new.last_buy_date,new.cycle_complete_date))
        self.assertNotEqual(new.cycle_id,self.old.cycle_id)
        r=evaluate(config=self.args["config"],state=new,position=BrokerPosition(0,0,0,50000),
            trade_date=self.day,market_state="KR_NORMAL",orderable_cash=1000000,allow_entry=True,
            best_ask=50000,minutes_since_open=11)
        self.assertEqual((Action.BUY,15,"NEW_CYCLE_BUY"),(r.action,r.qty,r.reason))
    def test_same_day_or_incomplete_proof_and_blocked_regime_never_propose(self):
        for changes in (dict(previous=replace(self.old,status=Status.EXIT_PENDING)),
            dict(state_proof=replace(self.w,close_digest="bad")),
            dict(state_proof=replace(self.w,cycle="wrong")),
            dict(state_proof=replace(self.w,exit_day=self.day)),
            dict(next_cycle=self.old.cycle_id),dict(holding=1),dict(orderable=1),
            dict(pending_buy=True),dict(pending_sell=True),dict(allow_entry=False),
            dict(market_state="KR_DEFENSE_CRASH"),dict(regime_quality="BLOCKED"),
            dict(equity=Decimal("NaN"))):
            self.assertIsNone(self.propose(**changes),changes)
        self.assertIsNotNone(self.propose(market_state="KR_DEFENSE_RISK_OFF"))
        self.assertIsNone(self.propose(previous=replace(self.old,last_exit_date=self.day,cycle_complete_date=self.day),
            state_proof=replace(self.w,exit_day=self.day)))
