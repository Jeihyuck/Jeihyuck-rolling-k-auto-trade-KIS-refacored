from datetime import date,datetime,timezone
from decimal import Decimal
from dataclasses import replace
import unittest
from trader.kr.paper_stop36_policy import evaluate_kr_pb1_paper_stop36
from trader.compact_core_v4.decision_events import Scope,DecisionEvent,EventKind,DecisionWorkset
from trader.compact_core_v4.decision_inputs import bind_quote
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.kr_stop_protection import evaluate_kr_stop_protection

class KRStopAdapterContract(unittest.TestCase):
    def setUp(self):
        self.scope=Scope("KR","fake",date(2026,12,24),"epoch")
        self.at=datetime(2026,12,24,1,tzinfo=timezone.utc)
        self.work=DecisionWorkset(self.scope,frozenset({"053800"}),frozenset(),frozenset())
        self.position=dict(env="practice",strategy="pb1_pullback_close",exit_policy_family="SWING_STAGED_EXIT",code="053800",position_cycle_id="cycle",portfolio_epoch_id="portfolio",trading_epoch_id="epoch",avg_buy_price=100.0,stop_price_at_entry=92.0,orderable_qty=10,qty=10,position_meta={},entry_exit_plan_json={"exit_policy_family":"SWING_STAGED_EXIT","risk_plan":{"risk_R":8.0,"initial_stop":92.0}})
    def proof(self,p):
        return verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,"053800",p["qty"],p["orderable_qty"]),),ledger_rows=(OwnershipWitness(self.scope,"053800","PB1","cycle",p["qty"]),),broker_snapshot_complete=True,ledger_scope_verified=True)
    def item(self,mark,sequence):
        e=DecisionEvent(self.scope,"053800",EventKind.QUOTE,"fake-ws","g",sequence,self.at,self.at)
        q=QuoteSnapshot(e,Decimal(str(mark)),Decimal(str(mark)),Decimal(str(mark))+Decimal(".01"))
        return bind_quote(q,self.work)[0]
    def check(self,p,mark,tick,sequence):
        d=evaluate_kr_stop_protection(self.item(mark,sequence),holdings=self.proof(p),position=p,native_mark=mark,native_price_field="bid",native_tick_id=tick)
        native=evaluate_kr_pb1_paper_stop36(p,mark=mark,env="practice",strategy_owner="pb1_pullback_close",tick_id=tick)
        self.assertEqual(native,d.native);return d
    def test_repeated_price_events_do_not_become_two_strategy_ticks(self):
        p=self.position;d=self.check(p,96.9,"tick1",1);self.assertEqual(0,d.advisory_sell_qty)
        p["position_meta"].update(d.native.update_meta)
        d=self.check(p,96.8,"tick1",2);self.assertEqual(1,d.native.soft_breach_count);self.assertEqual(0,d.advisory_sell_qty)
        p["position_meta"].update(d.native.update_meta)
        d=self.check(p,96.8,"tick2",3);self.assertEqual(5,d.advisory_sell_qty)
        self.assertNotIn("kr_paper_stop36_soft_done",d.native.update_meta)
    def test_hard_stop_immediate_after_partial_fill(self):
        p={**self.position,"qty":5,"orderable_qty":5,"position_meta":{"kr_paper_stop36_cycle":"cycle","kr_paper_stop36_soft_done":True,"kr_paper_stop36_soft_done_cycle":"cycle"}}
        d=self.check(p,94.0,"tick3",3);self.assertTrue(d.native.hard_touched);self.assertEqual(5,d.advisory_sell_qty)
    def test_tighter_original_stop_unchanged(self):
        p={**self.position,"stop_price_at_entry":97.0};d=self.check(p,96.9,"tick1",1);self.assertTrue(d.native.hard_touched);self.assertEqual(97.0,d.native.effective_hard_stop)
    def test_zero_orderable_not_promoted_to_advisory_sale(self):
        p={**self.position,"orderable_qty":0};d=self.check(p,93.0,"tick1",1);self.assertEqual(0,d.advisory_sell_qty)
    def test_scope_or_price_equivalence_required(self):
        p=self.position
        for changes in ({"position":{**p,"trading_epoch_id":"other"}},{"native_mark":90.0},{"native_tick_id":""}):
            with self.subTest(changes=changes),self.assertRaises(ValueError):
                evaluate_kr_stop_protection(self.item(94,1),**(dict(holdings=self.proof(p),position=p,native_mark=94.0,native_price_field="bid",native_tick_id="tick")|changes))

if __name__ == "__main__":unittest.main()
