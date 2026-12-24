import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from decimal import Decimal
import sqlalchemy as sa
from trader.compact_core_v4.buy_settlement_inbox import IsolatedBuySettlementInbox
from trader.compact_core_v4.buy_ack_inbox import IsolatedBuyAckInbox
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.compact_core_v4.decision_events import Scope
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementConflict,SettlementObservation
from trader.settlement.schema import metadata as settlement_md, applications,evidence
import test_buy_ack_inbox as fixture


class BuySettlementInboxTest(unittest.TestCase):
    setUp=fixture.BuyAckInboxTest.setUp
    count=fixture.BuyAckInboxTest.count
    reserve_buy=fixture.BuyAckInboxTest.reserve_buy
    arm=fixture.BuyAckInboxTest.arm
    dispatch=fixture.BuyAckInboxTest.dispatch
    ready=fixture.BuyAckInboxTest.ready
    ack=fixture.BuyAckInboxTest.ack
    def tearDown(self):
        settlement_md.drop_all(self.engine)
        fixture.BuyAckInboxTest.tearDown(self)
    def setup_order(self,market="KR"):
        settlement_md.drop_all(self.engine);settlement_md.create_all(self.engine)
        self.ready(market);self.ack(market)
        self.market=market;self.inbox=IsolatedBuySettlementInbox(self.buy)
        self.ident=SemanticActionIdentity("practice",self.account,market,self.scope.epoch,"PB1" if market=="KR" else "US_STANDARD","newA","BUY_ENTRY:ENTRY" if market=="KR" else "ENTRY",self.scope.trading_date)
    def obs(self,total,price="19",**changes):
        return replace(SettlementObservation("practice",self.market,self.account,self.scope.epoch,self.ident.strategy_owner,self.ident.lifecycle_id,"key-a",self.scope.trading_date,"KRX" if self.market=="KR" else "NASD","original","BUY",3,total,"KIS_ORDER_CUMULATIVE_ACTUAL",f"proof-{total}","KRW" if self.market=="KR" else "USD",Decimal(price)),**changes)
    def receive(self,obs):
        return self.inbox.receive(identity=self.ident,symbol="A",attempt_id="a",observation=obs,authoritative_fill=True)
    def state(self):
        with self.engine.connect() as c:
            holding=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market==self.market,self.g.custody.c.symbol=="A")).mappings().one()
            cash=c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market==self.market)).mappings().one()
            r=c.execute(sa.select(self.buy.reserved)).mappings().one()
            return holding,cash,r
    def test_kr_partial_restart_full_exact_quantity_and_cash_hold(self):
        self.setup_order();d=self.receive(self.obs(1,"19"));self.assertEqual("APPLIED",self.inbox.drain(d));self.assertEqual(1,self.state()[0]["holding"])
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.inbox=IsolatedBuySettlementInbox(self.buy)
        self.assertEqual("APPLIED",self.inbox.drain(d));f=self.receive(self.obs(3,"19"));self.assertEqual("APPLIED",self.inbox.drain(f));self.assertEqual("APPLIED",self.inbox.drain(f))
        h,c,r=self.state();self.assertEqual((3,0,2),(h["holding"],h["orderable"],h["revision"]));self.assertTrue(h["uncertain"]);self.assertTrue(c["uncertain"]);self.assertEqual(2,c["revision"]);self.assertEqual((3,57_000_000,False),(r["filled_qty"],r["filled_cost_micros"],r["terminal"]));self.assertEqual(61_000_000,r["reserved_micros"])
        self.assertEqual("CASH_UNPROVEN",self.reserve_buy("b","B"))
        with self.engine.connect() as conn:a=conn.execute(sa.select(applications)).mappings().one()
        self.assertEqual((3,Decimal(57)),(a["applied_qty"],a["applied_notional"]));self.assertEqual(2,self.count(evidence))
    def test_us_exact_cumulative_notional_and_same_quantity_witness(self):
        self.setup_order("US");self.inbox.drain(self.receive(self.obs(1,"19.50")))
        self.inbox.drain(self.receive(self.obs(3,"19.60")))
        self.inbox.drain(self.receive(self.obs(3,"19.60",evidence_digest="new-confirmation")))
        h,c,r=self.state();self.assertEqual((3,58_800_000,2),(h["holding"],r["filled_cost_micros"],c["revision"]))
    def test_rollback_before_cash_write_then_replay(self):
        self.setup_order();d=self.receive(self.obs(1))
        @sa.event.listens_for(self.engine,"before_cursor_execute")
        def fail(c,cursor,s,parameters,context,executemany):
            if s.startswith("UPDATE cc_v4_iso_buy_cash SET"):raise RuntimeError("simulated cash DB write failure")
        try:
            with self.assertRaises(RuntimeError):self.inbox.drain(d)
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
        h,c,r=self.state();self.assertEqual((0,0,False),(h["holding"],r["filled_qty"],c["uncertain"]));self.assertEqual(0,self.count(applications));self.assertEqual(0,self.count(evidence))
        self.assertEqual("APPLIED",self.inbox.drain(d));self.assertEqual(1,self.state()[0]["holding"])
    def test_commit_before_receipt_ack_only_applies_once(self):
        self.setup_order();d=self.receive(self.obs(1))
        @sa.event.listens_for(self.engine,"before_cursor_execute")
        def fail(c,cursor,s,parameters,context,executemany):
            if s.startswith("UPDATE cc_v4_iso_fill_receipt"):raise RuntimeError("simulated receipt interruption")
        try:
            with self.assertRaises(RuntimeError):self.inbox.drain(d)
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
        self.assertEqual(1,self.state()[0]["holding"]);self.assertEqual("APPLIED",self.inbox.drain(d));self.assertEqual(1,self.state()[0]["holding"])
        self.assertEqual(1,self.count(evidence))
    def test_wrong_side_or_original_or_unverified_price_no_fill(self):
        self.setup_order()
        for obs in (self.obs(1,side="SELL"),self.obs(1,broker_order_no="other"),self.obs(1,"20.01"),self.obs(1,"19.1234567")):
            with self.assertRaises(SettlementConflict):self.receive(obs)
        self.assertEqual(0,self.count(self.g.receipts))
        d=self.receive(self.obs(1))
        with self.assertRaises(SettlementConflict):IsolatedSettlementInbox(self.g).drain(d)
        self.assertEqual(0,self.state()[0]["holding"])
    def test_cumulative_average_cannot_hide_incremental_price_above_limit(self):
        self.setup_order();self.inbox.drain(self.receive(self.obs(1,"10")))
        # 3 * 19 = 57 is under total limit 60, but remaining 2 cost 47 > 40.
        d=self.receive(self.obs(3,"19"))
        with self.assertRaises(SettlementConflict):self.inbox.drain(d)
        self.assertEqual((1,10_000_000),(self.state()[0]["holding"],self.state()[2]["filled_cost_micros"]))
    def test_exact_fractional_kr_average_and_concurrent_duplicate_receipts(self):
        self.setup_order();d=self.receive(self.obs(2,"19.5"))
        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual(["APPLIED","APPLIED"],list(pool.map(lambda _:self.inbox.drain(d),range(2))))
        h,c,r=self.state();self.assertEqual((2,39_000_000,1),(h["holding"],r["filled_cost_micros"],c["revision"]))
        self.assertEqual(1,self.count(evidence))
        self.assertEqual("APPLIED",self.inbox.drain(self.receive(self.obs(3,"19"))))
        self.assertEqual(57_000_000,self.state()[2]["filled_cost_micros"])
