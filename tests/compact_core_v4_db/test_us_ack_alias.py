"""Numeric original KIS order aliases must never bind two attempts."""
from concurrent.futures import ThreadPoolExecutor
import unittest
from dataclasses import replace
from decimal import Decimal
from trader.settlement.schema import metadata as settlement_md,applications
from trader.settlement.core import SettlementObservation
from trader.compact_core_v4.buy_settlement_inbox import IsolatedBuySettlementInbox
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementConflict
import test_buy_ack_inbox as fixture

class USAckAlias(unittest.TestCase):
    setUp=fixture.BuyAckInboxTest.setUp
    def tearDown(self):
        settlement_md.drop_all(self.engine)
        fixture.BuyAckInboxTest.tearDown(self)
    count=fixture.BuyAckInboxTest.count
    reserve_buy=fixture.BuyAckInboxTest.reserve_buy
    arm=fixture.BuyAckInboxTest.arm
    dispatch=fixture.BuyAckInboxTest.dispatch
    ready=fixture.BuyAckInboxTest.ready
    ack=fixture.BuyAckInboxTest.ack
    def prepare(self):
        self.ready("US")
        s=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        ident=SemanticActionIdentity("practice",self.account,"US",s.epoch,"US_STANDARD","sellB","SELL:TP1",s.trading_date)
        with self.engine.begin() as c:
            c.execute(self.g.custody.update().where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="B").values(holding=10,orderable=10))
            c.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=s.epoch,owner="US_STANDARD",lifecycle="sellB",symbol="B"))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.g.reserve_sell(scope=s,identity=ident,symbol="B",
            attempt_id="sell",client_order_key="sell-key",qty=1,writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True).status)
        self.sell_ident=ident
        self.sell=lambda number,exchange="NASD":IsolatedSettlementInbox(self.g).bind_ack(identity=ident,symbol="B",attempt_id="sell",
            client_key="sell-key",broker_order_no=number,exchange=exchange,proof_digest="sell-proof",authoritative_ack=True)
    def fenced(self):
        with self.engine.connect() as c:
            self.assertEqual({"A":True,"B":True},dict(c.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.uncertain).where(self.g.custody.c.market=="US")).all()))
        self.assertEqual(1,self.count(self.g.ack_bindings))
    def test_buy_then_sell_padded_original_number(self):
        self.prepare()
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.ack("US",broker_order_no="0000000123"))
        self.assertEqual("ACK_ORDER_ALREADY_BOUND_FENCED",self.sell("123"))
        self.fenced()
    def test_sell_then_buy_padded_original_number(self):
        self.prepare()
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.sell("123"))
        self.assertEqual("BUY_ACK_ORDER_ALREADY_BOUND_FENCED",self.ack("US",broker_order_no="0000000123"))
        self.fenced()
    def test_concurrent_alias_claims_single_winner(self):
        self.prepare()
        with ThreadPoolExecutor(max_workers=2) as pool:
            one=pool.submit(self.ack,"US",broker_order_no="0000000123")
            two=pool.submit(self.sell,"123")
            outcomes={one.result(),two.result()}
        self.assertTrue(outcomes in ({"BUY_ACK_BOUND_NO_DISPATCH","ACK_ORDER_ALREADY_BOUND_FENCED"},
            {"ACK_BOUND_NO_DISPATCH","BUY_ACK_ORDER_ALREADY_BOUND_FENCED"}),outcomes)
        self.fenced()
    def test_distinct_exchange_and_number_do_not_collide(self):
        self.prepare()
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.ack("US",broker_order_no="0000000123"))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.sell("123",exchange="NYSE"))
        self.assertEqual(2,self.count(self.g.ack_bindings))
    def test_exact_raw_replay_remains_idempotent(self):
        self.prepare()
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.ack("US",broker_order_no="0000000123"))
        self.assertEqual("BUY_ACK_ALREADY_BOUND",self.ack("US",broker_order_no="0000000123"))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.sell("124"))
        self.assertEqual("ACK_ALREADY_BOUND",self.sell("124"))
        self.assertEqual(2,self.count(self.g.ack_bindings))
    def test_legacy_alias_collision_cannot_hide_behind_exact_replay(self):
        self.prepare()
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.ack("US",broker_order_no="0000000123"))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.sell("124"))
        with self.engine.begin() as c:
            c.execute(self.g.ack_bindings.update().where(self.g.ack_bindings.c.attempt_id=="sell").values(broker_order_no="123"))
        self.assertEqual("BUY_ACK_ORDER_ALREADY_BOUND_FENCED",self.ack("US",broker_order_no="0000000123"))
        self.assertEqual("ACK_ORDER_ALREADY_BOUND_FENCED",self.sell("123"))
        with self.engine.connect() as c:
            self.assertEqual({"A":True,"B":True},dict(c.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.uncertain).where(self.g.custody.c.market=="US")).all()))
        self.assertEqual(2,self.count(self.g.ack_bindings)) # no deletion or rewriting

    def test_buy_receipt_numeric_original_alias(self):
        self.prepare()
        settlement_md.create_all(self.engine)
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.ack("US",broker_order_no="0000000123"))
        buy=IsolatedBuySettlementInbox(self.buy)
        ident=SemanticActionIdentity("practice",self.account,"US",self.scope.epoch,"US_STANDARD","newA","ENTRY",self.scope.trading_date)
        obs=SettlementObservation("practice","US",self.account,self.scope.epoch,"US_STANDARD","newA","key-a",
            self.scope.trading_date,"NASD","123","BUY",3,1,"KIS_ORDER_CUMULATIVE_ACTUAL","proof1","USD",Decimal(19))
        def receive(o):return buy.receive(identity=ident,symbol="A",attempt_id="a",observation=o,authoritative_fill=True)
        for invalid in (replace(obs,broker_order_no="124"),replace(obs,exchange="NYSE"),replace(obs,requested_qty=4)):
            with self.assertRaises(SettlementConflict):receive(invalid)
        d=receive(obs);self.assertEqual("APPLIED",buy.drain(d))
        f=receive(replace(obs,broker_order_no="0000000123",cumulative_qty=3,evidence_digest="proof3"))
        self.assertEqual("APPLIED",buy.drain(f));self.assertEqual("APPLIED",buy.drain(f))
        a=receive(replace(obs,broker_order_no="000123",cumulative_qty=3,evidence_digest="proof3-repeat"))
        self.assertEqual("APPLIED",buy.drain(a))
        with self.engine.connect() as c:
            self.assertEqual((3,Decimal(57)),tuple(c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).one()))
            self.assertEqual(3,c.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="A")).scalar_one())
            self.assertEqual("0000000123",c.execute(sa.select(self.g.ack_bindings.c.broker_order_no)).scalar_one())
        self.assertEqual(1,self.count(applications))

    def test_economic_replay_rechecks_peer_alias_before_receipt_is_applied(self):
        self.prepare();settlement_md.create_all(self.engine)
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.ack("US",broker_order_no="0000000123"))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.sell("124"))
        buy=IsolatedBuySettlementInbox(self.buy)
        ident=SemanticActionIdentity("practice",self.account,"US",self.scope.epoch,"US_STANDARD","newA","ENTRY",self.scope.trading_date)
        obs=SettlementObservation("practice","US",self.account,self.scope.epoch,"US_STANDARD","newA","key-a",
            self.scope.trading_date,"NASD","0000000123","BUY",3,1,"KIS_ORDER_CUMULATIVE_ACTUAL","same-native-proof","USD",Decimal(19))
        def receive(o):return buy.receive(identity=ident,symbol="A",attempt_id="a",observation=o,authoritative_fill=True)
        d=receive(obs);self.assertEqual("APPLIED",buy.drain(d))
        pending=receive(replace(obs,broker_order_no="123"))
        self.assertNotEqual(d,pending)
        with self.engine.begin() as c:
            c.execute(self.g.ack_bindings.update().where(self.g.ack_bindings.c.attempt_id=="sell").values(broker_order_no="123"))
        with self.assertRaisesRegex(SettlementConflict,"US_ORIGINAL_ACK_ALIAS_CONFLICT"):buy.drain(pending)
        with self.engine.connect() as c:
            self.assertEqual("PENDING",c.execute(sa.select(self.g.receipts.c.state).where(self.g.receipts.c.digest==pending)).scalar_one())
            self.assertEqual((1,Decimal(19)),tuple(c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).one()))
        self.assertEqual(1,self.count(applications))

    def test_terminal_sell_fastpath_does_not_hide_legacy_peer_alias(self):
        self.prepare();settlement_md.create_all(self.engine)
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.ack("US",broker_order_no="0000000123"))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.sell("124"))
        inbox=IsolatedSettlementInbox(self.g)
        obs=SettlementObservation("practice","US",self.account,self.scope.epoch,"US_STANDARD","sellB","sell-key",
            self.scope.trading_date,"NASD","124","SELL",1,1,"KIS_ORDER_CUMULATIVE_ACTUAL","sell-proof","USD",Decimal(19))
        def receive():return inbox.receive(identity=self.sell_ident,symbol="B",attempt_id="sell",observation=obs,authoritative_fill=True)
        d=receive();self.assertEqual("APPLIED",inbox.drain(d));self.assertEqual(d,receive())
        with self.engine.begin() as c:
            c.execute(self.g.ack_bindings.update().where(self.g.ack_bindings.c.attempt_id=="a").values(broker_order_no="000124"))
        with self.assertRaisesRegex(SettlementConflict,"US_ORIGINAL_ACK_ALIAS_CONFLICT"):receive()
        with self.engine.connect() as c:
            self.assertEqual((1,Decimal(19)),tuple(c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).one()))
        self.assertEqual(1,self.count(applications))

    def test_pending_receipt_cannot_apply_after_legacy_alias_collision(self):
        self.prepare()
        settlement_md.create_all(self.engine)
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.ack("US",broker_order_no="0000000123"))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.sell("124"))
        buy=IsolatedBuySettlementInbox(self.buy)
        buy_ident=SemanticActionIdentity("practice",self.account,"US",self.scope.epoch,"US_STANDARD","newA","ENTRY",self.scope.trading_date)
        obs=SettlementObservation("practice","US",self.account,self.scope.epoch,"US_STANDARD","newA","key-a",
            self.scope.trading_date,"NASD","0000000123","BUY",3,1,"KIS_ORDER_CUMULATIVE_ACTUAL","fixture","USD",Decimal(19))
        d=buy.receive(identity=buy_ident,symbol="A",attempt_id="a",observation=obs,authoritative_fill=True)
        with self.engine.begin() as c:
            c.execute(self.g.ack_bindings.update().where(self.g.ack_bindings.c.attempt_id=="sell").values(broker_order_no="123"))
        with self.assertRaisesRegex(SettlementConflict,"US_ORIGINAL_ACK_ALIAS_CONFLICT"):
            buy.drain(d)
        sell_obs=SettlementObservation("practice","US",self.account,self.scope.epoch,"US_STANDARD","sellB","sell-key",
            self.scope.trading_date,"NASD","123","SELL",1,1,"KIS_ORDER_CUMULATIVE_ACTUAL","fixture-sell","USD",Decimal(19))
        with self.assertRaisesRegex(SettlementConflict,"US_ORIGINAL_ACK_ALIAS_CONFLICT"):
            IsolatedSettlementInbox(self.g).receive(identity=self.sell_ident,symbol="B",attempt_id="sell",observation=sell_obs,authoritative_fill=True)
        self.assertEqual(0,self.count(applications))
