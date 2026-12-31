import unittest
from concurrent.futures import ThreadPoolExecutor
import sqlalchemy as sa
from trader.compact_core_v4.buy_ack_inbox import IsolatedBuyAckInbox
from trader.compact_core_v4.buy_preio_fence import IsolatedBuyPreIOFence
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.compact_core_v4.decision_events import Scope
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementConflict
import test_buy_preio_fence as fixture
import test_reservation_gateway as sell_fixture


class BuyAckInboxTest(unittest.TestCase):
    setUp=fixture.BuyPreIOFenceTest.setUp
    tearDown=fixture.BuyPreIOFenceTest.tearDown
    count=fixture.BuyPreIOFenceTest.count
    reserve_buy=fixture.BuyPreIOFenceTest.reserve_buy
    arm=fixture.BuyPreIOFenceTest.arm
    dispatch=fixture.BuyPreIOFenceTest.dispatch
    ready=fixture.BuyPreIOFenceTest.ready
    def ack(self,market="KR",**changes):
        s=Scope(market,self.scope.account,self.scope.trading_date,self.scope.epoch)
        ident=SemanticActionIdentity("practice",self.account,market,s.epoch,"PB1" if market=="KR" else "US_STANDARD","newA","BUY_ENTRY:ENTRY" if market=="KR" else "ENTRY",s.trading_date)
        args=dict(identity=ident,symbol="A",attempt_id="a",client_key="key-a",broker_order_no="original",exchange="KRX" if market=="KR" else "NASD",proof_digest="original-proof",authoritative_ack=True)|changes
        return IsolatedBuyAckInbox(self.buy).bind_ack(**args)
    def test_kr_original_ack_after_lost_response_restart_exactly_once(self):
        fence,p=self.ready();t=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.dispatch(fence,p,t));self.engine.dispose()
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.ack());self.assertEqual("BUY_ACK_ALREADY_BOUND",self.ack())
        self.assertEqual(["a"],t.requests);self.assertEqual(1,self.count(self.g.ack_bindings))
        with self.engine.connect() as c:self.assertEqual("ACKED",c.execute(sa.select(self.g.attempts.c.attempt_state)).scalar_one())
        self.assertIsNone(self.arm(IsolatedBuyPreIOFence(self.buy)))
    def test_us_concurrent_exact_ack_after_possible_send(self):
        self.ready("US")
        with ThreadPoolExecutor(max_workers=2) as pool:results=list(pool.map(lambda _:self.ack("US"),range(2)))
        self.assertCountEqual(["BUY_ACK_BOUND_NO_DISPATCH","BUY_ACK_ALREADY_BOUND"],results)
        self.assertEqual(1,self.count(self.g.ack_bindings))
    def test_unarmed_or_wrong_proof_never_binds(self):
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy())
        with self.assertRaises(SettlementConflict):self.ack()
        self.arm(IsolatedBuyPreIOFence(self.buy))
        for change in (dict(authoritative_ack=False),dict(client_key="other"),dict(symbol="B")):
            with self.assertRaises(SettlementConflict):self.ack(**change)
        self.assertEqual(0,self.count(self.g.ack_bindings))
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.ack())
    def test_changed_original_ack_fences_custody_and_keeps_cash(self):
        self.ready();self.ack()
        self.assertEqual("BUY_ACK_IDENTITY_CONFLICT_FENCED",self.ack(broker_order_no="other"))
        with self.engine.connect() as c:
            row=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="A")).mappings().one()
            reserve=c.execute(sa.select(self.buy.reserved)).mappings().one()
        self.assertTrue(row["uncertain"]);self.assertFalse(reserve["terminal"])
    def sell_setup(self):
        with self.engine.begin() as c:c.execute(self.g.custody.update().where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="B").values(holding=10,orderable=10))
        ident=sell_fixture.ReservationGatewayContract.identity(self,life="life3")
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.g.reserve_sell(scope=self.scope,identity=ident,symbol="B",attempt_id="sell",client_order_key="sell-key",qty=1,writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True).status)
        return lambda: IsolatedSettlementInbox(self.g).bind_ack(identity=ident,symbol="B",attempt_id="sell",client_key="sell-key",broker_order_no="original",exchange="KRX",proof_digest="sell-proof",authoritative_ack=True)
    def check_both_fenced(self):
        self.assertEqual(1,self.count(self.g.ack_bindings))
        with self.engine.connect() as c:
            rows=c.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.uncertain).where(self.g.custody.c.market=="KR")).all()
        self.assertEqual({"A":True,"B":True},dict(rows))
    def test_buy_then_sell_same_broker_identity_fences_both(self):
        self.ready();sell=self.sell_setup();self.ack()
        self.assertEqual("ACK_ORDER_ALREADY_BOUND_FENCED",sell());self.check_both_fenced()
    def test_sell_then_buy_same_broker_identity_fences_both(self):
        self.ready();sell=self.sell_setup();self.assertEqual("ACK_BOUND_NO_DISPATCH",sell())
        self.assertEqual("BUY_ACK_ORDER_ALREADY_BOUND_FENCED",self.ack());self.check_both_fenced()
