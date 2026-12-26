"""Three legacy #486 original-amount shapes, sanitized isolated BUY fixtures."""
from dataclasses import replace
from decimal import Decimal
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.buy_ack_inbox import IsolatedBuyAckInbox
from trader.compact_core_v4.buy_preio_fence import IsolatedBuyPreIOFence
from trader.compact_core_v4.buy_settlement_inbox import IsolatedBuySettlementInbox
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementObservation, SettlementConflict
from trader.settlement.schema import metadata,applications,evidence
import test_buy_cash_gate as fixture


class KRNativeBuyAmount(unittest.TestCase):
    setUp=fixture.BuyCashGateTest.setUp
    count=fixture.BuyCashGateTest.count
    def tearDown(self):
        metadata.drop_all(self.engine)
        fixture.BuyCashGateTest.tearDown(self)

    def setup_order(self,qty=9,amount=2108000,display="234222",limit=250000):
        metadata.drop_all(self.engine);metadata.create_all(self.engine)
        self.symbol="086280";self.odno="0000040226";self.qty=qty
        self.ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"PB1","new-cycle","BUY_ENTRY:ENTRY",self.scope.trading_date)
        with self.engine.begin() as c:
            c.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=self.symbol,snapshot_id="snap",holding=0,orderable=0,uncertain=False))
            c.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,owner="PB1",lifecycle="new-cycle",symbol=self.symbol))
            c.execute(self.buy.cash.update().where(self.buy.cash.c.market=="KR").values(spendable_micros=10_000_000_000_000))
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.buy.reserve_initial_buy(scope=self.scope,
            identity=self.ident,symbol=self.symbol,attempt_id="a",client_order_key="key-a",qty=qty,
            limit_price=Decimal(limit),fee_buffer=Decimal(1),currency="KRW",writer_term=1,cash_snapshot_id="cash",
            custody_snapshot_id="snap",verified_fresh_cash=True,verified_entry_authorized=True).status)
        f=IsolatedBuyPreIOFence(self.buy)
        p=f.arm(scope=self.scope,identity=self.ident,symbol=self.symbol,attempt_id="a",writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id="cash",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        self.assertIsNotNone(p)
        self.t=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",f.dispatch_fake(p,self.t,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",IsolatedBuyAckInbox(self.buy).bind_ack(identity=self.ident,
            symbol=self.symbol,attempt_id="a",client_key="key-a",broker_order_no=self.odno,exchange="KRX",proof_digest="fixture",authoritative_ack=True))
        self.inbox=IsolatedBuySettlementInbox(self.buy)
        self.raw={"pdno":self.symbol,"sll_buy_dvsn_cd":"02","ord_qty":str(qty),"tot_ccld_qty":str(qty),
            "tot_ccld_amt":str(amount),"avg_prvs":display,"odno":self.odno,"ord_dt":self.scope.trading_date.strftime("%Y%m%d"),
            "ord_tmd":"100000","market":"J"}
        from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
        self.book=NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,
            "kis_authenticated_order_book",True,True,"fixture-query",1,(self.raw,),raw_rows_digest((self.raw,)))

    def receive(self,book=None,**kw):
        from trader.compact_core_v4.kr_buy_native_amount import receive_native_kr_buy
        return receive_native_kr_buy(self.inbox,**(dict(identity=self.ident,symbol=self.symbol,attempt_id="a",
            client_key="key-a",broker_order_no=self.odno,requested_qty=self.qty,book=book or self.book)|kw))

    def alter(self,**kw):
        row=self.raw|kw
        return replace(self.book,rows=(row,),rows_sha256=raw_rows_digest((row,)))

    def snapshot(self):
        with self.engine.connect() as c:
            a=c.execute(sa.select(applications)).mappings().one_or_none()
            r=c.execute(sa.select(self.buy.reserved)).mappings().one()
            h=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol==self.symbol)).mappings().one()
            return (None if a is None else (a["applied_qty"],a["applied_notional"]),h["holding"],r["filled_cost_micros"])

    def legacy(self):
        return SettlementObservation("practice","KR",self.account,self.scope.epoch,"PB1","new-cycle","key-a",
            self.scope.trading_date,"KRX",self.odno,"BUY",self.qty,self.qty,"KIS_ORDER_CUMULATIVE_ACTUAL","legacy","KRW",Decimal(self.raw["avg_prvs"]))

    def case(self,qty,amount,display):
        self.setup_order(qty,amount,display)
        self.assertNotEqual(Decimal(amount),self.legacy().execution_price*qty)
        d=self.receive()
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.inbox=IsolatedBuySettlementInbox(self.buy)
        self.assertEqual("APPLIED",self.inbox.drain(d))
        for _ in range(5):
            self.assertEqual(d,self.receive());self.assertEqual("APPLIED",self.inbox.drain(d))
        self.assertEqual(((qty,Decimal(amount)),qty,amount*1_000_000),self.snapshot())
        self.assertEqual(1,self.count(evidence));self.assertEqual(1,self.count(self.g.receipts));self.assertEqual(["a"],self.t.requests)

    def test_9_share_exact(self):self.case(9,2108000,"234222")
    def test_19_share_exact(self):self.case(19,2629800,"138410")
    def test_34_share_exact(self):self.case(34,2386700,"70197")

    def test_partial_then_full_exact_delta(self):
        self.setup_order()
        self.assertEqual("APPLIED",self.inbox.drain(self.receive(self.alter(tot_ccld_qty="4",tot_ccld_amt="920001",avg_prvs="230000"))))
        self.assertEqual(((4,Decimal(920001)),4,920001_000000),self.snapshot())
        self.assertEqual("APPLIED",self.inbox.drain(self.receive()))
        self.assertEqual(((9,Decimal(2108000)),9,2108000_000000),self.snapshot())

    def test_missing_or_wrong_source_does_not_apply(self):
        self.setup_order()
        for b in (self.alter(sll_buy_dvsn_cd="01"),self.alter(tot_ccld_amt="2108000.5"),self.alter(avg_prvs="230000"),
            self.alter(pdno="000001"),self.alter(trade_id="individual"),self.alter(ord_dt="20261223"),
            replace(self.book,complete=False),replace(self.book,rows_sha256="bad"),
            replace(self.book,rows=(self.raw,self.raw),rows_sha256=raw_rows_digest((self.raw,self.raw)))):
            with self.assertRaises(SettlementConflict):self.receive(b)
        self.assertEqual((None,0,0),self.snapshot());self.assertEqual(0,self.count(self.g.receipts))

    def test_legacy_already_received_not_reclassified(self):
        self.setup_order()
        self.inbox.receive(identity=self.ident,symbol=self.symbol,attempt_id="a",observation=self.legacy(),authoritative_fill=True)
        with self.assertRaises(SettlementConflict):self.receive()
        self.assertEqual((None,0,0),self.snapshot());self.assertEqual(1,self.count(self.g.receipts))

    def test_exact_then_legacy_never_mixed(self):
        self.setup_order();self.receive()
        with self.assertRaises(SettlementConflict):
            self.inbox.receive(identity=self.ident,symbol=self.symbol,attempt_id="a",observation=self.legacy(),authoritative_fill=True)
        self.assertEqual(1,self.count(self.g.receipts))

    def test_exact_delta_respects_limit(self):
        self.setup_order(qty=3,amount=57,display="19",limit=20)
        self.inbox.drain(self.receive(self.alter(tot_ccld_qty="1",tot_ccld_amt="10",avg_prvs="10")))
        d=self.receive()
        with self.assertRaisesRegex(SettlementConflict,"BUY_FILL_DELTA_CONFLICT"):self.inbox.drain(d)
        self.assertEqual(((1,Decimal(10)),1,10_000_000),self.snapshot())

    def test_one_won_conflict_no_economic_rewrite(self):
        self.setup_order()
        self.inbox.drain(self.receive())
        before=self.snapshot()
        d=self.receive(self.alter(tot_ccld_amt="2108001"))
        with self.assertRaisesRegex(SettlementConflict,"CONFLICTING_CONFIRMED_EXECUTION_PRICE"):
            self.inbox.drain(d)
        self.assertEqual(before,self.snapshot());self.assertEqual(1,self.count(evidence))

    def test_missing_ack_or_wrong_cycle_no_receipt(self):
        self.setup_order()
        with self.assertRaises(SettlementConflict):self.receive(identity=replace(self.ident,lifecycle_id="different"))
        with self.engine.begin() as c:c.execute(self.g.ack_bindings.delete())
        with self.assertRaises(SettlementConflict):self.receive()
        self.assertEqual(0,self.count(self.g.receipts));self.assertEqual((None,0,0),self.snapshot())
