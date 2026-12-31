"""Exact original order alias in isolated account close/cash evidence."""
from dataclasses import replace
from decimal import Decimal
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.close_order_review import FinalOrder, FinalOrderSnapshot
from trader.compact_core_v4.close_review import FinalBrokerSnapshot, FinalBrokerHolding
from trader.compact_core_v4.us_sell_cash_refresh import USSellCashProof
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.settlement.schema import applications
import test_us_session_runtime as fixtures


class USCloseNumericAlias(unittest.TestCase):
    setUp=fixtures.MandatoryProtectionRuntime.setUp
    tearDown=fixtures.MandatoryProtectionRuntime.tearDown
    count=fixtures.MandatoryProtectionRuntime.count
    start=fixtures.MandatoryProtectionRuntime.start
    reopen=fixtures.MandatoryProtectionRuntime.reopen
    put_hard=fixtures.MandatoryProtectionRuntime.put_hard

    def prepare(self, *, last="00000091", original="91"):
        self.start()
        claim,args,r=self.put_hard();ident=r["identity"]
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",
                         self.runtime.reserve_hard_stop(claim,**args,**r).status)
        permit=self.runtime.arm_sell(identity=ident,symbol="A",attempt_id="hard",writer_term=1,
                                     custody_snapshot_id="snap",verified_fresh_quote=True)
        self.fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(permit,self.fake,verified_fresh_quote=True))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",fixtures.ack(self.runtime,ident,"A","hard","hard-key","000091","SELL"))
        for qty,broker in ((1,"91"),(10,last)):
            obs=fixtures.receipt(ident,"hard-key",broker,"SELL",10,qty,"93")
            d=self.runtime.receipts.receive(identity=ident,symbol="A",attempt_id="hard",observation=obs,authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(
            symbol="A",expected_revision=2,previous_snapshot_id="snap",new_snapshot_id="after-A",
            broker_holding=0,broker_orderable=0,verified_fresh_custody=True))
        self.now=fixtures.at(13,0)
        self.broker=FinalBrokerSnapshot(self.us,self.now,"a"*64,True,True,"USD",Decimal("1029.10"),
                                         (FinalBrokerHolding("TQQQ",29,29),))
        self.orders=FinalOrderSnapshot(self.us,self.now,"b"*64,True,(
            FinalOrder("A","NASD",original,"SELL",10,10,0,0,Decimal(930)),))
        self.proof=USSellCashProof(self.us,"cash","sell-cash",2,1,self.orders,self.broker)

    def close(self, orders=None):
        return self.runtime.review_close(expected_holdings=frozenset({"A","TQQQ"}),day_exit_symbols=frozenset({"A"}),
                                        broker_snapshot=self.broker,original_orders=orders or self.orders)

    def test_exact_alias_terminal_cash_and_close_restart(self):
        self.prepare()
        self.assertEqual((),self.close().symbols)  # only cash verification is outstanding
        wrong=replace(self.orders,orders=(replace(self.orders.orders[0],notional=Decimal("929.99")),))
        self.assertEqual("SELL_CASH_ORIGINAL_ORDER_MISMATCH",self.runtime.refresh_sell_cash(replace(self.proof,original_orders=wrong)))
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_sell_cash(self.proof))
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.runtime=self.reopen()
        self.assertEqual("SELL_CASH_ALREADY_APPLIED",self.runtime.refresh_sell_cash(self.proof))
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",self.close().state)
        with self.engine.connect() as c:
            self.assertEqual((10,Decimal(930)),tuple(c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).one()))
            self.assertEqual("000091",c.execute(sa.select(self.g.ack_bindings.c.broker_order_no)).scalar_one())
        self.assertEqual(1,self.count(self.buy.sell_cash_refreshes));self.assertEqual(["hard"],self.fake.requests)

    def test_duplicate_alias_original_and_orphan_peer_do_not_clear(self):
        self.prepare(last="000091",original="000091")
        duplicate=replace(self.orders,orders=(self.orders.orders[0],replace(self.orders.orders[0],broker_order_no="91")))
        with self.engine.begin() as c:
            primary=dict(c.execute(sa.select(self.g.ack_bindings)).mappings().one())
            c.execute(self.g.ack_bindings.insert().values(**(primary|{"attempt_id":"legacy-peer",
                "broker_order_no":"91","client_key":"peer-key"})))
        self.assertEqual("SELL_CASH_ORIGINAL_ORDER_MISMATCH",self.runtime.refresh_sell_cash(self.proof))
        self.assertEqual(0,self.count(self.buy.sell_cash_refreshes))
        self.assertTrue(self.close().symbols)
        with self.engine.begin() as c:
            c.execute(self.g.ack_bindings.update().where(self.g.ack_bindings.c.attempt_id=="legacy-peer").values(exchange="NYSE"))
        self.assertEqual("SELL_CASH_ORIGINAL_EVIDENCE_UNPROVEN",self.runtime.refresh_sell_cash(replace(self.proof,original_orders=duplicate)))
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_sell_cash(self.proof))
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",self.close().state)
        self.assertEqual(["hard"],self.fake.requests)
