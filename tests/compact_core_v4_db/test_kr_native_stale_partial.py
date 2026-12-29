"""Replay the late partial-cumulative shape from KR incident with synthetic data."""
from datetime import date
from decimal import Decimal
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest,receive_native_kr_sell
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.settlement.core import SettlementConflict
from trader.settlement.schema import metadata,applications,evidence
import test_settlement_inbox as fixture


class KRNativeStalePartial(unittest.TestCase):
    setUp=fixture.SettlementInboxContract.setUp
    tearDown=fixture.SettlementInboxContract.tearDown
    identity=fixture.SettlementInboxContract.identity
    reserve=fixture.SettlementInboxContract.reserve
    count=fixture.SettlementInboxContract.count

    def ready(self):
        metadata.drop_all(self.engine);metadata.create_all(self.engine)
        self.scope=Scope("KR",self.scope.account,date(2026,12,24),self.scope.epoch)
        self.ident=self.identity(action="SELL:EXIT_DAY:FULL_EXIT")
        with self.engine.begin() as c:
            c.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol="000001",snapshot_id="snap",holding=80,orderable=80,uncertain=False))
            c.execute(self.g.binding.update().where(self.g.binding.c.market=="KR",self.g.binding.c.owner=="PB1",self.g.binding.c.lifecycle=="life1").values(symbol="000001"))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("a",ident=self.ident,symbol="000001",qty=80))
        self.inbox=IsolatedSettlementInbox(self.g)
        self.odno="0000000012"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.inbox.bind_ack(identity=self.ident,symbol="000001",attempt_id="a",client_key="key-a",broker_order_no=self.odno,exchange="KRX",proof_digest="fixture-ack",authoritative_ack=True))

    def receive(self,qty,gross):
        row={"pdno":"000001","sll_buy_dvsn_cd":"01","ord_qty":"80","tot_ccld_qty":str(qty),
             "tot_ccld_amt":str(gross),"avg_prvs":str(round(Decimal(gross)/qty)),
             "odno":self.odno,"ord_dt":"20261224","ord_tmd":"100000",
             "market":"J","cncl_yn":"N"}
        book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,
            "kis_authenticated_order_book",True,True,"synthetic-query",1,(row,),raw_rows_digest((row,)))
        return receive_native_kr_sell(self.inbox,identity=self.ident,symbol="000001",attempt_id="a",client_key="key-a",
            broker_order_no=self.odno,requested_qty=80,book=book)

    def snapshot(self):
        with self.engine.connect() as c:
            a=c.execute(sa.select(applications)).mappings().one()
            r=c.execute(sa.select(self.g.reservations).where(self.g.reservations.c.attempt_id=="a")).mappings().one()
            h=c.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="000001")).scalar_one()
        return a["applied_qty"],a["applied_notional"],r["filled"],r["terminal"],h

    def test_exact_previously_applied_partial_replayed_after_full_restart(self):
        self.ready()
        p=self.receive(72,1800010);self.assertEqual("APPLIED",self.inbox.drain(p))
        full=self.receive(80,2000030);self.assertEqual("APPLIED",self.inbox.drain(full))
        self.inbox=IsolatedSettlementInbox(self.g)
        for _ in range(5):
            self.assertEqual(p,self.receive(72,1800010))
            self.assertEqual("APPLIED",self.inbox.drain(p))
            self.assertEqual(full,self.receive(80,2000030))
            self.assertEqual("APPLIED",self.inbox.drain(full))
        self.assertEqual((80,Decimal(2000030),80,True,0),self.snapshot())
        self.assertEqual(2,self.count(evidence))
        self.assertEqual(2,self.count(self.g.receipts))

    def test_exact_current_partial_replays_are_read_only_and_bounded(self):
        self.ready()
        p=self.receive(72,1800010);self.assertEqual("APPLIED",self.inbox.drain(p))
        statements=[]
        def trace(conn,cursor,statement,parameters,context,executemany):
            statements.append(statement.lstrip().split(None,1)[0].upper())
        sa.event.listen(self.engine,"before_cursor_execute",trace)
        try:
            for _ in range(10):
                self.assertEqual(p,self.receive(72,1800010))
                self.assertEqual("APPLIED",self.inbox.drain(p))
        finally:sa.event.remove(self.engine,"before_cursor_execute",trace)
        self.assertEqual(["SELECT"]*20,statements)
        self.assertEqual((72,Decimal(1800010),72,False,8),self.snapshot())
        self.assertEqual(1,self.count(evidence))
        self.assertEqual(1,self.count(self.g.receipts))
        self.assertEqual("APPLIED",self.inbox.drain(self.receive(80,2000030)))
        self.assertEqual((80,Decimal(2000030),80,True,0),self.snapshot())

    def test_corrupt_current_watermark_cannot_take_read_only_path(self):
        from unittest.mock import patch
        self.ready()
        p=self.receive(72,1800010);self.assertEqual("APPLIED",self.inbox.drain(p))
        with self.engine.begin() as c:
            c.execute(applications.update().values(last_evidence_id="unproven-current"))
        with patch.object(self.inbox,"_locked_scope",wraps=self.inbox._locked_scope) as locked:
            self.assertEqual(p,self.receive(72,1800010))
            self.assertTrue(locked.called)
        self.assertEqual((72,Decimal(1800010),72,False,8),self.snapshot())
        self.assertEqual(1,self.count(evidence))

    def test_unseen_regressive_partial_remains_unresolved_without_economic_mutation(self):
        self.ready()
        full=self.receive(80,2000030);self.assertEqual("APPLIED",self.inbox.drain(full))
        self.inbox=IsolatedSettlementInbox(self.g)
        partial=self.receive(72,1800010)
        for _ in range(2):
            with self.assertRaisesRegex(SettlementConflict,"CUMULATIVE_QUANTITY_REGRESSION"):
                self.inbox.drain(partial)
            self.assertEqual((80,Decimal(2000030),80,True,0),self.snapshot())
        self.assertEqual(1,self.count(evidence))
        with self.engine.connect() as c:
            status=c.execute(sa.select(self.g.receipts.c.state).where(self.g.receipts.c.digest==partial)).scalar_one()
        self.assertEqual("PENDING",status)
        self.assertEqual("APPLIED",self.inbox.drain(full))
        # A conflict in this symbol cannot block an unrelated symbol.
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("other",ident=self.identity(life="life3"),symbol="B",qty=1))
