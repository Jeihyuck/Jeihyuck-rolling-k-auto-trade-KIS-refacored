from dataclasses import replace
from datetime import date
from decimal import Decimal
import unittest
import sqlalchemy as sa

import test_settlement_inbox as fixturemod
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest,receive_native_kr_sell
from trader.settlement.core import SettlementObservation,SettlementConflict,ExactKRCumulativeSellObservation,preview_decision
from trader.settlement.schema import metadata,applications,evidence


class NativeKRSellAmountContract(unittest.TestCase):
    setUp=fixturemod.SettlementInboxContract.setUp
    tearDown=fixturemod.SettlementInboxContract.tearDown
    identity=fixturemod.SettlementInboxContract.identity
    reserve=fixturemod.SettlementInboxContract.reserve
    count=fixturemod.SettlementInboxContract.count

    def make(self,ack=True):
        metadata.drop_all(self.engine);metadata.create_all(self.engine)
        self.scope=Scope("KR",self.scope.account,date(2026,10,22),self.scope.epoch)
        self.symbol="086280";self.odno="0000040226"
        self.ident=self.identity(life="original-cycle",action="SELL:EXIT_DAY:FULL_EXIT")
        with self.engine.begin() as c:
            c.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=self.symbol,snapshot_id="snap",holding=9,orderable=9,uncertain=False))
            c.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch="epoch",owner="PB1",lifecycle="original-cycle",symbol=self.symbol))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("a",ident=self.ident,symbol=self.symbol,qty=9))
        self.inbox=IsolatedSettlementInbox(self.g)
        if ack:
            self.assertEqual("ACK_BOUND_NO_DISPATCH",self.inbox.bind_ack(identity=self.ident,symbol=self.symbol,
                    attempt_id="a",client_key="key-a",broker_order_no=self.odno,exchange="KRX",proof_digest="ack",authoritative_ack=True))
        # The sanitized exact original regression from legacy #479.
        self.raw={"pdno":self.symbol,"sll_buy_dvsn_cd":"01","ord_qty":"9","tot_ccld_qty":"9",
            "tot_ccld_amt":"2108000","avg_prvs":"234222","odno":self.odno,"ord_dt":"20261022",
            "ord_tmd":"151810","ord_stat_cd":"FILLED","market":"J","cncl_yn":"N"}
        self.book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,
            "kis_authenticated_order_book",True,True,"fixture-query",1,(self.raw,),raw_rows_digest((self.raw,)))

    def receive(self,book=None,**kw):
        return receive_native_kr_sell(self.inbox,**(dict(identity=self.ident,symbol=self.symbol,attempt_id="a",
            client_key="key-a",broker_order_no=self.odno,requested_qty=9,book=book or self.book)|kw))

    def alter(self,**kw):
        row=self.raw|kw
        return replace(self.book,rows=(row,),rows_sha256=raw_rows_digest((row,)))

    def snapshot(self):
        with self.engine.connect() as c:
            app=c.execute(sa.select(applications)).mappings().one_or_none()
            holding=c.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol==self.symbol)).scalar_one()
            return (None if app is None else (app["applied_qty"],app["applied_notional"]),holding)

    def legacy(self,total=9):
        return SettlementObservation("practice","KR",self.account,"epoch","PB1","original-cycle","key-a",self.scope.trading_date,
                "KRX",self.odno,"SELL",9,total,"KIS_ORDER_CUMULATIVE_ACTUAL","legacy-priced","KRW",Decimal(234222))

    def test_original_rounded_display_exact_amount_and_restart_five_replays(self):
        self.make()
        self.assertEqual(Decimal(2107998),self.legacy().execution_price*9)
        digest=self.receive()
        # Restart between receipt persistence and economic projection.
        self.inbox=IsolatedSettlementInbox(self.g)
        self.assertEqual("APPLIED",self.inbox.drain(digest))
        self.assertEqual(((9,Decimal(2108000)),0),self.snapshot())
        for _ in range(5):
            self.assertEqual(digest,self.receive())
            self.assertEqual("APPLIED",self.inbox.drain(digest))
        self.assertEqual(((9,Decimal(2108000)),0),self.snapshot())
        self.assertEqual(1,self.count(evidence));self.assertEqual(1,self.count(self.g.receipts))
        with self.engine.connect() as c:
            row=c.execute(sa.select(self.g.receipts)).mappings().one()
            self.assertEqual("2108000",row["body"]["observation"]["cumulative_notional"])
            self.assertEqual("APPLIED",row["state"])

    def test_partial_then_final_exact_gross_delta(self):
        self.make()
        p=self.alter(tot_ccld_qty="4",tot_ccld_amt="920000",avg_prvs="230000")
        self.assertEqual("APPLIED",self.inbox.drain(self.receive(p)))
        self.assertEqual(((4,Decimal(920000)),5),self.snapshot())
        self.assertEqual("APPLIED",self.inbox.drain(self.receive()))
        self.assertEqual(((9,Decimal(2108000)),0),self.snapshot())
        self.assertEqual(2,self.count(evidence))

    def test_one_won_conflict_cannot_rewrite_exact_amount(self):
        self.make();self.inbox.drain(self.receive())
        before=self.snapshot()
        changed=self.receive(self.alter(tot_ccld_amt="2108001"))
        with self.assertRaisesRegex(SettlementConflict,"CONFLICTING_CONFIRMED_EXECUTION_PRICE"):
            self.inbox.drain(changed)
        self.assertEqual(before,self.snapshot());self.assertEqual(1,self.count(evidence))

    def test_fractional_or_wrong_original_never_records_receipt(self):
        self.make()
        for bad in (self.alter(tot_ccld_amt="2108000.5"),self.alter(tot_ccld_qty="8.5"),
                    self.alter(pdno="000001"),self.alter(ord_dt="20261021"),self.alter(sll_buy_dvsn_cd="02"),
                    self.alter(trade_id="individual"),self.alter(_stub=True),self.alter(avg_prvs="1"),
                    replace(self.book,complete=False),replace(self.book,account_scope="wrong"),
                    replace(self.book,rows_sha256="wrong"),replace(self.book,rows=(self.raw,self.raw),rows_sha256=raw_rows_digest((self.raw,self.raw)))):
            with self.assertRaises(SettlementConflict):self.receive(bad)
        self.assertEqual((None,9),self.snapshot());self.assertEqual(0,self.count(self.g.receipts))

    def test_original_cycle_not_new_cycle_and_missing_ack_stays_fenced(self):
        self.make(ack=False)
        with self.assertRaises(SettlementConflict):self.receive()
        self.assertEqual((None,9),self.snapshot())
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.inbox.bind_ack(identity=self.ident,symbol=self.symbol,
             attempt_id="a",client_key="key-a",broker_order_no=self.odno,exchange="KRX",proof_digest="ack",authoritative_ack=True))
        new=self.identity(life="new-cycle",action="SELL:EXIT_DAY:FULL_EXIT")
        with self.assertRaises(SettlementConflict):self.receive(identity=new)
        self.assertEqual(0,self.count(self.g.receipts));self.assertEqual((None,9),self.snapshot())

    def test_exact_and_legacy_price_receipts_never_mix(self):
        self.make();self.receive()
        with self.assertRaisesRegex(SettlementConflict,"MIXED_KR_NATIVE_ECONOMICS"):
            self.inbox.receive(identity=self.ident,symbol=self.symbol,attempt_id="a",observation=self.legacy(),authoritative_fill=True)
        self.assertEqual(1,self.count(self.g.receipts))

    def test_existing_legacy_receipt_does_not_get_reclassified(self):
        self.make();self.inbox.receive(identity=self.ident,symbol=self.symbol,attempt_id="a",observation=self.legacy(),authoritative_fill=True)
        with self.assertRaisesRegex(SettlementConflict,"MIXED_KR_NATIVE_ECONOMICS"):self.receive()
        self.assertEqual(1,self.count(self.g.receipts));self.assertEqual((None,9),self.snapshot())


    def test_exact_projection_delta_and_corrupt_prior_watermark(self):
        self.make()
        obs=ExactKRCumulativeSellObservation("practice","KR",self.account,"epoch","PB1","original-cycle","key-a",
             self.scope.trading_date,"KRX",self.odno,"SELL",9,9,"KIS_ORDER_CUMULATIVE_ACTUAL","exact","KRW",
             execution_price=Decimal(2108000)/9,cumulative_notional=Decimal(2108000))
        decision=preview_decision(obs,applied_qty=4,priced_qty=4,applied_notional=Decimal(920000),price_status="CONFIRMED")
        self.assertEqual((5,Decimal(1188000)),(decision.qty_delta,decision.notional_delta))
        for bad in (dict(applied_qty=4,priced_qty=3,applied_notional=Decimal(920000),price_status="CONFIRMED"),
                    dict(applied_qty=4,priced_qty=4,applied_notional=Decimal("920000.1"),price_status="CONFIRMED"),
                    dict(applied_qty=4,priced_qty=4,applied_notional=Decimal(920000),price_status="PRICE_PENDING")):
            with self.assertRaisesRegex(SettlementConflict,"EXACT_KR_SELL_NOTIONAL_WATERMARK_CONFLICT"):
                preview_decision(obs,**bad)

    def test_hundred_exact_native_replays_do_not_write_or_grow_original_receipt(self):
        self.make();digest=self.receive()
        self.assertEqual("APPLIED",self.inbox.drain(digest))
        from trader.compact_core_v4.settlement_inbox import _digest
        with self.engine.connect() as c:
            before=dict(c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==digest)).mappings().one())
        writes=[];queries=[]
        def trace(conn,cursor,statement,parameters,context,executemany):
            op=statement.lstrip().split(None,1)[0].upper()
            queries.append(op)
            if op in ("INSERT","UPDATE","DELETE"):writes.append(statement)
        from unittest.mock import patch
        sa.event.listen(self.engine,"before_cursor_execute",trace)
        try:
            with patch.object(self.inbox,"_exact_terminal_kr_pb1_replay",return_value=False):
                for _ in range(100):
                    self.assertEqual(digest,self.receive());self.assertEqual("APPLIED",self.inbox.drain(digest))
            baseline_calls=len(queries);baseline_writes=len(writes)
            queries.clear();writes.clear()
            for _ in range(100):
                self.assertEqual(digest,self.receive());self.assertEqual("APPLIED",self.inbox.drain(digest))
        finally:sa.event.remove(self.engine,"before_cursor_execute",trace)
        self.assertEqual([],writes)
        self.assertEqual(200,len(queries));self.assertGreater(baseline_calls,len(queries))
        with self.engine.connect() as c:
            after=dict(c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==digest)).mappings().one())
        self.assertEqual(before,after);self.assertEqual(digest,_digest(after["body"]))
        self.assertEqual(((9,Decimal(2108000)),0),self.snapshot())
        self.assertEqual((1,1),(self.count(self.g.receipts),self.count(evidence)))
        print(f"V4_EXACT_REPLAY_FIXTURE repeats=100 old_sql={baseline_calls} new_sql={len(queries)} old_lock_writes={baseline_writes} new_writes={len(writes)}")
