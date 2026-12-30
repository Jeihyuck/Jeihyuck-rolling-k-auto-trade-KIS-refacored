"""Shared account native sell evidence cannot become current after it expires."""
from dataclasses import replace
from datetime import timedelta,datetime,timezone
from decimal import Decimal
from unittest.mock import patch
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
from trader.compact_core_v4.us_sell_cash_refresh import KRSellCashProof,USSellCashProof
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4 import us_sell_cash_refresh as kernel
import test_kr_receipt_runtime as kr
import test_kr_infinite_protection as ki
import test_tqqq_native_exit_runtime as ui
import test_us_session_runtime as us

class ClockCases:
    def cash_row(self):
        with self.engine.connect() as c:
            return dict(c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market==self.market)).mappings().one())
    def fresh(self,proof):
        return replace(proof,original_orders=replace(proof.original_orders,observed_at=self.now),
                       broker_snapshot=replace(proof.broker_snapshot,observed_at=self.now))
    def custody(self,symbol,qty):
        with self.engine.connect() as c:
            row=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market==self.market,self.g.custody.c.symbol==symbol)).mappings().one()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.active.refresh_custody(symbol=symbol,
            expected_revision=row["revision"],previous_snapshot_id=row["snapshot_id"],new_snapshot_id="settled-"+symbol,
            broker_holding=qty,broker_orderable=qty,verified_fresh_custody=True))
    def exercise(self,proof):
        prior=self.cash_row();self.assertTrue(prior["uncertain"]);self.assertEqual(4,prior["revision"])
        for point in ("lock","compare","write"):
            proof=self.fresh(proof);advance=lambda: setattr(self,"now",self.now+timedelta(seconds=121))
            if point=="lock":
                orig=self.g._locked
                def delayed(c,table,key,field):
                    row=orig(c,table,key,field)
                    if table is self.buy.cash:advance()
                    return row
                with patch.object(self.g,"_locked",side_effect=delayed):
                    actual=self.active.refresh_sell_cash(proof)
            elif point=="compare":
                orig=kernel.compare_orders
                def delayed(*args,**kwargs):
                    orig(*args,**kwargs);advance()
                with patch.object(kernel,"compare_orders",side_effect=delayed):
                    actual=self.active.refresh_sell_cash(proof)
            else:
                def delayed(conn,cursor,stmt,params,ctx,many):
                    if stmt.lower().startswith("update "+self.buy.cash.name.lower()):advance()
                sa.event.listen(self.engine,"after_cursor_execute",delayed)
                try:actual=self.active.refresh_sell_cash(proof)
                finally:sa.event.remove(self.engine,"after_cursor_execute",delayed)
            self.assertEqual("SELL_CASH_ORIGINAL_EVIDENCE_UNPROVEN",actual,point)
            self.assertEqual(prior,self.cash_row())
            self.assertEqual(0,self.count(self.buy.sell_cash_refreshes))
        self.reopen_cash()
        self.assertEqual("SELL_CASH_ORIGINAL_EVIDENCE_UNPROVEN",self.active.refresh_sell_cash(proof))
        proof=self.fresh(proof)
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.active.refresh_sell_cash(proof))
        self.reopen_cash()
        self.assertEqual("SELL_CASH_ALREADY_APPLIED",self.active.refresh_sell_cash(proof))
        fresh=self.cash_row();self.assertFalse(fresh["uncertain"]);self.assertEqual(5,fresh["revision"])
        self.assertEqual(proof.snapshot_id,fresh["snapshot_id"]);self.assertEqual(1,self.count(self.buy.sell_cash_refreshes))
        self.assertEqual(4,self.count(self.g.receipts))

class KRSharedCash(ClockCases,unittest.TestCase):
    market="KR"
    setUp=kr.KRReceiptRuntimeTest.setUp
    tearDown=kr.KRReceiptRuntimeTest.tearDown
    for name in ("count","connect","restart","position","contract","claim","reserve","arm","pending","bind","receive","book"):
        locals()[name]=getattr(kr.KRReceiptRuntimeTest,name)
    for name in ("input","offer","decide"):
        locals()[name]=getattr(ki.KRInfiniteProtection,name)
    @property
    def active(self):return self.rt
    def reopen_cash(self):self.restart()
    def settled(self):
        self.pending();self.assertEqual("ACK_BOUND_NO_DISPATCH",self.bind())
        kodex=self.decide(self.offer(58000,1),self.input(),"inf")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",33),(kodex.status,kodex.qty))
        fake=FakeTransport("lost_ack")
        permit=self.rt.arm_infinite_sell(identity=kodex.identity,symbol="122630",attempt_id="inf",writer_term=1,
            custody_snapshot_id="snap",verified_fresh_quote=True)
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        with self.engine.connect() as c:
            j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="inf")).mappings().one()
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":"505"}})
        args=dict(identity=kodex.identity,symbol="122630",attempt_id="inf",client_key="client-inf")
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(**args,receipt=ack))
        def fill(q):
            row=dict(pdno="122630",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="01",
                ord_dvsn_cd="01",ord_qty="33",tot_ccld_qty=str(q),tot_ccld_amt=str(q*58000),avg_prvs="58000",
                odno="0000000505",ord_tmd="125700",market="J",rmn_qty=str(33-q),cncl_cfrm_qty="0",rjct_qty="0")
            book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
                True,True,"native",1,(row,),raw_rows_digest((row,)))
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(self.rt.receipts.receive_sell(**args,broker_order_no="0000000505",book=book)))
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(self.receive()));fill(12)
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(self.receive(self.book(tot_ccld_qty="2",tot_ccld_amt="217",avg_prvs="109",rmn_qty="0"))));fill(33)
        self.custody("005930",8);self.custody("122630",33)
        self.assertEqual(["tp"],self.t.requests);self.assertEqual(["inf"],fake.requests)
        orders=FinalOrderSnapshot(self.scope,self.now,"b"*64,True,(
            FinalOrder("005930","KRX",self.odno,"SELL",2,2,0,0,Decimal(217)),
            FinalOrder("122630","KRX","0000000505","SELL",33,33,0,0,Decimal(1914000))))
        broker=FinalBrokerSnapshot(self.scope,self.now,"a"*64,True,True,"KRW",Decimal(1914300),
            (FinalBrokerHolding("005930",8,8),FinalBrokerHolding("086280",10,10),FinalBrokerHolding("122630",33,33)))
        return KRSellCashProof(self.scope,"cash","sell-cash",4,1,orders,broker)
    def test_pb1_and_kodex_shared_cash_expiry(self):self.exercise(self.settled())

class USSharedCash(ClockCases,unittest.TestCase):
    market="US"
    for name in ("setUp","tearDown","count","start","reopen","init","quote","reserve","dispatch","fill","wire_start","wire_end","receive"):
        locals()[name]=getattr(ui.NativeTQQQExit,name)
    put_hard=us.MandatoryProtectionRuntime.put_hard
    @property
    def active(self):return self.runtime
    def reopen_cash(self):
        self.engine.dispose();self.runtime=self.reopen()
    def settled(self):
        self.init()
        from tests.compact_core_v4 import test_us_hard_stop_protection as hard_source
        with patch.object(hard_source,"datetime",return_value=datetime(2026,12,23,15,tzinfo=timezone.utc)):
            claim,args,r=self.put_hard()
        ident=r["identity"]
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(claim,**args,**r).status)
        fake=FakeTransport("lost_ack")
        permit=self.runtime.arm_sell(identity=ident,symbol="A",attempt_id="hard",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,ident,"A","hard","hard-key","000091","SELL"))
        out=self.reserve(self.quote("53.245"),"tp1",29,"53.245")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",20),(out.status,out.qty))
        self.dispatch(out);client="TQQQ_INF_V3:tqqq-life:2026-12-23:TP1_DEFENSE"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,out.identity,"TQQQ","tp1",client,"000555","SELL"))
        def pb(q):
            d=self.runtime.receipts.receive(identity=ident,symbol="A",attempt_id="hard",
                observation=us.receipt(ident,"hard-key","000091","SELL",10,q,"93"),authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        pb(1);self.fill(out,client,"000555",10,"53.24");pb(10);self.fill(out,client,"000555",20,"53.24")
        self.custody("A",0);self.custody("TQQQ",9)
        self.assertEqual(["hard"],fake.requests)
        orders=FinalOrderSnapshot(self.us,self.now,"b"*64,True,(
            FinalOrder("A","NASD","000091","SELL",10,10,0,0,Decimal(930)),
            FinalOrder("TQQQ","NASD","000555","SELL",20,20,0,0,Decimal("1064.80"))))
        broker=FinalBrokerSnapshot(self.us,self.now,"a"*64,True,True,"USD",Decimal("2094.10"),
            (FinalBrokerHolding("TQQQ",9,9),))
        return USSellCashProof(self.us,"cash","sell-cash",4,1,orders,broker)
    def test_pb1_and_tqqq_shared_cash_expiry(self):self.exercise(self.settled())
