"""Native full-cycle closure: stale original proof cannot create a successor marker."""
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
from trader.compact_core_v4 import infinite_cycle_close as kernel
import test_kr_receipt_runtime as kr
import test_kr_infinite_protection as ki
import test_tqqq_native_exit_runtime as ui
import test_us_session_runtime as us

class ClockCases:
    def cash_row(self):
        with self.engine.connect() as c:
            return dict(c.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market==self.market)).mappings().one())
    def fresh(self,proof,order_source="c",broker_source="d"):
        return kernel.CycleCloseRevalidation(replace(proof.original_orders,observed_at=self.now,source_digest=order_source*64),
                       replace(proof.broker_snapshot,observed_at=self.now,source_digest=broker_source*64))
    def custody(self,symbol,qty):
        with self.engine.connect() as c:
            row=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market==self.market,self.g.custody.c.symbol==symbol)).mappings().one()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.active.refresh_custody(symbol=symbol,
            expected_revision=row["revision"],previous_snapshot_id=row["snapshot_id"],new_snapshot_id="settled-"+symbol,
            broker_holding=qty,broker_orderable=qty,verified_fresh_custody=True))
    def assert_unchanged(self,prior):
        self.assertEqual(prior,self.cash_row());self.assertEqual(1,self.count(self.buy.sell_cash_refreshes))
        self.assertEqual(0,self.count(self.closes))
        if hasattr(self.buy,"infinite_cycle_close_revalidation"):self.assertEqual(0,self.count(self.buy.infinite_cycle_close_revalidation))
        self.assertEqual(4,self.count(self.g.receipts))
    def exercise(self,proof):
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.active.refresh_sell_cash(proof))
        prior=self.cash_row();self.assertFalse(prior["uncertain"]);self.assertEqual(5,prior["revision"])
        expected=self.prefix+"_CLOSE_ORIGINAL_EVIDENCE_UNPROVEN"
        advance=lambda:setattr(self,"now",self.now+timedelta(seconds=121))
        orig=self.g._locked
        def delayed(c,table,key,field):
            row=orig(c,table,key,field)
            if table is self.buy.cash:advance()
            return row
        with patch.object(self.g,"_locked",side_effect=delayed):
            self.assertEqual(expected,self.complete(proof))
        self.assert_unchanged(prior)
        self.reopen_cash()
        self.assertEqual(expected,self.complete(proof))
        fresh=self.fresh(proof)
        for bad in (
            replace(fresh,original_orders=replace(fresh.original_orders,complete_original_pages=False)),
            replace(fresh,original_orders=replace(fresh.original_orders,orders=fresh.original_orders.orders[:1])),
            replace(fresh,broker_snapshot=replace(fresh.broker_snapshot,spendable=fresh.broker_snapshot.spendable+Decimal(1))),
            replace(fresh,broker_snapshot=replace(fresh.broker_snapshot,scope=replace(proof.scope,account="other"))),
            replace(fresh,original_orders=replace(fresh.original_orders,source_digest=proof.original_orders.source_digest)),
            replace(fresh,broker_snapshot=replace(fresh.broker_snapshot,complete_pages=False)),
        ):
            self.assertEqual(self.prefix+"_CLOSE_REVALIDATION_UNPROVEN",self.complete(proof,bad))
            self.assert_unchanged(prior)
        self.assertEqual(self.prefix+"_CLOSE_CASH_PROOF_NOT_APPLIED",self.complete(
            replace(proof,original_orders=replace(proof.original_orders,source_digest="e"*64)),fresh))
        # A peer custody change, even without a revisioned cash movement, cannot
        # be masked by copying the original clean account snapshot.
        peer="005930" if self.market=="KR" else "A"
        w=sa.and_(self.g.custody.c.market==self.market,self.g.custody.c.symbol==peer)
        with self.engine.begin() as c:c.execute(self.g.custody.update().where(w).values(uncertain=True))
        self.assertEqual(self.prefix+"_CLOSE_REVALIDATION_UNPROVEN",self.complete(proof,fresh))
        with self.engine.begin() as c:c.execute(self.g.custody.update().where(w).values(uncertain=False))
        self.assert_unchanged(prior)
        cash_filter=self.buy.cash.c.market==self.market
        with self.engine.begin() as c:c.execute(self.buy.cash.update().where(cash_filter).values(revision=6))
        self.assertEqual(self.prefix+"_CLOSE_CASH_OR_CUSTODY_UNPROVEN",self.complete(proof,fresh))
        with self.engine.begin() as c:c.execute(self.buy.cash.update().where(cash_filter).values(revision=5))
        with self.engine.begin() as c:
            receipt=c.execute(sa.select(self.g.receipts.c.digest).where(self.g.receipts.c.market==self.market)).scalars().first()
            c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==receipt).values(state="PENDING"))
        self.assertEqual(self.prefix+"_CLOSE_REVALIDATION_UNPROVEN",self.complete(proof,fresh))
        with self.engine.begin() as c:c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==receipt).values(state="APPLIED"))
        self.assert_unchanged(prior)
        orig=kernel.compare_orders
        def delayed_compare(*args,**kwargs):
            orig(*args,**kwargs);advance()
        with patch.object(kernel,"compare_orders",side_effect=delayed_compare):
            self.assertEqual(expected,self.complete(proof,fresh))
        self.assert_unchanged(prior)
        # Force expiry after BOTH writes, requiring one transaction rollback.
        fresh=self.fresh(proof)
        def delayed_write(conn,cursor,stmt,params,ctx,many):
            if stmt.lower().startswith("insert into "+self.buy.infinite_cycle_close_revalidation.name.lower()):advance()
        sa.event.listen(self.engine,"after_cursor_execute",delayed_write)
        try:self.assertEqual(expected,self.complete(proof,fresh))
        finally:sa.event.remove(self.engine,"after_cursor_execute",delayed_write)
        self.assert_unchanged(prior)
        self.reopen_cash();fresh=self.fresh(proof)
        # Independent duplicate callbacks are serialized by the account writer.
        # Only hosted file/PG tests use separate DB connections; a memory-only
        # local replay cannot safely simulate a multi-connection restart/race.
        if self.engine.url.database==":memory:":
            results=[self.complete(proof,fresh),self.complete(proof,fresh)]
        else:
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(max_workers=2) as pool:
                results=list(pool.map(lambda _:self.complete(proof,fresh),range(2)))
        self.assertCountEqual([self.prefix+"_CYCLE_COMPLETE_NO_ORDER_AUTHORITY",self.prefix+"_CYCLE_CLOSE_ALREADY_PROVEN"],results)
        self.reopen_cash()
        self.assertEqual(self.prefix+"_CYCLE_CLOSE_ALREADY_PROVEN",self.complete(proof,fresh))
        self.assertEqual(prior,self.cash_row());self.assertEqual(1,self.count(self.buy.sell_cash_refreshes))
        self.assertEqual(1,self.count(self.closes));self.assertEqual(1,self.count(self.buy.infinite_cycle_close_revalidation))
        self.assertEqual(4,self.count(self.g.receipts))
        with self.engine.connect() as c:
            close=dict(c.execute(sa.select(self.closes)).mappings().one())
            row=dict(c.execute(sa.select(self.buy.infinite_cycle_close_revalidation)).mappings().one())
            journal=dict(c.execute(sa.select(self.buy.sell_cash_refreshes).where(self.buy.sell_cash_refreshes.c.market==self.market)).mappings().one())
        self.assertEqual((close["close_digest"],journal["proof_digest"],prior["revision"]), (row["close_digest"],row["cash_proof_digest"],row["cash_revision"]))
        self.assertEqual((fresh.original_orders.source_digest,fresh.broker_snapshot.source_digest),(row["original_order_source"],row["broker_source"]))
        self.now+=timedelta(seconds=1)
        self.assertEqual(self.prefix+"_CYCLE_CLOSE_ALREADY_PROVEN",self.complete(proof,self.fresh(proof,"e","f")))
        with self.engine.connect() as c:self.assertEqual(row,dict(c.execute(sa.select(self.buy.infinite_cycle_close_revalidation)).mappings().one()))
        self.verify_successor(close)
class KRSharedCash(ClockCases,unittest.TestCase):
    market="KR";prefix="KR_INF"
    @property
    def closes(self):return self.buy.kr_infinite_cycle_close
    def complete(self,proof,revalidation=None):
        return self.rt.complete_infinite_cycle(cycle="c3",proof=proof,**({"revalidation":revalidation} if revalidation is not None else {}))
    def verify_successor(self,close):
        from trader.compact_core_v4.kr_infinite_cycle_close import verified_kr_completed_cycle
        next_scope=replace(self.scope,trading_date=self.scope.trading_date+timedelta(days=4))
        with self.engine.begin() as c:
            self.assertEqual(close["close_digest"],verified_kr_completed_cycle(c,self.buy,scope=next_scope,cycle="c3",exit_day=self.scope.trading_date,
                portfolio_epoch="portfolio",cash_snapshot_id="sell-cash",custody_snapshot_id="settled-122630",outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events))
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
        w=self.input();w=self.input(state=replace(w.state,cycle_age_trading_days=30))
        kodex=self.decide(self.offer(58000,1),w,"inf")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",66),(kodex.status,kodex.qty))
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
                ord_dvsn_cd="01",ord_qty="66",tot_ccld_qty=str(q),tot_ccld_amt=str(q*58000),avg_prvs="58000",
                odno="0000000505",ord_tmd="125700",market="J",rmn_qty=str(66-q),cncl_cfrm_qty="0",rjct_qty="0")
            book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
                True,True,"native",1,(row,),raw_rows_digest((row,)))
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(self.rt.receipts.receive_sell(**args,broker_order_no="0000000505",book=book)))
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(self.receive()));fill(20)
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(self.receive(self.book(tot_ccld_qty="2",tot_ccld_amt="217",avg_prvs="109",rmn_qty="0"))));fill(66)
        self.custody("005930",8);self.custody("122630",0)
        self.assertEqual(["tp"],self.t.requests);self.assertEqual(["inf"],fake.requests)
        orders=FinalOrderSnapshot(self.scope,self.now,"b"*64,True,(
            FinalOrder("005930","KRX",self.odno,"SELL",2,2,0,0,Decimal(217)),
            FinalOrder("122630","KRX","0000000505","SELL",66,66,0,0,Decimal(3828000))))
        broker=FinalBrokerSnapshot(self.scope,self.now,"a"*64,True,True,"KRW",Decimal(3828300),
            (FinalBrokerHolding("005930",8,8),FinalBrokerHolding("086280",10,10)))
        return KRSellCashProof(self.scope,"cash","sell-cash",4,1,orders,broker)
    def test_pb1_and_kodex_cycle_close_revalidation(self):self.exercise(self.settled())

class USSharedCash(ClockCases,unittest.TestCase):
    market="US";prefix="TQQQ"
    @property
    def closes(self):return self.buy.tqqq_cycle_close
    def complete(self,proof,revalidation=None):
        return self.runtime.complete_tqqq_cycle(cycle="tqqq-life",proof=proof,**({"revalidation":revalidation} if revalidation is not None else {}))
    def verify_successor(self,close):
        from trader.compact_core_v4.tqqq_cycle_close import verified_completed_cycle
        next_scope=replace(self.us,trading_date=self.us.trading_date+timedelta(days=1))
        with self.engine.begin() as c:
            self.assertEqual(close["close_digest"],verified_completed_cycle(c,self.buy,scope=next_scope,cycle="tqqq-life",exit_day=self.us.trading_date,
                cash_snapshot_id="sell-cash",custody_snapshot_id="settled-TQQQ",outcomes=self.runtime._sell.outcomes,events=self.runtime._inbox.events))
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
        self.state=replace(self.state,cycle_age_trading_days=30)
        out=self.reserve(self.quote("53.245"),"tp1",29,"53.245")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",29),(out.status,out.qty))
        self.dispatch(out);client="TQQQ_INF_V3:tqqq-life:2026-12-23:CAPITAL_RECOVERY"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,out.identity,"TQQQ","tp1",client,"000555","SELL"))
        def pb(q):
            d=self.runtime.receipts.receive(identity=ident,symbol="A",attempt_id="hard",
                observation=us.receipt(ident,"hard-key","000091","SELL",10,q,"93"),authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        pb(1);self.fill(out,client,"000555",10,"53.24");pb(10);self.fill(out,client,"000555",29,"53.24")
        self.custody("A",0);self.custody("TQQQ",0)
        self.assertEqual(["hard"],fake.requests)
        orders=FinalOrderSnapshot(self.us,self.now,"b"*64,True,(
            FinalOrder("A","NASD","000091","SELL",10,10,0,0,Decimal(930)),
            FinalOrder("TQQQ","NASD","000555","SELL",29,29,0,0,Decimal("1543.96"))))
        broker=FinalBrokerSnapshot(self.us,self.now,"a"*64,True,True,"USD",Decimal("2573.96"),
            ())
        return USSellCashProof(self.us,"cash","sell-cash",4,1,orders,broker)
    def test_pb1_and_tqqq_cycle_close_revalidation(self):self.exercise(self.settled())
