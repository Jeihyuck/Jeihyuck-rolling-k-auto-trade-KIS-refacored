"""Actual isolated native protective sends with a blocked synchronous fake callback.

No runtime changes, no real source/transport. A real PG row lock/blocked backend
chain is proved, not inferred from an elapsed Python timeout.
"""
from concurrent.futures import ThreadPoolExecutor,TimeoutError
from threading import Event,local
from dataclasses import replace
from datetime import timedelta,datetime,date
from decimal import Decimal
from time import perf_counter,sleep
from zoneinfo import ZoneInfo
import os,unittest
import sqlalchemy as sa
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
from trader.compact_core_v4.decision_events import Lane,Scope,DecisionWorkset
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.recovery_sources import OriginalBalance,CustodyRow,balance_rows_digest
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence,metadata as settlement_md
import test_kr_pb1_full_protection_scaling as kr
import test_us_session_runtime as us
import test_buy_cash_gate as cash

class NativeWriterContention(unittest.TestCase):
    setup_case=kr.KRFullProtectionScaling.setup_case
    cleanup_case=kr.KRFullProtectionScaling.cleanup_case
    native=kr.KRFullProtectionScaling.native
    def setup_us(self,n):
        cash.BuyCashGateTest.setUp(self)
        self.scope=Scope("US",self.scope.account,date(2026,12,24),self.scope.epoch)
        self.symbols=tuple(f"S{i:02d}" for i in range(n));self.now=us.at(12,19,day=self.scope.trading_date)
        self.work=DecisionWorkset(self.scope,frozenset(self.symbols),frozenset(),frozenset(),frozenset())
        self.rt=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=us.plan(self.scope,"am"),
              workset=self.work,clock=lambda:self.now,writer_term=1)
        self.rt.metadata.drop_all(self.engine);self.rt.metadata.create_all(self.engine)
        settlement_md.drop_all(self.engine);settlement_md.create_all(self.engine)
        self.rt._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        for lane in (Lane.ENTRY,Lane.INFINITE_PROTECTION):self.rt._inbox.initialize(self.scope,lane,capacity=4,term=1)
        with self.engine.begin() as db:
            for s in self.symbols:
                db.execute(self.g.custody.insert().values(market="US",account=self.account,symbol=s,snapshot_id="snap",
                    holding=10,orderable=10,uncertain=False))
                db.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.scope.epoch,
                    owner="US_STANDARD",lifecycle="cycle-"+s,symbol=s))
        self.hp=verify_holdings(scope=self.scope,broker_rows=tuple(BrokerHolding(self.scope,s,10,10) for s in self.symbols),
            ledger_rows=tuple(OwnershipWitness(self.scope,s,"US_STANDARD","cycle-"+s,10) for s in self.symbols),
            broker_snapshot_complete=True,ledger_scope_verified=True)
    def refresh(self):
        rows=tuple(CustodyRow(s,10,10) for s in self.symbols);calls=[]
        def read(scope):
            calls.append(scope);return OriginalBalance(scope.market,self.account,scope.epoch,scope.trading_date,
                self.now,"kis_authenticated_balance",True,True,True,rows,balance_rows_digest(rows))
        result=self.rt.refresh_pb1_balance_source(read_balance=read)
        self.snapshots=dict(result.snapshots)
        self.assertEqual(set(self.symbols),set(self.snapshots));self.assertEqual([self.scope],calls)
        self.assertTrue(all(x.startswith("account-balance-") for x in self.snapshots.values()))
    def claim_for(self,symbol,seq):
        if self.scope.market=="KR":
            q=kr.quote(self.scope,symbol,self.now,94,seq);args=self.native(symbol,94,seq)
            args["custody_snapshot_id"]=self.snapshots[symbol]
            ident=None
        else:
            item,args=us.hard_fixture(self.scope,93,symbol=symbol,cycle="cycle-"+symbol)
            args.pop("now");args["holdings"]=self.hp
            q=replace(item.quote,event=replace(item.event,sequence=seq,source_at=self.now,observed_at=self.now))
            ident=SemanticActionIdentity("practice",self.account,"US",self.scope.epoch,"US_STANDARD","cycle-"+symbol,
                "SELL:HARD_STOP_FULL_EXIT",self.scope.trading_date)
            args.update(identity=ident,attempt_id=f"attempt-{symbol}-{seq}",client_order_key=f"client-{symbol}-{seq}",
                writer_term=1,custody_snapshot_id=self.snapshots[symbol],verified_fresh_custody=True)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(q))
        claimed=self.rt.claim_next(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("CLAIMED",claimed.status);self.assertEqual(symbol,claimed.claim.item.event.symbol)
        return claimed.claim,args,ident
    def reserve(self,prepared):
        claim,args,ident=prepared
        if self.scope.market=="KR":
            out=self.rt.reserve_pb1_protection(claim,**args);self.assertEqual(10,out.qty);ident=out.identity
        else:out=self.rt.reserve_hard_stop(claim,**args)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        return ident,args["attempt_id"],args["client_order_key"],claim.item.event.symbol
    def arm(self,link):
        ident,attempt,client,symbol=link
        p=self.rt.arm_sell(identity=ident,attempt_id=attempt,symbol=symbol,writer_term=1,
            custody_snapshot_id=self.snapshots[symbol],verified_fresh_quote=True)
        self.assertIsNotNone(p);return p
    def pending_receipt(self,link):
        ident,attempt,client,symbol=link
        fake=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(self.arm(link),fake,verified_fresh_quote=True))
        self.assertEqual([attempt],fake.requests)
        if self.scope.market=="KR":
            with self.engine.connect() as db:j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id==attempt)).mappings().one()
            odno="0000000123"
            receipt=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
                self.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":odno}})
            self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(identity=ident,symbol=symbol,
                attempt_id=attempt,client_key=client,receipt=receipt))
            r=dict(pdno=symbol,sll_buy_dvsn_cd="01",ord_dvsn_cd="01",ord_qty="10",tot_ccld_qty="4",
                tot_ccld_amt="376",avg_prvs="94",odno=odno,ord_dt=self.scope.trading_date.strftime("%Y%m%d"),
                ord_tmd=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"]).astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
                market="J",rmn_qty="6",cncl_cfrm_qty="0",rjct_qty="0")
            book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,
                "fixture-native-complete",1,(r,),raw_rows_digest((r,)))
            d=self.rt.receipts.receive_sell(identity=ident,symbol=symbol,attempt_id=attempt,client_key=client,
                broker_order_no=odno,book=book);drain=self.rt.receipts.drain_sell;gross=Decimal(376)
        else:
            self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.rt,ident,symbol,attempt,client,"0000000123","SELL"))
            obs=us.receipt(ident,client,"0000000123","SELL",10,4,"93")
            d=self.rt.receipts.receive(identity=ident,symbol=symbol,attempt_id=attempt,observation=obs,authoritative_fill=True)
            drain=self.rt.receipts.drain;gross=Decimal(372)
        return d,drain,fake,gross
    def exercise(self,n):
        self.assertEqual("postgresql",self.engine.dialect.name);self.refresh()
        receipt_link=self.reserve(self.claim_for(self.symbols[2],1))
        d,drain,prior_fake,gross=self.pending_receipt(receipt_link)
        blocked_link=self.reserve(self.claim_for(self.symbols[0],2))
        permit=self.arm(blocked_link)
        entered,release=Event(),Event();fake=FakeTransport(entered=entered,release=release)
        tls=local();pids={};seen={x:Event() for x in ("send","receipt","reserve","offer")}
        def tag(role,fn,*a,**kw):
            tls.role=role
            try:return fn(*a,**kw)
            finally:tls.role=None
        def listen(conn,cur,stmt,params,ctx,many):
            role=getattr(tls,"role",None)
            table=self.rt._inbox.lanes.name if role=="offer" else self.g.writer.name
            if role in seen and table in stmt and "FOR UPDATE" in stmt.upper():
                pids[role]=conn.connection.driver_connection.get_backend_pid();seen[role].set()
        def blocked_by(role,blocker):
            self.assertTrue(seen[role].wait(2));end=perf_counter()+1
            while perf_counter()<end:
                with self.engine.connect() as c:
                    row=c.execute(sa.text("select wait_event_type,pg_blocking_pids(pid) from pg_stat_activity where pid=:pid"),{"pid":pids[role]}).one_or_none()
                if row and row[0]=="Lock" and pids[blocker] in row[1]:return True
                sleep(.005)
            return False
        sa.event.listen(self.engine,"before_cursor_execute",listen)
        try:
            with ThreadPoolExecutor(max_workers=3) as pool:
                send=pool.submit(tag,"send",self.rt.dispatch_sell_fake,permit,fake,verified_fresh_quote=True)
                try:
                    self.assertTrue(entered.wait(2));self.assertTrue(seen["send"].is_set());start=perf_counter()
                    self.assertEqual([blocked_link[1]],fake.requests)
                    with self.engine.connect() as c:
                        self.assertEqual("POSSIBLE_SEND",c.execute(sa.select(self.g.dispatch_journal.c.status).where(self.g.dispatch_journal.c.attempt_id==blocked_link[1])).scalar_one())
                    # Durable sibling advisory admission is independent; actual
                    # economic reservation/receipt need the locked writer.
                    t=perf_counter();prepared=self.claim_for(self.symbols[1],3);claim_ms=(perf_counter()-t)*1000
                    t=perf_counter();receipt=pool.submit(tag,"receipt",drain,d,lock_timeout_ms=350)
                    self.assertTrue(blocked_by("receipt","send"))
                    with self.assertRaises(sa.exc.DBAPIError) as caught:receipt.result(timeout=2)
                    self.assertEqual("55P03",getattr(caught.exception.orig,"pgcode",None) or getattr(caught.exception.orig,"sqlstate",None))
                    receipt_ms=(perf_counter()-t)*1000
                    with self.engine.connect() as c:
                        self.assertEqual("PENDING",c.execute(sa.select(self.g.receipts.c.state).where(self.g.receipts.c.digest==d)).scalar_one())
                        self.assertEqual(0,c.execute(sa.select(sa.func.count()).select_from(applications)).scalar_one())
                    reserve_wait=pool.submit(tag,"reserve",self.reserve,prepared)
                    self.assertTrue(blocked_by("reserve","send"))
                    with self.assertRaises(TimeoutError):reserve_wait.result(timeout=.15)
                    with self.engine.connect() as c:
                        self.assertIsNone(c.execute(sa.select(self.g.reservations.c.attempt_id).where(
                            self.g.reservations.c.attempt_id==prepared[1]["attempt_id"])).scalar_one_or_none())
                    # The waiting reservation holds the shared advisory lane
                    # row. A different symbol's next quote blocks on *that*
                    # backend, forming the observed send→writer→lane chain.
                    if self.scope.market=="KR":q=kr.quote(self.scope,self.symbols[3],self.now,100,4)
                    else:
                        item,_=us.hard_fixture(self.scope,100,symbol=self.symbols[3],cycle="cycle-"+self.symbols[3])
                        q=replace(item.quote,event=replace(item.event,sequence=4,source_at=self.now,observed_at=self.now))
                    toffer=perf_counter();offer=pool.submit(tag,"offer",self.rt.offer_quote,q)
                    self.assertTrue(blocked_by("offer","reserve"))
                    with self.assertRaises(TimeoutError):offer.result(timeout=.10)
                    self.assertFalse(offer.done());offer_wait_ms=(perf_counter()-toffer)*1000
                    # Attempt a real rotation with transaction-local lock cap;
                    # it must not cross the in-flight original writer boundary.
                    try:
                        with self.engine.begin() as c:
                            c.execute(sa.text("set local lock_timeout='50ms'"))
                            c.execute(self.g.writer.update().where(self.g.writer.c.market==self.scope.market,
                                self.g.writer.c.account==self.account).values(term=2))
                        self.fail("writer rotation crossed active original callback")
                    except sa.exc.DBAPIError as exc:
                        self.assertEqual("55P03",getattr(exc.orig,"pgcode",None) or getattr(exc.orig,"sqlstate",None))
                    self.assertFalse(send.done())
                    wait_ms=(perf_counter()-start)*1000
                finally:release.set()
                self.assertEqual("FAKE_ACK_OBSERVED",send.result(timeout=3))
                sibling=reserve_wait.result(timeout=3)
                self.assertEqual(("QUEUED",),offer.result(timeout=3))
        finally:sa.event.remove(self.engine,"before_cursor_execute",listen)
        sib_fake=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(self.arm(sibling),sib_fake,verified_fresh_quote=True))
        self.assertEqual("APPLIED",drain(d,lock_timeout_ms=1000));self.assertEqual("APPLIED",drain(d,lock_timeout_ms=1000))
        self.assertEqual([sibling[1]],sib_fake.requests);self.assertEqual([receipt_link[1]],prior_fake.requests)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        with self.engine.connect() as c:
            qty,amount=c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).one()
            h=c.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.market==self.scope.market,
                self.g.custody.c.account==self.account,self.g.custody.c.symbol==receipt_link[3])).scalar_one()
            self.assertEqual((4,gross,6),(qty,amount,h))
            self.assertEqual(1,c.execute(sa.select(self.g.writer.c.term).where(self.g.writer.c.market==self.scope.market,
                self.g.writer.c.account==self.account)).scalar_one())
            self.assertEqual(1,c.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one())
        self.assertEqual(3,len(set(fake.requests+sib_fake.requests+prior_fake.requests)))
        print("V4_NATIVE_WRITER_PHYSICAL_CONTENTION",dict(n=n,market=self.scope.market,claim_ms=claim_ms,
            receipt_lock_timeout_ms=receipt_ms,blocked_window_ms=wait_ms,actual_pg_blocker=True,
            actual_lane_chain=True,offer_lock_wait_ms=offer_wait_ms,offer_before_release=0,offer_after_release=1,
            sibling_reserve_before_release=0,receipt_apply_before_release=0,rotation_before_release=0,
            after_release_sibling_send=1,after_release_receipt_qty=4,fake_orders=3,duplicate=0))
    def test_kr_native_blocked_transport_account_writer(self):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]);self.setup_case(n)
        try:self.exercise(n)
        finally:self.cleanup_case()
    def test_us_native_blocked_transport_account_writer(self):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]);self.setup_us(n)
        try:self.exercise(n)
        finally:self.cleanup_case()
