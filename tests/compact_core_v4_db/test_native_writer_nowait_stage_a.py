"""Stage A only: exact ordinary hard-stop writer NOWAIT liveness, no physical gate release."""
from concurrent.futures import ThreadPoolExecutor,TimeoutError
from threading import Event,local
from dataclasses import replace
from datetime import timedelta
from time import perf_counter,sleep
from statistics import mean,median
from math import ceil
import os,unittest
import sqlalchemy as sa
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.settlement.schema import applications,evidence
from trader.compact_core_v4.decision_events import Lane
import validation_native_writer_blocked_transport as fixture

class StageA(unittest.TestCase):
    setup_case=fixture.NativeWriterContention.setup_case
    setup_us=fixture.NativeWriterContention.setup_us
    cleanup_case=fixture.NativeWriterContention.cleanup_case
    native=fixture.NativeWriterContention.native
    refresh=fixture.NativeWriterContention.refresh
    claim_for=fixture.NativeWriterContention.claim_for
    reserve=fixture.NativeWriterContention.reserve
    arm=fixture.NativeWriterContention.arm
    pending_receipt=fixture.NativeWriterContention.pending_receipt

    def raw_reserve(self,prepared):
        claim,args,ident=prepared
        return (self.rt.reserve_pb1_protection(claim,**args) if self.scope.market=="KR"
                else self.rt.reserve_hard_stop(claim,**args))
    def claim_state(self,claim):
        e=self.rt._inbox.events
        with self.engine.connect() as c:return dict(c.execute(sa.select(e).where(e.c.identity==claim.identity)).mappings().one())
    def full_state(self):
        tabs=(self.g.actions,self.g.attempts,self.g.reservations,self.g.dispatch_journal,self.g.receipts,
              self.g.ack_bindings,self.g.custody,self.buy.cash,self.rt._sell.outcomes,applications,evidence)
        with self.engine.connect() as c:return tuple(tuple(sorted(repr(dict(r)) for r in c.execute(sa.select(t)).mappings())) for t in tabs)
    def defer_exact(self,prepared):
        before=self.full_state();claim=prepared[0];row=self.claim_state(claim)
        self.assertEqual((row["state"],row["token"],row["term"]),("CLAIMED",claim.token,claim.term))
        start=perf_counter()
        result=self.raw_reserve(prepared)
        ms=(perf_counter()-start)*1000
        self.assertEqual("DEFERRED_WRITER_CONTENTION",result.status)
        self.assertEqual(before,self.full_state());self.assertEqual(row,self.claim_state(claim))
        return ms

    def run_block(self,n):
        self.refresh()
        prior=self.reserve(self.claim_for(self.symbols[2],1));d,drain,pfake,gross=self.pending_receipt(prior)
        blocked=self.reserve(self.claim_for(self.symbols[0],2));permit=self.arm(blocked)
        entered,release=Event(),Event();fake=FakeTransport(entered=entered,release=release)
        tls=local();pids={};seen={x:Event() for x in ("send","receipt")};faults=[]
        def tag(role,fn,*a,**kw):
            tls.role=role
            try:return fn(*a,**kw)
            finally:tls.role=None
        def before(conn,cur,stmt,params,ctx,many):
            role=getattr(tls,"role",None)
            if role in seen and self.g.writer.name in stmt and "FOR UPDATE" in stmt.upper():
                pids[role]=conn.connection.driver_connection.get_backend_pid();seen[role].set()
        def error(ctx):
            role=getattr(tls,"role",None)
            if role=="defer":
                faults.append((ctx.statement,getattr(ctx.original_exception,"pgcode",None) or getattr(ctx.original_exception,"sqlstate",None)))
        sa.event.listen(self.engine,"before_cursor_execute",before);sa.event.listen(self.engine,"handle_error",error)
        try:
            with ThreadPoolExecutor(max_workers=3) as pool:
                send=pool.submit(tag,"send",self.rt.dispatch_sell_fake,permit,fake,verified_fresh_quote=True)
                try:
                    self.assertTrue(entered.wait(2));self.assertTrue(seen["send"].is_set());start=perf_counter()
                    prepared=self.claim_for(self.symbols[1],3)
                    defer_ms=pool.submit(tag,"defer",self.defer_exact,prepared).result(timeout=2)
                    self.assertEqual(1,len(faults));self.assertEqual("55P03",faults[0][1])
                    self.assertIn(self.g.writer.name,faults[0][0]);self.assertIn("FOR UPDATE NOWAIT",faults[0][0].upper())
                    # Another ordinary symbol admission no longer waits on
                    # the earlier writer contender's lane row.
                    if self.scope.market=="KR":q=fixture.kr.quote(self.scope,self.symbols[3],self.now,100,4)
                    else:
                        item,_=fixture.us.hard_fixture(self.scope,100,symbol=self.symbols[3],cycle="cycle-"+self.symbols[3])
                        q=replace(item.quote,event=replace(item.event,sequence=4,source_at=self.now,observed_at=self.now))
                    x=perf_counter();self.assertEqual(("QUEUED",),self.rt.offer_quote(q));offer_ms=(perf_counter()-x)*1000
                    self.assertFalse(send.done());self.assertEqual([blocked[1]],fake.requests)
                    receipt=pool.submit(tag,"receipt",drain,d,lock_timeout_ms=350)
                    self.assertTrue(seen["receipt"].wait(2));deadline=perf_counter()+1
                    while True:
                        with self.engine.connect() as c:
                            waiting=c.execute(sa.text("select wait_event_type,pg_blocking_pids(pid) from pg_stat_activity where pid=:pid"),
                                {"pid":pids["receipt"]}).one_or_none()
                        if waiting and waiting[0]=="Lock" and pids["send"] in waiting[1]:break
                        if perf_counter()>deadline:self.fail("receipt must retain existing writer fence")
                        sleep(.005)
                    with self.assertRaises(sa.exc.DBAPIError) as exc:receipt.result(timeout=2)
                    self.assertEqual("55P03",getattr(exc.exception.orig,"pgcode",None))
                    # Still no rotation or physical second send.
                    with self.assertRaises(sa.exc.DBAPIError) as exc:
                        with self.engine.begin() as c:
                            c.execute(sa.text("set local lock_timeout='50ms'"))
                            c.execute(self.g.writer.update().where(self.g.writer.c.market==self.scope.market,
                                self.g.writer.c.account==self.account).values(term=2))
                    self.assertEqual("55P03",getattr(exc.exception.orig,"pgcode",None))
                    self.assertFalse(send.done());self.assertEqual(1,len(faults))
                    self.assertEqual("CLAIMED",self.claim_state(prepared[0])["state"])
                    with self.engine.connect() as c:
                        self.assertEqual("PENDING",c.execute(sa.select(self.g.receipts.c.state).where(self.g.receipts.c.digest==d)).scalar_one())
                        self.assertEqual(0,c.execute(sa.select(sa.func.count()).select_from(applications)).scalar_one())
                    hold_ms=(perf_counter()-start)*1000
                finally:release.set()
                self.assertEqual("FAKE_ACK_OBSERVED",send.result(timeout=3))
        finally:
            sa.event.remove(self.engine,"before_cursor_execute",before);sa.event.remove(self.engine,"handle_error",error)
        # One explicit retry after observed exact callback return, no loop or
        # new authorization. Original quote is still fresh; re-evaluate the
        # existing native inputs and writer/custody/session under fresh locks.
        self.now+=timedelta(seconds=1)
        sibling=self.reserve(prepared);sib=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(self.arm(sibling),sib,verified_fresh_quote=True))
        self.assertEqual("APPLIED",drain(d,lock_timeout_ms=1000));self.assertEqual("APPLIED",drain(d,lock_timeout_ms=1000))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual([sibling[1]],sib.requests);self.assertEqual([prior[1]],pfake.requests)
        self.assertEqual(3,len(set(fake.requests+sib.requests+pfake.requests)))
        with self.engine.connect() as c:
            qty,amount=c.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).one()
            self.assertEqual((4,gross),(qty,amount));self.assertEqual(1,c.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one())
            self.assertEqual(1,c.execute(sa.select(self.g.writer.c.term).where(self.g.writer.c.market==self.scope.market,self.g.writer.c.account==self.account)).scalar_one())
        print("V4_NATIVE_STAGE_A_BLOCK",dict(n=n,market=self.scope.market,defer_ms=defer_ms,offer_ms=offer_ms,
            blocked_window_ms=hold_ms,typed_writer55p03=1,retries_while_blocked=0,claim_preserved=True,
            offer_before_release=1,rotation_before_release=0,receipt_before_release=0,
            post_release_retry=1,post_release_receipt_qty=4,orders=3,duplicate=0))

    def run_nonwriter(self,n):
        self.refresh();prepared=self.claim_for(self.symbols[0],1)
        before=self.full_state();claim=self.claim_state(prepared[0]);errors=[]
        # Real custody lock contention after successful writer NOWAIT must
        # propagate 55P03, not be mislabeled as writer acquisition deferred.
        tls=local()
        def before_cursor(conn,cur,stmt,params,ctx,many):
            if getattr(tls,"test",False) and self.g.custody.name in stmt and "FOR UPDATE" in stmt.upper():
                cur.execute("set local lock_timeout='50ms'")
        def error(ctx):
            if getattr(tls,"test",False):errors.append((ctx.statement,getattr(ctx.original_exception,"pgcode",None)))
        def work():
            tls.test=True
            try:return self.raw_reserve(prepared)
            finally:tls.test=False
        sa.event.listen(self.engine,"before_cursor_execute",before_cursor);sa.event.listen(self.engine,"handle_error",error)
        try:
            with self.engine.begin() as c:
                c.execute(sa.select(self.g.custody).where(self.g.custody.c.market==self.scope.market,
                    self.g.custody.c.account==self.account,self.g.custody.c.symbol==self.symbols[0]).with_for_update()).one()
                with ThreadPoolExecutor(max_workers=1) as pool:
                    with self.assertRaises(sa.exc.DBAPIError) as exc:pool.submit(work).result(timeout=3)
                    self.assertEqual("55P03",getattr(exc.exception.orig,"pgcode",None))
            self.assertEqual(1,len(errors));self.assertIn(self.g.custody.name,errors[0][0]);self.assertEqual("55P03",errors[0][1])
            self.assertEqual(before,self.full_state());self.assertEqual(claim,self.claim_state(prepared[0]))
        finally:
            sa.event.remove(self.engine,"before_cursor_execute",before_cursor);sa.event.remove(self.engine,"handle_error",error)
        link=self.reserve(prepared);fake=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(self.arm(link),fake,verified_fresh_quote=True))
        self.assertEqual([link[1]],fake.requests)
        print("V4_NATIVE_STAGE_A_NONWRITER",dict(n=n,market=self.scope.market,actual_custody55p03_propagated=True,
            exact_claim=True,orders=1,duplicate=0))

    def normal(self,n):
        self.refresh();timings=[];statements=[];fake=FakeTransport()
        def count(c,cur,stmt,params,ctx,many):statements.append(stmt)
        sa.event.listen(self.engine,"before_cursor_execute",count)
        try:
            start=perf_counter()
            for i,s in enumerate(self.symbols,1):
                q=perf_counter();link=self.reserve(self.claim_for(s,i));permit=self.arm(link)
                self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                timings.append((perf_counter()-q)*1000)
            elapsed=(perf_counter()-start)*1000
        finally:sa.event.remove(self.engine,"before_cursor_execute",count)
        self.assertEqual(n,len(fake.requests));self.assertEqual(n,len(set(fake.requests)))
        with self.engine.connect() as c:
            r=c.execute(sa.select(self.g.reservations.c.requested,self.g.reservations.c.filled,self.g.reservations.c.terminal)).all()
            self.assertEqual([(10,0,False)]*n,r)
            self.assertEqual(n,c.execute(sa.select(sa.func.count()).select_from(self.g.dispatch_journal)).scalar_one())
            self.assertEqual(0,c.execute(sa.select(sa.func.count()).select_from(applications)).scalar_one())
        xs=sorted(timings)
        print("V4_NATIVE_STAGE_A_NORMAL",dict(n=n,market=self.scope.market,elapsed=elapsed,samples=xs,mean=mean(xs),
            p50=median(xs),p95=xs[ceil(.95*n)-1],max=xs[-1],sql=len(statements),orders=n,duplicate=0))
    def run_case(self,market,fn):
        n=int(os.getenv("CC_V4_SEND_BLOCK_LOAD","5"))
        (self.setup_case if market=="KR" else self.setup_us)(n)
        try:fn(n)
        finally:self.cleanup_case()
    @unittest.skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1","actual PostgreSQL writer contention")
    def test_kr_block(self):self.run_case("KR",self.run_block)
    @unittest.skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1","actual PostgreSQL writer contention")
    def test_us_block(self):self.run_case("US",self.run_block)
    @unittest.skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1","actual PostgreSQL writer contention")
    def test_kr_other_lock(self):self.run_case("KR",self.run_nonwriter)
    @unittest.skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1","actual PostgreSQL writer contention")
    def test_us_other_lock(self):self.run_case("US",self.run_nonwriter)
    def test_kr_normal(self):self.run_case("KR",self.normal)
    def test_us_normal(self):self.run_case("US",self.normal)


import test_native_quote_runtime_bridge as wire_fixture
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
import test_kr_session_runtime as kr_rt
import test_us_session_runtime as us_rt
from trader.execution_state import SemanticActionIdentity

@unittest.skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1","actual PostgreSQL writer and native owner contention")
class StageANativeOwner(wire_fixture.BridgeFixture,unittest.TestCase):
    def setup_market(self,market):
        self.market=market
        if market=="KR":
            kr_rt.KRRuntimeProtection.setUp(self);self.now=kr_rt.at(10,0,1)
            self.symbol="005930";self.runtime=self.rt;self.sub=NativeSubscription(self.symbol)
        else:
            us_rt.MandatoryProtectionRuntime.setUp(self);us_rt.MandatoryProtectionRuntime.start(self,day=fixture.date(2026,12,24))
            self.now=us_rt.at(10,15,1,day=self.us.trading_date)
            self.symbol="A";self.sub=NativeSubscription("A","NASDAQ")
        self.wire_start(self.runtime,[self.sub])
    # Existing fixture methods called by runtime construction and policy.
    connect=kr_rt.KRRuntimeProtection.connect
    position=kr_rt.KRRuntimeProtection.position
    contract=kr_rt.KRRuntimeProtection.contract
    reopen=us_rt.MandatoryProtectionRuntime.reopen
    count=kr_rt.KRRuntimeProtection.count
    def cleanup(self):
        self.wire_end()
        if self.market=="KR":kr_rt.KRRuntimeProtection.tearDown(self)
        else:us_rt.MandatoryProtectionRuntime.tearDown(self)
    def native_claim(self,term=1):
        if self.market=="KR":frame=wire_fixture.kr_trade(self.symbol,"94")
        else:
            frame=wire_fixture.wire.trade(("HDFSCNT0","DNASA")).replace("20261223","20261224").replace("203.5","93.5").replace("203.4","93.4").replace("203.6","93.6")
        self.assertEqual(1,self.receive(frame).queued);self.assertEqual("QUEUED",self.bridge.dispatch_one(self.symbol))
        # Current new owner may encounter exactly one stale old durable item;
        # existing verified native stale retirement, not a busy loop.
        first=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=term)
        if first.status=="STALE_NATIVE_CLAIM_RETIRED":first=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=term)
        self.assertEqual("CLAIMED",first.status);return first.claim
    def reserve_native(self,claim,attempt):
        if self.market=="KR":
            return self.reserve(claim,attempt)
        _,args=us_rt.hard_fixture(self.us,93,symbol="A");args.pop("now")
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","cycle","SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
        return self.runtime.reserve_hard_stop(claim,**args,identity=ident,attempt_id=attempt,client_order_key=attempt+"-key",
            writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True)
    reserve=kr_rt.KRRuntimeProtection.reserve
    def deferred(self,claim,attempt):
        key=dict(market=self.market,account=self.account)
        with self.engine.begin() as c:
            c.execute(sa.select(self.g.writer).where(self.g._where(self.g.writer,key)).with_for_update()).one()
            with ThreadPoolExecutor(max_workers=1) as pool:
                blocked=pool.submit(self.reserve_native,claim,attempt).result(timeout=2)
        self.assertEqual("DEFERRED_WRITER_CONTENTION",blocked.status)
        e=self.runtime._inbox.events
        with self.engine.connect() as c:
            row=c.execute(sa.select(e).where(e.c.identity==claim.identity)).mappings().one()
        self.assertEqual(("CLAIMED",claim.token,claim.term),(row["state"],row["token"],row["term"]))
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.dispatch_journal))

    def expired_case(self,market):
        self.setup_market(market)
        try:
            claim=self.native_claim();self.deferred(claim,"expired")
            self.now+=timedelta(seconds=31 if market=="KR" else 6)
            out=self.reserve_native(claim,"expired")
            self.assertNotEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
            self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.dispatch_journal))
            e=self.runtime._inbox.events
            with self.engine.connect() as c:
                row=c.execute(sa.select(e).where(e.c.identity==claim.identity)).mappings().one()
            # Existing expiry/no-order diagnostics only: no positive coverage.
            self.assertIsNone(row["coverage_proof"]);self.assertIsNone(row["coverage_digest"])
            print("V4_STAGE_A_EXPIRED_NATIVE",dict(market=market,status=out.status,event_state=row["state"],orders=0))
        finally:self.cleanup()
    def owner_case(self,market):
        self.setup_market(market)
        try:
            old=self.native_claim();self.deferred(old,"old")
            self.assertTrue(self.s.stop()) # actual fixture socket retirement; old caller returned.
            self.assertTrue(self.runtime._inbox.takeover(self.runtime._scope,Lane.PB1_PROTECTION,prior_term=1,new_term=2,
                isolated_owner_stopped=True))
            self.wire_start(self.runtime,[self.sub],term=2)
            self.assertNotEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_native(old,"old").status)
            self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.dispatch_journal))
            current=self.native_claim(2);self.assertNotEqual(old.token,current.token)
            self.assertNotEqual(old.item.event.generation,current.item.event.generation)
            out=self.reserve_native(current,"fresh")
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
            if market=="KR":ident=out.identity
            else:
                ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","cycle","SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
            p=self.runtime.arm_sell(identity=ident,symbol=self.symbol,attempt_id="fresh",writer_term=1,
                custody_snapshot_id="snap",verified_fresh_quote=True)
            self.assertIsNotNone(p);fake=FakeTransport()
            self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
            self.assertEqual(["fresh"],fake.requests)
            print("V4_STAGE_A_NATIVE_OWNER",dict(market=market,old_rejected=True,old_generation=old.item.event.generation,
                new_generation=current.item.event.generation,orders=1,duplicate=0))
        finally:self.cleanup()
    def test_kr_expired_native(self):self.expired_case("KR")
    def test_us_expired_native(self):self.expired_case("US")
    def test_kr_native_takeover(self):self.owner_case("KR")
    def test_us_native_takeover(self):self.owner_case("US")
