"""Held driver-only baseline: exact Stage A low-level defer is not scheduled."""
import os, unittest, sqlalchemy as sa
from threading import Event,Lock
from concurrent.futures import ThreadPoolExecutor
from time import monotonic,sleep
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.decision_events import Lane
from trader.execution_state import SemanticActionIdentity
from test_owned_us_session_driver import OwnedDriverTest
from test_owned_kr_session_driver import OwnedKRDriver

class US(OwnedDriverTest):
    def test_actual_deferral_orphan(self):
        self.prepare(int(os.environ["CC_V4_DRIVER_LOAD"]))
        rt=self.c.runtime;old,target,sibling=self.symbols[:3]
        self.assertEqual(1,self.receive(self.packet(old,93)).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one(old))
        claim=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        def reserve(c,key):
            symbol=c.item.event.symbol
            ident=SemanticActionIdentity("practice",self.c.account,"US",self.c.us.epoch,"US_STANDARD","cycle-"+symbol,
                "SELL:HARD_STOP_FULL_EXIT",self.c.us.trading_date)
            args=dict(self.witnesses[symbol][0],identity=ident,attempt_id=key,client_order_key=key,writer_term=1,
                custody_snapshot_id=self.snaps[symbol],verified_fresh_custody=True)
            return rt.reserve_hard_stop(c,**args),ident
        out,ident=reserve(claim,"original")
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        permit=rt.arm_sell(identity=ident,symbol=old,attempt_id="original",writer_term=1,
            custody_snapshot_id=self.snaps[old],verified_fresh_quote=True)
        self.assertIsNotNone(permit)
        calls=[];seen=Event()
        def evaluate(c):
            symbol=c.item.event.symbol
            if symbol!=target:return self.evaluate(c)
            out,_=reserve(c,"deferred")
            calls.append((c,out));seen.set()
            return out
        from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
        recovery=self.make_recovery(blocked=False)
        self.driver=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,recovery=recovery,
            evaluate=evaluate,urgent_inputs=lambda s:None,term=1,interval=.05,protection_workers=2)
        self.addCleanup(lambda:self.driver.stop(timeout=10))
        self.check_orphan(rt,self.c.g,permit,target,sibling,calls,seen,lambda s,m:self.push(s,m))
    def check_orphan(self,rt,g,permit,target,sibling,calls,seen,push):
        enter=Event();release=Event();fake=FakeTransport("lost_ack",entered=enter,release=release)
        e=rt._inbox.events
        def row():
            with g.engine.connect() as db:
                return db.execute(sa.select(e).where(e.c.identity==calls[0][0].identity)).mappings().one()
        with ThreadPoolExecutor(max_workers=1) as ex:
            active=ex.submit(rt.dispatch_sell_fake,permit,fake,verified_fresh_quote=True)
            try:
                self.assertTrue(enter.wait(3));self.assertTrue(self.driver.start())
                push(target,93)
                self.assertTrue(seen.wait(3),"actual driver did not return typed defer")
                self.assertEqual("DEFERRED_WRITER_CONTENTION",calls[0][1].status)
                before=dict(row())
                self.assertEqual(("CLAIMED",calls[0][0].token,calls[0][0].term),
                    (before["state"],before["token"],before["term"]))
                self.assertFalse(active.done())
                push(sibling,100)
            finally:release.set()
            self.assertEqual("FAKE_ACK_LOST",active.result(timeout=3))
        self.until(lambda:self.driver.health()["worker_state"]=="ACTIVE_THREADS")
        self.until(lambda:self.driver.health()["protection"].get(sibling,{}).get("count",0)>=1)
        sleep(.75)
        self.assertEqual(1,len(calls));self.assertEqual(before,dict(row()))
        self.assertEqual("ACTIVE_THREADS",self.driver.health()["worker_state"])
        with g.engine.connect() as db:
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(g.reservations).where(
                g.reservations.c.symbol==target)).scalar_one())
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(rt._sell.outcomes).where(
                rt._sell.outcomes.c.identity==calls[0][0].identity)).scalar_one())
        self.assertEqual(["original"],fake.requests)
        self.assertEqual([],self.fake.requests)
        print("OWNED_STAGE_A_ORPHAN",dict(market=rt._scope.market,n=len(self.symbols),typed_defer=True,
            retained_claim=True,callback_calls=len(calls),writer_released=True,owned_active=True,fake_orders=1,duplicate=0),flush=True)

class KR(OwnedKRDriver):
    check_orphan=US.check_orphan
    def test_actual_deferral_orphan(self):
        self.prepare(int(os.environ["CC_V4_DRIVER_LOAD"]))
        old,target,sibling=self.symbols[:3];rt=self.rt
        c=self.manual_native(old,93)
        def reserve(c,key):
            s=c.item.event.symbol
            args=self.witnesses[s]|dict(native_mark=float(c.item.quote.bid),native_tick_id="native-round-1",
                attempt_id=key,client_order_key="client-"+key,custody_snapshot_id=self.snaps[s])
            return rt.reserve_pb1_protection(c,**args)
        out=reserve(c,"original")
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        permit=rt.arm_sell(identity=out.identity,symbol=old,attempt_id="original",writer_term=1,
            custody_snapshot_id=self.snaps[old],verified_fresh_quote=True);self.assertIsNotNone(permit)
        calls=[];seen=Event()
        def evaluate(c):
            if c.item.event.symbol!=target:return self.evaluate(c)
            out=reserve(c,"deferred");calls.append((c,out));seen.set();return out
        self.create_driver(evaluate,blocked=False)
        self.driver._urgent_inputs=lambda s:None
        self.check_orphan(rt,self.g,permit,target,sibling,calls,seen,lambda s,m:self.push(s,m))
