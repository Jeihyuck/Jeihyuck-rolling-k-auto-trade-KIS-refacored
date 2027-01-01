"""Held driver-only candidate: exact Stage A marker retries a current claim."""
import os, unittest, sqlalchemy as sa
from threading import Event,Lock
from decimal import Decimal
from hashlib import sha256
from trader.settlement.schema import applications,evidence
from datetime import timedelta
from uuid import uuid4
import inspect
from concurrent.futures import ThreadPoolExecutor
from time import monotonic,sleep
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.decision_events import Lane
from trader.execution_state import SemanticActionIdentity
from test_owned_us_session_driver import OwnedDriverTest
from test_us_session_runtime import ack,receipt
from test_owned_kr_session_driver import OwnedKRDriver

class Modes:
    def test_urgent_retry(self):self.mode="urgent";self.test_actual_deferral_retry()
    def test_expired_retry(self):self.mode="expiry";self.test_actual_deferral_retry()
    def test_newer_retry(self):self.mode="newer";self.test_actual_deferral_retry()
    def test_token_retry(self):self.mode="token";self.test_actual_deferral_retry()
    def test_exception_retry(self):self.mode="exception";self.test_actual_deferral_retry()
    def test_stop_retry(self):self.mode="stop";self.test_actual_deferral_retry()
    def test_urgent_winner(self):self.mode="winner";self.test_actual_deferral_retry()
    def test_multi_retry(self):self.mode="multi";self.test_actual_deferral_retry()
    def test_long_retry_cap(self):self.mode="long";self.test_actual_deferral_retry()

class US(Modes,OwnedDriverTest):
    def test_actual_deferral_retry(self):
        self.prepare(int(os.environ["CC_V4_DRIVER_LOAD"]))
        rt=self.c.runtime;old,target,sibling=self.symbols[:3]
        multi=getattr(self,"mode","normal")=="multi"
        second=self.symbols[2] if multi else None
        if multi:sibling=self.symbols[3]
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
            if symbol not in (target,second):return self.evaluate(c)
            key="deferred" if symbol==target else "deferred2"
            broker="201" if symbol==target else "202"
            out,ident=reserve(c,key)
            calls.append((c,out,monotonic()));seen.set()
            if getattr(self,"mode","normal")=="exception" and out.status=="DEFERRED_WRITER_CONTENTION":raise RuntimeError("actual evaluator fails after defer")
            if out.status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED":
                p=rt.arm_sell(identity=ident,symbol=symbol,attempt_id=key,writer_term=1,
                    custody_snapshot_id=self.snaps[symbol],verified_fresh_quote=True)
                self.assertIsNotNone(p)
                self.assertEqual("FAKE_ACK_LOST",rt.dispatch_sell_fake(p,self.fake,verified_fresh_quote=True))
                self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(rt,ident,symbol,key,key,broker,"SELL"))
                for q in (4,10):rt.receipts.receive(identity=ident,symbol=symbol,attempt_id=key,
                    observation=receipt(ident,key,broker,"SELL",10,q,"93.00"),authoritative_fill=True)
            return None # never use evaluator return value as a scheduling proof
        from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
        recovery=self.make_recovery(blocked=False)
        self.driver=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,recovery=recovery,
            evaluate=evaluate,urgent_inputs=lambda s:None,term=1,interval=.05,protection_workers=2)
        self.addCleanup(lambda:self.driver.stop(timeout=10))
        self.target_urgent=lambda s:self.urgent_inputs(s) if s==target else None
        if getattr(self,'mode','normal')=='urgent':self.driver._urgent_inputs=self.target_urgent
        if getattr(self,"mode","normal")=="long":self.check_long(rt,self.c.g,target,sibling,calls,lambda s,m:self.push(s,m))
        elif multi:self.check_multi(rt,self.c.g,permit,(target,second),sibling,calls,lambda s,m:self.push(s,m))
        else:self.check_retry(rt,self.c.g,permit,target,sibling,calls,seen,lambda s,m:self.push(s,m))
    def check_long(self,rt,g,target,sibling,calls,push):
        # Independent actual PG writer holder, not a claim that a physical
        # callback survives >5s (the existing FakeTransport gate has 5s cap).
        account=sha256(rt._scope.account.encode()).hexdigest()
        e=rt._inbox.events
        with g.engine.begin() as db:
            db.execute(sa.select(g.writer).where(g._where(g.writer,dict(market=rt._scope.market,account=account))).with_for_update()).one()
            self.assertTrue(self.driver.start());push(target,93)
            self.until(lambda:len(calls)>=1)
            first=monotonic()
            with g.engine.connect() as read:
                before=dict(read.execute(sa.select(e).where(e.c.identity==calls[0][0].identity)).mappings().one())
            sleep(5.5)
            self.assertGreaterEqual(monotonic()-first,5.5)
            self.assertGreaterEqual(len(calls),2);self.assertLessEqual(len(calls),13)
            self.assertTrue(all(x[1].status=="DEFERRED_WRITER_CONTENTION" and x[0]==calls[0][0] for x in calls))
            self.assertTrue(all(b[2]-a[2]>=.24 for a,b in zip(calls,calls[1:])))
            self.assertNotIn(target,self.driver._writer_deferred);self.assertNotIn(target,self.driver._writer_retry_inflight)
            count=len(calls)
        push(sibling,100)
        self.until(lambda:self.driver.health()["protection"].get(sibling,{}).get("count",0)>=1)
        sleep(.6)
        self.assertEqual(count,len(calls));self.assertEqual([],self.fake.requests)
        self.assertIn(self.driver.health()["symbol_faults"].get(target),("WRITER_DEFER_EXPIRED_RETAINED","WRITER_DEFER_RETRY_UNPROVEN_RETAINED"))
        with g.engine.connect() as db:
            self.assertEqual(before,dict(db.execute(sa.select(e).where(e.c.identity==calls[0][0].identity)).mappings().one()))
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(g.reservations).where(g.reservations.c.symbol==target)).scalar_one())
        print("OWNED_STAGE_A_LONG_CAP",dict(market=rt._scope.market,n=len(self.symbols),held_ms=(monotonic()-first)*1000,
            callbacks=count,max_allowed=13,retained=True,post_release_callback=0,new_orders=0,duplicate=0),flush=True)
    def check_multi(self,rt,g,permit,targets,sibling,calls,push):
        enter=Event();release=Event();original=FakeTransport("lost_ack",entered=enter,release=release)
        started=monotonic()
        def grouped():
            return {s:[x for x in list(calls) if x[0].item.event.symbol==s] for s in targets}
        with ThreadPoolExecutor(max_workers=1) as ex:
            active=ex.submit(rt.dispatch_sell_fake,permit,original,verified_fresh_quote=True)
            try:
                self.assertTrue(enter.wait(3));self.assertTrue(self.driver.start())
                for s in targets:push(s,93)
                self.until(lambda:all(len(rows)>=1 for rows in grouped().values()))
                self.until(lambda:all(len(rows)>=3 for rows in grouped().values()))
                self.assertFalse(active.done())
                prior=grouped()
                for rows in prior.values():
                    self.assertTrue(all(x[1].status=="DEFERRED_WRITER_CONTENTION" for x in rows))
                    self.assertTrue(all(b[2]-a[2]>=.24 for a,b in zip(rows,rows[1:])))
                    self.assertTrue(all(x[0]==rows[0][0] for x in rows))
                with g.engine.connect() as db:
                    self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(g.reservations).where(
                        g.reservations.c.symbol.in_(targets))).scalar_one())
                self.assertEqual([],self.fake.requests)
                push(sibling,100)
            finally:release.set()
            self.assertEqual("FAKE_ACK_LOST",active.result(timeout=3))
        self.until(lambda:self.driver.health()["protection"].get(sibling,{}).get("count",0)>=1)
        def fully_settled():
            with g.engine.connect() as db:
                rows=db.execute(sa.select(g.reservations.c.filled).where(g.reservations.c.symbol.in_(targets))).scalars().all()
                return sorted(rows)==[10,10]
        self.until(fully_settled,seconds=15)
        scope=rt._scope;account=sha256(scope.account.encode()).hexdigest()
        clients=["deferred","deferred2"] if scope.market=="US" else ["client-deferred","client-deferred2"]
        def scoped(table):
            return (table.c.env=="practice",table.c.market==scope.market,table.c.account_scope==account,
                table.c.trading_epoch_id==scope.epoch,table.c.strategy_owner==("US_STANDARD" if scope.market=="US" else "PB1"),
                table.c.broker_trade_date==scope.trading_date,table.c.side=="SELL",table.c.client_order_key.in_(clients))
        def applied():
            with g.engine.connect() as db:
                return db.execute(sa.select(sa.func.count()).select_from(g.receipts).where(
                    g.receipts.c.attempt_id.in_(("deferred","deferred2")),g.receipts.c.state=="APPLIED")).scalar_one()==4
        self.until(applied,seconds=15);sleep(.35)
        with g.engine.connect() as db:
            apps=db.execute(sa.select(applications).where(*scoped(applications))).mappings().all()
            ev=db.execute(sa.select(evidence).where(*scoped(evidence))).mappings().all()
            self.assertEqual((2,4),(len(apps),len(ev)))
            for symbol,client in zip(targets,clients):
                app=next(a for a in apps if a["client_order_key"]==client)
                rows=[x for x in ev if x["client_order_key"]==client]
                self.assertEqual(("cycle-"+symbol,10,Decimal("930"),10,"CONFIRMED"),(
                    app["position_cycle_id"],app["applied_qty"],app["applied_notional"],app["priced_qty"],app["price_status"]))
                self.assertCountEqual([4,10],[x["confirmed_cumulative_qty"] for x in rows])
                self.assertTrue(all(x["settlement_key"]==app["settlement_key"] and x["position_cycle_id"]=="cycle-"+symbol for x in rows))
                self.assertEqual(app["last_evidence_id"],next(x["evidence_id"] for x in rows if x["confirmed_cumulative_qty"]==10))
            self.assertCountEqual([("deferred","APPLIED")]*2+[("deferred2","APPLIED")]*2,
                db.execute(sa.select(g.receipts.c.attempt_id,g.receipts.c.state).where(g.receipts.c.attempt_id.in_(("deferred","deferred2")))).all())
            self.assertCountEqual([(s,0,0) for s in targets],db.execute(sa.select(g.custody.c.symbol,g.custody.c.holding,g.custody.c.orderable).where(
                g.custody.c.market==scope.market,g.custody.c.account==account,g.custody.c.symbol.in_(targets))).all())
        after=grouped()
        for rows in after.values():
            self.assertEqual(1,sum(x[1].status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED" for x in rows))
            self.assertTrue(all(x[0]==rows[0][0] for x in rows))
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",rows[-1][1].status)
            self.assertTrue(all(b[2]-a[2]>=.24 for a,b in zip(rows,rows[1:])))
        self.assertCountEqual(["deferred","deferred2"],self.fake.requests)
        self.assertEqual(["original"],original.requests)
        self.assertTrue(all(len(rows)<=12 for rows in after.values()))
        print("OWNED_STAGE_A_MULTI",dict(market=rt._scope.market,n=len(self.symbols),concurrent_deferred=2,
            calls={s:len(rows) for s,rows in after.items()},min_interval_ms=min((b[2]-a[2])*1000 for rows in after.values() for a,b in zip(rows,rows[1:])),
            elapsed_ms=(monotonic()-started)*1000,sibling_hold=True,settled_qty=20,settled_gross=1860,applications=2,evidence=4,applied_receipts=4,custody_zero=2,orders=3,duplicate=0),flush=True)
    def check_retry(self,rt,g,permit,target,sibling,calls,seen,push):
        enter=Event();release=Event();fake=FakeTransport("lost_ack",entered=enter,release=release)
        e=rt._inbox.events
        def row():
            with g.engine.connect() as db:
                return db.execute(sa.select(e).where(e.c.identity==calls[0][0].identity)).mappings().one()
        mode=getattr(self,"mode","normal")
        paused=Event();resume=Event()
        winner_pause=Event();winner_resume=Event();winner_done=Event();allow_ordinary=Event()
        if mode=="winner":
            actual_claim=self.driver._claim;actual_schedule=self.driver._schedule_writer_retry;actual_execute=self.driver._execute
            def execute_record(claim,**kwargs):
                result=actual_execute(claim,**kwargs)
                if claim.item.event.symbol==target and result=='WRITER_DEFER_RETRY_SCHEDULED':winner_done.set()
                return result
            self.driver._execute=execute_record
            def schedule_pause(marker,previous):
                result=actual_schedule(marker,previous)
                if result and marker.claim.item.event.symbol==target and not winner_pause.is_set():
                    winner_pause.set();self.assertTrue(winner_resume.wait(4))
                return result
            self.driver._schedule_writer_retry=schedule_pause
            self.driver._claim=lambda lane:("TEST_ONLY_PAUSE_OLD_ORDINARY" if lane is Lane.PB1_PROTECTION and seen.is_set() and not allow_ordinary.is_set() else actual_claim(lane))
        if mode=="urgent":
            original_claim=self.driver._claim
            self.driver._claim=lambda lane:("TEST_ONLY_URGENT_FIRST" if lane is Lane.PB1_PROTECTION and not seen.is_set() else original_claim(lane))
        if mode in ("expiry","newer","token"):
            actual=self.driver._run_writer_retry
            def pause_due(hint):
                paused.set();self.assertTrue(resume.wait(4));return actual(hint)
            self.driver._run_writer_retry=pause_due
        if mode=="stop":
            actual=self.driver._native_active
            def pause_native():
                ok=actual();f=inspect.currentframe().f_back
                if f.f_code.co_name=="_execute" and f.f_locals.get("writer_retry") is not None:
                    paused.set();self.assertTrue(resume.wait(4))
                return ok
            self.driver._native_active=pause_native
        with ThreadPoolExecutor(max_workers=2) as ex:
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
                if mode=="urgent":self.assertIs(before["urgent_hard"],True)
                if mode=="exception":
                    self.until(lambda:self.driver.health()["symbol_faults"].get(target)=="RuntimeError")
                    self.assertNotIn(target,self.driver._writer_deferred)
                else:self.until(lambda:target in self.driver._writer_deferred or paused.is_set())
                if mode=="winner":self.assertTrue(winner_pause.wait(3))
                if mode in ("normal","urgent","exception"):push(sibling,100)
            finally:release.set()
            self.assertEqual("FAKE_ACK_LOST",active.result(timeout=3))
            try:
                if mode=="winner":
                    self.driver._urgent_inputs=self.target_urgent
                    push(target,92)
                    self.until(lambda:len(calls)>=2 and self.driver.health()["protection"].get(target,{}).get("count",0)>=1)
                    self.assertNotEqual(calls[0][0].token,calls[1][0].token)
                    self.assertGreater(calls[1][0].item.event.sequence,calls[0][0].item.event.sequence)
                    self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",calls[1][1].status)
                    winner_resume.set()
                    self.assertTrue(winner_done.wait(3))
                    self.assertNotIn(target,self.driver.health()["symbol_faults"])
                    self.assertEqual(["deferred"],self.fake.requests)
                    self.assertEqual("PENDING",row()["state"])
                    print("OWNED_STAGE_A_NEWER_URGENT_WINNER",dict(market=rt._scope.market,n=len(self.symbols),old_marker_paused=True,new_urgent=True,stale_fault=False,orders=2,duplicate=0),flush=True)
                    return
                if mode in ("expiry","newer","token","stop"):
                    self.assertTrue(paused.wait(3))
                    if mode=="expiry":
                        if rt._scope.market=="KR":self.t.now+=timedelta(seconds=31)
                        else:self.c.now+=timedelta(seconds=6)
                    elif mode=="newer":
                        push(target,100)
                        def newer():
                            q=self.driver._bridge._supervisor.gate.read(rt._scope,target,now=self.driver._source_clock(),
                                max_source_age=timedelta(seconds=5),max_observed_age=timedelta(seconds=5),require_two_sided=False)
                            return q is not None and q.event.sequence>calls[0][0].item.event.sequence
                        self.until(newer)
                    elif mode=="token":
                        altered=uuid4().hex
                        with g.engine.begin() as db:
                            self.assertEqual(1,db.execute(e.update().where(e.c.identity==calls[0][0].identity,e.c.token==before["token"]).values(token=altered)).rowcount)
                        before["token"]=altered
                    else:
                        stopping=ex.submit(self.driver.stop,timeout=10)
                        self.until(lambda:self.driver._stop.is_set())
                        resume.set()
                        self.assertEqual("STOPPED",stopping.result(timeout=12).status)
            finally:resume.set();winner_resume.set();allow_ordinary.set()
        if mode not in ("normal","urgent"):
            if mode=="exception":self.until(lambda:self.driver.health()["protection"].get(sibling,{}).get("count",0)>=1)
            if mode in ("expiry","newer","token"):
                self.until(lambda:self.driver.health()["symbol_faults"].get(target)=="WRITER_DEFER_RETRY_UNPROVEN_RETAINED")
            sleep(.4)
            self.assertEqual(1,len(calls));self.assertEqual(before,dict(row()))
            self.assertEqual([],self.fake.requests)
            self.assertNotIn(target,self.driver._writer_deferred)
            with g.engine.connect() as db:
                self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(g.reservations).where(
                    g.reservations.c.symbol==target)).scalar_one())
            if mode=="stop":
                old_driver=self.driver
                if rt._scope.market=="US":
                    from test_owned_us_session_driver import NativeSubscription,IsolatedWSReconnectCoordinator
                    from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
                    self.wire_start(rt,[NativeSubscription(s,"NASDAQ") for s in self.symbols],term=2)
                    newer=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,recovery=self.make_recovery(blocked=False,owner="writer-retry-successor"),evaluate=self.evaluate,urgent_inputs=lambda s:None,term=1,interval=.05)
                    self.driver=newer
                    self.addCleanup(lambda:newer.stop(timeout=10))
                else:
                    from trader.compact_core_v4.native_ws_ingress import NativeSubscription
                    self.w.wire_start(rt,[NativeSubscription(s) for s in self.symbols+(self.candidate,)],term=2)
                    newer=self.create_driver(self.evaluate,blocked=False);newer._urgent_inputs=lambda s:None
                self.assertTrue(newer.start());push(sibling,100)
                self.until(lambda:newer.health()["protection"].get(sibling,{}).get("count",0)>=1)
                self.assertEqual({},newer._writer_deferred);self.assertEqual({},old_driver._writer_deferred)
                self.assertEqual(2,newer._bridge._supervisor.owner.term)
                self.assertEqual(before,dict(row()));self.assertEqual([],self.fake.requests)
                self.assertEqual("STOPPED",newer.stop(timeout=10).status)
            print("OWNED_STAGE_A_RETRY_NEGATIVE",dict(market=rt._scope.market,n=len(self.symbols),mode=mode,
                retained=True,callback_calls=1,new_orders=0,duplicate=0),flush=True)
            return
        self.until(lambda:self.driver.health()["worker_state"]=="ACTIVE_THREADS")
        self.until(lambda:self.driver.health()["protection"].get(sibling,{}).get("count",0)>=1)
        self.until(lambda:len(calls)>=2 and len(self.fake.requests)==1)
        self.until(lambda:row()["state"]=="DONE")
        def filled():
            with g.engine.connect() as db:
                return db.execute(sa.select(g.reservations.c.filled).where(g.reservations.c.attempt_id=="deferred")).scalar_one_or_none()==10
        self.until(filled,seconds=15)
        self.assertEqual(calls[0][0],calls[1][0])
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",calls[1][1].status)
        sleep(.35)
        self.assertEqual(2,len(calls))
        with g.engine.connect() as db:
            self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(g.reservations).where(
                g.reservations.c.symbol==target)).scalar_one())
            self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(rt._sell.outcomes).where(
                rt._sell.outcomes.c.identity==calls[0][0].identity)).scalar_one())
        self.assertEqual(["original"],fake.requests)
        self.assertEqual(["deferred"],self.fake.requests)
        print("OWNED_STAGE_A_RETRY",dict(market=rt._scope.market,n=len(self.symbols),typed_defer=True,
            exact_same_claim=True,mode=mode,callback_calls=len(calls),writer_released=True,owned_active=True,fake_orders=2,duplicate=0),flush=True)

class KR(Modes,OwnedKRDriver):
    check_retry=US.check_retry
    check_multi=US.check_multi
    check_long=US.check_long
    def test_actual_deferral_retry(self):
        self.prepare(int(os.environ["CC_V4_DRIVER_LOAD"]))
        old,target,sibling=self.symbols[:3];rt=self.rt
        multi=getattr(self,"mode","normal")=="multi"
        second=self.symbols[2] if multi else None
        if multi:sibling=self.symbols[3]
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
            symbol=c.item.event.symbol
            if symbol not in (target,second):return self.evaluate(c)
            key="deferred" if symbol==target else "deferred2";broker="0000000201" if symbol==target else "0000000202"
            out=reserve(c,key);calls.append((c,out,monotonic()));seen.set()
            if getattr(self,"mode","normal")=="exception" and out.status=="DEFERRED_WRITER_CONTENTION":raise RuntimeError("actual evaluator fails after defer")
            if out.status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED":
                p=rt.arm_sell(identity=out.identity,symbol=symbol,attempt_id=key,writer_term=1,
                    custody_snapshot_id=self.snaps[symbol],verified_fresh_quote=True)
                self.assertIsNotNone(p)
                self.assertEqual("FAKE_ACK_LOST",rt.dispatch_sell_fake(p,self.fake,verified_fresh_quote=True))
                client=self.ack(out.identity,symbol,key,broker)
                for q in (4,10):
                    book=self.native_book(symbol,broker,10,q,q*93,93)
                    rt.receipts.receive_sell(identity=out.identity,symbol=symbol,attempt_id=key,client_key=client,broker_order_no=broker,book=book)
            return None
        self.create_driver(evaluate,blocked=False)
        urgent=self.driver._urgent_inputs
        self.target_urgent=lambda s:urgent(s) if s==target else None
        self.driver._urgent_inputs=self.target_urgent if getattr(self,'mode','normal')=='urgent' else lambda s:None
        if getattr(self,"mode","normal")=="long":self.check_long(rt,self.g,target,sibling,calls,lambda s,m:self.push(s,m))
        elif multi:self.check_multi(rt,self.g,permit,(target,second),sibling,calls,lambda s,m:self.push(s,m))
        else:self.check_retry(rt,self.g,permit,target,sibling,calls,seen,lambda s,m:self.push(s,m))
