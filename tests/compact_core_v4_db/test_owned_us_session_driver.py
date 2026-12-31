"""Exact isolated owned US driver: real thread ownership, native fixture source.

No live scheduler/order transport. Baseline lacks autonomous composition;
candidate is evaluated with the same existing native policy and gateway.
"""
from datetime import timedelta
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from threading import Event,Lock,current_thread
from time import monotonic,sleep
import os
import unittest

import sqlalchemy as sa

from hashlib import sha256
import test_us_prepared_lifecycle as lifecycle
import test_isolated_ws_supervisor as wire
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSPhase
from trader.compact_core_v4.ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
from test_native_quote_runtime_bridge import BridgeFixture
from test_balance_poll import witness
from test_us_session_runtime import at,ack,receipt
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Lane,ClockSource
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery
from trader.compact_core_v4.recovery_cadence import IsolatedRecoveryCadence
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.settlement.schema import applications


class OwnedDriverTest(BridgeFixture,unittest.TestCase):
    def wire_start(self,rt,subs,*,term=1,cap=4,acknowledge=True):
        # Existing reconnect coordinator owns actual socket construction and
        # durable generation admission. The candidate only owns its active
        # bridge worker lifecycle; no competing socket or implicit takeover.
        if not hasattr(self,"registry"):
            self.registry=IsolatedWSLeaseRegistry(self.engine,fixture_clock=lambda:1_800_000_000.)
            self.registry.metadata.drop_all(self.engine);self.registry.metadata.create_all(self.engine)
            self.gate=ScopedWSOwner()
        self.socket=FixtureNativeSocket()
        self.coordinator=IsolatedWSReconnectCoordinator(registry=self.registry,gate=self.gate,runtime=rt,
            subscriptions=subs,transport_factory=lambda:self.socket,owner_id="owned-driver-fixture",
            credential_fingerprint=sha256(b"fixture-driver").hexdigest(),max_subscriptions=len(subs),capacity_per_symbol=cap)
        status=self.coordinator.step(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,
            verified_owner=True,now_mono=0.)
        self.assertEqual("STARTED" if term==1 else "RECONNECTED",status)
        self.s,self.bridge=self.coordinator.supervisor,self.coordinator.bridge
        self.assertEqual(term,self.s.owner.term)
        for i,sub in enumerate(subs if acknowledge else ()):
            key=self.s.send_step(now_mono=float(i))
            self.assertEqual(sub.key(rt._scope.market),key)
            self.socket.incoming.append(wire.ack(key))
            self.assertEqual("ACK",self.bridge.receive_step(received_at=self.now,now_mono=i+.1).ingress_status)
        self.t=len(subs)+1

    def prepare(self,n,*,acknowledge=True,include_candidate=False,preserve_now=False):
        c=lifecycle.PreparedLifecycle("test_full_lifecycle_5")
        c.setUp();self.addCleanup(c.tearDown);c.prepare(n)
        self.c=c;self.engine=c.engine
        if not preserve_now:c.now=at(10,25,day=c.us.trading_date)
        self.now=c.now
        subs=c.held+((c.symbol,) if include_candidate else ())
        self.wire_start(c.runtime,[NativeSubscription(s,"NASDAQ") for s in subs],cap=4,acknowledge=acknowledge)
        self.addCleanup(self.wire_end)
        self.hp=c.holdings();self.symbols=c.held;self.fake=FakeTransport("lost_ack")
        self.results=[];self.digests=[];self.signal_ms=[];self.lock=Lock();self.starts={}
        self.witnesses={}
        for symbol in self.symbols:
            _,a=hard_fixture(c.us,100,symbol=symbol,cycle="cycle-"+symbol,qty=10,orderable=10)
            a.pop("now");a["holdings"]=self.hp
            risk=dict(scope=c.us,symbol=symbol,contract_sha=a["evidence"]["contract_sha"],
                verified_native_risk_row=True,pilot_enabled=False)
            runner=a["evidence"]|dict(verified_high=100.,high_verified=True,trend_state="HEALTHY",
                trend_verified=True,partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
                atr_evidence={"valid":True,"atr14":1.,"two_completed_below_stop":False,"stop":90.})
            self.witnesses[symbol]=(a,risk,runner)
        self.refresh()

    def refresh(self):
        c=self.c
        result=c.runtime.refresh_pb1_balance_source(read_balance=lambda scope:witness(scope,c.account,c.now,
            tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in self.hp.proven)))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
        self.snaps=dict(result.snapshots)

    def packet(self,symbol,mark):
        # Prove exchange clock differs from independent receipt clock.
        return self.c.native_packet(symbol,self.c.now-timedelta(seconds=1),mark)

    def push(self,symbol,mark):
        self.starts[symbol]=monotonic()
        self.socket.incoming.append(self.packet(symbol,mark))

    def until(self,condition,seconds=10):
        deadline=monotonic()+seconds
        while monotonic()<deadline:
            if condition():return
            sleep(.01)
        self.fail("owned worker progress timeout: "+str(self.driver.health() if hasattr(self,"driver") else ""))

    def seed_old(self,symbol,attempt,broker,*,bind):
        c=self.c;rt=c.runtime
        self.assertEqual(1,self.receive(self.packet(symbol,93)).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one(symbol))
        claim=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        self.assertIsNotNone(claim)
        ident=self.reserve_send(claim,attempt,broker,bind=bind,fill=False)
        self.assertIsNotNone(ident)

    def reserve_send(self,claim,attempt,broker,*,bind,fill):
        c=self.c;rt=c.runtime;symbol=claim.item.event.symbol
        a,_,_=self.witnesses[symbol]
        ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+symbol,
            "SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        outcome=rt.reserve_hard_stop(claim,**a,identity=ident,attempt_id=attempt,client_order_key=attempt,
            writer_term=1,custody_snapshot_id=self.snaps[symbol],verified_fresh_custody=True)
        if outcome.status!="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED":return None
        permit=rt.arm_sell(identity=ident,symbol=symbol,attempt_id=attempt,writer_term=1,
            custody_snapshot_id=self.snaps[symbol],verified_fresh_quote=True)
        if permit is None:return None
        status=rt.dispatch_sell_fake(permit,self.fake,verified_fresh_quote=True)
        if status!="FAKE_ACK_LOST":return None
        self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_sell_fake(permit,self.fake,verified_fresh_quote=True))
        if bind:self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(rt,ident,symbol,attempt,attempt,broker,"SELL"))
        if fill:
            with self.lock:self.signal_ms.append((monotonic()-self.starts[symbol])*1000)
            for qty in (4,10):
                d=rt.receipts.receive(identity=ident,symbol=symbol,attempt_id=attempt,
                    observation=receipt(ident,attempt,broker,"SELL",10,qty,"93.00"),authoritative_fill=True)
                with self.lock:self.digests.append(d)
        return ident

    def urgent_inputs(self,symbol):
        return self.witnesses.get(symbol,(None,None,None))[0] if symbol in self.snaps else None

    def evaluate(self,claim):
        c=self.c;event=claim.item.event;symbol=event.symbol
        self.assertEqual(ClockSource.NATIVE_EXCHANGE,event.clock_source)
        self.assertEqual(1,(event.observed_at-event.source_at).total_seconds())
        a,risk,runner=self.witnesses[symbol]
        if claim.item.quote.bid>=Decimal(94):
            status=c.runtime.complete_pb1_hold(claim,**a,risk_witness=risk,
                runner_evidence=runner,custody_snapshot_id=self.snaps[symbol])
        else:
            i=self.symbols.index(symbol);status="SELL_ATTEMPT"
            self.reserve_send(claim,f"stop-{i:02d}",str(200+i),bind=True,fill=True)
        with self.lock:self.results.append((symbol,status))

    def make_recovery(self,*,blocked,owner="owned-session-driver",block_balance=True):
        c=self.c;self.boundary_entered=Event();self.boundary_release=Event()
        self.boundary_balance_returned=Event()
        def source(**kw):
            if block_balance:
                self.boundary_entered.set()
                if blocked:self.assertTrue(self.boundary_release.wait(30),"blocked fixture timed out")
                return None
            # Exact independent balance source finishes before we block the
            # original-order lookup. A concurrent source GET is forbidden
            # while the old balance callback is itself physically active.
            result=witness(c.us,c.account,c.now,tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in self.hp.proven))
            self.boundary_balance_returned.set()
            return result
        def original(**kw):
            if block_balance:self.fail("unproven boundary balance")
            self.boundary_entered.set()
            if blocked:self.assertTrue(self.boundary_release.wait(30),"blocked fixture timed out")
            return None
        worker=IsolatedBoundaryRecovery(c.g,read_balance=source,read_original=original,now=lambda:c.now)
        return IsolatedRecoveryCadence(receipt_runtime=c.runtime.receipts,boundary_worker=worker,
            owner_generation=owner,phase="AM_START",current_interval=.05,
            audit_interval=.2,boundary_interval=60)

    def test_exact_baseline_absence(self):
        if os.getenv("CC_V4_DRIVER_EXPECT_BASELINE")!="1":self.skipTest("baseline only")
        self.prepare(5)
        before=self.c.count(self.c.runtime._inbox.events)
        self.push(self.symbols[0],100)
        # Existing bridge and runtime constructors do not own an independent
        # receiver, claim or recovery loop. No callback is invoked by caller.
        sleep(.10)
        self.assertEqual(before,self.c.count(self.c.runtime._inbox.events))
        self.assertEqual([],self.fake.requests)
        with self.assertRaises(ModuleNotFoundError):
            from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
        print("BASELINE_AUTONOMOUS_PROTECTION_DRIVER_ABSENT",flush=True)

    def test_owned_native_workers_with_blocked_stage4(self):
        if os.getenv("CC_V4_DRIVER_EXPECT_BASELINE")=="1" or os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("isolated PG candidate driver only")
        from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
        n=int(os.environ.get("CC_V4_DRIVER_LOAD","5"));self.prepare(n);c=self.c
        self.seed_old(self.symbols[0],"a-old","101",bind=True)
        self.seed_old(self.symbols[1],"b-unknown","102",bind=False)
        self.refresh()
        recovery=self.make_recovery(blocked=True,block_balance=False)
        self.driver=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,recovery=recovery,evaluate=self.evaluate,
            urgent_inputs=self.urgent_inputs,term=1,interval=.05,protection_workers=2)
        self.addCleanup(lambda:self.driver.stop(timeout=10))
        self.addCleanup(self.boundary_release.set)
        healthy=self.symbols[2:]
        for symbol in healthy:self.push(symbol,100)
        self.assertTrue(self.driver.start())
        self.assertTrue(self.boundary_entered.wait(5))
        self.assertTrue(self.boundary_balance_returned.is_set())
        self.assertEqual("DRIVER_OWNS_BRIDGE",self.coordinator.step(phase=WSPhase.TRADE_AM,subscriber_enabled=True,
            native_network_allowed=True,verified_owner=True,now_mono=monotonic()))
        competitor=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,recovery=recovery,
            evaluate=self.evaluate,urgent_inputs=self.urgent_inputs,term=1)
        self.assertFalse(competitor.start())
        self.until(lambda:all(self.driver.health()["protection"].get(s,{}).get("count",0)>=1 for s in healthy))
        # A second distinct native event confirms an actual observed wall
        # completion gap. No direct receive/dispatch/claim call by the test.
        c.now=self.now=c.now+timedelta(seconds=2);self.refresh()
        for symbol in healthy:self.push(symbol,100)
        self.until(lambda:all(self.driver.health()["protection"].get(s,{}).get("count",0)>=2 for s in healthy))
        before=self.driver.health()
        self.assertTrue(all(before["protection"][s]["max_gap_ms"]<10000 for s in healthy))
        self.assertTrue(before["lanes"]["boundary"]["active"])
        c.now=self.now=c.now+timedelta(seconds=2);self.refresh()
        for symbol in healthy:self.push(symbol,93)
        self.until(lambda:len(self.digests)==2*(n-2),seconds=20)
        def full_settled():
            with c.engine.connect() as db:
                return db.execute(sa.select(sa.func.count()).select_from(applications).where(
                    applications.c.applied_qty==10,applications.c.priced_qty==10)).scalar_one()==n-2
        self.until(full_settled,seconds=20)
        self.assertEqual(n,len(self.fake.requests));self.assertEqual(n,len(set(self.fake.requests)))
        self.assertTrue(self.driver.health()["lanes"]["boundary"]["active"])
        self.assertEqual(0,c.count(c.g.cancel_proofs))
        with c.engine.connect() as db:
            self.assertCountEqual([(10,Decimal(930))]*(n-2),
                db.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).all())
        stopped=self.driver.stop(timeout=.05)
        self.assertEqual("STOP_PENDING",stopped.status);self.assertIn("boundary",stopped.pending)
        self.assertTrue(self.s.gate.is_current(self.s.owner))
        self.assertEqual("DRIVER_OWNS_BRIDGE",self.coordinator.step(phase=WSPhase.TRADE_AM,subscriber_enabled=True,
            native_network_allowed=True,verified_owner=True,now_mono=monotonic()))
        self.boundary_release.set()
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.assertFalse(self.s.gate.is_current(self.s.owner))
        self.assertFalse(self.driver.start())
        # Restart with exact old lease stopped, no false order/receipt replay.
        hp=verify_holdings(scope=c.us,broker_rows=tuple(BrokerHolding(c.us,s,10,10) for s in self.symbols[:2]),
            ledger_rows=tuple(OwnershipWitness(c.us,s,"US_STANDARD","cycle-"+s,10) for s in self.symbols[:2]),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        c.restart(hp,c.expected)
        for d in self.digests:self.assertEqual("APPLIED",c.runtime.receipts.drain(d))
        self.wire_start(c.runtime,[NativeSubscription(s,"NASDAQ") for s in self.symbols[:2]],term=2)
        second=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,recovery=self.make_recovery(blocked=False),
            evaluate=lambda claim:self.fail("no new native input after restart"),
            urgent_inputs=lambda symbol:None,term=1,interval=.05)
        self.assertTrue(second.start());self.assertEqual("STOPPED",second.stop(timeout=10).status)
        self.assertEqual(n,c.count(c.g.dispatch_journal));self.assertEqual(n-2,c.count(applications))
        print("OWNED_NATIVE_STAGE4_DRIVER",dict(load=n,healthy=n-2,hold_events=2*(n-2),
            max_actual_completion_gap_ms=max(before["protection"][s]["max_gap_ms"] for s in healthy),
            max_native_signal_submit_ms=max(self.signal_ms),fake_sells=n,duplicates=0,unresolved=2,
            clean_stop_restart=True,distinct_exchange_receipt_s=1),flush=True)

    def test_unproven_callback_never_counts_and_worker_error_isolated(self):
        if os.getenv("CC_V4_DRIVER_EXPECT_BASELINE")=="1":self.skipTest("candidate driver only")
        from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
        self.prepare(5);c=self.c
        if os.getenv("CC_V4_ISOLATED_PG")!="1":
            with self.assertRaises(ValueError):IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,
                recovery=self.make_recovery(blocked=False),urgent_inputs=lambda s:None,evaluate=lambda claim:None,term=1)
            return
        bad,other=self.symbols[:2];self.driver=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,
            recovery=self.make_recovery(blocked=False),urgent_inputs=lambda s:None,
            evaluate=lambda claim: (_ for _ in ()).throw(RuntimeError("injected evaluation")) if claim.item.event.symbol==bad
                else "FAKE_SUCCESS_RETURN_WITHOUT_DURABLE_OUTCOME",
            term=1,interval=.05)
        self.addCleanup(lambda:self.driver.stop(timeout=10))
        self.push(bad,100);self.push(other,100)
        self.assertTrue(self.driver.start())
        self.until(lambda: set(self.driver.health()["symbol_faults"])>= {bad,other})
        health=self.driver.health()
        self.assertEqual("RuntimeError",health["symbol_faults"][bad])
        self.assertEqual("CLAIM_UNRESOLVED",health["symbol_faults"][other])
        self.assertEqual({},health["protection"])
        self.assertEqual(0,c.count(c.g.reservations));self.assertEqual(0,c.count(c.g.dispatch_journal))
        self.assertEqual("DRIVER_FENCED_STOP_REQUIRED",self.coordinator.step(phase=WSPhase.PREP_SCAN,
            subscriber_enabled=False,native_network_allowed=True,verified_owner=False,now_mono=monotonic()))
        self.assertFalse(self.s.gate.is_current(self.s.owner))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)

    def auto_ack(self,driver,expected):
        for i in range(len(expected)):
            self.until(lambda:len(self.socket.submitted)>i,seconds=5)
            key=self.socket.submitted[i]
            self.socket.incoming.append(wire.ack(key))
        self.until(lambda:driver.health()["subscription_ready"],seconds=5)

    def test_owned_send_ack_and_fresh_readiness(self):
        if os.getenv("CC_V4_DRIVER_EXPECT_BASELINE")=="1" or os.getenv("CC_V4_ISOLATED_PG")!="1":
            self.skipTest("isolated PG candidate driver only")
        from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
        self.prepare(5,acknowledge=False)
        self.assertEqual([],self.socket.submitted)
        driver=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,recovery=self.make_recovery(blocked=False),
            evaluate=self.evaluate,urgent_inputs=self.urgent_inputs,term=1,interval=.05)
        self.driver=driver;self.addCleanup(lambda:driver.stop(timeout=10))
        self.assertTrue(driver.start())
        self.until(lambda:driver.health()["durable_roster_current"])
        h=driver.health();self.assertFalse(h["native_current"]);self.assertEqual("ACK_PENDING",h["state"])
        self.assertTrue(h["owner_current"])
        self.auto_ack(driver,self.symbols)
        h=driver.health();self.assertFalse(h["native_current"]);self.assertEqual("WAIT_FRESH_NATIVE",h["state"])
        for symbol in self.symbols:self.push(symbol,100)
        self.until(lambda:driver.health()["native_current"])
        self.until(lambda:all(driver.health()["protection"].get(s,{}).get("count",0)>=1 for s in self.symbols))
        self.assertEqual("NATIVE_READY",driver.health()["state"])
        self.assertEqual("ACTIVE_THREADS",driver.health()["worker_state"])
        # A slow health-only roster read cannot reset a stale timestamp at
        # query completion or block otherwise valid native protection.
        entered=Event();release=Event()
        def delay(conn,cursor,statement,parameters,context,executemany):
            if current_thread().name=="cc-v4-durable_roster_health" and "cc_v4_iso_custody" in statement and not entered.is_set():
                entered.set();self.assertTrue(release.wait(10))
        sa.event.listen(self.engine,"before_cursor_execute",delay)
        try:
            self.assertTrue(entered.wait(3))
            self.until(lambda:not driver.health()["durable_roster_current"],seconds=4)
            self.assertEqual("ROSTER_UNPROVEN",driver.health()["state"])
            self.assertFalse(driver.health()["native_current"])
            self.c.now=self.now=self.c.now+timedelta(seconds=1)
            self.push(self.symbols[0],100)
            self.until(lambda:driver.health()["protection"].get(self.symbols[0],{}).get("count",0)>=2)
        finally:
            release.set()
        self.until(lambda:driver.health()["durable_roster_current"])
        self.assertTrue(driver.health()["native_current"])
        # A deliberately blocked caller clock in health cannot hold the
        # local publisher lock or stall another genuine native decision.
        from unittest.mock import patch
        clock_entered=Event();clock_release=Event();clock_calls=[]
        original_clock=driver._health_clock
        def slow_health_clock():
            if current_thread().name.startswith("health-clock"):
                clock_calls.append(1)
                if len(clock_calls)==len(self.symbols)+1:
                    clock_entered.set();self.assertTrue(clock_release.wait(10))
            return original_clock()
        prior=driver.health()["protection"][self.symbols[0]]["count"]
        with patch.object(driver,"_health_clock",side_effect=slow_health_clock),ThreadPoolExecutor(max_workers=1,
                thread_name_prefix="health-clock") as pool:
            future=pool.submit(driver.health)
            try:
                self.assertTrue(clock_entered.wait(5))
                self.c.now=self.now=self.c.now+timedelta(seconds=1)
                self.push(self.symbols[0],100)
                self.until(lambda:driver.health()["protection"].get(self.symbols[0],{}).get("count",0)>prior)
                self.assertFalse(future.done())
            finally:clock_release.set()
            future.result(timeout=5)
        # Clock crosses freshness during the last symbol read: early quotes
        # cannot survive the final post-read whole-snapshot health fence.
        from unittest.mock import patch
        prior_read=self.gate.read;crossed=Event()
        def cross(scope,symbol,**kw):
            q=prior_read(scope,symbol,**kw)
            if current_thread().name=="MainThread" and symbol==sorted(self.symbols)[-1] and not crossed.is_set():
                self.c.now=self.now=self.c.now+timedelta(seconds=6);crossed.set()
            return q
        with patch.object(self.gate,"read",side_effect=cross):stale=driver.health()
        self.assertTrue(crossed.is_set());self.assertFalse(stale["native_current"])
        self.assertEqual("WAIT_FRESH_NATIVE",stale["state"])
        for symbol in self.symbols:self.push(symbol,100)
        self.until(lambda:driver.health()["native_current"])
        # Same owner, early symbol ACK revoked during later read: no false
        # all-ACK or feed-current health despite the captured early quote.
        revoked=Event();first=sorted(self.symbols)[0]
        def revoke(scope,symbol,**kw):
            q=prior_read(scope,symbol,**kw)
            if current_thread().name=="MainThread" and symbol==sorted(self.symbols)[-1] and not revoked.is_set():
                self.gate.revoke_subscription(self.s.owner,first);revoked.set()
            return q
        with patch.object(self.gate,"read",side_effect=revoke):unready=driver.health()
        self.assertTrue(revoked.is_set());self.assertFalse(unready["native_current"])
        self.assertFalse(unready["subscription_ready"]);self.assertEqual("ACK_PENDING",unready["feed"][first])
        self.assertEqual(5,len(self.socket.submitted))
        self.assertEqual("STOPPED",driver.stop(timeout=10).status)
        sa.event.remove(self.engine,"before_cursor_execute",delay)

    def test_independent_coordinator_after_verified_disconnect_old_permit_fenced(self):
        if os.getenv("CC_V4_DRIVER_EXPECT_BASELINE")=="1" or os.getenv("CC_V4_ISOLATED_PG")!="1":
            self.skipTest("isolated PG candidate driver only")
        from unittest.mock import patch
        from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
        self.prepare(5);c=self.c
        self.seed_old(self.symbols[0],"a-old","101",bind=True)
        self.refresh()
        old_recovery=self.make_recovery(blocked=True,owner="old-driver")
        old_entered=self.boundary_entered;old_release=self.boundary_release
        armed=Event();release=Event();outcomes=[];target=self.symbols[2]
        def delayed(claim):
            if claim.item.event.symbol!=target:return
            a,_,_=self.witnesses[target]
            ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+target,
                "SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
            result=c.runtime.reserve_hard_stop(claim,**a,identity=ident,attempt_id="old-armed",client_order_key="old-armed",
                writer_term=1,custody_snapshot_id=self.snaps[target],verified_fresh_custody=True)
            if result.status!="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED":return
            permit=c.runtime.arm_sell(identity=ident,symbol=target,attempt_id="old-armed",writer_term=1,
                custody_snapshot_id=self.snaps[target],verified_fresh_quote=True)
            if permit is None:return
            armed.set();self.assertTrue(release.wait(15))
            outcomes.append(c.runtime.dispatch_sell_fake(permit,self.fake,verified_fresh_quote=True))
        old=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,recovery=old_recovery,
            evaluate=delayed,urgent_inputs=self.urgent_inputs,term=1,interval=.05)
        self.driver=old;self.addCleanup(lambda:old.stop(timeout=10));self.addCleanup(old_release.set);self.addCleanup(release.set)
        self.assertTrue(old.start());self.assertTrue(old_entered.wait(5))
        self.push(target,93);self.assertTrue(armed.wait(8))
        old_socket=self.socket;old_supervisor=self.s
        retired_entered=Event();retire_release=Event();original_retire=self.registry.retire
        def delayed_retire(owner,*args,**kwargs):
            if owner==old_supervisor.owner:
                retired_entered.set();self.assertTrue(retire_release.wait(10))
            return original_retire(owner,*args,**kwargs)
        with patch.object(self.registry,"retire",side_effect=delayed_retire):
            with patch.object(old_socket,"receive",side_effect=OSError("actual isolated verified close")):
                self.assertTrue(retired_entered.wait(5))
                self.assertTrue(old_socket.closed);self.assertFalse(old_supervisor.gate.is_current(old_supervisor.owner))
                # Local quarantine and physical close are not the durable
                # registry transaction. A competitor must be refused now.
                probe_socket=FixtureNativeSocket()
                probe=IsolatedWSReconnectCoordinator(registry=self.registry,gate=self.gate,runtime=c.runtime,
                    subscriptions=[NativeSubscription(s,"NASDAQ") for s in self.symbols],
                    transport_factory=lambda:probe_socket,owner_id="independent-before-durable-retire",
                    credential_fingerprint=old_supervisor.credential_fingerprint,max_subscriptions=len(self.symbols),capacity_per_symbol=4)
                try:
                    self.assertEqual("OWNER_ACTIVE",probe.step(phase=WSPhase.TRADE_AM,subscriber_enabled=True,
                        native_network_allowed=True,verified_owner=True,now_mono=0.))
                    self.assertEqual(0,probe_socket.open_calls)
                finally:retire_release.set()
                self.until(lambda:not old_supervisor._claimed)
        admission,old_term=self.registry.reconnect_admission(c.us,credential_fingerprint=old_supervisor.credential_fingerprint)
        self.assertEqual(("RECONNECT_ELIGIBLE",1),(admission,old_term))
        self.assertFalse(old.health()["owner_current"])
        # Verified physical closure, not local driver token, permits a second
        # independent coordinator to reconnect. Old Stage4 lease persists.
        self.wire_start(c.runtime,[NativeSubscription(s,"NASDAQ") for s in self.symbols],term=2,acknowledge=False)
        new_recovery=self.make_recovery(blocked=False,owner="new-driver")
        new_entered=self.boundary_entered
        newer=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,recovery=new_recovery,
            evaluate=lambda claim:self.fail("no new native trade yet"),urgent_inputs=lambda s:None,term=1,interval=.05)
        self.addCleanup(lambda:newer.stop(timeout=10))
        self.assertTrue(newer.start())
        self.until(lambda:newer.health()["lanes"]["boundary"]["last_status"]=="RAN_RECOVERY_BATCH_ACTIVE")
        self.assertFalse(new_entered.is_set())
        release.set();self.until(lambda:bool(outcomes))
        self.assertNotIn(outcomes[0],("FAKE_ACK_LOST","FAKE_ACK_OBSERVED"))
        self.assertEqual(["a-old"],self.fake.requests)
        self.assertEqual("STOP_PENDING",old.stop(timeout=.05).status)
        old_release.set();self.assertEqual("STOPPED",old.stop(timeout=10).status)
        self.assertTrue(self.s.gate.is_current(self.s.owner))
        self.assertEqual("STOPPED",newer.stop(timeout=10).status)
        self.assertEqual(["a-old"],self.fake.requests)
        print("INDEPENDENT_COORDINATOR_OLD_NATIVE_PERMIT_FENCED",outcomes[0],flush=True)

    def test_actual_buy_settlement_missing_new_subscription_degrades_without_stopping_other(self):
        if os.getenv("CC_V4_DRIVER_EXPECT_BASELINE")=="1" or os.getenv("CC_V4_ISOLATED_PG")!="1":
            self.skipTest("isolated PG candidate driver only")
        from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
        from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
        from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
        from trader.compact_core_v4.buy_cash_gate import _micros
        from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
        self.prepare(5,include_candidate=True,preserve_now=True);c=self.c
        # Actual full old protection proof and actual fresh candidate quote
        # on the original connected generation, not a fabricated BUY.
        for symbol in self.symbols:
            self.assertEqual(1,self.receive(self.packet(symbol,100)).queued)
            self.assertEqual("QUEUED",self.bridge.dispatch_one(symbol))
            claim=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
            a,risk,runner=self.witnesses[symbol]
            self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",c.runtime.complete_pb1_hold(claim,**a,
                risk_witness=risk,runner_evidence=runner,custody_snapshot_id=self.snaps[symbol]))
        self.receive(c.native_packet(c.symbol,c.now-timedelta(seconds=1),c.quote.last,c.quote.bid,c.quote.ask))
        quote=self.gate.read(c.us,c.symbol,now=c.now,max_source_age=timedelta(seconds=5),
            max_observed_age=timedelta(seconds=5),require_two_sided=True)
        self.assertIsNotNone(quote);self.assertEqual(ClockSource.NATIVE_EXCHANGE,quote.event.clock_source)
        c.inputs["quote"]=quote
        self.assertEqual(("QUEUED",),c.runtime.offer_bars(((c.item.bar,c.item.window),)))
        claim=c.runtime.claim_next(Lane.ENTRY,term=1).claim
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",c.reserve(c.runtime,claim,c.policy))
        _,_,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=c.symbol,style=c.inputs["style"],
            now=c.now,final_qty=2,**c.policy)
        with c.engine.connect() as db:
            rows=db.execute(sa.select(c.g.custody.c.symbol,c.g.custody.c.snapshot_id,c.g.custody.c.revision,
                c.g.custody.c.holding,c.g.custody.c.orderable).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account)).all()
            rev=db.execute(sa.select(c.buy.cash.c.revision).where(c.buy.cash.c.market=="US")).scalar_one()
        risk=BuyRiskPreIOProof(admission,rev,c.holdings(),tuple(sorted(tuple(r) for r in rows)),2,
            _micros(c.inputs["limit_price"],"USD"),True,"fixture-risk",timedelta(seconds=15))
        ident=c.inputs["identity"];checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,
            verified_fresh_cash=True,risk_proof=risk)
        permit=c.runtime.arm_buy(identity=ident,symbol=c.symbol,attempt_id="a",writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id="cash",prep_policy=c.policy,entry_style=c.inputs["style"],**checks)
        self.assertIsNotNone(permit)
        buy=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(permit,buy,**checks))
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",ack(c.runtime,ident,c.symbol,"a","a","92","BUY"))
        self.assertEqual(["a"],buy.requests)
        self.assertTrue(self.s.stop())
        # The next generation lacks the pending BUY's symbol. At this moment
        # it is not a positive holding; the driver must detect the real later
        # fill without trusting its stale prepared workset or inventing a
        # subscription/policy authorization.
        self.wire_start(c.runtime,[NativeSubscription(s,"NASDAQ") for s in self.symbols],term=2)
        driver=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,recovery=self.make_recovery(blocked=False),
            evaluate=self.evaluate,urgent_inputs=self.urgent_inputs,term=1,interval=.05)
        self.driver=driver;self.addCleanup(lambda:driver.stop(timeout=10))
        self.assertTrue(driver.start())
        self.until(lambda:driver.health()["roster_current"])
        self.assertNotIn(c.symbol,driver.health()["required_symbols"])
        for qty in (1,2):
            d=c.runtime.receipts.receive(identity=ident,symbol=c.symbol,attempt_id="a",
                observation=receipt(ident,"a","92","BUY",2,qty,str(c.inputs["limit_price"])),authoritative_fill=True)
        def bought():
            with c.engine.connect() as db:
                return db.execute(sa.select(applications.c.applied_qty)).scalar_one_or_none()==2
        self.until(bought)
        cost=c.inputs["limit_price"]*2
        cashproof=TerminalBuyCashProof("cash","postbuy",2,1,"92","NASD","USD",cost,Decimal("0.25"),
            Decimal(500)-cost-Decimal("0.25"),"buy-cash-proof",True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",c.runtime.refresh_buy_cash(identity=ident,
            symbol=c.symbol,attempt_id="a",client_key="a",proof=cashproof))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",c.runtime.refresh_custody(symbol=c.symbol,
            expected_revision=2,previous_snapshot_id="snap",new_snapshot_id="postbuy-holding",
            broker_holding=2,broker_orderable=2,verified_fresh_custody=True))
        self.until(lambda:c.symbol in driver.health()["missing_required"])
        h=driver.health();self.assertEqual("DEGRADED_REQUIRED_ROSTER",h["state"])
        self.assertFalse(h["roster_current"]);self.assertFalse(h["native_current"])
        self.assertIn(c.symbol,h["runtime_missing"]);self.assertEqual("MISSING_SUBSCRIPTION_WORKER",h["feed"][c.symbol])
        # Existing healthy protection does not depend on that missing symbol.
        self.hp=c.holdings(True)
        for a,_,_ in self.witnesses.values():a["holdings"]=self.hp
        c.now=self.now=c.now+timedelta(seconds=2);self.refresh()
        self.push(self.symbols[0],100)
        self.until(lambda:driver.health()["protection"].get(self.symbols[0],{}).get("count",0)>=1)
        self.assertEqual("STOPPED",driver.stop(timeout=10).status)
        # Exact holding admission after fresh native workset restart still
        # cannot manufacture a subscription/worker.
        c.restart(self.hp,c.expected)
        self.assertEqual("US_PB1_ROSTER_ACTIVATED_NO_ORDER_AUTHORITY",c.runtime.activate_settled_pb1_holding(
            identity=ident,symbol=c.symbol,attempt_id="a",client_key="a",receipt_digest=d,
            custody_snapshot_id="postbuy-holding",capacity_per_symbol=4,term=1))
        self.wire_start(c.runtime,[NativeSubscription(s,"NASDAQ") for s in self.symbols],term=3)
        newer=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,recovery=self.make_recovery(blocked=False,owner="postbuy-driver"),
            evaluate=self.evaluate,urgent_inputs=self.urgent_inputs,term=1,interval=.05)
        self.addCleanup(lambda:newer.stop(timeout=10))
        self.assertTrue(newer.start());self.until(lambda:newer.health()["durable_roster_current"])
        h=newer.health();self.assertIn(c.symbol,h["missing_required"]);self.assertNotIn(c.symbol,h["runtime_missing"])
        self.assertFalse(h["native_current"]);self.assertEqual("DEGRADED_REQUIRED_ROSTER",h["state"])
        self.refresh();self.push(self.symbols[0],100)
        self.until(lambda:newer.health()["protection"].get(self.symbols[0],{}).get("count",0)>=1)
        self.assertEqual("STOPPED",newer.stop(timeout=10).status)
        self.assertEqual(["a"],buy.requests);self.assertEqual([],self.fake.requests)
        self.assertEqual(1,c.count(c.g.dispatch_journal));self.assertEqual(1,c.count(applications))
        print("ACTUAL_NATIVE_BUY_MISSING_SUBSCRIPTION_DEGRADED",c.symbol,flush=True)
