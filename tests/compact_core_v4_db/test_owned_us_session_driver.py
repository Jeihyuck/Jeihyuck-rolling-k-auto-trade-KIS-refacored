"""Exact isolated owned US driver: real thread ownership, native fixture source.

No live scheduler/order transport. Baseline lacks autonomous composition;
candidate is evaluated with the same existing native policy and gateway.
"""
from datetime import timedelta
from decimal import Decimal
from threading import Event,Lock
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
    def wire_start(self,rt,subs,*,term=1,cap=4):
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
        for i,sub in enumerate(subs):
            key=self.s.send_step(now_mono=float(i))
            self.assertEqual(sub.key(rt._scope.market),key)
            self.socket.incoming.append(wire.ack(key))
            self.assertEqual("ACK",self.bridge.receive_step(received_at=self.now,now_mono=i+.1).ingress_status)
        self.t=len(subs)+1

    def prepare(self,n):
        c=lifecycle.PreparedLifecycle("test_full_lifecycle_5")
        c.setUp();self.addCleanup(c.tearDown);c.prepare(n)
        self.c=c;self.engine=c.engine;self.now=c.now=at(10,25,day=c.us.trading_date)
        self.wire_start(c.runtime,[NativeSubscription(s,"NASDAQ") for s in c.held],cap=4)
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

    def make_recovery(self,*,blocked):
        c=self.c;self.boundary_entered=Event();self.boundary_release=Event()
        def source(**kw):
            self.boundary_entered.set()
            if blocked:self.assertTrue(self.boundary_release.wait(30),"blocked fixture timed out")
            return None
        worker=IsolatedBoundaryRecovery(c.g,read_balance=source,
            read_original=lambda **kw:self.fail("unproven boundary balance"),now=lambda:c.now)
        return IsolatedRecoveryCadence(receipt_runtime=c.runtime.receipts,boundary_worker=worker,
            owner_generation="owned-session-driver",phase="AM_START",current_interval=.05,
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
        recovery=self.make_recovery(blocked=True)
        self.driver=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,recovery=recovery,evaluate=self.evaluate,
            urgent_inputs=self.urgent_inputs,term=1,interval=.05,protection_workers=2)
        self.addCleanup(lambda:self.driver.stop(timeout=10))
        self.addCleanup(self.boundary_release.set)
        healthy=self.symbols[2:]
        for symbol in healthy:self.push(symbol,100)
        self.assertTrue(self.driver.start())
        self.assertTrue(self.boundary_entered.wait(5))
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
