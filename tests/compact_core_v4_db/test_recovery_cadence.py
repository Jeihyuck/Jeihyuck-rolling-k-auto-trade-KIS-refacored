"""Independent native recovery cadence through a 123-minute fake source outage."""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from decimal import Decimal
from threading import Event
from time import perf_counter
import unittest

import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery
from trader.compact_core_v4.recovery_budget import BoundaryRecoveryBudget
from trader.compact_core_v4.recovery_scheduler import IsolatedRecoveryScheduler
from trader.compact_core_v4.recovery_cadence import IsolatedRecoveryCadence
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.settlement.schema import applications
from test_us_session_runtime import at,plan,ack,receipt
from test_receipt_recovery_lanes import seed_debt
import test_us_pb1_hold_runtime as fixture
import test_buy_cash_gate as cash_fixture


class IndependentRecoveryCadence(unittest.TestCase):
    setup_case=fixture.USPB1HoldRuntime.setup_case
    cleanup_case=fixture.USPB1HoldRuntime.cleanup_case
    inputs=fixture.USPB1HoldRuntime.inputs
    offer_claim=fixture.USPB1HoldRuntime.offer_claim
    hard=fixture.USPB1HoldRuntime.hard
    count=cash_fixture.BuyCashGateTest.count

    def identity(self,symbol):
        return SemanticActionIdentity("practice",self.account,"US",self.s.epoch,
            "US_STANDARD","cycle-"+symbol,"SELL:HARD_STOP_FULL_EXIT",self.s.trading_date)

    def send(self,symbol,attempt,*,bind):
        claim,args,_,_=self.offer_claim(symbol,93)
        permit=self.hard(claim,args,attempt)
        transport=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(permit,transport,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,transport,verified_fresh_quote=True))
        self.assertEqual([attempt],transport.requests)
        identity=self.identity(symbol)
        if bind:
            self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(self.rt,identity,symbol,attempt,"key-"+attempt,
                "broker-"+attempt,"SELL"))
        return identity

    def exercise(self,n):
        self.setup_case(n)
        try:self.replay(n)
        finally:self.cleanup_case()

    def replay(self,n):
        self.now=at(10,0);clock=[0.0]
        self.send(self.symbols[0],"a-old",bind=True)
        self.send(self.symbols[1],"b-unknown",bind=False)
        entered=Event();release=Event();calls=[]
        def read_balance(**kw):
            calls.append(kw["deadline_monotonic"])
            entered.set()
            self.assertTrue(release.wait(30),"test gate timed out")
            return None # no authenticated current balance; never infer cancellation
        worker=IsolatedBoundaryRecovery(self.g,read_balance=read_balance,
            read_original=lambda **kw:self.fail("unproven late balance must not read original book"),now=lambda:self.now)
        cadence=IsolatedRecoveryCadence(receipt_runtime=self.rt.receipts,boundary_worker=worker,
            owner_generation="owner-1",phase="AM_START",current_interval=5,audit_interval=30,boundary_interval=60,
            clock=lambda:clock[0])
        scheduler=IsolatedRecoveryScheduler(self.g)
        with ThreadPoolExecutor(max_workers=2) as pool:
            future=pool.submit(cadence.run_boundary)
            self.assertTrue(entered.wait(10))
            try:
                # A 123-minute virtual pause with a still-live source callback.
                clock[0]+=123*60
                self.now+=timedelta(minutes=123)
                self.assertEqual("LANE_BUSY",cadence.run_boundary().status)
                lease=scheduler.active_lease(scope=self.s,budget=BoundaryRecoveryBudget(clock[0]+2,lambda:clock[0]))
                self.assertEqual(("a-old",),lease.attempt_ids)
                competitor=scheduler.select(scope=self.s,owner_generation="owner-2",limit=4,
                    budget=BoundaryRecoveryBudget(clock[0]+2,lambda:clock[0]))
                self.assertEqual("RECOVERY_BATCH_ACTIVE",competitor.status)
                self.assertEqual("RECOVERY_OWNER_STOP_UNPROVEN",scheduler.abandon_stopped(lease=lease,
                    verified_owner_stopped=False,budget=BoundaryRecoveryBudget(clock[0]+2,lambda:clock[0])))
                # Native protection for all unrelated holdings proceeds
                # without waiting for boundary source or old-order recovery.
                start=perf_counter();digests=[]
                for i,symbol in enumerate(self.symbols[2:],2):
                    attempt=f"signal-{i:02d}"
                    ident=self.send(symbol,attempt,bind=True)
                    for q in (4,10):
                        obs=receipt(ident,"key-"+attempt,"broker-"+attempt,"SELL",10,q,"93.00")
                        digests.append(self.rt.receipts.receive(identity=ident,symbol=symbol,
                            attempt_id=attempt,observation=obs,authoritative_fill=True))
                # Historical debt is a separate read-only page. The current
                # recovery worker applies a single bounded page while boundary
                # source remains blocked, with no backfill of skipped ticks.
                seed_debt(self,digests[0],12)
                audit=cadence.run_audit()
                self.assertEqual("RAN",audit.status)
                self.assertEqual(4,len(audit.result.attempts))
                self.assertEqual(0,self.count(applications))
                current=cadence.run_current()
                self.assertEqual("RAN",current.status)
                self.assertEqual(min(n-2,4),len(current.result.attempts))
                self.assertEqual("NOT_DUE",cadence.run_current().status)
                self.assertEqual("NOT_DUE",cadence.run_audit().status)
                self.assertFalse(future.done())
                protection_ms=(perf_counter()-start)*1000
                self.assertEqual(0,self.count(self.g.cancel_proofs))
                self.assertEqual(1,len(calls))
            finally:release.set()
            finished=future.result(timeout=10)
        self.assertEqual("RAN",finished.status)
        self.assertEqual(("DEFERRED_BUDGET",),finished.result.outcomes)
        self.assertEqual("RECOVERY_BATCH_RECORDED",finished.result.finalization)
        self.assertIsNone(scheduler.active_lease(scope=self.s,budget=BoundaryRecoveryBudget(clock[0]+2,lambda:clock[0])))
        self.assertEqual("NOT_DUE",cadence.run_boundary().status)
        self.assertEqual(1,len(calls))
        # Consume bounded receipt pages, not every missed interval; the
        # historical/malformed debt remains unchanged. Simulate owner restart
        # while remaining current receipts are pending.
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        self.rt=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=plan(self.s),
            workset=self.work,clock=lambda:self.now,writer_term=1)
        new_worker=IsolatedBoundaryRecovery(self.g,read_balance=read_balance,
            read_original=lambda **kw:self.fail("unproven balance"),now=lambda:self.now)
        recovered=IsolatedRecoveryCadence(receipt_runtime=self.rt.receipts,boundary_worker=new_worker,
            owner_generation="owner-2",phase="AM_START",current_interval=5,audit_interval=30,boundary_interval=60,
            clock=lambda:clock[0])
        for _ in range(5):
            result=recovered.run_current()
            self.assertEqual("RAN",result.status)
            self.assertEqual("NOT_DUE",recovered.run_current().status)
            clock[0]+=5
        self.assertEqual(n-2,self.count(applications))
        with self.engine.connect() as db:
            rows=db.execute(sa.select(self.g.reservations.c.attempt_id,self.g.reservations.c.terminal,
                self.g.reservations.c.filled)).all()
            self.assertIn(("a-old",False,0),rows)
            self.assertIn(("b-unknown",False,0),rows)
            self.assertEqual(n-2,sum(done and filled==10 for _,done,filled in rows))
            self.assertCountEqual([(10,Decimal(930))]*(n-2),
                db.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).all())
            self.assertEqual(13,db.execute(sa.select(sa.func.count()).select_from(self.g.receipts).where(
                self.g.receipts.c.state=="PENDING")).scalar_one())
            self.assertEqual(n,db.execute(sa.select(sa.func.count()).select_from(self.g.dispatch_journal)).scalar_one())
        after=recovered.run_boundary()
        self.assertEqual("RAN",after.status)
        self.assertEqual(("a-old",),after.result.batch.lease.attempt_ids)
        self.assertEqual("RECOVERY_BATCH_RECORDED",after.result.finalization)
        self.assertEqual(2,len(calls))
        self.assertEqual("NOT_DUE",recovered.run_boundary().status)
        self.assertEqual(0,self.count(self.g.cancel_proofs))
        print(f"V4_123MIN_RECOVERY holdings={n} native_protection={n-2} elapsed_ms={protection_ms:.3f} "
              "virtual_gap_s=7380 boundary_calls=2 duplicate_sends=0 unresolved_old_ack=1 unresolved_unknown_ack=1")

    def test_5_holdings(self):self.exercise(5)
    def test_10_holdings(self):self.exercise(10)
    def test_15_holdings(self):self.exercise(15)

    def test_deferred_completion_retries_only_bookkeeping_before_another_source_read(self):
        from unittest.mock import patch
        self.setup_case(5)
        try:
            self.now=at(10,0);clock=[0.0];calls=[]
            self.send(self.symbols[0],"a-old",bind=True)
            def read_balance(**kw):
                calls.append(kw["deadline_monotonic"]);return None
            worker=IsolatedBoundaryRecovery(self.g,read_balance=read_balance,read_original=lambda **kw:self.fail("unproven"),
                now=lambda:self.now)
            cadence=IsolatedRecoveryCadence(receipt_runtime=self.rt.receipts,boundary_worker=worker,
                owner_generation="owner",phase="AM_START",current_interval=5,audit_interval=30,boundary_interval=60,
                clock=lambda:clock[0])
            with patch.object(cadence,"_bookkeeping_budget",return_value=BoundaryRecoveryBudget(0,lambda:0)):
                first=cadence.run_boundary().result
            self.assertEqual("DEFERRED_BUDGET",first.finalization)
            self.assertEqual("NOT_DUE",cadence.run_boundary().status)
            clock[0]+=60
            second=cadence.run_boundary().result
            self.assertEqual("COMPLETE_DEFERRED_BATCH",second.selection)
            self.assertEqual(first.batch.lease,second.batch.lease)
            self.assertEqual("RECOVERY_BATCH_RECORDED",second.finalization)
            self.assertEqual(1,len(calls))
            self.assertEqual("NOT_DUE",cadence.run_boundary().status)
            clock[0]+=60
            self.assertEqual("RECOVERY_BATCH_RECORDED",cadence.run_boundary().result.finalization)
            self.assertEqual(2,len(calls))
            self.assertEqual(0,self.count(self.g.cancel_proofs))
        finally:self.cleanup_case()
