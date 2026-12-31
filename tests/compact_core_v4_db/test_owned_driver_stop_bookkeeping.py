"""Owned driver stop must not discard exact pending child bookkeeping. Isolated only."""
from datetime import timedelta
from time import monotonic
from unittest.mock import patch
import os,signal,unittest
import sqlalchemy as sa

import test_owned_us_session_driver as owned
from test_recovery_process_supervisor import ReadFixture,FixedClock
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery
from trader.compact_core_v4.recovery_cadence import IsolatedRecoveryCadence
from trader.compact_core_v4.recovery_scheduler import IsolatedRecoveryScheduler
from trader.compact_core_v4.recovery_budget import BoundaryRecoveryBudget
from trader.compact_core_v4.balance_poll import IsolatedBalancePoll
from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.recovery_sources import CustodyRow
from test_balance_poll import witness
from trader.settlement.schema import applications,evidence

BASELINE=os.getenv("CC_V4_OWNED_STOP_BASELINE")=="1"
SHARED_PREDECESSOR=os.getenv("CC_V4_STOP_SHARED_PREDECESSOR")=="1"


class OwnedDriverStopBookkeeping(unittest.TestCase):
    def setUp(self):
        if not (os.getenv("CC_V4_OWNED_STOP_REPLAY")=="1" and os.getenv("CC_V4_ISOLATED_PG")=="1" and os.getenv("GITHUB_ACTIONS")=="true"
                and os.getenv("V4_DISPOSABLE_CI_SCHEMA")=="1" and os.getenv("DRY_RUN")=="1"
                and os.getenv("KIS_ENV")=="practice" and os.getenv("LIVE_TRADING_ENABLED")=="0"
                and os.getenv("ALLOW_REAL_ORDER")=="0"):
            self.skipTest("explicit disposable isolated CI only")
        self.n=int(os.getenv("CC_V4_STOP_LOAD","5"))
        h=owned.OwnedDriverTest("test_owned_native_workers_with_blocked_stage4");self.h=h
        self.addCleanup(h.doCleanups);h.prepare(self.n);self.c=h.c;self.g=self.c.g;self.engine=self.c.engine
        self.scope=self.c.us;self.account=self.c.account
        h.seed_old(h.symbols[0],"old-ack","101",bind=True)
        h.seed_old(h.symbols[1],"old-unknown","102",bind=False)
        h.refresh()
        self.errors=[];self.injected=False;self.result=[]
        self.reads=[]
        self.addCleanup(self.drop_fault)
        self.addCleanup(lambda:self.stop_all())

    def stop_all(self):
        self.drop_fault()
        if hasattr(self,"driver"):
            self.driver.stop(timeout=10)
        if hasattr(self,"supervisor") and self.supervisor.pending:
            self.supervisor.poll_stopped()
        if hasattr(self,"newer"):self.newer.stop(timeout=10)

    def drop_fault(self):
        if not self.injected:return
        with self.engine.begin() as db:
            db.exec_driver_sql("ALTER TABLE cc_v4_iso_balance_poll DROP CONSTRAINT IF EXISTS fixture_driver_stop_no_release")
        self.injected=False

    def physical(self):
        with self.engine.connect() as db:
            return dict(db.execute(sa.select(self.g.balance_poll_state)).mappings().one())

    def economics(self):
        with self.engine.connect() as db:
            return tuple(tuple(db.execute(sa.select(t).order_by(*t.primary_key.columns)).all())
                for t in (self.g.writer,self.g.custody,self.g.binding,self.g.actions,self.g.attempts,
                    self.g.reservations,self.g.ack_bindings,self.g.dispatch_journal,self.g.receipts,
                    self.g.cancel_proofs,applications,evidence))

    def active_lease(self):
        return IsolatedRecoveryScheduler(self.g).active_lease(scope=self.scope,
            budget=BoundaryRecoveryBudget(monotonic()+2))

    def source(self,scope):
        self.reads.append(scope)
        return witness(scope,self.account,self.c.now,tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in self.h.hp.proven))

    def recovery(self,rt,*,kill):
        worker=IsolatedBoundaryRecovery(rt._gateway,read_balance=ReadFixture(mode="kill") if kill else ReadFixture(),
            read_original=ReadFixture(),now=FixedClock(self.c.now))
        return IsolatedRecoveryCadence(receipt_runtime=rt.receipts,boundary_worker=worker,
            owner_generation="driver-stop-fixture",phase="AM_START",current_interval=.05,audit_interval=.2,
            boundary_interval=60,supervise_boundary_process=kill)

    def start_successor(self):
        c=self.c;h=self.h
        c.restart(h.hp,c.expected)
        self.c.now+=timedelta(seconds=31);h.now=self.c.now
        h.wire_start(c.runtime,[NativeSubscription(s,"NASDAQ") for s in h.symbols],term=2)
        self.clock=[0.]
        self.cadence=IsolatedOwnedNativeBalanceCadence(runtime=c.runtime,read_balance=self.source,
            interval=10,initial_delay=0,clock=lambda:self.clock[0])
        self.newer=IsolatedUSSessionDriver(coordinator=h.coordinator,bridge=h.bridge,recovery=self.recovery(c.runtime,kill=False),
            evaluate=lambda claim:self.fail("no new candidate"),urgent_inputs=lambda s:None,term=1,
            balance_cadence=self.cadence)
        h.driver=self.newer;self.assertTrue(self.newer.start())

    def test_real_child_stop_bookkeeping_pending(self):
        h=self.h;c=self.c;before=self.economics();recovery=self.recovery(c.runtime,kill=True)
        sup=recovery._supervisor;self.supervisor=sup
        original=sup._retire_stopped_child_balance
        def failed_release(active):
            if not self.injected:
                self.assertTrue(active["wait_observed"]);self.assertEqual(-signal.SIGKILL,active["proc"].exitcode)
                self.assertIsNotNone(self.physical()["physical_token"])
                with self.engine.begin() as db:
                    db.exec_driver_sql("ALTER TABLE cc_v4_iso_balance_poll ADD CONSTRAINT fixture_driver_stop_no_release CHECK (physical_token IS NOT NULL)")
                self.injected=True
            out=original(active)
            self.result.append(out)
            return out
        def seen(ctx):
            if getattr(ctx.original_exception,"pgcode",None)=="23514":self.errors.append("23514")
        sa.event.listen(self.engine,"handle_error",seen)
        self.addCleanup(lambda:sa.event.remove(self.engine,"handle_error",seen))
        self.driver=IsolatedUSSessionDriver(coordinator=h.coordinator,bridge=h.bridge,recovery=recovery,
            evaluate=h.evaluate,urgent_inputs=lambda s:None,term=1)
        h.driver=self.driver
        with patch.object(sup,"_retire_stopped_child_balance",side_effect=failed_release):
            self.assertTrue(self.driver.start())
            h.until(lambda:self.driver.health()["lanes"]["boundary"]["last_status"]=="RAN_BOOKKEEPING_UNPROVEN",seconds=15)
        self.assertEqual(["23514"],self.errors);self.assertTrue(sup.pending)
        row=self.physical();lease=self.active_lease();self.assertIsNotNone(lease)
        self.assertEqual("BOUNDARY",row["physical_kind"]);self.assertIsNotNone(row["physical_process_owner"])
        handle=sup._active;self.assertTrue(handle["wait_observed"]);self.assertEqual(-signal.SIGKILL,handle["proc"].exitcode)
        # Other healthy original native protection remains available before stop.
        for symbol in h.symbols[2:]:h.push(symbol,100)
        h.until(lambda:all(self.driver.health()["protection"].get(s,{}).get("last_status")=="CANONICAL_HOLD_RECORDED"
            for s in h.symbols[2:]),seconds=15)
        self.assertEqual(before,self.economics())
        stopped=self.driver.stop(timeout=5)
        if BASELINE:
            self.assertEqual("STOPPED",stopped.status);self.assertTrue(sup.pending)
            self.assertIs(handle,sup._active);self.assertEqual(row,self.physical());self.assertEqual(lease,self.active_lease())
            self.start_successor()
            h.until(lambda:self.cadence.health()["status"]=="BALANCE_READ_ACTIVE")
            h.until(lambda:self.newer.health()["lanes"]["boundary"]["last_status"]=="RAN_RECOVERY_BATCH_ACTIVE")
            self.assertEqual([],self.reads);self.assertEqual(row,self.physical());self.assertEqual(lease,self.active_lease())
            self.drop_fault()
            self.assertEqual("RECOVERY_BATCH_ABANDONED_NO_SETTLEMENT",sup.poll_stopped().finalization)
        else:
            self.assertEqual("STOP_PENDING",stopped.status);self.assertTrue(sup.pending)
            self.assertIs(handle,sup._active);self.assertEqual(row,self.physical());self.assertEqual(lease,self.active_lease())
            self.assertGreaterEqual(len(self.errors),2)
            self.assertEqual("STOP_REQUESTED",recovery.run_boundary().status)
            self.assertEqual("BALANCE_READ_ACTIVE",IsolatedBalancePoll(self.g,FixedClock(c.now+timedelta(seconds=31)))
                .poll(scope=self.scope,writer_term=1,read_balance=lambda scope:self.fail("old child still physically fenced")).status)
            self.drop_fault()
            # Actual PG writer lock outlives a very short driver-stop wait.
            # No second metadata finalizer or original-source read may start.
            with self.engine.begin() as db:
                db.execute(sa.select(self.g.writer).where(self.g._where(self.g.writer,dict(market=self.scope.market,account=self.account))).with_for_update()).one()
                started=monotonic();timed=self.driver.stop(timeout=.05);elapsed=monotonic()-started
                self.assertEqual(("STOP_PENDING",("boundary_stop_bookkeeping",)),(timed.status,timed.pending))
                self.assertLess(elapsed,.5)
                finalizer=self.driver._stop_bookkeeping_thread
                self.assertTrue(finalizer.is_alive())
                again=self.driver.stop(timeout=0)
                self.assertEqual("STOP_PENDING",again.status);self.assertIs(finalizer,self.driver._stop_bookkeeping_thread)
                self.assertEqual("STOP_REQUESTED",recovery.run_boundary().status)
                self.assertIs(handle,sup._active);self.assertEqual(row,self.physical())
            self.assertEqual("STOPPED",self.driver.stop(timeout=5).status)
            self.assertFalse(sup.pending)
            self.assertEqual("STOP_BOOKKEEPING_CLEAR",self.driver.health()["recovery_stop_bookkeeping"])
            print("OWNED_DRIVER_STOP_BOUNDED_METADATA",dict(load=self.n,elapsed_ms=elapsed*1000,
                same_finalizer=True,same_exact_handle=True,new_source=0),flush=True)
            self.assertIsNone(self.physical()["physical_token"]);self.assertIsNone(self.active_lease())
            self.assertEqual(before,self.economics())
            self.start_successor()
        if BASELINE:
            self.assertIsNone(self.physical()["physical_token"]);self.assertIsNone(self.active_lease())
            self.assertEqual(before,self.economics())
            self.clock[0]=max(0.,self.cadence.health()["next_due_monotonic"] or 0.)+1.
        h.until(lambda:self.cadence.health()["status"]=="BALANCE_SOURCE_VERIFIED")
        self.assertEqual([self.scope],self.reads)
        self.assertEqual(["old-ack","old-unknown"],h.fake.requests)
        self.assertEqual("STOPPED",self.newer.stop(timeout=10).status)
        print("OWNED_DRIVER_PENDING_CHILD_STOP",dict(load=self.n,baseline=BASELINE,
            actual_sigkill=1,sql23514=len(self.errors),healthy=len(h.symbols)-2,
            original_handle_retained=True,old_stop=stopped.status,successor_gets=1,
            duplicate0=True,no_economic_change=True),flush=True)

    def test_returned_sync_deferred_bookkeeping_stop_never_reopens_source(self):
        if BASELINE:self.skipTest("new stop path")
        h=self.h;c=self.c;before=self.economics();source_calls=[]
        def original(**kw):
            source_calls.append(kw["deadline_monotonic"])
            return None
        worker=IsolatedBoundaryRecovery(self.g,read_balance=original,
            read_original=lambda **kw:self.fail("unproved account source"),now=lambda:c.now)
        recovery=IsolatedRecoveryCadence(receipt_runtime=c.runtime.receipts,boundary_worker=worker,
            owner_generation="sync-stop-fixture",phase="AM_START",current_interval=.05,audit_interval=.2,boundary_interval=60)
        self.driver=IsolatedUSSessionDriver(coordinator=h.coordinator,bridge=h.bridge,recovery=recovery,
            evaluate=h.evaluate,urgent_inputs=lambda s:None,term=1)
        h.driver=self.driver
        with patch.object(recovery,"_bookkeeping_budget",return_value=BoundaryRecoveryBudget(0,lambda:0)):
            self.assertTrue(self.driver.start())
            h.until(lambda:self.driver.health()["lanes"]["boundary"]["last_status"]=="RAN_DEFERRED_BUDGET")
            exact=recovery._pending_completion
            self.assertIsNotNone(exact);self.assertEqual(exact.batch.lease,self.active_lease())
            self.assertEqual(1,len(source_calls));self.assertIsNone(self.physical()["physical_token"])
        # A normal running retry with a foreign replacement must not drop
        # the exact returned completion or turn into a new source call.
        table=self.g.recovery_cursor;key=dict(market=self.scope.market,account=self.account)
        foreign="f"*32
        with self.engine.begin() as db:db.execute(table.update().where(self.g._where(table,key)).values(active_token=foreign))
        try:
            with recovery._boundary._lock:recovery._boundary.next_at=0.
            h.until(lambda:self.driver.health()["lanes"]["boundary"]["last_status"]=="RAN_RECOVERY_BATCH_IDENTITY_UNPROVEN")
            self.assertIs(exact,recovery._pending_completion)
            self.assertEqual(foreign,self.active_lease().token);self.assertEqual(1,len(source_calls))
        finally:
            with self.engine.begin() as db:db.execute(table.update().where(self.g._where(table,key)).values(active_token=exact.batch.token))
        with patch.object(recovery,"_bookkeeping_budget",return_value=BoundaryRecoveryBudget(0,lambda:0)):
            stopped=self.driver.stop(timeout=5)
            self.assertEqual(("STOP_PENDING",("boundary_stop_bookkeeping",)),(stopped.status,stopped.pending))
            self.assertIs(exact,recovery._pending_completion);self.assertEqual(exact.batch.lease,self.active_lease())
            self.assertEqual("STOP_REQUESTED",recovery.run_boundary().status)
        self.assertEqual("STOPPED",self.driver.stop(timeout=5).status)
        self.assertIsNone(recovery._pending_completion);self.assertIsNone(self.active_lease())
        self.assertEqual("STOP_REQUESTED",recovery.run_boundary().status)
        self.assertEqual(1,len(source_calls));self.assertEqual(before,self.economics())
        self.assertEqual(["old-ack","old-unknown"],h.fake.requests)
        print("OWNED_DRIVER_STOP_SYNC_EXACT",dict(load=self.n,source_calls=1,old_metadata_only=True,foreign_retry_retained=True,
            duplicate0=True,no_economic_change=True),flush=True)

    def test_returned_sync_nonbudget_sql_failure_retains_exact_completion(self):
        h=self.h;c=self.c;before=self.economics();calls=[];captured=[];errors=[];fault=[False]
        def drop_cursor_fault():
            if fault[0]:
                with self.engine.begin() as db:db.exec_driver_sql(
                    "ALTER TABLE cc_v4_iso_recovery_cursor DROP CONSTRAINT IF EXISTS fixture_stop_cursor_no_release")
                fault[0]=False
        self.addCleanup(drop_cursor_fault)
        def balance(**kw):
            calls.append(kw["deadline_monotonic"])
            self.assertIsNotNone(self.active_lease())
            with self.engine.begin() as db:db.exec_driver_sql(
                "ALTER TABLE cc_v4_iso_recovery_cursor ADD CONSTRAINT fixture_stop_cursor_no_release CHECK (active_token IS NOT NULL)")
            fault[0]=True
            return None
        worker=IsolatedBoundaryRecovery(self.g,read_balance=balance,
            read_original=lambda **kw:self.fail("unproved account source"),now=lambda:c.now)
        recovery=IsolatedRecoveryCadence(receipt_runtime=c.runtime.receipts,boundary_worker=worker,
            owner_generation="sync-sql-stop-fixture",phase="AM_START",current_interval=.05,audit_interval=.2,boundary_interval=60)
        original=recovery._scheduler.complete
        def observed(**kw):
            captured.append((kw["batch"],kw["outcomes"]))
            return original(**kw)
        def seen(ctx):
            if getattr(ctx.original_exception,"pgcode",None)=="23514":errors.append("23514")
        sa.event.listen(self.engine,"handle_error",seen)
        self.addCleanup(lambda:sa.event.remove(self.engine,"handle_error",seen))
        self.driver=IsolatedUSSessionDriver(coordinator=h.coordinator,bridge=h.bridge,recovery=recovery,
            evaluate=h.evaluate,urgent_inputs=lambda s:None,term=1);h.driver=self.driver
        with patch.object(recovery._scheduler,"complete",side_effect=observed):
            self.assertTrue(self.driver.start())
            expected="WORKER_ERROR" if BASELINE else "RAN_BOOKKEEPING_UNPROVEN"
            h.until(lambda:self.driver.health()["lanes"]["boundary"]["last_status"]==expected)
        self.assertEqual(["23514"],errors);self.assertEqual(1,len(calls));self.assertEqual(1,len(captured))
        batch,outcomes=captured[0];lease=self.active_lease()
        self.assertEqual(batch.lease,lease);self.assertIsNone(self.physical()["physical_token"])
        if BASELINE:self.assertIsNone(recovery._pending_completion)
        else:
            self.assertEqual((batch,outcomes),(recovery._pending_completion.batch,recovery._pending_completion.outcomes))
        stopped=self.driver.stop(timeout=5)
        self.assertEqual("STOPPED" if BASELINE else "STOP_PENDING",stopped.status)
        self.assertEqual(lease,self.active_lease());self.assertEqual(1,len(calls))
        if not BASELINE:self.assertGreaterEqual(len(errors),2)
        drop_cursor_fault()
        if BASELINE:
            # Exact original batch and returned outcomes available only to
            # this instrumented test; no fabricated lease or source replay.
            self.assertEqual("RECOVERY_BATCH_RECORDED",original(batch=batch,outcomes=outcomes,
                budget=BoundaryRecoveryBudget(monotonic()+2)))
        else:self.assertEqual("STOPPED",self.driver.stop(timeout=5).status)
        self.assertIsNone(self.active_lease());self.assertEqual(1,len(calls));self.assertEqual(before,self.economics())
        self.assertEqual(["old-ack","old-unknown"],h.fake.requests)
        print("OWNED_DRIVER_SYNC_SQL_NONBUDGET",dict(load=self.n,baseline=BASELINE,actual_sql23514=len(errors),
            exact_source_calls=1,old_stop=stopped.status,completed_once=True,duplicate0=True,no_economic_change=True),flush=True)

    def test_distinct_new_coordinator_cannot_reuse_old_started_cadence(self):
        from trader.compact_core_v4.ws_owner import WSPhase
        h=self.h;c=self.c;before=self.economics()
        shared=self.recovery(c.runtime,kill=False)
        old=IsolatedUSSessionDriver(coordinator=h.coordinator,bridge=h.bridge,recovery=shared,
            evaluate=h.evaluate,urgent_inputs=lambda s:None,term=1);self.driver=old;h.driver=old
        self.assertTrue(old.start())
        h.until(lambda:old.health()["lanes"]["boundary"]["last_status"]=="RAN_RECOVERY_BATCH_RECORDED")
        # A failed same-coordinator start must not consume its unused cadence.
        unused=self.recovery(c.runtime,kill=False)
        competitor=IsolatedUSSessionDriver(coordinator=h.coordinator,bridge=h.bridge,recovery=unused,
            evaluate=h.evaluate,urgent_inputs=lambda s:None,term=1)
        self.assertFalse(competitor.start());self.assertEqual("NOT_STARTED",competitor.stop().status)
        if not SHARED_PREDECESSOR:self.assertIsNone(unused._driver_owner)
        prior_socket=h.socket;prior_supervisor=h.s
        with patch.object(prior_socket,"receive",side_effect=OSError("actual isolated verified close")):
            h.until(lambda:prior_socket.closed and not prior_supervisor._claimed)
        self.assertFalse(prior_supervisor.gate.is_current(prior_supervisor.owner))
        admission,term=h.registry.reconnect_admission(c.us,credential_fingerprint=prior_supervisor.credential_fingerprint)
        self.assertEqual(("RECONNECT_ELIGIBLE",1),(admission,term))
        c.now+=timedelta(seconds=1);h.now=c.now
        h.wire_start(c.runtime,[NativeSubscription(s,"NASDAQ") for s in h.symbols],term=2)
        reused=IsolatedUSSessionDriver(coordinator=h.coordinator,bridge=h.bridge,recovery=shared,
            evaluate=h.evaluate,urgent_inputs=lambda s:None,term=1)
        if SHARED_PREDECESSOR:
            self.assertTrue(reused.start());self.newer=reused
        else:
            self.assertFalse(reused.start())
            self.assertEqual("NOT_STARTED",reused.stop().status)
            self.newer=IsolatedUSSessionDriver(coordinator=h.coordinator,bridge=h.bridge,recovery=unused,
                evaluate=h.evaluate,urgent_inputs=lambda s:None,term=1)
            self.assertTrue(self.newer.start())
        h.driver=self.newer
        self.assertEqual("STOPPED",old.stop(timeout=10).status)
        self.assertTrue(h.s.gate.is_current(h.s.owner))
        if SHARED_PREDECESSOR:
            h.until(lambda:self.newer.health()["lanes"]["boundary"]["last_status"]=="STOP_REQUESTED")
        else:
            # The exact unused cadence survived the failed prior start and
            # old driver's stop sealed only its own instance.
            self.assertFalse(unused.stop_requested);self.assertTrue(shared.stop_requested)
            h.until(lambda:self.newer.health()["lanes"]["boundary"]["last_status"]=="RAN_RECOVERY_BATCH_RECORDED")
        for symbol in h.symbols[2:]:h.push(symbol,100)
        h.until(lambda:all(self.newer.health()["protection"].get(s,{}).get("last_status")=="CANONICAL_HOLD_RECORDED"
            for s in h.symbols[2:]),seconds=15)
        self.assertEqual(before,self.economics());self.assertEqual(["old-ack","old-unknown"],h.fake.requests)
        self.assertEqual("STOPPED",self.newer.stop(timeout=10).status)
        print("OWNED_DRIVER_SHARED_CADENCE",dict(load=self.n,predecessor=SHARED_PREDECESSOR,
            actual_disconnect=True,new_ws_term=2,shared_start_accepted=SHARED_PREDECESSOR,
            successor_stage4_sealed=SHARED_PREDECESSOR,failed_competitor_reusable=not SHARED_PREDECESSOR,
            healthy=len(h.symbols)-2,duplicate0=True),flush=True)
