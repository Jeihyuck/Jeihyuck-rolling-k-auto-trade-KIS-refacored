"""Real child exit / scheduling-lease replay, no native broker or live DB."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass,replace
from datetime import datetime,timezone,timedelta
from decimal import Decimal
from statistics import mean,median
from unittest.mock import patch
from threading import Event
import multiprocessing as mp
import os
import signal
import time
import unittest
from zoneinfo import ZoneInfo

import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery
from trader.compact_core_v4.balance_poll import IsolatedBalancePoll
from trader.compact_core_v4.preio_fence import IsolatedPreIOFence, FakeTransport
from trader.compact_core_v4.recovery_budget import BoundaryRecoveryBudget
from trader.compact_core_v4.recovery_scheduler import IsolatedRecoveryScheduler
from trader.compact_core_v4.recovery_process_supervisor import IsolatedRecoveryProcessSupervisor
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.settlement.core import SettlementObservation
from trader.settlement.schema import applications,evidence

import test_boundary_recovery as sources
import test_settlement_inbox as fixturemod
import test_recovery_scheduler as scheduler_fixture
import test_recovery_cadence as cadence_fixture
from trader.compact_core_v4.recovery_cadence import IsolatedRecoveryCadence
from trader.compact_core_v4.us_receipt_runtime import IsolatedUSReceiptRuntime


@dataclass(frozen=True)
class FixedClock:
    value: datetime
    def __call__(self):return self.value


@dataclass(frozen=True)
class ReadFixture:
    value: object=None
    mode: str="return"
    def __call__(self,**kw):
        if self.mode=="term":os.kill(os.getpid(),signal.SIGTERM)
        if self.mode=="kill":os.kill(os.getpid(),signal.SIGKILL)
        if self.mode=="numeric124":raise SystemExit(124)
        if self.mode=="fork":
            # Candidate must reject before any descendant starts. If the
            # containment guard regresses, this harmless child exits and
            # is reaped locally, avoiding any stranded process.
            child=os.fork()
            if child==0:os._exit(0)
            os.waitpid(child,0)
        if self.mode=="ignore_term":
            signal.signal(signal.SIGTERM,signal.SIG_IGN)
            time.sleep(20)
        if self.mode=="sleep":time.sleep(20)
        return self.value


def baseline_child(url,scope,now):
    engine=sa.create_engine(url);g=IsolatedReservationGateway(engine)
    worker=IsolatedBoundaryRecovery(g,read_balance=ReadFixture(mode="kill"),
        read_original=ReadFixture(),now=now)
    IsolatedRecoveryScheduler(g).run(scope=scope,owner_generation="original-child",
        worker=worker,budget=BoundaryRecoveryBudget.start("AM_START"),
        completion_budget=lambda:BoundaryRecoveryBudget(time.monotonic()+2),limit=1)


@unittest.skipUnless(os.getenv("CC_V4_RECOVERY_PROCESS_REPLAY")=="1",
                     "dedicated real-child replay workflow")
class RecoveryProcessContract(unittest.TestCase):
    setUp=fixturemod.SettlementInboxContract.setUp
    tearDown=fixturemod.SettlementInboxContract.tearDown
    identity=fixturemod.SettlementInboxContract.identity
    reserve=fixturemod.SettlementInboxContract.reserve
    count=fixturemod.SettlementInboxContract.count
    ready=fixturemod.SettlementInboxContract.ready
    observation=fixturemod.SettlementInboxContract.observation
    receive=fixturemod.SettlementInboxContract.receive
    holding=fixturemod.SettlementInboxContract.holding
    make=sources.BoundarySourcesContract.make
    seed=scheduler_fixture.FairRecoveryContract.seed

    def budget(self):return BoundaryRecoveryBudget(time.monotonic()+2)

    def supervisor(self):
        return IsolatedRecoveryProcessSupervisor(IsolatedRecoveryScheduler(self.g),
            scope=self.scope,phase="AM_START",grace_seconds=.25)

    def unknown(self):
        self.unknown_ident=self.identity(life="life3")
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",
            self.reserve("b-unknown",ident=self.unknown_ident,symbol="B"))
        fence=IsolatedPreIOFence(self.g)
        self.unknown_permit=fence.arm(scope=self.scope,identity=self.unknown_ident,symbol="B",
            attempt_id="b-unknown",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
        self.transport=FakeTransport("after_send")
        with self.assertRaises(RuntimeError):fence.dispatch_fake(self.unknown_permit,self.transport,
            verified_fresh_quote=True)
        self.assertEqual(["b-unknown"],self.transport.requests)

    def states(self):
        with self.engine.connect() as db:
            return tuple(tuple(db.execute(sa.select(t).order_by(*t.primary_key.columns)).all())
                for t in (self.g.writer,self.g.custody,self.g.binding,self.g.actions,self.g.attempts,
                          self.g.reservations,self.g.ack_bindings,self.g.dispatch_journal,
                          self.g.receipts,self.g.cancel_proofs,applications,evidence))

    def assert_unknown_fenced(self):
        f=IsolatedPreIOFence(self.g)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",f.dispatch_fake(self.unknown_permit,self.transport,
            verified_fresh_quote=True))
        self.assertIsNone(f.arm(scope=self.scope,identity=self.unknown_ident,symbol="B",attempt_id="b-unknown",
            writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True))
        with self.engine.connect() as c:
            self.assertEqual("POSSIBLE_SEND",c.execute(sa.select(self.g.dispatch_journal.c.status).where(
                self.g.dispatch_journal.c.attempt_id=="b-unknown")).scalar_one())
        self.assertEqual(["b-unknown"],self.transport.requests)

    def test_original_scheduler_real_kill_leaves_batch_active(self):
        self.make();self.unknown();before=self.states()
        # Baseline actual production-shaped isolated scheduler, killed while
        # reading its original balance. Parent does not fabricate stopped proof.
        p=mp.get_context("spawn").Process(target=baseline_child,
            args=(self.engine.url,self.scope,FixedClock(self.fixed)))
        p.start();p.join(15)
        self.assertEqual(-signal.SIGKILL,p.exitcode)
        sched=IsolatedRecoveryScheduler(self.g);lease=sched.active_lease(scope=self.scope,budget=self.budget())
        self.assertIsNotNone(lease);self.assertEqual("original-child",lease.owner_generation)
        self.assertEqual("RECOVERY_BATCH_ACTIVE",sched.select(scope=self.scope,owner_generation="new",
            budget=self.budget()).status)
        self.assertEqual(before,self.states());self.assert_unknown_fenced()
        self.assertEqual("NO_OWNED_PROCESS",self.supervisor().poll_stopped().selection)
        orphan=self.physical_row()
        self.assertEqual("BOUNDARY",orphan["physical_kind"]);self.assertIsNone(orphan["physical_process_owner"])
        self.assertIsNotNone(orphan["physical_token"])
        self.assertEqual("BALANCE_READ_ACTIVE",IsolatedBalancePoll(self.g,FixedClock(self.fixed+timedelta(seconds=31)))
            .poll(scope=self.scope,writer_term=1,read_balance=lambda s:self.fail("orphan token cleared")).status)
        self.assertEqual(orphan,self.physical_row())
        print("V4_PROCESS_BASELINE actual_sigkill=1 stranded_batch=1 order_state_change=0")

    def test_owned_real_term_kill_and_numeric_exit_are_distinct(self):
        self.make();self.unknown();before=self.states()
        for mode,rc,reason in (("term",-signal.SIGTERM,"UNREQUESTED_TERM"),
                               ("kill",-signal.SIGKILL,"UNREQUESTED_KILL"),
                               ("numeric124",124,"CHILD_EXIT_NONZERO")):
            result=self.supervisor().run(read_balance=ReadFixture(mode=mode),
                read_original=ReadFixture(),now=FixedClock(self.fixed),limit=1)
            self.assertEqual(("SELECTED","RECOVERY_BATCH_ABANDONED_NO_SETTLEMENT",rc,reason),
                (result.selection,result.finalization,result.returncode,result.classification))
            self.assertTrue(result.wait_observed and result.group_empty)
            self.assertEqual("UNPROVEN",result.oom_evidence)
            self.assertGreaterEqual(result.elapsed_monotonic,0)
            self.assertIsNotNone(result.elapsed_wall)
            self.assertIsNone(IsolatedRecoveryScheduler(self.g).active_lease(scope=self.scope,budget=self.budget()))
            self.assertEqual(before,self.states());self.assert_unknown_fenced()

    def test_actual_deadline_term_then_kill_and_live_competitor(self):
        self.make();self.unknown();before=self.states()
        for mode,rc,reason in (("sleep",-signal.SIGTERM,"BOUNDARY_DEADLINE_TERM_REQUESTED"),
                ("ignore_term",-signal.SIGKILL,"BOUNDARY_DEADLINE_KILL_REQUESTED")):
            with self.subTest(mode=mode),ThreadPoolExecutor(max_workers=1) as pool:
                sup=self.supervisor()
                future=pool.submit(sup.run,read_balance=ReadFixture(mode=mode),
                    read_original=ReadFixture(),now=FixedClock(self.fixed),limit=1,seconds=4)
                scheduler=IsolatedRecoveryScheduler(self.g)
                end=time.monotonic()+3
                lease=None
                while time.monotonic()<end and lease is None and not future.done():
                    lease=scheduler.active_lease(scope=self.scope,budget=self.budget())
                    if lease is None:time.sleep(.02)
                self.assertIsNotNone(lease)
                self.assertEqual("PROCESS_LANE_BUSY",sup.poll_stopped().selection)
                self.assertEqual("RECOVERY_BATCH_ACTIVE",scheduler.select(scope=self.scope,
                    owner_generation="competing",budget=self.budget()).status)
                self.assertEqual("RECOVERY_OWNER_STOP_UNPROVEN",scheduler.abandon_stopped(
                    lease=lease,verified_owner_stopped=False,budget=self.budget()))
                self.assert_unknown_fenced()
                result=future.result(timeout=10)
                self.assertEqual(("SELECTED","RECOVERY_BATCH_ABANDONED_NO_SETTLEMENT",rc,reason),
                    (result.selection,result.finalization,result.returncode,result.classification))
                self.assertTrue(result.wait_observed and result.group_empty)
                self.assertEqual(lease.owner_generation,result.generation)
                self.assertGreaterEqual(result.elapsed_monotonic,4)
                self.assertIsNone(scheduler.active_lease(scope=self.scope,budget=self.budget()))
                self.assertEqual(before,self.states())

    def test_missing_group_proof_keeps_batch_then_same_actual_handle_finishes(self):
        self.make();before=self.states();sup=self.supervisor()
        # Inject an unavailable containment probe, not an invented stop.
        with patch("trader.compact_core_v4.recovery_process_supervisor._group_empty",return_value=False):
            result=sup.run(read_balance=ReadFixture(mode="kill"),read_original=ReadFixture(),
                now=FixedClock(self.fixed),limit=1)
        self.assertEqual("RECOVERY_OWNER_STOP_UNPROVEN",result.finalization)
        self.assertTrue(result.wait_observed);self.assertFalse(result.group_empty)
        scheduler=IsolatedRecoveryScheduler(self.g)
        lease=scheduler.active_lease(scope=self.scope,budget=self.budget())
        self.assertIsNotNone(lease)
        self.assertEqual("RECOVERY_BATCH_ACTIVE",scheduler.select(scope=self.scope,
            owner_generation="competing",budget=self.budget()).status)
        # Reopen only the exact owned child's metadata after real group query.
        result=sup.poll_stopped()
        self.assertTrue(result.group_empty)
        self.assertEqual(lease.owner_generation,result.generation)
        self.assertEqual("RECOVERY_BATCH_ABANDONED_NO_SETTLEMENT",result.finalization)
        self.assertEqual("NO_OWNED_PROCESS",sup.poll_stopped().selection)
        self.assertEqual(before,self.states())

    def test_contained_child_rejects_descendant_launch(self):
        self.make();before=self.states()
        result=self.supervisor().run(read_balance=ReadFixture(mode="fork"),
            read_original=ReadFixture(),now=FixedClock(self.fixed),limit=1)
        self.assertEqual(("CHILD_EXIT_NONZERO","RECOVERY_BATCH_ABANDONED_NO_SETTLEMENT",1),
                         (result.classification,result.finalization,result.returncode))
        self.assertTrue(result.wait_observed and result.group_empty)
        self.assertEqual(before,self.states())

    def test_stopped_child_does_not_clear_replaced_owner_lease(self):
        self.make();before=self.states();sup=self.supervisor()
        with patch("trader.compact_core_v4.recovery_process_supervisor._group_empty",return_value=False):
            result=sup.run(read_balance=ReadFixture(mode="kill"),read_original=ReadFixture(),
                now=FixedClock(self.fixed),limit=1)
        self.assertEqual("RECOVERY_OWNER_STOP_UNPROVEN",result.finalization)
        # Simulate a different owner/token appearing after the original
        # batch; the actual stopped process may never clear that lease.
        with self.engine.begin() as c:
            c.execute(self.g.recovery_cursor.update().values(owner_generation="foreign-owner",active_token="foreign-token"))
        done=sup.poll_stopped()
        self.assertEqual("RECOVERY_BATCH_IDENTITY_UNPROVEN",done.finalization)
        lease=IsolatedRecoveryScheduler(self.g).active_lease(scope=self.scope,budget=self.budget())
        self.assertEqual(("foreign-owner","foreign-token"),(lease.owner_generation,lease.token))
        self.assertEqual(before,self.states())

    def test_stopped_child_then_original_book_recovery_restart_duplicate_zero(self):
        self.make();self.unknown()
        fault=self.supervisor().run(read_balance=ReadFixture(mode="kill"),
            read_original=ReadFixture(),now=FixedClock(self.fixed),limit=1)
        self.assertEqual("RECOVERY_BATCH_ABANDONED_NO_SETTLEMENT",fault.finalization)
        self.assert_unknown_fenced()
        # Fresh process and gateway read original source. The old supervisor
        # did not release any physical reservation or certify any no-send.
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine)
        result=self.supervisor().run(read_balance=ReadFixture(self.balance),read_original=ReadFixture(self.book),
            now=FixedClock(self.fixed),limit=1)
        self.assertEqual(("NORMAL_RETURN","RECOVERY_BATCH_RECORDED",0),
            (result.classification,result.finalization,result.returncode))
        self.assertEqual(("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",),result.outcomes)
        self.assertEqual(1,self.count(self.g.cancel_proofs));self.assertEqual(10,self.holding())
        self.assert_unknown_fenced()
        with self.engine.connect() as db:
            rows=db.execute(sa.select(self.g.reservations.c.attempt_id,self.g.reservations.c.terminal,
                self.g.reservations.c.filled)).all()
        self.assertCountEqual([("a",True,0),("b-unknown",False,0)],rows)
        # Unknown order must be recovered using separate exact broker ACK
        # and native fill evidence, not child exit or empty original query.
        inbox=IsolatedSettlementInbox(self.g)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",inbox.bind_ack(identity=self.unknown_ident,symbol="B",
            attempt_id="b-unknown",client_key="key-b-unknown",broker_order_no="original-b",
            exchange="KRX",proof_digest="original-b-proof",authoritative_ack=True))
        obs=SettlementObservation("practice","KR",self.account,"epoch","PB1","life3","key-b-unknown",
            self.scope.trading_date,"KRX","original-b","SELL",10,10,"KIS_ORDER_CUMULATIVE_ACTUAL",
            "native-b-10","KRW",Decimal(110))
        digest=inbox.receive(identity=self.unknown_ident,symbol="B",attempt_id="b-unknown",
            observation=obs,authoritative_fill=True)
        self.assertEqual("APPLIED",inbox.drain(digest));self.assertEqual("APPLIED",inbox.drain(digest))
        self.assertEqual(1,self.count(applications));self.assertEqual(1,self.count(evidence))
        with self.engine.connect() as c:
            self.assertEqual(0,c.execute(sa.select(self.g.custody.c.holding).where(
                self.g.custody.c.market=="KR",self.g.custody.c.symbol=="B")).scalar_one())
        self.assertEqual(["b-unknown"],self.transport.requests)
        print("V4_PROCESS_RECOVERY actual_sigkill=1 exact_original_cancel=1 unknown_fill=1 duplicate_send=0")


    def physical_row(self):
        t=self.g.balance_poll_state
        with self.engine.connect() as c:
            return dict(c.execute(sa.select(t).where(t.c.market==self.scope.market,
                t.c.account==self.account)).mappings().one())

    def set_physical(self,**values):
        t=self.g.balance_poll_state
        with self.engine.begin() as c:
            c.execute(t.update().where(t.c.market==self.scope.market,t.c.account==self.account).values(**values))

    def stopped_with_guard(self):
        sup=self.supervisor()
        with patch("trader.compact_core_v4.recovery_process_supervisor._group_empty",return_value=False):
            stopped=sup.run(read_balance=ReadFixture(mode="kill"),read_original=ReadFixture(),
                now=FixedClock(self.fixed),limit=1)
        self.assertEqual((-signal.SIGKILL,"RECOVERY_OWNER_STOP_UNPROVEN"),
            (stopped.returncode,stopped.finalization))
        self.assertTrue(stopped.wait_observed);self.assertFalse(stopped.group_empty)
        row=self.physical_row();owner=row["physical_process_owner"]
        self.assertEqual("BOUNDARY",row["physical_kind"]);self.assertIsNotNone(row["physical_token"])
        self.assertEqual(row["physical_token"],owner["physical_token"])
        self.assertEqual(stopped.generation,owner["generation"])
        lease=IsolatedRecoveryScheduler(self.g).active_lease(scope=self.scope,budget=self.budget())
        self.assertEqual((lease.token,lease.owner_generation,list(lease.attempt_ids)),
            (owner["lease_token"],owner["generation"],owner["attempt_ids"]))
        self.assertEqual((self.scope.market,self.account,self.scope.epoch,self.scope.trading_date.isoformat(),1),
            (owner["market"],owner["account"],owner["epoch"],owner["trade_date"],owner["writer_term"]))
        self.assertEqual(owner["child_identity"][0],owner["child_identity"][1])
        self.assertNotEqual(owner["parent_identity"][0],owner["child_identity"][0])
        self.assertIsNone(row["active_token"])
        return sup,row

    def assert_physical_released(self):
        row=self.physical_row()
        self.assertTrue(all(row[k] is None for k in ("physical_token","physical_epoch","physical_term",
            "physical_kind","physical_process_owner","active_token","lease_until_ms")))

    def test_owned_stop_binding_cross_term_reopens_only_original_identity(self):
        self.make();self.unknown()
        first=IsolatedBalancePoll(self.g,FixedClock(self.fixed)).poll(scope=self.scope,writer_term=1,
            read_balance=lambda scope:self.balance)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",first.status)
        sup,row=self.stopped_with_guard()
        self.assertEqual(first.source_token,row["verified_token"])
        with self.engine.begin() as c:
            c.execute(self.g.writer.update().where(self.g.writer.c.market==self.scope.market,
                self.g.writer.c.account==self.account).values(term=2))
        before=self.states();now=self.fixed+timedelta(seconds=31);calls=[]
        new=IsolatedBalancePoll(self.g,FixedClock(now))
        def fresh(scope):
            calls.append(scope);return replace(self.balance,observed_at=now)
        # No logical expiry or newer term releases the actual old callback.
        self.assertEqual("BALANCE_READ_ACTIVE",new.poll(scope=self.scope,writer_term=2,read_balance=fresh).status)
        self.assertEqual([],calls)
        self.assertEqual(row,self.physical_row())
        self.assertEqual("NO_OWNED_PROCESS",self.supervisor().poll_stopped().selection)
        self.assertEqual(row,self.physical_row())
        with patch("trader.compact_core_v4.recovery_process_supervisor._pidfd_wait_ready",return_value=False):
            nofd=sup.poll_stopped()
        self.assertEqual("RECOVERY_OWNER_STOP_UNPROVEN",nofd.finalization)
        self.assertEqual(row,self.physical_row());self.assertTrue(sup.pending)
        with patch("trader.compact_core_v4.recovery_process_supervisor._boot_id",return_value="wrong-boot"):
            noboot=sup.poll_stopped()
        self.assertEqual("RECOVERY_OWNER_STOP_UNPROVEN",noboot.finalization)
        self.assertEqual(row,self.physical_row());self.assertTrue(sup.pending)
        done=sup.poll_stopped()
        self.assertEqual("RECOVERY_BATCH_ABANDONED_NO_SETTLEMENT",done.finalization)
        self.assertTrue(done.wait_observed and done.group_empty)
        self.assert_physical_released()
        after=self.physical_row()
        for k in ("verified_token","verified_roster","verified_source_digest","next_ms","failures"):
            self.assertEqual(row[k],after[k])
        self.assertEqual(before,self.states());self.assert_unknown_fenced()
        self.assertEqual("BALANCE_SOURCE_VERIFIED",new.poll(scope=self.scope,writer_term=2,read_balance=fresh).status)
        self.assertEqual([self.scope],calls)
        self.assertEqual("NO_OWNED_PROCESS",sup.poll_stopped().selection)
        print("V4_PROCESS_PHYSICAL_CROSS_TERM actual_sigkill=1 previous_term=1 current_term=2 "
              "expired_gets=0 pidfd_unproved=1 boot_unproved=1 fresh_gets=1 duplicate_send=0",flush=True)

    def test_exact_child_binding_mismatches_keep_both_guards(self):
        self.make();before=self.states();sup,row=self.stopped_with_guard()
        owner=row["physical_process_owner"]
        for field,value in (("lease_token","foreign"),("generation","foreign"),
                            ("market","US"),("account","foreign"),("epoch","other"),
                            ("trade_date","2000-01-01"),("writer_term",2),("writer_term",True),("writer_term",1.0),
                            ("attempt_ids",["foreign"]),("physical_token","foreign"),
                            ("child_identity",[owner["child_identity"][0],owner["child_identity"][1],
                                owner["child_identity"][2]+1,owner["child_identity"][3]]),
                            ("child_identity",[float(owner["child_identity"][0]),owner["child_identity"][1],
                                owner["child_identity"][2],owner["child_identity"][3]]),
                            ("child_identity",[owner["child_identity"][0],owner["child_identity"][1],
                                float(owner["child_identity"][2]),owner["child_identity"][3]]),
                            ("parent_identity",[1,1,1,"foreign"])):
            with self.subTest(field=field):
                self.set_physical(physical_process_owner={**owner,field:value})
                self.assertEqual("BOOKKEEPING_UNPROVEN",sup.poll_stopped().finalization)
                self.assertTrue(sup.pending)
                self.assertEqual(row["physical_token"],self.physical_row()["physical_token"])
                self.assertIsNotNone(IsolatedRecoveryScheduler(self.g).active_lease(scope=self.scope,budget=self.budget()))
                self.set_physical(physical_process_owner=owner)
        self.set_physical(physical_token="foreign-token")
        self.assertEqual("BOOKKEEPING_UNPROVEN",sup.poll_stopped().finalization)
        self.assertEqual("foreign-token",self.physical_row()["physical_token"])
        self.set_physical(physical_process_owner={"malformed":"unrelated"})
        self.assertEqual("BOOKKEEPING_UNPROVEN",sup.poll_stopped().finalization)
        self.assertTrue(sup.pending)
        self.set_physical(physical_token=row["physical_token"],physical_process_owner=owner)
        self.set_physical(physical_term=2)
        self.assertEqual("BOOKKEEPING_UNPROVEN",sup.poll_stopped().finalization)
        self.assertEqual(2,self.physical_row()["physical_term"])
        self.set_physical(physical_term=1)
        with self.engine.begin() as c:c.execute(self.g.writer.update().values(epoch="unrelated-epoch"))
        self.assertEqual("BOOKKEEPING_UNPROVEN",sup.poll_stopped().finalization)
        self.assertEqual(row,self.physical_row())
        with self.engine.begin() as c:c.execute(self.g.writer.update().values(epoch=self.scope.epoch))
        self.assertEqual("RECOVERY_BATCH_ABANDONED_NO_SETTLEMENT",sup.poll_stopped().finalization)
        self.assert_physical_released();self.assertEqual(before,self.states())
        print("V4_PROCESS_PHYSICAL_BINDING_NEGATIVES exact_owner_mismatches=19 "
              "cursor_retained=1 source_published=0",flush=True)

    def test_actual_child_stop_release_sql_fault_retains_guard_and_retries(self):
        self.make();before=self.states();sup,row=self.stopped_with_guard();errors=[]
        if self.engine.dialect.name!="postgresql":self.skipTest("actual PG server constraint")
        def seen(ctx):
            if getattr(ctx.original_exception,"pgcode",None)=="23514":errors.append("23514")
        with self.engine.begin() as c:c.exec_driver_sql(
            "ALTER TABLE cc_v4_iso_balance_poll ADD CONSTRAINT fixture_no_stopped_release CHECK (physical_token IS NOT NULL)")
        sa.event.listen(self.engine,"handle_error",seen)
        try:
            failed=sup.poll_stopped()
            self.assertEqual("BOOKKEEPING_UNPROVEN",failed.finalization)
            self.assertEqual(["23514"],errors);self.assertTrue(sup.pending)
            self.assertEqual(row,self.physical_row())
            self.assertIsNotNone(IsolatedRecoveryScheduler(self.g).active_lease(scope=self.scope,budget=self.budget()))
        finally:
            sa.event.remove(self.engine,"handle_error",seen)
            with self.engine.begin() as c:c.exec_driver_sql(
                "ALTER TABLE cc_v4_iso_balance_poll DROP CONSTRAINT IF EXISTS fixture_no_stopped_release")
        self.assertEqual("RECOVERY_BATCH_ABANDONED_NO_SETTLEMENT",sup.poll_stopped().finalization)
        self.assert_physical_released();self.assertEqual(before,self.states())
        self.assertEqual("NO_OWNED_PROCESS",sup.poll_stopped().selection)
        print("V4_PROCESS_PHYSICAL_RELEASE_SQL actual_sqlstate=23514 failed_retained=1 "
              "retry_released=1 order_state_change=0",flush=True)

    def test_stopped_child_cannot_clear_foreign_poll_token(self):
        self.make();before=self.states();sup,row=self.stopped_with_guard()
        # Fault fixture replaces only the guard metadata with a different
        # ordinary owner. It is not evidence to release this foreign read.
        self.set_physical(physical_token="f"*32,physical_kind="POLL",physical_process_owner=None,
            active_token="f"*32,lease_until_ms=int(self.fixed.timestamp()*1000)+30_000)
        foreign=self.physical_row()
        self.assertEqual("RECOVERY_BATCH_ABANDONED_NO_SETTLEMENT",sup.poll_stopped().finalization)
        self.assertEqual(foreign,self.physical_row());self.assertEqual(before,self.states())
        print("V4_PROCESS_PHYSICAL_FOREIGN_POLL foreign_token_retained=1",flush=True)

    def test_child_death_before_guard_acquisition_has_no_balance_metadata(self):
        self.make();before=self.states()
        # First clock invocation occurs in the child before its preflight
        # transaction and before any physical token write.
        result=self.supervisor().run(read_balance=ReadFixture(),read_original=ReadFixture(),
            now=ReadFixture(mode="kill"),limit=1)
        self.assertEqual((-signal.SIGKILL,"RECOVERY_BATCH_ABANDONED_NO_SETTLEMENT"),
            (result.returncode,result.finalization))
        self.assertTrue(result.wait_observed and result.group_empty)
        self.assertEqual(0,self.count(self.g.balance_poll_state))
        self.assertEqual(before,self.states())

    def test_actual_blocked_ordinary_poll_not_released_by_stopped_boundary_child(self):
        self.make();before=self.states();started=Event();release=Event();calls=[];wall=[self.fixed]
        def ordinary(scope):
            calls.append(scope);started.set();self.assertTrue(release.wait(10))
            return self.balance
        poll=IsolatedBalancePoll(self.g,lambda:wall[0])
        with ThreadPoolExecutor(max_workers=1) as pool:
            future=pool.submit(poll.poll,scope=self.scope,writer_term=1,read_balance=ordinary)
            try:
                self.assertTrue(started.wait(5));row=self.physical_row()
                self.assertEqual("POLL",row["physical_kind"]);self.assertIsNone(row["physical_process_owner"])
                wall[0]+=timedelta(seconds=31)
                result=self.supervisor().run(read_balance=ReadFixture(mode="kill"),read_original=ReadFixture(),
                    now=FixedClock(wall[0]),limit=1)
                self.assertEqual(("NORMAL_RETURN","RECOVERY_BATCH_RECORDED",("BALANCE_READ_ACTIVE",)),
                    (result.classification,result.finalization,result.outcomes))
                self.assertEqual(row,self.physical_row());self.assertFalse(future.done())
                self.assertEqual("BALANCE_READ_ACTIVE",poll.poll(scope=self.scope,writer_term=1,
                    read_balance=lambda s:self.fail("competing native GET")).status)
            finally:release.set()
            self.assertEqual("BALANCE_SOURCE_UNVERIFIED",future.result(timeout=5).status)
        self.assert_physical_released();self.assertEqual([self.scope],calls)
        self.assertEqual(before,self.states())
        print("V4_PROCESS_PHYSICAL_ORDINARY_BLOCKED expired_overlap=0 foreign_ordinary_released=0",flush=True)


    def test_residual_partial_physical_fields_never_overwritten(self):
        self.make();before=self.states();calls=[]
        poll=IsolatedBalancePoll(self.g,FixedClock(self.fixed))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",poll.poll(scope=self.scope,writer_term=1,
            read_balance=lambda scope:self.balance).status)
        original=self.physical_row()
        for field,value in (("physical_epoch",self.scope.epoch),("physical_term",1),("physical_kind","BOUNDARY"),
                            ("lease_until_ms",int(self.fixed.timestamp()*1000)+30_000)):
            self.set_physical(**{field:value})
            residual=self.physical_row()
            self.assertIsNone(residual["physical_token"]);self.assertIsNone(residual["physical_process_owner"])
            def unexpected(*args,**kw):
                calls.append("unexpected");return self.balance
            self.assertEqual("BALANCE_READ_ACTIVE",poll.poll(scope=self.scope,writer_term=1,
                read_balance=unexpected).status)
            self.assertEqual(("BALANCE_READ_ACTIVE",None),poll.run_boundary_balance(scope=self.scope,writer_term=1,
                budget=self.budget(),read=unexpected))
            self.assertEqual(residual,self.physical_row())
            self.set_physical(**{field:None})
        self.assertEqual([],calls);self.assertEqual(original,self.physical_row());self.assertEqual(before,self.states())
        print("V4_PROCESS_PHYSICAL_RESIDUE partial_rows=4 ordinary_GETs=0 boundary_GETs=0 "
              "source_state_unchanged=1",flush=True)

    def test_same_input_normal_5_10_15_holdings(self):
        # Native same-input scheduler path (no trusted source => no economic
        # changes). Compare process supervision cost, not whole trading Tick.
        for n in (5,10,15):
            with self.subTest(holdings=n):
                # Reinitialize isolated schema between sizes only.
                if n!=5:
                    self.tearDown();self.setUp()
                self.seed(n)
                before=self.states();timings=[[],[]]
                fixed=FixedClock(datetime.fromisoformat("2026-12-24T05:00:00+00:00"))
                def reset_cursor():
                    with self.engine.begin() as c:c.execute(self.g.recovery_cursor.delete())
                for i in range(3):
                    for arm in ((0,1) if i%2==0 else (1,0)):
                        reset_cursor();start=time.perf_counter()
                        if arm==0:
                            w=IsolatedBoundaryRecovery(self.g,read_balance=ReadFixture(),read_original=ReadFixture(),now=fixed)
                            got=IsolatedRecoveryScheduler(self.g).run(scope=self.scope,owner_generation="baseline",
                                worker=w,budget=BoundaryRecoveryBudget.start("AM_START"),
                                completion_budget=self.budget,limit=4)
                        else:
                            got=self.supervisor().run(read_balance=ReadFixture(),read_original=ReadFixture(),
                                now=fixed,limit=4)
                            self.assertEqual("NORMAL_RETURN",got.classification)
                        timings[arm].append((time.perf_counter()-start)*1000)
                        self.assertEqual(("SELECTED","RECOVERY_BATCH_RECORDED",("BALANCE_SOURCE_UNPROVEN",)*4),
                            (got.selection,got.finalization,got.outcomes))
                        self.assertEqual(before,self.states())
                for arm,values in enumerate(timings):
                    print(f"V4_PROCESS_NORMAL holdings={n} arm={arm} n={len(values)} "
                          f"mean_ms={mean(values):.3f} p50_ms={median(values):.3f} "
                          f"p95_ms={max(values):.3f} max_ms={max(values):.3f}")

@unittest.skipUnless(os.getenv("CC_V4_RECOVERY_PROCESS_REPLAY")=="1",
                     "dedicated real-child replay workflow")
class ActualCadenceProcessContract(unittest.TestCase):
    setup_case=cadence_fixture.IndependentRecoveryCadence.setup_case
    cleanup_case=cadence_fixture.IndependentRecoveryCadence.cleanup_case
    inputs=cadence_fixture.IndependentRecoveryCadence.inputs
    offer_claim=cadence_fixture.IndependentRecoveryCadence.offer_claim
    hard=cadence_fixture.IndependentRecoveryCadence.hard
    identity=cadence_fixture.IndependentRecoveryCadence.identity
    send=cadence_fixture.IndependentRecoveryCadence.send
    count=cadence_fixture.IndependentRecoveryCadence.count
    def test_actual_cadence_preserves_unknown_after_supervised_kill_and_restart(self):
        self.setup_case(5)
        try:
            self.send(self.symbols[0],"a-old",bind=True)
            self.send(self.symbols[1],"b-unknown",bind=False)
            def cadence(read_balance):
                worker=IsolatedBoundaryRecovery(self.g,read_balance=read_balance,
                    read_original=ReadFixture(),now=FixedClock(self.now))
                return IsolatedRecoveryCadence(receipt_runtime=self.rt.receipts,boundary_worker=worker,
                    owner_generation="isolated-caller",phase="AM_START",current_interval=5,
                    audit_interval=30,boundary_interval=60,supervise_boundary_process=True)
            first=cadence(ReadFixture(mode="kill"))
            result=first.run_boundary()
            self.assertEqual("RAN",result.status)
            self.assertEqual(("UNREQUESTED_KILL","RECOVERY_BATCH_ABANDONED_NO_SETTLEMENT"),
                (result.result.classification,result.result.finalization))
            self.assertEqual("NOT_DUE",first.run_boundary().status)
            # Independent real recovery cadence and durable source receipt
            # state after reopening the existing session-shaped fixture.
            second=cadence(ReadFixture())
            after=second.run_boundary()
            self.assertEqual(("NORMAL_RETURN","RECOVERY_BATCH_RECORDED",("BALANCE_SOURCE_UNPROVEN",)),
                (after.result.classification,after.result.finalization,after.result.outcomes))
            self.assertEqual("RAN",second.run_current().status)
            self.assertEqual("RAN",second.run_audit().status)
            with self.engine.connect() as db:
                self.assertCountEqual([("a-old",False,0),("b-unknown",False,0)],
                    db.execute(sa.select(self.g.reservations.c.attempt_id,self.g.reservations.c.terminal,
                        self.g.reservations.c.filled)).all())
                self.assertEqual(2,db.execute(sa.select(sa.func.count()).select_from(self.g.dispatch_journal)).scalar_one())
            self.assertEqual(0,self.count(self.g.cancel_proofs))
        finally:self.cleanup_case()

    def test_default_boundary_clock_spawns_real_cadence(self):
        self.setup_case(5)
        try:
            # Current real NY date, independent of the frozen historical
            # session fixture/calendar; only the boundary lane is invoked.
            current=replace(self.s,trading_date=datetime.now(timezone.utc).astimezone(
                ZoneInfo("America/New_York")).date())
            symbol=self.symbols[0]
            ident=SemanticActionIdentity("practice",self.account,"US",current.epoch,
                "US_STANDARD","cycle-"+symbol,"SELL:HARD_STOP_FULL_EXIT",current.trading_date)
            self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.g.reserve_sell(
                scope=current,identity=ident,symbol=symbol,attempt_id="clock-old",
                client_order_key="key-clock-old",qty=10,writer_term=1,
                custody_snapshot_id="snap",verified_fresh_custody=True).status)
            self.assertEqual("ACK_BOUND_NO_DISPATCH",IsolatedSettlementInbox(self.g).bind_ack(
                identity=ident,symbol=symbol,attempt_id="clock-old",client_key="key-clock-old",
                broker_order_no="clock-original",exchange="NASDAQ",proof_digest="clock-proof",
                authoritative_ack=True))
            receipt_runtime=IsolatedUSReceiptRuntime(scope=current,gateway=self.g,cash_gate=self.buy,
                sell_outcomes=self.rt._sell.outcomes,buy_outcomes=self.rt._buy.outcomes,
                native_events=self.rt._inbox.events)
            worker=IsolatedBoundaryRecovery(self.g,read_balance=ReadFixture(),read_original=ReadFixture())
            cadence=IsolatedRecoveryCadence(receipt_runtime=receipt_runtime,boundary_worker=worker,
                owner_generation="default-clock",phase="AM_START",current_interval=5,
                audit_interval=30,boundary_interval=60,supervise_boundary_process=True)
            ran=cadence.run_boundary()
            self.assertEqual("RAN",ran.status)
            self.assertEqual(("SELECTED","NORMAL_RETURN","RECOVERY_BATCH_RECORDED",
                ("BALANCE_SOURCE_UNPROVEN",)),(ran.result.selection,ran.result.classification,
                ran.result.finalization,ran.result.outcomes))
            self.assertTrue(ran.result.wait_observed and ran.result.group_empty)
            self.assertEqual(0,self.count(self.g.cancel_proofs))
            self.assertEqual(0,self.count(self.g.dispatch_journal))
        finally:self.cleanup_case()
