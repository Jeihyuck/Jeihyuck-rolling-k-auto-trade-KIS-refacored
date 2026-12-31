from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
import unittest
import sqlalchemy as sa

import test_boundary_recovery as sources
import test_settlement_inbox as fixturemod
from trader.compact_core_v4.recovery_scheduler import IsolatedRecoveryScheduler
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery
from trader.compact_core_v4.recovery_budget import BoundaryRecoveryBudget
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.settlement.schema import metadata


class FairRecoveryContract(unittest.TestCase):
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

    def seed(self,n=10):
        self.ready()
        self.clock=[0.]
        for i in range(1,n):
            symbol=f"T{i:02d}";life=f"life-extra-{i:02d}";attempt=f"b{i:02d}"
            with self.engine.begin() as c:
                c.execute(self.g.custody.insert().values(market="KR",account=self.account,symbol=symbol,snapshot_id="snap",holding=10,orderable=10,uncertain=False))
                c.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch="epoch",owner="PB1",lifecycle=life,symbol=symbol))
            ident=self.identity(life=life)
            self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(attempt,ident=ident,symbol=symbol))
            self.assertEqual("ACK_BOUND_NO_DISPATCH",self.inbox.bind_ack(identity=ident,symbol=symbol,attempt_id=attempt,client_key="key-"+attempt,
                                  broker_order_no="original-"+attempt,exchange="KRX",proof_digest="ack-"+attempt,authoritative_ack=True))

    def budget(self):
        return BoundaryRecoveryBudget.start("AM_START",clock=lambda:self.clock[0])

    def select(self,scheduler,limit=4,owner="worker1",scope=None):
        return scheduler.select(scope=scope or self.scope,owner_generation=owner,limit=limit,budget=self.budget())

    def test_ten_unresolved_round_robin_survives_restart_and_wrap(self):
        self.seed();seen=[]
        for i in range(11):
            worker=IsolatedRecoveryScheduler(self.g)
            s=self.select(worker,limit=1,owner=str(i))
            self.assertEqual("SELECTED",s.status)
            seen.extend(t.attempt_id for t in s.batch.targets)
            self.assertEqual("RECOVERY_BATCH_RECORDED",worker.complete(batch=s.batch,outcomes=("ORIGINAL_BOOK_UNPROVEN",),budget=self.budget()))
        self.assertEqual(["a"]+[f"b{i:02d}" for i in range(1,10)]+["a"],seen)
        self.assertEqual(10,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.cancel_proofs))
        self.assertEqual("INSUFFICIENT_UNRESERVED_CUSTODY",self.reserve("peer",ident=self.identity("KR_INFINITE","life2")))

    def test_deferred_first_rotates_only_attempted_prefix(self):
        self.seed();worker=IsolatedRecoveryScheduler(self.g)
        first=self.select(worker)
        self.assertEqual(("a","b01","b02","b03"),first.batch.lease.attempt_ids)
        self.assertEqual("RECOVERY_BATCH_RECORDED",worker.complete(batch=first.batch,
                        outcomes=("DEFERRED_BUDGET",)+("NOT_ATTEMPTED_BUDGET",)*3,budget=self.budget()))
        second=self.select(worker)
        self.assertEqual(("b01","b02","b03","b04"),second.batch.lease.attempt_ids)
        self.assertEqual("RECOVERY_BATCH_RECORDED",worker.complete(batch=second.batch,
                        outcomes=("ORIGINAL_BOOK_UNPROVEN","DEFERRED_BUDGET","NOT_ATTEMPTED_BUDGET","NOT_ATTEMPTED_BUDGET"),budget=self.budget()))
        third=self.select(worker)
        self.assertEqual(("b03","b04","b05","b06"),third.batch.lease.attempt_ids)

    def test_source_refusal_restores_original_cursor_for_multi_target_batch(self):
        self.seed(5);worker=IsolatedRecoveryScheduler(self.g)
        first=self.select(worker,limit=1)
        self.assertEqual(("a",),first.batch.lease.attempt_ids)
        self.assertEqual("RECOVERY_BATCH_RECORDED",worker.complete(batch=first.batch,
            outcomes=("ORIGINAL_BOOK_UNPROVEN",),budget=self.budget()))
        for outcome in ("BALANCE_READ_ACTIVE","BALANCE_RETRY_DEFERRED","BALANCE_WRITER_FENCED","BALANCE_PHYSICAL_RELEASE_UNPROVEN"):
            worker=IsolatedRecoveryScheduler(self.g)
            selected=self.select(worker,limit=4)
            self.assertEqual(("b01","b02","b03","b04"),selected.batch.lease.attempt_ids)
            self.assertEqual("RECOVERY_BATCH_RECORDED",worker.complete(batch=selected.batch,
                outcomes=(outcome,)*4,budget=self.budget()))
        selected=self.select(worker,limit=4)
        self.assertEqual(("b01","b02","b03","b04"),selected.batch.lease.attempt_ids)
        self.assertEqual("RECOVERY_BATCH_RECORDED",worker.complete(batch=selected.batch,
            outcomes=("ORIGINAL_BOOK_UNPROVEN",)*4,budget=self.budget()))
        self.assertEqual("a",self.select(worker,limit=1).batch.targets[0].attempt_id)
        self.assertEqual(5,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.cancel_proofs))

    def test_concurrent_workers_one_active_batch_and_verified_stop_recovery(self):
        self.seed();first=IsolatedRecoveryScheduler(self.g);second=IsolatedRecoveryScheduler(self.g)
        with ThreadPoolExecutor(max_workers=2) as pool:
            a=pool.submit(self.select,first,1,"process-a")
            b=pool.submit(self.select,second,1,"process-b")
            results=[a.result(),b.result()]
        self.assertCountEqual(["SELECTED","RECOVERY_BATCH_ACTIVE"],[r.status for r in results])
        selected=next(r.batch for r in results if r.batch)
        restarted=IsolatedRecoveryScheduler(self.g)
        lease=restarted.active_lease(scope=self.scope,budget=self.budget())
        self.assertEqual(selected.lease,lease)
        self.assertEqual("RECOVERY_OWNER_STOP_UNPROVEN",restarted.abandon_stopped(lease=lease,verified_owner_stopped=False,budget=self.budget()))
        self.assertEqual("RECOVERY_BATCH_ACTIVE",self.select(restarted,owner="new").status)
        self.assertEqual("RECOVERY_BATCH_ABANDONED_NO_SETTLEMENT",restarted.abandon_stopped(
                        lease=lease,verified_owner_stopped=True,budget=self.budget()))
        self.assertEqual("b01",self.select(restarted,limit=1,owner="new").batch.targets[0].attempt_id)
        self.assertEqual("RECOVERY_BATCH_IDENTITY_UNPROVEN",restarted.complete(batch=selected,outcomes=("ORIGINAL_BOOK_UNPROVEN",),budget=self.budget()))
        self.assertEqual(0,self.count(self.g.cancel_proofs))

    def test_existing_cursor_poll_never_reseeds_and_retains_exact_lease(self):
        self.seed(2);scheduler=IsolatedRecoveryScheduler(self.g)
        selected=self.select(scheduler,limit=1).batch
        us=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        self.assertEqual("NO_CANCEL_CANDIDATES",self.select(scheduler,scope=us).status)
        calls=[]
        def capture(conn,cursor,statement,params,context,executemany):
            if "cc_v4_iso_recovery_cursor" in statement:
                calls.append(statement)
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:
            for i in range(100):
                restarted=IsolatedRecoveryScheduler(self.g)
                self.assertEqual("RECOVERY_BATCH_ACTIVE",self.select(restarted,owner=str(i)).status)
                self.assertEqual("NO_CANCEL_CANDIDATES",self.select(restarted,scope=us).status)
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        self.assertEqual(selected.lease,scheduler.active_lease(scope=self.scope,budget=self.budget()))
        self.assertEqual(2,self.count(self.g.recovery_cursor))
        self.assertEqual(2,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.cancel_proofs))
        self.assertEqual(10,self.holding())
        inserts=sum(x.lstrip().upper().startswith("INSERT") for x in calls)
        print(f"RECOVERY_CURSOR_REPLAY polls=200 seed_inserts={inserts} cursor_sql={len(calls)}")
        self.assertEqual(0,inserts)
        self.assertEqual(200 if self.engine.dialect.name=="postgresql" else 400,len(calls))
        self.assertEqual("RECOVERY_BATCH_RECORDED",scheduler.complete(batch=selected,outcomes=("ORIGINAL_BOOK_UNPROVEN",),budget=self.budget()))
        self.assertEqual("b01",self.select(scheduler,limit=1).batch.targets[0].attempt_id)

    def test_cursor_claim_rollback_on_late_write(self):
        self.seed(2);worker=IsolatedRecoveryScheduler(self.g)
        def delay(conn,cursor,statement,params,context,executemany):
            if statement.startswith("UPDATE cc_v4_iso_recovery_cursor SET last_attempt_id"):
                self.clock[0]=10.1
        sa.event.listen(self.engine,"after_cursor_execute",delay)
        try:self.assertEqual("DEFERRED_BUDGET",self.select(worker,limit=1).status)
        finally:sa.event.remove(self.engine,"after_cursor_execute",delay)
        self.assertEqual(0,self.count(self.g.recovery_cursor))
        self.clock[0]=0.
        self.assertEqual("a",self.select(worker,limit=1).batch.targets[0].attempt_id)

    def test_scheduler_exact_source_bridge_and_no_revisit_terminal(self):
        self.make();worker=IsolatedBoundaryRecovery(self.g,read_balance=lambda **kw:self.balance,
                    read_original=lambda **kw:self.book,now=lambda:self.fixed)
        scheduler=IsolatedRecoveryScheduler(self.g)
        result=scheduler.run(scope=self.scope,owner_generation="process",worker=worker,budget=self.budget(),
                    completion_budget=BoundaryRecoveryBudget(20,lambda:self.clock[0]))
        self.assertEqual("SELECTED",result.selection)
        self.assertEqual(("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",),result.outcomes)
        self.assertEqual("RECOVERY_BATCH_RECORDED",result.finalization)
        self.assertEqual(1,self.count(self.g.cancel_proofs))
        self.assertEqual("NO_CANCEL_CANDIDATES",self.select(scheduler).status)

    def test_no_ack_not_a_cancel_candidate_and_market_isolation(self):
        self.seed(2)
        with self.engine.begin() as c:c.execute(self.g.ack_bindings.delete().where(self.g.ack_bindings.c.attempt_id=="a"))
        scheduler=IsolatedRecoveryScheduler(self.g)
        us=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        self.assertEqual("NO_CANCEL_CANDIDATES",self.select(scheduler,scope=us).status)
        sel=self.select(scheduler)
        self.assertEqual(("b01",),sel.batch.lease.attempt_ids)
        self.assertEqual("INSUFFICIENT_UNRESERVED_CUSTODY",self.reserve("other",ident=self.identity("KR_INFINITE","life2")))

    def test_budget_expired_source_finalizes_only_scheduler_metadata(self):
        self.make()
        ident=self.identity(life="life3")
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("b",ident=ident,symbol="B"))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.inbox.bind_ack(identity=ident,symbol="B",attempt_id="b",
                    client_key="key-b",broker_order_no="original-b",exchange="KRX",proof_digest="ack-b",authoritative_ack=True))
        def slow(**kw):
            self.clock[0]=10.1
            return self.balance
        worker=IsolatedBoundaryRecovery(self.g,read_balance=slow,read_original=lambda **kw:self.fail("late book read"),now=lambda:self.fixed)
        scheduler=IsolatedRecoveryScheduler(self.g)
        result=scheduler.run(scope=self.scope,owner_generation="process",worker=worker,budget=self.budget(),
                    completion_budget=BoundaryRecoveryBudget(20,lambda:self.clock[0]))
        self.assertEqual(("DEFERRED_BUDGET","NOT_ATTEMPTED_BUDGET"),result.outcomes)
        self.assertEqual("RECOVERY_BATCH_RECORDED",result.finalization)
        self.assertEqual(0,self.count(self.g.cancel_proofs));self.assertEqual(2,self.count(self.g.reservations))
        self.assertEqual(("b","a"),self.select(scheduler).batch.lease.attempt_ids)

    def test_active_lease_survives_session_rollover_and_failed_completion(self):
        self.seed(2);scheduler=IsolatedRecoveryScheduler(self.g)
        selected=self.select(scheduler,limit=1).batch
        expired=BoundaryRecoveryBudget(0,lambda:0)
        self.assertEqual("DEFERRED_BUDGET",scheduler.complete(batch=selected,outcomes=("ORIGINAL_BOOK_UNPROVEN",),budget=expired))
        tomorrow=replace(self.scope,trading_date=self.scope.trading_date+timedelta(days=1))
        restarted=IsolatedRecoveryScheduler(self.g)
        self.assertEqual("RECOVERY_BATCH_ACTIVE",self.select(restarted,scope=tomorrow).status)
        self.assertEqual(selected.lease,restarted.active_lease(scope=tomorrow,budget=self.budget()))
        self.assertEqual("RECOVERY_BATCH_RECORDED",restarted.complete(batch=selected,outcomes=("ORIGINAL_BOOK_UNPROVEN",),budget=self.budget()))
        self.assertEqual("b01",self.select(restarted,scope=tomorrow,limit=1).batch.targets[0].attempt_id)

    def test_synchronous_source_exception_releases_only_own_scheduling_lease(self):
        self.make();scheduler=IsolatedRecoveryScheduler(self.g)
        def broken(**kw):
            raise RuntimeError("synthetic source failure")
        worker=IsolatedBoundaryRecovery(self.g,read_balance=broken,read_original=lambda **kw:self.fail("unreached"),
            now=lambda:self.fixed)
        # Without the fix, the original economic fences are intact but the
        # abandoned scheduling token blocks this still-living generation.
        with self.assertRaisesRegex(RuntimeError,"synthetic source failure"):
            scheduler.run(scope=self.scope,owner_generation="same-process",worker=worker,budget=self.budget(),
                completion_budget=BoundaryRecoveryBudget(20,lambda:self.clock[0]))
        self.assertIsNone(scheduler.active_lease(scope=self.scope,budget=self.budget()))
        self.assertEqual("SELECTED",self.select(scheduler,limit=1,owner="same-process").status)
        self.assertEqual(1,self.count(self.g.reservations))
        self.assertEqual(0,self.count(self.g.cancel_proofs))
        self.assertEqual(10,self.holding())

    def test_cleanup_budget_failure_retains_exact_lease_and_original_error(self):
        self.make();scheduler=IsolatedRecoveryScheduler(self.g)
        def broken(**kw):raise RuntimeError("original source error")
        worker=IsolatedBoundaryRecovery(self.g,read_balance=broken,read_original=lambda **kw:None,now=lambda:self.fixed)
        with self.assertRaisesRegex(RuntimeError,"original source error") as raised:
            scheduler.run(scope=self.scope,owner_generation="same-process",worker=worker,budget=self.budget(),
                completion_budget=lambda:BoundaryRecoveryBudget(0,lambda:0))
        self.assertIn("DEFERRED_BUDGET",raised.exception.__notes__)
        lease=scheduler.active_lease(scope=self.scope,budget=self.budget())
        self.assertEqual("same-process",lease.owner_generation)
        self.assertEqual("RECOVERY_BATCH_ACTIVE",self.select(scheduler,owner="other").status)
        self.assertEqual("RECOVERY_OWNER_STOP_UNPROVEN",scheduler.abandon_stopped(lease=lease,
            verified_owner_stopped=False,budget=self.budget()))
        self.assertEqual(0,self.count(self.g.cancel_proofs))
        self.assertEqual(10,self.holding())

    def test_legacy_preallocated_completion_budget_expires_during_long_source(self):
        self.make();scheduler=IsolatedRecoveryScheduler(self.g)
        def blocked(**kw):
            self.clock[0]+=123*60
            return self.balance
        worker=IsolatedBoundaryRecovery(self.g,read_balance=blocked,read_original=lambda **kw:self.fail("late source"),
            now=lambda:self.fixed)
        result=scheduler.run(scope=self.scope,owner_generation="legacy",worker=worker,budget=self.budget(),
            completion_budget=BoundaryRecoveryBudget(20,lambda:self.clock[0]))
        self.assertEqual(("DEFERRED_BUDGET",),result.outcomes)
        self.assertEqual("DEFERRED_BUDGET",result.finalization)
        self.assertEqual("RECOVERY_BATCH_ACTIVE",self.select(scheduler,owner="legacy").status)
        self.assertEqual(0,self.count(self.g.cancel_proofs))
