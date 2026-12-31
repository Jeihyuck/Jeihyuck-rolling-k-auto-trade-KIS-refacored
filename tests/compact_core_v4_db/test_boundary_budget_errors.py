"""Isolated boundary budget must distinguish deadline from shutdown."""
import unittest
from types import SimpleNamespace
from unittest.mock import patch
import sqlalchemy as sa

import test_recovery_scheduler as sched_fixture
import test_cancel_recovery as cancel_fixture
import test_boundary_recovery as boundary_fixture
from trader.compact_core_v4.recovery_budget import BoundaryRecoveryBudget
from trader.compact_core_v4.recovery_scheduler import IsolatedRecoveryScheduler
from trader.compact_core_v4.cancel_recovery import IsolatedCancelRecovery
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery


def db_error(state, primary, invalidated=False):
    orig = RuntimeError(primary)
    orig.sqlstate = state
    orig.diag = SimpleNamespace(message_primary=primary)
    return sa.exc.DBAPIError("fixture", {}, orig, connection_invalidated=invalidated)


def external_errors():
    return (
        db_error("57014","canceling statement due to user request"),
        db_error("57014","canceling statement due to statement timeout",True),
        db_error("55P03","canceling statement due to lock timeout",True),
        db_error("57014","unrecognized server diagnostic"),
        db_error("08006","connection failure"),
    )


def timeout_errors():
    return (
        db_error("57014","canceling statement due to statement timeout"),
        db_error("55P03","canceling statement due to lock timeout"),
    )


class BoundaryBudgetErrors(unittest.TestCase):
    setUp = sched_fixture.FairRecoveryContract.setUp
    tearDown = sched_fixture.FairRecoveryContract.tearDown
    identity = sched_fixture.FairRecoveryContract.identity
    reserve = sched_fixture.FairRecoveryContract.reserve
    count = sched_fixture.FairRecoveryContract.count
    ready = sched_fixture.FairRecoveryContract.ready
    observation = sched_fixture.FairRecoveryContract.observation
    receive = sched_fixture.FairRecoveryContract.receive
    holding = sched_fixture.FairRecoveryContract.holding
    make = boundary_fixture.BoundarySourcesContract.make
    run_batch = boundary_fixture.BoundarySourcesContract.run_batch
    proof = cancel_fixture.CancelRecoveryContract.proof
    seed = sched_fixture.FairRecoveryContract.seed
    budget = sched_fixture.FairRecoveryContract.budget
    select = sched_fixture.FairRecoveryContract.select

    def test_preflight_external_cancel_never_reaches_broker_adapters(self):
        self.make()
        for exc in external_errors():
            with self.subTest(state=exc.orig.sqlstate,primary=str(exc.orig)):
                with patch.object(IsolatedBoundaryRecovery,"_preflight",side_effect=exc):
                    with self.assertRaises(sa.exc.DBAPIError) as cm:
                        self.run_batch()
                    self.assertIs(exc,cm.exception)
        self.assertEqual([],self.calls)
        self.assertEqual(0,self.count(self.g.cancel_proofs))

    def test_preflight_proven_native_timeout_deferred(self):
        self.make()
        for exc in timeout_errors():
            with patch.object(IsolatedBoundaryRecovery,"_preflight",side_effect=exc):
                self.assertEqual(("DEFERRED_BUDGET",),self.run_batch())
        self.assertEqual([],self.calls)

    def test_economic_write_cancel_propagates_and_rolls_back(self):
        self.make()
        worker=IsolatedCancelRecovery(self.g)
        for exc in external_errors():
            with self.subTest(state=exc.orig.sqlstate,primary=str(exc.orig)):
                def abort(conn,cursor,stmt,params,ctx,many):
                    if stmt.startswith("UPDATE cc_v4_iso_reservation"):
                        raise exc
                sa.event.listen(self.engine,"after_cursor_execute",abort)
                try:
                    with self.assertRaises(sa.exc.DBAPIError) as cm:
                        worker.apply(identity=self.ident,symbol="A",attempt_id="a",proof=self.proof(),budget=self.budget())
                    self.assertIs(exc,cm.exception)
                finally:sa.event.remove(self.engine,"after_cursor_execute",abort)
                self.assertEqual(0,self.count(self.g.cancel_proofs));self.assertEqual(10,self.holding())
        self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",worker.apply(
            identity=self.ident,symbol="A",attempt_id="a",proof=self.proof(),budget=self.budget()))
        self.assertEqual("CANCEL_ALREADY_APPLIED",worker.apply(
            identity=self.ident,symbol="A",attempt_id="a",proof=self.proof(),budget=self.budget()))

    def test_economic_write_native_timeout_deferred_then_replay(self):
        self.make();worker=IsolatedCancelRecovery(self.g)
        for exc in timeout_errors():
            def abort(conn,cursor,stmt,params,ctx,many):
                if stmt.startswith("UPDATE cc_v4_iso_reservation"):raise exc
            sa.event.listen(self.engine,"after_cursor_execute",abort)
            try:
                self.assertEqual("DEFERRED_BUDGET",worker.apply(identity=self.ident,symbol="A",attempt_id="a",proof=self.proof(),budget=self.budget()))
            finally:sa.event.remove(self.engine,"after_cursor_execute",abort)
            self.assertEqual(0,self.count(self.g.cancel_proofs));self.assertEqual(10,self.holding())
        self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",worker.apply(
            identity=self.ident,symbol="A",attempt_id="a",proof=self.proof(),budget=self.budget()))

    def test_rotation_external_cancel_preserves_cursor_and_lease(self):
        self.seed(2);scheduler=IsolatedRecoveryScheduler(self.g)
        for exc in external_errors():
            with self.subTest(state=exc.orig.sqlstate,primary=str(exc.orig)):
                with patch.object(scheduler,"_targets",side_effect=exc):
                    with self.assertRaises(sa.exc.DBAPIError) as cm:self.select(scheduler)
                    self.assertIs(exc,cm.exception)
                self.assertEqual(0,self.count(self.g.recovery_cursor))
        batch=self.select(scheduler,limit=1).batch
        for exc in external_errors():
            def abort(conn,cursor,stmt,params,ctx,many):
                if stmt.startswith("UPDATE cc_v4_iso_recovery_cursor"):raise exc
            sa.event.listen(self.engine,"after_cursor_execute",abort)
            try:
                with self.assertRaises(sa.exc.DBAPIError) as cm:
                    scheduler.complete(batch=batch,outcomes=("ORIGINAL_BOOK_UNPROVEN",),budget=self.budget())
                self.assertIs(exc,cm.exception)
            finally:sa.event.remove(self.engine,"after_cursor_execute",abort)
            self.assertEqual(batch.lease,scheduler.active_lease(scope=self.scope,budget=self.budget()))
        self.assertEqual("RECOVERY_BATCH_RECORDED",scheduler.complete(batch=batch,outcomes=("ORIGINAL_BOOK_UNPROVEN",),budget=self.budget()))
        self.assertEqual("b01",self.select(scheduler,limit=1).batch.targets[0].attempt_id)
        self.assertEqual(0,self.count(self.g.cancel_proofs))

    def test_rotation_native_timeout_deferred(self):
        self.seed(2);scheduler=IsolatedRecoveryScheduler(self.g)
        for exc in timeout_errors():
            with patch.object(scheduler,"_targets",side_effect=exc):
                self.assertEqual("DEFERRED_BUDGET",self.select(scheduler).status)
            self.assertEqual(0,self.count(self.g.recovery_cursor))
        self.assertEqual("a",self.select(scheduler,limit=1).batch.targets[0].attempt_id)

    def test_actual_pg_statement_timeout_is_recognized(self):
        if self.engine.dialect.name!="postgresql":self.skipTest("isolated PostgreSQL only")
        self.seed(2);scheduler=IsolatedRecoveryScheduler(self.g)
        def actual_timeout(conn,*args,**kw):
            conn.execute(sa.text("SET LOCAL statement_timeout='50ms'"))
            conn.execute(sa.text("SELECT pg_sleep(0.25)"))
        with patch.object(scheduler,"_targets",side_effect=actual_timeout):
            self.assertEqual("DEFERRED_BUDGET",self.select(scheduler).status)
        self.assertEqual(0,self.count(self.g.recovery_cursor))
        self.assertEqual("a",self.select(scheduler,limit=1).batch.targets[0].attempt_id)
