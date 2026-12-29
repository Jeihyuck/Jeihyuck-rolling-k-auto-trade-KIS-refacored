from dataclasses import replace
import unittest
import sqlalchemy as sa
import test_settlement_inbox as fixturemod
from trader.compact_core_v4.cancel_recovery import IsolatedCancelRecovery,TerminalCancellationEvidence,BoundaryCancelCandidate
from trader.compact_core_v4.custody_refresh import IsolatedCustodyRefresh
from trader.compact_core_v4.recovery_budget import BoundaryRecoveryBudget


class CancelRecoveryContract(unittest.TestCase):
    setUp=fixturemod.SettlementInboxContract.setUp
    tearDown=fixturemod.SettlementInboxContract.tearDown
    identity=fixturemod.SettlementInboxContract.identity
    reserve=fixturemod.SettlementInboxContract.reserve
    count=fixturemod.SettlementInboxContract.count
    ready=fixturemod.SettlementInboxContract.ready
    observation=fixturemod.SettlementInboxContract.observation
    receive=fixturemod.SettlementInboxContract.receive
    holding=fixturemod.SettlementInboxContract.holding

    def proof(self,filled=0,**kw):
        data=dict(broker_order_no="synthetic-order",cancel_order_no="synthetic-cancel",client_key="key-a",trade_date=self.scope.trading_date,exchange="KRX",requested=10,filled=filled,cancelled=10-filled,open_qty=0,proof_digest="cancel-proof",authoritative=True)|kw
        return TerminalCancellationEvidence(**data)
    def cancel(self,proof):
        return IsolatedCancelRecovery(self.g).apply(identity=self.ident,symbol="A",attempt_id="a",proof=proof)
    def refresh(self,revision,holding):
        return IsolatedCustodyRefresh(self.g).refresh(scope=self.scope,symbol="A",writer_term=1,expected_revision=revision,previous_snapshot_id="snap",new_snapshot_id="next",broker_holding=holding,broker_orderable=holding,verified_fresh_custody=True)

    def test_partial_fill_and_exact_cancellation_releases_only_after_refresh(self):
        self.ready();self.inbox.drain(self.receive(4));p=self.proof(4)
        reads=[]
        from trader.settlement.schema import applications,evidence
        def capture(c,cursor,stmt,params,ctx,many):
            if stmt.lstrip().upper().startswith("SELECT") and (applications.name in stmt or evidence.name in stmt):
                reads.append(stmt)
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:
            self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",self.cancel(p))
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        self.assertEqual(1,len(reads))
        self.assertEqual(6,self.holding());self.assertEqual("CANCEL_ALREADY_APPLIED",self.cancel(p))
        self.assertEqual("CUSTODY_UNPROVEN",self.reserve("b",ident=self.identity("KR_INFINITE","life2"),qty=6))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.refresh(2,6))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("b",ident=self.identity("KR_INFINITE","life2"),qty=6,custody_snapshot_id="next"))
        self.assertEqual(6,self.holding())

    def test_zero_fill_cancellation_does_not_change_holding(self):
        self.ready();self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",self.cancel(self.proof()))
        self.assertEqual(10,self.holding());self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.refresh(1,10))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("b",ident=self.identity("KR_INFINITE","life2"),custody_snapshot_id="next"))

    def test_missing_or_incomplete_proof_does_not_release(self):
        self.ready()
        for p in (self.proof(authoritative=False),self.proof(open_qty=1),self.proof(cancelled=9),self.proof(broker_order_no="wrong"),self.proof(4)):
            self.assertNotEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",self.cancel(p))
        self.assertEqual(0,self.count(self.g.cancel_proofs));self.assertEqual(10,self.holding());self.assertEqual("INSUFFICIENT_UNRESERVED_CUSTODY",self.reserve("b",ident=self.identity("KR_INFINITE","life2")))

    def test_missing_original_ack_never_releases(self):
        from trader.settlement.schema import metadata
        metadata.drop_all(self.engine);metadata.create_all(self.engine)
        self.ident=self.identity();self.reserve("a")
        self.assertEqual("CANCEL_ORIGINAL_ACK_OR_RESERVATION_UNPROVEN",self.cancel(self.proof()))
        self.assertEqual(0,self.count(self.g.cancel_proofs))

    def test_filled_quantity_without_economic_ledger_not_accepted(self):
        self.ready()
        with self.engine.begin() as c:c.execute(self.g.reservations.update().where(self.g.reservations.c.attempt_id=="a").values(filled=4))
        self.assertEqual("CANCEL_PARTIAL_SETTLEMENT_UNPROVEN",self.cancel(self.proof(4)))
        self.assertEqual(0,self.count(self.g.cancel_proofs))

    def test_pending_fill_blocks_terminal_proof(self):
        self.ready();p=self.receive(4)
        self.assertEqual("FILL_EVIDENCE_PENDING",self.cancel(self.proof()))
        self.inbox.drain(p);self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",self.cancel(self.proof(4)))

    def test_atomic_rollback_on_cancel_terminal_projection(self):
        self.ready()
        @sa.event.listens_for(self.engine,"before_cursor_execute")
        def fail(conn,cursor,statement,parameters,context,executemany):
            if statement.startswith("UPDATE cc_v4_iso_reservation"):raise RuntimeError("cancel projection failed")
        try:
            with self.assertRaises(RuntimeError):self.cancel(self.proof())
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
        self.assertEqual(0,self.count(self.g.cancel_proofs));self.assertEqual(10,self.holding());self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",self.cancel(self.proof()))

    def test_late_claim_read_stops_next_query(self):
        self.ready()
        clock=[0.]
        budget=BoundaryRecoveryBudget.start("AM_START",clock=lambda:clock[0])
        calls=[]
        def delay(conn,cursor,statement,parameters,context,executemany):
            if statement.lstrip().startswith("SELECT") and "cc_v4_iso_" in statement:
                calls.append(statement)
                clock[0]=10.1
        sa.event.listen(self.engine,"after_cursor_execute",delay)
        try:
            result=IsolatedCancelRecovery(self.g).apply(identity=self.ident,symbol="A",attempt_id="a",proof=self.proof(),budget=budget)
        finally:
            sa.event.remove(self.engine,"after_cursor_execute",delay)
        self.assertEqual("DEFERRED_BUDGET",result)
        self.assertEqual(1,len(calls))
        self.assertEqual("custody",budget.stage)
        self.assertEqual(0,self.count(self.g.cancel_proofs))
        self.assertEqual("INSUFFICIENT_UNRESERVED_CUSTODY",self.reserve("b",ident=self.identity("KR_INFINITE","life2")))

    def test_late_terminal_update_rolls_back_then_exact_replay(self):
        self.ready();clock=[0.]
        budget=BoundaryRecoveryBudget.start("AM_START",clock=lambda:clock[0])
        def delay(conn,cursor,statement,parameters,context,executemany):
            if statement.startswith("UPDATE cc_v4_iso_reservation"):
                clock[0]=10.1
        sa.event.listen(self.engine,"after_cursor_execute",delay)
        try:
            result=IsolatedCancelRecovery(self.g).apply(identity=self.ident,symbol="A",attempt_id="a",proof=self.proof(),budget=budget)
        finally:
            sa.event.remove(self.engine,"after_cursor_execute",delay)
        self.assertEqual("DEFERRED_BUDGET",result)
        self.assertEqual("custody_fence",budget.stage)
        self.assertEqual(0,self.count(self.g.cancel_proofs));self.assertEqual(10,self.holding())
        self.assertEqual("INSUFFICIENT_UNRESERVED_CUSTODY",self.reserve("b",ident=self.identity("KR_INFINITE","life2")))
        self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",self.cancel(self.proof()))
        self.assertEqual("CANCEL_ALREADY_APPLIED",self.cancel(self.proof()))

    def test_us_recovery_budget_never_blocks_other_symbol_after_deferral(self):
        from trader.compact_core_v4.decision_events import Scope
        from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
        from trader.settlement.schema import metadata
        metadata.drop_all(self.engine);metadata.create_all(self.engine)
        scope=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        ident=self.identity(scope=scope)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("a",ident=ident,scope=scope))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",IsolatedSettlementInbox(self.g).bind_ack(identity=ident,symbol="A",attempt_id="a",client_key="key-a",broker_order_no="synthetic-order",exchange="NASDAQ",proof_digest="ack-proof",authoritative_ack=True))
        clock=[0.]
        budget=BoundaryRecoveryBudget.start("AM_START",clock=lambda:clock[0])
        clock[0]=10.1
        self.assertEqual("DEFERRED_BUDGET",IsolatedCancelRecovery(self.g).apply(identity=ident,symbol="A",attempt_id="a",proof=self.proof(exchange="NASDAQ"),budget=budget))
        self.assertEqual(0,self.count(self.g.cancel_proofs))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("b",scope=scope,ident=self.identity(life="life3",scope=scope),symbol="B"))
        self.assertEqual("INSUFFICIENT_UNRESERVED_CUSTODY",self.reserve("c",scope=scope,ident=self.identity("TQQQ_INFINITE","life4",scope=scope)))

    def test_pg_budget_preserves_tighter_timeout_and_resets_on_rollback(self):
        if self.engine.dialect.name!="postgresql":self.skipTest("isolated PostgreSQL only")
        import time
        with self.engine.connect() as conn:
            original=conn.execute(sa.text("SHOW statement_timeout")).scalar_one()
            conn.rollback()
            tx=conn.begin()
            conn.execute(sa.text("SET LOCAL statement_timeout='50ms'"))
            budget=BoundaryRecoveryBudget(time.monotonic()+2)
            budget.prepare(conn,"preflight")
            self.assertEqual("50ms",conn.execute(sa.text("SHOW statement_timeout")).scalar_one())
            with self.assertRaises(sa.exc.DBAPIError):
                conn.execute(sa.text("SELECT pg_sleep(0.25)"))
            tx.rollback()
            self.assertEqual(original,conn.execute(sa.text("SHOW statement_timeout")).scalar_one())

    def test_boundary_batch_shares_deadline_and_keeps_untouched_reservations(self):
        self.ready();clock=[0.]
        budget=BoundaryRecoveryBudget.start("AM_START",clock=lambda:clock[0])
        # #533 archived shape: recovery's first DB query unexpectedly consumes >10s.
        # An unattempted debt must never be represented as settled.
        candidate=BoundaryCancelCandidate(self.ident,"A","a",self.proof())
        calls=[]
        def delay(conn,cursor,statement,parameters,context,executemany):
            if statement.lstrip().startswith("SELECT") and "cc_v4_iso_" in statement:
                calls.append(statement);clock[0]=10.1
        worker=IsolatedCancelRecovery(self.g)
        with self.assertRaises(ValueError):worker.recover_boundary(candidates=(candidate,)*10,budget=budget)
        sa.event.listen(self.engine,"after_cursor_execute",delay)
        try:
            result=worker.recover_boundary(candidates=(candidate,)+tuple(replace(candidate,attempt_id=str(i)) for i in range(3)),budget=budget)
        finally:
            sa.event.remove(self.engine,"after_cursor_execute",delay)
        self.assertEqual(("DEFERRED_BUDGET",)+("NOT_ATTEMPTED_BUDGET",)*3,result)
        self.assertEqual(1,len(calls));self.assertEqual(0,self.count(self.g.cancel_proofs))
        self.assertEqual("INSUFFICIENT_UNRESERVED_CUSTODY",self.reserve("b",ident=self.identity("KR_INFINITE","life2")))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("c",ident=self.identity(life="life3"),symbol="B"))

if __name__ == "__main__":
    unittest.main()
