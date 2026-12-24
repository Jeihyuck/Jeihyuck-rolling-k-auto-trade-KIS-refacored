import unittest
from dataclasses import replace
import sqlalchemy as sa
from trader.compact_core_v4.close_review import inspect_close
from trader.compact_core_v4.preio_fence import IsolatedPreIOFence,FakeTransport
import test_reservation_gateway as fixturemod


class CloseReviewContract(unittest.TestCase):
    setUp=fixturemod.ReservationGatewayContract.setUp
    tearDown=fixturemod.ReservationGatewayContract.tearDown
    identity=fixturemod.ReservationGatewayContract.identity
    reserve=fixturemod.ReservationGatewayContract.reserve
    count=fixturemod.ReservationGatewayContract.count

    def check(self,**kw):
        return inspect_close(self.g,**(dict(scope=self.scope,expected_holdings=frozenset({"A","B"}),day_exit_symbols=frozenset())|kw))

    def test_swing_holdings_do_not_force_day_liquidation(self):
        self.assertEqual("ISOLATED_REVIEW_CLEAR",self.check().state)
        report=self.check(day_exit_symbols=frozenset({"A"}))
        self.assertEqual("REVIEW_REQUIRED",report.state)
        self.assertEqual(("DAY_EXIT_REMAINDER",),report.symbols[0].reasons)
        self.assertEqual("A",report.symbols[0].symbol)

    def test_unresolved_symbol_never_marks_other_symbol(self):
        self.reserve("a")
        f=IsolatedPreIOFence(self.g)
        p=f.arm(scope=self.scope,identity=self.identity(),symbol="A",attempt_id="a",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
        t=FakeTransport("lost_ack");f.dispatch_fake(p,t,verified_fresh_quote=True)
        r=self.check();self.assertEqual("REVIEW_REQUIRED",r.state)
        self.assertEqual(["A"],[s.symbol for s in r.symbols]);self.assertIn("DISPATCH_OUTCOME_UNPROVEN",r.symbols[0].reasons)
        self.assertIn("UNRESOLVED_RESERVATION",r.symbols[0].reasons)

    def test_global_epoch_unknown_and_missing_custody_separate(self):
        report=self.check(scope=replace(self.scope,epoch="other"),expected_holdings=frozenset({"A","B","C"}))
        self.assertIn("CURRENT_ACCOUNT_EPOCH_UNPROVEN",report.global_reasons)
        self.assertEqual("C",report.symbols[0].symbol);self.assertIn("CUSTODY_MISSING",report.symbols[0].reasons)

    def test_unknown_holding_not_silently_ignored(self):
        report=self.check(expected_holdings=frozenset({"A"}))
        self.assertEqual("B",report.symbols[0].symbol);self.assertIn("HOLDING_OUTSIDE_WORKSET",report.symbols[0].reasons)

    def test_native_claim_without_reservation_not_silently_ignored(self):
        self.assertTrue(self.g.claims.acquire(self.identity(),attempt_id="orphan",requested_qty=1,client_order_key="orphan").acquired)
        report=self.check();self.assertIn("NATIVE_CLAIM_WITHOUT_RESERVATION",report.symbols[0].reasons)
        self.assertEqual("A",report.symbols[0].symbol)
        self.assertTrue(self.g.claims.acquire(self.identity(life="unbound"),attempt_id="orphan2",requested_qty=1,client_order_key="orphan2").acquired)
        self.assertIn("UNBOUND_NATIVE_CLAIM_WITHOUT_RESERVATION",self.check().global_reasons)

    def test_bounded_five_queries_and_no_mutation(self):
        self.reserve("a");statements=[]
        def capture(conn,cursor,stmt,parameters,context,executemany):statements.append(stmt.strip().upper())
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:self.check()
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        self.assertEqual(5,sum(s.startswith("SELECT") for s in statements))
        self.assertFalse(any(s.startswith(("INSERT","DELETE","UPDATE")) for s in statements))
        self.assertEqual(1,self.count(self.g.reservations))

if __name__ == "__main__":
    unittest.main()
