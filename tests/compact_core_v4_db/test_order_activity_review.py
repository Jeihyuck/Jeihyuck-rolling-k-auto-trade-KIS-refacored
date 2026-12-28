"""Original ACK/partial/final evidence via the actual fake runtime."""
import unittest
from dataclasses import replace
import sqlalchemy as sa
from trader.compact_core_v4.order_activity_review import inspect_attempt_activity
import test_kr_receipt_runtime as fixture


class AttemptActivityReview(unittest.TestCase):
    setUp = fixture.KRReceiptRuntimeTest.setUp
    tearDown = fixture.KRReceiptRuntimeTest.tearDown
    connect = fixture.KRReceiptRuntimeTest.connect
    restart = fixture.KRReceiptRuntimeTest.restart
    count = fixture.KRReceiptRuntimeTest.count
    position = fixture.KRReceiptRuntimeTest.position
    contract = fixture.KRReceiptRuntimeTest.contract
    claim = fixture.KRReceiptRuntimeTest.claim
    reserve = fixture.KRReceiptRuntimeTest.reserve
    arm = fixture.KRReceiptRuntimeTest.arm
    pending = fixture.KRReceiptRuntimeTest.pending
    book = fixture.KRReceiptRuntimeTest.book
    bind = fixture.KRReceiptRuntimeTest.bind
    receive = fixture.KRReceiptRuntimeTest.receive

    def report(self, ids=("tp",)):
        return self.rt.review_attempt_activity(attempt_ids=ids)

    def test_sell_ack_partial_and_final_replay_without_buy(self):
        self.pending()
        self.assertEqual("REVIEW_REQUIRED", self.report().state)
        self.assertEqual("ACK_BOUND_NO_DISPATCH", self.bind())
        r = self.report()
        self.assertEqual(("CONFIRMED_ORDER_ACTIVITY", 1, 0, 0),
                         (r.state, r.sell.acknowledged, r.sell.filled_qty, r.buy.acknowledged))
        d = self.receive()
        self.assertEqual("APPLIED", self.rt.receipts.drain_sell(d))
        self.assertEqual((1, 1), (self.report().sell.filled_orders, self.report().sell.filled_qty))
        self.restart()
        self.assertEqual("APPLIED", self.rt.receipts.drain_sell(d))
        self.assertEqual(1, self.report().sell.filled_qty)
        final = self.book(tot_ccld_qty="2", tot_ccld_amt="217", avg_prvs="109", rmn_qty="0")
        self.assertEqual("APPLIED", self.rt.receipts.drain_sell(self.receive(final)))
        self.assertEqual((1, 2), (self.report().sell.filled_orders, self.report().sell.filled_qty))

    def test_no_manifest_missing_other_scope_and_readonly(self):
        self.pending(arm=False)
        self.assertEqual("NO_MANIFEST", self.report(()).state)
        self.assertEqual("RESERVED_ONLY", self.report().state)
        self.assertEqual("REVIEW_REQUIRED", self.report(("tp", "missing")).state)
        self.assertEqual(1, self.report(("tp", "missing")).unknown)
        foreign = replace(self.scope, account="foreign")
        r = inspect_attempt_activity(self.g, self.buy, scope=foreign, attempt_ids=("tp",))
        self.assertEqual(("REVIEW_REQUIRED", 0, 1), (r.state, r.sell.reserved, r.unknown))
        with self.assertRaises(ValueError):
            self.report(("tp", "tp"))
        statements = []
        def track(conn, cursor, statement, params, ctx, many):
            statements.append(statement)
        sa.event.listen(self.engine, "before_cursor_execute", track)
        try:
            self.report()
        finally:
            sa.event.remove(self.engine, "before_cursor_execute", track)
        self.assertEqual(1, len(statements))
        self.assertTrue(statements[0].lstrip().upper().startswith("SELECT"))
