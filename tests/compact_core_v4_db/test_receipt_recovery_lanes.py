"""Independent current recovery and read-only debt audit via session runtime."""
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from threading import Event
from unittest.mock import patch
import unittest

import sqlalchemy as sa

from trader.compact_core_v4.settlement_inbox import _digest
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.settlement.schema import applications, evidence
import test_kr_receipt_runtime as kr
import test_us_session_runtime as us


def seed_debt(fixture, digest, count):
    r = fixture.g.receipts
    with fixture.engine.begin() as c:
        seed = dict(c.execute(sa.select(r).where(r.c.digest == digest)).mappings().one())
        for i in range(count):
            attempt = f"01-old-{i:02d}"
            body = seed["body"] | {"attempt_id": attempt,
                "identity": seed["body"]["identity"] | {"trading_epoch_id": "old-epoch"}}
            c.execute(r.insert().values(**(seed | {"attempt_id": attempt, "body": body, "digest": _digest(body)})))
        body = {"attempt_id": "02-malformed"}
        c.execute(r.insert().values(**(seed | {"attempt_id": "02-malformed", "body": body, "digest": _digest(body)})))


class KRLanes(unittest.TestCase):
    setUp = kr.KRReceiptRuntimeTest.setUp
    tearDown = kr.KRReceiptRuntimeTest.tearDown
    count = kr.KRReceiptRuntimeTest.count
    connect = kr.KRReceiptRuntimeTest.connect
    restart = kr.KRReceiptRuntimeTest.restart
    position = kr.KRReceiptRuntimeTest.position
    contract = kr.KRReceiptRuntimeTest.contract
    claim = kr.KRReceiptRuntimeTest.claim
    reserve = kr.KRReceiptRuntimeTest.reserve
    arm = kr.KRReceiptRuntimeTest.arm
    pending = kr.KRReceiptRuntimeTest.pending
    bind = kr.KRReceiptRuntimeTest.bind
    receive = kr.KRReceiptRuntimeTest.receive
    book = kr.KRReceiptRuntimeTest.book
    economic = kr.KRReceiptRuntimeTest.economic

    def prepare(self):
        self.pending(); self.bind()
        self.partial = self.receive()
        self.final = self.receive(self.book(tot_ccld_qty="2", tot_ccld_amt="217", avg_prvs="109", rmn_qty="0"))
        seed_debt(self, self.partial, 32)

    def test_separate_cursors_restart_and_all_debt_visible(self):
        self.prepare()
        self.restart()
        lanes = self.rt.receipt_recovery
        before = self.economic()
        first = lanes.audit.run_page(attempt_limit=4)
        self.assertEqual(4, len(first.attempts))
        self.assertEqual(before, self.economic())
        current = lanes.current.run_page(max_drains=1)
        self.assertEqual(((self.partial, "APPLIED"),), current.attempts[0].results)
        self.assertTrue(current.limit_reached)
        review = list(first.attempts)
        while first.next_cursor is not None:
            first = lanes.audit.run_page(attempt_limit=4)
            review.extend(first.attempts)
        self.assertEqual(32, sum(a.status == "REVIEW_HISTORICAL_SCOPE" for a in review))
        self.assertEqual(1, sum(a.status == "REVIEW_INVALID_RECEIPT" for a in review))
        self.assertEqual(1, sum(a.status == "READY_FOR_REVALIDATION" for a in review))
        # Audit never processes even an applicable current receipt.
        self.assertEqual((9, 1, False, True, 1, (1, Decimal(108))), self.economic())
        self.restart()
        self.assertEqual(((self.final, "APPLIED"),),
            self.rt.receipt_recovery.current.run_page().attempts[0].results)
        self.assertEqual((), self.rt.receipt_recovery.current.run_page().attempts)
        self.assertEqual((8, 2, True, True, 2, (2, Decimal(217))), self.economic())
        self.assertEqual(2, self.count(evidence))
        self.assertEqual(["tp"], self.t.requests)
        self.assertEqual(35, self.count(self.g.receipts))
        self.assertEqual("01-old-00", self.rt.receipt_recovery.audit.run_page(attempt_limit=1).attempts[0].attempt_id)

    def test_slow_audit_does_not_hold_current_lane_lock_and_same_lane_reentry_fails(self):
        self.prepare()
        lanes = self.rt.receipt_recovery
        entered, release = Event(), Event()
        original = self.rt.receipts.discover_pending
        def pause_audit(**kwargs):
            if not kwargs["current_only"]:
                entered.set()
                if not release.wait(10):
                    raise RuntimeError("fixture audit release timeout")
            return original(**kwargs)
        with patch.object(self.rt.receipts, "discover_pending", side_effect=pause_audit):
            with ThreadPoolExecutor(max_workers=2) as pool:
                audit = pool.submit(lanes.audit.run_page)
                try:
                    self.assertTrue(entered.wait(5))
                    with self.assertRaisesRegex(RuntimeError, "lane already active"):
                        lanes.audit.run_page()
                    current = pool.submit(lanes.current.run_page)
                    self.assertEqual(((self.partial, "APPLIED"), (self.final, "APPLIED")),
                        current.result(timeout=5).attempts[0].results)
                    self.assertFalse(audit.done())
                finally:
                    release.set()
                self.assertEqual(4, len(audit.result(timeout=5).attempts))
        self.assertEqual(2, self.count(evidence))
        self.assertEqual(["tp"], self.t.requests)

    def test_lanes_reject_non_native_runtime_and_scope_change(self):
        from dataclasses import replace
        from trader.compact_core_v4.receipt_recovery_lanes import CurrentReceiptRecovery, ReceiptDebtAudit
        for lane in (CurrentReceiptRecovery, ReceiptDebtAudit):
            with self.assertRaisesRegex(ValueError, "isolated native"):
                lane(object())
        self.prepare()
        lanes = self.rt.receipt_recovery
        before = self.economic()
        with patch.object(self.rt.receipts, "scope", replace(self.scope, epoch="wrong")):
            for lane in (lanes.current, lanes.audit):
                with self.assertRaisesRegex(ValueError, "scope changed"):
                    lane.run_page()
        self.assertEqual(before, self.economic())
        self.assertEqual(2, len(lanes.current.run_page().attempts[0].results))

    def test_failed_audit_page_does_not_advance_cursor(self):
        self.prepare()
        lanes = self.rt.receipt_recovery
        first = lanes.audit.run_page(attempt_limit=1)
        with patch.object(self.rt.receipts, "discover_pending", side_effect=RuntimeError("fixture DB unavailable")):
            with self.assertRaisesRegex(RuntimeError, "DB unavailable"):
                lanes.audit.run_page(attempt_limit=1)
        second = lanes.audit.run_page(attempt_limit=1)
        self.assertEqual(("01-old-00", "01-old-01"), (first.attempts[0].attempt_id, second.attempts[0].attempt_id))
        self.assertEqual(2, len(lanes.current.run_page().attempts[0].results))
        self.assertEqual(2, self.count(evidence))


class USLanes(unittest.TestCase):
    setUp = us.MandatoryProtectionRuntime.setUp
    tearDown = us.MandatoryProtectionRuntime.tearDown
    start = us.MandatoryProtectionRuntime.start
    reopen = us.MandatoryProtectionRuntime.reopen
    put_hard = us.MandatoryProtectionRuntime.put_hard
    count = us.MandatoryProtectionRuntime.count

    def test_us_current_and_audit_have_separate_read_and_apply_authority(self):
        self.start(); claim, args, r = self.put_hard(); ident = r["identity"]
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",
            self.runtime.reserve_hard_stop(claim, **args, **r).status)
        permit = self.runtime.arm_sell(identity=ident, symbol="A", attempt_id="hard",
            writer_term=1, custody_snapshot_id="snap", verified_fresh_quote=True)
        fake = FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST", self.runtime.dispatch_sell_fake(permit, fake, verified_fresh_quote=True))
        self.assertEqual("ACK_BOUND_NO_DISPATCH", us.ack(self.runtime, ident, "A", "hard", "hard-key", "A-broker", "SELL"))
        digest = self.runtime.receipts.receive(identity=ident, symbol="A", attempt_id="hard",
            observation=us.receipt(ident, "hard-key", "A-broker", "SELL", 10, 10, "93"), authoritative_fill=True)
        seed_debt(self, digest, 5)
        lanes = self.runtime.receipt_recovery
        # While current remains pending, full audit may see it but cannot apply it.
        reviewed = []
        while True:
            audit = lanes.audit.run_page(attempt_limit=2)
            reviewed.extend(audit.attempts)
            if audit.next_cursor is None: break
        self.assertEqual(7, len(reviewed))
        self.assertEqual(0, self.count(applications))
        self.assertEqual(((digest, "APPLIED"),), lanes.current.run_page().attempts[0].results)
        self.runtime = self.reopen()
        self.assertEqual((), self.runtime.receipt_recovery.current.run_page().attempts)
        with self.engine.connect() as c:
            self.assertEqual((10, Decimal(930)), tuple(c.execute(sa.select(
                applications.c.applied_qty, applications.c.applied_notional)).one()))
        self.assertEqual(1, self.count(evidence))
        self.assertEqual(["hard"], fake.requests)
