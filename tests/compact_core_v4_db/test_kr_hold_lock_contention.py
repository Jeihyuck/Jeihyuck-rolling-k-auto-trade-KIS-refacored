"""Genuine native KR HOLD under exact PostgreSQL lane contention."""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Event
from time import perf_counter_ns
from unittest.mock import patch
import os
import unittest

import sqlalchemy as sa
import test_owned_kr_session_driver as fixture
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.isolated_kr_session_driver import exact_kr_completion

BASELINE=os.getenv("CC_V4_KR_HOLD_RETRY_BASELINE")=="1"
UNVERIFIED="KR_NO_ORDER_HEALTH_UNVERIFIED:KR_NATIVE_PROTECTION_NOT_TRIGGERED"
CANONICAL="CANONICAL_KR_PB1_THRESHOLD_HOLD_RECORDED"


class KRHoldLockContention(unittest.TestCase):
    def setUp(self):
        if os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("native PG lock test")
        h=fixture.OwnedKRDriver("test_owned_kr_native_protection_parallel_buy_and_blocked_recovery")
        h.setUp();self.addCleanup(h.doCleanups);h.prepare(5);self.h=h

    def contest(self,*,release_after=1,on_release=None,clock=None):
        h=self.h;symbol=h.symbols[0];h.wave=1
        claim=h.manual_native(symbol,100)
        inbox=h.rt._inbox;lanes=inbox.lanes;key=inbox.key(h.scope,Lane.PB1_PROTECTION)
        locked=Event();release=Event();done=Event();errors=[]
        def holder():
            try:
                with h.engine.begin() as db:
                    db.execute(sa.select(lanes).where(lanes.c.key==key).with_for_update()).one()
                    locked.set();self.assertTrue(release.wait(5))
            finally:done.set()
        def handle(ctx):
            orig=ctx.original_exception
            state=getattr(orig,"pgcode",None) or getattr(orig,"sqlstate",None)
            if state=="55P03":
                self.assertIn("cc_v4_iso_decision_lane",ctx.statement)
                errors.append(state)
                if len(errors)==release_after:
                    release.set();self.assertTrue(done.wait(5))
                    if on_release is not None:on_release(claim)
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending=pool.submit(holder)
            try:
                self.assertTrue(locked.wait(5))
                sa.event.listen(h.engine,"handle_error",handle)
                start=perf_counter_ns()
                try:
                    if clock is None:out=h.evaluate(claim)
                    else:
                        with patch("trader.compact_core_v4.kr_native_hold_health.monotonic",side_effect=clock):
                            out=h.evaluate(claim)
                finally:sa.event.remove(h.engine,"handle_error",handle)
                elapsed=(perf_counter_ns()-start)/1e6
            finally:release.set();pending.result(timeout=5)
        return claim,out,errors,elapsed

    def test_transient_actual_lane_lock_timeout_before_after(self):
        h=self.h;c,out,errors,elapsed=self.contest()
        self.assertEqual(["55P03"],errors)
        self.assertEqual("KR_NATIVE_PROTECTION_NOT_TRIGGERED",out.status)
        self.assertEqual(UNVERIFIED if BASELINE else CANONICAL,exact_kr_completion(h.rt,c,1))
        self.assertEqual([],h.fake.requests);self.assertEqual(0,h.count(h.g.dispatch_journal))
        print("KR_NATIVE_HOLD_LOCK_RETRY",dict(baseline=BASELINE,errors=len(errors),
            status=exact_kr_completion(h.rt,c,1),elapsed_ms=elapsed,duplicate=0),flush=True)

    def test_persistent_actual_timeout_is_bounded(self):
        if BASELINE:self.skipTest("candidate only")
        # Freeze only retry-budget measurement to exercise the independent
        # hard attempt limit; all PostgreSQL lock timeouts remain real.
        h=self.h;c,out,errors,elapsed=self.contest(release_after=3,clock=[0.,0.,0.,0.,0.])
        self.assertEqual(["55P03"]*3,errors);self.assertEqual(UNVERIFIED,exact_kr_completion(h.rt,c,1))
        self.assertEqual([],h.fake.requests);self.assertEqual(0,h.count(h.g.dispatch_journal))
        print("KR_NATIVE_HOLD_LOCK_RETRY_PERSISTENT",dict(errors=len(errors),elapsed_ms=elapsed,unknown=True),flush=True)

    def test_actual_timeout_retry_start_budget_no_retry(self):
        if BASELINE:self.skipTest("candidate only")
        h=self.h;c,out,errors,elapsed=self.contest(clock=[0.,.010,.051])
        self.assertEqual(["55P03"],errors);self.assertEqual(UNVERIFIED,exact_kr_completion(h.rt,c,1))
        self.assertEqual([],h.fake.requests)

    def test_actual_timeout_expired_quote_no_retry(self):
        if BASELINE:self.skipTest("candidate only")
        h=self.h
        def expired(c):h.t.now+=timedelta(seconds=31)
        c,out,errors,elapsed=self.contest(on_release=expired)
        self.assertEqual(["55P03"],errors);self.assertEqual(UNVERIFIED,exact_kr_completion(h.rt,c,1))
        self.assertEqual([],h.fake.requests)

    def test_actual_timeout_new_urgent_hard_stop_preempts_old_exact_claim(self):
        if BASELINE:self.skipTest("candidate only")
        h=self.h;urgent=[]
        def preempt(c):
            symbol=c.item.event.symbol;h.t.now+=timedelta(seconds=1);h.wave=2
            h.push(symbol,94);h.w.t+=.1
            self.assertEqual(1,h.w.bridge.receive_step(received_at=h.t.now,now_mono=h.w.t).queued)
            self.assertEqual("QUEUED",h.w.bridge.dispatch_one(symbol))
            p=h.witnesses[symbol]
            got=h.w.bridge.claim_urgent_native_kr_hard_stop(symbol,term=1,
                holdings=p["holdings"],position=p["position"],native_tick_id="new-urgent",
                native_price_field="bid",max_quote_age=p["max_quote_age"],verified_quote_owner=True,
                verified_native_policy=True,order_type="MARKET")
            self.assertIsNotNone(got.claim);urgent.append(got.claim)
        c,out,errors,elapsed=self.contest(on_release=preempt)
        self.assertEqual(["55P03"],errors);self.assertEqual("KR_ADVISORY_CLAIM_STALE",out.status)
        row=h.event_row(c);self.assertEqual("PENDING",row["state"]);self.assertIsNone(row["coverage_proof"])
        self.assertEqual(1,len(urgent))
        out=h.evaluate(urgent[0])
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        self.assertEqual(1,len(h.fake.requests));self.assertEqual(1,h.count(h.g.dispatch_journal))
        print("KR_NATIVE_HOLD_LOCK_RETRY_URGENT",dict(old_state=row["state"],fake_sells=1,duplicate=0),flush=True)
