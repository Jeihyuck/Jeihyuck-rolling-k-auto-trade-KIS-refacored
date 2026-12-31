"""Genuine native KR HOLD under exact PostgreSQL lane contention."""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from hashlib import sha256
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
SHARED_BASELINE=os.getenv("CC_V4_KR_HOLD_SHARED_BASELINE")=="1"
RACE_BASELINE=os.getenv("CC_V4_KR_HOLD_RACE_BASELINE")=="1"
CROSS_BUY_BASELINE=os.getenv("CC_V4_KR_HOLD_CROSS_BUY_BASELINE")=="1"
UNVERIFIED="KR_NO_ORDER_HEALTH_UNVERIFIED:KR_NATIVE_PROTECTION_NOT_TRIGGERED"
CANONICAL="CANONICAL_KR_PB1_THRESHOLD_HOLD_RECORDED"


class KRHoldLockContention(unittest.TestCase):
    def setUp(self):
        if os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("native PG lock test")
        h=fixture.OwnedKRDriver("test_owned_kr_native_protection_parallel_buy_and_blocked_recovery")
        h.setUp();self.addCleanup(h.doCleanups);h.prepare(5);self.h=h

    def contest(self,*,release_after=1,on_release=None,clock=None,physical_lane=None):
        h=self.h;symbol=h.symbols[0];h.wave=1
        claim=h.manual_native(symbol,100)
        inbox=h.rt._inbox;lanes=inbox.lanes;key=inbox.key(h.scope,Lane.PB1_PROTECTION)
        physical_lane=(BASELINE or SHARED_BASELINE) if physical_lane is None else physical_lane
        locked=Event();release=Event();done=Event();errors=[]
        def holder():
            try:
                with h.engine.begin() as db:
                    if physical_lane:
                        db.execute(sa.select(lanes).where(lanes.c.key==key).with_for_update()).one()
                    else:
                        db.execute(sa.select(h.g.writer).where(h.g._where(h.g.writer,dict(
                            market="KR",account=sha256(h.scope.account.encode()).hexdigest()))).with_for_update()).one()
                    locked.set();self.assertTrue(release.wait(5))
            finally:done.set()
        def handle(ctx):
            orig=ctx.original_exception
            state=getattr(orig,"pgcode",None) or getattr(orig,"sqlstate",None)
            if state=="55P03":
                self.assertIn(lanes.name if physical_lane else h.g.writer.name,ctx.statement)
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

    def test_shared_term_read_ignores_unrelated_exclusive_lane(self):
        if BASELINE:self.skipTest("shared predecessor comparison separate")
        h=self.h
        clock=[0.,0.,0.,0.,0.] if SHARED_BASELINE else None
        c,out,errors,elapsed=self.contest(physical_lane=True,release_after=3,clock=clock)
        self.assertEqual(["55P03"]*3 if SHARED_BASELINE else [],errors)
        self.assertEqual("KR_NATIVE_PROTECTION_NOT_TRIGGERED",out.status)
        self.assertEqual(UNVERIFIED if SHARED_BASELINE else CANONICAL,exact_kr_completion(h.rt,c,1))
        self.assertEqual([],h.fake.requests);self.assertEqual(0,h.count(h.g.dispatch_journal))
        print("KR_NATIVE_HOLD_SHARED_TERM_LANE",dict(baseline=SHARED_BASELINE,
            errors=len(errors),status=exact_kr_completion(h.rt,c,1),elapsed_ms=elapsed,duplicate=0),flush=True)

    def test_shared_term_takeover_and_urgent_still_exact(self):
        if BASELINE or SHARED_BASELINE:self.skipTest("candidate only")
        h=self.h;symbol=h.symbols[0];h.wave=1
        claim=h.manual_native(symbol,100);inbox=h.rt._inbox
        entered=Event();release=Event()
        from trader.compact_core_v4 import kr_native_hold_health as health
        real=health.read_stage_ledger
        def held(*a,**kw):
            entered.set();self.assertTrue(release.wait(5));return real(*a,**kw)
        with ThreadPoolExecutor(max_workers=1) as pool:
            with patch.object(health,"read_stage_ledger",side_effect=held):
                pending=pool.submit(h.evaluate,claim)
                try:
                    self.assertTrue(entered.wait(5))
                    self.assertFalse(inbox.takeover(h.scope,Lane.PB1_PROTECTION,prior_term=1,new_term=2,isolated_owner_stopped=True))
                    h.t.now+=timedelta(seconds=1);h.wave=84531
                    h.push(symbol,94);h.w.t+=.1
                    self.assertEqual(1,h.w.bridge.receive_step(received_at=h.t.now,now_mono=h.w.t).queued)
                    self.assertEqual("QUEUED",h.w.bridge.dispatch_one(symbol))
                    p=h.witnesses[symbol]
                    urgency=h.w.bridge.claim_urgent_native_kr_hard_stop(symbol,term=1,
                        holdings=p["holdings"],position=p["position"],native_tick_id="new-urgent",
                        native_price_field="bid",max_quote_age=p["max_quote_age"],verified_quote_owner=True,
                        verified_native_policy=True,order_type="MARKET")
                    self.assertIsNotNone(urgency.claim)
                finally:release.set()
                self.assertEqual("KR_ADVISORY_CLAIM_STALE",pending.result(timeout=5).status)
        old=h.event_row(claim);self.assertEqual("PENDING",old["state"]);self.assertIsNone(old["coverage_proof"])
        out=h.evaluate(urgency.claim)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        self.assertEqual(1,len(h.fake.requests));self.assertEqual(1,h.count(h.g.dispatch_journal))
        self.assertTrue(inbox.takeover(h.scope,Lane.PB1_PROTECTION,prior_term=1,new_term=2,isolated_owner_stopped=True))
        print("KR_NATIVE_HOLD_SHARED_TERM_URGENT",dict(old_state=old["state"],fake_sells=1,duplicate=0),flush=True)

    def test_completed_hold_then_current_urgent_keeps_exact_history(self):
        if BASELINE or SHARED_BASELINE:self.skipTest("candidate only")
        h=self.h;symbol=h.symbols[0];h.wave=1
        claim=h.manual_native(symbol,100)
        self.assertEqual("KR_NATIVE_PROTECTION_NOT_TRIGGERED",h.evaluate(claim).status)
        self.assertEqual(CANONICAL,exact_kr_completion(h.rt,claim,1))
        before=h.event_row(claim)
        h.t.now+=timedelta(seconds=1);h.wave=84532
        h.push(symbol,94);h.w.t+=.1
        self.assertEqual(1,h.w.bridge.receive_step(received_at=h.t.now,now_mono=h.w.t).queued)
        self.assertEqual("QUEUED",h.w.bridge.dispatch_one(symbol))
        p=h.witnesses[symbol]
        urgency=h.w.bridge.claim_urgent_native_kr_hard_stop(symbol,term=1,
            holdings=p["holdings"],position=p["position"],native_tick_id="new-urgent",
            native_price_field="bid",max_quote_age=p["max_quote_age"],verified_quote_owner=True,
            verified_native_policy=True,order_type="MARKET")
        self.assertIsNotNone(urgency.claim)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",h.evaluate(urgency.claim).status)
        self.assertEqual(dict(before),dict(h.event_row(claim)))
        self.assertEqual(1,len(h.fake.requests));self.assertEqual(1,h.count(h.g.dispatch_journal))

    def test_shared_hold_same_claim_concurrent_reservation_rollback(self):
        self.same_claim_race(False)

    def test_shared_hold_malformed_same_claim_race_is_not_downgraded(self):
        if RACE_BASELINE:self.skipTest("typed candidate only")
        self.same_claim_race(True)

    def test_shared_hold_cross_buy_link_is_not_downgraded(self):
        if RACE_BASELINE:self.skipTest("cross-BUY candidate comparison separate")
        self.same_claim_race("buy")

    def same_claim_race(self,tamper):
        if BASELINE or SHARED_BASELINE:self.skipTest("candidate only")
        h=self.h;symbol=h.symbols[0];h.wave=1;claim=h.manual_native(symbol,100)
        original=h.witnesses[symbol]
        before_counts=(h.count(h.rt._sell.outcomes),h.count(h.g.reservations),h.count(h.g.dispatch_journal))
        # Deliberately inconsistent strategy witness on the same exact
        # already-claimed event. Both evaluate native policy; actual gateway
        # must not create a reservation after HOLD won the event's CAS.
        other=original|dict(position=original["position"]|dict(avg_buy_price=110.,stop_price_at_entry=101.,
            entry_exit_plan_json={"exit_policy_family":"SWING_STAGED_EXIT","risk_plan":{"risk_R":9.0,"initial_stop":101.0}}),
            native_mark=100.,native_tick_id="same-event-conflicting-stop",
            attempt_id="hold-same-event-race"+str(tamper),client_order_key="hold-same-event-race"+str(tamper),
            custody_snapshot_id=h.snaps[symbol])
        entered=Event();release=Event();wait_writer=Event();tampered=[]
        from trader.compact_core_v4 import kr_native_hold_health as health
        real=health.read_stage_ledger
        def held(*a,**kw):
            entered.set();self.assertTrue(release.wait(5));return real(*a,**kw)
        def before(conn,cursor,statement,parameters,context,executemany):
            if h.g.writer.name in statement and "FOR UPDATE" in statement:wait_writer.set()
            e=h.rt._inbox.events
            if (tamper and not tampered and e.name in statement and h.rt._sell.outcomes.name in statement
                    and "token IS NULL" in statement and "NOT (EXISTS" in statement):
                # This SELECT is the typed post-rollback canonical check.
                # Corrupt only the historical diagnostic in the disposable
                # database, never the economic transaction or native clock.
                row=h.event_row(claim)
                tampered.append(row["coverage_digest"])
                with h.engine.begin() as db:
                    if tamper=="buy":
                        # Structurally valid but impossible cross-lane orphan.
                        # No order, receipt or cash authority is created.
                        db.execute(h.rt._buy.outcomes.insert().values(identity=claim.identity,digest=row["digest"],
                            action_key="1"*64,attempt_id="impossible-buy-cross-link",client_key="impossible-buy-cross-link",
                            qty=1,price_micros=100_000000,fee_micros=0,currency="KRW",native_evidence="2"*64))
                    else:
                        db.execute(e.update().where(e.c.identity==claim.identity).values(coverage_digest="0"*64))
        with ThreadPoolExecutor(max_workers=2) as pool:
            with patch.object(health,"read_stage_ledger",side_effect=held):
                pending=pool.submit(h.evaluate,claim)
                try:
                    self.assertTrue(entered.wait(5))
                    sa.event.listen(h.engine,"before_cursor_execute",before)
                    seller=pool.submit(h.rt.reserve_pb1_protection,claim,**other)
                    self.assertTrue(wait_writer.wait(5),"actual SELL did not reach writer lock")
                finally:release.set()
                try:
                    self.assertEqual("KR_NATIVE_PROTECTION_NOT_TRIGGERED",pending.result(timeout=5).status)
                    if RACE_BASELINE or (tamper and not CROSS_BUY_BASELINE):
                        with self.assertRaisesRegex(RuntimeError,"advisory acknowledgement lost"):
                            seller.result(timeout=5)
                    else:self.assertEqual("ADVISORY_CLAIM_STALE",seller.result(timeout=5).status)
                finally:sa.event.remove(h.engine,"before_cursor_execute",before)
        if tamper:
            self.assertEqual(1,len(tampered))
            e=h.rt._inbox.events
            with h.engine.begin() as db:
                if tamper=="buy":
                    removed=db.execute(h.rt._buy.outcomes.delete().where(h.rt._buy.outcomes.c.identity==claim.identity))
                    self.assertEqual(1,removed.rowcount)
                else:db.execute(e.update().where(e.c.identity==claim.identity).values(coverage_digest=tampered[0]))
        self.assertEqual(CANONICAL,exact_kr_completion(h.rt,claim,1))
        self.assertEqual([],h.fake.requests)
        self.assertEqual(before_counts,(h.count(h.rt._sell.outcomes),h.count(h.g.reservations),h.count(h.g.dispatch_journal)))
        h.t.now+=timedelta(seconds=1);h.wave=84537 if CROSS_BUY_BASELINE else 84536 if tamper=="buy" else 84535 if RACE_BASELINE else 84534 if tamper else 84533
        h.push(symbol,94);h.w.t+=.1
        self.assertEqual(1,h.w.bridge.receive_step(received_at=h.t.now,now_mono=h.w.t).queued)
        self.assertEqual("QUEUED",h.w.bridge.dispatch_one(symbol))
        p=h.witnesses[symbol]
        urgent=h.w.bridge.claim_urgent_native_kr_hard_stop(symbol,term=1,
            holdings=p["holdings"],position=p["position"],native_tick_id="fresh-after-race",
            native_price_field="bid",max_quote_age=p["max_quote_age"],verified_quote_owner=True,
            verified_native_policy=True,order_type="MARKET")
        self.assertIsNotNone(urgent.claim)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",h.evaluate(urgent.claim).status)
        self.assertEqual(1,len(h.fake.requests));self.assertEqual(before_counts[2]+1,h.count(h.g.dispatch_journal))
        self.assertEqual(CANONICAL,exact_kr_completion(h.rt,claim,1))
        print("KR_NATIVE_SHARED_HOLD_RESERVATION_RACE",dict(baseline=RACE_BASELINE,cross_buy_baseline=CROSS_BUY_BASELINE,tamper=tamper,
            rolled_back=True,fresh_fake_sell=1,duplicate=0),flush=True)
