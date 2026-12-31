"""Actual prepared US entry protection consumer, isolated source and transport."""
from dataclasses import replace
from datetime import timedelta
from time import perf_counter_ns
import importlib.util
import os
import random
import statistics
from unittest.mock import patch
import unittest

import sqlalchemy as sa

import test_us_prepared_lifecycle as lifecycle
from test_balance_poll import witness
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.buy_cash_gate import _micros
from trader.compact_core_v4.preio_fence import FakeTransport
from tests.compact_core_v4.test_us_entry_advisory import build


class PreparedCoverage(unittest.TestCase):
    def start(self,n=5):
        c=lifecycle.PreparedLifecycle("test_full_lifecycle_5")
        c.setUp()
        self.addCleanup(c.tearDown)
        c.prepare(n)
        self.c=c
        return c

    def claim(self,*,eight=False):
        c=self.c;rt=c.runtime
        batch=[(c.item.bar,c.item.window)]
        if eight:
            for symbol in sorted(rt.verified_workset.prep_result.workset.entry_candidates-{c.symbol}):
                item,_,_,_=build(c.us,38,symbol=symbol)
                batch.append((item.bar,item.window))
            self.assertEqual(8,len(batch))
        self.assertEqual(("QUEUED",)*len(batch),rt.offer_bars(tuple(batch)))
        claim=rt.claim_next(Lane.ENTRY,term=1).claim
        self.assertEqual(c.symbol,claim.item.event.symbol)
        return claim

    def reserve(self,claim):
        return self.c.reserve(self.c.runtime,claim,self.c.policy)

    def deny(self,claim):
        self.assertEqual("US_PROTECTION_COVERAGE_UNPROVEN",self.reserve(claim))
        self.assertEqual(0,self.c.count(self.c.buy.reserved))

    def arm(self):
        c=self.c;rt=c.runtime
        reason,_,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=c.symbol,
            style=c.inputs["style"],now=c.now,final_qty=2,**c.policy)
        self.assertEqual("US_NATIVE_POLICY_ADVISORY_ALLOWED",reason)
        with c.engine.connect() as db:
            rows=db.execute(sa.select(c.g.custody.c.symbol,c.g.custody.c.snapshot_id,c.g.custody.c.revision,
                c.g.custody.c.holding,c.g.custody.c.orderable).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account)).all()
            rev=db.execute(sa.select(c.buy.cash.c.revision).where(c.buy.cash.c.market=="US")).scalar_one()
        risk=BuyRiskPreIOProof(admission,rev,c.holdings(),tuple(sorted(tuple(r) for r in rows)),2,
            _micros(c.inputs["limit_price"],"USD"),True,"fixture-final-risk",timedelta(seconds=15))
        checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk)
        permit=rt.arm_buy(identity=c.inputs["identity"],symbol=c.symbol,attempt_id="a",writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id="cash",prep_policy=c.policy,entry_style=c.inputs["style"],**checks)
        return permit,checks

    def test_unqualified_ordinary_roster_cannot_reserve_prepared_buy(self):
        c=self.start();claim=self.claim(eight=True)
        self.deny(claim)
        self.assertEqual(0,c.count(c.buy.slot_claims))

    def test_partial_roster_and_intentional_skip_restart(self):
        c=self.start();claim=self.claim(eight=True)
        c.prove_current_protection(symbols=c.held[:-1])
        self.deny(claim)
        c.prove_current_protection(symbols=c.held[-1:],refresh=False)
        self.assertEqual(1,c.proof_source_calls)
        c.restart(c.holdings(),c.expected)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        permit,checks=self.arm();self.assertIsNotNone(permit)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",c.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual(["a"],fake.requests)

    def test_source_failure_and_same_time_new_full_roster_fence_old_holds(self):
        c=self.start();claim=self.claim()
        c.prove_current_protection()
        rt=c.runtime
        rows=tuple(CustodyRow(s,10,10) for s in c.held)
        result=rt.poll_balance_source(read_balance=lambda s:replace(witness(s,c.account,c.now,rows),complete=False))
        self.assertEqual("BALANCE_SOURCE_UNVERIFIED",result.status)
        self.deny(claim)
        # Refresh the original scope and native data after backoff; merely
        # acquiring the new source does not grant old proof a fresh clock.
        c.now+=timedelta(seconds=5)
        result=rt.poll_balance_source(read_balance=lambda s:witness(s,c.account,c.now,rows))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.status)
        self.deny(claim)
        c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))

    def test_stale_native_quote_does_not_become_latest_coverage(self):
        c=self.start();claim=self.claim()
        # Legacy HOLD permits a wider age, but it does not establish the
        # five-second complete-protection proof required for new BUY.
        c.prove_current_protection(source_age=6)
        self.deny(claim)
        c.prove_current_protection(refresh=False)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))

    def test_expired_account_source_even_with_fresh_entry_quote(self):
        c=self.start();claim=self.claim();c.prove_current_protection()
        c.now+=timedelta(seconds=31)
        c.policy=c.policy|dict(snapshot_at=c.now,projected_risk=c.policy["projected_risk"]|{"snapshot_at":c.now.isoformat()})
        # New independent candidate quote; the previous protection clocks
        # are immutable and cannot be refreshed by this quote.
        c.inputs["quote"]=replace(c.quote,event=replace(c.quote.event,source_at=c.now,observed_at=c.now,sequence=2))
        self.deny(claim)
        c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))

    def test_corrupt_body_new_revision_old_lane_term_and_missing_latest_proof(self):
        c=self.start();claim=self.claim();c.prove_current_protection()
        e=c.inbox.events;mask=sa.and_(e.c.symbol==c.held[0],e.c.state=="NO_ORDER")
        with c.engine.begin() as db:
            row=dict(db.execute(sa.select(e).where(mask)).mappings().one())
        for values in (dict(coverage_proof=None),dict(coverage_digest="f"*64),
                       dict(coverage_proof=row["coverage_proof"]|{"completed_at":(c.now+timedelta(seconds=1)).isoformat()})):
            with c.engine.begin() as db:db.execute(e.update().where(mask).values(**values))
            self.deny(claim)
            with c.engine.begin() as db:db.execute(e.update().where(mask).values(coverage_proof=row["coverage_proof"],coverage_digest=row["coverage_digest"]))
        inv=c.g.custody;phys=sa.and_(inv.c.market=="US",inv.c.symbol==c.held[0],inv.c.account==c.account)
        with c.engine.begin() as db:db.execute(inv.update().where(phys).values(revision=inv.c.revision+1))
        self.deny(claim)
        with c.engine.begin() as db:db.execute(inv.update().where(phys).values(revision=inv.c.revision-1))
        lanes=c.inbox.lanes;pkey=c.inbox.key(c.us,Lane.PB1_PROTECTION)
        with c.engine.begin() as db:db.execute(lanes.update().where(lanes.c.key==pkey).values(term=2))
        self.deny(claim)
        with c.engine.begin() as db:db.execute(lanes.update().where(lanes.c.key==pkey).values(term=1))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))

    def test_empty_account_requires_actual_complete_empty_and_unknown_not_zero(self):
        c=self.start(0);claim=self.claim()
        self.deny(claim)
        rt=c.runtime
        result=rt.poll_balance_source(read_balance=lambda s:witness(s,c.account,c.now,(CustodyRow("UNKNOWN",1,1),)))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.status)
        self.deny(claim)
        c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        permit,checks=self.arm();self.assertIsNotNone(permit)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",rt.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual(["a"],fake.requests)

    def test_source_superseded_after_arm_fences_before_fake_transport(self):
        c=self.start();claim=self.claim();c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        permit,checks=self.arm();self.assertIsNotNone(permit)
        result=c.runtime.poll_balance_source(read_balance=lambda s:witness(s,c.account,c.now,
            tuple(CustodyRow(x,10,10) for x in c.held)))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.status)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FINAL_PREIO_FENCED",c.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",c.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual([],fake.requests)
        self.assertEqual(1,c.count(c.buy.reserved))
        with c.engine.connect() as db:
            self.assertEqual("POSSIBLE_SEND",db.execute(sa.select(c.g.dispatch_journal.c.status)).scalar_one())

    @unittest.skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1","PostgreSQL transaction guard")
    def test_takeover_does_not_race_fake_transport_or_lock_quote_lane(self):
        c=self.start();claim=self.claim();c.prove_current_protection()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        permit,checks=self.arm();self.assertIsNotNone(permit)
        fake=FakeTransport("lost_ack")
        native_send=FakeTransport._send
        calls=[]
        def during_send(transport,attempt):
            # Real separate DB transaction. The coverage lock defers only
            # term takeover, not reading/claiming the protection advisory.
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(max_workers=1) as pool:
                changed=pool.submit(c.inbox.takeover,c.us,Lane.PB1_PROTECTION,
                    prior_term=1,new_term=2,isolated_owner_stopped=True).result(timeout=2)
                item,_=lifecycle.hard_fixture(c.us,100,symbol=c.held[0],cycle="cycle-"+c.held[0])
                quote=replace(item.quote,event=replace(item.event,source_at=c.now,observed_at=c.now,sequence=c.proof_seq+1))
                queued=pool.submit(c.runtime.offer_quote,quote).result(timeout=2)
            self.assertEqual(("QUEUED",),queued)
            calls.append(changed)
            return native_send(transport,attempt)
        with patch.object(FakeTransport,"_send",during_send):
            self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual([False],calls)
        self.assertTrue(c.inbox.takeover(c.us,Lane.PB1_PROTECTION,prior_term=1,new_term=2,isolated_owner_stopped=True))
        self.assertEqual(["a"],fake.requests)

    @unittest.skipUnless(os.getenv("CC_V4_US_COVERAGE_REPLAY")=="1","dedicated exact-base replay")
    def test_same_input_protection_and_buy(self):
        # Old final #829 HOLD implementation; comparison of the additional
        # proof producer/consumer, under identical PREP, source and order.
        from trader.compact_core_v4 import us_pb1_hold_completion as current
        spec=importlib.util.spec_from_file_location("trader.compact_core_v4._base_coverage_hold",os.environ["CC_V4_BASELINE_COVERAGE_MODULE"])
        base=importlib.util.module_from_spec(spec);spec.loader.exec_module(base)
        from trader.compact_core_v4 import balance_poll as current_balance
        spec=importlib.util.spec_from_file_location("trader.compact_core_v4._base_coverage_balance",os.environ["CC_V4_BASELINE_COVERAGE_BALANCE"])
        base_balance=importlib.util.module_from_spec(spec);spec.loader.exec_module(base_balance)
        for n in (5,10,15):
            values=[[],[]];buyer=[[],[]];queries=[[],[]]
            rng=random.Random(902+n)
            for _ in range(5):
                order=[0,1];rng.shuffle(order);pair={}
                for arm in order:
                    c=lifecycle.PreparedLifecycle("test_full_lifecycle_5");c.setUp()
                    try:
                        c.prepare(n);self.c=c;rt=c.runtime
                        if arm==0:
                            rt._buy._prepared_protection=None
                            rt._buy_fence._prepared_protection=None
                        statement_count=[]
                        def count(*args):statement_count.append(1)
                        sa.event.listen(c.engine,"before_cursor_execute",count)
                        try:
                            start=perf_counter_ns()
                            with patch.object(current,"complete_verified_hold",base.complete_verified_hold if arm==0 else current.complete_verified_hold),                                 patch.object(current_balance.IsolatedBalancePoll,"poll",base_balance.IsolatedBalancePoll.poll if arm==0 else current_balance.IsolatedBalancePoll.poll):
                                c.prove_current_protection()
                            claim=self.claim(eight=True)
                            bs=perf_counter_ns()
                            self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
                            permit,checks=self.arm();self.assertIsNotNone(permit)
                            fake=FakeTransport("lost_ack")
                            self.assertEqual("FAKE_ACK_LOST",rt.dispatch_buy_fake(permit,fake,**checks))
                            self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_buy_fake(permit,fake,**checks))
                            end=perf_counter_ns()
                        finally:sa.event.remove(c.engine,"before_cursor_execute",count)
                        self.assertEqual(["a"],fake.requests)
                        with c.engine.connect() as db:
                            r=db.execute(sa.select(c.buy.reserved)).mappings().one()
                            pair[arm]=(r["qty"],r["reserved_micros"],r["terminal"])
                        values[arm].append((end-start)/1e6);buyer[arm].append((end-bs)/1e6);queries[arm].append(len(statement_count))
                    finally:c.tearDown()
                self.assertEqual(pair[0],pair[1])
            def stats(xs):return tuple(round(x,3) for x in (statistics.mean(xs),statistics.median(xs),max(xs),max(xs)))
            print(f"V4_US_COVERAGE_GATE holdings={n} candidates=8 pairs=5 full_mean_p50_p95_max_ms={stats(values[0])}->{stats(values[1])} BUY_to_fake_native_ms={stats(buyer[0])}->{stats(buyer[1])} SQL={queries} same_economics=1 duplicate=0")
