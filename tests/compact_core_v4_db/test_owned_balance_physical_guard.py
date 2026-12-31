"""Durable isolated account GET ownership, actual threaded poll/Stage4."""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from dataclasses import replace
from threading import Event,Lock
import os
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.balance_poll import IsolatedBalancePoll
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery,RecoveryTarget
from trader.compact_core_v4.recovery_budget import BoundaryRecoveryBudget
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.execution_state import SemanticActionIdentity
import test_balance_poll as balance
import test_owned_kr_session_driver as kr
import test_owned_us_session_driver as us


class NativeBalancePhysicalGuard(unittest.TestCase):
    def setUp(self):
        if os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("real isolated PG concurrency")

    def row(self,g,account,market):
        t=g.balance_poll_state
        with g.engine.connect() as db:
            return db.execute(sa.select(t).where(t.c.market==market,t.c.account==account)).mappings().one()

    def test_expired_physical_callback_survives_new_writer_term(self):
        h=balance.KRBalancePoll("test_expired_read_cannot_overtake_newer_success")
        h.setUp();self.addCleanup(h.tearDown)
        entered=Event();release=Event();calls=[]
        self.addCleanup(release.set)
        def old(scope):
            calls.append("old");entered.set()
            self.assertTrue(release.wait(10));return balance.witness(scope,h.account,h.now,())
        def fresh(scope):
            calls.append("fresh");return balance.witness(scope,h.account,h.now,())
        with ThreadPoolExecutor(max_workers=1) as pool:
            future=pool.submit(h.rt.poll_balance_source,read_balance=old)
            try:
                self.assertTrue(entered.wait(5));r0=self.row(h.g,h.account,"KR")
                self.assertEqual("POLL",r0["physical_kind"]);self.assertEqual(r0["physical_token"],r0["active_token"])
                # Unrelated token/account/term cannot release the real in-flight read.
                alien=IsolatedBalancePoll(h.g,lambda:h.now)
                stamp=int(h.now.timestamp()*1000)
                alien._retire_returned_poll(h.scope,1,"not-the-owned-token",stamp)
                alien._retire_returned_poll(replace(h.scope,account="unrelated-fixture-account"),1,r0["physical_token"],stamp)
                alien._retire_returned_poll(h.scope,2,r0["physical_token"],stamp)
                self.assertEqual(r0["physical_token"],self.row(h.g,h.account,"KR")["physical_token"])
                self.assertEqual(r0["active_token"],self.row(h.g,h.account,"KR")["active_token"])
                h.now+=timedelta(seconds=31)
                with h.engine.begin() as db:db.execute(h.g.writer.update().where(h.g.writer.c.market=="KR",
                    h.g.writer.c.account==h.account).values(term=2))
                next_poll=IsolatedBalancePoll(h.g,lambda:h.now)
                result=next_poll.poll(scope=h.scope,writer_term=2,read_balance=fresh)
                self.assertEqual("BALANCE_READ_ACTIVE",result.status)
                self.assertEqual(["old"],calls);self.assertFalse(future.done())
                self.assertEqual(r0["physical_token"],self.row(h.g,h.account,"KR")["physical_token"])
            finally:release.set()
            result=future.result(timeout=5);self.assertEqual("BALANCE_SOURCE_UNVERIFIED",result.status)
        self.assertIsNone(self.row(h.g,h.account,"KR")["physical_token"])
        h.now+=timedelta(seconds=5)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",next_poll.poll(scope=h.scope,writer_term=2,read_balance=fresh).status)
        self.assertEqual(["old","fresh"],calls)
        self.assertIsNone(self.row(h.g,h.account,"KR")["physical_token"])
        print("OWNED_BALANCE_PHYSICAL_TERM_FENCE",dict(old_active_after_expiry=True,new_GET_before_return=0,
            fresh_after_return=1,old_result_unverified=True),flush=True)

    def test_known_returned_callback_clock_fault_clears_only_its_exact_token(self):
        h=balance.KRBalancePoll("test_expired_read_cannot_overtake_newer_success")
        h.setUp();self.addCleanup(h.tearDown);calls=[];fail=[False]
        def clock():
            if fail[0]:
                fail[0]=False;raise ValueError("fixture post-return clock unavailable")
            return h.now
        poll=IsolatedBalancePoll(h.g,clock);elapsed=[0.]
        poll._elapsed_clock=lambda:elapsed[0]
        def read(scope):
            calls.append("returned")
            # Logical wall and independent monotonic both advance past
            # original five-second delay before the return-clock fault.
            h.now+=timedelta(seconds=6);elapsed[0]+=6
            value=balance.witness(scope,h.account,h.now,());fail[0]=True
            return value
        result=poll.poll(scope=h.scope,writer_term=1,read_balance=read)
        self.assertEqual("BALANCE_SOURCE_COMPLETION_UNPROVEN",result.status)
        self.assertIsNone(result.balance)
        row=self.row(h.g,h.account,"KR")
        self.assertIsNone(row["physical_token"]);self.assertIsNone(row["active_token"])
        self.assertIsNone(row["verified_token"]);self.assertEqual(1,row["failures"])
        deferred=poll.poll(scope=h.scope,writer_term=1,read_balance=read)
        self.assertEqual("BALANCE_RETRY_DEFERRED",deferred.status);self.assertEqual(5.,deferred.retry_after_seconds)
        self.assertEqual(["returned"],calls)
        h.now+=timedelta(seconds=4);elapsed[0]+=4
        self.assertEqual("BALANCE_RETRY_DEFERRED",poll.poll(scope=h.scope,writer_term=1,read_balance=read).status)
        h.now+=timedelta(seconds=1);elapsed[0]+=1
        self.assertEqual("BALANCE_SOURCE_VERIFIED",poll.poll(scope=h.scope,writer_term=1,
            read_balance=lambda scope:balance.witness(scope,h.account,h.now,())).status)
        print("OWNED_BALANCE_RETURNED_CLEANUP",dict(source_published=False,physical_released=True,backoff_GETs=0),flush=True)

    def test_actual_post_return_sql_fault_never_publishes_and_cleans_exact_token(self):
        h=balance.KRBalancePoll("test_expired_read_cannot_overtake_newer_success")
        h.setUp();self.addCleanup(h.tearDown);calls=[];errors=[]
        poll=IsolatedBalancePoll(h.g,lambda:h.now)
        def provider(scope):
            calls.append("returned")
            # Actual server-side constraint rejects the subsequent successful
            # generation publication; known-return cleanup writes NULL only.
            with h.engine.begin() as db:db.exec_driver_sql(
                "ALTER TABLE cc_v4_iso_balance_poll ADD CONSTRAINT fixture_no_publish CHECK (verified_token IS NULL)")
            return balance.witness(scope,h.account,h.now,())
        def handle(ctx):
            state=getattr(ctx.original_exception,"pgcode",None)
            if state=="23514":errors.append(state)
        sa.event.listen(h.engine,"handle_error",handle)
        try:
            result=poll.poll(scope=h.scope,writer_term=1,read_balance=provider)
        finally:
            sa.event.remove(h.engine,"handle_error",handle)
            with h.engine.begin() as db:db.exec_driver_sql("ALTER TABLE cc_v4_iso_balance_poll DROP CONSTRAINT IF EXISTS fixture_no_publish")
        self.assertEqual(["23514"],errors);self.assertEqual("BALANCE_SOURCE_COMPLETION_UNPROVEN",result.status)
        self.assertEqual(["returned"],calls);self.assertIsNone(result.balance)
        row=self.row(h.g,h.account,"KR");self.assertIsNone(row["physical_token"]);self.assertIsNone(row["active_token"])
        self.assertIsNone(row["verified_token"])
        print("OWNED_BALANCE_RETURNED_SQL_FAULT",dict(actual_sqlstate=errors[0],source_published=False,physical_released=True),flush=True)

    def test_actual_boundary_release_sql_failure_stays_fenced(self):
        h=balance.KRBalancePoll("test_expired_read_cannot_overtake_newer_success")
        h.setUp();self.addCleanup(h.tearDown);calls=[]
        poll=IsolatedBalancePoll(h.g,lambda:h.now)
        def provider():
            calls.append("boundary")
            # Physical token was durably acquired before callback. Prevent the
            # exact release transaction, then prove no subsequent native GET.
            with h.engine.begin() as db:db.exec_driver_sql(
                "ALTER TABLE cc_v4_iso_balance_poll ADD CONSTRAINT fixture_no_release CHECK (physical_token IS NOT NULL)")
            return balance.witness(h.scope,h.account,h.now,())
        try:
            status,value=poll.run_boundary_balance(scope=h.scope,writer_term=1,
                budget=BoundaryRecoveryBudget.start("AM_START"),read=provider)
            self.assertEqual("BALANCE_PHYSICAL_RELEASE_UNPROVEN",status);self.assertIsNone(value)
        finally:
            with h.engine.begin() as db:db.exec_driver_sql("ALTER TABLE cc_v4_iso_balance_poll DROP CONSTRAINT IF EXISTS fixture_no_release")
        before=self.row(h.g,h.account,"KR");self.assertEqual("BOUNDARY",before["physical_kind"])
        self.assertIsNotNone(before["physical_token"]);h.now+=timedelta(seconds=31)
        def unexpected(scope):
            calls.append("unexpected")
            return balance.witness(scope,h.account,h.now,())
        self.assertEqual("BALANCE_READ_ACTIVE",poll.poll(scope=h.scope,writer_term=1,read_balance=unexpected).status)
        self.assertEqual(["boundary"],calls)
        self.assertEqual(before["physical_token"],self.row(h.g,h.account,"KR")["physical_token"])
        print("OWNED_BALANCE_BOUNDARY_RELEASE_UNPROVEN",dict(physical_fenced=True,after_expiry_GETs=0),flush=True)

    def market_fixture(self,market):
        n=int(os.getenv("CC_V4_BALANCE_CADENCE_LOAD","5"))
        if market=="KR":
            h=kr.OwnedKRDriver("test_owned_kr_native_protection_parallel_buy_and_blocked_recovery")
            h.setUp();self.addCleanup(h.doCleanups);h.prepare(n)
            h.wave=0;old=h.evaluate(h.manual_native(h.symbols[0],94))
            h.ack(old.identity,h.symbols[0],old.attempt_id,"0000000401")
            return h,h.rt,h.g,h.scope,h.account,lambda:h.t.now,old.identity,old.attempt_id
        h=us.OwnedDriverTest("test_owned_native_workers_with_blocked_stage4")
        self.addCleanup(h.doCleanups);h.prepare(n);c=h.c
        h.seed_old(h.symbols[0],"old-a","101",bind=True)
        ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+h.symbols[0],
            "SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        return h,c.runtime,c.g,c.us,c.account,lambda:c.now,ident,"old-a"

    def competition(self,market):
        h,rt,g,scope,account,clock,identity,attempt=self.market_fixture(market)
        rows=tuple(CustodyRow(s,10,10) for s in h.symbols)
        def advance():
            if market=="KR":h.t.now+=timedelta(seconds=31)
            else:h.c.now=h.now=h.c.now+timedelta(seconds=31)
        lock=Lock();active=0;max_active=0;calls=[]
        def source(kind,gate=None):
            def read(*args,**kw):
                nonlocal active,max_active
                with lock:
                    active+=1;max_active=max(max_active,active);calls.append(kind)
                try:
                    if gate is not None:
                        started,release=gate;started.set();self.assertTrue(release.wait(10))
                    return balance.witness(scope,account,clock(),rows)
                finally:
                    with lock:active-=1
            return read
        target=RecoveryTarget(identity,h.symbols[0],attempt)
        def boundary(read):
            return IsolatedBoundaryRecovery(g,read_balance=read,read_original=lambda **kw:None,now=clock)
        def recover(w):
            return w.recover(scope=scope,targets=(target,),budget=BoundaryRecoveryBudget.start("AM_START"))
        poll=IsolatedBalancePoll(g,clock)
        started=Event();release=Event();self.addCleanup(release.set)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future=pool.submit(recover,boundary(source("boundary",(started,release))))
            try:
                self.assertTrue(started.wait(5));before=self.row(g,account,market)
                self.assertEqual("BOUNDARY",before["physical_kind"])
                advance()
                self.assertEqual("BALANCE_READ_ACTIVE",poll.poll(scope=scope,writer_term=1,read_balance=source("unexpected")).status)
                self.assertEqual(["boundary"],calls);self.assertFalse(future.done())
                self.assertEqual(before["physical_token"],self.row(g,account,market)["physical_token"])
            finally:release.set()
            self.assertEqual(("ORIGINAL_BOOK_UNPROVEN",),future.result(timeout=5))
        self.assertIsNone(self.row(g,account,market)["physical_token"])
        self.assertEqual("BALANCE_SOURCE_VERIFIED",poll.poll(scope=scope,writer_term=1,read_balance=source("ordinary-fresh")).status)
        started=Event();release=Event();self.addCleanup(release.set)
        with ThreadPoolExecutor(max_workers=1) as pool:
            future=pool.submit(poll.poll,scope=scope,writer_term=1,read_balance=source("ordinary-blocked",(started,release)))
            try:
                self.assertTrue(started.wait(5));before=self.row(g,account,market)
                self.assertEqual("POLL",before["physical_kind"]);advance()
                self.assertEqual(("BALANCE_READ_ACTIVE",),recover(boundary(source("unexpected-boundary"))))
                self.assertEqual(["boundary","ordinary-fresh","ordinary-blocked"],calls)
                self.assertFalse(future.done());self.assertEqual(before["physical_token"],self.row(g,account,market)["physical_token"])
            finally:release.set()
            self.assertEqual("BALANCE_SOURCE_UNVERIFIED",future.result(timeout=5).status)
        self.assertIsNone(self.row(g,account,market)["physical_token"])
        self.assertEqual(("BALANCE_RETRY_DEFERRED",),recover(boundary(source("unexpected-backoff"))))
        self.assertEqual(1,max_active);self.assertEqual(1,len(h.fake.requests))
        print("OWNED_BALANCE_PHYSICAL_GUARD",dict(market=market,load=len(rows),max_concurrent_GET=max_active,
            expired_overlap=0,boundary_vs_poll_overlap=0,old_fake_orders=1,new_orders=0,backoff_GETs=0),flush=True)

    def test_kr_boundary_and_periodic_share_physical_guard(self):self.competition("KR")
    def test_us_boundary_and_periodic_share_physical_guard(self):self.competition("US")
