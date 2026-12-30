"""Cross-symbol safety fairness on actual isolated session/native quote path.

The 123-minute outage is virtual. No network or operating DB is used.
"""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from time import perf_counter_ns
from zoneinfo import ZoneInfo
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import DecisionWorkset,DecisionEvent,EventKind,Lane
from trader.compact_core_v4.completed_bars import CompletedBar,IncrementalBarWindow
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.preio_fence import FakeTransport
import test_native_quote_runtime_bridge as bridge
import test_us_pb1_hold_runtime as fixture
import test_isolated_ws_supervisor as wire
from test_us_session_gate import at,plan


class FairDispatch(bridge.BridgeFixture,unittest.TestCase):
    def start(self,n,capacity=64):
        fixture.USPB1HoldRuntime.setup_case(self,n)
        self.scope=self.s
        self.now=at(9,45)
        self.entries=tuple(f"E{i:02}" for i in range(8))
        self.work=DecisionWorkset(self.scope,frozenset(self.symbols),frozenset(),frozenset(self.entries),frozenset(self.entries))
        self.rt=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=plan(self.scope),
            workset=self.work,clock=lambda:self.now,writer_term=1)
        lanes=self.rt._inbox.lanes
        with self.engine.begin() as db:
            key=self.rt._inbox.key
            db.execute(lanes.update().where(lanes.c.key==key(self.scope,Lane.PB1_PROTECTION)).values(
                capacity=n*capacity,symbol_capacity=capacity))
            db.execute(lanes.update().where(lanes.c.key==key(self.scope,Lane.ENTRY)).values(capacity=8))
        self.subs=[NativeSubscription(s,"NASDAQ") for s in self.symbols]
        self.wire_start(self.rt,self.subs,cap=capacity)

    def end(self):
        self.wire_end();del self.registry;fixture.USPB1HoldRuntime.cleanup_case(self)

    def native_quote(self,sym,price):
        local=self.now-timedelta(seconds=1);p=Decimal(price)
        sub=NativeSubscription(sym,"NASDAQ")
        frame=wire.trade(sub.key("US")).replace("20261223",local.strftime("%Y%m%d")).replace(
            "101500",local.strftime("%H%M%S")).replace("231500",local.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S")).replace(
            "203.5",str(p)).replace("203.4",str(p)).replace("203.6",str(p+Decimal(".01")))
        self.assertEqual(1,self.receive(frame).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one(sym))

    def rebind(self):
        # Runtime restart against the same durable lane and current source.
        self.rt=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=plan(self.scope),
            workset=self.work,clock=lambda:self.now,writer_term=1)
        self.bridge=IsolatedNativeQuoteRuntimeBridge(self.s,self.rt,capacity_per_symbol=64)

    def entry_burst(self):
        items=[]
        for sym in self.entries:
            ev=DecisionEvent(self.scope,sym,EventKind.MINUTE_COMPLETED,"bars","g",1,self.now,self.now)
            b=CompletedBar(ev,self.now-timedelta(minutes=1),Decimal(100),Decimal(101),Decimal(99),Decimal(100),100)
            w=IncrementalBarWindow(self.scope,sym,"bars","g",session_open=b.start);w.add(b)
            items.append((b,w.snapshot()))
        self.assertEqual(("QUEUED",)*8,self.rt.offer_bars(tuple(items)))
        r=self.rt.claim_next(Lane.ENTRY,term=1);self.assertEqual("CLAIMED",r.status)
        self.entry_claim=r.claim

    def finish_entries(self):
        self.assertTrue(self.rt._inbox.finish(self.entry_claim))
        for _ in range(7):
            r=self.rt.claim_next(Lane.ENTRY,term=1)
            self.assertEqual("CLAIMED",r.status);self.assertTrue(self.rt._inbox.finish(r.claim))
        self.assertEqual("EMPTY_OR_BUSY",self.rt.claim_next(Lane.ENTRY,term=1).status)
        with self.engine.connect() as db:
            e=self.rt._inbox.events
            self.assertCountEqual(self.entries,db.execute(sa.select(e.c.symbol).where(e.c.lane_key==
                self.rt._inbox.key(self.scope,Lane.ENTRY),e.c.state=="DONE")).scalars().all())

    def hard(self,claim,fake):
        # fixture's position proof uses the original Scope, not supervisor.
        saved=self.s
        self.s=self.scope
        try:
            _,a,_,_=fixture.USPB1HoldRuntime.inputs(self,claim.item.event.symbol,93)
            permit=fixture.USPB1HoldRuntime.hard(self,claim,a,claim.item.event.symbol)
        finally:self.s=saved
        self.assertIsNotNone(permit)
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))

    def test_nonnative_retry_cannot_hog_other_native_positions_after_restart(self):
        for n in (5,10,15):
            self.start(n)
            try:
                # A non-native advisory is still the original owner's concern;
                # the native worker must return it, not erase or authorize it.
                saved=self.s;self.s=self.scope
                try:q,_,_,_=fixture.USPB1HoldRuntime.inputs(self,self.symbols[0],100)
                finally:self.s=saved
                self.assertEqual(("QUEUED",),self.rt.offer_quote(q))
                self.now+=timedelta(minutes=123)
                self.entry_burst()
                for sym in self.symbols[1:]:self.native_quote(sym,"93")
                self.assertEqual("NON_NATIVE_CLAIM_RETURNED",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
                self.rebind()
                fake=FakeTransport("lost_ack")
                for sym in self.symbols[1:]:
                    r=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
                    self.assertEqual(("CLAIMED",sym),(r.status,r.claim.item.event.symbol if r.claim else None))
                    self.hard(r.claim,fake)
                self.assertEqual(list(self.symbols[1:]),fake.requests)
                self.assertEqual("NON_NATIVE_CLAIM_RETURNED",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
                with self.engine.connect() as db:
                    e=self.rt._inbox.events
                    self.assertEqual("PENDING",db.execute(sa.select(e.c.state).where(e.c.symbol==self.symbols[0])).scalar_one())
                    self.assertEqual(n-1,db.execute(sa.select(sa.func.count()).select_from(self.g.reservations)).scalar_one())
                    self.assertCountEqual(["FAKE_ACK_LOST"]*(n-1),
                        db.execute(sa.select(self.g.dispatch_journal.c.status)).scalars().all())
                    self.assertEqual(["UNRESOLVED"]*(n-1),db.execute(sa.select(self.g.attempts.c.attempt_state)).scalars().all())
                self.finish_entries()
            finally:self.end()

    def test_verified_urgent_priority_precedes_rotating_normal_symbol(self):
        self.start(5)
        try:
            first,other=self.symbols[:2]
            self.native_quote(first,"100")
            older=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
            self.assertIsNotNone(older)
            self.native_quote(other,"93")
            self.now+=timedelta(seconds=1)
            self.native_quote(first,"93")
            saved=self.s;self.s=self.scope
            try:_,a,_,_=fixture.USPB1HoldRuntime.inputs(self,first,93)
            finally:self.s=saved
            urgent=self.bridge.claim_urgent_native_hard_stop(first,term=1,**a)
            self.assertEqual("CLAIMED_URGENT_HARD_STOP",urgent.status)
            self.assertFalse(self.rt._inbox.finish(older))
            # An exact retry of the already verified urgent advisory retains
            # priority over ordinary next-symbol work.
            self.assertTrue(self.rt._inbox.finish(urgent.claim,retry=True))
            r=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
            self.assertEqual(urgent.claim.identity,r.claim.identity)
            fake=FakeTransport("lost_ack");self.hard(r.claim,fake)
            r=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
            self.assertEqual(other,r.claim.item.event.symbol);self.hard(r.claim,fake)
            self.assertEqual([first,other],fake.requests)
            with self.engine.connect() as db:
                e=self.rt._inbox.events
                self.assertEqual("PENDING",db.execute(sa.select(e.c.state).where(e.c.identity==older.identity)).scalar_one())
        finally:self.end()

    def backlog(self,n,depth=32):
        self.start(n)
        try:
            for i in range(depth):
                self.native_quote(self.symbols[0],"100")
            # Old generation's admissible FIFO remains in durable storage.
            self.assertTrue(self.s.stop());self.now+=timedelta(minutes=123)
            self.wire_start(self.rt,self.subs,term=2,cap=64)
            self.entry_burst()
            for sym in self.symbols[1:]:self.native_quote(sym,"93")
            counts=[];statements=[];fake=FakeTransport("lost_ack");times=[]
            def counted(conn,cursor,stmt,params,context,executemany):statements.append(stmt)
            sa.event.listen(self.engine,"before_cursor_execute",counted)
            start=perf_counter_ns();first=None;retired=0
            try:
                for i in range(depth+n):
                    r=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
                    if r.status=="STALE_NATIVE_CLAIM_RETIRED":retired+=1
                    else:
                        self.assertEqual("CLAIMED",r.status)
                        self.hard(r.claim,fake)
                        times.append((perf_counter_ns()-start)/1e6)
                        counts.append(i+1)
                        if first is None:first=i+1
                    if len(fake.requests)==n-1:break
            finally:sa.event.remove(self.engine,"before_cursor_execute",counted)
            self.assertCountEqual(self.symbols[1:],fake.requests)
            with self.engine.connect() as db:
                e=self.rt._inbox.events
                debt=db.execute(sa.select(sa.func.count()).select_from(e).where(e.c.symbol==self.symbols[0],e.c.state=="PENDING")).scalar_one()
                self.assertEqual(depth,retired+debt)
                self.assertEqual(n-1,db.execute(sa.select(sa.func.count()).select_from(self.g.reservations)).scalar_one())
            self.assertEqual("EMPTY_OR_BUSY",self.rt.claim_next(Lane.ENTRY,term=1).status)
            # Deferred old advisory work stays recoverable FIFO; finishing it
            # never replays a protective order or releases a possible-send.
            sql_protect=len(statements);sa.event.listen(self.engine,"before_cursor_execute",counted);cleanup=perf_counter_ns()
            try:
                for _ in range(debt):
                    self.assertEqual("STALE_NATIVE_CLAIM_RETIRED",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
            finally:sa.event.remove(self.engine,"before_cursor_execute",counted)
            cleanup_ms=(perf_counter_ns()-cleanup)/1e6
            self.assertEqual("EMPTY_OR_BUSY",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
            self.finish_entries()
            with self.engine.connect() as db:
                self.assertEqual(depth,db.execute(sa.select(sa.func.count()).select_from(e).where(
                    e.c.symbol==self.symbols[0],e.c.state=="DONE")).scalar_one())
                self.assertEqual(n-1,db.execute(sa.select(sa.func.count()).select_from(self.g.reservations)).scalar_one())
            return dict(holdings=n,depth=depth,first=first,retired=retired,debt=debt,
                completed=len(times),last_claim=counts[-1],sql_protect=sql_protect,sql_total=len(statements),elapsed_ms=times[-1],
                first_ms=times[0],cleanup_ms=cleanup_ms,total_ms=times[-1]+cleanup_ms)
        finally:self.end()

    def test_backlog_bounded_to_one_symbol_turn_and_all_protective_sells_once(self):
        for n in (5,10,15):
            r=self.backlog(n)
            print("FAIR_NATIVE_BACKLOG",r)
            self.assertLessEqual(r["first"],2)
            self.assertLessEqual(r["last_claim"],n)
            self.assertEqual(1,r["retired"]);self.assertEqual(31,r["debt"])
