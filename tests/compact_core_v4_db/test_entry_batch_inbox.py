"""S11 same-input durable entry admission comparison; no broker transport."""
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
from dataclasses import replace
from time import perf_counter
from concurrent.futures import ThreadPoolExecutor
from unittest import skipUnless
import os
import unittest
import sqlalchemy as sa
import test_durable_decision_inbox as fixture
from trader.compact_core_v4.decision_events import Scope,Lane,EventKind,DecisionEvent,DecisionWorkset
from trader.compact_core_v4.completed_bars import CompletedBar,IncrementalBarWindow
from trader.compact_core_v4.decision_inputs import bind_completed_bar


class EntryBatchInbox(unittest.TestCase):
    setUp=fixture.DurableDecisionInboxContract.setUp
    tearDown=fixture.DurableDecisionInboxContract.tearDown
    q=fixture.DurableDecisionInboxContract.q
    def make_entries(self,market,minutes,n):
        scope=Scope(market,"fake",date(2026,12,23),"epoch")
        at=datetime(2026,12,23,0 if market=="KR" else 14,30,tzinfo=timezone.utc)
        symbols=frozenset(f"S{i:02d}" for i in range(n))
        work=DecisionWorkset(scope,frozenset(),frozenset(),symbols,symbols)
        items=[]
        for symbol in sorted(symbols):
            w=IncrementalBarWindow(scope,symbol,"bars","g",session_open=at)
            for j in range(minutes):
                start=at+timedelta(minutes=j);end=start+timedelta(minutes=1)
                e=DecisionEvent(scope,symbol,EventKind.MINUTE_COMPLETED,"bars","g",j,end,end)
                b=CompletedBar(e,start,Decimal(100),Decimal(101),Decimal(99),Decimal(100),10)
                w.add(b)
            items.append(bind_completed_bar(b,w.snapshot(),work)[0])
        return scope,items
    def reset_lane(self,scope,capacity):
        with self.engine.begin() as c:
            c.execute(self.inbox.events.delete())
            c.execute(self.inbox.lanes.delete().where(self.inbox.lanes.c.key==self.inbox.key(scope,Lane.ENTRY)))
        self.inbox.initialize(scope,Lane.ENTRY,capacity=capacity,term=1)
    def execute(self,fn):
        stmts=[]
        def capture(c,cursor,s,p,ctx,m):stmts.append(s.strip().upper())
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:
            start=perf_counter();out=fn();elapsed=(perf_counter()-start)*1000
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        return out,sum(s.startswith("SELECT") for s in stmts),len(stmts),elapsed
    def drain(self,scope,n):
        items=[]
        for _ in range(n):
            claim=self.inbox.claim_next(scope,Lane.ENTRY,term=1)
            self.assertIsNotNone(claim);items.append(claim.item);self.assertTrue(self.inbox.finish(claim))
        self.assertIsNone(self.inbox.claim_next(scope,Lane.ENTRY,term=1))
        return items
    def test_same_input_kr_us_3_10_20_30_and_30_120_240_390_minutes(self):
        for market in ("KR","US"):
            for n,minutes in ((3,30),(10,120),(20,240),(30,390)):
                with self.subTest(market=market,n=n,minutes=minutes):
                    scope,items=self.make_entries(market,minutes,n)
                    self.reset_lane(scope,n)
                    old,old_reads,old_calls,old_ms=self.execute(lambda:tuple(self.inbox.offer(i) for i in items))
                    self.assertEqual(items,self.drain(scope,n))
                    self.reset_lane(scope,n)
                    new,new_reads,new_calls,new_ms=self.execute(lambda:self.inbox.offer_completed_entries(items))
                    self.assertEqual(old,new);self.assertEqual(items,self.drain(scope,n))
                    self.assertEqual((3*n,3),(old_reads,new_reads))
                    print(f"PAIR {market} {n} {minutes}: SELECT {old_reads}->{new_reads} DBAPI {old_calls}->{new_calls} elapsed_ms {old_ms:.2f}->{new_ms:.2f}",flush=True)
    def test_duplicate_conflict_capacity_and_claimed_count_match_sequential(self):
        scope,items=self.make_entries("US",30,4)
        a,b,c,d=items
        conflict=replace(a,window=replace(a.window,volume=a.window.volume+1))
        for batch in (False,True):
            self.reset_lane(scope,2)
            self.assertEqual("QUEUED",self.inbox.offer(a))
            claim=self.inbox.claim_next(scope,Lane.ENTRY,term=1)
            seq=[a,conflict,b,b,c,d]
            got=self.inbox.offer_completed_entries(seq) if batch else tuple(self.inbox.offer(i) for i in seq)
            self.assertEqual(("DUPLICATE","IDENTITY_CONFLICT","QUEUED","DUPLICATE","BACKPRESSURE","BACKPRESSURE"),got)
            self.assertTrue(self.inbox.finish(claim));self.assertEqual([b],self.drain(scope,1))
    def test_invalid_protection_or_scope_cannot_write_and_retry_after_failure(self):
        scope,items=self.make_entries("US",30,2)
        self.reset_lane(scope,2)
        _,other=self.make_entries("KR",30,1)
        for invalid in ([items[0],self.q()],[items[0],other[0]],items*16):
            with self.assertRaises(ValueError):self.inbox.offer_completed_entries(invalid)
        self.assertIsNone(self.inbox.claim_next(scope,Lane.ENTRY,term=1))
        def fail(c,cursor,s,p,ctx,m):
            if s.strip().upper().startswith("INSERT"):raise RuntimeError("synthetic DB failure")
        sa.event.listen(self.engine,"before_cursor_execute",fail)
        try:
            with self.assertRaises(RuntimeError):self.inbox.offer_completed_entries(items)
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
        self.assertEqual(("QUEUED","QUEUED"),self.inbox.offer_completed_entries(items))
        self.assertEqual(items,self.drain(scope,2))
    @skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1","PostgreSQL entry batch isolation")
    def test_protection_can_offer_while_entry_batch_lock_held_pg(self):
        scope,items=self.make_entries("US",30,2)
        self.reset_lane(scope,2)
        with ThreadPoolExecutor(max_workers=1) as pool:
            with self.engine.begin() as c:
                self.inbox._lock(c,self.inbox.key(scope,Lane.ENTRY))
                self.assertEqual("QUEUED",pool.submit(self.inbox.offer,self.q()).result(timeout=3))
                self.assertIsNotNone(pool.submit(self.inbox.claim_next,self.scope,Lane.PB1_PROTECTION,term=1).result(timeout=3))
        self.assertEqual(("QUEUED","QUEUED"),self.inbox.offer_completed_entries(items))

