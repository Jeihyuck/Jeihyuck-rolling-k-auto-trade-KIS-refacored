"""Isolated SQL workload regression: active processing is independent of DONE history.

This is not a production Tick/ KIS latency benchmark. Archived canonical
fixtures are inserted into the isolated journal to reproduce intraday growth.
"""
import os
from datetime import date,datetime,timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Scope,Lane,EventKind,DecisionWorkset,DecisionEvent
from trader.compact_core_v4.decision_inputs import bind_completed_bar,bind_quote
from trader.compact_core_v4.decision_payload import encode,event_identity
from trader.compact_core_v4.completed_bars import CompletedBar,IncrementalBarWindow
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox


class ActiveLaneHistoryScaling(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory()
        if os.getenv("CC_V4_ISOLATED_PG")=="1":
            self.engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated")
        else:self.engine=sa.create_engine(f"sqlite:///{Path(self.tmp.name)/'history.sqlite'}")
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.inbox.metadata.drop_all(self.engine);self.inbox.metadata.create_all(self.engine)
    def tearDown(self):
        self.inbox.metadata.drop_all(self.engine);self.engine.dispose();self.tmp.cleanup()

    def exercise(self,market,n):
        scope=Scope(market,"history-fixture",date(2026,12,23),"epoch")
        tz=ZoneInfo("Asia/Seoul" if market=="KR" else "America/New_York")
        start=datetime(2026,12,23,9,0 if market=="KR" else 30,tzinfo=tz)
        entries=tuple(f"E{i:02}" for i in range(n));held=tuple(f"H{i:02}" for i in range(5))
        work=DecisionWorkset(scope,frozenset(held),frozenset(),frozenset(entries),frozenset(entries))
        self.inbox.initialize_pb1_symbols(work,capacity_per_symbol=2,term=1)
        self.inbox.initialize(scope,Lane.ENTRY,capacity=n,term=1)
        windows={s:IncrementalBarWindow(scope,s,"bars","g",session_open=start) for s in entries}
        lane_key=self.inbox.key(scope,Lane.ENTRY);counts=[];archive=[]
        table=self.inbox.events
        for minute in range(1,391):
            at=start+timedelta(minutes=minute);items=[]
            for s in entries:
                e=DecisionEvent(scope,s,EventKind.MINUTE_COMPLETED,"bars","g",minute,at,at)
                b=CompletedBar(e,at-timedelta(minutes=1),Decimal(100),Decimal(101),Decimal(99),Decimal(100),100)
                self.assertEqual("ADDED",windows[s].add(b))
                items.append(bind_completed_bar(b,windows[s].snapshot(),work)[0])
            if minute not in (30,120,240,390):
                for i in items:
                    p,d=encode(i);archive.append(dict(lane_key=lane_key,identity=event_identity(i),symbol=i.event.symbol,payload=p,digest=d,state="DONE"))
                if len(archive)>=500:
                    with self.engine.begin() as db:db.execute(table.insert(),archive)
                    archive=[]
                continue
            if archive:
                with self.engine.begin() as db:db.execute(table.insert(),archive)
                archive=[]
            statements=[]
            def counted(conn,cursor,stmt,params,context,executemany):statements.append(stmt)
            sa.event.listen(self.engine,"before_cursor_execute",counted)
            t=perf_counter_ns()
            try:
                self.assertEqual(("QUEUED",)*n,self.inbox.offer_completed_entries(items))
                entry=self.inbox.claim_next(scope,Lane.ENTRY,term=1);self.assertIsNotNone(entry)
                for sym in held:
                    e=DecisionEvent(scope,sym,EventKind.QUOTE,"ws","g",minute,at,at)
                    q=bind_quote(QuoteSnapshot(e,Decimal(94),Decimal(93),Decimal(95)),work)[0]
                    self.assertEqual("QUEUED",self.inbox.offer(q))
                    c=self.inbox.claim_next_pb1_symbol(scope,term=1)
                    self.assertEqual(q,c.item);self.assertTrue(self.inbox.finish(c))
                self.assertIsNone(self.inbox.claim_next(scope,Lane.ENTRY,term=1))
            finally:sa.event.remove(self.engine,"before_cursor_execute",counted)
            elapsed=(perf_counter_ns()-t)/1_000_000
            counts.append(len(statements))
            self.assertTrue(self.inbox.finish(entry))
            for _ in range(n-1):self.assertTrue(self.inbox.finish(self.inbox.claim_next(scope,Lane.ENTRY,term=1)))
            with self.engine.connect() as db:
                self.assertEqual(minute*n,db.execute(sa.select(sa.func.count()).select_from(table).where(table.c.lane_key==lane_key,table.c.state=="DONE")).scalar_one())
            print(f"V4_HISTORY_FIXTURE {market} minute={minute} entry_history={minute*n} active_sql={len(statements)} elapsed_ms={elapsed:.3f}")
        self.assertEqual([counts[0]]*4,counts)

    def test_kr_and_us_active_sql_count_constant_with_390_minute_archive(self):
        self.exercise("KR",10)
        self.exercise("US",8)
