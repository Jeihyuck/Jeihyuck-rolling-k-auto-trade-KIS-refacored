from concurrent.futures import ThreadPoolExecutor
from datetime import date,datetime,timedelta,timezone
from decimal import Decimal
from dataclasses import replace
import unittest,os
from tempfile import TemporaryDirectory
from pathlib import Path
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Scope,Lane,EventKind,DecisionWorkset,DecisionEvent
from trader.compact_core_v4.decision_inputs import bind_quote,bind_completed_bar
from trader.compact_core_v4.completed_bars import CompletedBar,IncrementalBarWindow
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox

class DurableDecisionInboxContract(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory()
        if os.getenv("CC_V4_ISOLATED_PG")=="1":
            self.engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated")
        else:self.engine=sa.create_engine(f"sqlite:///{Path(self.tmp.name)/'inbox.sqlite'}",connect_args={"timeout":10})
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.inbox.metadata.drop_all(self.engine);self.inbox.metadata.create_all(self.engine)
        self.scope=Scope("US","fake",date(2026,12,23),"epoch");self.at=datetime(2026,12,23,14,30,tzinfo=timezone.utc)
        self.work=DecisionWorkset(self.scope,frozenset({"TMO"}),frozenset({"TQQQ"}),frozenset({"AMGN"}),frozenset({"AMGN"}))
        for lane in Lane:self.inbox.initialize(self.scope,lane,term=1,capacity=1 if lane is Lane.ENTRY else 4)
    def tearDown(self):
        self.inbox.metadata.drop_all(self.engine);self.engine.dispose();self.tmp.cleanup()
    def q(self,seq=1,symbol="TMO"):
        at=self.at+timedelta(seconds=seq)
        e=DecisionEvent(self.scope,symbol,EventKind.QUOTE,"ws","g",seq,at,at)
        return bind_quote(QuoteSnapshot(e,Decimal(100),Decimal(99),Decimal(101)),self.work)[0]
    def bar(self):
        e=DecisionEvent(self.scope,"AMGN",EventKind.MINUTE_COMPLETED,"bars","g",1,self.at+timedelta(minutes=1),self.at+timedelta(minutes=1))
        b=CompletedBar(e,self.at,Decimal(100),Decimal(101),Decimal(99),Decimal(100),10)
        w=IncrementalBarWindow(self.scope,"AMGN","bars","g",session_open=self.at);w.add(b)
        return bind_completed_bar(b,w.snapshot(),self.work)[0]
    def test_restart_and_old_completion_fenced(self):
        i=self.q();self.assertEqual("QUEUED",self.inbox.offer(i))
        old=self.inbox.claim_next(self.scope,Lane.PB1_PROTECTION,term=1)
        self.engine.dispose();other=IsolatedDurableDecisionInbox(self.engine)
        self.assertIsNone(other.claim_next(self.scope,Lane.PB1_PROTECTION,term=1))
        self.assertFalse(other.takeover(self.scope,Lane.PB1_PROTECTION,prior_term=1,new_term=2,isolated_owner_stopped=False))
        self.assertTrue(other.takeover(self.scope,Lane.PB1_PROTECTION,prior_term=1,new_term=2,isolated_owner_stopped=True))
        self.assertFalse(self.inbox.finish(old));self.assertIsNone(other.claim_next(self.scope,Lane.PB1_PROTECTION,term=1))
        new=other.claim_next(self.scope,Lane.PB1_PROTECTION,term=2)
        self.assertEqual(i,new.item);self.assertNotEqual(old.token,new.token)
        self.assertTrue(other.finish(new));self.assertEqual("DUPLICATE",other.offer(i))
    def test_lane_independence_and_pending_entry_capacity(self):
        self.assertEqual("QUEUED",self.inbox.offer(self.bar()))
        entry=self.inbox.claim_next(self.scope,Lane.ENTRY,term=1)
        self.assertIsNotNone(entry)
        for symbol,lane in (("TMO",Lane.PB1_PROTECTION),("TQQQ",Lane.INFINITE_PROTECTION)):
            x=self.q(symbol=symbol);self.assertEqual("QUEUED",self.inbox.offer(x))
            claim=self.inbox.claim_next(self.scope,lane,term=1);self.assertEqual(x,claim.item)
            self.assertTrue(self.inbox.finish(claim))
        self.assertTrue(self.inbox.finish(entry,retry=True))
        self.assertEqual(entry.item,self.inbox.claim_next(self.scope,Lane.ENTRY,term=1).item)
    def test_competing_claim_one_wins_and_payload_conflict(self):
        i=self.q();self.assertEqual("QUEUED",self.inbox.offer(i))
        self.assertEqual("IDENTITY_CONFLICT",self.inbox.offer(replace(i,quote=replace(i.quote,last=Decimal(105)))))
        with ThreadPoolExecutor(max_workers=2) as pool:
            claims=[x for x in pool.map(lambda _:self.inbox.claim_next(self.scope,Lane.PB1_PROTECTION,term=1),range(2)) if x is not None]
        self.assertEqual(1,len(claims));self.assertTrue(self.inbox.finish(claims[0]))
        self.assertEqual("DUPLICATE",self.inbox.offer(i));self.assertFalse(self.inbox.finish(claims[0]))
    def test_corrupted_payload_does_not_claim_or_substitute_price(self):
        i=self.q();self.inbox.offer(i)
        with self.engine.begin() as c:c.execute(self.inbox.events.update().values(payload="corrupt"))
        with self.assertRaises(ValueError):self.inbox.claim_next(self.scope,Lane.PB1_PROTECTION,term=1)
        with self.engine.connect() as c:self.assertEqual("PENDING",c.execute(sa.select(self.inbox.events.c.state)).scalar_one())

    def test_backpressure_does_not_drop_new_input(self):
        for n in range(1,5):self.assertEqual("QUEUED",self.inbox.offer(self.q(n)))
        fifth=self.q(5)
        self.assertEqual("BACKPRESSURE",self.inbox.offer(fifth))
        c=self.inbox.claim_next(self.scope,Lane.PB1_PROTECTION,term=1)
        self.assertEqual(self.q(1),c.item)
        self.assertTrue(self.inbox.finish(c))
        self.assertEqual("QUEUED",self.inbox.offer(fifth))
    @unittest.skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1","PostgreSQL lane row lock test")
    def test_entry_row_lock_does_not_block_protection_pg(self):
        self.inbox.offer(self.q())
        with ThreadPoolExecutor(max_workers=1) as pool:
            with self.engine.begin() as c:
                self.inbox._lock(c,self.inbox.key(self.scope,Lane.ENTRY))
                other=pool.submit(self.inbox.claim_next,self.scope,Lane.PB1_PROTECTION,term=1)
                claim=other.result(timeout=3)
                self.assertEqual(self.q(),claim.item)
            self.assertTrue(self.inbox.finish(claim))
