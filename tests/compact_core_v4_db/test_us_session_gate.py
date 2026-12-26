"""12/24 early-close replay against exact native calendar and real isolated fences."""
from datetime import date, datetime, timedelta
from decimal import Decimal
from unittest.mock import patch
from zoneinfo import ZoneInfo
import unittest

import sqlalchemy as sa
from trader.compact_core_v4.us_session_gate import USSessionWindow, IsolatedUSSessionGate
from trader.compact_core_v4.decision_events import Scope, Lane, EventKind, DecisionEvent, DecisionWorkset
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.completed_bars import CompletedBar, IncrementalBarWindow
from trader.compact_core_v4.decision_inputs import bind_completed_bar
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.decision_reservation_handoff import IsolatedDecisionReservationHandoff
from trader.compact_core_v4.preio_fence import IsolatedPreIOFence, FakeTransport
from trader.compact_core_v4.buy_preio_fence import IsolatedBuyPreIOFence
import test_reservation_gateway as reservation_fixture
import test_buy_preio_fence as buy_fixture
from trader.us import market_calendar

NY = ZoneInfo("America/New_York")

def at(hour, minute, second=0, day=date(2026,12,24)):
    return datetime.combine(day,datetime.min.time(),NY).replace(hour=hour,minute=minute,second=second)

def plan(scope, owner="am", *, cutoff=None, cap=None):
    d=scope.trading_date
    # Native built-in 2026 calendar dates are the fixture; CI intentionally
    # has no YAML dependency. Fail-closed behavior is tested separately.
    with patch.object(market_calendar,"us_calendar_load_error",return_value=None):
        return USSessionWindow(scope,owner,cutoff or at(12,20,day=d),cap or at(16,0,day=d))

class WindowContract(unittest.TestCase):
    def test_original_gap_summer_normal_and_early_close(self):
        for d in (date(2026,12,24),date(2026,11,27),date(2026,7,1),date(2026,12,23)):
            s=Scope("US","fixture",d,"e")
            w=plan(s);self.assertEqual(at(13,0,day=d),w.hard_end)
            self.assertTrue(w.allows(s,Lane.ENTRY,at(12,19,59,day=d)))
            for h,m in ((12,20),(12,22),(12,30),(12,55),(12,59)):
                self.assertTrue(w.allows(s,Lane.PB1_PROTECTION,at(h,m,day=d)))
                self.assertTrue(w.allows(s,Lane.INFINITE_PROTECTION,at(h,m,day=d)))
                self.assertFalse(w.allows(s,Lane.ENTRY,at(h,m,day=d)))
            self.assertFalse(w.allows(s,Lane.PB1_PROTECTION,at(12,59,45,day=d)))
            self.assertFalse(w.allows(s,Lane.PB1_PROTECTION,at(13,0,day=d)))
            if d in (date(2026,12,24),date(2026,11,27)):
                with self.assertRaises(ValueError):plan(s,"afternoon",cutoff=at(15,40,day=d))
            else:
                pm=plan(s,"afternoon",cutoff=at(15,40,day=d))
                self.assertTrue(pm.allows(s,Lane.PB1_PROTECTION,at(13,0,day=d)))
                self.assertFalse(w.allows(s,Lane.PB1_PROTECTION,at(13,0,day=d)))
                self.assertFalse(pm.allows(s,Lane.ENTRY,at(15,40,day=d)))
    def test_explicit_cap_unknown_calendar_and_wrong_scope(self):
        s=Scope("US","fixture",date(2026,12,24),"e")
        w=plan(s,cap=at(12,25))
        self.assertTrue(w.allows(s,Lane.PB1_PROTECTION,at(12,24)))
        self.assertFalse(w.allows(s,Lane.PB1_PROTECTION,at(12,30)))
        self.assertFalse(w.allows(Scope("US","different",s.trading_date,"e"),Lane.PB1_PROTECTION,at(12,24)))
        with patch.object(market_calendar,"us_calendar_load_error",return_value="UNVERIFIED"):
            with self.assertRaises(ValueError):USSessionWindow(s,"am",at(12,20),at(13,0))
        for d in (date(2026,12,25),date(2026,12,26),date(2099,1,1)):
            with self.assertRaises(ValueError):plan(Scope("US","fixture",d,"e"))

class ProtectiveTailReplay(unittest.TestCase):
    setUp=reservation_fixture.ReservationGatewayContract.setUp
    identity=reservation_fixture.ReservationGatewayContract.identity
    reserve=reservation_fixture.ReservationGatewayContract.reserve
    count=reservation_fixture.ReservationGatewayContract.count
    def tearDown(self):
        if hasattr(self,"inbox"):self.inbox.metadata.drop_all(self.engine)
        reservation_fixture.ReservationGatewayContract.tearDown(self)
    def gate(self, now):
        self.us=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        self.now=now
        return IsolatedUSSessionGate(plan(self.us),lambda:self.now)
    def work(self):
        return DecisionWorkset(self.us,frozenset({"B"}),frozenset({"A"}),frozenset({"C"}),frozenset({"C"}))
    def quote(self,symbol,when):
        e=DecisionEvent(self.us,symbol,EventKind.QUOTE,"ws","g1",1,when,when)
        return QuoteSnapshot(e,Decimal("53.25"),Decimal("53.24"),Decimal("53.26"))
    def test_actual_dual_lane_ingress_reservation_single_writer_and_restart(self):
        gate=self.gate(at(12,55));w=self.work()
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        handoff=IsolatedDecisionReservationHandoff(self.inbox,self.g)
        self.inbox.metadata.drop_all(self.engine);self.inbox.metadata.create_all(self.engine)
        for lane in Lane:self.inbox.initialize(self.us,lane,term=1,capacity=4)
        e=DecisionEvent(self.us,"C",EventKind.MINUTE_COMPLETED,"bars","g1",1,self.now,self.now)
        b=CompletedBar(e,self.now-timedelta(minutes=1),Decimal(100),Decimal(101),Decimal(99),Decimal(100),10)
        bw=IncrementalBarWindow(self.us,"C","bars","g1",session_open=b.start);bw.add(b)
        self.assertEqual(1,len(bind_completed_bar(b,bw.snapshot(),w)))  # legacy ungated ingress
        self.assertEqual((),gate.bar(b,bw.snapshot(),w))
        with self.engine.begin() as c:
            c.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,owner="US_STANDARD",lifecycle="us-life",symbol="B"))
        f=IsolatedPreIOFence(self.g,us_session_gate=gate);t=FakeTransport()
        for symbol,lane,owner,life,action in (("A",Lane.INFINITE_PROTECTION,"TQQQ_INFINITE","life4","TAKE_PROFIT_TQQQ_INFINITE"),
                                             ("B",Lane.PB1_PROTECTION,"US_STANDARD","us-life","SELL:TP1")):
            self.assertEqual("QUEUED",self.inbox.offer(gate.quote(self.quote(symbol,self.now),w)[0]))
            claim=self.inbox.claim_next(self.us,lane,term=1)
            ident=self.identity(owner,life,action,scope=self.us)
            args=dict(identity=ident,attempt_id=symbol,client_order_key="key-"+symbol,qty=5,writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True)
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",handoff.reserve_then_complete(claim,**args).status)
            p=f.arm(scope=self.us,identity=ident,symbol=symbol,attempt_id=symbol,writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
            self.assertIsNotNone(p)
            self.assertEqual("FAKE_ACK_OBSERVED",f.dispatch_fake(p,t,verified_fresh_quote=True))
            new=IsolatedPreIOFence(self.g,us_session_gate=gate)
            self.assertEqual("PERMIT_INVALID_OR_SPENT",new.dispatch_fake(p,t,verified_fresh_quote=True))
        self.assertEqual(["A","B"],t.requests)
        self.assertIsNone(self.inbox.claim_next(self.us,Lane.ENTRY,term=1))
        self.now=at(13,0);self.assertEqual((),gate.quote(self.quote("A",at(12,59)),w))

    def test_db_delay_crosses_close_and_no_send_or_rearm(self):
        gate=self.gate(at(12,55));ident=self.identity(scope=self.us)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("a",scope=self.us,ident=ident))
        f=IsolatedPreIOFence(self.g,us_session_gate=gate);args=dict(scope=self.us,identity=ident,symbol="A",attempt_id="a",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
        p=f.arm(**args);self.assertIsNotNone(p)
        t=FakeTransport()
        original=f._check
        def delay(*args):
            result=original(*args);self.now=at(13,0);return result
        with patch.object(f,"_check",side_effect=delay):
            self.assertEqual("FINAL_US_SESSION_FENCED",f.dispatch_fake(p,t,verified_fresh_quote=True))
        self.assertEqual([],t.requests)
        self.assertIsNone(IsolatedPreIOFence(self.g,us_session_gate=gate).arm(**args))
        with self.engine.connect() as c:self.assertEqual("POSSIBLE_SEND",c.execute(sa.select(self.g.dispatch_journal.c.status)).scalar_one())

    def test_stale_quote_and_old_epoch_not_promoted(self):
        gate=self.gate(at(12,55));w=self.work()
        self.assertFalse(gate.quote(self.quote("A",at(9,29)),w))
        self.assertFalse(gate.quote(self.quote("A",at(12,56)),w))
        # The gate only checks session provenance; fresh-price proof remains
        # a separate required condition in the actual transport fence.
        ident=self.identity(scope=self.us)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("a",scope=self.us,ident=ident))
        f=IsolatedPreIOFence(self.g,us_session_gate=gate)
        self.assertIsNone(f.arm(scope=self.us,identity=ident,symbol="A",attempt_id="a",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=False))

class BuyTailFence(unittest.TestCase):
    setUp=buy_fixture.BuyPreIOFenceTest.setUp
    tearDown=buy_fixture.BuyPreIOFenceTest.tearDown
    reserve_buy=buy_fixture.BuyPreIOFenceTest.reserve_buy
    count=buy_fixture.BuyPreIOFenceTest.count
    arm=buy_fixture.BuyPreIOFenceTest.arm
    dispatch=buy_fixture.BuyPreIOFenceTest.dispatch
    def test_entry_permit_crossing_original_cutoff_cannot_send(self):
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy(market="US"))
        s=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        self.now=at(12,19,59)
        gate=IsolatedUSSessionGate(plan(s),lambda:self.now)
        f=IsolatedBuyPreIOFence(self.buy,us_session_gate=gate);p=self.arm(f,"US");self.assertIsNotNone(p)
        self.now=at(12,20);t=FakeTransport()
        self.assertEqual("FINAL_US_SESSION_FENCED",self.dispatch(f,p,t))
        self.assertEqual([],t.requests)
        self.assertIsNone(self.arm(IsolatedBuyPreIOFence(self.buy,us_session_gate=gate),"US"))
