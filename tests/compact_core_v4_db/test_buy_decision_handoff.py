from datetime import datetime, timedelta, timezone
from decimal import Decimal
import unittest
from unittest.mock import patch
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Scope, Lane, EventKind, DecisionEvent, DecisionWorkset
from trader.compact_core_v4.completed_bars import CompletedBar, IncrementalBarWindow
from trader.compact_core_v4.decision_inputs import bind_completed_bar
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.buy_decision_handoff import IsolatedBuyDecisionHandoff
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
import test_buy_cash_gate as fixture


class BuyDecisionHandoffTest(unittest.TestCase):
    count = fixture.BuyCashGateTest.count
    def setUp(self):
        fixture.BuyCashGateTest.setUp(self)
        self.inbox = IsolatedDurableDecisionInbox(self.engine)
        self.handoff = IsolatedBuyDecisionHandoff(self.inbox, self.buy)
        self.inbox.metadata.drop_all(self.engine)
        self.inbox.metadata.create_all(self.engine)
        for market, hour in (("KR",0),("US",14)):
            scope = Scope(market,self.scope.account,self.scope.trading_date,self.scope.epoch)
            self.inbox.initialize(scope,Lane.ENTRY,capacity=4,term=1)
            at = datetime(2026,12,24,hour,30,tzinfo=timezone.utc)
            work = DecisionWorkset(scope,frozenset(),frozenset(),frozenset({"A"}),frozenset({"A"}))
            bars = IncrementalBarWindow(scope,"A","bars","g",session_open=at)
            for n in range(30):
                start = at + timedelta(minutes=n)
                event = DecisionEvent(scope,"A",EventKind.MINUTE_COMPLETED,"bars","g",n,start+timedelta(minutes=1),start+timedelta(minutes=1))
                bar = CompletedBar(event,start,Decimal(20),Decimal(21),Decimal(19),Decimal(20),15)
                bars.add(bar)
            item = bind_completed_bar(bar,bars.snapshot(),work)[0]
            self.assertEqual("QUEUED",self.inbox.offer(item))
            claim = self.inbox.claim_next(scope,Lane.ENTRY,term=1)
            if market=="KR": self.kr=claim
            else: self.us=claim
    def tearDown(self):
        self.inbox.metadata.drop_all(self.engine)
        fixture.BuyCashGateTest.tearDown(self)
    def reserve(self,claim=None,**changes):
        claim=claim or self.kr
        scope=claim.scope
        native=SemanticActionIdentity("practice",self.account,scope.market,scope.epoch,"PB1" if scope.market=="KR" else "US_STANDARD","newA","BUY_ENTRY:ENTRY" if scope.market=="KR" else "ENTRY",scope.trading_date)
        args=dict(identity=native,attempt_id="a-"+scope.market,client_order_key="key-"+scope.market,qty=3,limit_price=Decimal(20),fee_buffer=Decimal(1),currency="KRW" if scope.market=="KR" else "USD",writer_term=1,cash_snapshot_id="cash",custody_snapshot_id="snap",verified_fresh_cash=True,verified_entry_authorized=True)|changes
        return self.handoff.reserve_then_complete(claim,**args).status
    def test_kr_us_exact_restart_and_changed_parameters(self):
        for claim in (self.kr,self.us):
            self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
        self.engine.dispose()
        self.g=IsolatedReservationGateway(self.engine)
        self.buy=IsolatedBuyCashGate(self.g)
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.handoff=IsolatedBuyDecisionHandoff(self.inbox,self.buy)
        for claim in (self.kr,self.us):
            self.assertEqual("ALREADY_LINKED_NO_DISPATCH",self.reserve(claim))
            self.assertEqual("ADVISORY_OUTCOME_CONFLICT",self.reserve(claim,fee_buffer=Decimal(2)))
            self.assertIsNone(self.inbox.claim_next(claim.scope,Lane.ENTRY,term=1))
        self.assertEqual(2,self.count(self.buy.reserved))
        self.assertEqual(2,self.count(self.g.actions))
        self.assertEqual(2,self.count(self.handoff.outcomes))
    def test_cash_or_policy_rejection_keeps_minute_claim(self):
        self.assertEqual("INSUFFICIENT_UNRESERVED_CASH",self.reserve(qty=6))
        self.assertEqual("UNPROVEN_BUY_SCOPE_OR_INPUT",self.reserve(verified_entry_authorized=False))
        self.assertEqual(0,self.count(self.buy.reserved))
        self.assertTrue(self.inbox.finish(self.kr,retry=True))
        claim=self.inbox.claim_next(self.kr.scope,Lane.ENTRY,term=1)
        self.assertEqual(self.kr.item,claim.item)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
    def test_failure_after_cash_claim_rolls_back_entry_and_can_recover(self):
        orig=self.buy.reserve_initial_buy
        def fail(**kw):
            self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",orig(**kw).status)
            raise RuntimeError("synthetic interruption before advisory commit")
        with patch.object(self.buy,"reserve_initial_buy",side_effect=fail):
            with self.assertRaises(RuntimeError): self.reserve()
        self.assertEqual(0,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(self.g.actions))
        self.assertEqual(0,self.count(self.handoff.outcomes))
        self.assertTrue(self.inbox.takeover(self.kr.scope,Lane.ENTRY,prior_term=1,new_term=2,isolated_owner_stopped=True))
        self.assertEqual("ADVISORY_TERM_STALE",self.reserve())
        claim=self.inbox.claim_next(self.kr.scope,Lane.ENTRY,term=2)
        self.assertEqual(self.kr.item,claim.item)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim))
