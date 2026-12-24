"""Native KR timing evidence reaches scratch BUY reservation, not dispatch."""
from dataclasses import replace
from datetime import datetime,timedelta,timezone
from decimal import Decimal
import unittest
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import DecisionEvent,DecisionWorkset,EventKind,Lane
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.completed_bars import IncrementalBarWindow
from trader.compact_core_v4.decision_inputs import bind_completed_bar
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.buy_decision_handoff import IsolatedBuyDecisionHandoff
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
import test_buy_cash_gate as fixture

class NativeKRBuyHandoff(unittest.TestCase):
    setUp=fixture.BuyCashGateTest.setUp
    count=fixture.BuyCashGateTest.count
    def tearDown(self):
        if hasattr(self,"inbox"): self.inbox.metadata.drop_all(self.engine)
        fixture.BuyCashGateTest.tearDown(self)
    def make(self,n=38):
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.handoff=IsolatedBuyDecisionHandoff(self.inbox,self.buy)
        self.inbox.metadata.create_all(self.engine)
        self.inbox.initialize(self.scope,Lane.ENTRY,capacity=4,term=1)
        at=datetime(2026,12,24,0,tzinfo=timezone.utc)
        source="KIS_FHKST03010200"
        w=IncrementalBarWindow(self.scope,"A",source,"g",session_open=at)
        for i in range(n):
            start=at+timedelta(minutes=i);end=start+timedelta(minutes=1)
            px=Decimal(40 if i<30 else 20+i%8)
            row=dict(timestamp=start.isoformat(),open=str(px),high=str(px+Decimal(".1")),low=str(px-1),close=str(px),volume=100 if i<30 else 180)
            bar=adapt_verified_bar(row,scope=self.scope,symbol="A",source=source,generation="g",local_sequence=i,observed_at=end,session_open=at,session_close=at+timedelta(minutes=390),verified_native_scope=True)
            self.assertEqual("ADDED",w.add(bar))
        self.now=end
        e=DecisionEvent(self.scope,"A",EventKind.QUOTE,"fake-ws","q",1,end,end)
        self.quote=QuoteSnapshot(e,px,px-1,px)
        work=DecisionWorkset(self.scope,frozenset(),frozenset(),frozenset({"A"}),frozenset({"A"}))
        self.assertEqual("QUEUED",self.inbox.offer(bind_completed_bar(bar,w.snapshot(),work)[0]))
        self.claim=self.inbox.claim_next(self.scope,Lane.ENTRY,term=1)
    def reserve(self,**changes):
        identity=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"PB1","newA","BUY_ENTRY:ENTRY",self.scope.trading_date)
        args=dict(identity=identity,attempt_id="a",client_order_key="key-a",qty=2,limit_price=self.quote.ask,fee_buffer=Decimal(1),currency="KRW",writer_term=1,cash_snapshot_id="cash",custody_snapshot_id="snap",verified_fresh_cash=True,verified_entry_authorized=True,quote=self.quote,now=self.now,style="ENTRY_PULLBACK",vwap=19.0,vwap_verified=True,pivot=40.0,trigger_ok=True,setup_ok=True,verified_quote_owner=True,max_quote_age=timedelta(seconds=3),policy_witness="fixture-policy-v1")|changes
        return self.handoff.reserve_kr_native_advisory(self.claim,**args).status
    def test_ready_native_and_exact_restart(self):
        self.make()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve())
        self.engine.dispose()
        self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        self.inbox=IsolatedDurableDecisionInbox(self.engine);self.handoff=IsolatedBuyDecisionHandoff(self.inbox,self.buy)
        self.assertEqual("ALREADY_LINKED_NO_DISPATCH",self.reserve())
        self.assertEqual("ADVISORY_OUTCOME_CONFLICT",self.reserve(policy_witness="changed-policy"))
        self.assertEqual("ADVISORY_OUTCOME_CONFLICT",self.reserve(quote=replace(self.quote,event=replace(self.quote.event,sequence=2))))
        self.assertEqual(1,self.count(self.buy.reserved))
    def test_native_wait_and_existing_policy_block(self):
        self.make()
        self.assertEqual("KR_NATIVE_ENTRY_NOT_READY",self.reserve(setup_ok=False))
        self.assertEqual("UNPROVEN_BUY_SCOPE_OR_INPUT",self.reserve(verified_entry_authorized=False))
        self.assertEqual("KR_NATIVE_ENTRY_NOT_READY",self.reserve(style="ENTRY_BREAKOUT",trigger_ok=False))
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.actions))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve())
    def test_opening_wait(self):
        self.make(20)
        self.assertEqual("KR_NATIVE_ENTRY_NOT_READY",self.reserve())
        self.assertEqual(0,self.count(self.buy.reserved))
    def test_bad_quote_scope_price_freshness_and_authority(self):
        self.make()
        for changes in (dict(quote=replace(self.quote,event=replace(self.quote.event,symbol="B"))),dict(quote=replace(self.quote,bid=None)),dict(now=self.now+timedelta(seconds=4)),dict(verified_quote_owner=False),dict(limit_price=self.quote.ask+1),dict(policy_witness="")):
            with self.subTest(changes=changes):
                self.assertEqual("KR_NATIVE_ENTRY_EVIDENCE_UNPROVEN",self.reserve(**changes))
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.actions))
