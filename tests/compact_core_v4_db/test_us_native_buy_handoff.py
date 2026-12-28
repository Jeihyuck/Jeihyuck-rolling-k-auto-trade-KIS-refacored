from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import unittest
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Scope,Lane
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.buy_decision_handoff import IsolatedBuyDecisionHandoff
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from tests.compact_core_v4.test_us_entry_advisory import build,PREP,THRESHOLDS
import test_buy_cash_gate as fixture

class NativeUSBuyHandoff(unittest.TestCase):
    setUp=fixture.BuyCashGateTest.setUp
    count=fixture.BuyCashGateTest.count
    def tearDown(self):
        if hasattr(self,"inbox"):self.inbox.metadata.drop_all(self.engine)
        fixture.BuyCashGateTest.tearDown(self)
    def make(self,n=38):
        self.us=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        with self.engine.begin() as c:
            c.execute(self.buy.cash.update().where(self.buy.cash.c.market=="US").values(spendable_micros=500_000_000))
        self.inbox=IsolatedDurableDecisionInbox(self.engine);self.handoff=IsolatedBuyDecisionHandoff(self.inbox,self.buy)
        self.inbox.metadata.create_all(self.engine);self.inbox.initialize(self.us,Lane.ENTRY,capacity=4,term=1)
        item,self.quote,self.now,_=build(self.us,n)
        self.assertEqual("QUEUED",self.inbox.offer(item))
        self.claim=self.inbox.claim_next(self.us,Lane.ENTRY,term=1)
    def reserve(self,**changes):
        args=dict(identity=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","newA","ENTRY",self.us.trading_date),attempt_id="a",client_order_key="a",qty=2,limit_price=self.quote.ask,fee_buffer=Decimal(1),currency="USD",writer_term=1,cash_snapshot_id="cash",custody_snapshot_id="snap",verified_fresh_cash=True,verified_entry_authorized=True,quote=self.quote,now=self.now,style="ENTRY_PULLBACK",prep=PREP,thresholds=THRESHOLDS,verified_quote_owner=True,max_quote_age=timedelta(seconds=15),policy_witness="fixture-policy")|changes
        return self.handoff.reserve_us_native_advisory(self.claim,**args).status
    def test_ready_price_and_restart_evidence(self):
        self.make()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve())
        self.engine.dispose()
        self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        self.inbox=IsolatedDurableDecisionInbox(self.engine);self.handoff=IsolatedBuyDecisionHandoff(self.inbox,self.buy)
        self.assertEqual("ALREADY_LINKED_NO_DISPATCH",self.reserve())
        self.assertEqual("ADVISORY_OUTCOME_CONFLICT",self.reserve(policy_witness="changed"))
        self.assertEqual("ADVISORY_OUTCOME_CONFLICT",self.reserve(quote=replace(self.quote,event=replace(self.quote.event,sequence=2))))
        self.assertEqual(1,self.count(self.buy.reserved))
        from trader.compact_core_v4.order_activity_review import inspect_attempt_activity
        activity=inspect_attempt_activity(self.g,self.buy,scope=self.us,attempt_ids=("a",))
        self.assertEqual(("RESERVED_ONLY",1,0,0),(activity.state,activity.buy.reserved,
            activity.buy.acknowledged,activity.sell.reserved))
    def test_native_policy_quote_and_noncent_limit_fail(self):
        self.make()
        for changes,expected in [
            (dict(verified_entry_authorized=False),"UNPROVEN_BUY_SCOPE_OR_INPUT"),
            (dict(style="VCP"),"US_NATIVE_ENTRY_NOT_READY"),
            (dict(quote=replace(self.quote,ask=None)),"US_NATIVE_ENTRY_EVIDENCE_UNPROVEN"),
            (dict(now=self.now+timedelta(seconds=16)),"US_NATIVE_ENTRY_EVIDENCE_UNPROVEN"),
            (dict(verified_quote_owner=False),"US_NATIVE_ENTRY_EVIDENCE_UNPROVEN"),
            (dict(quote=replace(self.quote,event=replace(self.quote.event,symbol="B"))),"US_NATIVE_ENTRY_EVIDENCE_UNPROVEN"),
            (dict(limit_price=self.quote.ask+Decimal(".005")),"US_NATIVE_ENTRY_PRICE_UNPROVEN"),
            (dict(limit_price=self.quote.ask+Decimal(1)),"US_NATIVE_ENTRY_PRICE_UNPROVEN")]:
            with self.subTest(changes=changes):self.assertEqual(expected,self.reserve(**changes))
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.actions))
