"""Native KR timing evidence reaches scratch BUY reservation, not dispatch."""
from dataclasses import replace
from datetime import date,datetime,timedelta,timezone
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
    def make(self,n=38,symbol="A",*,late=False):
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        gate=None
        if late:
            from test_kr_session_gate import window
            from trader.compact_core_v4.kr_session_gate import IsolatedKRSessionGate
            self.scope=replace(self.scope,trading_date=date(2027,1,4))
            gate=IsolatedKRSessionGate(window(self.scope),lambda:self.now)
        self.handoff=IsolatedBuyDecisionHandoff(self.inbox,self.buy,kr_session_gate=gate)
        self.inbox.metadata.create_all(self.engine)
        self.inbox.initialize(self.scope,Lane.ENTRY,capacity=4,term=1)
        at=datetime(2027,1,4,1,tzinfo=timezone.utc) if late else datetime(2026,12,24,0,tzinfo=timezone.utc)
        source="KIS_FHKST03010200"
        w=IncrementalBarWindow(self.scope,symbol,source,"g",session_open=at)
        for i in range(n):
            start=at+timedelta(minutes=i);end=start+timedelta(minutes=1)
            px=Decimal(40 if i<30 else 20+i%8)
            row=dict(timestamp=start.isoformat(),open=str(px),high=str(px+Decimal(".1")),low=str(px-1),close=str(px),volume=100 if i<30 else 180)
            bar=adapt_verified_bar(row,scope=self.scope,symbol=symbol,source=source,generation="g",local_sequence=i,observed_at=end,session_open=at,session_close=at+timedelta(minutes=330 if late else 390),verified_native_scope=True)
            self.assertEqual("ADDED",w.add(bar))
        self.now=end
        e=DecisionEvent(self.scope,symbol,EventKind.QUOTE,"fake-ws","q",1,end,end)
        self.quote=QuoteSnapshot(e,px,px-1,px)
        work=DecisionWorkset(self.scope,frozenset(),frozenset(),frozenset({symbol}),frozenset({symbol}))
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
    def test_official_late_open_reservation_waits_for_opening_window(self):
        self.make(20,late=True)
        self.assertEqual("KR_NATIVE_ENTRY_NOT_READY",self.reserve())
        self.assertEqual(0,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(self.g.actions))

    def test_official_late_open_ready_uses_true_opening_proof(self):
        self.make(38,late=True)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve())
        self.assertEqual("ALREADY_LINKED_NO_DISPATCH",self.reserve())
        self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_bad_quote_scope_price_freshness_and_authority(self):
        self.make()
        for changes in (dict(quote=replace(self.quote,event=replace(self.quote.event,symbol="B"))),dict(quote=replace(self.quote,bid=None)),dict(now=self.now+timedelta(seconds=4)),dict(verified_quote_owner=False),dict(limit_price=self.quote.ask+1),dict(policy_witness="")):
            with self.subTest(changes=changes):
                self.assertEqual("KR_NATIVE_ENTRY_EVIDENCE_UNPROVEN",self.reserve(**changes))
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.actions))

    def make_ws(self):
        from trader.compact_core_v4.native_ws_ingress import NativeWSIngress,NativeSubscription
        from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSOwner,WSPhase
        from tests.compact_core_v4.test_native_ws_ingress import ack
        from tests.compact_core_v4.test_kr_ws_volume import DailyFixture
        self.make(symbol="005930")
        with self.engine.begin() as c:
            c.execute(self.g.custody.update().where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="A").values(symbol="005930"))
            c.execute(self.g.binding.update().where(self.g.binding.c.market=="KR",self.g.binding.c.symbol=="A").values(symbol="005930"))
        self.ws_gate=ScopedWSOwner()
        self.ws_owner=WSOwner(self.scope,"fixture","ws1",1)
        self.assertTrue(self.ws_gate.acquire(self.ws_owner,phase=WSPhase.TRADE_AM,
                  subscriber_enabled=True,native_network_allowed=True,verified_owner=True))
        self.ws_ingress=NativeWSIngress(self.ws_gate,self.ws_owner,[NativeSubscription("005930")])
        self.ws_ingress.record_sent(self.ws_owner,"H0STCNT0","005930")
        self.ws_ingress.ingest(self.ws_owner,ack("H0STCNT0","005930"),received_at=self.now)
        self.daily=DailyFixture([dict(date=self.scope.trading_date-timedelta(days=i),volume=10000+i) for i in range(1,51)])
        self.ws_trade()

    def ws_trade(self,*,volume="12345",vwap="19",bid="24",ask="25"):
        from tests.compact_core_v4.test_native_ws_ingress import kr_trade
        fields=kr_trade().split("^")
        from zoneinfo import ZoneInfo
        fields[1]=self.now.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S")
        fields[2]=ask;fields[6]=vwap;fields[10]=ask;fields[11]=bid;fields[13]=volume
        q,=self.ws_ingress.ingest(self.ws_owner,"0|H0STCNT0|1|"+"^".join(fields),received_at=self.now).quotes
        return q

    def reserve_ws(self,**changes):
        identity=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"PB1","newA","BUY_ENTRY:ENTRY",self.scope.trading_date)
        args=dict(identity=identity,attempt_id="a",client_order_key="key-a",qty=2,limit_price=Decimal(25),
              fee_buffer=Decimal(1),currency="KRW",writer_term=1,cash_snapshot_id="cash",
              custody_snapshot_id="snap",verified_fresh_cash=True,verified_entry_authorized=True,
              gate=self.ws_gate,bars=self.daily,now=self.now,style="ENTRY_PULLBACK",
              daily_source="fixture-native-prior",verified_daily_source=True,pivot=40.0,
              trigger_ok=True,setup_ok=True,max_quote_age=timedelta(seconds=3),policy_witness="fixture-policy-v1")|changes
        return self.handoff.reserve_kr_ws_verified_advisory(self.claim,**args).status

    def test_ws_native_source_to_reservation_and_restart(self):
        self.make_ws()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_ws())
        self.engine.dispose()
        self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        self.inbox=IsolatedDurableDecisionInbox(self.engine);self.handoff=IsolatedBuyDecisionHandoff(self.inbox,self.buy)
        self.assertEqual("ALREADY_LINKED_NO_DISPATCH",self.reserve_ws())
        self.ws_trade(volume="12346")
        self.assertEqual("ADVISORY_OUTCOME_CONFLICT",self.reserve_ws())
        self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual(1,self.count(self.g.actions))

    def test_ws_volume_book_and_vwap_gaps_do_not_reserve(self):
        self.make_ws()
        for params in (dict(volume="0"),dict(vwap="0"),dict(bid="0")):
            with self.subTest(params=params):
                self.ws_trade(**params)
                self.assertEqual("KR_WS_NATIVE_PROOF_UNPROVEN",self.reserve_ws())
        self.ws_trade()
        self.assertEqual("KR_WS_VOLUME_PROOF_NOT_VERIFIED",self.reserve_ws(previous_cumulative=13000))
        self.assertEqual("KR_WS_NATIVE_PROOF_UNPROVEN",self.reserve_ws(now=self.now+timedelta(seconds=4)))
        self.assertEqual("KR_WS_NATIVE_PROOF_UNPROVEN",self.reserve_ws(verified_daily_source=False))
        self.assertEqual("KR_WS_NATIVE_PROOF_UNPROVEN",self.reserve_ws(vwap=19.0))
        self.assertEqual("KR_NATIVE_ENTRY_EVIDENCE_UNPROVEN",self.reserve_ws(limit_price=Decimal(26)))
        self.assertEqual("UNPROVEN_BUY_SCOPE_OR_INPUT",self.reserve_ws(verified_entry_authorized=False))
        self.assertEqual("KR_NATIVE_ENTRY_NOT_READY",self.reserve_ws(setup_ok=False))
        self.assertEqual(0,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(self.g.actions))

    def test_ws_legacy_route_cannot_bypass_and_retired_generation_cannot_buy(self):
        self.make_ws()
        q=self.ws_trade()
        self.assertEqual("KR_WS_NATIVE_PROOF_REQUIRED",self.reserve(quote=q,limit_price=q.ask))
        self.assertTrue(self.ws_gate.retire(self.ws_owner,verified_disconnect=True))
        self.assertEqual("KR_WS_NATIVE_PROOF_UNPROVEN",self.reserve_ws())
        self.assertEqual(0,self.count(self.buy.reserved))
