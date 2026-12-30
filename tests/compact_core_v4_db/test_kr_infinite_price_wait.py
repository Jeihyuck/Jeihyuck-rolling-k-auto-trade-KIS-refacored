"""Exact KODEX joint WAIT and next native TP1, no real broker."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.kr_infinite_protection import cycle_witness_digest
from trader.compact_core_v4.kr_infinite_add import cash_witness_digest
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.kr.infinite.config import InfiniteConfig
from test_kr_session_gate import at,quote
import test_kr_infinite_add as fixture
import test_kr_infinite_protection as protection_fixture


class KRInfinitePriceWait(unittest.TestCase):
    setUp=fixture.KRInfiniteAdd.setUp
    tearDown=fixture.KRInfiniteAdd.tearDown
    connect=fixture.KRInfiniteAdd.connect
    restart=fixture.KRInfiniteAdd.restart
    fund=fixture.KRInfiniteAdd.fund
    witnesses=fixture.KRInfiniteAdd.witnesses
    quote_claim=fixture.KRInfiniteAdd.quote_claim
    reserve=fixture.KRInfiniteAdd.reserve
    count=fixture.KRInfiniteAdd.count
    decide=protection_fixture.KRInfiniteProtection.decide

    def state(self,claim):
        with self.engine.connect() as db:
            return db.execute(sa.select(self.rt._inbox.events.c.state,self.rt._inbox.events.c.no_order_reason)
                .where(self.rt._inbox.events.c.identity==claim.identity)).one()

    def test_price_wait_then_tp1_once(self):
        self.now=at(10);self.fund()
        w,c=self.witnesses(55000)
        old=self.quote_claim(55000,1)
        self.assertEqual("KR_INF_NATIVE_PRICE_WAIT_BOTH",self.reserve(old,w,c,"wait").status)
        self.assertEqual(("NO_ORDER","KR_INF_NATIVE_PRICE_WAIT_BOTH"),self.state(old))
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.buy.reserved))
        self.restart()
        self.assertEqual(("NO_ORDER","KR_INF_NATIVE_PRICE_WAIT_BOTH"),self.state(old))
        self.assertEqual(("DUPLICATE",),self.rt.offer_quote(quote(self.scope,"122630",self.now,55000,1)))
        self.now+=timedelta(seconds=1)
        sell,_=self.witnesses(58000)
        nxt=self.quote_claim(58000,2)
        out=self.decide(nxt,sell,"profit")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",33),(out.status,out.qty))
        t=FakeTransport("lost_ack")
        kw=dict(identity=out.identity,symbol="122630",attempt_id="profit",writer_term=1,
            custody_snapshot_id="snap",verified_fresh_quote=True)
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(self.rt.arm_infinite_sell(**kw),t,verified_fresh_quote=True))
        self.restart()
        self.assertIsNone(self.rt.arm_infinite_sell(**kw))
        self.assertEqual(["profit"],t.requests)

    def test_active_custody_conflict_or_stale_cash_never_retired(self):
        self.now=at(10);self.fund();w,c=self.witnesses(55000)
        claim=self.quote_claim(55000,1)
        with self.engine.begin() as db:
            db.execute(self.g.custody.update().where(self.g.custody.c.symbol=="122630").values(holding=79))
        self.assertEqual("KR_INF_ADD_NATIVE_WAIT",self.reserve(claim,w,c,"mismatch").status)
        self.assertEqual(("CLAIMED",None),self.state(claim))
        with self.engine.begin() as db:
            db.execute(self.g.custody.update().where(self.g.custody.c.symbol=="122630").values(holding=66))
            db.execute(self.buy.cash.update().values(snapshot_id="new-cash"))
        self.assertEqual("KR_INF_ADD_NATIVE_WAIT",self.reserve(claim,w,c,"stale-cash").status)
        self.assertEqual(("CLAIMED",None),self.state(claim))
        self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_real_buy_and_real_sell_are_not_retired_as_wait(self):
        self.now=at(10);self.fund();w,c=self.witnesses(52000)
        claim=self.quote_claim(52000,1)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim,w,c,"buy").status)
        self.assertEqual(("DONE",None),self.state(claim))
        self.now+=timedelta(seconds=1)
        w,c=self.witnesses(58000)
        nxt=self.quote_claim(58000,2)
        self.assertEqual("KR_INF_ADD_NATIVE_SELL_PARTIAL",self.reserve(nxt,w,c,"sell").status)
        self.assertEqual(("CLAIMED",None),self.state(nxt))
        self.assertEqual(1,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_prior_native_buy_with_unresolved_ack_never_retired_as_wait(self):
        from trader.execution_state import SemanticActionIdentity
        self.now=at(10);self.fund();w,c=self.witnesses(52000)
        a=self.quote_claim(52000,1)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(a,w,c,"buy").status)
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"KR_INFINITE","c3",
                                     "BUY:KR_INFINITE:UNIT:6",self.scope.trading_date)
        arm=dict(identity=ident,symbol="122630",attempt_id="buy",writer_term=1,custody_snapshot_id="snap",
            cash_snapshot_id="cash",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(self.rt.arm_infinite_add(**arm),fake,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.now+=timedelta(seconds=1)
        w,c=self.witnesses(55000);b=self.quote_claim(55000,2)
        self.assertEqual("KR_INF_ADD_NATIVE_WAIT",self.reserve(b,w,c,"hold").status)
        self.assertEqual(("CLAIMED",None),self.state(b))
        self.assertEqual(1,self.count(self.g.dispatch_journal));self.assertEqual(["buy"],fake.requests)
        self.assertIsNone(self.rt.arm_infinite_add(**arm))

    def test_competing_callbacks_retire_exact_claim_once(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier
        self.now=at(10);self.fund();w,c=self.witnesses(55000)
        claim=self.quote_claim(55000,1);barrier=Barrier(2)
        def call(i):
            barrier.wait(timeout=5)
            return self.reserve(claim,w,c,"competing-"+str(i)).status
        with ThreadPoolExecutor(max_workers=2) as pool:
            results=list(pool.map(call,(1,2)))
        self.assertCountEqual(["KR_INF_NATIVE_PRICE_WAIT_BOTH","KR_INF_ADD_NATIVE_WAIT"],results)
        self.assertEqual(("NO_ORDER","KR_INF_NATIVE_PRICE_WAIT_BOTH"),self.state(claim))
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_expired_or_pending_evidence_never_retires(self):
        self.now=at(10);self.fund();w,c=self.witnesses(55000)
        claim=self.quote_claim(55000,1)
        pending=replace(w,pending_sell=True);pending=replace(pending,source_digest=cycle_witness_digest(pending))
        self.assertEqual("KR_INF_ADD_NATIVE_CYCLE_UNPROVEN",self.reserve(claim,pending,c,"pending").status)
        self.assertEqual(("CLAIMED",None),self.state(claim))
        self.now+=timedelta(seconds=11)
        self.assertEqual("KR_INF_ADD_QUOTE_UNPROVEN",self.reserve(claim,w,c,"stale").status)
        self.assertEqual(("CLAIMED",None),self.state(claim))
        self.assertEqual(0,self.count(self.g.dispatch_journal))


class KRInfiniteNativePriceWait(unittest.TestCase):
    from test_native_quote_runtime_bridge import BridgeFixture
    wire_start=BridgeFixture.wire_start
    wire_end=BridgeFixture.wire_end
    receive=BridgeFixture.receive
    connect=fixture.KRInfiniteAdd.connect
    fund=fixture.KRInfiniteAdd.fund
    witnesses=fixture.KRInfiniteAdd.witnesses
    reserve=fixture.KRInfiniteAdd.reserve
    count=fixture.KRInfiniteAdd.count
    state=KRInfinitePriceWait.state
    decide=protection_fixture.KRInfiniteProtection.decide

    def setUp(self):
        fixture.KRInfiniteAdd.setUp(self)
        self.now=at(10,0,1);self.fund()

    def tearDown(self):
        self.wire_end()
        fixture.KRInfiniteAdd.tearDown(self)

    def native_claim(self,price):
        from test_native_quote_runtime_bridge import kr_trade
        self.assertEqual(1,self.receive(kr_trade("122630",str(price))).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one("122630"))
        outcome=self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1)
        self.assertEqual("CLAIMED",outcome.status)
        return outcome.claim

    def test_native_socket_wait_then_new_protection(self):
        from trader.compact_core_v4.native_ws_ingress import NativeSubscription
        self.wire_start(self.rt,[NativeSubscription("122630")])
        w,c=self.witnesses(55000);a=self.native_claim(55000)
        self.assertEqual("KR_INF_NATIVE_PRICE_WAIT_BOTH",self.reserve(a,w,c,"wait").status)
        self.assertEqual(("NO_ORDER","KR_INF_NATIVE_PRICE_WAIT_BOTH"),self.state(a))
        self.now+=timedelta(seconds=1)
        w,c=self.witnesses(58000)
        b=self.native_claim(58000)
        out=self.decide(b,w,"tp")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",33),(out.status,out.qty))
        kw=dict(identity=out.identity,symbol="122630",attempt_id="tp",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
        f=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(self.rt.arm_infinite_sell(**kw),f,verified_fresh_quote=True))
        self.assertIsNone(self.rt.arm_infinite_sell(**kw))
        self.assertEqual(["tp"],f.requests)

    def test_generation_loss_during_retirement_rolls_back(self):
        from trader.compact_core_v4.native_ws_ingress import NativeSubscription
        self.wire_start(self.rt,[NativeSubscription("122630")])
        w,c=self.witnesses(55000);claim=self.native_claim(55000)
        def after_update(conn,cursor,statement,params,context,executemany):
            if statement.lstrip().upper().startswith("UPDATE") and self.rt._inbox.events.name in statement:
                self.s.gate.quarantine(self.s.owner)
        sa.event.listen(self.engine,"after_cursor_execute",after_update)
        try:
            self.assertEqual("KR_INF_ADD_NATIVE_WAIT",self.reserve(claim,w,c,"stale").status)
        finally:
            sa.event.remove(self.engine,"after_cursor_execute",after_update)
        self.assertEqual(("CLAIMED",None),self.state(claim))
        self.assertEqual(0,self.count(self.g.dispatch_journal))
