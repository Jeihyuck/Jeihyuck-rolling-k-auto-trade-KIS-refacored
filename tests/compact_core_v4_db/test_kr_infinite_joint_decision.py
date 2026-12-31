"""KODEX same-claim SELL-before-BUY handoff; isolated native wire and fake only."""
from dataclasses import replace
from datetime import timedelta
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.kr_infinite_protection import cycle_witness_digest
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.execution_state import SemanticActionIdentity
from test_kr_session_gate import at,quote,window
import test_kr_infinite_add as add_fixture
import test_kr_infinite_protection as protection_fixture
import test_native_quote_runtime_bridge as wire_fixture


class KRInfiniteJointDecision(unittest.TestCase):
    setUp=add_fixture.KRInfiniteAdd.setUp
    tearDown=add_fixture.KRInfiniteAdd.tearDown
    connect=add_fixture.KRInfiniteAdd.connect
    restart=add_fixture.KRInfiniteAdd.restart
    fund=add_fixture.KRInfiniteAdd.fund
    witnesses=add_fixture.KRInfiniteAdd.witnesses
    quote_claim=add_fixture.KRInfiniteAdd.quote_claim
    reserve=add_fixture.KRInfiniteAdd.reserve
    count=add_fixture.KRInfiniteAdd.count
    decide=protection_fixture.KRInfiniteProtection.decide

    def state(self,claim):
        with self.engine.connect() as db:return db.execute(sa.select(self.rt._inbox.events.c.state,self.rt._inbox.events.c.no_order_reason)
            .where(self.rt._inbox.events.c.identity==claim.identity)).one()

    def buy_arm(self,attempt):
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"KR_INFINITE","c3",
            "BUY:KR_INFINITE:UNIT:6",self.scope.trading_date)
        return dict(identity=ident,symbol="122630",attempt_id=attempt,writer_term=1,custody_snapshot_id="snap",
            cash_snapshot_id="cash",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)

    def test_file_restart_same_protection_claim_reserves_add_once(self):
        self.now=at(10);self.fund();w,c=self.witnesses(52000)
        a=self.quote_claim(52000,1)
        self.assertEqual("KR_INF_NATIVE_ADD_EVALUATION_REQUIRED",self.decide(a,w,"sell-check").status)
        self.assertEqual(("CLAIMED",None),self.state(a))
        self.restart()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(a,w,c,"add").status)
        self.assertEqual(("DONE",None),self.state(a))
        self.assertEqual(1,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.reservations))
        self.assertEqual("KR_ADVISORY_CLAIM_STALE",self.decide(a,w,"late-check").status)
        arm=self.buy_arm("add");f=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(self.rt.arm_infinite_add(**arm),f,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.restart();self.assertIsNone(self.rt.arm_infinite_add(**arm))
        self.assertEqual(["add"],f.requests);self.assertEqual(1,self.count(self.g.dispatch_journal))

    def test_joint_price_wait_retires_then_next_tp(self):
        self.now=at(10);self.fund();w,c=self.witnesses(55000)
        a=self.quote_claim(55000,1)
        self.assertEqual("KR_INF_NATIVE_ADD_EVALUATION_REQUIRED",self.decide(a,w,"sell-check").status)
        self.assertEqual(("CLAIMED",None),self.state(a))
        self.assertEqual("KR_INF_NATIVE_PRICE_WAIT_BOTH",self.reserve(a,w,c,"wait").status)
        self.assertEqual(("NO_ORDER","KR_INF_NATIVE_PRICE_WAIT_BOTH"),self.state(a))
        self.now+=timedelta(seconds=1);w,c=self.witnesses(58000);b=self.quote_claim(58000,2)
        out=self.decide(b,w,"tp")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",33),(out.status,out.qty))
        self.assertEqual("KR_INF_ADD_NATIVE_SELL_PARTIAL",self.reserve(b,w,c,"wrong-buy").status)
        self.assertEqual(0,self.count(self.buy.reserved))
        f=FakeTransport("lost_ack");kw=dict(identity=out.identity,symbol="122630",attempt_id="tp",
            writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(self.rt.arm_infinite_sell(**kw),f,verified_fresh_quote=True))
        self.restart();self.assertIsNone(self.rt.arm_infinite_sell(**kw));self.assertEqual(["tp"],f.requests)

    def test_closed_or_entry_disabled_preserves_sell_only(self):
        self.now=at(12,57);self.fund();w,c=self.witnesses(52000)
        a=self.quote_claim(52000,1)
        self.assertEqual("KR_INF_NATIVE_PROTECTION_NOT_TRIGGERED",self.decide(a,w,"closed").status)
        self.assertEqual(("NO_ORDER","KR_INF_NATIVE_PROTECTION_NOT_TRIGGERED"),self.state(a))
        self.assertEqual("KR_INF_ADD_SESSION_FENCED",self.reserve(a,w,c,"closed-buy").status)
        self.now=at(13,1)
        self.rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,
            protection_window=window(self.scope,"protection_day"),entry_window=None,
            workset=self.work,clock=lambda:self.now,writer_term=1)
        w,c=self.witnesses(52000);b=self.quote_claim(52000,2)
        self.assertEqual("KR_INF_NATIVE_PROTECTION_NOT_TRIGGERED",self.decide(b,w,"disabled").status)
        self.assertEqual(("NO_ORDER","KR_INF_NATIVE_PROTECTION_NOT_TRIGGERED"),self.state(b))
        self.assertEqual("KR_INF_ADD_SESSION_FENCED",self.reserve(b,w,c,"disabled-buy").status)
        self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_pending_or_malformed_does_not_grant_add(self):
        self.now=at(10);self.fund();w,c=self.witnesses(52000)
        pending=replace(w,pending_sell=True);pending=replace(pending,source_digest=cycle_witness_digest(pending))
        a=self.quote_claim(52000,1)
        self.assertEqual("KR_INF_NATIVE_ORDER_PENDING",self.decide(a,pending,"pending").status)
        self.assertEqual("KR_INF_ADD_NATIVE_CYCLE_UNPROVEN",self.reserve(a,pending,c,"pending-buy").status)
        self.now+=timedelta(seconds=1);w,c=self.witnesses(52000)
        b=self.quote_claim(52000,2)
        self.assertEqual("KR_INF_NATIVE_PROOF_UNPROVEN",self.decide(b,replace(w,source_digest="invalid"),"bad").status)
        self.assertEqual("KR_INF_ADD_NATIVE_PROOF_UNPROVEN",self.reserve(b,replace(w,source_digest="invalid"),c,"bad-buy").status)
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.reservations))
        self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_entry_cutoff_during_retention_forbids_add_and_rechecks_sell_only(self):
        self.now=at(12,54,59);self.fund();w,c=self.witnesses(52000);a=self.quote_claim(52000,1)
        def advance_after_exact_read(conn,cursor,statement,params,context,executemany):
            sql=statement.lower().lstrip()
            if sql.startswith("select "+self.rt._inbox.events.name+".identity") and ".token" in sql:
                self.now=at(12,55)
        sa.event.listen(self.engine,"after_cursor_execute",advance_after_exact_read)
        try:self.assertEqual("KR_INF_ADD_SESSION_FENCED",self.decide(a,w,"cutoff").status)
        finally:sa.event.remove(self.engine,"after_cursor_execute",advance_after_exact_read)
        self.assertEqual(("CLAIMED",None),self.state(a))
        self.assertEqual("KR_INF_ADD_SESSION_FENCED",self.reserve(a,w,c,"cutoff-buy").status)
        self.assertEqual("KR_INF_NATIVE_PROTECTION_NOT_TRIGGERED",self.decide(a,w,"sell-only").status)
        self.assertEqual(("NO_ORDER","KR_INF_NATIVE_PROTECTION_NOT_TRIGGERED"),self.state(a))
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_previous_native_buy_lost_ack_cannot_repeat_after_no_sell(self):
        self.now=at(10);self.fund();w,c=self.witnesses(52000);a=self.quote_claim(52000,1)
        self.assertEqual("KR_INF_NATIVE_ADD_EVALUATION_REQUIRED",self.decide(a,w,"check").status)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(a,w,c,"add").status)
        arm=self.buy_arm("add");f=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(self.rt.arm_infinite_add(**arm),f,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.now+=timedelta(seconds=1);w,c=self.witnesses(52000);b=self.quote_claim(52000,2)
        self.assertEqual("KR_INF_NATIVE_ADD_EVALUATION_REQUIRED",self.decide(b,w,"after-ack").status)
        self.assertNotEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(b,w,c,"again").status)
        self.assertEqual(1,self.count(self.buy.reserved));self.assertEqual(1,self.count(self.g.dispatch_journal))
        self.assertIsNone(self.rt.arm_infinite_add(**arm));self.assertEqual(["add"],f.requests)

    def test_competing_no_sell_and_add_leave_one_reservation(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier
        self.now=at(10);self.fund();w,c=self.witnesses(52000);a=self.quote_claim(52000,1)
        barrier=Barrier(2)
        def check():
            barrier.wait(timeout=5);return self.decide(a,w,"check").status
        def add():
            barrier.wait(timeout=5);return self.reserve(a,w,c,"competing-add").status
        with ThreadPoolExecutor(max_workers=2) as pool:
            p=pool.submit(check);b=pool.submit(add)
            self.assertIn(p.result(),("KR_INF_NATIVE_ADD_EVALUATION_REQUIRED","KR_ADVISORY_CLAIM_STALE"))
            self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",b.result())
        self.assertEqual(("DONE",None),self.state(a))
        self.assertEqual(1,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.reservations))


class KRInfiniteNativeJointDecision(unittest.TestCase):
    wire_start=wire_fixture.BridgeFixture.wire_start
    wire_end=wire_fixture.BridgeFixture.wire_end
    receive=wire_fixture.BridgeFixture.receive
    connect=add_fixture.KRInfiniteAdd.connect
    fund=add_fixture.KRInfiniteAdd.fund
    witnesses=add_fixture.KRInfiniteAdd.witnesses
    reserve=add_fixture.KRInfiniteAdd.reserve
    count=add_fixture.KRInfiniteAdd.count
    decide=protection_fixture.KRInfiniteProtection.decide
    state=KRInfiniteJointDecision.state
    buy_arm=KRInfiniteJointDecision.buy_arm

    def setUp(self):
        add_fixture.KRInfiniteAdd.setUp(self);self.now=at(10,0,1);self.fund()
    def tearDown(self):
        self.wire_end();add_fixture.KRInfiniteAdd.tearDown(self)
    def native_claim(self,price):
        from trader.compact_core_v4.native_ws_ingress import NativeSubscription
        self.wire_start(self.rt,[NativeSubscription("122630")])
        self.assertEqual(1,self.receive(wire_fixture.kr_trade("122630",str(price))).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one("122630"))
        result=self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1)
        self.assertEqual("CLAIMED",result.status);return result.claim

    def test_native_wire_same_claim_add14_fake_once(self):
        w,c=self.witnesses(52000);a=self.native_claim(52000)
        self.assertEqual("KR_INF_NATIVE_ADD_EVALUATION_REQUIRED",self.decide(a,w,"check").status)
        self.assertEqual(("CLAIMED",None),self.state(a))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(a,w,c,"add").status)
        with self.engine.connect() as db:self.assertEqual(14,db.execute(sa.select(self.buy.reserved.c.qty)).scalar_one())
        arm=self.buy_arm("add");f=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(self.rt.arm_infinite_add(**arm),f,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertIsNone(self.rt.arm_infinite_add(**arm));self.assertEqual(["add"],f.requests)

    def test_disconnect_before_add_never_reserves(self):
        w,c=self.witnesses(52000);a=self.native_claim(52000)
        self.assertEqual("KR_INF_NATIVE_ADD_EVALUATION_REQUIRED",self.decide(a,w,"check").status)
        self.s.gate.quarantine(self.s.owner)
        res=self.reserve(a,w,c,"add")
        self.assertNotEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",res.status)
        self.assertEqual(("CLAIMED",None),self.state(a))
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.dispatch_journal))
