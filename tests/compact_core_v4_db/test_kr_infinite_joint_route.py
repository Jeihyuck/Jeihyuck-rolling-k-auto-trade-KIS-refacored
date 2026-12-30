"""Native KODEX joint bridge -> existing protected reservation paths."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
import unittest
from unittest.mock import patch

import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.kr_infinite_protection import cycle_witness_digest
from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.execution_state import SemanticActionIdentity
from trader.kr.infinite.config import InfiniteConfig
from test_kr_session_gate import at
import test_kr_infinite_add as add_fixture
import test_native_quote_runtime_bridge as wire_fixture


class KRInfiniteJointRoute(unittest.TestCase):
    wire_start=wire_fixture.BridgeFixture.wire_start
    wire_end=wire_fixture.BridgeFixture.wire_end
    receive=wire_fixture.BridgeFixture.receive
    connect=add_fixture.KRInfiniteAdd.connect
    restart=add_fixture.KRInfiniteAdd.restart
    fund=add_fixture.KRInfiniteAdd.fund
    witnesses=add_fixture.KRInfiniteAdd.witnesses
    count=add_fixture.KRInfiniteAdd.count

    def setUp(self):
        add_fixture.KRInfiniteAdd.setUp(self);self.now=at(10,0,1);self.fund()
    def tearDown(self):
        self.wire_end();add_fixture.KRInfiniteAdd.tearDown(self)
    def start_wire(self):self.wire_start(self.rt,[NativeSubscription("122630")])
    def claim(self,price):
        raw=wire_fixture.kr_trade("122630",str(price)).replace("^100000^","^"+self.now.strftime("%H%M%S")+"^",1)
        self.assertEqual(1,self.receive(raw).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one("122630"))
        result=self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1)
        self.assertEqual("CLAIMED",result.status);return result.claim
    def route(self,claim,w,c,attempt="joint",**change):
        args=dict(attempt_id=attempt,client_order_key="client-"+attempt,writer_term=1,
            holdings=self.hp,witness=w,config=InfiniteConfig(),market_state="KR_NORMAL",
            max_quote_age=timedelta(seconds=10),custody_snapshot_id="snap",verified_fresh_custody=True,
            verified_entry_authorized=True,cash_witness=c,cash_snapshot_id="cash",
            fee_buffer=Decimal(100),max_cash_age=timedelta(seconds=30),verified_fresh_cash=True)|change
        return self.bridge.reserve_kr_infinite_joint(claim,**args)
    def state(self,claim):
        with self.engine.connect() as db:return db.execute(sa.select(self.rt._inbox.events.c.state,self.rt._inbox.events.c.no_order_reason)
            .where(self.rt._inbox.events.c.identity==claim.identity)).one()
    def buy_arm(self,attempt):
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"KR_INFINITE","c3",
            "BUY:KR_INFINITE:UNIT:6",self.scope.trading_date)
        return dict(identity=ident,symbol="122630",attempt_id=attempt,writer_term=1,custody_snapshot_id="snap",
            cash_snapshot_id="cash",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
    def reconnect_runtime(self):
        self.restart()
        # Same still-current isolated native owner must be rebound explicitly.
        self.bridge=IsolatedNativeQuoteRuntimeBridge(self.s,self.rt,capacity_per_symbol=4)

    def test_native_wire_add14_linked_then_file_reopen_fake_once(self):
        self.start_wire();w,c=self.witnesses(52000);claim=self.claim(52000)
        r=self.route(claim,w,c)
        self.assertEqual(("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED","BUY",14),(r.status,r.side,r.qty))
        self.assertEqual("KR_INF_NATIVE_ADD_EVALUATION_REQUIRED",r.protection.status)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",r.add.status)
        self.assertEqual(("DONE",None),self.state(claim))
        with self.engine.connect() as db:self.assertEqual(14,db.execute(sa.select(self.buy.reserved.c.qty)).scalar_one())
        self.assertEqual(0,self.count(self.g.reservations))
        self.reconnect_runtime();arm=self.buy_arm("joint")|dict(identity=r.identity);transport=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(self.rt.arm_infinite_add(**arm),transport,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.reconnect_runtime();self.assertIsNone(self.rt.arm_infinite_add(**arm))
        self.assertEqual(["joint"],transport.requests);self.assertEqual(1,self.count(self.g.dispatch_journal))

    def test_native_sell_first_even_without_buy_cash_or_entry(self):
        self.start_wire();w,_=self.witnesses(58000);claim=self.claim(58000)
        with patch.object(self.rt,"reserve_infinite_add",side_effect=AssertionError("SELL must not call ADD")):
            r=self.route(claim,w,None,verified_entry_authorized=False,verified_fresh_cash=False)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","SELL",33),(r.status,r.side,r.protection.qty))
        self.assertIsNone(r.add);self.assertEqual(0,self.count(self.buy.reserved))
        kw=dict(identity=r.protection.identity,symbol="122630",attempt_id="joint",writer_term=1,
            custody_snapshot_id="snap",verified_fresh_quote=True);transport=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(self.rt.arm_infinite_sell(**kw),transport,verified_fresh_quote=True))
        self.assertIsNone(self.rt.arm_infinite_sell(**kw));self.assertEqual(["joint"],transport.requests)

    def test_price_wait_then_fresh_tp_via_same_route(self):
        self.start_wire();w,c=self.witnesses(55000);a=self.claim(55000)
        r=self.route(a,w,c,"wait")
        self.assertEqual(("KR_INF_NATIVE_PRICE_WAIT_BOTH",None),(r.status,r.side))
        self.assertEqual(("NO_ORDER","KR_INF_NATIVE_PRICE_WAIT_BOTH"),self.state(a))
        self.now+=timedelta(seconds=1);w,c=self.witnesses(58000);b=self.claim(58000)
        r=self.route(b,w,c,"profit")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","SELL",33),(r.status,r.side,r.protection.qty))
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(1,self.count(self.g.reservations))

    def test_unverified_entry_cash_or_custody_retains_advisory_and_no_reservation(self):
        self.start_wire();w,c=self.witnesses(52000);a=self.claim(52000)
        for flag in ("verified_entry_authorized","verified_fresh_cash","verified_fresh_custody"):
            r=self.route(a,w,c,flag,**{flag:False})
            self.assertEqual("KR_INF_JOINT_ADD_EVIDENCE_UNPROVEN",r.status)
            self.assertEqual(("CLAIMED",None),self.state(a));self.assertIsNone(r.add)
        bad=replace(c,source_digest="bad")
        r=self.route(a,w,bad,"bad")
        self.assertEqual("KR_INF_ADD_NATIVE_CASH_UNPROVEN",r.status)
        self.assertEqual(("CLAIMED",None),self.state(a));self.assertEqual(0,self.count(self.buy.reserved))
        # Evidence repair and same claim use, not an implicit fallback.
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.route(a,w,c,"corrected").status)
        self.assertEqual(1,self.count(self.buy.reserved))

    def test_generation_loss_between_paths_fences_before_add(self):
        self.start_wire();w,c=self.witnesses(52000);a=self.claim(52000)
        original=self.rt.reserve_infinite_protection
        def after_sell(*args,**kw):
            p=original(*args,**kw);self.assertEqual("KR_INF_NATIVE_ADD_EVALUATION_REQUIRED",p.status)
            self.s.gate.quarantine(self.s.owner);return p
        with patch.object(self.rt,"reserve_infinite_protection",side_effect=after_sell),patch.object(
                self.rt,"reserve_infinite_add",side_effect=AssertionError("fenced ADD")):
            self.assertEqual("KR_INF_JOINT_ADD_FENCED",self.route(a,w,c).status)
        self.assertEqual(("CLAIMED",None),self.state(a));self.assertEqual(0,self.count(self.buy.reserved))
        self.assertEqual("KR_INF_JOINT_NATIVE_CLAIM_FENCED",self.route(a,w,c,"new").status)

    def test_cutoff_between_paths_sell_only_recheck(self):
        self.now=at(12,54,59);self.start_wire();w,c=self.witnesses(52000);a=self.claim(52000)
        original=self.rt.reserve_infinite_protection
        def after_sell(*args,**kw):
            p=original(*args,**kw);self.assertEqual("KR_INF_NATIVE_ADD_EVALUATION_REQUIRED",p.status)
            self.now=at(12,55);return p
        with patch.object(self.rt,"reserve_infinite_protection",side_effect=after_sell),patch.object(
                self.rt,"reserve_infinite_add",side_effect=AssertionError("closed ADD")):
            self.assertEqual("KR_INF_JOINT_ADD_FENCED",self.route(a,w,c).status)
        self.assertEqual(("CLAIMED",None),self.state(a))
        with patch.object(self.rt,"reserve_infinite_add",side_effect=AssertionError("closed ADD")):
            self.assertEqual("KR_INF_NATIVE_PROTECTION_NOT_TRIGGERED",self.route(a,w,c,"closed").status)
        self.assertEqual(("NO_ORDER","KR_INF_NATIVE_PROTECTION_NOT_TRIGGERED"),self.state(a))
        self.assertEqual(0,self.count(self.buy.reserved))

    def test_pending_and_unknown_ack_never_new_buy(self):
        self.start_wire();w,c=self.witnesses(52000);a=self.claim(52000)
        r=self.route(a,w,c,"first");self.assertEqual("BUY",r.side)
        f=FakeTransport("lost_ack");arm=self.buy_arm("first")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(self.rt.arm_infinite_add(**arm),f,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.now+=timedelta(seconds=1);w,c=self.witnesses(52000);b=self.claim(52000)
        r=self.route(b,w,c,"repeat");self.assertIsNone(r.side)
        self.assertNotEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",r.status)
        self.assertEqual(1,self.count(self.buy.reserved));self.assertEqual(1,self.count(self.g.dispatch_journal))
        self.assertIsNone(self.rt.arm_infinite_add(**arm));self.assertEqual(["first"],f.requests)

    def test_stale_physical_snapshot_and_pending_owner_proof_never_authorize(self):
        self.start_wire();w,c=self.witnesses(52000);a=self.claim(52000)
        r=self.route(a,w,c,"wrong-custody",custody_snapshot_id="wrong")
        self.assertIsNone(r.side);self.assertNotEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",r.status)
        self.assertEqual(("CLAIMED",None),self.state(a));self.assertEqual(0,self.count(self.buy.reserved))
        pending=replace(w,pending_sell=True);pending=replace(pending,source_digest=cycle_witness_digest(pending))
        with patch.object(self.rt,"reserve_infinite_add",side_effect=AssertionError("pending ADD")):
            r=self.route(a,pending,c,"pending")
        self.assertEqual("KR_INF_NATIVE_ORDER_PENDING",r.status);self.assertIsNone(r.side)
        self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_malformed_or_other_scope_native_claim_is_fenced(self):
        from trader.compact_core_v4.decision_events import Scope
        self.start_wire();w,c=self.witnesses(52000);a=self.claim(52000)
        foreign=Scope("KR","different-account",a.scope.trading_date,a.scope.epoch)
        for bad in (replace(a,item=None),replace(a,scope=foreign)):
            self.assertEqual("KR_INF_JOINT_NATIVE_CLAIM_FENCED",self.route(bad,w,c,"bad").status)
        self.assertEqual(("CLAIMED",None),self.state(a))
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_concurrent_same_native_claim_only_one_reservation(self):
        self.start_wire();w,c=self.witnesses(52000);a=self.claim(52000);barrier=Barrier(2)
        def call(n):
            barrier.wait(timeout=5);return self.route(a,w,c,"competing-"+str(n))
        with ThreadPoolExecutor(max_workers=2) as pool:results=list(pool.map(call,(1,2)))
        self.assertEqual(1,sum(r.status=="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED" for r in results))
        self.assertEqual(1,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.reservations))
        self.assertEqual(("DONE",None),self.state(a));self.assertEqual(0,self.count(self.g.dispatch_journal))
