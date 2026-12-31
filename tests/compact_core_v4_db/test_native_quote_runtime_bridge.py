"""Native holding events -> independent real isolated session decision inboxes."""
from datetime import date,timedelta
from hashlib import sha256
from threading import Event
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch
import unittest
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket,IsolatedNativeSocketSupervisor
from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSOwner,WSPhase
import test_isolated_ws_supervisor as wire
import test_kr_session_runtime as kr
import test_us_session_runtime as us


def kr_trade(symbol,price="70100"):
    fields=[symbol,"100000",price,"2","100","0.14","70000","69900","70200","69800","70200","70100","25","12345"]
    fields[10]=str(int(price)+1);fields[11]=price
    fields+=['0']*(46-len(fields));fields[33]="20261224"
    return "0|H0STCNT0|1|"+"^".join(fields)


class BridgeFixture:
    def wire_start(self,rt,subs,*,term=1,cap=4):
        if not hasattr(self,"registry"):
            self.registry=IsolatedWSLeaseRegistry(self.engine,fixture_clock=lambda:1_800_000_000.)
            self.registry.metadata.drop_all(self.engine);self.registry.metadata.create_all(self.engine)
            self.gate=ScopedWSOwner()
        self.socket=FixtureNativeSocket()
        self.s=IsolatedNativeSocketSupervisor(self.registry,self.gate,WSOwner(rt._scope,"bridge",f"g{term}",term),
            self.socket,subs,max_subscriptions=len(subs),credential_fingerprint=sha256(b"fixture-bridge").hexdigest())
        self.assertTrue(self.s.start(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True))
        self.bridge=IsolatedNativeQuoteRuntimeBridge(self.s,rt,capacity_per_symbol=cap)
        for i,sub in enumerate(subs):
            key=self.s.send_step(now_mono=i)
            self.assertEqual(sub.key(rt._scope.market),key)
            self.socket.incoming.append(wire.ack(key))
            self.assertEqual("ACK",self.bridge.receive_step(received_at=self.now,now_mono=i+.1).ingress_status)
        self.t=len(subs)+1

    def receive(self,frame):
        self.socket.incoming.append(frame);self.t+=.1
        return self.bridge.receive_step(received_at=self.now,now_mono=self.t)

    def wire_end(self):
        if hasattr(self,"s"):self.s.stop()
        if hasattr(self,"registry"):self.registry.metadata.drop_all(self.engine)


class KRBridge(BridgeFixture,unittest.TestCase):
    count=kr.KRRuntimeProtection.count
    connect=kr.KRRuntimeProtection.connect
    position=kr.KRRuntimeProtection.position
    contract=kr.KRRuntimeProtection.contract
    reserve=kr.KRRuntimeProtection.reserve
    arm=kr.KRRuntimeProtection.arm
    def setUp(self):
        kr.KRRuntimeProtection.setUp(self)
        self.now=kr.at(10,0,1)
    def tearDown(self):
        self.wire_end();kr.KRRuntimeProtection.tearDown(self)

    def test_blocked_db_does_not_stop_receiver_or_other_symbol(self):
        self.wire_start(self.rt,[NativeSubscription(s) for s in ("005930","086280","122630","000660")],cap=2)
        self.assertEqual(1,self.receive(kr_trade("005930")).queued)
        blocked=Event();release=Event();original=self.rt.offer_quote
        def offer(q):
            if q.event.symbol=="005930":
                blocked.set()
                if not release.wait(3):raise RuntimeError("fixture timeout")
            return original(q)
        with patch.object(self.rt,"offer_quote",side_effect=offer),ThreadPoolExecutor(max_workers=2) as pool:
            f=pool.submit(self.bridge.dispatch_one,"005930")
            try:
                self.assertTrue(blocked.wait(1))
                self.assertEqual(1,self.receive(kr_trade("005930")).queued)
                self.assertEqual(1,self.receive(kr_trade("005930")).overflow)
                self.assertEqual(1,self.receive(kr_trade("086280")).queued)
                self.assertEqual("SYMBOL_WORKER_BUSY",self.bridge.dispatch_one("005930"))
                self.assertEqual("QUEUED",pool.submit(self.bridge.dispatch_one,"086280").result(timeout=2))
                self.assertEqual(1,self.receive(kr_trade("122630")).queued)
                self.assertEqual("QUEUED",self.bridge.dispatch_one("122630"))
                self.assertEqual(1,self.receive(kr_trade("000660")).unrouted)
                other=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
                self.assertEqual(("CLAIMED","086280"),(other.status,other.claim.item.event.symbol))
                inf=self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1)
                self.assertEqual(("CLAIMED","122630"),(inf.status,inf.claim.item.event.symbol))
            finally:release.set()
            self.assertEqual("QUEUED",f.result(timeout=2))
        self.assertEqual("QUEUED",self.bridge.dispatch_one("005930"))
        h=self.bridge.health()["005930"]
        self.assertEqual((0,1,True),(h["pending"],h["overflow"],h["degraded"]))
        first=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("005930",first.claim.item.event.symbol)
        self.assertTrue(self.rt._inbox.finish(first.claim))
        second=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertGreater(second.claim.item.event.sequence,first.claim.item.event.sequence)

    def test_durable_symbol_backpressure_preserves_fifo_and_other_symbol(self):
        self.wire_start(self.rt,[NativeSubscription("005930"),NativeSubscription("086280")])
        for i in range(4):
            self.receive(kr_trade("005930"));self.assertEqual("QUEUED",self.bridge.dispatch_one("005930"))
        self.receive(kr_trade("005930"))
        self.assertEqual("SYMBOL_BACKPRESSURE",self.bridge.dispatch_one("005930"))
        self.assertEqual(1,self.bridge.health()["005930"]["pending"])
        self.receive(kr_trade("086280"));self.assertEqual("QUEUED",self.bridge.dispatch_one("086280"))
        c=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("005930",c.claim.item.event.symbol)
        self.assertTrue(self.rt._inbox.finish(c.claim))
        self.assertEqual("QUEUED",self.bridge.dispatch_one("005930"))
        self.assertFalse(self.bridge.health()["005930"]["degraded"])

    def test_non_native_claim_is_returned_not_silently_retired(self):
        self.wire_start(self.rt,[NativeSubscription("005930")])
        self.assertEqual(("QUEUED",),self.rt.offer_quote(kr.quote(self.scope,"005930",self.now,93,1)))
        self.assertEqual("NON_NATIVE_CLAIM_RETURNED",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
        self.assertEqual("CLAIMED",self.rt.claim_next(Lane.PB1_PROTECTION,term=1).status)

    def test_db_uncertainty_retries_same_quote_and_subscription_fence(self):
        self.wire_start(self.rt,[NativeSubscription("005930")])
        self.receive(kr_trade("005930"))
        original=self.rt.offer_quote
        def after_commit(q):
            original(q);raise RuntimeError("after commit acknowledgment lost")
        with patch.object(self.rt,"offer_quote",side_effect=after_commit):
            self.assertEqual("DB_OFFER_UNCERTAIN",self.bridge.dispatch_one("005930"))
        self.assertTrue(self.bridge.health()["005930"]["degraded"])
        self.assertEqual("DUPLICATE",self.bridge.dispatch_one("005930"))
        self.assertFalse(self.bridge.health()["005930"]["degraded"])
        # Same connection loses and regains subscription: a fresh ACK alone
        # cannot restore earlier queued values; a new trade establishes floor.
        self.assertTrue(self.s.gate.revoke_subscription(self.s.owner,"005930"))
        self.assertTrue(self.s.gate.acknowledge(self.s.owner,"005930",exchange=None,native_ack_verified=True))
        self.receive(kr_trade("005930"))
        self.assertEqual("QUEUED",self.bridge.dispatch_one("005930"))
        self.assertEqual("STALE_NATIVE_CLAIM_RETIRED",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
        self.assertEqual("CLAIMED",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)

    def test_native_kr_sell_final_disconnect_consumes_permit_no_request(self):
        from trader.compact_core_v4.preio_fence import FakeTransport
        self.wire_start(self.rt,[NativeSubscription("005930")])
        self.receive(kr_trade("005930","93"));self.bridge.dispatch_one("005930")
        claim=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        out=self.reserve(claim,"kr-final",contract=None,verified_stage_state=False)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        token=self.arm(out,"005930");self.assertIsNotNone(token)
        self.s.gate.quarantine(self.s.owner)
        fake=FakeTransport()
        self.assertEqual("FINAL_NATIVE_QUOTE_FENCED",self.rt.dispatch_sell_fake(token,fake,verified_fresh_quote=True))
        self.assertEqual([],fake.requests)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(token,fake,verified_fresh_quote=True))

    def test_native_kr_sell_disconnect_before_arm_blocks(self):
        self.wire_start(self.rt,[NativeSubscription("005930")])
        self.receive(kr_trade("005930","93"));self.bridge.dispatch_one("005930")
        claim=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        out=self.reserve(claim,"kr-arm",contract=None,verified_stage_state=False)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        self.s.gate.quarantine(self.s.owner)
        self.assertIsNone(self.arm(out,"005930"))
        self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_kr_native_urgent_6pct_stop_survives_overflow_and_stalled_tp(self):
        from trader.compact_core_v4.preio_fence import FakeTransport
        import sqlalchemy as sa
        self.wire_start(self.rt,[NativeSubscription("005930"),NativeSubscription("086280")],cap=1)
        self.assertEqual(1,self.receive(kr_trade("005930","108")).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one("005930"))
        old=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual(1,self.receive(kr_trade("005930","97")).queued)
        args=dict(term=1,holdings=self.hp,position=self.position("005930"),native_tick_id="native-tick-urgent",
            native_price_field="bid",max_quote_age=timedelta(seconds=30),verified_quote_owner=True,
            verified_native_policy=True,order_type="MARKET")
        # A 3% breach must preserve the original two-confirmation soft-stop
        # cadence, not become an urgent full sell on each websocket trade.
        self.assertEqual("KR_URGENT_NOT_PROVEN_OR_BUSY",self.bridge.claim_urgent_native_kr_hard_stop("005930",**args).status)
        self.assertEqual(1,self.receive(kr_trade("005930","93")).overflow)
        urgent=self.bridge.claim_urgent_native_kr_hard_stop("005930",**args)
        self.assertEqual("CLAIMED_URGENT_HARD_STOP",urgent.status)
        self.assertFalse(self.rt._inbox.finish(old))
        out=self.reserve(urgent.claim,"urgent-kr",contract=None,verified_stage_state=False,
            native_tick_id="native-tick-urgent")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10,"SELL:HARD_STOP:FULL_EXIT"),
            (out.status,out.qty,out.identity.action))
        token=self.arm(out,"005930");self.assertIsNotNone(token)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(token,fake,verified_fresh_quote=True))
        self.assertEqual(["urgent-kr"],fake.requests)
        self.assertEqual("QUEUED",self.bridge.dispatch_one("005930"))
        self.assertEqual(1,self.receive(kr_trade("086280","93")).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one("086280"))
        with self.engine.connect() as db:
            rows=db.execute(sa.select(self.rt._inbox.events.c.state,self.rt._inbox.events.c.urgent_hard).where(
                self.rt._inbox.events.c.symbol=="005930")).all()
        self.assertCountEqual([("PENDING",False),("DONE",True),("PENDING",False)],rows)
        self.s.gate.quarantine(self.s.owner)
        self.assertEqual("GENERATION_FENCED",self.bridge.claim_urgent_native_kr_hard_stop("005930",**args).status)

    def kodex_native_reserve(self,attempt):
        import test_kr_infinite_add as add
        from trader.execution_state import SemanticActionIdentity
        add.KRInfiniteAdd.fund(self);w,c=add.KRInfiniteAdd.witnesses(self)
        self.wire_start(self.rt,[NativeSubscription("122630")])
        self.receive(kr_trade("122630","52000"));self.assertEqual("QUEUED",self.bridge.dispatch_one("122630"))
        claim=self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1).claim
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",add.KRInfiniteAdd.reserve(self,claim,w,c,attempt).status)
        identity=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"KR_INFINITE","c3","BUY:KR_INFINITE:UNIT:6",self.scope.trading_date)
        return dict(identity=identity,symbol="122630",attempt_id=attempt,writer_term=1,cash_snapshot_id="cash",custody_snapshot_id="snap",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)

    def test_kodex_native_add_lost_generation_before_arm(self):
        arm=self.kodex_native_reserve("kodex-arm");self.s.gate.quarantine(self.s.owner)
        self.assertIsNone(self.rt.arm_infinite_add(**arm))
        self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_kodex_native_add_final_generation_lost_after_arm(self):
        from trader.compact_core_v4.preio_fence import FakeTransport
        arm=self.kodex_native_reserve("kodex-final");p=self.rt.arm_infinite_add(**arm);self.assertIsNotNone(p)
        self.s.gate.quarantine(self.s.owner)
        fake=FakeTransport()
        self.assertEqual("FINAL_NATIVE_QUOTE_FENCED",self.rt.dispatch_buy_fake(p,fake,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertEqual([],fake.requests)

    def test_kodex_native_add_current_generation_fake_submission(self):
        from trader.compact_core_v4.preio_fence import FakeTransport
        arm=self.kodex_native_reserve("kodex-good");p=self.rt.arm_infinite_add(**arm);self.assertIsNotNone(p)
        fake=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_buy_fake(p,fake,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertEqual(["kodex-good"],fake.requests)

    def test_kodex_native_add_disconnect_during_cash_reserve_rolls_back(self):
        import test_kr_infinite_add as add
        add.KRInfiniteAdd.fund(self);w,c=add.KRInfiniteAdd.witnesses(self)
        self.wire_start(self.rt,[NativeSubscription("122630")])
        self.receive(kr_trade("122630","52000"));self.assertEqual("QUEUED",self.bridge.dispatch_one("122630"))
        claim=self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1).claim
        original=self.buy.reserve_initial_buy
        def after_reserve(**kw):
            result=original(**kw);self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",result.status)
            self.s.gate.quarantine(self.s.owner);return result
        with patch.object(self.buy,"reserve_initial_buy",side_effect=after_reserve):
            self.assertEqual("NATIVE_QUOTE_GENERATION_FENCED",add.KRInfiniteAdd.reserve(self,claim,w,c,"kodex-stale").status)
        self.assertEqual(0,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(self.rt._buy.outcomes))

    def test_kr_native_stop_disconnect_during_reserve_rolls_back(self):
        self.wire_start(self.rt,[NativeSubscription("005930")])
        self.receive(kr_trade("005930","93"));self.assertEqual("QUEUED",self.bridge.dispatch_one("005930"))
        claim=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        original=self.g.reserve_sell
        def after_reserve(**kw):
            result=original(**kw)
            self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",result.status)
            self.s.gate.quarantine(self.s.owner)
            return result
        with patch.object(self.g,"reserve_sell",side_effect=after_reserve):
            out=self.reserve(claim,"kr-stale",contract=None,verified_stage_state=False)
        self.assertEqual("NATIVE_QUOTE_GENERATION_FENCED",out.status)
        self.assertEqual(0,self.count(self.g.reservations))
        self.assertEqual(0,self.count(self.rt._sell.outcomes))
        self.assertEqual("NATIVE_QUOTE_GENERATION_FENCED",self.reserve(claim,"kr-stale",contract=None,verified_stage_state=False).status)
        self.assertTrue(self.rt._inbox.finish(claim,retry=True))
        self.assertTrue(self.s.stop())
        self.wire_start(self.rt,[NativeSubscription("005930")],term=2)
        self.receive(kr_trade("005930","93"));self.assertEqual("QUEUED",self.bridge.dispatch_one("005930"))
        self.assertEqual("STALE_NATIVE_CLAIM_RETIRED",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
        fresh=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(fresh,"kr-fresh",contract=None,verified_stage_state=False).status)

    def test_disconnect_after_journal_old_generation_retired_not_dispatched(self):
        self.wire_start(self.rt,[NativeSubscription("005930")])
        self.receive(kr_trade("005930"));self.assertEqual("QUEUED",self.bridge.dispatch_one("005930"))
        self.receive(kr_trade("005930"));old=self.bridge
        self.assertTrue(self.s.stop())
        self.assertEqual("GENERATION_OR_SUBSCRIPTION_FENCED",old.dispatch_one("005930"))
        self.assertEqual("GENERATION_FENCED",old.claim_protection(Lane.PB1_PROTECTION,term=1).status)
        self.wire_start(self.rt,[NativeSubscription("005930")],term=2)
        self.receive(kr_trade("005930"));self.assertEqual("QUEUED",self.bridge.dispatch_one("005930"))
        self.assertEqual("STALE_NATIVE_CLAIM_RETIRED",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
        c=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual(("CLAIMED","g2"),(c.status,c.claim.item.event.generation))


class USBridge(BridgeFixture,unittest.TestCase):
    count=us.MandatoryProtectionRuntime.count
    setUp=us.MandatoryProtectionRuntime.setUp
    start=us.MandatoryProtectionRuntime.start
    reopen=us.MandatoryProtectionRuntime.reopen
    def tearDown(self):
        self.wire_end();us.MandatoryProtectionRuntime.tearDown(self)
    def native_us_reservation(self,attempt):
        from trader.execution_state import SemanticActionIdentity
        self.start(day=date(2026,12,24));self.now=us.at(10,15,1,day=self.us.trading_date)
        self.wire_start(self.runtime,[NativeSubscription("A","NASDAQ")])
        frame=wire.trade(("HDFSCNT0","DNASA")).replace("20261223","20261224").replace("203.5","93.5").replace("203.4","93.4").replace("203.6","93.6")
        self.receive(frame);self.bridge.dispatch_one("A")
        claim=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        _,args=us.hard_fixture(self.us,93,symbol="A");args.pop("now")
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","cycle","SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
        res=dict(identity=ident,attempt_id=attempt,client_order_key=attempt+"-key",writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(claim,**args,**res).status)
        return dict(identity=ident,symbol="A",attempt_id=attempt,writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)

    def test_us_original_quote_deadline_fences_final_even_true_caller_flag(self):
        from trader.compact_core_v4.preio_fence import FakeTransport
        arm=self.native_us_reservation("us-deadline")
        token=self.runtime.arm_sell(**arm);self.assertIsNotNone(token)
        self.now+=timedelta(seconds=6)
        fake=FakeTransport()
        self.assertEqual("FINAL_NATIVE_QUOTE_FENCED",self.runtime.dispatch_sell_fake(token,fake,verified_fresh_quote=True))
        self.assertEqual([],fake.requests)

    def test_us_original_deadline_tamper_blocks_arm(self):
        arm=self.native_us_reservation("us-tamper")
        with self.engine.begin() as db:
            o=self.runtime._sell.outcomes
            db.execute(o.update().where(o.c.attempt_id=="us-tamper").values(native_quote_deadline=(self.now+timedelta(hours=1)).isoformat()))
        self.assertIsNone(self.runtime.arm_sell(**arm))
        self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_us_native_stop_disconnect_during_reserve_rolls_back(self):
        from trader.execution_state import SemanticActionIdentity
        self.start(day=date(2026,12,24));self.now=us.at(10,15,1,day=self.us.trading_date)
        self.wire_start(self.runtime,[NativeSubscription("A","NASDAQ")])
        frame=wire.trade(("HDFSCNT0","DNASA")).replace("20261223","20261224").replace("203.5","93.5").replace("203.4","93.4").replace("203.6","93.6")
        self.receive(frame);self.assertEqual("QUEUED",self.bridge.dispatch_one("A"))
        claim=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        _,args=us.hard_fixture(self.us,93,symbol="A");args.pop("now")
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","cycle","SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
        res=dict(identity=ident,attempt_id="us-stale",client_order_key="us-stale-key",writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True)
        original=self.g.reserve_sell
        def after_reserve(**kw):
            result=original(**kw);self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",result.status)
            self.s.gate.quarantine(self.s.owner);return result
        with patch.object(self.g,"reserve_sell",side_effect=after_reserve):
            self.assertEqual("NATIVE_QUOTE_GENERATION_FENCED",self.runtime.reserve_hard_stop(claim,**args,**res).status)
        self.assertEqual(0,self.count(self.g.reservations))
        self.assertEqual(0,self.count(self.runtime._sell.outcomes))

    def test_pb1_tqqq_independent_quote_lanes_no_entry_wakeup(self):
        self.start(day=date(2026,12,23));self.now=us.at(10,15,1,day=self.us.trading_date)
        self.wire_start(self.runtime,[NativeSubscription(s,"NASDAQ") for s in ("A","TQQQ","B")])
        for s in ("A","TQQQ"):
            self.assertEqual(1,self.receive(wire.trade(("HDFSCNT0","DNAS"+s))).queued)
            self.assertEqual("QUEUED",self.bridge.dispatch_one(s))
        self.assertEqual(1,self.receive(wire.trade(("HDFSCNT0","DNASB"))).unrouted)
        a=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        t=self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1)
        self.assertEqual(("CLAIMED","A","US_WS_COLLECTOR"),(a.status,a.claim.item.event.symbol,a.claim.item.event.source_id))
        self.assertEqual(("CLAIMED","TQQQ"),(t.status,t.claim.item.event.symbol))
        self.assertEqual("PROTECTION_ONLY",self.bridge.claim_protection(Lane.ENTRY,term=1).status)
        self.assertEqual("EMPTY_OR_BUSY",self.runtime.claim_next(Lane.ENTRY,term=1).status)

    def test_native_urgent_hard_stop_survives_fifo_overflow_and_stalled_prior(self):
        from trader.execution_state import SemanticActionIdentity
        from trader.compact_core_v4.preio_fence import FakeTransport
        import sqlalchemy as sa
        self.start(day=date(2026,12,24));self.now=us.at(10,15,1,day=self.us.trading_date)
        self.wire_start(self.runtime,[NativeSubscription("A","NASDAQ")],cap=1)
        raw=wire.trade(("HDFSCNT0","DNASA")).replace("20261223","20261224")
        normal=raw.replace("203.5","100.0").replace("203.4","99.9").replace("203.6","100.1")
        hard=raw.replace("203.5","93.5").replace("203.4","93.4").replace("203.6","93.6")
        self.assertEqual(1,self.receive(normal).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one("A"))
        prior=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        self.assertIsNotNone(prior)
        self.assertEqual(1,self.receive(normal).queued)
        self.assertEqual(1,self.receive(hard).overflow)
        _,args=us.hard_fixture(self.us,93,symbol="A");args.pop("now")
        result=self.bridge.claim_urgent_native_hard_stop("A",term=1,**args)
        self.assertEqual("CLAIMED_URGENT_HARD_STOP",result.status)
        self.assertEqual("US_WS_COLLECTOR",result.claim.item.event.source_id)
        self.assertFalse(self.runtime._inbox.finish(prior))
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","cycle",
            "SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(result.claim,**args,
            identity=ident,attempt_id="urgent-native",client_order_key="urgent-native",writer_term=1,
            custody_snapshot_id="snap",verified_fresh_custody=True).status)
        token=self.runtime.arm_sell(identity=ident,symbol="A",attempt_id="urgent-native",writer_term=1,
            custody_snapshot_id="snap",verified_fresh_quote=True)
        self.assertIsNotNone(token)
        fake=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_sell_fake(token,fake,verified_fresh_quote=True))
        self.assertEqual(["urgent-native"],fake.requests)
        # Existing buffered ordinary event is retained and later admitted.
        self.assertEqual(1,self.bridge.health()["A"]["pending"])
        self.assertEqual("QUEUED",self.bridge.dispatch_one("A"))
        with self.engine.connect() as db:
            rows=db.execute(sa.select(self.runtime._inbox.events.c.state,self.runtime._inbox.events.c.urgent_hard)
                .where(self.runtime._inbox.events.c.symbol=="A")).all()
        self.assertCountEqual([("PENDING",False),("DONE",True),("PENDING",False)],rows)
        self.s.gate.quarantine(self.s.owner)
        self.assertEqual("GENERATION_FENCED",self.bridge.claim_urgent_native_hard_stop("A",term=1,**args).status)

    def test_urgent_native_uses_fresh_price_only_no_fallback(self):
        self.start(day=date(2026,12,24));self.now=us.at(10,15,1,day=self.us.trading_date)
        self.wire_start(self.runtime,[NativeSubscription("A","NASDAQ")])
        _,args=us.hard_fixture(self.us,93,symbol="A");args.pop("now")
        self.assertEqual("US_URGENT_NATIVE_QUOTE_UNAVAILABLE",self.bridge.claim_urgent_native_hard_stop("A",term=1,**args).status)
        frame=wire.trade(("HDFSCNT0","DNASA")).replace("20261223","20261224").replace("203.5","93.5").replace("203.4","93.4").replace("203.6","93.6")
        self.receive(frame);self.now+=timedelta(seconds=6)
        self.assertEqual("US_URGENT_NATIVE_QUOTE_UNAVAILABLE",self.bridge.claim_urgent_native_hard_stop("A",term=1,**args).status)
        self.assertEqual(0,self.count(self.g.reservations))
