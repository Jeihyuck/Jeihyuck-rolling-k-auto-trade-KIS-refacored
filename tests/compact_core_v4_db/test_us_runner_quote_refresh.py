"""Actual isolated native WS advisory -> old reserve -> fresh decision -> fake preIO."""
from datetime import timedelta
from decimal import Decimal
from time import perf_counter
from zoneinfo import ZoneInfo
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.preio_fence import FakeTransport
from tests.compact_core_v4.test_us_runner_native_proposal import runner_inputs
import test_native_quote_runtime_bridge as bridge
import test_us_pb1_hold_runtime as fixture
import test_isolated_ws_supervisor as wire
import test_us_session_runtime as receipts
from trader.compact_core_v4.us_runner_native_proposal import runner_client_key
from trader.compact_core_v4.us_runner_stage_ledger import read_runner_stages
from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime


class RunnerRefresh(bridge.BridgeFixture,unittest.TestCase):
    def start(self,n):
        fixture.USPB1HoldRuntime.setup_case(self,n)
        self.sym=self.symbols[0]
        self.wire_start(self.rt,[NativeSubscription(s,"NASDAQ") for s in self.symbols])
        _,a=runner_inputs(self.rt._scope,symbol=self.sym,cycle="cycle-"+self.sym)
        a.pop("stage");a.pop("now");a["holdings"]=self.hp;self.inputs=a

    def end(self):
        self.wire_end();del self.registry;fixture.USPB1HoldRuntime.cleanup_case(self)

    def claim(self,price):
        local=self.now-timedelta(seconds=1);p=Decimal(price)
        sub=NativeSubscription(self.sym,"NASDAQ")
        frame=wire.trade(sub.key("US")).replace("20261223",local.strftime("%Y%m%d")).replace(
            "101500",local.strftime("%H%M%S")).replace("231500",local.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S")).replace(
            "203.5",str(p)).replace("203.4",str(p)).replace("203.6",str(p+Decimal(".01")))
        self.assertEqual(1,self.receive(frame).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one(self.sym))
        return self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim

    def reserve(self):
        self.old=self.claim("104.5")
        out=self.rt.reserve_native_runner(self.old,**self.inputs,attempt_id="runner",writer_term=1,
            custody_snapshot_id="snap",verified_fresh_custody=True)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",5),(out.status,out.qty))
        self.ident=out.identity

    def arm(self):
        return self.rt.arm_sell(identity=self.ident,symbol=self.sym,attempt_id="runner",writer_term=1,
            custody_snapshot_id="snap",verified_fresh_quote=True)

    def refresh(self,c,**changes):
        return self.rt.refresh_unarmed_runner(c,identity=self.ident,attempt_id="runner",custody_snapshot_id="snap",
            **(self.inputs|changes))

    def test_delayed_unarmed_native_runner_fresh_same_action_once_5_10_15(self):
        for n in (5,10,15):
            self.start(n)
            try:
                self.reserve()
                self.now+=timedelta(seconds=15)
                # Baseline cannot arm after the original quote deadline.
                self.assertIsNone(self.arm())
                c=self.claim("104.5");begin=perf_counter()
                self.assertEqual("US_RUNNER_REFRESH_LINKED_NOT_DISPATCH_AUTHORIZED",self.refresh(c))
                # Reconstruct runtime, bind the authenticated surviving fixture feed.
                old=self.rt
                self.rt=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=old._gate.window,
                    workset=self.work,clock=lambda:self.now,writer_term=1)
                self.bridge=IsolatedNativeQuoteRuntimeBridge(self.s,self.rt,capacity_per_symbol=4)
                permit=self.arm();self.assertIsNotNone(permit)
                fake=FakeTransport();self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                elapsed=perf_counter()-begin
                self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                self.assertEqual(["runner"],fake.requests);self.assertIsNone(self.arm())
                self.assertEqual("US_RUNNER_REFRESH_UNPROVEN",self.refresh(c))
                with self.engine.connect() as db:
                    self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(self.g.reservations)).scalar_one())
                    self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(self.g.us_runner_quote_refresh)).scalar_one())
                    self.assertEqual(2,db.execute(sa.select(sa.func.count()).select_from(self.rt._inbox.events).where(self.rt._inbox.events.c.state=="DONE")).scalar_one())
                    self.assertEqual(self.old.identity,db.execute(sa.select(self.rt._sell.outcomes.c.identity)).scalar_one())
                key=runner_client_key(self.ident)
                self.assertEqual("ACK_BOUND_NO_DISPATCH",receipts.ack(self.rt,self.ident,self.sym,"runner",key,"123","SELL"))
                obs=receipts.receipt(self.ident,key,"123","SELL",5,5,"104.50")
                d=self.rt.receipts.receive(identity=self.ident,symbol=self.sym,attempt_id="runner",observation=obs,authoritative_fill=True)
                self.assertEqual("APPLIED",self.rt.receipts.drain(d))
                self.assertEqual("APPLIED",self.rt.receipts.drain(d))
                pos=self.inputs["position"]
                with self.engine.connect() as db:
                    stage=read_runner_stages(db,self.g,scope=self.rt._scope,symbol=self.sym,cycle=pos["position_cycle_id"],
                        native_lifecycle=pos["position_lifecycle_id"],portfolio_epoch=pos["portfolio_epoch_id"],
                        contract_sha=self.ident.action_instance,outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events)
                    self.assertEqual("DONE",stage.partial)
                print(f"runner_refresh n={n} elapsed_ms={elapsed*1000:.3f}")
            finally:self.end()

    def test_changed_policy_and_expanded_age_denied(self):
        self.start(5)
        try:
            self.reserve();self.now+=timedelta(seconds=15);c=self.claim("108")
            self.assertEqual("US_RUNNER_REFRESH_UNPROVEN",self.refresh(c))
            self.assertEqual("US_RUNNER_REFRESH_UNPROVEN",self.refresh(c,max_quote_age=timedelta(seconds=60)))
            self.assertIsNone(self.arm())
        finally:self.end()

    def test_stale_refresh_wrong_quantity_and_fenced_before_fake_send(self):
        self.start(5)
        try:
            self.reserve();self.now+=timedelta(seconds=15);c=self.claim("104.5")
            self.assertEqual("US_RUNNER_REFRESH_UNPROVEN",self.refresh(c,position=self.inputs["position"]|{"qty":9}))
            self.assertEqual("US_RUNNER_REFRESH_LINKED_NOT_DISPATCH_AUTHORIZED",self.refresh(c))
            self.now+=timedelta(seconds=15)
            # A refresh never extends the original age and is one-time.
            self.assertIsNone(self.arm())
            c2=self.claim("104.5")
            self.assertEqual("US_RUNNER_REFRESH_UNPROVEN",self.refresh(c2))
        finally:self.end()

    def test_current_source_fenced_after_arm_and_ambiguous_transport_exception(self):
        for mode in ("source","before_send","after_send"):
            self.start(5)
            try:
                self.reserve();self.now+=timedelta(seconds=15);c=self.claim("104.5")
                self.assertEqual("US_RUNNER_REFRESH_LINKED_NOT_DISPATCH_AUTHORIZED",self.refresh(c))
                permit=self.arm();self.assertIsNotNone(permit)
                if mode=="source":
                    self.s.gate.quarantine(self.s.owner);f=FakeTransport()
                    self.assertNotEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,f,verified_fresh_quote=True))
                    self.assertEqual([],f.requests)
                else:
                    f=FakeTransport(mode)
                    with self.assertRaises(RuntimeError):self.rt.dispatch_sell_fake(permit,f,verified_fresh_quote=True)
                    self.assertEqual(["runner"] if mode=="after_send" else [],f.requests)
                self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,f,verified_fresh_quote=True))
                self.assertIsNone(self.arm())
                with self.engine.connect() as db:
                    self.assertEqual("POSSIBLE_SEND",db.execute(sa.select(self.g.dispatch_journal.c.status)).scalar_one())
            finally:self.end()

    def test_tampered_original_deadline_or_refresh_event_fails_closed(self):
        self.start(5)
        try:
            self.reserve();self.now+=timedelta(seconds=15);c=self.claim("104.5")
            outcomes=self.rt._sell.outcomes
            with self.engine.begin() as db:
                original=db.execute(sa.select(outcomes.c.native_quote_deadline_digest)).scalar_one()
                db.execute(outcomes.update().values(native_quote_deadline_digest="f"*64))
            self.assertEqual("US_RUNNER_REFRESH_UNPROVEN",self.refresh(c))
            with self.engine.begin() as db:db.execute(outcomes.update().values(native_quote_deadline_digest=original))
            self.assertEqual("US_RUNNER_REFRESH_LINKED_NOT_DISPATCH_AUTHORIZED",self.refresh(c))
            e=self.rt._inbox.events
            with self.engine.begin() as db:db.execute(e.update().where(e.c.identity==c.identity).values(no_order_reason="OTHER"))
            self.assertIsNone(self.arm())
        finally:self.end()

    def test_already_armed_possible_send_never_refreshed(self):
        self.start(5)
        try:
            self.reserve();p=self.arm();self.assertIsNotNone(p)
            self.now+=timedelta(seconds=15);c=self.claim("104.5")
            self.assertEqual("US_RUNNER_REFRESH_UNPROVEN",self.refresh(c))
            f=FakeTransport();self.assertNotEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(p,f,verified_fresh_quote=True))
            self.assertEqual([],f.requests);self.assertIsNone(self.arm())
            with self.engine.connect() as db:
                self.assertEqual("POSSIBLE_SEND",db.execute(sa.select(self.g.dispatch_journal.c.status)).scalar_one())
        finally:self.end()
