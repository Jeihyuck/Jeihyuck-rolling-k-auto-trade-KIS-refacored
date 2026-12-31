"""Same native-generation stale PB1 advisory never masquerades as HOLD."""
from dataclasses import replace
from datetime import date,timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.execution_state import SemanticActionIdentity
from tests.compact_core_v4.test_us_hard_stop_protection import fixture
from tests.compact_core_v4.test_us_soft_stop_protection import witness
import test_native_quote_runtime_bridge as source
import test_tqqq_protection_hold_runtime as tail
import test_us_session_runtime as us
import test_isolated_ws_supervisor as wire


class ExpiredPB1(source.BridgeFixture,unittest.TestCase):
    setUp=source.USBridge.setUp
    tearDown=source.USBridge.tearDown
    count=source.USBridge.count
    start=source.USBridge.start
    reopen=tail.TQQQProtectionHold.reopen

    def init(self):
        self.start(day=date(2026,12,23))
        # Generic gateway fixture intentionally seeds conflicting owners. This
        # positive native fixture supplies the one correct active owner.
        b=self.g.binding
        with self.engine.begin() as db:
            db.execute(b.delete().where(b.c.market=="US",b.c.symbol=="A",b.c.lifecycle!="cycle"))
        self.now=us.at(12,40,1,day=self.us.trading_date)
        self.wire_start(self.runtime,[NativeSubscription("A","NASDAQ")])

    def quote(self,price,claim=True):
        p=Decimal(price);local=self.now-timedelta(seconds=1)
        frame=wire.trade(("HDFSCNT0","DNASA")).replace("101500",local.strftime("%H%M%S")).replace(
            "231500",local.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S")).replace(
            "203.5",str(p)).replace("203.4",str(p-Decimal(".005"))).replace("203.6",str(p+Decimal(".005")))
        self.assertEqual(1,self.receive(frame).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one("A"))
        if claim:
            r=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
            self.assertEqual("CLAIMED",r.status)
            return r.claim

    def inputs(self):
        _,args=fixture(replace(self.us,trading_date=date(2026,12,24)),100,symbol="A");args.pop("now")
        args["holdings"]=replace(args["holdings"],scope=self.us)
        args["evidence"]["scope"]=self.us
        risk=witness(self.us,args,2)
        runner=args["evidence"]|dict(verified_high=100.0,high_verified=True,trend_state="HEALTHY",
            trend_verified=True,partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
            atr_evidence={"valid":True,"atr14":1.0,"two_completed_below_stop":False,"stop":90.0})
        return args,risk,runner

    def retire(self,c,**changes):
        args,risk,runner=self.inputs()
        return self.runtime.complete_pb1_hold(c,**(args|changes),risk_witness=risk,runner_evidence=runner)

    def row(self,c):
        e=self.runtime._inbox.events
        with self.engine.connect() as db:
            return db.execute(sa.select(e).where(e.c.identity==c.identity)).mappings().one()

    def test_123min_same_generation_stale_claim_then_native_soft_stop_once(self):
        self.init();old=self.quote("100")
        self.now+=timedelta(minutes=123)
        self.quote("96",claim=False)
        self.assertEqual("EMPTY_OR_BUSY",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
        self.assertEqual("US_PB1_QUOTE_EXPIRED_NOT_EVALUATED",self.retire(old))
        r=self.row(old)
        self.assertEqual(("QUOTE_EXPIRED","US_PB1_QUOTE_EXPIRED_NOT_EVALUATED",None,None),
            (r["state"],r["no_order_reason"],r["token"],r["term"]))
        self.assertEqual(0,self.count(self.g.reservations))
        self.runtime=self.reopen()
        self.bridge=IsolatedNativeQuoteRuntimeBridge(self.s,self.runtime,capacity_per_symbol=4)
        self.assertEqual(("DUPLICATE",),self.runtime.offer_quote(old.item.quote))
        new=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual(old.item.event.generation,new.item.event.generation)
        args,risk,_=self.inputs()
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","cycle",
            "SELL:SOFT_STOP_LOSS",self.us.trading_date)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",
            self.runtime.reserve_soft_stop(new,**args,risk_witness=risk,identity=ident,attempt_id="soft",
                client_order_key="soft",writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True).status)
        permit=self.runtime.arm_sell(identity=ident,symbol="A",attempt_id="soft",writer_term=1,
            custody_snapshot_id="snap",verified_fresh_quote=True)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual(["soft"],fake.requests)
        self.assertEqual(1,self.count(self.g.reservations))
        with self.engine.connect() as db:
            self.assertEqual(5,db.execute(sa.select(self.g.reservations.c.requested)).scalar_one())
        self.assertEqual("EMPTY_OR_BUSY",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)

    def test_exact_age_boundary_fresh_hold_not_expired(self):
        self.init()
        from trader.compact_core_v4.recovery_sources import CustodyRow
        from test_balance_poll import witness
        refresh=self.runtime.refresh_pb1_balance_source(read_balance=lambda scope:
            witness(scope,self.account,self.now,(CustodyRow("A",10,10),)))
        snapshot=dict(refresh.snapshots)["A"]
        old=self.quote("100")
        args,_,_=self.inputs()
        self.now=old.item.event.source_at+args["max_quote_age"]
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.retire(old,custody_snapshot_id=snapshot))
        self.assertEqual("NO_ORDER",self.row(old)["state"])

    def test_clock_rollback_wrong_token_or_source_never_expires(self):
        self.init();old=self.quote("100");self.now+=timedelta(seconds=60)
        self.assertNotEqual("US_PB1_QUOTE_EXPIRED_NOT_EVALUATED",self.retire(replace(old,token="bad")))
        self.now=old.item.event.observed_at-timedelta(seconds=1)
        self.assertNotEqual("US_PB1_QUOTE_EXPIRED_NOT_EVALUATED",self.retire(old))
        self.assertEqual("CLAIMED",self.row(old)["state"])
        self.now+=timedelta(seconds=60);self.s.gate.quarantine(self.s.owner)
        self.assertNotEqual("US_PB1_QUOTE_EXPIRED_NOT_EVALUATED",self.retire(old))
        self.assertEqual("CLAIMED",self.row(old)["state"])

    def test_pending_receipt_stays_untouched(self):
        self.init();old=self.quote("100");self.now+=timedelta(seconds=60)
        with self.engine.begin() as db:
            db.execute(self.g.receipts.insert().values(market="US",account=self.account,symbol="A",
                attempt_id="uncertain",digest="b"*64,body={},state="PENDING"))
        self.assertNotEqual("US_PB1_QUOTE_EXPIRED_NOT_EVALUATED",self.retire(old))
        self.assertEqual("CLAIMED",self.row(old)["state"])
        self.assertEqual(1,self.count(self.g.receipts));self.assertEqual(0,self.count(self.g.reservations))

    def test_linked_outcome_or_conflicting_owner_stays_blocked(self):
        self.init();old=self.quote("100");self.now+=timedelta(seconds=60)
        b=self.g.binding
        with self.engine.begin() as db:
            db.execute(b.insert().values(market="US",account=self.account,epoch=self.us.epoch,
                owner="US_STANDARD",lifecycle="conflict",symbol="A"))
        self.assertNotEqual("US_PB1_QUOTE_EXPIRED_NOT_EVALUATED",self.retire(old))
        with self.engine.begin() as db:
            db.execute(b.delete().where(b.c.lifecycle=="conflict"))
            db.execute(self.runtime._sell.outcomes.insert().values(identity=old.identity,digest="f"*64,
                action_key="x"*64,attempt_id="unknown",client_key="key",qty=1))
        self.assertNotEqual("US_PB1_QUOTE_EXPIRED_NOT_EVALUATED",self.retire(old))
        self.assertEqual("CLAIMED",self.row(old)["state"])
        self.assertEqual(1,self.count(self.runtime._sell.outcomes))

    def test_rollback_during_expiry_update_preserves_original_claim(self):
        self.init();old=self.quote("100");self.now+=timedelta(seconds=60)
        def after_update(conn,cursor,statement,parameters,context,executemany):
            if statement.startswith("UPDATE cc_v4_iso_decision_event") and "no_order_reason" in statement:
                self.s.gate.quarantine(self.s.owner)
        sa.event.listen(self.engine,"after_cursor_execute",after_update)
        try:
            self.assertNotEqual("US_PB1_QUOTE_EXPIRED_NOT_EVALUATED",self.retire(old))
        finally:sa.event.remove(self.engine,"after_cursor_execute",after_update)
        self.assertEqual("CLAIMED",self.row(old)["state"])
        self.assertEqual(old.token,self.row(old)["token"])
        self.assertEqual(0,self.count(self.g.reservations))

    def test_all_native_pb1_reservation_routes_retire_only_stale_quote(self):
        self.init()
        for route in ("hard_stop","soft_stop","native_runner"):
            old=self.quote("100");self.now+=timedelta(seconds=60)
            args,risk,_=self.inputs()
            res=dict(attempt_id=route,writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True)
            if route!="native_runner":
                res.update(identity=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,
                    "US_STANDARD","cycle","SELL:HARD_STOP_FULL_EXIT" if route=="hard_stop" else "SELL:SOFT_STOP_LOSS",
                    self.us.trading_date),client_order_key=route)
            if route=="soft_stop":res["risk_witness"]=risk
            result=getattr(self.runtime,"reserve_"+route)(old,**args,**res)
            self.assertEqual("US_PB1_QUOTE_EXPIRED_NOT_EVALUATED",result.status)
            self.assertEqual("QUOTE_EXPIRED",self.row(old)["state"])
        self.assertEqual(0,self.count(self.g.reservations))
        self.assertEqual(0,self.count(self.g.dispatch_journal))
