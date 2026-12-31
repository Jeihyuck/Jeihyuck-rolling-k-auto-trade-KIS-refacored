"""Actual old native generation reconnect advisory behavior, validation-only."""
from datetime import timedelta
from time import monotonic
import os
import unittest

import sqlalchemy as sa

import test_us_prepared_lifecycle as prepared
import test_native_quote_runtime_bridge as bridge_fixture
from test_balance_poll import witness
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.execution_state import SemanticActionIdentity


class StaleGenerationBaseline(unittest.TestCase,bridge_fixture.BridgeFixture):
    def setUp(self):
        self.n=int(os.getenv("CC_V4_STALE_GEN_LOAD","5"))
        self.f=prepared.PreparedLifecycle("test_full_lifecycle_"+str(self.n))
        self.f.setUp();self.f.prepare(self.n)
        self.runtime=self.f.runtime;self.engine=self.f.engine;self.now=self.f.now
        self.scope=self.f.us;self.g=self.f.g;self.syms=self.f.held
        self.hp=self.f.holdings()
        res=self.runtime.refresh_pb1_balance_source(read_balance=lambda scope:witness(scope,self.f.account,self.now,
            tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in self.hp.proven)))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",res.source_status)
        self.snaps=dict(res.snapshots)
        self.assertEqual(self.n,len(self.snaps))
        self.subs=tuple(NativeSubscription(s,"NASDAQ") for s in self.syms)
        self.wire_start(self.runtime,self.subs,term=1,cap=4)

    def tearDown(self):
        self.wire_end();self.f.tearDown()

    def quote(self,symbol,mark=100):
        frame=self.f.native_packet(symbol,self.now-timedelta(seconds=1),mark)
        self.assertEqual(1,self.receive(frame).queued)
        return frame

    def offer(self,symbol,mark=100):
        self.quote(symbol,mark)
        self.assertEqual("QUEUED",self.bridge.dispatch_one(symbol))

    def reconnect(self):
        self.assertTrue(self.s.stop())
        self.wire_start(self.runtime,self.subs,term=2,cap=4)

    def row(self,identity):
        e=self.runtime._inbox.events
        with self.engine.connect() as db:
            return dict(db.execute(sa.select(e).where(e.c.identity==identity)).mappings().one())

    def rows(self):
        e=self.runtime._inbox.events
        with self.engine.connect() as db:
            return [dict(r) for r in db.execute(sa.select(e).where(e.c.lane_key==self.runtime._inbox.key(self.scope,Lane.PB1_PROTECTION)).order_by(e.c.id)).mappings()]

    def hard_args(self,symbol,mark=93):
        _,args=hard_fixture(self.scope,mark,symbol=symbol,cycle="cycle-"+symbol)
        args.pop("now");args["holdings"]=self.hp
        return args

    def hold(self,claim):
        sym=claim.item.event.symbol;args=self.hard_args(sym,100)
        risk=dict(scope=self.scope,symbol=sym,contract_sha=args["evidence"]["contract_sha"],verified_native_risk_row=True,pilot_enabled=False)
        runner=args["evidence"]|dict(verified_high=100.,high_verified=True,trend_state="HEALTHY",trend_verified=True,
            partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
            atr_evidence={"valid":True,"atr14":1.,"two_completed_below_stop":False,"stop":90.})
        return self.runtime.complete_pb1_hold(claim,**args,risk_witness=risk,runner_evidence=runner,custody_snapshot_id=self.snaps[sym])

    def urgent(self,symbol):
        self.quote(symbol,93)
        result=self.bridge.claim_urgent_native_hard_stop(symbol,term=1,**self.hard_args(symbol))
        self.assertEqual("CLAIMED_URGENT_HARD_STOP",result.status)
        return result.claim

    def test_old_unstarted_fifo_capacity_blocks_current_generation(self):
        for _ in range(4):
            for sym in self.syms:self.offer(sym)
        old=self.rows();self.assertEqual(self.n*4,len(old))
        self.assertTrue(all(r["state"]=="PENDING" and not r["us_protection_started"] and not r["urgent_hard"] for r in old))
        self.reconnect()
        for sym in self.syms:
            self.quote(sym)
            self.assertEqual("SYMBOL_BACKPRESSURE",self.bridge.dispatch_one(sym))
        count=0;first_current=None;current=0;st=monotonic()
        lane=self.runtime._inbox.lanes;k=self.runtime._inbox.key(self.scope,Lane.PB1_PROTECTION)
        for _ in range(self.n*5):
            result=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
            if result.status=="STALE_NATIVE_CLAIM_RETIRED":
                count+=1
                with self.engine.connect() as db:
                    cursor=db.execute(sa.select(lane.c.last_claimed_symbol).where(lane.c.key==k)).scalar_one()
                self.assertIn(self.bridge.dispatch_one(cursor),("QUEUED","EMPTY"))
            else:
                self.assertEqual("CLAIMED",result.status)
                self.assertEqual("g2",result.claim.item.event.generation)
                if first_current is None:first_current=count
                self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(result.claim))
                current+=1
        self.assertEqual(self.n*4,count);self.assertEqual(self.n,current)
        self.assertGreaterEqual(first_current,self.n)
        after={r["identity"]:r for r in self.rows()}
        self.assertTrue(all(after[r["identity"]]["state"]=="DONE" and after[r["identity"]]["no_order_reason"] is None for r in old))
        self.assertEqual(0,self.f.count(self.g.reservations))
        print("STALE_GENERATION_BASELINE_BACKLOG",dict(load=self.n,old_rows=len(old),new_backpressure=self.n,
            generic_done=count,first_current_after=first_current,native_hold=current,elapsed_ms=(monotonic()-st)*1000,duplicates=0),flush=True)

    def test_old_started_and_urgent_marker_retired_without_no_send_evidence(self):
        a,b=self.syms[:2]
        self.offer(a)
        started=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        self.assertTrue(self.runtime._inbox.finish(started,retry=True))
        urgent=self.urgent(b)
        self.assertTrue(self.runtime._inbox.finish(urgent,retry=True))
        self.assertTrue(self.row(started.identity)["us_protection_started"])
        self.assertTrue(self.row(urgent.identity)["urgent_hard"])
        self.reconnect()
        for sym in (a,b,*self.syms[2:]):self.offer(sym)
        stale=0;current=0
        for _ in range(self.n+2):
            outcome=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
            if outcome.status=="STALE_NATIVE_CLAIM_RETIRED":stale+=1
            else:
                self.assertEqual("CLAIMED",outcome.status)
                self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(outcome.claim));current+=1
        for claim in (started,urgent):
            row=self.row(claim.identity)
            self.assertEqual("DONE",row["state"])
            self.assertIsNone(row["no_order_reason"])
        self.assertEqual(2,stale);self.assertEqual(self.n,current)
        print("STALE_GENERATION_BASELINE_STARTED_URGENT",dict(load=self.n,started_generic_done=True,urgent_generic_done=True,
            no_send_evidence=False,healthy_current=current,duplicates=0),flush=True)

    def test_actual_possible_send_link_and_adversarial_requeued_advisory(self):
        symbol=self.syms[0]
        old=self.urgent(symbol)
        args=self.hard_args(symbol)
        identity=SemanticActionIdentity("practice",self.f.account,"US",self.scope.epoch,"US_STANDARD","cycle-"+symbol,
            "SELL:HARD_STOP_FULL_EXIT",self.scope.trading_date)
        r=self.runtime.reserve_hard_stop(old,**args,identity=identity,attempt_id="prior-lost",client_order_key="prior-lost",
            writer_term=1,custody_snapshot_id=self.snaps[symbol],verified_fresh_custody=True)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",r.status)
        permit=self.runtime.arm_sell(identity=identity,symbol=symbol,attempt_id="prior-lost",writer_term=1,
            custody_snapshot_id=self.snaps[symbol],verified_fresh_quote=True)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual(["prior-lost"],fake.requests)
        self.assertEqual("DONE",self.row(old.identity)["state"])
        e=self.runtime._inbox.events
        # Adversarial exact stale legacy inconsistency, not claimed to arise
        # from today's atomic handoff: requeued event but actual order/attempt
        # and possible-send evidence still exist. Never execute it.
        with self.engine.begin() as db:
            self.assertEqual(1,db.execute(e.update().where(e.c.identity==old.identity).values(state="PENDING",token=None,term=None)).rowcount)
        self.reconnect()
        for sym in self.syms[1:]:self.offer(sym)
        self.assertEqual("STALE_NATIVE_CLAIM_RETIRED",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
        self.assertEqual("DONE",self.row(old.identity)["state"]);self.assertIsNone(self.row(old.identity)["no_order_reason"])
        for _ in self.syms[1:]:
            current=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
            self.assertEqual("CLAIMED",current.status);self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(current.claim))
        self.assertEqual(1,self.f.count(self.g.reservations));self.assertEqual(1,self.f.count(self.g.dispatch_journal))
        self.assertEqual(["prior-lost"],fake.requests)
        print("STALE_GENERATION_BASELINE_POSSIBLE_SEND",dict(load=self.n,adversarial_requeued=True,actual_possible_send=True,
            generic_done=True,linked_reservation_retained=True,other_native_hold=self.n-1,fake_requests=1,duplicates=0),flush=True)
