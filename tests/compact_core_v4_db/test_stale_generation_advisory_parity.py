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


@unittest.skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1","actual PG native retirement gate")
class StaleGenerationParity(unittest.TestCase,bridge_fixture.BridgeFixture):
    def setUp(self):
        self.n=int(os.getenv("CC_V4_STALE_GEN_LOAD","5"))
        self.baseline=os.getenv("CC_V4_STALE_GEN_BASELINE")=="1"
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
        self.reconnect();st=monotonic()
        for sym in self.syms:
            self.quote(sym)
            self.assertEqual("SYMBOL_BACKPRESSURE" if self.baseline else "QUEUED",self.bridge.dispatch_one(sym))
        count=0;first_current=None;first_current_elapsed=None;current=0
        lane=self.runtime._inbox.lanes;k=self.runtime._inbox.key(self.scope,Lane.PB1_PROTECTION)
        for _ in range(self.n*(5 if self.baseline else 1)):
            result=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
            if result.status=="STALE_NATIVE_CLAIM_RETIRED":
                count+=1
                with self.engine.connect() as db:
                    cursor=db.execute(sa.select(lane.c.last_claimed_symbol).where(lane.c.key==k)).scalar_one()
                self.assertIn(self.bridge.dispatch_one(cursor),("QUEUED","EMPTY"))
            else:
                self.assertEqual("CLAIMED",result.status)
                self.assertEqual("g2",result.claim.item.event.generation)
                first=first_current is None
                if first:first_current=count
                self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(result.claim))
                if first:first_current_elapsed=(monotonic()-st)*1000
                current+=1
        self.assertEqual(self.n*4 if self.baseline else 0,count);self.assertEqual(self.n,current)
        self.assertEqual(self.n*4 if self.baseline else 0,first_current)
        after={r["identity"]:r for r in self.rows()}
        state="DONE" if self.baseline else "QUOTE_EXPIRED"
        reason=None if self.baseline else "US_PB1_NATIVE_GENERATION_RETIRED_NOT_EVALUATED"
        self.assertTrue(all(after[r["identity"]]["state"]==state and after[r["identity"]]["no_order_reason"]==reason for r in old))
        self.assertEqual(0,self.f.count(self.g.reservations))
        print("STALE_GENERATION_PAIRED_BACKLOG",dict(load=self.n,baseline=self.baseline,old_rows=len(old),new_backpressure=self.n if self.baseline else 0,
            generic_done=count,explicit_retired=0 if self.baseline else len(old),first_current_after=first_current,first_current_elapsed_ms=first_current_elapsed,native_hold=current,elapsed_ms=(monotonic()-st)*1000,duplicates=0),flush=True)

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
            self.assertEqual("DONE" if self.baseline else "QUOTE_EXPIRED",row["state"])
            self.assertEqual(None if self.baseline else "US_PB1_NATIVE_GENERATION_RETIRED_NOT_EVALUATED",row["no_order_reason"])
        self.assertEqual(2,stale);self.assertEqual(self.n,current)
        print("STALE_GENERATION_PAIRED_STARTED_URGENT",dict(load=self.n,baseline=self.baseline,started_generic_done=self.baseline,urgent_generic_done=self.baseline,
            explicit_retired=not self.baseline,healthy_current=current,duplicates=0),flush=True)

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
        for sym in self.syms:self.offer(sym)
        first=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("STALE_NATIVE_CLAIM_RETIRED" if self.baseline else "STALE_NATIVE_CLAIM_UNCERTAIN",first.status)
        self.assertEqual("DONE" if self.baseline else "CLAIMED",self.row(old.identity)["state"])
        self.assertIsNone(self.row(old.identity)["no_order_reason"])
        current_count=0
        for _ in range(self.n if self.baseline else self.n-1):
            current=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
            self.assertEqual("CLAIMED",current.status)
            if current.claim.item.event.symbol==symbol:
                self.assertTrue(self.baseline)
                # Prior actual active reservation remains; no new dispatch.
                continue
            self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(current.claim));current_count+=1
        self.assertEqual(self.n-1,current_count)
        self.assertEqual(1,self.f.count(self.g.reservations));self.assertEqual(1,self.f.count(self.g.dispatch_journal))
        self.assertEqual(["prior-lost"],fake.requests)
        print("STALE_GENERATION_PAIRED_POSSIBLE_SEND",dict(load=self.n,baseline=self.baseline,adversarial_requeued=True,actual_possible_send=True,
            generic_done=self.baseline,retained_claim=not self.baseline,linked_reservation_retained=True,other_native_hold=self.n-1,fake_requests=1,duplicates=0),flush=True)


@unittest.skipIf(os.getenv("CC_V4_STALE_GEN_BASELINE")=="1","candidate-only exact proof")
class StaleGenerationNegatives(StaleGenerationParity):
    test_old_unstarted_fifo_capacity_blocks_current_generation=None
    test_old_started_and_urgent_marker_retired_without_no_send_evidence=None
    test_actual_possible_send_link_and_adversarial_requeued_advisory=None

    def test_retained_claim_recovers_only_after_actual_fresh_successor(self):
        symbol=self.syms[0];self.offer(symbol)
        old=self.rows()[0]
        self.reconnect()
        self.assertEqual("STALE_NATIVE_CLAIM_UNCERTAIN",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
        self.assertEqual("CLAIMED",self.row(old["identity"])["state"])
        self.assertIsNone(self.row(old["identity"])["no_order_reason"])
        self.offer(symbol)
        self.assertEqual("QUOTE_EXPIRED",self.row(old["identity"])["state"])
        fresh=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("CLAIMED",fresh.status)
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(fresh.claim))
        self.assertEqual(0,self.f.count(self.g.reservations))

    def test_unknown_registered_history_remains_claimed(self):
        from hashlib import sha256
        symbol=self.syms[0];self.offer(symbol);old=self.rows()[0]
        self.reconnect()
        reg=self.s.registry;key=reg.key(self.scope);generation=sha256(b"g1").hexdigest()
        with self.engine.begin() as db:
            self.assertEqual(1,db.execute(reg.generations.delete().where(reg.generations.c.key==key,
                reg.generations.c.generation_key==generation)).rowcount)
        self.offer(symbol)
        self.assertEqual("STALE_NATIVE_CLAIM_UNCERTAIN",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
        self.assertEqual("CLAIMED",self.row(old["identity"])["state"])
        self.assertIsNone(self.row(old["identity"])["no_order_reason"])

    def test_same_registered_generation_native_subscription_floor(self):
        symbol=self.syms[0];self.offer(symbol);old=self.rows()[0]
        self.assertTrue(self.s.gate.revoke_subscription(self.s.owner,symbol))
        self.assertTrue(self.s.gate.acknowledge(self.s.owner,symbol,exchange="NASDAQ",native_ack_verified=True))
        self.offer(symbol)
        self.assertEqual("STALE_NATIVE_CLAIM_RETIRED",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
        self.assertEqual("QUOTE_EXPIRED",self.row(old["identity"])["state"])
        self.assertEqual("US_PB1_NATIVE_GENERATION_RETIRED_NOT_EVALUATED",self.row(old["identity"])["no_order_reason"])
        current=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("CLAIMED",current.status)
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(current.claim))

    def test_orphan_evidence_same_cycle_keeps_stale_advisory(self):
        from trader.settlement.schema import evidence
        symbol=self.syms[0];self.offer(symbol);old=self.rows()[0]
        with self.engine.begin() as db:
            db.execute(evidence.insert().values(evidence_id="orphan",settlement_key="unknown",env="practice",
                market="US",account_scope=self.f.account,trading_epoch_id=self.scope.epoch,strategy_owner="US_STANDARD",
                position_cycle_id="cycle-"+symbol,client_order_key="orphan",broker_trade_date=self.scope.trading_date,
                exchange="NASD",broker_order_no="orphan",side="SELL",evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL",
                evidence_digest="synthetic",confirmed_cumulative_qty=1,currency="USD"))
        self.reconnect();self.offer(symbol)
        self.assertEqual("STALE_NATIVE_CLAIM_UNCERTAIN",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
        self.assertEqual("CLAIMED",self.row(old["identity"])["state"])
        self.assertIsNone(self.row(old["identity"])["no_order_reason"])
        self.offer(self.syms[1])
        fresh=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("CLAIMED",fresh.status)
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(fresh.claim))

    def test_backpressure_writer_nowait_no_mutation_then_exact_retry(self):
        symbol=self.syms[0]
        for _ in range(4):self.offer(symbol)
        old=self.rows();self.reconnect();self.quote(symbol)
        with self.engine.begin() as other:
            other.execute(sa.select(self.g.writer).where(self.g.writer.c.market=="US",self.g.writer.c.account==self.f.account)
                          .with_for_update()).all()
            self.assertEqual("SYMBOL_BACKPRESSURE",self.bridge.dispatch_one(symbol))
            self.assertEqual(old,self.rows())
        self.assertEqual("QUEUED",self.bridge.dispatch_one(symbol))
        self.assertTrue(all(self.row(r["identity"])["state"]=="QUOTE_EXPIRED" for r in old))
        fresh=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("CLAIMED",fresh.status);self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(fresh.claim))

    def test_local_source_revoked_during_proof_rolls_back(self):
        from unittest.mock import patch
        from trader.compact_core_v4 import us_stale_generation_advisory as mod
        symbol=self.syms[0]
        for _ in range(4):self.offer(symbol)
        old=self.rows();self.reconnect();self.quote(symbol)
        real=mod._no_economic_link;called=[]
        def revoke(*args,**kw):
            result=real(*args,**kw);called.append(result);self.s.gate.quarantine(self.s.owner);return result
        with patch.object(mod,"_no_economic_link",side_effect=revoke):
            self.assertEqual("SYMBOL_BACKPRESSURE",self.bridge.dispatch_one(symbol))
        self.assertEqual([True],called);self.assertEqual(old,self.rows())
        self.assertTrue(self.s.stop());self.wire_start(self.runtime,self.subs,term=3,cap=4)
        self.offer(symbol)
        self.assertTrue(all(self.row(r["identity"])["state"]=="QUOTE_EXPIRED" for r in old))
        fresh=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("CLAIMED",fresh.status);self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(fresh.claim))
