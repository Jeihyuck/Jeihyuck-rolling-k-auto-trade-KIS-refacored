"""Validation-only: native prepared US protection during blocked Stage4 boundary.

Real isolated PG/native WS fixture, no live network or broker. The test owns
the clock and invokes the existing lanes; this is NOT a production scheduler.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from decimal import Decimal
from threading import Event
from time import perf_counter
import math
import os
import statistics
import unittest

import sqlalchemy as sa
import test_us_prepared_lifecycle as lifecycle
from test_native_quote_runtime_bridge import BridgeFixture
from test_balance_poll import witness
from test_us_session_runtime import at,ack,receipt
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Lane,ClockSource
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery
from trader.compact_core_v4.recovery_budget import BoundaryRecoveryBudget
from trader.compact_core_v4.recovery_cadence import IsolatedRecoveryCadence
from trader.compact_core_v4.recovery_scheduler import IsolatedRecoveryScheduler
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
from trader.settlement.schema import applications


def summary(xs):
    return [round(x,3) for x in (statistics.mean(xs),statistics.median(xs),
        sorted(xs)[math.ceil(.95*len(xs))-1],max(xs))]


class NativeBlockedStage4(BridgeFixture,unittest.TestCase):
    def start(self,n):
        c=lifecycle.PreparedLifecycle("test_full_lifecycle_5")
        c.setUp();self.addCleanup(c.tearDown)
        c.prepare(n);self.c=c;self.engine=c.engine
        self.now=c.now=at(10,25,day=c.us.trading_date)
        self.wire_start(c.runtime,[NativeSubscription(sym,"NASDAQ") for sym in c.held],cap=4)
        self.addCleanup(self.wire_end)
        self.hp=c.holdings();self.source_calls=0
        self.fake=FakeTransport("lost_ack")
        self.clock=[0.0];self.started=c.now
        self.held=c.held;self.submissions=[]

    def refresh(self):
        c=self.c
        def source(scope):
            self.source_calls+=1
            return witness(scope,c.account,c.now,tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in self.hp.proven))
        result=c.runtime.refresh_pb1_balance_source(read_balance=source)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
        return dict(result.snapshots),dict(result.outcomes)

    def quote(self,symbol,mark):
        c=self.c
        # Native exchange and New York/KST raw dual-clock packet, independent
        # receipt clock; route through actual owner, ACK, receiver and DB FIFO.
        self.assertEqual(1,self.receive(c.native_packet(symbol,c.now,mark)).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one(symbol))
        result=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("CLAIMED",result.status)
        claim=result.claim
        self.assertEqual(symbol,claim.item.event.symbol)
        self.assertEqual(ClockSource.NATIVE_EXCHANGE,claim.item.event.clock_source)
        self.assertEqual(c.now.timestamp(),claim.item.event.source_at.timestamp())
        return claim

    def args(self,symbol,mark):
        c=self.c
        _,args=hard_fixture(c.us,mark,symbol=symbol,cycle="cycle-"+symbol,qty=10,orderable=10)
        args.pop("now");args["holdings"]=self.hp
        risk=dict(scope=c.us,symbol=symbol,contract_sha=args["evidence"]["contract_sha"],
            verified_native_risk_row=True,pilot_enabled=False)
        runner=args["evidence"]|dict(verified_high=100.,high_verified=True,trend_state="HEALTHY",
            trend_verified=True,partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
            atr_evidence={"valid":True,"atr14":1.,"two_completed_below_stop":False,"stop":90.})
        return args,risk,runner

    def sell(self,symbol,snapshot,attempt,broker,*,bind):
        c=self.c;rt=c.runtime
        started=perf_counter()
        claim=self.quote(symbol,93)
        args,_,_=self.args(symbol,93)
        ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+symbol,
            "SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",rt.reserve_hard_stop(claim,**args,
            identity=ident,attempt_id=attempt,client_order_key=attempt,writer_term=1,
            custody_snapshot_id=snapshot,verified_fresh_custody=True).status)
        permit=rt.arm_sell(identity=ident,symbol=symbol,attempt_id=attempt,writer_term=1,
            custody_snapshot_id=snapshot,verified_fresh_quote=True)
        self.assertIsNotNone(permit)
        self.assertEqual("FAKE_ACK_LOST",rt.dispatch_sell_fake(permit,self.fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_sell_fake(permit,self.fake,verified_fresh_quote=True))
        self.submissions.append((perf_counter()-started)*1000)
        if bind:
            self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(rt,ident,symbol,attempt,attempt,broker,"SELL"))
        return ident

    def test_actual_native_protection_cadence(self):
        n=int(os.environ.get("CC_V4_STAGE4_CADENCE_LOAD","5"))
        self.assertIn(n,(5,10,15));self.start(n);c=self.c
        snaps,_=self.refresh()
        self.sell(self.held[0],snaps[self.held[0]],"a-old","101",bind=True)
        self.sell(self.held[1],snaps[self.held[1]],"b-unknown","102",bind=False)
        entered=Event();release=Event();boundary_calls=[]
        def read_balance(**kw):
            boundary_calls.append(kw["deadline_monotonic"])
            entered.set()
            self.assertTrue(release.wait(1200),"fixture boundary gate timed out")
            return None
        worker=IsolatedBoundaryRecovery(c.g,read_balance=read_balance,
            read_original=lambda **kw:self.fail("unproven/late boundary balance cannot read book"),
            now=lambda:c.now)
        cadence=IsolatedRecoveryCadence(receipt_runtime=c.runtime.receipts,boundary_worker=worker,
            owner_generation="native-stage4-owner",phase="AM_START",
            current_interval=5,audit_interval=30,boundary_interval=60,clock=lambda:self.clock[0])
        scheduler=IsolatedRecoveryScheduler(c.g)
        full=os.environ.get("CC_V4_STAGE4_CADENCE_FULL")=="1"
        offsets=list(range(0,123*60+1,10)) if full else [0,10,20,30,123*60-30,123*60-20,123*60-10,123*60]
        healthy=self.held[2:];counts={s:0 for s in healthy}
        last={};wall_last={};virtual_gaps=[];wall_gaps=[];signal_ms=[];batch_ms=[]
        digests=[];final=[]
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending=pool.submit(cadence.run_boundary)
            self.assertTrue(entered.wait(10))
            try:
                for offset in offsets:
                    self.clock[0]=float(offset)
                    c.now=self.now=self.started+timedelta(seconds=offset)
                    # Source balances are independent of blocked Stage4
                    # original recovery. Active old orders remain fenced.
                    batch_start=perf_counter()
                    snaps,outcomes=self.refresh()
                    self.assertEqual("BALANCE_ACTIVE_ATTEMPT",outcomes[self.held[0]])
                    self.assertEqual("BALANCE_ACTIVE_ATTEMPT",outcomes[self.held[1]])
                    self.assertEqual(set(healthy),set(snaps))
                    for symbol in healthy:
                        begin=perf_counter()
                        claim=self.quote(symbol,100)
                        args,risk,runner=self.args(symbol,100)
                        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",c.runtime.complete_pb1_hold(claim,**args,
                            risk_witness=risk,runner_evidence=runner,custody_snapshot_id=snaps[symbol]))
                        end=perf_counter()
                        signal_ms.append((end-begin)*1000);counts[symbol]+=1
                        if symbol in last:
                            virtual_gaps.append(offset-last[symbol])
                            wall_gaps.append((end-wall_last[symbol])*1000)
                        last[symbol]=offset;wall_last[symbol]=end
                    batch_ms.append((perf_counter()-batch_start)*1000)
                    self.assertFalse(pending.done())
                    self.assertEqual("LANE_BUSY",cadence.run_boundary().status)
                self.assertEqual(set(counts.values()),{len(offsets)})
                self.assertTrue(all(v<=10000 for v in batch_ms))
                if full:self.assertEqual(10,max(virtual_gaps))
                self.assertFalse(c.runtime._gate.allows_buy(c.us,infinite=False))
                # Even across entry cutoff, new native protective SELLs use
                # the same split protection gate. Stage4 is still blocked.
                c.now=self.now=c.now+timedelta(seconds=1);self.clock[0]+=1
                snaps,_=self.refresh()
                for i,symbol in enumerate(healthy,2):
                    attempt=f"stop-{i:02d}";broker=str(200+i)
                    ident=self.sell(symbol,snaps[symbol],attempt,broker,bind=True)
                    final.append((symbol,broker))
                    for qty in (4,10):
                        d=c.runtime.receipts.receive(identity=ident,symbol=symbol,attempt_id=attempt,
                            observation=receipt(ident,attempt,broker,"SELL",10,qty,"93.00"),authoritative_fill=True)
                        digests.append(d)
                lease=scheduler.active_lease(scope=c.us,budget=BoundaryRecoveryBudget(self.clock[0]+2,lambda:self.clock[0]))
                self.assertEqual(("a-old",),lease.attempt_ids)
                self.assertEqual("RAN",cadence.run_current().status)
                self.assertEqual("NOT_DUE",cadence.run_current().status)
                for _ in range(5):
                    self.clock[0]+=5;c.now=self.now=c.now+timedelta(seconds=5)
                    self.assertEqual("RAN",cadence.run_current().status)
                    self.assertEqual("NOT_DUE",cadence.run_current().status)
                self.assertFalse(pending.done())
                self.assertEqual(n-2,c.count(applications))
                self.assertEqual(0,c.count(c.g.cancel_proofs))
                self.assertEqual(1,len(boundary_calls))
            finally:release.set()
            done=pending.result(timeout=15)
        self.assertEqual("RAN",done.status)
        self.assertEqual(("DEFERRED_BUDGET",),done.result.outcomes)
        self.assertEqual("RECOVERY_BATCH_RECORDED",done.result.finalization)
        self.assertEqual("NOT_DUE",cadence.run_boundary().status)
        self.assertIsNone(scheduler.active_lease(scope=c.us,budget=BoundaryRecoveryBudget(self.clock[0]+2,lambda:self.clock[0])))
        self.assertEqual(["a-old","b-unknown"]+[f"stop-{i:02d}" for i in range(2,n)],self.fake.requests)
        with c.engine.connect() as db:
            rows=db.execute(sa.select(c.g.reservations.c.attempt_id,c.g.reservations.c.terminal,c.g.reservations.c.filled)).all()
            self.assertIn(("a-old",False,0),rows);self.assertIn(("b-unknown",False,0),rows)
            self.assertEqual(n-2,sum(done and filled==10 for _,done,filled in rows))
            self.assertCountEqual([(10,Decimal(930))]*(n-2),
                db.execute(sa.select(applications.c.applied_qty,applications.c.applied_notional)).all())
            self.assertEqual(n,c.count(c.g.dispatch_journal))
        # Stop old native socket, reopen same durable session and replay the
        # original receipts. The two deliberately unresolved old orders stay
        # unresolved; do not fabricate terminal cash or close success.
        self.wire_end()
        hp=verify_holdings(scope=c.us,broker_rows=tuple(BrokerHolding(c.us,s,10,10) for s in self.held[:2]),
            ledger_rows=tuple(OwnershipWitness(c.us,s,"US_STANDARD","cycle-"+s,10) for s in self.held[:2]),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        c.restart(hp,c.expected)
        for digest in digests:self.assertEqual("APPLIED",c.runtime.receipts.drain(digest))
        c.now=self.now=at(13,0,day=c.us.trading_date)
        broker=FinalBrokerSnapshot(c.us,c.now,"c"*64,True,True,"USD",Decimal(500+930*(n-2)),
            tuple(FinalBrokerHolding(s,10,10) for s in self.held[:2]))
        original=FinalOrderSnapshot(c.us,c.now,"d"*64,True,(
            FinalOrder(self.held[0],"NASD","101","SELL",10,0,0,10,Decimal(0)),
            *(FinalOrder(s,"NASD",b,"SELL",10,10,0,0,Decimal(930)) for s,b in final)))
        result=c.runtime.review_close(expected_holdings=frozenset(self.held[:2]),day_exit_symbols=frozenset(),
            broker_snapshot=broker,original_orders=original)
        self.assertEqual("REVIEW_REQUIRED",result.state)
        self.assertEqual(n-2,c.count(applications));self.assertEqual(n,c.count(c.g.dispatch_journal))
        print("NATIVE_STAGE4_CADENCE",dict(load=n,full=full,virtual_outage_s=7380,ticks=len(offsets),
            healthy_symbols=len(healthy),hold_count=sum(counts.values()),source_calls=self.source_calls,
            native_exchange_proof=True,hold_wall_ms=summary(signal_ms),full_batch_wall_ms=summary(batch_ms),
            completion_wall_gap_ms=summary(wall_gaps),completion_virtual_gap_s=max(virtual_gaps),
            fake_submit_wall_ms=summary(self.submissions[2:]),fake_sells=n,duplicates=0,unresolved=2,
            close_review=result.state),flush=True)
