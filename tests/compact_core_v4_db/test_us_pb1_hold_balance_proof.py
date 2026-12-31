"""Native ordinary HOLD may complete only against current durable custody.

All source callbacks, accounts, bars and quotes are synthetic. This is a
product-entry-point replay on the isolated database, never a live KIS call.
"""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import importlib.util
import os
import random
import statistics
from time import perf_counter_ns
from unittest.mock import patch
import unittest

import sqlalchemy as sa

from trader.compact_core_v4.completed_bars import CompletedBar, IncrementalBarWindow
from trader.compact_core_v4.decision_events import DecisionEvent, EventKind, Lane
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
import test_us_pb1_hold_runtime as fixture
from test_balance_poll import witness
from test_us_session_gate import plan


class USHoldBalanceProof(unittest.TestCase):
    setup_case=fixture.USPB1HoldRuntime.setup_case
    cleanup_case=fixture.USPB1HoldRuntime.cleanup_case
    inputs=fixture.USPB1HoldRuntime.inputs
    offer_claim=fixture.USPB1HoldRuntime.offer_claim
    hard=fixture.USPB1HoldRuntime.hard

    def start(self,n=5):
        self.setup_case(n)
        self.candidates=tuple(f"BUY{i}" for i in range(8))
        self.work=replace(self.work,observation_candidates=frozenset(self.candidates),entry_candidates=frozenset(self.candidates))
        self.reopen()
        e=self.rt._inbox
        with self.engine.begin() as db:
            db.execute(e.lanes.update().where(e.lanes.c.key==e.key(self.s,Lane.ENTRY)).values(capacity=8))
        self.calls=0

    def reopen(self):
        self.engine.dispose()
        self.g=IsolatedReservationGateway(self.engine)
        self.buy=IsolatedBuyCashGate(self.g)
        self.rt=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=plan(self.s),workset=self.work,
            clock=lambda:self.now,writer_term=1)

    def native_get(self,scope,rows=None,**changes):
        self.calls+=1
        self.assertEqual(self.s,scope)
        rows=tuple(CustodyRow(s,10,10) for s in self.symbols) if rows is None else rows
        return replace(witness(scope,self.account,self.now,rows),**changes)

    def refresh(self,rows=None,**changes):
        return self.rt.refresh_pb1_balance_source(read_balance=lambda s:self.native_get(s,rows,**changes))

    def hold(self,claim,args,risk,runner,snapshot):
        return self.rt.complete_pb1_hold(claim,**args,risk_witness=risk,runner_evidence=runner,
            custody_snapshot_id=snapshot)

    def state(self,claim):
        e=self.rt._inbox.events
        with self.engine.connect() as db:
            return db.execute(sa.select(e.c.state).where(e.c.identity==claim.identity)).scalar_one()

    def no_orders(self):
        with self.engine.connect() as db:
            for t in (self.g.reservations,self.buy.reserved,self.g.dispatch_journal):
                self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(t)).scalar_one())

    def test_skipped_source_reuses_current_proof_but_failure_and_partial_do_not(self):
        self.start()
        try:
            snapshots=dict(self.refresh().snapshots); self.assertEqual(5,len(snapshots))
            sym=self.symbols[0]
            for seq in (1,2):
                self.now+=timedelta(seconds=1)
                self.reopen()
                c,a,r,u=self.offer_claim(sym,100,seq)
                self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(c,a,r,u,snapshots[sym]))
                self.assertEqual("NO_ORDER",self.state(c))
            self.assertEqual(1,self.calls) # intentional scheduling skip: no new source call
            c,a,r,u=self.offer_claim(sym,100,3)
            self.assertEqual("BALANCE_SOURCE_UNVERIFIED",self.refresh(complete=False).source_status)
            self.assertEqual("US_PROTECTION_HOLD_UNPROVEN",self.hold(c,a,r,u,snapshots[sym]))
            self.assertEqual("CLAIMED",self.state(c))
            self.now+=timedelta(seconds=1); self.reopen()
            self.assertEqual("BALANCE_RETRY_DEFERRED",self.refresh().source_status)
            self.assertEqual("US_PROTECTION_HOLD_UNPROVEN",self.hold(c,a,r,u,snapshots[sym]))
            self.assertEqual(2,self.calls)
            self.now+=timedelta(seconds=4)
            fresh=dict(self.refresh().snapshots)
            self.assertEqual(5,len(fresh))
            self.assertNotEqual(snapshots[sym],fresh[sym])
            self.assertEqual("US_PROTECTION_HOLD_UNPROVEN",self.hold(c,a,r,u,snapshots[sym]))
            self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(c,a,r,u,fresh[sym]))
            self.assertEqual("NO_ORDER",self.state(c));self.no_orders()
        finally:self.cleanup_case()

    def test_timeout_then_complete_empty_is_not_a_missing_source_or_holding_proof(self):
        self.start()
        try:
            snapshots=dict(self.refresh().snapshots);sym=self.symbols[0]
            c,a,r,u=self.offer_claim(sym,100)
            def failed(scope):
                self.calls+=1
                raise TimeoutError("fixture native GET timeout")
            self.assertEqual("BALANCE_SOURCE_UNVERIFIED",self.rt.refresh_pb1_balance_source(read_balance=failed).source_status)
            self.assertEqual("US_PROTECTION_HOLD_UNPROVEN",self.hold(c,a,r,u,snapshots[sym]))
            self.now+=timedelta(seconds=5)
            empty=self.refresh(())
            self.assertEqual("BALANCE_SOURCE_VERIFIED",empty.source_status)
            self.assertEqual((),empty.snapshots)
            self.assertEqual({"BALANCE_SYMBOL_MISSING"},set(dict(empty.outcomes).values()))
            self.assertEqual("US_PROTECTION_HOLD_UNPROVEN",self.hold(c,a,r,u,snapshots[sym]))
            self.assertEqual("CLAIMED",self.state(c))
            fresh=dict(self.refresh().snapshots)
            self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(c,a,r,u,fresh[sym]))
            self.no_orders()
        finally:self.cleanup_case()

    def test_new_full_source_omitting_symbol_does_not_reuse_older_same_clock_token(self):
        self.start()
        try:
            snapshots=dict(self.refresh().snapshots); sym,sibling=self.symbols[:2]
            c,a,r,u=self.offer_claim(sym,100)
            result=self.refresh(tuple(CustodyRow(s,10,10) for s in self.symbols if s!=sym))
            self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
            self.assertEqual("BALANCE_SYMBOL_MISSING",dict(result.outcomes)[sym])
            self.assertEqual("US_PROTECTION_HOLD_UNPROVEN",self.hold(c,a,r,u,snapshots[sym]))
            self.assertEqual("CLAIMED",self.state(c))
            c2,a2,r2,u2=self.offer_claim(sibling,100)
            self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(c2,a2,r2,u2,dict(result.snapshots)[sibling]))
            fresh=dict(self.refresh().snapshots)
            self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(c,a,r,u,fresh[sym]))
            self.no_orders()
        finally:self.cleanup_case()

    def test_expired_snapshot_qty_owner_receipt_and_uncertain_order_never_hold(self):
        self.start()
        try:
            sym=self.symbols[0]
            snapshots=dict(self.refresh().snapshots)
            self.now+=timedelta(seconds=30)
            c,a,r,u=self.offer_claim(sym,100)
            self.assertEqual("US_PROTECTION_HOLD_UNPROVEN",self.hold(c,a,r,u,snapshots[sym]))
            fresh=dict(self.refresh().snapshots); sid=fresh[sym]
            g=self.g; inv=g.custody; b=g.binding; rec=g.receipts
            where=sa.and_(inv.c.market=="US",inv.c.account==self.account,inv.c.symbol==sym)
            self.assertEqual("US_PROTECTION_HOLD_UNPROVEN",self.hold(c,a,r,u,"wrong"))
            with self.engine.begin() as db:
                original=dict(db.execute(sa.select(inv).where(where)).mappings().one())
            for changes in (dict(holding=9,orderable=9),dict(uncertain=True),
                            dict(revision=original["revision"]+1),
                            *(dict(account_source_proof=original["account_source_proof"]|{k:v})
                              for k,v in (("owner","OTHER"),("epoch","OTHER"),("date","2026-12-23"),
                                  ("term",2),("source_token","f"*32),("source_digest","f"*64),("rows_sha256","f"*64),
                                  ("revision",True),("holding",10.0),
                                  ("orderable",10.0)))):
                with self.engine.begin() as db:db.execute(inv.update().where(where).values(**changes))
                self.assertEqual("US_PROTECTION_HOLD_UNPROVEN",self.hold(c,a,r,u,sid),changes)
                with self.engine.begin() as db:db.execute(inv.update().where(where).values(**dict((k,original[k]) for k in changes)))
            with self.engine.begin() as db:
                db.execute(b.insert().values(market="US",account=self.account,epoch=self.s.epoch,owner="US_STANDARD",lifecycle="rebound",symbol=sym))
            self.assertEqual("US_PROTECTION_HOLD_UNPROVEN",self.hold(c,a,r,u,sid))
            with self.engine.begin() as db:
                db.execute(b.delete().where(b.c.lifecycle=="rebound"))
                db.execute(rec.insert().values(market="US",account=self.account,symbol=sym,attempt_id="late",
                    digest="a"*64,body={},state="PENDING"))
            # Stage absence is now denied before the older generic HOLD
            # guard. A bare APPLIED label on an empty orphan body never
            # establishes any original action/attempt/receipt lineage.
            self.assertEqual("US_RUNNER_EVIDENCE_UNPROVEN",self.hold(c,a,r,u,sid))
            self.assertEqual("CLAIMED",self.state(c));self.no_orders()
            with self.engine.begin() as db:
                self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(g.attempts).where(
                    g.attempts.c.attempt_id=="late")).scalar_one())
                self.assertEqual({},db.execute(sa.select(rec.c.body).where(rec.c.digest=="a"*64)).scalar_one())
                self.assertEqual(1,db.execute(rec.update().where(rec.c.digest=="a"*64).values(state="APPLIED")).rowcount)
            self.assertEqual("US_RUNNER_EVIDENCE_UNPROVEN",self.hold(c,a,r,u,sid))
            self.assertEqual("CLAIMED",self.state(c));self.no_orders()
            with self.engine.begin() as db:
                # Remove only the synthetic fixture contradiction; no
                # product cleanup or APPLIED-receipt release is introduced.
                self.assertEqual(1,db.execute(rec.delete().where(rec.c.digest=="a"*64,
                    rec.c.attempt_id=="late",rec.c.market=="US",rec.c.account==self.account,rec.c.symbol==sym)).rowcount)
            self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(c,a,r,u,sid))
            self.no_orders()
            print("RUNNER_EMPTY_APPLIED_ORPHAN_HOLD_DENIED",dict(pending_denied=True,applied_empty_denied=True,
                original_attempt_absent=True,fixture_only_removed=True,valid_hold=True,duplicates=0),flush=True)
        finally:self.cleanup_case()

    def test_existing_unresolved_protective_attempt_never_becomes_hold(self):
        from trader.execution_state import SemanticActionIdentity
        from trader.compact_core_v4.preio_fence import FakeTransport
        self.start()
        try:
            snapshots=dict(self.refresh().snapshots);sym=self.symbols[0]
            c,a,_,_=self.offer_claim(sym,93)
            ident=SemanticActionIdentity("practice",self.account,"US",self.s.epoch,"US_STANDARD",
                "cycle-"+sym,"SELL:HARD_STOP_FULL_EXIT",self.s.trading_date)
            res=dict(identity=ident,attempt_id="pending-stop",client_order_key="pending-stop",writer_term=1,
                     custody_snapshot_id=snapshots[sym],verified_fresh_custody=True)
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.rt.reserve_hard_stop(c,**a,**res).status)
            permit=self.rt.arm_sell(identity=ident,symbol=sym,attempt_id="pending-stop",writer_term=1,
                custody_snapshot_id=snapshots[sym],verified_fresh_quote=True)
            self.assertIsNotNone(permit)
            fake=FakeTransport("lost_ack")
            self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
            self.reopen();self.now+=timedelta(seconds=1)
            c2,a2,r2,u2=self.offer_claim(sym,100,2)
            self.assertEqual("US_PROTECTION_HOLD_UNPROVEN",self.hold(c2,a2,r2,u2,snapshots[sym]))
            self.assertEqual("CLAIMED",self.state(c2))
            sibling=self.symbols[1]
            c3,a3,r3,u3=self.offer_claim(sibling,100,2)
            self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(c3,a3,r3,u3,snapshots[sibling]))
            self.assertEqual("NO_ORDER",self.state(c3))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
            self.assertEqual(["pending-stop"],fake.requests)
            with self.engine.connect() as db:
                self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(self.g.reservations)).scalar_one())
        finally:self.cleanup_case()

    def test_cannot_refresh_expired_observation_by_rewriting_timestamp(self):
        self.start()
        try:
            snapshots=dict(self.refresh().snapshots);sym=self.symbols[0]
            self.now+=timedelta(seconds=30)
            c,a,r,u=self.offer_claim(sym,100)
            inv=self.g.custody;where=sa.and_(inv.c.market=="US",inv.c.account==self.account,inv.c.symbol==sym)
            with self.engine.begin() as db:
                proof=db.execute(sa.select(inv.c.account_source_proof).where(where)).scalar_one()
                db.execute(inv.update().where(where).values(account_source_proof=proof|{"observed":self.now.isoformat()}))
            self.assertEqual("US_PROTECTION_HOLD_UNPROVEN",self.hold(c,a,r,u,snapshots[sym]))
            self.assertEqual("CLAIMED",self.state(c))
            from trader.compact_core_v4.balance_custody_evidence import account_source_digest
            fabricated=account_source_digest(self.s,1,proof["source_token"],self.now.isoformat(),proof["rows_sha256"])
            with self.engine.begin() as db:
                db.execute(inv.update().where(where).values(account_source_proof=proof|{"observed":self.now.isoformat(),"source_digest":fabricated}))
            self.assertEqual("US_PROTECTION_HOLD_UNPROVEN",self.hold(c,a,r,u,snapshots[sym]))
            self.assertEqual("CLAIMED",self.state(c))
            fresh=dict(self.refresh().snapshots)
            self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(c,a,r,u,fresh[sym]))
            self.no_orders()
        finally:self.cleanup_case()

    def test_successful_unapplied_source_fences_older_witness_even_same_observed_at(self):
        self.start()
        try:
            snapshots=dict(self.refresh().snapshots);sym=self.symbols[0]
            c,a,r,u=self.offer_claim(sym,100)
            self.assertEqual("BALANCE_SOURCE_VERIFIED",self.rt.poll_balance_source(read_balance=self.native_get).status)
            self.assertEqual("US_PROTECTION_HOLD_UNPROVEN",self.hold(c,a,r,u,snapshots[sym]))
            self.assertEqual("CLAIMED",self.state(c))
            fresh=dict(self.refresh().snapshots)
            self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(c,a,r,u,fresh[sym]))
            self.no_orders()
        finally:self.cleanup_case()

    def test_superseded_source_refresh_cannot_install_a_token_after_later_get(self):
        self.start()
        try:
            original=self.rt._custody_refresh.refresh; started=False
            def later(**kw):
                nonlocal started
                if not started:
                    started=True
                    self.assertEqual("BALANCE_SOURCE_VERIFIED",self.rt.poll_balance_source(read_balance=self.native_get).status)
                return original(**kw)
            with patch.object(self.rt._custody_refresh,"refresh",side_effect=later):
                result=self.refresh()
            self.assertEqual((),result.snapshots)
            self.assertEqual({"BALANCE_SOURCE_SUPERSEDED"},set(dict(result.outcomes).values()))
            fresh=dict(self.refresh().snapshots);self.assertEqual(5,len(fresh));self.no_orders()
        finally:self.cleanup_case()

    def test_quote_or_custody_expiry_during_completion_rolls_back(self):
        self.start()
        try:
            snapshots=dict(self.refresh().snapshots);sym=self.symbols[0]
            self.now+=timedelta(seconds=29)
            c,a,r,u=self.offer_claim(sym,100)
            def advance(conn,cursor,stmt,params,context,many):
                if stmt.startswith("UPDATE cc_v4_iso_decision_event") and "no_order_reason" in stmt:
                    self.now+=timedelta(seconds=2)
            sa.event.listen(self.engine,"after_cursor_execute",advance)
            try:self.assertEqual("US_PROTECTION_HOLD_UNPROVEN",self.hold(c,a,r,u,snapshots[sym]))
            finally:sa.event.remove(self.engine,"after_cursor_execute",advance)
            self.assertEqual("CLAIMED",self.state(c));self.no_orders()
        finally:self.cleanup_case()

    def benchmark_round(self,snapshots,seq):
        start=perf_counter_ns()
        for sym in self.symbols:
            c,a,r,u=self.offer_claim(sym,100,seq)
            self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(c,a,r,u,snapshots[sym]))
        batch=[]
        for sym in self.candidates:
            e=DecisionEvent(self.s,sym,EventKind.MINUTE_COMPLETED,"bars","g",seq,self.now,self.now)
            b=CompletedBar(e,self.now-timedelta(minutes=1),Decimal(100),Decimal(101),Decimal(99),Decimal(100),10)
            w=IncrementalBarWindow(self.s,sym,"bars","g",session_open=b.start);w.add(b);batch.append((b,w.snapshot()))
        self.assertEqual(("QUEUED",)*8,self.rt.offer_bars(tuple(batch)))
        # Exercise actual independent candidate lane without claiming a trade
        # signal: this benchmark measures advisory routing, not BUY authority.
        for _ in range(8):
            c=self.rt.claim_next(Lane.ENTRY,term=1).claim;self.assertIsNotNone(c)
            self.assertTrue(self.rt._inbox.finish(c))
        return (perf_counter_ns()-start)/1e6

    @unittest.skipUnless(os.getenv("CC_V4_US_HOLD_REPLAY")=="1","dedicated paired replay")
    def test_same_input_full_protection_and_candidate_advisory_cost(self):
        from trader.compact_core_v4 import us_pb1_hold_completion as current
        spec=importlib.util.spec_from_file_location("trader.compact_core_v4._baseline_hold",os.environ["CC_V4_BASELINE_HOLD_MODULE"])
        base=importlib.util.module_from_spec(spec);spec.loader.exec_module(base)
        for n in (5,10,15):
            self.start(n)
            try:
                rng=random.Random(20261231+n); results=[[],[]];calls=[[],[]]
                for trial in range(12):
                    order=[0,1];rng.shuffle(order)
                    for arm in order:
                        self.now+=timedelta(minutes=1)
                        snapshots=dict(self.refresh().snapshots);self.assertEqual(n,len(snapshots))
                        sql=[]
                        def capture(*a):sql.append(a[2])
                        sa.event.listen(self.engine,"before_cursor_execute",capture)
                        try:
                            fn=base.complete_verified_hold if arm==0 else current.complete_verified_hold
                            with patch.object(current,"complete_verified_hold",fn):
                                ms=self.benchmark_round(snapshots,trial*2+arm+1)
                        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
                        results[arm].append(ms);calls[arm].append(len(sql))
                def stats(xs):return (round(statistics.mean(xs),3),round(statistics.median(xs),3),
                    round(sorted(xs)[-1],3),round(max(xs),3))
                print(f"V4_US_HOLD_CURRENT_CUSTODY holdings={n} candidates=8 pairs=12 baseline_mean_p50_p95_max_ms={stats(results[0])} candidate_mean_p50_p95_max_ms={stats(results[1])} SQL_mean={statistics.mean(calls[0])}->{statistics.mean(calls[1])} duplicate_orders=0")
                self.no_orders()
            finally:self.cleanup_case()

    @unittest.skipUnless(os.getenv("CC_V4_US_HOLD_REPLAY")=="1","dedicated full prepared replay")
    def test_same_input_prepared_eight_candidates_and_real_positive_fake_buy(self):
        """Same full runtime, exact native PREP and current custody before one BUY.

        Only the HOLD kernel differs between paired arms. All eight minute
        events are offered, one verified strategy signal travels through
        reserve+actual pre-I/O risk+single-use fake native transport. Remaining
        seven candidates are not reported as evaluated or filled.
        """
        from test_us_prepared_lifecycle import PreparedLifecycle
        from tests.compact_core_v4.test_us_entry_advisory import build
        from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
        from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
        from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
        from trader.compact_core_v4.buy_cash_gate import _micros
        from trader.compact_core_v4.preio_fence import FakeTransport
        from trader.compact_core_v4 import us_pb1_hold_completion as current
        spec=importlib.util.spec_from_file_location("trader.compact_core_v4._baseline_hold",os.environ["CC_V4_BASELINE_HOLD_MODULE"])
        base=importlib.util.module_from_spec(spec);spec.loader.exec_module(base)

        def run_case(n,fn):
            case=PreparedLifecycle("test_full_lifecycle_5")
            case.setUp()
            try:
                case.prepare(n)
                rt=case.runtime
                # This existing exact-baseline test isolates the HOLD kernel.
                # The new prepared coverage consumer has its own paired
                # entry-point benchmark; neither arm here measures that gate.
                rt._buy._prepared_protection=None
                rt._buy_fence._prepared_protection=None
                now=case.now
                roster=rt.verified_workset.prep_result.workset
                self.assertEqual(8,len(roster.entry_candidates))
                calls=[]
                def source(scope):
                    calls.append(scope)
                    return witness(scope,case.account,case.now,tuple(CustodyRow(s,10,10) for s in case.held))
                fresh=rt.refresh_pb1_balance_source(read_balance=source);snaps=dict(fresh.snapshots)
                self.assertEqual(n,len(snaps));self.assertEqual([case.us],calls)
                batch=[]
                for sym in [case.symbol]+sorted(roster.entry_candidates-{case.symbol}):
                    item,_,_,_=build(case.us,38,symbol=sym)
                    batch.append((item.bar,item.window))
                start=perf_counter_ns()
                with patch.object(current,"complete_verified_hold",fn):
                    for sym in case.held:
                        item,args=hard_fixture(case.us,100,symbol=sym,cycle="cycle-"+sym)
                        quote=replace(item.quote,event=replace(item.event,source_at=now,observed_at=now))
                        args.pop("now");args["holdings"]=case.holdings()
                        risk=dict(scope=case.us,symbol=sym,contract_sha=args["evidence"]["contract_sha"],
                                  verified_native_risk_row=True,pilot_enabled=False)
                        runner=args["evidence"]|dict(verified_high=100.0,high_verified=True,trend_state="HEALTHY",
                            trend_verified=True,partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
                            atr_evidence={"valid":True,"atr14":1.0,"two_completed_below_stop":False,"stop":90.0})
                        self.assertEqual(("QUEUED",),rt.offer_quote(quote))
                        claim=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
                        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",rt.complete_pb1_hold(claim,
                            **args,risk_witness=risk,runner_evidence=runner,custody_snapshot_id=snaps[sym]))
                    self.assertEqual(("QUEUED",)*8,rt.offer_bars(tuple(batch)))
                    c=rt.claim_next(Lane.ENTRY,term=1).claim
                    self.assertEqual(case.symbol,c.item.event.symbol)
                    buy_start=perf_counter_ns()
                    self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",case.reserve(rt,c,case.policy))
                    reason,_,admission=evaluate_us_frozen_entry_policy(scope=case.us,symbol=case.symbol,
                            style=case.inputs["style"],now=now,final_qty=2,**case.policy)
                    self.assertEqual("US_NATIVE_POLICY_ADVISORY_ALLOWED",reason)
                    with case.engine.connect() as db:
                        rows=db.execute(sa.select(case.g.custody.c.symbol,case.g.custody.c.snapshot_id,
                            case.g.custody.c.revision,case.g.custody.c.holding,case.g.custody.c.orderable).where(
                            case.g.custody.c.market=="US",case.g.custody.c.account==case.account)).all()
                        rev=db.execute(sa.select(case.buy.cash.c.revision).where(case.buy.cash.c.market=="US")).scalar_one()
                    risk=BuyRiskPreIOProof(admission,rev,case.holdings(),tuple(sorted(tuple(r) for r in rows)),2,
                        _micros(case.inputs["limit_price"],"USD"),True,"fixture-final-risk",timedelta(seconds=15))
                    ident=case.inputs["identity"]
                    arm=dict(identity=ident,symbol=case.symbol,attempt_id="a",writer_term=1,custody_snapshot_id="snap",
                         cash_snapshot_id="cash",verified_fresh_quote=True,verified_entry_authorized=True,
                         verified_fresh_cash=True,risk_proof=risk)
                    self.assertIsNone(rt.arm_buy(**arm)) # missing native PREP commitments stays fenced
                    permit=rt.arm_buy(**arm,prep_policy=case.policy,entry_style=case.inputs["style"])
                    self.assertIsNotNone(permit)
                    fake=FakeTransport("lost_ack")
                    proof=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk)
                    self.assertEqual("FAKE_ACK_LOST",rt.dispatch_buy_fake(permit,fake,**proof))
                    buy_ms=(perf_counter_ns()-buy_start)/1e6
                    self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_buy_fake(permit,fake,**proof))
                    whole_ms=(perf_counter_ns()-start)/1e6
                self.assertEqual(["a"],fake.requests)
                self.assertEqual(1,case.count(case.buy.reserved))
                self.assertEqual(0,case.count(case.g.reservations))
                e=rt._inbox.events
                with case.engine.connect() as db:
                    self.assertEqual(7,db.execute(sa.select(sa.func.count()).select_from(e).where(e.c.lane_key==rt._inbox.key(case.us,Lane.ENTRY),e.c.state=="PENDING")).scalar_one())
                    self.assertEqual(n,db.execute(sa.select(sa.func.count()).select_from(e).where(e.c.lane_key==rt._inbox.key(case.us,Lane.PB1_PROTECTION),e.c.state=="NO_ORDER")).scalar_one())
                    row=db.execute(sa.select(case.buy.reserved)).mappings().one()
                    economic=(row["qty"],row["reserved_micros"],row["currency"],row["terminal"])
                return whole_ms,buy_ms,economic
            finally:case.tearDown()

        for n in (5,10,15):
            rng=random.Random(n+31);values=[[],[]];buy=[[],[]]
            for _ in range(3):
                order=[0,1];rng.shuffle(order); pair={}
                for arm in order:
                    fn=base.complete_verified_hold if arm==0 else current.complete_verified_hold
                    elapsed,buy_ms,economic=run_case(n,fn)
                    values[arm].append(elapsed);buy[arm].append(buy_ms);pair[arm]=economic
                self.assertEqual(pair[0],pair[1])
            def stats(xs):return tuple(round(x,3) for x in (statistics.mean(xs),statistics.median(xs),max(xs),max(xs)))
            print(f"V4_US_HOLD_PREPARED_BUY holdings={n} candidates=8 pairs=3 full_mean_p50_p95_max_ms={stats(values[0])}->{stats(values[1])} BUY_to_fake_native_ms={stats(buy[0])}->{stats(buy[1])} same_economics=1 duplicate=0")
