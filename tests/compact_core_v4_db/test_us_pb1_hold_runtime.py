"""Full isolated quote -> native no-order or hard-stop -> fake gateway replay.

No KIS or operating DB; these are fixture timings, not end-to-end market latency.
"""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from time import perf_counter_ns
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Scope,Lane,DecisionWorkset,DecisionEvent,EventKind
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.completed_bars import CompletedBar,IncrementalBarWindow
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import metadata as settlement_metadata
from tests.compact_core_v4.test_us_hard_stop_protection import fixture
import test_buy_cash_gate as cash_fixture
from test_us_session_gate import at,plan


class USPB1HoldRuntime(unittest.TestCase):
    def setup_case(self,n):
        cash_fixture.BuyCashGateTest.setUp(self)
        self.s=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        self.symbols=tuple(f"SYM{i:02}" for i in range(n))
        self.now=at(11,10)
        self.work=DecisionWorkset(self.s,frozenset(self.symbols),frozenset(),frozenset({"ENTRY"}),frozenset({"ENTRY"}))
        self.rt=IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=plan(self.s),
            workset=self.work,clock=lambda:self.now,writer_term=1)
        self.rt.metadata.drop_all(self.engine);self.rt.metadata.create_all(self.engine)
        settlement_metadata.drop_all(self.engine);settlement_metadata.create_all(self.engine)
        self.rt._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=2,term=1)
        self.rt._inbox.initialize(self.s,Lane.ENTRY,capacity=2,term=1)
        self.rt._inbox.initialize(self.s,Lane.INFINITE_PROTECTION,capacity=2,term=1)
        with self.engine.begin() as db:
            for sym in self.symbols:
                db.execute(self.g.custody.insert().values(market="US",account=self.account,symbol=sym,
                    snapshot_id="snap",holding=10,orderable=10,uncertain=False))
                db.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.s.epoch,
                    owner="US_STANDARD",lifecycle="cycle-"+sym,symbol=sym))
        self.hp=verify_holdings(scope=self.s,
            broker_rows=tuple(BrokerHolding(self.s,s,10,10) for s in self.symbols),
            ledger_rows=tuple(OwnershipWitness(self.s,s,"US_STANDARD","cycle-"+s,10) for s in self.symbols),
            broker_snapshot_complete=True,ledger_scope_verified=True)
    def cleanup_case(self):
        self.rt.metadata.drop_all(self.engine);settlement_metadata.drop_all(self.engine)
        cash_fixture.BuyCashGateTest.tearDown(self)

    def inputs(self,sym,mark,seq=1,**runner_changes):
        item,a=fixture(self.s,mark=mark,symbol=sym,cycle="cycle-"+sym)
        event=replace(item.event,source_at=self.now,observed_at=self.now,sequence=seq)
        q=replace(item.quote,event=event)
        a["holdings"]=self.hp;a.pop("now")
        risk=dict(scope=self.s,symbol=sym,contract_sha=a["evidence"]["contract_sha"],
                  verified_native_risk_row=True,pilot_enabled=False)
        runner=a["evidence"]|dict(verified_high=100.0,high_verified=True,trend_state="HEALTHY",
            trend_verified=True,partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
            atr_evidence={"valid":True,"atr14":1.0,"two_completed_below_stop":False,"stop":90.0})|runner_changes
        return q,a,risk,runner
    def offer_claim(self,sym,mark,seq=1,**runner_changes):
        q,a,risk,runner=self.inputs(sym,mark,seq,**runner_changes)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(q))
        c=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual(sym,c.item.event.symbol)
        return c,a,risk,runner
    def hold(self,c,a,risk,runner):
        return self.rt.complete_pb1_hold(c,**a,risk_witness=risk,runner_evidence=runner,custody_snapshot_id="snap")
    def hard(self,c,a,attempt):
        symbol=c.item.event.symbol
        ident=SemanticActionIdentity("practice",self.account,"US",self.s.epoch,"US_STANDARD","cycle-"+symbol,
                                     "SELL:HARD_STOP_FULL_EXIT",self.s.trading_date)
        r=dict(identity=ident,attempt_id=attempt,client_order_key="key-"+attempt,writer_term=1,
               custody_snapshot_id="snap",verified_fresh_custody=True)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.rt.reserve_hard_stop(c,**a,**r).status)
        return self.rt.arm_sell(identity=ident,symbol=symbol,attempt_id=attempt,writer_term=1,
                                custody_snapshot_id="snap",verified_fresh_quote=True)

    def test_hold_cannot_hide_any_action_or_unproven_input(self):
        self.setup_case(3)
        try:
            sym=self.symbols[0]
            c,a,risk,runner=self.offer_claim(sym,100)
            self.assertEqual("US_SOFT_STOP_EVIDENCE_UNPROVEN",self.hold(c,a,risk|{"verified_native_risk_row":False},runner))
            self.assertEqual("US_RUNNER_EVIDENCE_UNPROVEN",self.hold(c,a,risk,runner|{"partial_stage_status":"UNKNOWN"}))
            self.assertEqual("US_RUNNER_REQUIRES_ORDER",self.hold(c,a,risk,runner|{"verified_high":120.0}))
            self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(c,a,risk,runner))
            self.assertEqual("US_ADVISORY_CLAIM_STALE",self.hold(c,a,risk,runner))
            c,a,risk,runner=self.offer_claim(sym,95,2)
            # Native risk count, not repeated quote events, supports a soft stop.
            p=a["position"]
            risk=risk|dict(pilot_enabled=True,open_vol_guard_enabled=False,row=dict(
                trade_date=self.s.trading_date.isoformat(),soft_stop_breach_count=99,last_pnl_pct=-.05,
                state={"lifecycle":dict(is_open=True,account_id=self.s.account,strategy_owner="US_STANDARD",
                    trading_epoch_id=self.s.epoch,portfolio_epoch_id=p["portfolio_epoch_id"],
                    position_cycle_id=p["position_cycle_id"],lifecycle_id=p["position_lifecycle_id"])}))
            self.assertEqual("US_SOFT_STOP_REQUIRES_ORDER",self.hold(c,a,risk,runner))
            # Do not cancel/release the real soft-stop claim merely to finish this fixture.
            c2,a2,r2,runner2=self.offer_claim(self.symbols[1],93)
            self.assertEqual("US_HARD_STOP_REQUIRES_ORDER",self.hold(c2,a2,r2,runner2))
            self.assertIsNotNone(self.hard(c2,a2,"hard"))
            with self.engine.connect() as db:
                self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(self.g.reservations)).scalar_one())
                self.assertCountEqual(["NO_ORDER","CLAIMED","DONE"],db.execute(sa.select(self.rt._inbox.events.c.state)).scalars().all())
        finally:self.cleanup_case()

    def test_3_10_20_30_holdings_hold_then_multi_stop_while_other_lanes_wait(self):
        results=[]
        for n in (3,10,20,30):
            with self.subTest(holdings=n):
                self.setup_case(n)
                try:results.append(self.exercise_load(n))
                finally:self.cleanup_case()
        self.assertEqual(4,len(results))
        # Constant per-event SQL work regardless of roster size; timings
        # are measured, never hardcoded as a production performance claim.
        self.assertEqual([results[0]]*4,results)
    def exercise_load(self,n):
        # Entry work remains claimed for the entire burst: no evaluation is
        # needed to release any protective SELL signal.
        e=DecisionEvent(self.s,"ENTRY",EventKind.MINUTE_COMPLETED,"bars","g",1,self.now,self.now)
        b=CompletedBar(e,self.now-timedelta(minutes=1),Decimal(100),Decimal(101),Decimal(99),Decimal(100),100)
        w=IncrementalBarWindow(self.s,"ENTRY","bars","g",session_open=b.start);w.add(b)
        self.assertEqual(("QUEUED",),self.rt.offer_bars(((b,w.snapshot()),)))
        self.assertEqual("CLAIMED",self.rt.claim_next(Lane.ENTRY,term=1).status)
        # First held symbol's previous DB decision is stalled. Nothing can
        # release or bypass it implicitly.
        stuck,_,_,_=self.offer_claim(self.symbols[0],100)
        statements=[]
        def count(conn,cursor,stmt,params,context,executemany):statements.append(stmt)
        sa.event.listen(self.engine,"before_cursor_execute",count)
        start=perf_counter_ns()
        try:
            for sym in self.symbols[1:]:
                q,_,_,_=self.inputs(sym,100)
                self.assertEqual(("QUEUED",),self.rt.offer_quote(q))
            for sym in self.symbols[1:]:
                c=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
                self.assertEqual(sym,c.item.event.symbol)
                _,a,risk,runner=self.inputs(sym,100)
                self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.hold(c,a,risk,runner))
            hold_sql=len(statements);hold_ms=(perf_counter_ns()-start)/1e6
            self.now+=timedelta(seconds=1);targets=self.symbols[1:6]
            start=perf_counter_ns();statements.clear()
            for sym in targets:
                q,_,_,_=self.inputs(sym,93,2)
                self.assertEqual(("QUEUED",),self.rt.offer_quote(q))
            fake=FakeTransport("lost_ack")
            for sym in targets:
                claim=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
                self.assertEqual(sym,claim.item.event.symbol)
                _,a,_,_=self.inputs(sym,93,2)
                permit=self.hard(claim,a,sym);self.assertIsNotNone(permit)
                self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
            stop_sql=len(statements);stop_ms=(perf_counter_ns()-start)/1e6
        finally:sa.event.remove(self.engine,"before_cursor_execute",count)
        self.assertEqual(list(targets),fake.requests)
        self.assertEqual("EMPTY_OR_BUSY",self.rt.claim_next(Lane.PB1_PROTECTION,term=1).status)
        self.assertEqual("EMPTY_OR_BUSY",self.rt.claim_next(Lane.ENTRY,term=1).status)
        with self.engine.connect() as db:
            rows=db.execute(sa.select(self.g.reservations.c.requested)).scalars().all()
            self.assertEqual([10]*len(targets),rows)
            self.assertEqual("CLAIMED",db.execute(sa.select(self.rt._inbox.events.c.state).where(
                self.rt._inbox.events.c.identity==stuck.identity)).scalar_one())
        print(f"V4_US_FULL_PROTECTION_FIXTURE holdings={n} hold_events={n-1} hold_sql={hold_sql} hold_ms={hold_ms:.3f} stop_signals={len(targets)} stop_sql={stop_sql} stop_ms={stop_ms:.3f} duplicate_sends=0")
        self.assertEqual(0,hold_sql%(n-1));self.assertEqual(0,stop_sql%len(targets))
        return hold_sql//(n-1),stop_sql//len(targets)
