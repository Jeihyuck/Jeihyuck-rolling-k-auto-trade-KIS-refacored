"""US typed actual original lifecycle and common first-target isolated union.

Uses actual original PREP/entry/ACK/partial/full receipt/cash/custody/restart
with fake transport only. TP1 target is an audit-only sidecar, never orders.
"""
from contextlib import ExitStack
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal as D
from hashlib import sha256
from time import perf_counter
from unittest.mock import patch
import json,os
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import ClockSource,Lane
from trader.compact_core_v4.decision_payload import _dump
from trader.us.entry_exit_contract import build_us_entry_exit_contract,verify_us_entry_exit_contract
from trader.compact_core_v4.us_tp1_policy_review import ReviewScope
from trader.compact_core_v4.us_tp1_native_buy_review import ProspectiveUSReviewPlan,build_adapter,verify_historical_adapter
from trader.compact_core_v4.us_tp1_native_target import AppliedBuyFixture,PriorFeatureFixture,derive_first_target
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.buy_cash_gate import _micros
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
from tests.compact_core_v4_db.test_us_prepared_lifecycle import PreparedLifecycle
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
from test_us_session_runtime import ack,receipt
from test_us_tp1_prior_daily_0102 import NativeSource,context,row,project,OWNER,BASIS,previous_completed_us_session
from tp1_common_typed_contract_bridge import SelectedTypedFixtureEnrollmentProbe,TypedNativeTargetRegistry,read_typed_enrollment
from tp1_common_target_fixture_registry import FixtureDecision

class NativeUSCommonUnion(PreparedLifecycle):
    def tearDown(self):
        if hasattr(self,"registry"):self.registry.targets.drop(self.engine,checkfirst=True)
        if hasattr(self,"probe"):self.probe.table.drop(self.engine,checkfirst=True)
        super().tearDown()

    def test_original_full_buy_native_target_never_dispatch(self):
        n=int(os.environ["CC_V4_TP1_LOAD"]);start=perf_counter()
        self.prepare(n)
        # Exact original get_us_daily_price_history callback before decision.
        # Fixture source chronology only; no credentials/corporate-action auth.
        before_buy=self.now-timedelta(hours=1)
        d,_=context(self.us,self.symbol,before_buy)
        with ExitStack() as stack:
            source=NativeSource(scope=self.us,now=before_buy);source.enter(stack)
            cap=source.history(self.symbol,{d.strftime("%Y%m%d"):[row(d),row(previous_completed_us_session(d),"113.00")]})
            feature=project(self.us,self.symbol,before_buy,cap)
            self.assertIsNotNone(feature);self.assertEqual(1,len(source.calls))
        prior=PriorFeatureFixture(feature,"NASDAQ",OWNER,feature.digest,BASIS)
        self.prove_current_protection()
        self.assertEqual(ClockSource.NATIVE_EXCHANGE,self.inputs["quote"].event.clock_source)
        self.assertEqual(("QUEUED",),self.runtime.offer_bars(((self.item.bar,self.item.window),)))
        claim=self.runtime.claim_next(Lane.ENTRY,term=1).claim
        ident=self.inputs["identity"];symbol=self.symbol
        with patch.dict(os.environ,dict(US_SWING_EXIT_MODE="V3_ACTIVE_PRACTICE",US_SWING_V3_DEPLOY_APPROVED="1",KIS_ENV="practice")):
            base=build_us_entry_exit_contract(dict(symbol=symbol,strategy_owner="US_STANDARD",sleeve_id="US_STANDARD",
                position_action="NEW_POSITION_BUY",book="SWING_BOOK",horizon="SWING_CARRY",entry_style_selected="entry_pullback",
                strategy="us_pb1"))
        self.assertTrue(verify_us_entry_exit_contract(base))
        scope=ReviewScope(ident.account_id,ident.trading_epoch_id,symbol,ident.lifecycle_id,"fixture-new-life")
        portfolio="fixture-new-portfolio"
        definition=sha256(_dump([scope.payload(),portfolio]).encode()).hexdigest()
        plan=ProspectiveUSReviewPlan(scope,portfolio,definition,_dump(base),base["sha256"],"SELECTIVE",True)
        owner=self.proof_owner
        def build(**kw):
            return build_adapter(plan,fence=self.runtime._native_quote_fence,gate=self.proof_gate,owner=owner,**kw)
        def verify_current(binding,**kw):return binding==build(**kw)
        def verify_historical(binding,*,ctx):return verify_historical_adapter(binding,plan,owner=owner,ctx=ctx)
        probe=self.probe=SelectedTypedFixtureEnrollmentProbe(self.runtime,ident=ident,symbol=symbol,claim=claim,
                 style=self.inputs["style"],build_adapter=build,verify_current_adapter=verify_current)
        probe.table.create(self.engine)
        def audit(receipt_digest=None):
            with self.engine.connect() as db:return read_typed_enrollment(db,runtime=self.runtime,enrollment_table=probe.table,
              identity=ident,symbol=symbol,receipt_digest=receipt_digest,verify_historical_adapter=verify_historical)
        self.assertEqual("TYPED_ENROLLMENT_ABSENT",audit().status)
        t=perf_counter()
        with probe.capture():
            self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.runtime,claim,self.policy))
        enroll_ms=(perf_counter()-t)*1000
        self.assertEqual(1,self.count(probe.table));self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual("TYPED_BUY_COMMITMENT_AUDIT_ONLY",audit().status)
        self.assertEqual(0,self.count(self.g.dispatch_journal))
        # Exact original fake transport only; duplicate dispatch blocked.
        _,_,admission=evaluate_us_frozen_entry_policy(scope=self.us,symbol=symbol,
            style=self.inputs["style"],now=self.now,final_qty=2,**self.policy)
        with self.engine.connect() as db:
            rows=db.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.snapshot_id,self.g.custody.c.revision,
                self.g.custody.c.holding,self.g.custody.c.orderable).where(self.g.custody.c.market=="US",self.g.custody.c.account==self.account)).all()
            rev=db.execute(sa.select(self.buy.cash.c.revision).where(self.buy.cash.c.market=="US")).scalar_one()
        risk=BuyRiskPreIOProof(admission,rev,self.holdings(),tuple(sorted(tuple(r) for r in rows)),2,
            _micros(self.inputs["limit_price"],"USD"),True,"fixture-final-risk",timedelta(seconds=15))
        arm=dict(identity=ident,symbol=symbol,attempt_id="a",writer_term=1,custody_snapshot_id="snap",
            cash_snapshot_id="cash",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,
            risk_proof=risk)
        permit=self.runtime.arm_buy(**arm,prep_policy=self.policy,entry_style=self.inputs["style"]);self.assertIsNotNone(permit)
        fake=FakeTransport("lost_ack")
        checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk)
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_buy_fake(permit,fake,**checks))
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",ack(self.runtime,ident,symbol,"a","a","92","BUY"))
        for q in (1,2):
            rec=self.runtime.receipts.receive(identity=ident,symbol=symbol,attempt_id="a",
                observation=receipt(ident,"a","92","BUY",2,q,str(self.inputs["limit_price"])),authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(rec))
            self.assertNotEqual("TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY",audit(rec).status)
        cost=self.inputs["limit_price"]*2
        cashproof=TerminalBuyCashProof("cash","postbuy",2,1,"92","NASD","USD",cost,D("0.25"),
            D(500)-cost-D("0.25"),"buy-cash-proof",True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.runtime.refresh_buy_cash(identity=ident,
            symbol=symbol,attempt_id="a",client_key="a",proof=cashproof))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol=symbol,
            expected_revision=2,previous_snapshot_id="snap",new_snapshot_id="postbuy-holding",
            broker_holding=2,broker_orderable=2,verified_fresh_custody=True))
        self.restart(self.holdings(True),self.expected)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(rec))
        original_buy=audit(rec)
        self.assertEqual("TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY",original_buy.status)
        self.assertEqual((2,cost,"ACTUAL_BUY_FILL_NOTIONAL_BEFORE_FEE"),(original_buy.verified_applied_qty,
                 original_buy.verified_applied_notional,original_buy.price_basis))
        self.assertFalse(original_buy.order_authorized)
        binding=json.loads(original_buy.binding_json);self.assertEqual(base,binding["base_payload"])
        self.now+=timedelta(minutes=2)
        roster=dict(identity=ident,symbol=symbol,attempt_id="a",client_key="a",receipt_digest=rec,
                    custody_snapshot_id="postbuy-holding",capacity_per_symbol=4,term=1)
        self.assertEqual("US_PB1_ROSTER_ACTIVATED_NO_ORDER_AUTHORITY",self.runtime.activate_settled_pb1_holding(**roster))
        hp=self.holdings(True);self.prove_current_protection(holdings=hp)
        snap=self.protection_snaps[symbol]
        entry=cost/2;mark=(entry*D("1.035")).quantize(D(".01"))
        _,args=hard_fixture(self.us,float(mark),symbol=symbol,cycle=ident.lifecycle_id,qty=2,orderable=2)
        position=args["position"]|dict(entry_exit_contract=base,entry_price=float(entry),
                  position_lifecycle_id=scope.lifecycle,portfolio_epoch_id=portfolio)
        evidence=args["evidence"]|dict(verified_entry_price=float(entry),contract_sha=base["sha256"],
                  position_lifecycle_id=scope.lifecycle,portfolio_epoch_id=portfolio)
        risk=dict(scope=self.us,symbol=symbol,contract_sha=base["sha256"],verified_native_risk_row=True,pilot_enabled=False)
        runner=evidence|dict(verified_high=float(mark),high_verified=True,trend_state="HEALTHY",trend_verified=True,
              partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
              atr_evidence={"valid":True,"atr14":1.0,"two_completed_below_stop":False,"stop":90.0})
        def applied(e):return AppliedBuyFixture(e.verified_applied_qty,e.verified_applied_notional,e.receipt_digest,
                  ident.account_id,symbol,ident.lifecycle_id,BASIS,e.price_basis)
        history={}
        current=dict(now=self.now,runner=runner)
        def derive(e,item,holdings,now,r,feature_input=prior,proven=True):
            return derive_first_target(json.loads(e.binding_json),item=item,holdings=holdings,now=now,applied_buy=applied(e),
                 prior=feature_input,position=position,evidence=evidence,risk=risk,runner=r,stage_clear=True,
                 current_native_quote_proven=proven)
        def verify_target(decision,*,claim,holdings,enrollment):
            live=self.runtime._native_quote_fence.read_bound_observation(self.proof_gate,owner,symbol,
                now=self.now,max_source_age=timedelta(seconds=5),max_observed_age=timedelta(seconds=5),
                require_two_sided=True,require_exchange_clock=True)
            expected=derive(enrollment,claim.item,holdings,self.now,current["runner"],proven=live==claim.item.quote)
            return expected is not None and decision==FixtureDecision(**expected)
        def historical_target(body,*,original_item,enrollment):
            # Original fixture risk/position/daily context, not a current or
            # recomputed later market state. Common retains exact original event.
            stored=history.get(body["event_id"])
            if stored is None:return False
            orig_now,orig_hp,orig_runner=stored
            expected=derive(enrollment,original_item,orig_hp,orig_now,orig_runner)
            if expected is None:return False
            return all(body.get(k)==(str(v) if k=="decision_price" else v) for k,v in expected.items())
        def registry():
            return TypedNativeTargetRegistry(self.runtime,enrollment_table=probe.table,identity=ident,symbol=symbol,receipt_digest=rec,
                verify_historical_buy=verify_historical,verify_current_target=verify_target,verify_historical_target=historical_target)
        reg=self.registry=registry();reg.create_target_only()
        # A new real native-shaped quote creates one protection claim.
        quote=self.native_quote(symbol,mark,bid=mark,ask=mark+D(".01"))
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(quote))
        first=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual(symbol,first.item.event.symbol)
        decision=derive(original_buy,first.item,hp,self.now,runner)
        self.assertIsNotNone(decision);self.assertEqual(("SELECTIVE75",1),(decision["classification"],decision["target_qty"]))
        missing=derive(original_buy,first.item,hp,self.now,runner,feature_input=None)
        self.assertEqual("FALLBACK",missing["classification"])
        self.assertIsNone(derive(original_buy,first.item,hp,self.now,runner|{"partial_stage_status":"ACTIVE"}))
        self.assertIsNone(derive(original_buy,first.item,hp,self.now,runner,proven=False))
        history[first.identity]=(self.now,hp,runner)
        t=perf_counter();frozen=reg.freeze(first,symbol=symbol,cycle=ident.lifecycle_id,holdings=hp,
            decision=FixtureDecision(**decision),term=1,snapshot_id=snap,clock=lambda:self.now,max_quote_age=timedelta(seconds=5))
        target_ms=(perf_counter()-t)*1000
        self.assertEqual("FIRST_TARGET_FROZEN_AUDIT_ONLY",frozen.status);self.assertFalse(frozen.order_authorized)
        self.assertEqual(1,self.count(reg.targets));self.assertEqual(0,self.count(self.g.reservations))
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.runtime.complete_pb1_hold(first,holdings=hp,
             position=position,evidence=evidence,risk_witness=risk,runner_evidence=runner,max_quote_age=timedelta(seconds=5),
             native_price_field="bid",custody_snapshot_id=snap))
        self.restart(hp,self.expected)
        reg=self.registry=registry()
        before=reg.read_audit(scope=self.us,symbol=symbol,cycle=ident.lifecycle_id,contract_sha=binding["candidate_sha"])
        self.assertEqual(("ORIGINAL_TARGET_AUDIT_ONLY",frozen.digest),(before.status,before.digest))
        # Later +5% would classify FULL, but immutable first target remains 1.
        self.now+=timedelta(seconds=1);later=(entry*D("1.05")).quantize(D(".01"))
        quote2=self.native_quote(symbol,later,bid=later,ask=later+D(".01"))
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(quote2))
        c2=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
        current["runner"]=runner|{"verified_high":float(later)}
        decision2=derive(original_buy,c2.item,hp,self.now,current["runner"])
        self.assertEqual(("FULL",2),(decision2["classification"],decision2["target_qty"]))
        retained=reg.freeze(c2,symbol=symbol,cycle=ident.lifecycle_id,holdings=hp,decision=FixtureDecision(**decision2),
                  term=1,snapshot_id=snap,clock=lambda:self.now,max_quote_age=timedelta(seconds=5))
        self.assertEqual(("FIRST_TARGET_ALREADY_FROZEN_AUDIT_ONLY",frozen.digest),(retained.status,retained.digest))
        self.assertEqual(1,self.count(reg.targets));self.assertEqual(1,self.count(probe.table))
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(1,self.count(self.g.dispatch_journal))
        self.assertEqual(1,self.count(self.buy.reserved));self.assertEqual(1,len(source.calls))
        self.assertFalse(reg.enrollments.exists(self.engine) if hasattr(reg.enrollments,"exists") else sa.inspect(self.engine).has_table(reg.enrollments.name))
        print("US_TYPED_COMMON_UNION",dict(load=n,fixture_native_buy=2,notional=str(cost),entry=str(entry),target=1,
             later_target_calculated=2,retained_target=1,actual_fake_buy_dispatch=1,sell_dispatch=0,
             prior_native_fake_GET=1,extra_protection_GET=0,enroll_ms=enroll_ms,target_ms=target_ms,
             elapsed_ms=(perf_counter()-start)*1000,order_authorized=False),flush=True)
