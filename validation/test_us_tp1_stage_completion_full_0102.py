"""US typed actual original BUY, frozen target and dedicated native fake SELL claim.

Uses actual original PREP/entry/ACK/partial/full receipt/cash/custody/restart
with fake transport only. TP1 target is an audit-only sidecar; dedicated candidate uses fake SELL only.
"""
from contextlib import ExitStack
from dataclasses import replace
from datetime import timedelta,datetime
from decimal import Decimal as D
from hashlib import sha256
from time import perf_counter
from unittest.mock import patch
import json,os
import sqlalchemy as sa
from trader.settlement.schema import applications, evidence as settlement_evidence
from trader.settlement.core import SettlementObservation
from trader.compact_core_v4.balance_poll import IsolatedBalancePoll
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.decision_inputs import bind_quote
from trader.compact_core_v4.us_tp1_policy_review import ReviewContract,GivebackObservation,giveback_review
from trader.compact_core_v4.decision_payload import encode,event_identity
from test_balance_poll import witness
from us_tp1_native_cancel_fixture import raw_order,read_fake_book,exact_original,dg
from us_tp1_completion_audit import USCompletionFixture,MODE as COMPLETE_MODE
from trader.compact_core_v4.decision_events import ClockSource,Lane
from trader.compact_core_v4.decision_payload import _dump
from trader.us.entry_exit_contract import build_us_entry_exit_contract,verify_us_entry_exit_contract
from trader.compact_core_v4.us_tp1_policy_review import ReviewScope
from trader.compact_core_v4.us_tp1_native_buy_review import ProspectiveUSReviewPlan,build_adapter,verify_historical_adapter
from trader.compact_core_v4.us_tp1_native_target import AppliedBuyFixture,PriorFeatureFixture,derive_first_target
from trader.compact_core_v4.us_standard_tp1_native_fixture import USStandardTP1FixtureRoute,tp1_identity
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.buy_cash_gate import _micros
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
from tests.compact_core_v4_db.test_us_prepared_lifecycle import PreparedLifecycle
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
from test_us_session_runtime import ack,receipt
from test_us_tp1_prior_daily_0102 import NativeSource,context,row as daily_row,project,OWNER,BASIS,previous_completed_us_session
from tp1_common_typed_contract_bridge import SelectedTypedFixtureEnrollmentProbe,TypedNativeTargetRegistry,read_typed_enrollment
from tp1_common_target_fixture_registry import FixtureDecision

class NativeUSFullModeCompletion(PreparedLifecycle):
    def tearDown(self):
        if hasattr(self,"source_table"):self.source_table.drop(self.engine,checkfirst=True)
        if hasattr(self,"registry"):self.registry.targets.drop(self.engine,checkfirst=True)
        if hasattr(self,"probe"):self.probe.table.drop(self.engine,checkfirst=True)
        super().tearDown()

    def test_actual_full_mode_zero_no_phantom(self):
        ttl=False
        n=int(os.environ["CC_V4_TP1_LOAD"]);start=perf_counter()
        self.prepare(n)
        # Exact original get_us_daily_price_history callback before decision.
        # Fixture source chronology only; no credentials/corporate-action auth.
        before_buy=self.now-timedelta(hours=1)
        d,_=context(self.us,self.symbol,before_buy)
        with ExitStack() as stack:
            source=NativeSource(scope=self.us,now=before_buy);source.enter(stack)
            cap=source.history(self.symbol,{d.strftime("%Y%m%d"):[daily_row(d),daily_row(previous_completed_us_session(d),"113.00")]})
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
        plan=ProspectiveUSReviewPlan(scope,portfolio,definition,_dump(base),base["sha256"],"FULL",True)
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
        self.assertIsNotNone(decision);self.assertEqual(("FULL",2),(decision["classification"],decision["target_qty"]))
        missing=derive(original_buy,first.item,hp,self.now,runner,feature_input=None)
        self.assertEqual("FULL",missing["classification"])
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
        # Configure exact explicit validation authority. A lost process context
        # is deliberately not reconstructed from hashes or a current holding.
        selected=USStandardTP1FixtureRoute(self.runtime,registry=reg,gate=self.proof_gate,
                    owner=owner,basis=BASIS,mode="ISOLATED_VALIDATION_FAKE_TRANSPORT_ONLY")
        self.assertTrue(self.runtime.configure_standard_tp1_fixture(selected))
        # A rebound quote below TP1 threshold cannot use the frozen target.
        self.now+=timedelta(seconds=1);low=(entry*D("1.029")).quantize(D(".01"))
        qlow=self.native_quote(symbol,low,bid=low,ask=low+D(".01"))
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(qlow))
        clow=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
        options=dict(holdings=hp,position=position,evidence=evidence,risk_witness=risk,runner_evidence=runner,
            prior=prior,attempt_id="native-tp1",writer_term=1,custody_snapshot_id=snap,verified_fresh_custody=True)
        self.assertEqual("US_STANDARD_TP1_TARGET_UNPROVEN",self.runtime.reserve_native_standard_tp1(clow,**options).status)
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.us_standard_tp1_proofs))
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",self.runtime.complete_pb1_hold(clow,holdings=hp,
             position=position,evidence=evidence,risk_witness=risk,runner_evidence=runner,max_quote_age=timedelta(seconds=5),
             native_price_field="bid",custody_snapshot_id=snap))
        # Later +5% remains FULL; actual frozen target2 retained.
        if ttl:
            with self.engine.connect() as db:
                observed=db.execute(sa.select(self.g.custody.c.account_source_proof).where(self.g.custody.c.symbol==symbol)).scalar_one()["observed"]
            self.now=datetime.fromisoformat(observed)+timedelta(seconds=29)
        else:self.now+=timedelta(seconds=1)
        later=(entry*D("1.05")).quantize(D(".01"))
        quote2=self.native_quote(symbol,later,bid=later,ask=later+D(".01"))
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(quote2))
        c2=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
        current["runner"]=runner|{"verified_high":float(later)}
        decision2=derive(original_buy,c2.item,hp,self.now,current["runner"])
        self.assertEqual(("FULL",2),(decision2["classification"],decision2["target_qty"]))
        retained=reg.freeze(c2,symbol=symbol,cycle=ident.lifecycle_id,holdings=hp,decision=FixtureDecision(**decision2),
                  term=1,snapshot_id=snap,clock=lambda:self.now,max_quote_age=timedelta(seconds=5))
        self.assertEqual(("FIRST_TARGET_ALREADY_FROZEN_AUDIT_ONLY",frozen.digest),(retained.status,retained.digest))
        options["runner_evidence"]=current["runner"]
        # Original higher-priority Runner state blocks this TP route.
        blocked=self.runtime.reserve_native_standard_tp1(c2,**(options|{"runner_evidence":current["runner"]|{"partial_stage_status":"ACTIVE"}}))
        self.assertEqual("US_STANDARD_TP1_TARGET_UNPROVEN",blocked.status)
        # Previously accepted private generic TP1 label and variant no longer
        # permit a reservation without exact dedicated native proof.
        sell=tp1_identity(self.us,ident.lifecycle_id)
        lower=dict(attempt_id="native-tp1",client_order_key="arbitrary",qty=2,
            writer_term=1,custody_snapshot_id=snap,verified_fresh_custody=True)
        for ident2 in (sell,replace(sell,action="SELL:TP1"),replace(sell,action="SELL:TAKE_PROFIT_1"),
                replace(sell,action="SELL:TP01"),replace(sell,action="SELL:TAKEPROFIT1"),replace(sell,action_instance="other-contract")):
            self.assertEqual("US_STANDARD_TP1_NATIVE_PROOF_REQUIRED",
                self.runtime._sell.reserve_then_complete(c2,identity=ident2,**lower).status)
            self.assertEqual("US_STANDARD_TP1_NATIVE_PROOF_REQUIRED",
                self.g.reserve_sell(scope=self.us,identity=ident2,symbol=symbol,**lower).status)
        unknown=replace(sell,action="SELL:ARBITRARY_FIXTURE_LABEL")
        self.assertEqual("US_STANDARD_TP1_GENERIC_ACTION_UNPROVEN",
            self.runtime._sell.reserve_then_complete(c2,identity=unknown,**lower).status)
        self.assertEqual("US_STANDARD_TP1_GENERIC_ACTION_UNPROVEN",
            self.g.reserve_sell(scope=self.us,identity=unknown,symbol=symbol,**lower).status)
        proof=selected.prepare(c2,**options)
        self.assertEqual(2,proof.qty);self.assertEqual(sell,proof.identity)
        self.assertEqual("US_STANDARD_TP1_NATIVE_PROOF_REQUIRED",self.g.reserve_sell(scope=self.us,
             identity=sell,symbol=symbol,**(lower|{"qty":2,"client_order_key":proof.client_key,"_us_standard_tp1_proof":proof})).status)
        self.assertEqual("US_STANDARD_TP1_NATIVE_PROOF_REQUIRED",self.runtime._sell.reserve_then_complete(c2,
            identity=sell,**(lower|{"qty":1,"client_order_key":proof.client_key,
                  "_us_standard_tp1_proof":replace(proof,digest="f"*64)})).status)
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.us_standard_tp1_proofs))
        # Deliberately corrupt isolated raw journal anchor: no prior claim
        # exists, but this stage action already has a possible-send trace.
        with self.engine.begin() as db:db.execute(self.g.dispatch_journal.insert().values(
            attempt_id="orphan-stage-fixture",token_digest="f"*64,action_key=sell.action_key,
            writer_term=1,snapshot_id=snap,status="POSSIBLE_SEND"))
        self.assertEqual("US_STANDARD_TP1_TARGET_OR_STAGE_CHANGED",
                         self.runtime.reserve_native_standard_tp1(c2,**options).status)
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.us_standard_tp1_proofs))
        with self.engine.begin() as db:db.execute(self.g.dispatch_journal.delete().where(
            self.g.dispatch_journal.c.attempt_id=="orphan-stage-fixture"))
        # Same original native reservation/proof transaction rolls back if
        # later original outcome completion fails; no duplicate stage/attempt.
        original_reserve=self.g.reserve_sell
        def fail_after_native(**kw):
            res=original_reserve(**kw)
            self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",res.status)
            raise RuntimeError("fixture after native TP1 proof")
        with patch.object(self.g,"reserve_sell",side_effect=fail_after_native):
            with self.assertRaisesRegex(RuntimeError,"fixture after native TP1 proof"):
                self.runtime.reserve_native_standard_tp1(c2,**options)
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.us_standard_tp1_proofs))
        self.assertEqual(1,self.count(self.g.actions))
        begin=perf_counter()
        out=self.runtime.reserve_native_standard_tp1(c2,**options)
        reserve_ms=(perf_counter()-begin)*1000
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2,sell),(out.status,out.qty,out.identity))
        self.assertEqual(1,self.count(self.g.reservations));self.assertEqual(1,self.count(self.g.us_standard_tp1_proofs))
        with self.engine.connect() as db:
            p=db.execute(sa.select(self.g.us_standard_tp1_proofs)).mappings().one()
            r=db.execute(sa.select(self.g.reservations)).mappings().one()
            a=db.execute(sa.select(self.g.actions).where(self.g.actions.c.action_key==sell.action_key)).mappings().one()
            outcome=db.execute(sa.select(self.runtime._sell.outcomes).where(self.runtime._sell.outcomes.c.identity==c2.identity)).mappings().one()
            self.assertEqual((2,2,2),(r["requested"],a["target_qty"],outcome["qty"]))
            self.assertEqual(proof.digest,p["proof_digest"]);self.assertEqual(frozen.digest,json.loads(p["payload"])["target_digest"])
        arm=dict(identity=sell,symbol=symbol,attempt_id="native-tp1",writer_term=1,custody_snapshot_id=snap,
                 verified_fresh_quote=True)
        # Durable proof and common first-target corruption both fail closed.
        with self.engine.begin() as db:db.execute(self.g.us_standard_tp1_proofs.update().values(proof_digest="f"*64))
        self.assertIsNone(self.runtime.arm_sell(**arm))
        with self.engine.begin() as db:db.execute(self.g.us_standard_tp1_proofs.update().values(proof_digest=proof.digest,market="KR"))
        self.assertIsNone(self.runtime.arm_sell(**arm))
        with self.engine.begin() as db:db.execute(self.g.us_standard_tp1_proofs.update().values(market="US"))
        with self.engine.begin() as db:db.execute(reg.targets.update().values(digest="f"*64))
        self.assertIsNone(self.runtime.arm_sell(**arm))
        with self.engine.begin() as db:db.execute(reg.targets.update().values(digest=frozen.digest))
        self.assertEqual(1,self.count(self.g.dispatch_journal)) # original fake BUY only

        # Actual original full native-shaped receipt through dedicated first
        # proof; zero balance is from original fill, never inferred from a
        # missing price or absent symbol. One fake SELL, no real transport.
        permit=self.runtime.arm_sell(**arm);self.assertIsNotNone(permit)
        fake_sell=FakeTransport("lost_ack");submitted=self.now.replace(microsecond=0)
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(permit,fake_sell,verified_fresh_quote=True))
        self.assertEqual([proof.attempt_id],fake_sell.requests)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(permit,fake_sell,verified_fresh_quote=True))
        self.now+=timedelta(seconds=1)
        native=raw_order(self.us,symbol=symbol,order_no="93",submitted_at=submitted,qty=2,filled=2,open_qty=0,price=later,status="FILLED")
        buyraw=raw_order(self.us,symbol=symbol,order_no="92",submitted_at=original_buy.context.quote.event.source_at,
                      qty=2,filled=2,open_qty=0,price=entry,status="FILLED",side="BUY")
        book=read_fake_book(self.us,now=self.now,pages=([buyraw,native],))
        full=exact_original(book,symbol=symbol,broker_order_no="93",requested=2,filled=2,open_qty=0,
                        price=later,submitted_at=submitted,status="FILLED")
        self.assertIsNotNone(full)
        md=sa.MetaData()
        tab=self.source_table=sa.Table("cc_v4_fixture_us_tp1_cancel_raw_source",md,
            sa.Column("attempt",sa.String,primary_key=True),sa.Column("kind",sa.String,primary_key=True),
            sa.Column("body",sa.Text,nullable=False),sa.Column("digest",sa.String(64),nullable=False))
        tab.create(self.engine)
        with self.engine.begin() as db:db.execute(tab.insert().values(attempt=proof.attempt_id,kind="FIRST_FULL_BOOK",
                                     body=book.raw_pages_json,digest=book.raw_pages_digest))
        native_digest=dg(dict(kind="US_ORIGINAL_NATIVE_FIRST_FULL_FAKE_BOOK_V1",attempt_id=proof.attempt_id,
                client_key=proof.client_key,book=book.raw_pages_digest,raw=full["raw"]))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.runtime.receipts.bind_ack(side="SELL",identity=sell,symbol=symbol,
           attempt_id=proof.attempt_id,client_key=proof.client_key,broker_order_no="93",exchange="NASD",
           proof_digest=native_digest,authoritative_ack=True))
        obs=SettlementObservation("practice","US",sell.account_id,sell.trading_epoch_id,sell.strategy_owner,sell.lifecycle_id,
             proof.client_key,sell.trade_date,"NASD","93","SELL",2,2,"KIS_ORDER_CUMULATIVE_ACTUAL",native_digest,"USD",later)
        sold=self.runtime.receipts.receive(identity=sell,symbol=symbol,attempt_id=proof.attempt_id,observation=obs,authoritative_fill=True)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(sold))
        g=self.g;rt=self.runtime;phys=dict(market="US",account=sell.account_id,symbol=symbol)
        def one(db,table,key):return db.execute(sa.select(table).where(g._where(table,key))).mappings().one()
        with self.engine.connect() as db:
            inv=dict(one(db,g.custody,phys));action=one(db,g.actions,dict(action_key=sell.action_key))
            self.assertEqual((0,0,True),(inv["holding"],inv["orderable"],inv["uncertain"]))
            self.assertEqual((2,2,0,None,"SATISFIED"),(action["target_qty"],action["cumulative_filled_qty"],action["remaining_target_qty"],
                   action["active_attempt_id"],action["action_state"]))
        completion=USCompletionFixture(rt,reg,tab,mode=COMPLETE_MODE)
        self.assertFalse(completion.read(sell,symbol,writer_term=1,snapshot_id=inv["snapshot_id"],clock=lambda:self.now).stage_done_diagnostic)
        # Ordinary positive-holding refresh excludes a locally closed symbol.
        # Explicit original complete account poll includes an actual fake
        # native zero row; use the unchanged exact original revision-fenced
        # custody kernel with its real poll token/digest, not a generic flag.
        self.now+=timedelta(seconds=1);calls=[0]
        rows=tuple(CustodyRow(s,10,10) for s in self.held)+(CustodyRow(symbol,0,0),)
        def complete_source(ss):
            calls[0]+=1;return witness(ss,self.account,self.now,rows)
        poll=IsolatedBalancePoll(g,lambda:self.now).poll(scope=self.us,writer_term=1,read_balance=complete_source)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",poll.status);self.assertEqual(1,calls[0])
        self.assertEqual([CustodyRow(symbol,0,0)],[z for z in poll.balance.rows if z.symbol==symbol])
        snapshot="account-balance-full-zero-fixture"
        refresh=rt._custody_refresh.refresh(scope=self.us,symbol=symbol,writer_term=1,
            expected_revision=inv["revision"],previous_snapshot_id=inv["snapshot_id"],new_snapshot_id=snapshot,
            broker_holding=0,broker_orderable=0,verified_fresh_custody=True,
            _balance_fence=(lambda:self.now,poll.balance.observed_at,"US_STANDARD",ident.lifecycle_id,poll.source_token,poll.balance.rows_sha256))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",refresh)
        done=completion.read(sell,symbol,writer_term=1,snapshot_id=snapshot,clock=lambda:self.now)
        self.assertEqual(("DONE_CONFIRMED_AUDIT_ONLY",2,2,0,0,2*later,True,False,False),
             (done.status,done.target_qty,done.confirmed_qty,done.remaining_target,done.current_holding,done.sell_notional,
              done.stage_done_diagnostic,done.product_stage_completed,done.order_authorized))
        # No phantom protection or TP on zero, even if a stale ownership
        # mirror still claims the old cycle. Original broker source row is
        # explicitly zero and original ownership verifier excludes it.
        broker=tuple(BrokerHolding(self.us,s,10,10) for s in self.held)+(BrokerHolding(self.us,symbol,0,0),)
        ledgers=tuple(OwnershipWitness(self.us,s,"US_STANDARD","cycle-"+s,10) for s in self.held)
        hp0=verify_holdings(scope=self.us,broker_rows=broker,ledger_rows=ledgers,broker_snapshot_complete=True,ledger_scope_verified=True)
        self.assertNotIn(symbol,hp0.pb1_symbols)
        stale_ledgers=ledgers+(OwnershipWitness(self.us,symbol,"US_STANDARD",ident.lifecycle_id,0),)
        old=verify_holdings(scope=self.us,broker_rows=broker,ledger_rows=stale_ledgers,broker_snapshot_complete=True,ledger_scope_verified=True)
        self.assertNotIn(symbol,old.pb1_symbols);self.assertIn((symbol,"LEDGER_WITH_ZERO_PHYSICAL_HOLDING"),old.blocked)
        self.restart(hp0,self.expected);g=self.g;rt=self.runtime;reg=self.registry=registry()
        self.assertEqual("APPLIED",rt.receipts.drain(sold))
        q=self.native_quote(symbol,later+D(".05"),bid=later+D(".05"),ask=later+D(".06"))
        self.assertFalse(any(item.lane is Lane.PB1_PROTECTION for item in bind_quote(q,rt._workset)))
        from trader.us.market_state_overlay import build_profit_capture_intents
        pos0=position|{"qty":0,"orderable_qty":0,"price":float(q.bid),"current_price":float(q.bid)}
        self.assertEqual([],build_profit_capture_intents([pos0],{"profit_capture_enabled":True},now=self.now,
                    profit_capture_state={symbol:{"tp1_done":done.stage_done_diagnostic}}))
        self.assertEqual(1,self.count(g.us_standard_tp1_proofs));self.assertEqual(0,self.count(g.us_standard_tp1_second_proofs))
        self.assertEqual(1,self.count(g.reservations));self.assertEqual(2,self.count(g.dispatch_journal));self.assertEqual([proof.attempt_id],fake_sell.requests)
        print("US_TP1_TYPED_COMPLETION_FULL_ZERO",dict(load=n,buy=2,full_frozen_target=2,native_full_receipt=2,
            actual_stage_confirmed=2,confirmed_explicit_zero=0,typed_done=done.stage_done_diagnostic,
            product_stage_completed=False,account_zero_GET=calls[0],ordinary_zero_refresh_direct_kernel=True,
            stale_ledger_no_phantom=True,pb1_quote_lanes=0,tp2_tp3_intents=0,runner_hard_no_owned_holding=True,str05_no_protection_input=True,
            actual_orders=0,fake_sell=1,third_order=0,elapsed_ms=(perf_counter()-start)*1000),flush=True)
