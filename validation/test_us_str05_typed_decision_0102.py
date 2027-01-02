"""Actual US selected target3 partial native receipt, complete fake cancel book, baseline retry block.

Uses exact validated dedicated initial TP1 route, original BUY4/SELL3 fake
transport, original partial and terminal cancellation economics, no retry order.
"""
from contextlib import ExitStack
from dataclasses import replace
from datetime import timedelta,datetime
from decimal import Decimal as D
from hashlib import sha256
from time import perf_counter
from unittest.mock import patch
from dataclasses import asdict
import importlib.util,sys
from pathlib import Path
import json,os,subprocess
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import ClockSource,Lane
from trader.compact_core_v4.decision_payload import _dump
from trader.us.entry_exit_contract import build_us_entry_exit_contract,verify_us_entry_exit_contract
from trader.compact_core_v4.us_tp1_policy_review import ReviewScope
from trader.compact_core_v4.us_tp1_native_buy_review import ProspectiveUSReviewPlan,build_adapter,verify_historical_adapter
from trader.compact_core_v4.us_tp1_native_target import AppliedBuyFixture,PriorFeatureFixture,derive_first_target
from trader.compact_core_v4.us_standard_tp1_native_fixture import USStandardTP1FixtureRoute,tp1_identity
from trader.compact_core_v4.us_standard_tp1_second_fixture import USStandardTP1SecondFixture,USOrdinal2FixtureSource,MODE2,MODE2_PARTIAL
from us_tp1_completion_audit import USCompletionFixture,MODE as COMPLETE_MODE
from trader.compact_core_v4.us_standard_tp1_third_fixture import USStandardTP1ThirdFixture,MODE3
from trader.compact_core_v4.cancel_recovery import IsolatedCancelRecovery,TerminalCancellationEvidence,CancellationCustodyWitness
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.balance_custody_evidence import account_source_digest,account_balance_current
from trader.settlement.core import SettlementObservation,SettlementConflict
from trader.settlement.schema import applications, evidence as settlement_evidence
from trader.compact_core_v4.settlement_inbox import _digest as receipt_digest_fn
from trader.compact_core_v4.decision_payload import encode,decode,event_identity
from test_balance_poll import witness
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
from tp1_common_target_fixture_registry import FixtureDecision,key_for
from tp1_common_orderless_continuation import (StageTargetRoot,NativeCancelSourceFixture,StageAttemptTerminalAudit,
    StageActionAudit,ContinuationCustodyAudit,audit_continuation,audit_us_native_second_cancelled_terminal_fixture,generic_cancel_row_is_source_proof)
from tp1_common_locked_continuation import PriorTerminalRoot,read_locked_continuation,MODE
from us_tp1_native_cancel_fixture import (raw_order,read_fake_book,verify_book,exact_original,exact_terminal_cancel,
    dump,dg,FakeBook)

from us_tp1_prospective_history_0102 import (HistoricalWireCapture,attach_buy,verify_buy,freeze_daily,target_capture,validate_target,stage_capture,open_seal,seal)
from us_tp1_history_paired_profiler_0102 import ThirdBoundaryProfiler
from us_str05_held_minute_source_0102 import row as held_row,capture as capture_held,verified_store,next_full_minute,HeldMinuteCapture
from us_str05_typed_decision_0102 import read_selected_decision,SelectedTerminalBuyLocalWitness,TerminalBuyLocalSeal
from tempfile import TemporaryDirectory

class NativeUSOrdinal2Completion(PreparedLifecycle):
    def native_quote(self,*a,**kw):
        from trader.compact_core_v4.native_ws_ingress import NativeWSIngress
        if not hasattr(self,"wire_history"):self.wire_history=HistoricalWireCapture()
        original=NativeWSIngress.ingest
        def observed(ingress,owner,frame,*,received_at):
            sent=set(ingress._sent)
            result=original(ingress,owner,frame,received_at=received_at)
            self.wire_history.accepted(ingress,owner,frame,received_at,result,sent)
            return result
        with patch.object(NativeWSIngress,"ingest",observed):return super().native_quote(*a,**kw)
    def holdings(self,with_buy=False):
        rows=tuple((s,"cycle-"+s,10) for s in self.held)
        if with_buy:rows+=((self.symbol,"newAMGN",self.position_qty),)
        return verify_holdings(scope=self.us,
            broker_rows=tuple(BrokerHolding(self.us,s,q,q) for s,_,q in rows),
            ledger_rows=tuple(OwnershipWitness(self.us,s,"US_STANDARD",life,q) for s,life,q in rows),
            broker_snapshot_complete=True,ledger_scope_verified=True)
    def tearDown(self):
        if hasattr(self,"cancel_source_table"):self.cancel_source_table.drop(self.engine,checkfirst=True)
        if hasattr(self,"registry"):self.registry.targets.drop(self.engine,checkfirst=True)
        if hasattr(self,"probe"):self.probe.table.drop(self.engine,checkfirst=True)
        super().tearDown()

    def test_selective_actual_typed_stage_completion_and_downstream(self):
        self.exercise(case="complete")

    def test_ordinal2_partial_cancel_no_incomplete_stage_or_third_order(self):
        self.exercise(case="partial")

    def test_actual_second_partial_applied_cancel_and_orderless_remainder(self):
        self.exercise(case="partial_apply")

    def test_actual_three_terminal_legs_final_remainder_one(self):
        self.profile=ThirdBoundaryProfiler();t0=perf_counter()
        self.exercise(case="third_final")
        self.assertEqual({"prior_daily","prior_projection","buy_source","buy_enroll","first_target","pre_source","reserve","arm","fake","native_book","ack","receive","cold_receipt","post_source","done"},set(self.profile.boundaries))
        print("US_TP1_HISTORY_PAIRED_PROFILE "+json.dumps(dict(load=int(os.environ["CC_V4_TP1_LOAD"]),sample=self._profile_index,
            variant=os.environ["CC_V4_PROFILE_VARIANT"],adverse=bool(getattr(self,"_candidate_mutations",False)),full_fixture_ms=(perf_counter()-t0)*1000,
            cold_worker_wall_ms=self.cold_worker_wall_ms,boundaries=self.profile.boundaries),sort_keys=True,separators=(",",":"),allow_nan=False),flush=True)

    def test_str05_baseline_only_actual_new_buy_decision(self):
        self.profile=ThirdBoundaryProfiler();self.exercise(case="str05_only")

    def test_str05_selective_combined_actual_new_buy_decision(self):
        self.profile=ThirdBoundaryProfiler();self.exercise(case="str05_selective")

    def test_str05_fresh_recovery_actual_new_buy_no_target(self):
        self.profile=ThirdBoundaryProfiler();self.exercise(case="str05_recovered")

    def exercise(self,*,case):
        n=int(os.environ["CC_V4_TP1_LOAD"]);start=perf_counter()
        self.position_qty=4;self.prepare(n)
        self.inputs["qty"]=4;self.policy=self.policy|{"original_qty":4}
        # Exact original get_us_daily_price_history callback before decision.
        # Fixture source chronology only; no credentials/corporate-action auth.
        before_buy=self.now-timedelta(hours=1)
        d,adjustment=context(self.us,self.symbol,before_buy)
        with ExitStack() as stack:
            source=NativeSource(scope=self.us,now=before_buy);source.enter(stack)
            cap=self.profile.measure(self,"prior_daily",lambda:source.history(self.symbol,{d.strftime("%Y%m%d"):[daily_row(d),daily_row(previous_completed_us_session(d),"113.00")]}))
            def project_capture():
                feature=project(self.us,self.symbol,before_buy,cap);self.assertIsNotNone(feature)
                prior=PriorFeatureFixture(feature,"NASDAQ",OWNER,feature.digest,BASIS)
                return feature,prior,freeze_daily(self.us,self.symbol,before_buy,cap,adjustment,prior)
            feature,prior,daily_history=self.profile.measure(self,"prior_projection",project_capture)
            self.assertEqual(1,len(source.calls))
        self.profile.measure(self,"buy_source",lambda:self.prove_current_protection())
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
        plan=ProspectiveUSReviewPlan(scope,portfolio,definition,_dump(base),base["sha256"],"BASELINE" if case=="str05_only" else "SELECTIVE",True)
        owner=self.proof_owner
        def build(**kw):
            return attach_buy(build_adapter(plan,fence=self.runtime._native_quote_fence,gate=self.proof_gate,owner=owner,**kw),
                self.wire_history,self.proof_gate,owner,kw["ctx"]["quote"])
        def verify_current(binding,**kw):return binding==build(**kw)
        def verify_historical(binding,*,ctx):return verify_buy(binding,ctx)
        probe=self.probe=SelectedTypedFixtureEnrollmentProbe(self.runtime,ident=ident,symbol=symbol,claim=claim,
                 style=self.inputs["style"],build_adapter=build,verify_current_adapter=verify_current)
        probe.table.create(self.engine)
        def audit(receipt_digest=None):
            with self.engine.connect() as db:return read_typed_enrollment(db,runtime=self.runtime,enrollment_table=probe.table,
              identity=ident,symbol=symbol,receipt_digest=receipt_digest,verify_historical_adapter=verify_historical)
        self.assertEqual("TYPED_ENROLLMENT_ABSENT",audit().status)
        t=perf_counter()
        def abort_prospective_buy():raise RuntimeError("prospective historical BUY atomic fault")
        with self.assertRaisesRegex(RuntimeError,"prospective historical BUY atomic fault"),probe.capture(after_insert=abort_prospective_buy):
            self.reserve(self.runtime,claim,self.policy)
        self.assertEqual(0,self.count(probe.table));self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.runtime._buy.outcomes))
        self.assertEqual("TYPED_ENROLLMENT_ABSENT",audit().status)
        with probe.capture():
            self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.profile.measure(self,"buy_enroll",lambda:self.reserve(self.runtime,claim,self.policy)))
        enroll_ms=(perf_counter()-t)*1000
        self.assertEqual(1,self.count(probe.table));self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual("TYPED_BUY_COMMITMENT_AUDIT_ONLY",audit().status)
        self.assertEqual(0,self.count(self.g.dispatch_journal))
        # Exact original fake transport only; duplicate dispatch blocked.
        _,_,admission=evaluate_us_frozen_entry_policy(scope=self.us,symbol=symbol,
            style=self.inputs["style"],now=self.now,final_qty=4,**self.policy)
        with self.engine.connect() as db:
            rows=db.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.snapshot_id,self.g.custody.c.revision,
                self.g.custody.c.holding,self.g.custody.c.orderable).where(self.g.custody.c.market=="US",self.g.custody.c.account==self.account)).all()
            rev=db.execute(sa.select(self.buy.cash.c.revision).where(self.buy.cash.c.market=="US")).scalar_one()
        risk=BuyRiskPreIOProof(admission,rev,self.holdings(),tuple(sorted(tuple(r) for r in rows)),4,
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
        buy_receipt_digests=[]
        for q in (1,4):
            rec=self.runtime.receipts.receive(identity=ident,symbol=symbol,attempt_id="a",
                observation=receipt(ident,"a","92","BUY",4,q,str(self.inputs["limit_price"])),authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(rec))
            buy_receipt_digests.append(rec)
            self.assertNotEqual("TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY",audit(rec).status)
        cost=self.inputs["limit_price"]*4
        cashproof=TerminalBuyCashProof("cash","postbuy",2,1,"92","NASD","USD",cost,D("0.25"),
            D(500)-cost-D("0.25"),"buy-cash-proof",True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.runtime.refresh_buy_cash(identity=ident,
            symbol=symbol,attempt_id="a",client_key="a",proof=cashproof))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol=symbol,
            expected_revision=2,previous_snapshot_id="snap",new_snapshot_id="postbuy-holding",
            broker_holding=4,broker_orderable=4,verified_fresh_custody=True))
        self.restart(self.holdings(True),self.expected)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(rec))
        original_buy=audit(rec)
        self.assertEqual("TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY",original_buy.status)
        self.assertEqual((4,cost,"ACTUAL_BUY_FILL_NOTIONAL_BEFORE_FEE"),(original_buy.verified_applied_qty,
                 original_buy.verified_applied_notional,original_buy.price_basis))
        self.assertFalse(original_buy.order_authorized)
        binding=json.loads(original_buy.binding_json);self.assertEqual(base,binding["base_payload"])
        with self.engine.begin() as db:
            local_witness=SelectedTerminalBuyLocalWitness.capture(db,self.runtime,enrollment_table=probe.table,buy_identity=ident,
                receipt_digest=rec,symbol=symbol,verify_historical_buy=verify_historical,snapshot="postbuy-holding",term=1,cash_proof=cashproof)
        terminal_observed_at=local_witness.observed_at # actual local verified receipt observation, not exchange fill timestamp
        self.now+=timedelta(minutes=2)
        roster=dict(identity=ident,symbol=symbol,attempt_id="a",client_key="a",receipt_digest=rec,
                    custody_snapshot_id="postbuy-holding",capacity_per_symbol=4,term=1)
        self.assertEqual("US_PB1_ROSTER_ACTIVATED_NO_ORDER_AUTHORITY",self.runtime.activate_settled_pb1_holding(**roster))
        hp=self.holdings(True);self.prove_current_protection(holdings=hp)
        snap=self.protection_snaps[symbol]
        entry=cost/4;mark=(entry*D("1.035")).quantize(D(".01"))
        _,args=hard_fixture(self.us,float(mark),symbol=symbol,cycle=ident.lifecycle_id,qty=4,orderable=4)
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
            return validate_target(body,original_item=original_item,enrollment=enrollment)
        def capture_stage_context(ctx,data,**raw):
            return stage_capture(ctx,data,**raw,history=self.wire_history,gate=self.proof_gate,owner=owner)
        def capture_first_target(**kw):
            return target_capture(**kw,original_now=self.now,position=position,evidence=evidence,risk=risk,runner=current["runner"],
                prior=prior,daily=daily_history,history=self.wire_history,gate=self.proof_gate,owner=owner)
        def registry():
            obj=TypedNativeTargetRegistry(self.runtime,enrollment_table=probe.table,identity=ident,symbol=symbol,receipt_digest=rec,
                verify_historical_buy=verify_historical,verify_current_target=verify_target,verify_historical_target=historical_target)
            obj._historical_target_capture=capture_first_target
            return obj
        reg=self.registry=registry();reg.create_target_only()
        # No prior SELL/TP1 target in this fresh selected candidate. Original
        # BUY economics committed and exact native owner already verified.
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(reg.targets))
        self.assertEqual(1,self.count(self.g.dispatch_journal)) # actual original fake BUY only
        first_start=next_full_minute(terminal_observed_at)
        peak_observed=first_start+timedelta(minutes=1,seconds=1)
        self.assertGreaterEqual(peak_observed,self.now)
        peak_px=(entry*D("1.035")).quantize(D(".01"))
        close_px=(entry*D("1.005")).quantize(D(".01"))
        with TemporaryDirectory(prefix="str05-held-minute-fixture-") as tmp:
            path=Path(tmp)/"native-held.sqlite3"
            # Actual selected synthetic observer receives peak first, before
            # the next minute has completed. No retrospective peak stamp.
            self.now=peak_observed
            first_raw=held_row(self.us,first_start,peak_px)
            peak_cap=capture_held(self.us,symbol=symbol,now=self.now,rows=[first_raw])
            win=self.runtime._gate.window
            kwargs=dict(symbol=symbol,session_open=win.start,session_close=win.market_close,
                        terminal_observed_at=terminal_observed_at)
            first=verified_store(peak_cap,self.us,now=self.now,db_path=path,minimum=1,**kwargs)[0]
            self.assertEqual(peak_px,first.close)
            self.now=first_start+timedelta(minutes=2,seconds=2)
            current_raw=held_row(self.us,first_start+timedelta(minutes=1),close_px)
            current_cap=capture_held(self.us,symbol=symbol,now=self.now,rows=[current_raw,first_raw])
            rows=verified_store(current_cap,self.us,now=self.now,db_path=path,minimum=2,**kwargs)
            self.assertEqual((peak_px,close_px),tuple(b.close for b in rows))
            # Actual fresh scoped balance source and genuine native-shaped
            # WS quote, never the completed minute close substituted as quote.
            self.prove_current_protection(holdings=hp)
            snap=self.protection_snaps[symbol]
            mark=(entry*D("1.02")).quantize(D(".01")) if case=="str05_recovered" else close_px
            q=self.native_quote(symbol,mark,bid=mark,ask=mark+D(".01"))
            self.assertEqual(("QUEUED",),self.runtime.offer_quote(q))
            c=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
            self.assertEqual(ClockSource.NATIVE_EXCHANGE,c.item.event.clock_source)
            runner=runner|{"verified_high":float(first.high)}
            params=dict(rt=self.runtime,reg=reg,claim=c,holdings=hp,position=position,evidence=evidence,risk=risk,
                runner=runner,gate=self.proof_gate,owner=owner,peak=peak_cap,current=current_cap,db_path=path,
                local_witness=local_witness,local_seal=local_witness.seal,snapshot=snap,term=1,basis=BASIS)
            def snapshot():
                with self.engine.connect() as db:
                    tables=list(self.g.metadata.tables.values())+[applications,settlement_evidence,reg.targets,reg.native_enrollment,
                         self.runtime._inbox.events,self.runtime._buy.outcomes,self.runtime._sell.outcomes]
                    from tp1_common_locked_continuation import _primitive
                    return tuple((t.name,tuple(sorted(dump(_primitive(dict(r))) for r in db.execute(sa.select(t)).mappings().all()))) for t in tables)
            prior_state=snapshot()
            def decide(**changes):
                with self.engine.begin() as db:return read_selected_decision(db,**(params|changes))
            result=decide()
            self.assertFalse(result.order_authorized)
            if case=="str05_recovered":
                self.assertEqual("US_REVIEW_NO_NEW_TARGET",result.status)
                self.assertEqual(0,result.target_qty)
            else:
                self.assertEqual(("STR05_TYPED_TARGET_AUDIT_ONLY",2),(result.status,result.target_qty))
                self.assertEqual(result,decide())
                data=json.loads(result.body);adv=data["advisory"]
                self.assertEqual(("STR05_B",2,4),(adv["stage"],adv["target_qty"],adv["holding_qty"]))
                self.assertEqual((cost,cost,D(0)),(D(adv["initial_cost"]),D(adv["remaining_cost"]),D(adv["realized_pnl"])))
                self.assertTrue(100*D(adv["peak_cycle_profit"])>=3*cost)
                self.assertTrue(100*D(adv["completed_profit"])<=cost and 100*D(adv["fresh_profit"])<=cost)
                self.assertEqual((peak_cap.digest,current_cap.digest),(data["peak_source"],data["current_source"]))
                self.assertEqual("ACTUAL_BUY_FILL_NOTIONAL_BEFORE_FEE",data["gross_price_basis"])
                self.assertFalse(data["source_authenticated"]);self.assertFalse(data["stage_completed"])
                self.assertEqual(D(".25"),D(data["actual_fixture_buy_fee"]))
            self.assertEqual(prior_state,snapshot())
            # Same source payload but coherent wrong scope, retrospective
            # peak substitution, duplicates/forming/gap native raw rows.
            data=json.loads(current_cap.body);data["symbol"]="WRONG";bad_scope=HeldMinuteCapture(dump(data),dg(data))
            altered=json.loads(local_witness.seal.body)
            altered["terminal_local_observed_at"]=(terminal_observed_at-timedelta(minutes=1)).isoformat()
            forged_text=dump(altered);forged_seal=TerminalBuyLocalSeal(forged_text,sha256(forged_text.encode()).hexdigest())
            bad_sources=[dict(current=bad_scope),dict(peak=current_cap),dict(local_seal=forged_seal),
                         dict(local_witness=replace(local_witness,seal=forged_seal),local_seal=forged_seal),
                         dict(local_witness=replace(local_witness))]
            for raw in ([first_raw,first_raw,current_raw],[first_raw,held_row(self.us,first_start+timedelta(minutes=2),close_px)],
                        [current_raw]):
                cap=capture_held(self.us,symbol=symbol,now=self.now,rows=raw)
                bad_sources.append(dict(current=cap))
            for bad in bad_sources:
                denied=decide(**bad);self.assertEqual("STR05_TYPED_INPUT_UNPROVEN",denied.status);self.assertFalse(denied.order_authorized)
            # Actual original higher priority native Runner decision must
            # block the new partial; wrong owner/cost/risk/current custody too.
            neg=[dict(runner=runner|{"trend_state":"EXIT"}),dict(risk=risk|{"verified_native_risk_row":False}),
                 dict(position=position|{"entry_price":float(entry+D(".01"))}),
                 dict(owner=replace(owner,term=owner.term+1)),dict(snapshot="wrong-source")]
            for bad in neg:
                denied=decide(**bad);self.assertFalse(denied.order_authorized)
                self.assertNotEqual("STR05_TYPED_TARGET_AUDIT_ONLY",denied.status)
                self.assertEqual(0,denied.target_qty)
            old_now=self.now
            try:
                self.now+=timedelta(seconds=6)
                denied=decide();self.assertEqual("STR05_TYPED_INPUT_UNPROVEN",denied.status)
            finally:self.now=old_now
            self.assertEqual(prior_state,snapshot())
            self.assertEqual(result,decide())
            # Coherently hashed, but orphan original target/enrollment/cash
            # source rows in the actual same-writer transaction are denied.
            for orphan in ("TARGET","ENROLLMENT","CASH_REFRESH","OTHER_CASH_ACCOUNT"):
                with self.engine.begin() as db:
                    sp=db.begin_nested()
                    try:
                        if orphan=="TARGET":
                            key=dict(market="US",account=ident.account_id,owner="US_STANDARD",cycle="orphan-str05-fixture",stage="TP1")
                            body=dump(dict(key=key,symbol=symbol,fixture_only=True,contract_sha=binding["candidate_sha"]))
                            db.execute(reg.targets.insert().values(**key,symbol=symbol,contract_sha=binding["candidate_sha"],
                                       body=body,digest=sha256(body.encode()).hexdigest()))
                        elif orphan=="ENROLLMENT":
                            old=dict(db.execute(sa.select(reg.native_enrollment)).mappings().one());body=json.loads(old["body"])
                            body["identity"]["lifecycle_id"]="orphan-str05-fixture";body["attempt_id"]="orphan-str05-attempt"
                            body=dump(body)
                            db.execute(reg.native_enrollment.insert().values(**(old|{"cycle":"orphan-str05-fixture","attempt_id":"orphan-str05-attempt",
                                "body":body,"digest":sha256(body.encode()).hexdigest()})))
                        elif orphan=="CASH_REFRESH":
                            old=dict(db.execute(sa.select(self.runtime._cash_gate.cash_refreshes)).mappings().one())
                            db.execute(self.runtime._cash_gate.cash_refreshes.insert().values(**(old|{"attempt_id":"orphan-str05-refresh",
                                "snapshot_id":"orphan-str05-cash-snapshot"})))
                        else:
                            db.execute(self.runtime._cash_gate.cash.insert().values(market="US",account="f"*64,currency="USD",
                                epoch=ident.trading_epoch_id,snapshot_id="unexpected-cash",spendable_micros=1,uncertain=False))
                        self.assertEqual("STR05_TYPED_INPUT_UNPROVEN",read_selected_decision(db,**params).status,orphan)
                    finally:sp.rollback()
                self.assertEqual(prior_state,snapshot())
            self.assertEqual(result,decide())
            # Original actual durable completed-minute conflict quarantine
            # after exact prior source: never auto-restore conflict.
            from trader.us.entry_timing.opening_observer import open_store,persist_bars,load_bars
            from contextlib import closing
            with closing(open_store(path)) as db:
                conflict=held_row(self.us,first_start+timedelta(minutes=1),close_px+D(".02"))
                persist_bars(db,trade_date=self.us.trading_date.isoformat(),symbol=symbol,owner="US_STANDARD",
                    native_rows=[conflict],now_et=self.now,observation_id="fixture-conflicting-minute",
                    observed_epoch=self.now.timestamp())
                self.assertEqual(1,len(load_bars(db,trade_date=self.us.trading_date.isoformat(),symbol=symbol)))
            denied=decide();self.assertEqual("STR05_TYPED_INPUT_UNPROVEN",denied.status)
            self.assertEqual(prior_state,snapshot())
            self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(reg.targets))
            self.assertEqual(0,self.count(self.runtime._sell.outcomes));self.assertEqual(1,self.count(self.g.dispatch_journal))
            print("US_STR05_TYPED_DECISION_GATE "+json.dumps(dict(load=n,case=case,decision_status=result.status,target=result.target_qty,
                first_observed_peak=True,current_completed_native=True,actual_buy_qty=4,actual_buy_cost=str(cost),
                gross_cost_basis="ACTUAL_BUY_FILL_NOTIONAL_BEFORE_FEE",native_source_observations=2,
                old_contract_preserved=True,original_tp_priority_checked=True,source_mutation_denied=len(bad_sources),context_priority_denied=len(neg),
                stale_denied=True,actual_conflict_quarantine_denied=True,coherent_local_observation_time_denied=True,cloned_local_witness_denied=True,
                coherent_orphan_roots_denied=4,all_pg_state_unchanged=True,
                fake_buy=1,fake_sell=0,actual_orders=0,order_authorized=False,stage_completed=False),sort_keys=True),flush=True)
