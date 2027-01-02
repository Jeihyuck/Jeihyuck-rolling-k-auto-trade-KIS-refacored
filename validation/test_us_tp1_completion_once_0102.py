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
from us_tp1_completion_once_profiler_0102 import ThirdBoundaryProfiler
from us_tp1_completion_once_0102 import completed_once,Terminal3CompletionRawContext
from contextlib import nullcontext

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
        variant=os.environ["CC_V4_DONE_VARIANT"]
        self.assertIn(variant,("B","C"))
        selected=patch.object(USStandardTP1ThirdFixture,"completed",completed_once) if variant=="C" else nullcontext()
        with selected:self.exercise(case="third_final")
        self.assertEqual({"prior_daily","prior_projection","buy_source","buy_enroll","first_target","pre_source","reserve","arm","fake","native_book","ack","receive","cold_receipt","post_source","done"},set(self.profile.boundaries))
        print("US_TP1_HISTORY_PAIRED_PROFILE "+json.dumps(dict(load=int(os.environ["CC_V4_TP1_LOAD"]),sample=self._profile_index,
            variant=os.environ["CC_V4_DONE_VARIANT"],adverse=bool(getattr(self,"_candidate_mutations",False)),full_fixture_ms=(perf_counter()-t0)*1000,
            cold_worker_wall_ms=self.cold_worker_wall_ms,boundaries=self.profile.boundaries),sort_keys=True,separators=(",",":"),allow_nan=False),flush=True)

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
        plan=ProspectiveUSReviewPlan(scope,portfolio,definition,_dump(base),base["sha256"],"SELECTIVE",True)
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
        # A new real native-shaped quote creates one protection claim.
        quote=self.native_quote(symbol,mark,bid=mark,ask=mark+D(".01"))
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(quote))
        first=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual(symbol,first.item.event.symbol)
        decision=derive(original_buy,first.item,hp,self.now,runner)
        self.assertIsNotNone(decision);self.assertEqual(("SELECTIVE75",3),(decision["classification"],decision["target_qty"]))
        missing=derive(original_buy,first.item,hp,self.now,runner,feature_input=None)
        self.assertEqual("FALLBACK",missing["classification"])
        self.assertIsNone(derive(original_buy,first.item,hp,self.now,runner|{"partial_stage_status":"ACTIVE"}))
        self.assertIsNone(derive(original_buy,first.item,hp,self.now,runner,proven=False))
        # Actual historical target is part of the same INSERT, not a later sidecar.
        hit=[]
        def abort_target(conn,cursor,statement,parameters,ctx,executemany):
            st=getattr(getattr(ctx,"compiled",None),"statement",None)
            if getattr(st,"is_insert",False) is True and getattr(st,"table",None) is reg.targets:
                hit.append(cursor.rowcount);raise RuntimeError("prospective target atomic fault")
        sa.event.listen(self.engine,"after_cursor_execute",abort_target)
        try:
            with self.assertRaisesRegex(RuntimeError,"prospective target atomic fault"):
                reg.freeze(first,symbol=symbol,cycle=ident.lifecycle_id,holdings=hp,decision=FixtureDecision(**decision),term=1,
                    snapshot_id=snap,clock=lambda:self.now,max_quote_age=timedelta(seconds=5))
        finally:sa.event.remove(self.engine,"after_cursor_execute",abort_target)
        self.assertEqual([1],hit);self.assertEqual(0,self.count(reg.targets));self.assertEqual(0,self.count(self.g.reservations))
        t=perf_counter();frozen=self.profile.measure(self,"first_target",lambda:reg.freeze(first,symbol=symbol,cycle=ident.lifecycle_id,holdings=hp,
            decision=FixtureDecision(**decision),term=1,snapshot_id=snap,clock=lambda:self.now,max_quote_age=timedelta(seconds=5)))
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
        # A later full classification cannot replace the original selected 3.
        self.now+=timedelta(seconds=1);later=(entry*D("1.05")).quantize(D(".01"))
        quote2=self.native_quote(symbol,later,bid=later,ask=later+D(".01"))
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(quote2))
        c2=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
        current["runner"]=runner|{"verified_high":float(later)}
        decision2=derive(original_buy,c2.item,hp,self.now,current["runner"])
        self.assertEqual(("FULL",4),(decision2["classification"],decision2["target_qty"]))
        old_target=reg.freeze(c2,symbol=symbol,cycle=ident.lifecycle_id,holdings=hp,decision=FixtureDecision(**decision2),
                  term=1,snapshot_id=snap,clock=lambda:self.now,max_quote_age=timedelta(seconds=5))
        self.assertEqual(("FIRST_TARGET_ALREADY_FROZEN_AUDIT_ONLY",frozen.digest),(old_target.status,old_target.digest))
        route=USStandardTP1FixtureRoute(self.runtime,registry=reg,gate=self.proof_gate,owner=owner,basis=BASIS,
                  mode="ISOLATED_VALIDATION_FAKE_TRANSPORT_ONLY",historical_capture=capture_stage_context)
        self.assertTrue(self.runtime.configure_standard_tp1_fixture(route))
        options=dict(holdings=hp,position=position,evidence=evidence,risk_witness=risk,
             runner_evidence=current["runner"],prior=prior,attempt_id="native-tp1-partial",writer_term=1,
             custody_snapshot_id=snap,verified_fresh_custody=True)
        proof=route.prepare(c2,**options);sell=tp1_identity(self.us,ident.lifecycle_id)
        self.assertEqual(3,proof.qty)
        out=self.runtime.reserve_native_standard_tp1(c2,**options)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",3,sell),(out.status,out.qty,out.identity))
        arm=dict(identity=sell,symbol=symbol,attempt_id=proof.attempt_id,writer_term=1,
                 custody_snapshot_id=snap,verified_fresh_quote=True)
        permit=self.runtime.arm_sell(**arm);self.assertIsNotNone(permit)
        fake=FakeTransport("lost_ack");submitted=self.now.replace(microsecond=0)
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual([proof.attempt_id],fake.requests)
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertIsNone(self.runtime.arm_sell(**arm))
        # Actual original native order-book normalization discovers lost ACK
        # and partial fill from read-only fake inquire-ccnl callback.
        self.now+=timedelta(seconds=1)
        partial_raw=raw_order(self.us,symbol=symbol,order_no="93",submitted_at=submitted,
                              qty=3,filled=1,open_qty=2,price=later,status="PARTIALLY_FILLED")
        partial_book=read_fake_book(self.us,now=self.now,pages=([partial_raw],))
        self.assertEqual(1,partial_book.pages)
        partial=exact_original(partial_book,symbol=symbol,broker_order_no="93",requested=3,filled=1,
            open_qty=2,price=later,submitted_at=submitted,status="PARTIALLY_FILLED")
        self.assertIsNotNone(partial)
        ack_body=dict(kind="US_ORIGINAL_NATIVE_ACK_FAKE_BOOK_FIXTURE_V1",attempt_id=proof.attempt_id,
            client_key=proof.client_key,action_key=sell.action_key,broker_order_no="93",symbol=symbol,side="SELL",
            exchange="NASD",book_digest=partial_book.raw_pages_digest,raw=partial["raw"],source_authenticated=False)
        ack_digest=dg(ack_body)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.runtime.receipts.bind_ack(side="SELL",identity=sell,symbol=symbol,
            attempt_id=proof.attempt_id,client_key=proof.client_key,broker_order_no="93",exchange="NASD",
            proof_digest=ack_digest,authoritative_ack=True))
        self.assertEqual("ACK_ALREADY_BOUND",self.runtime.receipts.bind_ack(side="SELL",identity=sell,symbol=symbol,
            attempt_id=proof.attempt_id,client_key=proof.client_key,broker_order_no="93",exchange="NASD",
            proof_digest=ack_digest,authoritative_ack=True))
        partial_digest=dg(dict(kind="US_ORIGINAL_NATIVE_PARTIAL_FAKE_BOOK_FIXTURE_V1",book=partial_book.raw_pages_digest,
                  row=partial["raw"],attempt_id=proof.attempt_id,client_key=proof.client_key))
        obs=SettlementObservation("practice","US",sell.account_id,sell.trading_epoch_id,sell.strategy_owner,
            sell.lifecycle_id,proof.client_key,sell.trade_date,"NASD","93","SELL",3,1,
            "KIS_ORDER_CUMULATIVE_ACTUAL",partial_digest,"USD",later)
        part_receipt=self.runtime.receipts.receive(identity=sell,symbol=symbol,attempt_id=proof.attempt_id,
                    observation=obs,authoritative_fill=True)
        def snapshot():
            with self.engine.connect() as db:
                a=db.execute(sa.select(self.g.actions).where(self.g.actions.c.action_key==sell.action_key)).mappings().one()
                r=db.execute(sa.select(self.g.reservations).where(self.g.reservations.c.attempt_id==proof.attempt_id)).mappings().one()
                t=db.execute(sa.select(self.g.attempts).where(self.g.attempts.c.attempt_id==proof.attempt_id)).mappings().one()
                c=db.execute(sa.select(self.g.custody).where(self.g.custody.c.symbol==symbol)).mappings().one()
                cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
                apps=tuple(db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional,
                    applications.c.priced_qty,applications.c.price_status,applications.c.settlement_status).order_by(applications.c.side)).all())
                ev=tuple(db.execute(sa.select(settlement_evidence.c.side,settlement_evidence.c.confirmed_cumulative_qty,
                    settlement_evidence.c.execution_price,settlement_evidence.c.evidence_digest)
                    .order_by(settlement_evidence.c.side,settlement_evidence.c.confirmed_cumulative_qty)).all())
                return dict(action=dict(a),reservation=dict(r),attempt=dict(t),custody=dict(c),cash=dict(cash),apps=apps,evidence=ev)
        pre_drain=snapshot()
        self.assertEqual(0,pre_drain["reservation"]["filled"])
        self.assertEqual("APPLIED",self.runtime.receipts.drain(part_receipt))
        partial_state=snapshot()
        self.assertEqual("APPLIED",self.runtime.receipts.drain(part_receipt));self.assertEqual(partial_state,snapshot())
        self.assertEqual((3,1,False),(partial_state["reservation"]["requested"],partial_state["reservation"]["filled"],partial_state["reservation"]["terminal"]))
        self.assertEqual(("PARTIALLY_SATISFIED",3,1,2,proof.attempt_id),(partial_state["action"]["action_state"],
            partial_state["action"]["target_qty"],partial_state["action"]["cumulative_filled_qty"],
            partial_state["action"]["remaining_target_qty"],partial_state["action"]["active_attempt_id"]))
        self.assertEqual("PARTIALLY_FILLED",partial_state["attempt"]["attempt_state"])
        self.assertEqual((3,3,True),(partial_state["custody"]["holding"],partial_state["custody"]["orderable"],partial_state["custody"]["uncertain"]))
        self.assertEqual((pre_drain["cash"]["spendable_micros"],True,pre_drain["cash"]["revision"]+1),
            (partial_state["cash"]["spendable_micros"],partial_state["cash"]["uncertain"],partial_state["cash"]["revision"]))
        self.assertEqual((("BUY",4,cost,4,"CONFIRMED","SETTLED"),("SELL",1,later,1,"CONFIRMED","PARTIALLY_SETTLED")),partial_state["apps"])
        # Partial receipt is real original economics within this fake book;
        # cancellation is a separate read-only terminal source, no cancel POST.
        self.now+=timedelta(seconds=3)
        cancel_at=self.now-timedelta(seconds=1)
        parent_raw=raw_order(self.us,symbol=symbol,order_no="93",submitted_at=submitted,
                     qty=3,filled=1,open_qty=0,price=later,status="CANCELLED")
        child_raw=raw_order(self.us,symbol=symbol,order_no="94",submitted_at=cancel_at,qty=2,filled=0,
                    open_qty=0,price=D(0),status="CANCELLED",original_order_no="93")
        buy_raw=raw_order(self.us,symbol=symbol,order_no="92",submitted_at=datetime.fromisoformat(original_buy.context.quote.event.source_at.isoformat()),
                       qty=4,filled=4,open_qty=0,price=entry,status="FILLED",side="BUY")
        terminal_book=read_fake_book(self.us,now=self.now,pages=([parent_raw],[child_raw,buy_raw]))
        self.assertEqual(2,terminal_book.pages)
        terminal=exact_terminal_cancel(terminal_book,symbol=symbol,broker_order_no="93",cancel_order_no="94",
               requested=3,filled=1,cancelled=2,price=later,submitted_at=submitted)
        self.assertIsNotNone(terminal)
        self.assertIsNone(exact_terminal_cancel(terminal_book,symbol=symbol,broker_order_no="93",cancel_order_no="94",
               requested=3,filled=0,cancelled=3,price=later,submitted_at=submitted))
        bad_raw=json.loads(terminal_book.raw_pages_json);bad_raw["query"]["complete"]=False
        self.assertIsNone(verify_book(replace(terminal_book,raw_pages_json=dump(bad_raw),raw_pages_digest=dg(bad_raw))))
        c0=partial_state["custody"]
        native_source=NativeCancelSourceFixture("US",sell.account_id,symbol,sell.trading_epoch_id,sell.lifecycle_id,
            sell.action_key,proof.attempt_id,proof.client_key,sell.trade_date,"NASD","93","94",3,1,2,0,self.now,
            terminal_book.query_id,terminal_book.pages,terminal_book.raw_pages_json,terminal_book.raw_pages_digest,
            ack_digest,part_receipt,later,c0["snapshot_id"],c0["revision"])
        self.assertTrue(native_source.valid())
        # Independently retained fixture source, NOT an atomic product
        # cancel-source table/migration. Actual generic cancel recovery uses
        # the original digest+custody witness and lacks this raw source row.
        md=sa.MetaData()
        source_table=self.cancel_source_table=sa.Table("cc_v4_fixture_us_tp1_cancel_raw_source",md,
              sa.Column("attempt",sa.String,primary_key=True),sa.Column("kind",sa.String,primary_key=True),
              sa.Column("body",sa.Text,nullable=False),sa.Column("digest",sa.String(64),nullable=False))
        source_table.create(self.engine)
        with self.engine.begin() as db:
            db.execute(source_table.insert().values(attempt=proof.attempt_id,kind="PARTIAL_BOOK",
                   body=partial_book.raw_pages_json,digest=partial_book.raw_pages_digest))
            db.execute(source_table.insert().values(attempt=proof.attempt_id,kind="CANCEL_SOURCE",
                   body=dump(native_source.payload()),digest=native_source.sha256))
        cancel_proof=TerminalCancellationEvidence("93","94",proof.client_key,sell.trade_date,"NASD",
                   3,1,2,0,native_source.sha256,True,CancellationCustodyWitness(1,c0["revision"],c0["snapshot_id"],3,later,ack_digest))
        self.assertTrue(cancel_proof.valid())
        # Same original recovery path for ordinary US; cancel raw source
        # digest is checked independently here, original generic row is not
        # considered sufficient native evidence for future continuation.
        canceller=IsolatedCancelRecovery(self.g)
        self.assertEqual("CANCEL_STALE_ORIGINAL_ACK_WITNESS",canceller.apply(identity=sell,symbol=symbol,attempt_id=proof.attempt_id,
              proof=replace(cancel_proof,custody_witness=replace(cancel_proof.custody_witness,ack_proof_digest="f"*64))))
        self.assertEqual(partial_state,snapshot())
        self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",
            canceller.apply(identity=sell,symbol=symbol,attempt_id=proof.attempt_id,proof=cancel_proof))
        cancelled_state=snapshot()
        self.assertEqual(("PARTIALLY_SATISFIED",3,1,2,None),(cancelled_state["action"]["action_state"],
            cancelled_state["action"]["target_qty"],cancelled_state["action"]["cumulative_filled_qty"],
            cancelled_state["action"]["remaining_target_qty"],cancelled_state["action"]["active_attempt_id"]))
        self.assertEqual("CANCELLED_PARTIAL_FILL",cancelled_state["attempt"]["attempt_state"])
        self.assertEqual((3,1,True),(cancelled_state["reservation"]["requested"],cancelled_state["reservation"]["filled"],cancelled_state["reservation"]["terminal"]))
        self.assertEqual((3,3,True,c0["revision"]+1),(cancelled_state["custody"]["holding"],cancelled_state["custody"]["orderable"],
                       cancelled_state["custody"]["uncertain"],cancelled_state["custody"]["revision"]))
        self.assertEqual(partial_state["apps"],cancelled_state["apps"]);self.assertEqual(partial_state["evidence"],cancelled_state["evidence"])
        self.assertEqual(partial_state["cash"],cancelled_state["cash"])
        # Ordinary original generic recovery checks old custody witness
        # before replay row lookup. Exact replay is conservatively stale,
        # unlike native TQQQ canonical replay; no repeat economic mutation.
        self.assertEqual("CANCEL_STALE_CUSTODY_WITNESS",
            canceller.apply(identity=sell,symbol=symbol,attempt_id=proof.attempt_id,proof=cancel_proof))
        self.assertEqual(cancelled_state,snapshot())
        with self.engine.connect() as db:
            native_cancel_row=db.execute(sa.select(self.g.cancel_proofs).where(self.g.cancel_proofs.c.attempt_id==proof.attempt_id)).mappings().one()
            self.assertTrue(generic_cancel_row_is_source_proof(row=native_cancel_row,source=native_source))
            self.assertFalse(generic_cancel_row_is_source_proof(row=native_cancel_row))
        # Original complete account source AFTER terminal observation confirms
        # residual 3, no local active reserve, no stage retry authority.
        self.now+=timedelta(seconds=1);self.position_qty=3;hp3=self.holdings(True)
        calls=[0]
        def fresh_source(s):
            calls[0]+=1
            return witness(s,self.account,self.now,tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in hp3.proven))
        bal=self.runtime.refresh_pb1_balance_source(read_balance=fresh_source)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",bal.source_status);self.assertEqual(1,calls[0])
        fresh_snap=dict(bal.snapshots)[symbol]
        current_state=snapshot()
        self.assertEqual((3,3,False),(current_state["custody"]["holding"],current_state["custody"]["orderable"],current_state["custody"]["uncertain"]))
        self.assertEqual(fresh_snap,current_state["custody"]["snapshot_id"])
        # Re-open runtime/pool, retain original fixture raw source+target in
        # isolated tables. No real process source authentication reconstructed.
        self.restart(hp3,self.expected);reg=self.registry=registry()
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual([proof.attempt_id],fake.requests);self.assertIsNone(self.runtime.arm_sell(**(arm|{"custody_snapshot_id":fresh_snap})))
        self.assertEqual(current_state,snapshot())
        def req(ok,label):
            if not ok:raise ValueError("US_CONTINUATION_FIXTURE:"+label)
        kind="US_STANDARD_TP1_NATIVE_VALIDATION_V1"
        stagekey=key_for(self.us,symbol,sell.lifecycle_id)
        g=self.g;rt=self.runtime
        physical=dict(market="US",account=sell.account_id,symbol=symbol)
        def one(c,t,where):return c.execute(sa.select(t).where(g._where(t,where))).mappings().one_or_none()
        def build_root(c):
            en,buy=reg._native_projection(c,stagekey);row=one(c,reg.targets,stagekey)
            req(en is not None and buy is not None and buy.order_authorized is False and row is not None,"target enrollment")
            retained=reg._verified_target(c,row,stagekey,en)
            req(retained is not None and retained.digest==frozen.digest and retained.order_authorized is False,"first target")
            d=json.loads(retained.body);binding2=json.loads(buy.binding_json)
            req(buy.verified_applied_qty==4 and buy.verified_applied_notional==cost and binding2["legacy_sha"]==base["sha256"],"terminal original BUY")
            root=StageTargetRoot(sell,symbol,retained.body,retained.digest,binding2["candidate_sha"],base["sha256"],kind,
                   buy.enrollment_digest,buy.receipt_digest,d["target_qty"],d["holding"],d["event_id"],d["event_digest"],
                   datetime.fromisoformat(d["observed_at"]))
            req(root.valid(),"common root")
            return root
        def build_leg(c,root):
            a=one(c,g.actions,dict(action_key=sell.action_key));t=one(c,g.attempts,dict(attempt_id=proof.attempt_id))
            r=one(c,g.reservations,dict(attempt_id=proof.attempt_id));p=one(c,g.us_standard_tp1_proofs,dict(attempt_id=proof.attempt_id))
            j=one(c,g.dispatch_journal,dict(attempt_id=proof.attempt_id));ackrow=one(c,g.ack_bindings,dict(attempt_id=proof.attempt_id))
            rr=one(c,g.receipts,dict(digest=part_receipt));cr=one(c,g.cancel_proofs,dict(attempt_id=proof.attempt_id))
            req(all(x is not None for x in (a,t,r,p,j,ackrow,rr,cr)),"all original rows")
            # The immutable first leg is re-read even while an exact ordinal2
            # attempt is active. Common terminal audit separately checks current action.
            req(a["target_qty"]==3 and a["action_key"]==sell.action_key
                and t["attempt_no"]==1 and t["action_key"]==sell.action_key and t["client_order_key"]==proof.client_key
                and t["requested_qty"]==3 and t["cumulative_filled_qty"]==1 and t["attempt_state"]=="CANCELLED_PARTIAL_FILL"
                and t["authoritative"] is True and r["action_key"]==sell.action_key and all(r[k]==v for k,v in physical.items())
                and r["client_key"]==proof.client_key and (r["requested"],r["filled"],r["terminal"],r["writer_term"])==(3,1,True,1),
                "terminal action/reservation exact")
            req(p["market"]=="US" and p["account"]==sell.account_id and p["cycle"]==sell.lifecycle_id and p["stage"]=="TP1"
                and p["proof_digest"]==proof.digest and p["payload"]==proof.body and sha256(p["payload"].encode()).hexdigest()==p["proof_digest"],
                "exact typed stage proof")
            pd=json.loads(p["payload"])
            req(pd["kind"]==kind and pd["target_digest"]==root.target_digest and pd["action_key"]==sell.action_key
                and pd["original_buy_enrollment"]==root.original_buy_enrollment and pd["original_buy_receipt"]==root.original_buy_receipt
                and pd["legacy_sha"]==root.legacy_sha and pd["candidate_sha"]==root.candidate_sha and pd["qty"]==3
                and pd["client_key"]==proof.client_key and pd["attempt_id"]==proof.attempt_id,"canonical stage links")
            ev=one(c,rt._inbox.events,dict(identity=pd["event_id"]));o=one(c,rt._sell.outcomes,dict(identity=pd["event_id"]))
            req(ev is not None and o is not None and ev["state"]=="DONE" and ev["digest"]==pd["event_digest"]
                and o["digest"]==ev["digest"] and o["action_key"]==sell.action_key and o["attempt_id"]==proof.attempt_id
                and o["client_key"]==proof.client_key and o["qty"]==3,"linked original quote/outcome")
            item=decode(ev["payload"],ev["digest"])
            req(item.event.clock_source is ClockSource.NATIVE_EXCHANGE and item.event.symbol==symbol and item.quote.bid==later
                and encode(item)[1]==pd["event_digest"],"retained original native execution decision")
            req(j["action_key"]==sell.action_key and j["status"]=="FAKE_ACK_LOST" and j["writer_term"]==1
                and j["snapshot_id"]==snap and type(j["token_digest"]) is str and len(j["token_digest"])==64
                and all(v in "0123456789abcdef" for v in j["token_digest"]) and j["kr_native_intent"] is None and ackrow["side"]=="SELL" and ackrow["client_key"]==proof.client_key
                and ackrow["broker_order_no"]=="93" and ackrow["exchange"]=="NASD" and ackrow["trade_date"]==sell.trade_date
                and all(ackrow[k]==v for k,v in physical.items()) and ackrow["proof_digest"]==ack_digest,"native dispatch/ACK")
            req(rr["state"]=="APPLIED" and rr["attempt_id"]==proof.attempt_id
                and all(rr[k]==v for k,v in physical.items()) and receipt_digest_fn(rr["body"])==part_receipt,
                "retained original applied fill receipt")
            ob=rr["body"]["observation"]
            req(ob["client_order_key"]==proof.client_key and ob["broker_order_no"]=="93"
                and ob["side"]=="SELL" and ob["requested_qty"]==3 and ob["cumulative_qty"]==1
                and D(ob["execution_price"])==later and ob["evidence_digest"]==partial_digest,"receipt quantity/notional")
            rows=c.execute(sa.select(applications).where(applications.c.client_order_key==proof.client_key).limit(2)).mappings().all()
            req(len(rows)==1,"one economic application");ap=rows[0]
            ee=one(c,settlement_evidence,dict(evidence_id=ap["last_evidence_id"]))
            req(ee is not None and ap["side"]=="SELL" and ap["market"]=="US" and ap["account_scope"]==sell.account_id
                and ap["trading_epoch_id"]==sell.trading_epoch_id and ap["strategy_owner"]=="US_STANDARD"
                and ap["position_cycle_id"]==sell.lifecycle_id and (ap["requested_qty"],ap["applied_qty"],ap["priced_qty"])==(3,1,1)
                and ap["price_status"]=="CONFIRMED" and ap["settlement_status"]=="PARTIALLY_SETTLED"
                and ap["applied_notional"]==later and ee["settlement_key"]==ap["settlement_key"]
                and ee["market"]=="US" and ee["account_scope"]==sell.account_id and ee["trading_epoch_id"]==sell.trading_epoch_id
                and ee["strategy_owner"]=="US_STANDARD" and ee["position_cycle_id"]==sell.lifecycle_id and ee["client_order_key"]==proof.client_key
                and ee["side"]=="SELL" and ee["broker_trade_date"]==sell.trade_date and ee["exchange"]=="NASD" and ee["currency"]=="USD"
                and ap["broker_trade_date"]==sell.trade_date and ap["exchange"]=="NASD" and ap["currency"]=="USD"
                and ee["evidence_type"]=="KIS_ORDER_CUMULATIVE_ACTUAL" and ee["evidence_digest"]==partial_digest
                and ee["confirmed_cumulative_qty"]==1 and ee["broker_order_no"]=="93" and ee["execution_price"]==later,
                "original economic proof")
            retained_partial=one(c,source_table,dict(attempt=proof.attempt_id,kind="PARTIAL_BOOK"))
            retained_terminal=one(c,source_table,dict(attempt=proof.attempt_id,kind="CANCEL_SOURCE"))
            req(retained_partial is not None and retained_terminal is not None
                and retained_partial["body"]==partial_book.raw_pages_json and retained_partial["digest"]==partial_book.raw_pages_digest
                and retained_terminal["body"]==dump(native_source.payload()) and retained_terminal["digest"]==native_source.sha256,
                "independent original book fixture rows")
            pp=exact_original(partial_book,symbol=symbol,broker_order_no="93",requested=3,filled=1,open_qty=2,
                             price=later,submitted_at=submitted,status="PARTIALLY_FILLED")
            tt=exact_terminal_cancel(terminal_book,symbol=symbol,broker_order_no="93",cancel_order_no="94",
                             requested=3,filled=1,cancelled=2,price=later,submitted_at=submitted)
            req(pp is not None and tt is not None and pp["raw"]==ack_body["raw"] and dg(ack_body)==ackrow["proof_digest"]
                and dg(dict(kind="US_ORIGINAL_NATIVE_PARTIAL_FAKE_BOOK_FIXTURE_V1",book=partial_book.raw_pages_digest,
                          row=pp["raw"],attempt_id=proof.attempt_id,client_key=proof.client_key))==ee["evidence_digest"]
                and generic_cancel_row_is_source_proof(row=cr,source=native_source) and not generic_cancel_row_is_source_proof(row=cr)
                and native_source.ack_digest==ackrow["proof_digest"] and native_source.receipt_digest==part_receipt
                and native_source.applied_notional==ap["applied_notional"],"exact raw parent/child + original ACK/receipt")
            economic_digest=dg(dict(application={k:str(ap[k]) for k in ("settlement_key","requested_qty","applied_qty","applied_notional",
                "priced_qty","price_status","settlement_status","last_evidence_id","client_order_key")},
                evidence={k:str(ee[k]) for k in ("evidence_id","settlement_key","evidence_digest","broker_order_no","confirmed_cumulative_qty","execution_price")}))
            leg=StageAttemptTerminalAudit(1,proof.attempt_id,proof.client_key,sell.action_key,root.target_digest,None,
                 sell.trade_date,"NASD","93",3,1,later,"CANCELLED_PARTIAL_FILL",p["proof_digest"],kind,
                 ev["identity"],ev["digest"],item.event.observed_at,submitted,ack_digest,dg(dict(j)),part_receipt,
                 economic_digest,native_source.sha256,native_source.observed_at,native_source.custody_snapshot_id,
                 native_source.custody_revision,native_source)
            req(leg.valid(root),"common leg");return leg
        def build_current(c,root):
            writer=one(c,g.writer,dict(market="US",account=sell.account_id))
            inv=one(c,g.custody,physical);source_proof=inv["account_source_proof"]
            bound=c.execute(sa.select(g.binding.c.owner,g.binding.c.lifecycle).where(
                g._where(g.binding,dict(**physical,epoch=sell.trading_epoch_id))).limit(2)).all()
            req(writer is not None and writer["epoch"]==sell.trading_epoch_id and writer["term"]==1
                and bound==[("US_STANDARD",sell.lifecycle_id)] and inv["uncertain"] is False
                and inv["snapshot_id"]==fresh_snap and (inv["holding"],inv["orderable"])==(3,3),"current original writer/custody")
            poll=one(c,g.balance_poll_state,dict(market="US",account=sell.account_id))
            observed_at=datetime.fromisoformat(source_proof["observed"])
            source_digest=account_source_digest(self.us,1,source_proof["source_token"],source_proof["observed"],source_proof["rows_sha256"])
            req(source_proof["snapshot"]==fresh_snap and source_proof["revision"]==inv["revision"]
                and source_proof["holding"]==3 and source_proof["orderable"]==3 and source_proof["source_digest"]==source_digest
                and poll is not None and poll["verified_token"]==source_proof["source_token"]
                and poll["verified_source_digest"]==source_digest and poll["failures"]==0 and poll["next_ms"]==0 and poll["active_token"] is None
                and source_proof["market"]=="US" and source_proof["account"]==sell.account_id
                and source_proof["epoch"]==sell.trading_epoch_id and source_proof["date"]==sell.trade_date.isoformat()
                and source_proof["symbol"]==symbol and source_proof["owner"]=="US_STANDARD" and source_proof["lifecycle"]==sell.lifecycle_id
                and source_proof["term"]==1 and inv["revision"]>native_source.custody_revision
                and account_balance_current(inv,self.us,sell,1,lambda:self.now),
                "complete fresh native account source")
            # Close all selected fixture physical/action/global attempt/client
            # anchors, including terminal rows; no new order authority inferred.
            ids=("a",proof.attempt_id);keys=(ident.action_key,sell.action_key);clients=("a",proof.client_key)
            def complete(table,where,columns,expected,label):
                actual=c.execute(sa.select(*(table.c[k] for k in columns)).where(where).limit(len(expected)+1)).all()
                req(len(actual)==len(expected) and set(tuple(r) for r in actual)==set(expected),"closed "+label)
            def keyed(table,extra=None):
                predicates=[]
                for col,values in (("attempt_id",ids),("action_key",keys),("client_key",clients),("client_order_key",clients)):
                    if col in table.c:predicates.append(table.c[col].in_(values))
                if extra is not None:predicates.append(extra)
                return sa.or_(*predicates)
            a=g.actions;t=g.attempts;r=g.reservations;buyr=self.buy.reserved;ackr=g.ack_bindings
            complete(a,sa.or_(a.c.action_key.in_(keys),sa.and_(a.c.market=="US",a.c.account_id==sell.account_id,
                a.c.strategy_owner=="US_STANDARD",a.c.lifecycle_id==sell.lifecycle_id)),("action_key",),tuple((k,) for k in keys),"semantic action")
            complete(t,keyed(t),("attempt_id","action_key","client_order_key","attempt_no"),
                  (("a",ident.action_key,"a",1),(proof.attempt_id,sell.action_key,proof.client_key,1)),"global attempts/client")
            complete(r,keyed(r,g._where(r,physical)),("attempt_id","action_key","client_key","terminal","filled"),
                  ((proof.attempt_id,sell.action_key,proof.client_key,True,1),),"physical SELL")
            complete(buyr,keyed(buyr,g._where(buyr,physical)),("attempt_id","action_key","client_key","terminal","filled_qty"),
                  (("a",ident.action_key,"a",True,4),),"physical BUY")
            complete(ackr,keyed(ackr,sa.or_(g._where(ackr,physical),g._where(ackr,dict(market="US",account=sell.account_id,
                trade_date=sell.trade_date,exchange="NASD")))),("attempt_id","side","client_key","broker_order_no"),
                  (("a","BUY","a","92"),(proof.attempt_id,"SELL",proof.client_key,"93")),"physical/venue ACK")
            rr=g.receipts
            complete(rr,keyed(rr,g._where(rr,physical)),("attempt_id","digest","state"),
                  tuple(("a",dig,"APPLIED") for dig in buy_receipt_digests)+((proof.attempt_id,part_receipt,"APPLIED"),),"physical APPLIED receipts")
            j=g.dispatch_journal
            complete(j,keyed(j),("attempt_id","action_key","status"),
                  (("a",ident.action_key,"FAKE_ACK_LOST"),(proof.attempt_id,sell.action_key,"FAKE_ACK_LOST")),"journal")
            outcomes=(rt._buy.outcomes,rt._sell.outcomes)
            complete(outcomes[0],keyed(outcomes[0]),("attempt_id","action_key","client_key","qty"),
                  (("a",ident.action_key,"a",4),),"BUY outcome")
            complete(outcomes[1],keyed(outcomes[1]),("attempt_id","action_key","client_key","qty"),
                  ((proof.attempt_id,sell.action_key,proof.client_key,3),),"SELL outcome")
            p=g.us_standard_tp1_proofs
            complete(p,keyed(p,g._where(p,dict(market="US",account=sell.account_id,cycle=sell.lifecycle_id))),
                 ("attempt_id","proof_digest"),((proof.attempt_id,proof.digest),),"dedicated proof")
            cr=g.cancel_proofs
            complete(cr,keyed(cr,g._where(cr,dict(market="US",account=sell.account_id,trade_date=sell.trade_date,exchange="NASD"))),
                 ("attempt_id","cancel_order_no","proof_digest"),((proof.attempt_id,"94",native_source.sha256),),"original cancellation peers")
            for local in (g.local_no_send,g.tqqq_cancel_proofs):
                complete(local,keyed(local,g._where(local,physical) if "symbol" in local.c else None),
                     ("attempt_id",),(),"no contradictory terminal evidence")
            for table in (applications,settlement_evidence):
                q=sa.or_(table.c.client_order_key.in_(clients),sa.and_(table.c.market=="US",
                    table.c.account_scope==sell.account_id,table.c.strategy_owner=="US_STANDARD",
                    table.c.position_cycle_id==sell.lifecycle_id))
                columns=("client_order_key","side","applied_qty","applied_notional") if table is applications else (
                    "client_order_key","side","confirmed_cumulative_qty","execution_price")
                expected=(("a","BUY",4,cost),(proof.client_key,"SELL",1,later)) if table is applications else (
                    ("a","BUY",1,entry),("a","BUY",4,entry),(proof.client_key,"SELL",1,later))
                complete(table,q,columns,expected,"economic application/evidence")
            return ContinuationCustodyAudit("US",sell.account_id,sell.trading_epoch_id,sell.lifecycle_id,symbol,
                 fresh_snap,inv["revision"],3,3,observed_at,self.now,timedelta(seconds=30),False,False,True,0,source_digest)
        with self.engine.begin() as db:
            # Same original writer and physical custody locks; orderless audit
            # callbacks independently repeat actual original ledger reads.
            self.assertIsNotNone(g._locked(db,g.writer,dict(market="US",account=sell.account_id),"term"))
            self.assertIsNotNone(g._locked(db,g.custody,physical,"holding"))
            root=build_root(db);leg=build_leg(db,root);cust=build_current(db,root)
            def read_action():
                row=one(db,g.actions,dict(action_key=sell.action_key))
                return StageActionAudit(sell.action_key,row["target_qty"],row["cumulative_filled_qty"],
                    row["remaining_target_qty"],row["filled_qty_before_attempt"],row["active_attempt_id"],row["action_state"],row["trade_date"])
            action=read_action()
            callbacks=dict(verify_root=lambda proposed:build_root(db)==proposed,
                verify_attempt=lambda root2,leg2:build_leg(db,root2)==leg2,
                verify_current=lambda root2,legs,act,cu:build_current(db,root2)==cu and act==read_action())
            start_audit=perf_counter()
            audit_result=audit_continuation(root=root,legs=(leg,),action=action,custody=cust,**callbacks)
            audit_ms=(perf_counter()-start_audit)*1000
            self.assertEqual(("REMAINDER_AUDIT_ONLY",1,2,2,later,False,False),
                (audit_result.status,audit_result.confirmed_stage_fill,audit_result.remaining_target,audit_result.diagnostic_qty,
                 audit_result.cumulative_notional,audit_result.order_authorized,audit_result.stage_completed))
            bad=audit_continuation(root=root,legs=(replace(leg,receipt_digest="f"*64),),action=action,custody=cust,**callbacks)
            self.assertNotEqual("REMAINDER_AUDIT_ONLY",bad.status);self.assertFalse(bad.order_authorized)
            stale=audit_continuation(root=root,legs=(leg,),action=action,custody=replace(cust,observed_at=native_source.observed_at),**callbacks)
            self.assertEqual("CURRENT_CUSTODY_OR_DEBT_UNPROVEN",stale.status)
            # Same writer/custody lock; inject terminal orphan rows in
            # reversible savepoints, prove no diagnostic remaining quantity.
            j=g.dispatch_journal;rr=g.receipts
            with db.begin_nested() as sp:
                jcopy=dict(one(db,j,dict(attempt_id=proof.attempt_id)))
                db.execute(j.insert().values(**(jcopy|{"attempt_id":"orphan-stage-journal","token_digest":"f"*64})))
                bad=audit_continuation(root=root,legs=(leg,),action=action,custody=cust,**callbacks)
                self.assertNotEqual("REMAINDER_AUDIT_ONLY",bad.status);self.assertFalse(bad.order_authorized)
                sp.rollback()
            with db.begin_nested() as sp:
                rcopy=dict(one(db,rr,dict(digest=part_receipt)))
                db.execute(rr.insert().values(**(rcopy|{"digest":"f"*64,"attempt_id":"orphan-applied-receipt"})))
                bad=audit_continuation(root=root,legs=(leg,),action=action,custody=cust,**callbacks)
                self.assertNotEqual("REMAINDER_AUDIT_ONLY",bad.status);self.assertFalse(bad.order_authorized)
                sp.rollback()
            self.assertEqual("REMAINDER_AUDIT_ONLY",audit_continuation(root=root,legs=(leg,),action=action,custody=cust,**callbacks).status)
            # Separate common joined inventory against exact previously
            # verified original selected source; no new candidate orders.
            def common_root(c):
                rr=build_root(c);en,b=reg._native_projection(c,stagekey)
                req(en is not None and b is not None and b.order_authorized is False,"original typed BUY root")
                p=PriorTerminalRoot(b.context.identity,b.context.attempt_id,b.context.client_key,"BUY",
                    b.verified_applied_qty,b.verified_applied_notional,b.receipt_digest,b.enrollment_digest)
                source_root_digest=dg(dict(original_target=rr.target_digest,buy_enrollment=b.enrollment_digest,
                    original_receipt=b.receipt_digest,market_stage_proof=proof.digest))
                return rr,(p,),source_root_digest
            def common_leg(c,rr,linked,prefix):
                actual=build_leg(c,rr)
                req(actual.attempt_id==linked.attempt_id and actual.previous_terminal_chain_digest==prefix,
                    "original selected actual linked leg")
                return actual
            def common_current(c,rr,inventory):
                return build_current(c,rr)
            def common_market_inventory(c,rr,prior,inventory,legs):
                # Re-use exact independently reviewed native book and source
                # callbacks, plus complete test-only raw-source inventory.
                book_rows=c.execute(sa.select(source_table).limit(3)).mappings().all()
                expected={(proof.attempt_id,"PARTIAL_BOOK",partial_book.raw_pages_json,partial_book.raw_pages_digest),
                    (proof.attempt_id,"CANCEL_SOURCE",dump(native_source.payload()),native_source.sha256)}
                req(len(book_rows)==2 and {(x["attempt"],x["kind"],x["body"],x["digest"]) for x in book_rows}==expected,
                    "complete exact native raw source fixture inventory")
                return (build_root(c)==rr and len(legs)==1 and build_leg(c,rr)==legs[0]
                    and build_current(c,rr).source_digest==cust.source_digest and prior==common_root(c)[1])
            kw=dict(runtime=rt,identity=sell,symbol=symbol,writer_term=1,snapshot_id=fresh_snap,
                market_proof_table=g.us_standard_tp1_proofs,market_source_tables=(source_table,),
                market_root_tables=(reg.native_enrollment,reg.targets),read_root=common_root,read_leg=common_leg,
                read_current=common_current,verify_market_inventory=common_market_inventory,mode=MODE)
            start_locked=perf_counter()
            locked=read_locked_continuation(db,**kw)
            locked_ms=(perf_counter()-start_locked)*1000
            self.assertEqual("REMAINDER_AUDIT_ONLY",locked.status)
            self.assertEqual(audit_result,locked.continuation)
            self.assertFalse(locked.order_authorized);self.assertFalse(locked.stage_completed)
            self.assertEqual(64,len(locked.inventory_digest))
            print("COMMON_LOCKED_CONTINUATION_ACTUAL_US_PREREQUISITE",dict(load=n,status=locked.status,local_audit_ms=locked_ms,order_authorized=False),flush=True)
        # Neither current dedicated first-claim route nor exact old generic
        # lower reserve can authorize continuation. The latter is diagnostic
        # only: direct original method on the same isolated schema, no arm.
        route=USStandardTP1FixtureRoute(rt,registry=reg,gate=self.proof_gate,owner=owner,basis=BASIS,
                  mode="ISOLATED_VALIDATION_FAKE_TRANSPORT_ONLY",historical_capture=capture_stage_context)
        self.assertTrue(rt.configure_standard_tp1_fixture(route))
        quote3=self.native_quote(symbol,later+D(".01"),bid=later+D(".01"),ask=later+D(".02"))
        self.assertEqual(("QUEUED",),rt.offer_quote(quote3))
        c3=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        pos3=position|{"qty":3,"orderable_qty":3}
        blocked=rt.reserve_native_standard_tp1(c3,**(options|dict(holdings=hp3,position=pos3,
            runner_evidence=current["runner"]|{"verified_high":float(later+D(".01"))},
            attempt_id="blocked-continuation",custody_snapshot_id=fresh_snap)))
        self.assertEqual("US_STANDARD_TP1_TARGET_UNPROVEN",blocked.status)
        before_old=snapshot()
        source_path=Path(os.environ["SOURCE_ROOT"])/"validation/us_tp1_original_reservation_gateway.py"
        spec=importlib.util.spec_from_file_location("trader.compact_core_v4.validation_old_tp1_gateway",source_path)
        module=importlib.util.module_from_spec(spec);sys.modules[spec.name]=module;spec.loader.exec_module(module)
        reasons=[];original_acquire=g.claims.acquire
        # Original reserve method calls existing native claim with no fresh
        # retry authorization. Exact quantity2 cannot itself release retry.
        def observed(identity,**kw):
            result=original_acquire(identity,**kw);reasons.append(result.reason);return result
        with patch.object(g.claims,"acquire",side_effect=observed):
            old=module.IsolatedReservationGateway.reserve_sell(g,scope=self.us,identity=sell,symbol=symbol,
               attempt_id="old-baseline-retry-denied",client_order_key=proof.client_key+":R:fixture",qty=2,
               writer_term=1,custody_snapshot_id=fresh_snap,verified_fresh_custody=True,_account_balance_clock=lambda:self.now)
        self.assertEqual("SEMANTIC_CLAIM_BLOCKED",old.status);self.assertEqual(["fresh_validation_required"],reasons)
        after_old=snapshot()
        for field in ("reservation","attempt","custody","cash","apps","evidence"):
            self.assertEqual(before_old[field],after_old[field])
        self.assertEqual((3,1,2,None),(after_old["action"]["target_qty"],after_old["action"]["cumulative_filled_qty"],
                   after_old["action"]["remaining_target_qty"],after_old["action"]["active_attempt_id"]))
        self.assertEqual(1,self.count(g.reservations));self.assertEqual(1,self.count(g.us_standard_tp1_proofs))
        self.assertEqual(2,self.count(g.dispatch_journal));self.assertEqual(1,self.count(g.cancel_proofs))
        self.assertEqual([proof.attempt_id],fake.requests)
        print("US_TP1_ACTUAL_PARTIAL_CANCEL",dict(load=n,buy=4,buy_cost=str(cost),frozen_target=3,later_full=4,
            original_partial_fill=1,terminal_cancelled=2,open_qty=0,remaining_target=2,fresh_holding=3,
            diagnostic_qty=audit_result.diagnostic_qty,partial_fake_GET=partial_book.pages,cancel_fake_GET=terminal_book.pages,
            cancel_POST=0,retry_POST=0,original_fake_sell_POST=1,actual_POST=0,
            baseline_retry_reason=reasons[0],exact_replay_generic_cancel="STALE_WITNESS_NO_MUTATION",
            order_authorized=False,stage_completed=False,raw_source_authenticated=False,audit_ms=audit_ms,
            elapsed_ms=(perf_counter()-start)*1000),flush=True)

        # The previous baseline proves first route and generic lower cannot
        # retry. Explicit second fixture route uses exact common same-writer
        # terminal audit plus market-specific order/receipt proofs.
        src=USOrdinal2FixtureSource(source_table,common_root,common_leg,common_current,common_market_inventory)
        second_route=USStandardTP1SecondFixture(route,source=src,mode=MODE2_PARTIAL if case in ("partial_apply","third_final") else MODE2)
        self.assertTrue(route.configure_second_fixture(second_route))
        stage2="native-tp1-ordinal2";position3=position|{"qty":3,"orderable_qty":3}
        second_kw=dict(holdings=hp3,position=position3,evidence=evidence,risk_witness=risk,
            runner_evidence=current["runner"]|{"verified_high":float(later+D(".03"))},prior=None,
            attempt_id=stage2,writer_term=1,custody_snapshot_id=fresh_snap,verified_fresh_custody=True)
        self.assertEqual("US_STANDARD_TP1_SECOND_TARGET_UNPROVEN",
            rt.reserve_native_standard_tp1_second(c3,**(second_kw|{"custody_snapshot_id":"stale-custody"})).status)
        self.assertEqual(0,self.count(g.us_standard_tp1_second_proofs))
        # Actual current threshold revalidation on residual holdings, no
        # target reclassification or second daily GET. Consume old HOLD
        # claim, then offer a fresh below-threshold native packet.
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",rt.complete_pb1_hold(c3,holdings=hp3,
             position=position3,evidence=evidence,risk_witness=risk,runner_evidence=current["runner"]|{"verified_high":float(later+D(".01"))},
             max_quote_age=timedelta(seconds=5),native_price_field="bid",custody_snapshot_id=fresh_snap))
        low=(entry*D("1.025")).quantize(D(".01"))
        low_quote=self.native_quote(symbol,low,bid=low,ask=low+D(".01"))
        self.assertEqual(("QUEUED",),rt.offer_quote(low_quote))
        low_claim=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        low_runner=runner|{"verified_high":float(later+D(".01"))}
        self.assertEqual("US_STANDARD_TP1_SECOND_TARGET_UNPROVEN",
            rt.reserve_native_standard_tp1_second(low_claim,**(second_kw|{"runner_evidence":low_runner})).status)
        self.assertEqual(0,self.count(g.us_standard_tp1_second_proofs))
        # Original Runner may take priority at a weakened quote. Finish
        # this no-order fixture event using exact original schedule-aware
        # HOLD evaluation (healthy same-level HWM fixture).
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",rt.complete_pb1_hold(low_claim,holdings=hp3,
             position=position3,evidence=evidence,risk_witness=risk,runner_evidence=low_runner,
             max_quote_age=timedelta(seconds=5),native_price_field="bid",custody_snapshot_id=fresh_snap))
        offer_price=later+D(".03")
        high_quote=self.native_quote(symbol,offer_price,bid=offer_price,ask=offer_price+D(".01"))
        self.assertEqual(("QUEUED",),rt.offer_quote(high_quote))
        claim2=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        from trader.compact_core_v4.us_runner_protection import evaluate_us_runner_protection
        higher=second_kw["runner_evidence"]|{"trend_state":"EXIT"}
        original_higher=evaluate_us_runner_protection(claim2.item,holdings=hp3,position=position3,evidence=higher,
                               native_mark=float(offer_price),native_price_field="bid")
        self.assertEqual(("SELL","R1_TREND_EXIT"),(original_higher["action"],original_higher["reason"]))
        self.assertEqual("US_STANDARD_TP1_SECOND_TARGET_UNPROVEN",
            rt.reserve_native_standard_tp1_second(claim2,**(second_kw|{"runner_evidence":higher})).status)
        self.assertEqual(0,self.count(g.us_standard_tp1_second_proofs))
        # Full remaining quantity 2 only, prior frozen target3, no generic
        # reserve override. Pre-handoff proof is private and not authority.
        proof2=second_route.prepare(claim2,**second_kw)
        self.assertEqual((2,sell),(proof2.qty,proof2.identity))
        self.assertNotEqual(proof.client_key,proof2.client_key)
        self.assertEqual("US_STANDARD_TP1_NATIVE_PROOF_REQUIRED",g.reserve_sell(scope=self.us,identity=sell,symbol=symbol,
            attempt_id=stage2,client_order_key=proof2.client_key,qty=2,writer_term=1,custody_snapshot_id=fresh_snap,
            verified_fresh_custody=True).status)
        def full_snapshot():
            with self.engine.connect() as db:
                result={}
                for table in (g.actions,g.attempts,g.reservations,g.ack_bindings,g.receipts,g.dispatch_journal,
                              g.cancel_proofs,g.us_standard_tp1_proofs,g.us_standard_tp1_second_proofs,g.us_standard_tp1_third_proofs,g.custody,
                              self.buy.cash,self.buy.reserved,applications,settlement_evidence,rt._sell.outcomes,
                              rt._buy.outcomes,rt._inbox.events,source_table,reg.targets,reg.native_enrollment,self.buy.cash_refreshes,g.us_runner_quote_refresh,g.balance_poll_state):
                    rows=[dict(r) for r in db.execute(sa.select(table)).mappings().all()]
                    result[table.name]=sorted(rows,key=lambda r:repr(tuple(r.values())))
                return result
        before=full_snapshot()
        with patch.object(rt._sell.outcomes,"insert",side_effect=RuntimeError("fixture-after-ordinal2-reserve")):
            with self.assertRaisesRegex(RuntimeError,"fixture-after-ordinal2-reserve"):
                rt.reserve_native_standard_tp1_second(claim2,**second_kw)
        self.assertEqual(before,full_snapshot())
        self.assertEqual(0,self.count(g.us_standard_tp1_second_proofs))
        t_start=perf_counter()
        out2=rt.reserve_native_standard_tp1_second(claim2,**second_kw)
        reserve2_ms=(perf_counter()-t_start)*1000
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2,sell),(out2.status,out2.qty,out2.identity))
        self.assertEqual((1,1,2),(self.count(g.us_standard_tp1_proofs),self.count(g.us_standard_tp1_second_proofs),self.count(g.reservations)))
        with self.engine.connect() as db:
            p2=second_route.stored(db,sell,stage2)
            self.assertEqual(proof2,p2)
            row=one(db,g.actions,dict(action_key=sell.action_key));a2=one(db,g.attempts,dict(attempt_id=stage2))
            self.assertEqual((3,1,None,None,stage2,"IN_FLIGHT"),(row["target_qty"],row["filled_qty_before_attempt"],row["cumulative_filled_qty"],
                      row["remaining_target_qty"],row["active_attempt_id"],row["action_state"]))
            self.assertEqual((2,2,p2.client_key,"CREATED"),(a2["attempt_no"],a2["requested_qty"],a2["client_order_key"],a2["attempt_state"]))
        self.assertNotEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",rt.reserve_native_standard_tp1_second(claim2,**second_kw).status)
        arm2=dict(identity=sell,symbol=symbol,attempt_id=stage2,writer_term=1,custody_snapshot_id=fresh_snap,verified_fresh_quote=True)
        # Corrupted retained terminal native source after reservation must
        # deny actual preIO even though own active claim is exact.
        with self.engine.begin() as db:
            db.execute(source_table.update().where(source_table.c.attempt==proof.attempt_id,source_table.c.kind=="CANCEL_SOURCE")
                      .values(body=dump(native_source.payload()|{"query_id":"tampered-after-reserve"}),
                              digest=dg(native_source.payload()|{"query_id":"tampered-after-reserve"})))
        self.assertIsNone(rt.arm_sell(**arm2))
        self.assertEqual(2,self.count(g.dispatch_journal));self.assertEqual([proof.attempt_id],fake.requests)
        with self.engine.begin() as db:
            db.execute(source_table.update().where(source_table.c.attempt==proof.attempt_id,source_table.c.kind=="CANCEL_SOURCE")
                       .values(body=dump(native_source.payload()),digest=native_source.sha256))
        with self.engine.begin() as db:
            self.assertIsNotNone(g._locked(db,g.writer,dict(market="US",account=sell.account_id),"term"))
            inv=g._locked(db,g.custody,physical,"holding")
            self.assertIsNotNone(inv)
            rr,bb,ll=second_route._active_inventory(db,p2,phase="PREIO") # orderless exact diagnostic, no permit
            ctx2=route._contexts.get(p2.event_id);self.assertIsNotNone(ctx2,"retained original ordinal2 context")
            from trader.compact_core_v4.us_standard_tp1_native_fixture import _hash,_fixture_value
            pp=json.loads(p2.body)
            self.assertEqual((inv["snapshot_id"],inv["revision"],inv["holding"],inv["orderable"]),
                  (pp["snapshot_id"],pp["custody_revision"],pp["holding"],pp["orderable"]),"exact active custody")
            self.assertEqual(_hash(_dump(_fixture_value(ctx2))),pp["current_context_digest"],"exact retained context")
            dig2,at2=second_route._account(db,sell,inv,ctx=ctx2,now=self.now)
            self.assertEqual((dig2,at2.isoformat()),(pp["account_source_digest"],pp["account_source_observed_at"]),"fresh original account")
            self.assertEqual(2,second_route._current_signal(db,ctx2,sell,rr,ll,inv,self.now),"actual original threshold and priority")
            self.assertEqual((rr,bb,ll),second_route._active_inventory(db,p2,phase="PREIO"),"fresh final active prefix")
            self.assertEqual((p2,ctx2),second_route.verify_preio(db,sell,stage2,inv),"exact typed second preIO")
            self.assertEqual((p2,ctx2),route.verify_preio(db,sell,stage2,inv),"exact parent delegated second preIO")
            checked=rt._sell_fence._check(db,self.us,sell,symbol,stage2,1,fresh_snap)
            self.assertIsNotNone(checked,"original preIO check")
            native=rt._native_quote_fence.linked_item(db,rt._sell.outcomes,rt._inbox.events,identity=sell,attempt_id=stage2,symbol=symbol)
            self.assertTrue(rt._native_quote_fence.linked_current(native,self.now),"original linked native quote")
            self.assertTrue(route.final_source_current((p2,ctx2)),"pure final native source")
            self.assertTrue(account_balance_current(inv,self.us,sell,1,lambda:self.now),"pure final account source")
            self.assertTrue(rt._protection_gate.allows(self.us,entry=False),"original session")
        healthy_preio=full_snapshot()
        # Corrupted old BUY partial evidence retains its economic quantity
        # but disagrees with original native cumulative evidence semantics.
        with self.engine.begin() as db:
            db.execute(settlement_evidence.update().where(settlement_evidence.c.client_order_key=="a",settlement_evidence.c.confirmed_cumulative_qty==1)
                .values(execution_qty=999))
        self.assertIsNone(rt.arm_sell(**arm2));self.assertEqual(2,self.count(g.dispatch_journal))
        with self.engine.begin() as db:
            db.execute(settlement_evidence.update().where(settlement_evidence.c.client_order_key=="a",
                settlement_evidence.c.confirmed_cumulative_qty==1).values(execution_qty=None))
        # Exact retained root/cash fingerprint after the market leg callback,
        # not just the digest values returned by that callback before mutation.
        mutation_calls=[]
        def source_mutation(kind):
            def after_leg(db,rr,linked,prefix):
                got=common_leg(db,rr,linked,prefix)
                mutation_calls.append(kind)
                if kind in ("TARGET","ENROLLMENT"):
                    table=reg.targets if kind=="TARGET" else reg.native_enrollment
                    row=dict(db.execute(sa.select(table)).mappings().one())
                    obj=json.loads(row["body"])
                    obj["decision_price" if kind=="TARGET" else "native_evidence"]="coherent-post-leg-change"
                    db.execute(table.update().values(body=dump(obj),digest=dg(obj)))
                elif kind=="CASH_REFRESH":
                    db.execute(self.buy.cash_refreshes.update().where(self.buy.cash_refreshes.c.attempt_id=="a")
                                 .values(proof_digest="coherent-post-leg-change"))
                elif kind=="FIRST_TARGET_EVENT":
                    db.execute(rt._inbox.events.update().where(rt._inbox.events.c.identity==root.first_event_id)
                         .values(state="CLAIMED",token="fixture-post-leg-event-mutation",term=1))
                elif kind=="ORPHAN_RUNNER_REFRESH":
                    db.execute(g.us_runner_quote_refresh.insert().values(attempt_id="orphan-runner-refresh",event_id="f"*64,
                               proof={"fixture_only":True},original_digest="e"*64))
                return got
            return replace(src,read_leg=after_leg)
        for mutation_case in ("TARGET","ENROLLMENT","CASH_REFRESH","FIRST_TARGET_EVENT","ORPHAN_RUNNER_REFRESH"):
            with self.engine.begin() as db:
                self.assertIsNotNone(g._locked(db,g.writer,dict(market="US",account=sell.account_id),"term"))
                inv=g._locked(db,g.custody,physical,"holding")
                with db.begin_nested() as sp:
                    calls0=len(mutation_calls)
                    with patch.object(second_route,"source",source_mutation(mutation_case)):
                        self.assertIsNone(second_route.verify_preio(db,sell,stage2,inv))
                    self.assertEqual([mutation_case],mutation_calls[calls0:])
                    sp.rollback()
        self.assertEqual(2,self.count(g.dispatch_journal))
        # Apparent cumulative zero before ACK (even a coherent claimed
        # aggregate) must not be treated as original unknown CREATED state.
        with self.engine.begin() as db:
            db.execute(g.attempts.update().where(g.attempts.c.attempt_id==stage2).values(cumulative_filled_qty=0))
            db.execute(g.actions.update().where(g.actions.c.action_key==sell.action_key).values(cumulative_filled_qty=1,remaining_target_qty=2))
        self.assertIsNone(rt.arm_sell(**arm2));self.assertEqual(2,self.count(g.dispatch_journal))
        with self.engine.begin() as db:
            db.execute(g.attempts.update().where(g.attempts.c.attempt_id==stage2).values(cumulative_filled_qty=None))
            db.execute(g.actions.update().where(g.actions.c.action_key==sell.action_key).values(cumulative_filled_qty=None,remaining_target_qty=None))
        self.assertEqual("US_STANDARD_TP1_NATIVE_VALIDATION_V1",kind,"immutable first proof kind")
        self.assertEqual(healthy_preio,full_snapshot(),"all adverse preIO controls restored exact source/state")
        with self.engine.begin() as db:
            self.assertIsNotNone(g._locked(db,g.writer,dict(market="US",account=sell.account_id),"term"))
            inv=g._locked(db,g.custody,physical,"holding")
            self.assertEqual((p2,ctx2),second_route.verify_preio(db,sell,stage2,inv),"healthy actual preIO restored")
        t_start=perf_counter();pmt=rt.arm_sell(**arm2);arm2_ms=(perf_counter()-t_start)*1000
        self.assertIsNotNone(pmt);fake2=FakeTransport("lost_ack");second_at=self.now.replace(microsecond=0)
        t_start=perf_counter()
        self.assertEqual("FAKE_ACK_LOST",rt.dispatch_sell_fake(pmt,fake2,verified_fresh_quote=True))
        fake2_ms=(perf_counter()-t_start)*1000
        self.assertEqual([stage2],fake2.requests);self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_sell_fake(pmt,fake2,verified_fresh_quote=True))
        self.assertIsNone(rt.arm_sell(**arm2))
        # Restart runtime/pool, reconstruct retained typed registry/source
        # from fixture rows + same process immutable historical verifier.
        # Live quote deliberately expires; receipt path must not wait for
        # an active quote/market decision or repeat native submission.
        self.now+=timedelta(seconds=6)
        self.restart(hp3,self.expected);g=self.g;rt=self.runtime;reg=self.registry=registry()
        route=USStandardTP1FixtureRoute(rt,registry=reg,gate=self.proof_gate,owner=owner,basis=BASIS,
                       mode="ISOLATED_VALIDATION_FAKE_TRANSPORT_ONLY",historical_capture=capture_stage_context)
        self.assertTrue(rt.configure_standard_tp1_fixture(route))
        second_route=USStandardTP1SecondFixture(route,source=src,mode=MODE2_PARTIAL if case in ("partial_apply","third_final") else MODE2)
        self.assertTrue(route.configure_second_fixture(second_route))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_sell_fake(pmt,fake2,verified_fresh_quote=True))
        self.assertIsNone(rt.arm_sell(**arm2))
        if case in ("partial","partial_apply","third_final"):
            # Current dedicated ordinal2 proof only verifies a native full
            # receipt. A real-shaped partial1 + later cancel1 stays pending
            # and incomplete, no guessed base/remaining/third leg.
            raw2=raw_order(self.us,symbol=symbol,order_no="95",submitted_at=second_at,qty=2,filled=1,
                open_qty=1,price=offer_price,status="PARTIALLY_FILLED")
            book2=read_fake_book(self.us,now=self.now,pages=([parent_raw,child_raw],[buy_raw,raw2]))
            row2=exact_original(book2,symbol=symbol,broker_order_no="95",requested=2,filled=1,open_qty=1,
                  price=offer_price,submitted_at=second_at,status="PARTIALLY_FILLED")
            self.assertIsNotNone(row2)
            with self.engine.begin() as db:
                db.execute(source_table.insert().values(attempt=stage2,kind="SECOND_BOOK",body=book2.raw_pages_json,digest=book2.raw_pages_digest))
            source2=dg(dict(kind="US_ORIGINAL_NATIVE_SECOND_CANDIDATE_FAKE_BOOK_V1",attempt_id=stage2,
                            client_key=p2.client_key,book=book2.raw_pages_digest,raw=row2["raw"]))
            self.assertEqual("ACK_BOUND_NO_DISPATCH",rt.receipts.bind_ack(side="SELL",identity=sell,symbol=symbol,
                attempt_id=stage2,client_key=p2.client_key,broker_order_no="95",exchange="NASD",proof_digest=source2,authoritative_ack=True))
            obs2=SettlementObservation("practice","US",sell.account_id,sell.trading_epoch_id,sell.strategy_owner,sell.lifecycle_id,
                    p2.client_key,sell.trade_date,"NASD","95","SELL",2,1,"KIS_ORDER_CUMULATIVE_ACTUAL",source2,"USD",offer_price)
            partial2=rt.receipts.receive(identity=sell,symbol=symbol,attempt_id=stage2,observation=obs2,authoritative_fill=True)
            if case in ("partial_apply","third_final"):
                # One exact first positive own partial. Prove ORIGINAL
                # settle_atomic inserts—not app-only/replay lookalikes.
                from trader.settlement.core import canonical_settlement_key,_evidence_id
                app_key=canonical_settlement_key(obs2);ev_key=_evidence_id(obs2)
                fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
                        "client_order_key","broker_trade_date","exchange","side","currency")
                own_app={f:getattr(obs2,f) for f in fields}|dict(settlement_key=app_key,requested_qty=2,
                    applied_qty=0,applied_notional=D(0),priced_qty=0,price_status="PRICE_PENDING",settlement_status="QUANTITY_PENDING")
                own_evidence={f:getattr(obs2,f) for f in fields}|dict(evidence_id=ev_key,settlement_key=app_key,
                    broker_order_no="95",confirmed_cumulative_qty=1,evidence_type=obs2.evidence_type,evidence_digest=obs2.evidence_digest,
                    execution_price=obs2.execution_price,execution_qty=None)
                def observed_original_drain(expected,reason=None):
                    writes=[]
                    def observed(conn,cursor,statement,parameters,ctx,executemany):
                        cp=getattr(ctx,"compiled",None);st=getattr(cp,"statement",None);tab=getattr(st,"table",None)
                        if getattr(st,"is_insert",False) is not True or (tab is not applications and tab is not settlement_evidence):return
                        values=ctx.compiled_parameters
                        if len(values)==1 and values[0].get("settlement_key")==app_key:
                            if tab is settlement_evidence:self.assertEqual(ev_key,values[0].get("evidence_id"))
                            writes.append((conn,tab.name,cursor.rowcount))
                    sa.event.listen(self.engine,"after_cursor_execute",observed)
                    try:
                        if reason is None:self.assertEqual("APPLIED",rt.receipts.drain(partial2))
                        else:
                            with self.assertRaisesRegex(SettlementConflict,reason):rt.receipts.drain(partial2)
                    finally:sa.event.remove(self.engine,"after_cursor_execute",observed)
                    self.assertEqual(expected,[(x[1],x[2]) for x in writes])
                    self.assertTrue(writes and all(x[0] is writes[0][0] for x in writes))
                clean_pending=full_snapshot()
                with self.engine.begin() as db:db.execute(applications.insert().values(**own_app))
                app_only=full_snapshot()
                observed_original_drain([(applications.name,0),(settlement_evidence.name,1)],"US_STANDARD_TP1_SECOND_RECEIPT_PREFIX_UNPROVEN")
                self.assertEqual(app_only,full_snapshot())
                with self.engine.begin() as db:db.execute(settlement_evidence.insert().values(**own_evidence))
                app_and_evidence=full_snapshot()
                observed_original_drain([(applications.name,0)],"US_STANDARD_TP1_SECOND_RECEIPT_REPLAY_UNPROVEN")
                self.assertEqual(app_and_evidence,full_snapshot())
                with self.engine.begin() as db:
                    db.execute(settlement_evidence.delete().where(settlement_evidence.c.evidence_id==ev_key))
                    db.execute(applications.delete().where(applications.c.settlement_key==app_key))
                self.assertEqual(clean_pending,full_snapshot())
                # Old full proof cannot be switched into selected partial
                # mode by a fresh route or an unbound stored flag.
                self.assertIs(json.loads(p2.body)["first_partial_fixture"],True)
                wrong=USStandardTP1SecondFixture(route,source=src,mode=MODE2)
                with self.engine.connect() as db:self.assertIsNone(wrong.stored(db,sell,stage2))
                with patch.object(route,"second",wrong):
                    with self.assertRaisesRegex(SettlementConflict,"US_STANDARD_TP1_SECOND_RECEIPT_PREFIX_UNPROVEN"):
                        rt.receipts.drain(partial2)
                self.assertEqual(clean_pending,full_snapshot())
                part_start=perf_counter()
                observed_original_drain([(applications.name,1),(settlement_evidence.name,1)])
                part_ms=(perf_counter()-part_start)*1000
                with self.engine.connect() as db:
                    inv=dict(one(db,g.custody,physical));ar=one(db,g.actions,dict(action_key=sell.action_key));ts=one(db,g.attempts,dict(attempt_id=stage2))
                    rs=one(db,g.reservations,dict(attempt_id=stage2));ca=one(db,self.buy.cash,dict(market="US",account=sell.account_id))
                    previous_cash=next(x for x in clean_pending[self.buy.cash.name] if x["market"]=="US" and x["account"]==sell.account_id)
                    ap=one(db,applications,dict(settlement_key=app_key));ee=one(db,settlement_evidence,dict(evidence_id=ev_key))
                    self.assertEqual((1,False,1,True,"PARTIALLY_FILLED",2,1,stage2,"PARTIALLY_SATISFIED"),
                        (rs["filled"],rs["terminal"],ts["cumulative_filled_qty"],ts["authoritative"],ts["attempt_state"],
                         ar["cumulative_filled_qty"],ar["remaining_target_qty"],ar["active_attempt_id"],ar["action_state"]))
                    self.assertEqual((2,2,True),(inv["holding"],inv["orderable"],inv["uncertain"]))
                    self.assertEqual((1,1,offer_price,"PARTIALLY_SETTLED",ev_key),(ap["applied_qty"],ap["priced_qty"],ap["applied_notional"],ap["settlement_status"],ap["last_evidence_id"]))
                    self.assertEqual((1,offer_price,None,source2),(ee["confirmed_cumulative_qty"],ee["execution_price"],ee["execution_qty"],ee["evidence_digest"]))
                    self.assertEqual((previous_cash["spendable_micros"],previous_cash["revision"]+1,True),
                        (ca["spendable_micros"],ca["revision"],ca["uncertain"]))
                applied_partial=full_snapshot()
                self.assertEqual("APPLIED",rt.receipts.drain(partial2));self.assertEqual(applied_partial,full_snapshot())
                self.now+=timedelta(seconds=1);cat=self.now.replace(microsecond=0)
                raw_parent=raw_order(self.us,symbol=symbol,order_no="95",submitted_at=second_at,qty=2,filled=1,
                        open_qty=0,price=offer_price,status="CANCELLED")
                raw_child=raw_order(self.us,symbol=symbol,order_no="96",submitted_at=cat,qty=1,filled=0,open_qty=0,
                        price=D(0),status="CANCELLED",original_order_no="95")
                cancelbook=read_fake_book(self.us,now=self.now,pages=([parent_raw,child_raw],[buy_raw,raw_parent,raw_child]))
                self.assertIsNotNone(exact_terminal_cancel(cancelbook,symbol=symbol,broker_order_no="95",cancel_order_no="96",
                    requested=2,filled=1,cancelled=1,price=offer_price,submitted_at=second_at))
                native_second=NativeCancelSourceFixture("US",sell.account_id,symbol,sell.trading_epoch_id,sell.lifecycle_id,sell.action_key,
                    stage2,p2.client_key,sell.trade_date,"NASD","95","96",2,1,1,0,cancelbook.observed_at,cancelbook.query_id,cancelbook.pages,
                    cancelbook.raw_pages_json,cancelbook.raw_pages_digest,source2,partial2,offer_price,inv["snapshot_id"],inv["revision"])
                self.assertTrue(native_second.valid())
                with self.engine.begin() as db:
                    db.execute(source_table.insert().values(attempt=stage2,kind="SECOND_CANCEL_SOURCE",body=dump(native_second.payload()),digest=native_second.sha256))
                cancel_witness=CancellationCustodyWitness(1,inv["revision"],inv["snapshot_id"],inv["holding"],offer_price,source2)
                native_cancel=TerminalCancellationEvidence("95","96",p2.client_key,sell.trade_date,"NASD",2,1,1,0,native_second.sha256,True,cancel_witness)
                self.assertTrue(native_cancel.valid())
                # Actual original unmodified generic cancel source (base0)
                # runs on same scratch ledger after true applied partial.
                oldpath=Path(os.environ["SOURCE_ROOT"])/"validation/us_tp1_original_cancel_recovery.py"
                oldspec=importlib.util.spec_from_file_location("trader.compact_core_v4.validation_old_tp1_cancel",oldpath)
                oldmod=importlib.util.module_from_spec(oldspec);sys.modules[oldspec.name]=oldmod;oldspec.loader.exec_module(oldmod)
                old_cancel=oldmod.TerminalCancellationEvidence("95","96",p2.client_key,sell.trade_date,"NASD",2,1,1,0,native_second.sha256,True,
                    oldmod.CancellationCustodyWitness(1,inv["revision"],inv["snapshot_id"],inv["holding"],offer_price,source2))
                before_cancel=full_snapshot();traces=[];orig_record=g.claims.record_observation
                def observe_claim(*a,**kw):
                    snap=orig_record(*a,**kw)
                    traces.append((snap.target_qty,snap.cumulative_filled_qty,snap.remaining_target_qty,snap.active_attempt_id,snap.action_state))
                    return snap
                with patch.object(g.claims,"record_observation",side_effect=observe_claim):
                    with self.assertRaisesRegex(RuntimeError,"native terminal claim state unproven"):
                        oldmod.IsolatedCancelRecovery(g).apply(identity=sell,symbol=symbol,attempt_id=stage2,proof=old_cancel)
                self.assertEqual([(3,2,1,None,"PARTIALLY_SATISFIED")],traces)
                self.assertEqual(before_cancel,full_snapshot())
                # Exact candidate cancellation proof is typed and source
                # complete; corrupted raw or local prior economics deny.
                with self.engine.begin() as db:
                    rawbad=json.loads(dump(native_second.payload()));rawbad["cancel_order_no"]="94"
                    db.execute(source_table.update().where(source_table.c.attempt==stage2,source_table.c.kind=="SECOND_CANCEL_SOURCE")
                               .values(body=dump(rawbad),digest=dg(rawbad)))
                bad_native=full_snapshot()
                self.assertEqual("US_STANDARD_TP1_SECOND_CANCEL_PREFIX_UNPROVEN",IsolatedCancelRecovery(g).apply(
                    identity=sell,symbol=symbol,attempt_id=stage2,proof=native_cancel))
                self.assertEqual(bad_native,full_snapshot())
                # Coherent new caller proof with wrong child97 (not prior
                # cancel94): opaque generic proof would be structurally
                # plausible, but actual retained parent95/child96 disproves.
                wrong_child=replace(native_second,cancel_order_no="97")
                future_clock=cancelbook.observed_at+timedelta(seconds=30)
                future_raw=json.loads(cancelbook.raw_pages_json);future_raw["observed_at"]=future_clock.isoformat()
                for page in future_raw["pages"]:page["captured_at"]=future_clock.isoformat()
                future_source=replace(native_second,observed_at=future_clock,raw_pages_json=dump(future_raw),raw_pages_digest=dg(future_raw))
                for bad_case in (wrong_child,future_source):
                    self.assertTrue(bad_case.valid())
                    changed_proof=replace(native_cancel,cancel_order_no=bad_case.cancel_order_no,proof_digest=bad_case.sha256)
                    self.assertTrue(changed_proof.valid())
                    with self.engine.begin() as db:
                        db.execute(source_table.update().where(source_table.c.attempt==stage2,source_table.c.kind=="SECOND_CANCEL_SOURCE")
                                   .values(body=dump(bad_case.payload()),digest=bad_case.sha256))
                    coherent_bad=full_snapshot()
                    self.assertEqual("US_STANDARD_TP1_SECOND_CANCEL_PREFIX_UNPROVEN",IsolatedCancelRecovery(g).apply(
                        identity=sell,symbol=symbol,attempt_id=stage2,proof=changed_proof))
                    self.assertEqual(coherent_bad,full_snapshot())
                with self.engine.begin() as db:
                    db.execute(source_table.update().where(source_table.c.attempt==stage2,source_table.c.kind=="SECOND_CANCEL_SOURCE")
                              .values(body=dump(native_second.payload()),digest=native_second.sha256))
                    db.execute(settlement_evidence.update().where(settlement_evidence.c.client_order_key==proof.client_key).values(execution_qty=1))
                evidence_bad=full_snapshot()
                self.assertEqual("US_STANDARD_TP1_SECOND_CANCEL_PREFIX_UNPROVEN",IsolatedCancelRecovery(g).apply(
                    identity=sell,symbol=symbol,attempt_id=stage2,proof=native_cancel))
                self.assertEqual(evidence_bad,full_snapshot())
                with self.engine.begin() as db:
                    db.execute(settlement_evidence.update().where(settlement_evidence.c.client_order_key==proof.client_key).values(execution_qty=None))
                self.assertEqual(before_cancel,full_snapshot())
                def abort_after_claim(*a,**kw):
                    observe_claim(*a,**kw);raise RuntimeError("fixture after second cancel claim")
                with patch.object(g.claims,"record_observation",side_effect=abort_after_claim):
                    with self.assertRaisesRegex(RuntimeError,"fixture after second cancel claim"):
                        IsolatedCancelRecovery(g).apply(identity=sell,symbol=symbol,attempt_id=stage2,proof=native_cancel)
                self.assertEqual(before_cancel,full_snapshot())
                cancel_start=perf_counter()
                self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",IsolatedCancelRecovery(g).apply(
                    identity=sell,symbol=symbol,attempt_id=stage2,proof=native_cancel))
                cancel_ms=(perf_counter()-cancel_start)*1000
                with self.engine.connect() as db:
                    rr=one(db,g.reservations,dict(attempt_id=stage2));ar=one(db,g.actions,dict(action_key=sell.action_key))
                    tt=one(db,g.attempts,dict(attempt_id=stage2));cc=one(db,g.custody,physical)
                    self.assertEqual((1,True,"CANCELLED_PARTIAL_FILL",2,1,None,"PARTIALLY_SATISFIED",2,True,inv["revision"]+1),
                        (rr["filled"],rr["terminal"],tt["attempt_state"],ar["cumulative_filled_qty"],ar["remaining_target_qty"],
                        ar["active_attempt_id"],ar["action_state"],cc["holding"],cc["uncertain"],cc["revision"]))
                    self.assertTrue(generic_cancel_row_is_source_proof(row=one(db,g.cancel_proofs,dict(attempt_id=stage2)),source=native_second))
                terminal_snapshot=full_snapshot()
                self.assertEqual("CANCEL_STALE_CUSTODY_WITNESS",IsolatedCancelRecovery(g).apply(identity=sell,symbol=symbol,attempt_id=stage2,proof=native_cancel))
                self.assertEqual("APPLIED",rt.receipts.drain(partial2));self.assertEqual(terminal_snapshot,full_snapshot())
                # Current complete actual original fake broker balance must
                # confirm 2 physical/orderable after both cancelled legs.
                self.now+=timedelta(seconds=1);self.position_qty=2;hp2=self.holdings(True);get_calls=[0]
                def fresh_two(ss):
                    get_calls[0]+=1
                    return witness(ss,self.account,self.now,tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in hp2.proven))
                bal2=self.profile.measure(self,"pre_source",lambda:rt.refresh_pb1_balance_source(read_balance=fresh_two))
                self.assertEqual("BALANCE_SOURCE_VERIFIED",bal2.source_status);self.assertEqual(1,get_calls[0]);snap2=dict(bal2.snapshots)[symbol]
                completion=USCompletionFixture(rt,reg,source_table,mode=COMPLETE_MODE)
                self.assertFalse(completion.read(sell,symbol,writer_term=1,snapshot_id=snap2,clock=lambda:self.now).stage_done_diagnostic)
                def read_chain(db):
                    result=second_route.terminal_second(db,sell,stage2,native_cancel)
                    req(result is not None,"actual two terminal cancelled legs")
                    rr,bb,ll1,ll2=result;req(completion.root(db,sell,symbol)==(rr,bb),"actual typed root")
                    anchor=completion._anchor(db,rr,bb)
                    pr1=dict(one(db,g.us_standard_tp1_proofs,dict(attempt_id=proof.attempt_id)))
                    pr2=dict(one(db,g.us_standard_tp1_second_proofs,dict(attempt_id=stage2)))
                    econ=completion._inventory(db,rr,bb,(ll1,ll2),(pr1,pr2))
                    source_digest,current_fp=completion._source_current(db,rr,2,1,ll2.terminal_observed_at,lambda:self.now,snap2)
                    cc=one(db,g.custody,physical);act=one(db,g.actions,dict(action_key=sell.action_key))
                    req(completion._action_exact(act,sell),"exact current action owner/scope")
                    ac=StageActionAudit(sell.action_key,act["target_qty"],act["cumulative_filled_qty"],act["remaining_target_qty"],
                        act["filled_qty_before_attempt"],act["active_attempt_id"],act["action_state"],act["trade_date"])
                    cp=ContinuationCustodyAudit("US",sell.account_id,sell.trading_epoch_id,sell.lifecycle_id,symbol,snap2,cc["revision"],
                        cc["holding"],cc["orderable"],datetime.fromisoformat(cc["account_source_proof"]["observed"]),self.now,timedelta(seconds=30),
                        cc["uncertain"],False,True,0,source_digest)
                    return rr,(ll1,ll2),ac,cp,second_route.stored(db,sell,stage2),(anchor,econ,current_fp)
                audit_before=full_snapshot();start_audit=perf_counter()
                with self.engine.begin() as db:
                    self.assertIsNotNone(g._locked(db,g.writer,dict(market="US",account=sell.account_id),"term"))
                    self.assertIsNotNone(g._locked(db,g.custody,physical,"holding"))
                    exact=read_chain(db);rr,legs,ac,cp,sp,fp=exact
                    checks=[]
                    def verify_root_now(x):return read_chain(db)==exact and x==rr
                    def verify_attempt_now(x,l):
                        checks.append(l.ordinal);return read_chain(db)==exact and x==rr and l==legs[l.ordinal-1]
                    def verify_actual_now(x,l1,l2,p):
                        return read_chain(db)==exact and (x,l1,l2,p)==(rr,*legs,sp)
                    def verify_current_now(x,l,a,c):return read_chain(db)==exact and (x,l,a,c)==(rr,legs,ac,cp)
                    kw=dict(root=rr,legs=legs,action=ac,custody=cp,verify_root=verify_root_now,verify_attempt=verify_attempt_now,verify_current=verify_current_now)
                    diag=audit_us_native_second_cancelled_terminal_fixture(**kw,second_proof=sp,verify_actual_second_proof=verify_actual_now)
                    self.assertEqual([1,2],checks);self.assertEqual(exact,read_chain(db))
                    self.assertEqual(("REMAINDER_AUDIT_ONLY",2,1,1,later+offer_price,False,False),
                        (diag.status,diag.confirmed_stage_fill,diag.remaining_target,diag.diagnostic_qty,diag.cumulative_notional,diag.order_authorized,diag.stage_completed))
                    self.assertNotEqual("REMAINDER_AUDIT_ONLY",audit_continuation(**kw).status)
                    for altered in (replace(sp,digest="f"*64),None):
                        self.assertNotEqual("REMAINDER_AUDIT_ONLY",audit_us_native_second_cancelled_terminal_fixture(**kw,
                            second_proof=altered,verify_actual_second_proof=verify_actual_now).status)
                    self.assertNotEqual("REMAINDER_AUDIT_ONLY",audit_us_native_second_cancelled_terminal_fixture(**kw,
                        second_proof=sp,verify_actual_second_proof=lambda *args:False).status)
                    self.assertNotEqual("REMAINDER_AUDIT_ONLY",audit_us_native_second_cancelled_terminal_fixture(**(kw|{"legs":legs+(legs[-1],)}),
                        second_proof=sp,verify_actual_second_proof=verify_actual_now).status)
                    # Re-read actual terminal raw source after an adverse
                    # same-writer callback; no prior returned verdict reused.
                    save=db.begin_nested()
                    try:
                        badpayload=json.loads(dump(native_second.payload()));badpayload["cancel_order_no"]="94"
                        db.execute(source_table.update().where(source_table.c.attempt==stage2,source_table.c.kind=="SECOND_CANCEL_SOURCE")
                                  .values(body=dump(badpayload),digest=dg(badpayload)))
                        self.assertIsNone(second_route.terminal_second(db,sell,stage2,native_cancel))
                    finally:save.rollback()
                    self.assertEqual(exact,read_chain(db))
                audit_ms=(perf_counter()-start_audit)*1000
                self.assertEqual(audit_before,full_snapshot())
                q3=self.native_quote(symbol,offer_price+D(".01"),bid=offer_price+D(".01"),ask=offer_price+D(".02"))
                self.assertEqual(("QUEUED",),rt.offer_quote(q3));third_claim=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
                third=rt.reserve_native_standard_tp1_second(third_claim,**(second_kw|dict(holdings=hp2,
                    position=position|{"qty":2,"orderable_qty":2},custody_snapshot_id=snap2,attempt_id="blocked-actual-third")))
                self.assertNotEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",third.status)
                self.assertEqual(2,self.count(g.reservations));self.assertEqual(1,self.count(g.us_standard_tp1_second_proofs))
                self.assertEqual(3,self.count(g.dispatch_journal));self.assertEqual([stage2],fake2.requests)
                if case=="third_final":
                    # Separate clean terminal2 fixture: do not discard any
                    # previous PENDING debt to get new permission.
                    stage3="native-tp1-ordinal3";third_price=q3.bid
                    kw3=second_kw|dict(holdings=hp2,position=position|{"qty":2,"orderable_qty":2},custody_snapshot_id=snap2,
                        runner_evidence=runner|{"verified_high":float(third_price)},attempt_id=stage3)
                    before_third=full_snapshot()
                    self.assertEqual("US_STANDARD_TP1_THIRD_FIXTURE_UNPROVEN",rt.reserve_native_standard_tp1_third(third_claim,**kw3).status)
                    old_reasons=[];old_acquire=g.claims.acquire
                    def observe_old(identity,**args):
                        ans=old_acquire(identity,**args);old_reasons.append(ans.reason);return ans
                    with patch.object(g.claims,"acquire",side_effect=observe_old):
                        old_try=module.IsolatedReservationGateway.reserve_sell(g,scope=self.us,identity=sell,symbol=symbol,
                            attempt_id="old-generic-third-denied",client_order_key=proof.client_key+":R3:fixture",qty=1,
                            writer_term=1,custody_snapshot_id=snap2,verified_fresh_custody=True,_account_balance_clock=lambda:self.now)
                    self.assertEqual("SEMANTIC_CLAIM_BLOCKED",old_try.status);self.assertEqual(["fresh_validation_required"],old_reasons)
                    # Original denial intentionally commits exactly one
                    # durable claim-conflict audit; preserve this genuine
                    # original audit, not a fabricated no-change assertion.
                    after_legacy=full_snapshot()
                    prior_action=next(x for x in before_third[g.actions.name] if x["action_key"]==sell.action_key)
                    new_action=next(x for x in after_legacy[g.actions.name] if x["action_key"]==sell.action_key)
                    self.assertEqual(prior_action["claim_conflicts"]+1,new_action["claim_conflicts"])
                    self.assertNotEqual(prior_action["updated_at"],new_action["updated_at"])
                    expected_legacy={k:[dict(x) for x in v] for k,v in before_third.items()}
                    expected_action=next(x for x in expected_legacy[g.actions.name] if x["action_key"]==sell.action_key)
                    expected_action.update(claim_conflicts=new_action["claim_conflicts"],updated_at=new_action["updated_at"])
                    self.assertEqual(expected_legacy,after_legacy)
                    before_third=after_legacy
                    self.assertEqual("US_STANDARD_TP1_NATIVE_PROOF_REQUIRED",g.reserve_sell(scope=self.us,identity=sell,symbol=symbol,
                        attempt_id="new-generic-third-denied",client_order_key=proof.client_key+":R3:generic",qty=1,writer_term=1,
                        custody_snapshot_id=snap2,verified_fresh_custody=True,_account_balance_clock=lambda:self.now).status)
                    self.assertEqual(before_third,full_snapshot())
                    # Exact original bound repo must not allow a naked
                    # caller's fresh_validation flag to create ordinal3.
                    loose=g.claims.acquire(sell,attempt_id="naked-third-denied",requested_qty=1,
                        client_order_key=proof.client_key+":R3:naked",fresh_validation=True)
                    self.assertFalse(loose.acquired);self.assertEqual("typed_tp1_continuation_claim_required",loose.reason)
                    with self.engine.begin() as db:
                        loose2=g.claims.acquire(sell,attempt_id="naked-third-conn-denied",requested_qty=1,
                            client_order_key=proof.client_key+":R3:naked-conn",fresh_validation=True,_conn=db)
                        self.assertFalse(loose2.acquired);self.assertEqual("typed_tp1_continuation_claim_required",loose2.reason)
                    lower_alias=replace(sell,market="us",strategy_owner="us_standard",action=" sell:take_profit_tp1 ")
                    self.assertEqual(sell.action_key,lower_alias.action_key)
                    loose_alias=g.claims.acquire(lower_alias,attempt_id="naked-alias-denied",requested_qty=1,
                        client_order_key=proof.client_key+":R3:naked-alias",fresh_validation=1)
                    self.assertFalse(loose_alias.acquired);self.assertEqual("typed_tp1_continuation_claim_required",loose_alias.reason)
                    # Even if in-process source is missing, durable first
                    # marker keeps the selected lower continuation fenced.
                    with patch.object(g,"_us_standard_tp1_fixture",None):
                        loose_lost=g.claims.acquire(sell,attempt_id="naked-lost-authority-denied",requested_qty=1,
                            client_order_key=proof.client_key+":R3:naked-lost",fresh_validation=True)
                    self.assertFalse(loose_lost.acquired);self.assertEqual("typed_tp1_continuation_claim_required",loose_lost.reason)
                    self.assertEqual(before_third,full_snapshot())
                    authority3=USStandardTP1ThirdFixture(route,second_attempt=stage2,second_cancel=native_cancel,mode=MODE3)
                    self.assertTrue(route.configure_third_fixture(authority3))
                    with self.engine.begin() as db:
                        marker2_before=dict(one(db,g.us_standard_tp1_second_proofs,dict(attempt_id=stage2)))
                        db.execute(g.us_standard_tp1_second_proofs.delete().where(g.us_standard_tp1_second_proofs.c.attempt_id==stage2))
                    missing_prior=full_snapshot()
                    self.assertEqual("US_STANDARD_TP1_THIRD_TARGET_UNPROVEN",rt.reserve_native_standard_tp1_third(third_claim,**kw3).status)
                    self.assertEqual(missing_prior,full_snapshot())
                    with self.engine.begin() as db:db.execute(g.us_standard_tp1_second_proofs.insert().values(**marker2_before))
                    self.assertEqual(before_third,full_snapshot())
                    self.assertEqual("US_STANDARD_TP1_THIRD_TARGET_UNPROVEN",rt.reserve_native_standard_tp1_third(
                        third_claim,**(kw3|{"custody_snapshot_id":"wrong-third-source"})).status)
                    self.assertEqual(before_third,full_snapshot())
                    # Actual hard/soft/Runner priority over ordinary TP1
                    # remains enforced; no threshold or qty reclassification.
                    self.assertEqual("US_STANDARD_TP1_THIRD_TARGET_UNPROVEN",rt.reserve_native_standard_tp1_third(
                        third_claim,**(kw3|{"runner_evidence":runner|{"verified_high":float(third_price),"trend_state":"EXIT"}})).status)
                    self.assertEqual(before_third,full_snapshot())
                    # Both A/B require the actual returned historical seal to
                    # equal exact live ctx/raw current rows, even if a trusted
                    # fixture capture callback coherently rewrites its output.
                    original_capture=route._historical_capture;original_verify=authority3.verify_reservation;captured_bad=[]
                    def wrong_return(ctx,data,**raw):
                        result=original_capture(ctx,data,**raw);payload=open_seal(result,"US_HISTORICAL_STAGE_CONTEXT_FIXTURE_V1")
                        payload["runner"]["high_verified"]=False;captured_bad.append(True)
                        return seal("US_HISTORICAL_STAGE_CONTEXT_FIXTURE_V1",payload)
                    with patch.object(route,"_historical_capture",side_effect=wrong_return):
                        bad=rt.reserve_native_standard_tp1_third(third_claim,**kw3)
                    self.assertEqual("US_STANDARD_TP1_THIRD_TARGET_UNPROVEN",bad.status);self.assertEqual([True],captured_bad)
                    self.assertEqual(before_third,full_snapshot())
                    def bad_linked_capture(db,pp,inv):
                        with patch.object(route,"_historical_capture",side_effect=wrong_return):return original_verify(db,pp,inv)
                    with patch.object(authority3,"verify_reservation",side_effect=bad_linked_capture):
                        bad=rt.reserve_native_standard_tp1_third(third_claim,**kw3)
                    self.assertNotEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",bad.status);self.assertEqual([True,True],captured_bad)
                    self.assertEqual(before_third,full_snapshot())
                    if getattr(self,"_candidate_mutations",False):
                        # Actual optimized native-read callback and signal
                        # boundaries. These controls are NOT timed positive
                        # workload and are run separately from A/B pairs.
                        orig_clean3=authority3._clean_read;orig_verify3=authority3.verify_reservation
                        orig_signal3=authority3._signal;orig_build3=authority3._build
                        seen_mutations=[];denials=[]
                        def mutate_after_source(db,case_name):
                            seen_mutations.append(case_name)
                            if case_name=="RAW_SECOND_SOURCE":
                                altered=native_second.payload()|{"query_id":"coherent-after-native-read"}
                                db.execute(source_table.update().where(source_table.c.attempt==stage2,source_table.c.kind=="SECOND_CANCEL_SOURCE")
                                    .values(body=dump(altered),digest=dg(altered)))
                            elif case_name=="SECOND_PROOF":
                                old=dict(one(db,g.us_standard_tp1_second_proofs,dict(attempt_id=stage2)))
                                altered=json.loads(old["payload"]);altered["fixture_post_read"]="coherent-marker-change"
                                new=_dump(altered)
                                db.execute(g.us_standard_tp1_second_proofs.update().where(g.us_standard_tp1_second_proofs.c.attempt_id==stage2)
                                    .values(payload=new,proof_digest=sha256(new.encode()).hexdigest()))
                            elif case_name=="FIRST_EVENT":
                                db.execute(rt._inbox.events.update().where(rt._inbox.events.c.identity==root.first_event_id)
                                    .values(no_order_reason="fixture-after-original-hold"))
                            elif case_name=="PRIOR_ECONOMICS":
                                db.execute(settlement_evidence.update().where(settlement_evidence.c.client_order_key==p2.client_key).values(execution_qty=1))
                            elif case_name=="POLL_ROSTER":
                                p=one(db,g.balance_poll_state,dict(market="US",account=sell.account_id))
                                roster=json.loads(json.dumps(p["verified_roster"]));roster["rows"].append(["EXTRA",1,1])
                                db.execute(g.balance_poll_state.update().where(g._where(g.balance_poll_state,
                                    dict(market="US",account=sell.account_id))).values(verified_roster=roster))
                            elif case_name=="STAGE_ACTION":
                                db.execute(g.actions.update().where(g.actions.c.action_key==sell.action_key)
                                    .values(claim_conflicts=g.actions.c.claim_conflicts+1))
                            elif case_name=="BUY_REFRESH":
                                db.execute(self.buy.cash_refreshes.update().where(self.buy.cash_refreshes.c.attempt_id=="a").values(proof_digest="e"*64))
                            elif case_name=="CURRENT_CLAIM":
                                db.execute(rt._inbox.events.update().where(rt._inbox.events.c.identity==third_claim.identity)
                                    .values(token="fixture-after-native-claim"))
                            elif case_name=="ORPHAN_THIRD":
                                db.execute(g.us_standard_tp1_third_proofs.insert().values(attempt_id="orphan-after-native-read",market="US",
                                    account=sell.account_id,cycle=sell.lifecycle_id,stage="TP1",ordinal=3,
                                    prior_chain_digest="e"*64,payload="{}",proof_digest="f"*64))
                            elif case_name=="HIST_TARGET":
                                old=dict(one(db,reg.targets,stagekey));d=json.loads(old["body"])
                                hist=open_seal(d["historical_source"],"US_HISTORICAL_FIRST_TARGET_FIXTURE_V1")
                                hist["risk"]["verified_native_risk_row"]=False;d["historical_source"]=seal("US_HISTORICAL_FIRST_TARGET_FIXTURE_V1",hist)
                                new=_dump(d);db.execute(reg.targets.update().where(g._where(reg.targets,stagekey)).values(body=new,digest=sha256(new.encode()).hexdigest()))
                            elif case_name=="HIST_BUY":
                                k=dict(market="US",account=sell.account_id,owner=sell.strategy_owner,cycle=sell.lifecycle_id)
                                old=dict(one(db,reg.native_enrollment,k));d=json.loads(old["body"]);binding=json.loads(d["envelope"])
                                wire=open_seal(binding["historical_native_wire"],"US_HISTORICAL_NATIVE_WIRE_FIXTURE_V1");wire["term"]+=1
                                binding["historical_native_wire"]=seal("US_HISTORICAL_NATIVE_WIRE_FIXTURE_V1",wire)
                                d["envelope"]=_dump(binding);d["market_binding_digest"]=dg(binding)
                                new=_dump(d);db.execute(reg.native_enrollment.update().where(g._where(reg.native_enrollment,k)).values(body=new,digest=sha256(new.encode()).hexdigest()))
                            elif case_name=="HIST_SECOND":
                                old=dict(one(db,g.us_standard_tp1_second_proofs,dict(attempt_id=stage2)));d=json.loads(old["payload"])
                                ctx=open_seal(d["historical_source"],"US_HISTORICAL_STAGE_CONTEXT_FIXTURE_V1");ctx["runner"]["high_verified"]=False
                                d["historical_source"]=seal("US_HISTORICAL_STAGE_CONTEXT_FIXTURE_V1",ctx)
                                new=_dump(d);db.execute(g.us_standard_tp1_second_proofs.update().where(g.us_standard_tp1_second_proofs.c.attempt_id==stage2)
                                    .values(payload=new,proof_digest=sha256(new.encode()).hexdigest()))
                            else:raise AssertionError("unknown exact source mutation")
                        def observed_build3(*args,**kwargs):
                            try:return orig_build3(*args,**kwargs)
                            except ValueError as exc:
                                denials.append(str(exc));raise
                        def changed_read(case_name):
                            def hooked(db,*args,**kwargs):
                                result=orig_clean3(db,*args,**kwargs)
                                mutate_after_source(db,case_name)
                                return result
                            return hooked
                        raw_final_reason="independent complete raw inventory changed after native callbacks"
                        # Actual prepare transaction raises and rolls back;
                        # ensure the final raw guard catches coherent source
                        # and app changes that one verified read alone cannot.
                        for mutation in ("RAW_SECOND_SOURCE","SECOND_PROOF","FIRST_EVENT","PRIOR_ECONOMICS","POLL_ROSTER",
                                         "STAGE_ACTION","BUY_REFRESH","CURRENT_CLAIM","ORPHAN_THIRD","HIST_TARGET","HIST_BUY","HIST_SECOND"):
                            c0=len(seen_mutations);d0=len(denials)
                            with patch.object(authority3,"_clean_read",side_effect=changed_read(mutation)),patch.object(authority3,"_build",side_effect=observed_build3):
                                denied=rt.reserve_native_standard_tp1_third(third_claim,**kw3)
                            self.assertEqual("US_STANDARD_TP1_THIRD_TARGET_UNPROVEN",denied.status,mutation)
                            self.assertEqual([mutation],seen_mutations[c0:]);self.assertTrue(denials[d0:],mutation)
                            if mutation in ("RAW_SECOND_SOURCE","SECOND_PROOF","PRIOR_ECONOMICS","STAGE_ACTION","BUY_REFRESH","CURRENT_CLAIM"):
                                self.assertTrue(any(raw_final_reason in x for x in denials[d0:]),(mutation,denials[d0:]))
                            self.assertEqual(before_third,full_snapshot(),mutation)
                        # Actual original linked handoff transaction, with
                        # test-only nested savepoint around deliberately
                        # uncooperative fixture DML. Original source callbacks
                        # are read-only; restore test mutation before outer
                        # original denial commit, no claim or order reserved.
                        for mutation in ("RAW_SECOND_SOURCE","SECOND_PROOF","PRIOR_ECONOMICS","POLL_ROSTER","STAGE_ACTION","CURRENT_CLAIM","ORPHAN_THIRD","HIST_TARGET","HIST_BUY","HIST_SECOND"):
                            c0=len(seen_mutations);d0=len(denials)
                            def linked_bad(db,pp,inv):
                                save=db.begin_nested()
                                try:
                                    with patch.object(authority3,"_clean_read",side_effect=changed_read(mutation)):
                                        ok=orig_verify3(db,pp,inv)
                                    self.assertFalse(ok,mutation)
                                    return ok
                                finally:save.rollback()
                            with patch.object(authority3,"verify_reservation",side_effect=linked_bad),patch.object(authority3,"_build",side_effect=observed_build3):
                                denied=rt.reserve_native_standard_tp1_third(third_claim,**kw3)
                            self.assertNotEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",denied.status,mutation)
                            self.assertEqual([mutation],seen_mutations[c0:]);self.assertTrue(denials[d0:],mutation)
                            self.assertEqual(before_third,full_snapshot(),mutation)
                        # Independent raw fingerprint also follows original
                        # live priority/source computation, with final pure
                        # native quote/account clocks after all SQL.
                        c0=len(seen_mutations);d0=len(denials)
                        def after_signal(db,*args,**kwargs):
                            qty=orig_signal3(db,*args,**kwargs);mutate_after_source(db,"POLL_ROSTER");return qty
                        with patch.object(authority3,"_signal",side_effect=after_signal),patch.object(authority3,"_build",side_effect=observed_build3):
                            denied=rt.reserve_native_standard_tp1_third(third_claim,**kw3)
                        self.assertEqual("US_STANDARD_TP1_THIRD_TARGET_UNPROVEN",denied.status)
                        self.assertEqual(["POLL_ROSTER"],seen_mutations[c0:]);self.assertTrue(denials[d0:])
                        self.assertEqual(before_third,full_snapshot())
                        c0=len(seen_mutations);d0=len(denials)
                        def linked_signal_bad(db,pp,inv):
                            save=db.begin_nested()
                            try:
                                with patch.object(authority3,"_signal",side_effect=after_signal):
                                    ok=orig_verify3(db,pp,inv)
                                self.assertFalse(ok)
                                return ok
                            finally:save.rollback()
                        with patch.object(authority3,"verify_reservation",side_effect=linked_signal_bad),patch.object(authority3,"_build",side_effect=observed_build3):
                            denied=rt.reserve_native_standard_tp1_third(third_claim,**kw3)
                        self.assertNotEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",denied.status)
                        self.assertEqual(["POLL_ROSTER"],seen_mutations[c0:]);self.assertTrue(denials[d0:])
                        self.assertEqual(before_third,full_snapshot())
                        # New prospective history capture occurs before final raw
                        # equality. A coherent actual historical stage row mutation
                        # after the capture callback must be independently denied.
                        orig_capture_ctx=route._capture_historical_context
                        def after_capture(db,*args,**kwargs):
                            result=orig_capture_ctx(db,*args,**kwargs)
                            mutate_after_source(db,"HIST_SECOND")
                            return result
                        c0=len(seen_mutations);d0=len(denials)
                        with patch.object(route,"_capture_historical_context",side_effect=after_capture),patch.object(authority3,"_build",side_effect=observed_build3):
                            denied=rt.reserve_native_standard_tp1_third(third_claim,**kw3)
                        self.assertEqual("US_STANDARD_TP1_THIRD_TARGET_UNPROVEN",denied.status)
                        self.assertEqual(["HIST_SECOND"],seen_mutations[c0:]);self.assertTrue(any(raw_final_reason in x for x in denials[d0:]))
                        self.assertEqual(before_third,full_snapshot())
                        c0=len(seen_mutations);d0=len(denials)
                        def linked_capture_bad(db,pp,inv):
                            save=db.begin_nested()
                            try:
                                with patch.object(route,"_capture_historical_context",side_effect=after_capture):
                                    ok=orig_verify3(db,pp,inv)
                                self.assertFalse(ok);return ok
                            finally:save.rollback()
                        with patch.object(authority3,"verify_reservation",side_effect=linked_capture_bad),patch.object(authority3,"_build",side_effect=observed_build3):
                            denied=rt.reserve_native_standard_tp1_third(third_claim,**kw3)
                        self.assertNotEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",denied.status)
                        self.assertEqual(["HIST_SECOND"],seen_mutations[c0:]);self.assertTrue(any(raw_final_reason in x for x in denials[d0:]))
                        self.assertEqual(before_third,full_snapshot())
                        # Final independent read may finish after the
                        # original native quote expires. No SQL or mutable
                        # source callback may reauthorize it afterward.
                        from tp1_common_terminal2_raw_prefix import Terminal2RawPrefixContext
                        orig_raw_read=Terminal2RawPrefixContext.read
                        for after_n in (2,4): # prepare final / linked final
                            old_now=self.now;read_numbers=[]
                            def late_after_raw(rawctx):
                                result=orig_raw_read(rawctx);read_numbers.append(True)
                                if len(read_numbers)==after_n:self.now=old_now+timedelta(seconds=6)
                                return result
                            try:
                                with patch.object(Terminal2RawPrefixContext,"read",late_after_raw):
                                    denied=rt.reserve_native_standard_tp1_third(third_claim,**kw3)
                                self.assertNotEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",denied.status)
                                self.assertEqual(after_n,len(read_numbers))
                            finally:self.now=old_now
                            self.assertEqual(before_third,full_snapshot())
                        print("US_TP1_HISTORY_RAW_FINGERPRINT_ADVERSE "+json.dumps(dict(load=n,prepare_denied=12,linked_denied=10,
                           after_signal_denied=2,after_capture_denied=2,late_after_final_raw_clock_denied=2,callbacks=len(seen_mutations),final_raw_denials=sum(raw_final_reason in x for x in denials),
                           all_restored=True,original_negative_controls_retained=True,order_authorized=False),sort_keys=True,separators=(",",":")),flush=True)
                    t0=perf_counter();res3=self.profile.measure(self,"reserve",lambda:rt.reserve_native_standard_tp1_third(third_claim,**kw3));reserve3_ms=(perf_counter()-t0)*1000
                    self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",res3.status)
                    with self.engine.connect() as db:
                        p3=authority3.stored(db,sell,stage3);marker3=dict(one(db,g.us_standard_tp1_third_proofs,dict(attempt_id=stage3)))
                        self.assertIsNotNone(p3);self.assertEqual(1,p3.qty)
                        self.assertEqual(2,json.loads(p3.body)["confirmed_prior"])
                        a3=one(db,g.actions,dict(action_key=sell.action_key));tt3=one(db,g.attempts,dict(attempt_id=stage3))
                        self.assertEqual((3,2,None,None,stage3,3),(a3["target_qty"],a3["filled_qty_before_attempt"],a3["cumulative_filled_qty"],
                            a3["remaining_target_qty"],a3["active_attempt_id"],tt3["attempt_no"]))
                    self.assertEqual(3,self.count(g.reservations));self.assertEqual(1,self.count(g.us_standard_tp1_third_proofs));self.assertEqual(3,self.count(g.dispatch_journal))
                    arm3=dict(identity=sell,symbol=symbol,attempt_id=stage3,writer_term=1,custody_snapshot_id=snap2,verified_fresh_quote=True)
                    healthy3=full_snapshot()
                    with self.engine.begin() as db:
                        db.execute(g.us_standard_tp1_third_proofs.delete().where(g.us_standard_tp1_third_proofs.c.attempt_id==stage3))
                    self.assertIsNone(rt.arm_sell(**arm3));self.assertEqual(3,self.count(g.dispatch_journal))
                    with self.engine.begin() as db:db.execute(g.us_standard_tp1_third_proofs.insert().values(**marker3))
                    # Coherent source change after actual reserve and before
                    # original arm must not reuse cached terminal2 proof.
                    tampered2=native_second.payload()|{"query_id":"post-third-reserve-tampered"}
                    with self.engine.begin() as db:
                        db.execute(source_table.update().where(source_table.c.attempt==stage2,source_table.c.kind=="SECOND_CANCEL_SOURCE")
                                   .values(body=dump(tampered2),digest=dg(tampered2)))
                    self.assertIsNone(rt.arm_sell(**arm3))
                    with self.engine.begin() as db:
                        db.execute(source_table.update().where(source_table.c.attempt==stage2,source_table.c.kind=="SECOND_CANCEL_SOURCE")
                                   .values(body=dump(native_second.payload()),digest=native_second.sha256))
                    # Prior first target NO_ORDER anchor mutation after
                    # original leg callback must deny without any send.
                    with self.engine.begin() as db:
                        self.assertIsNotNone(g._locked(db,g.writer,dict(market="US",account=sell.account_id),"term"))
                        inv3=g._locked(db,g.custody,physical,"holding")
                        save3=db.begin_nested();mutation_seen=[]
                        def mutate_source(db2,rr,linked,prefix):
                            got=common_leg(db2,rr,linked,prefix);mutation_seen.append(True)
                            db2.execute(rt._inbox.events.update().where(rt._inbox.events.c.identity==root.first_event_id)
                                .values(state="CLAIMED",term=1,token="fixture-third-root-race"))
                            return got
                        try:
                            with patch.object(second_route,"source",replace(src,read_leg=mutate_source)):
                                self.assertIsNone(authority3.verify_preio(db,sell,stage3,inv3))
                            self.assertEqual([True],mutation_seen)
                        finally:save3.rollback()
                    self.assertEqual(healthy3,full_snapshot())
                    t0=perf_counter();permit3=self.profile.measure(self,"arm",lambda:rt.arm_sell(**arm3));arm3_ms=(perf_counter()-t0)*1000
                    self.assertIsNotNone(permit3);fake3=FakeTransport("lost_ack");third_at=self.now.replace(microsecond=0)
                    t0=perf_counter();self.assertEqual("FAKE_ACK_LOST",self.profile.measure(self,"fake",lambda:rt.dispatch_sell_fake(permit3,fake3,verified_fresh_quote=True)));fake3_ms=(perf_counter()-t0)*1000
                    self.assertEqual([stage3],fake3.requests);self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_sell_fake(permit3,fake3,verified_fresh_quote=True))
                    # Original quote expired and runtime/pool reopened;
                    # retained native receipt accounting does not need live quote.
                    self.now+=timedelta(seconds=6);self.restart(hp2,self.expected);g=self.g;rt=self.runtime;reg=self.registry=registry()
                    route=USStandardTP1FixtureRoute(rt,registry=reg,gate=self.proof_gate,owner=owner,basis=BASIS,
                        mode="ISOLATED_VALIDATION_FAKE_TRANSPORT_ONLY",historical_capture=capture_stage_context)
                    self.assertTrue(rt.configure_standard_tp1_fixture(route))
                    second_route=USStandardTP1SecondFixture(route,source=src,mode=MODE2_PARTIAL);self.assertTrue(route.configure_second_fixture(second_route))
                    authority3=USStandardTP1ThirdFixture(route,second_attempt=stage2,second_cancel=native_cancel,mode=MODE3)
                    self.assertTrue(route.configure_third_fixture(authority3))
                    self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_sell_fake(permit3,fake3,verified_fresh_quote=True));self.assertIsNone(rt.arm_sell(**arm3))
                    ownraw=raw_order(self.us,symbol=symbol,order_no="97",submitted_at=third_at,qty=1,filled=1,open_qty=0,price=third_price,status="FILLED")
                    thirdbook=self.profile.measure(self,"native_book",lambda:read_fake_book(self.us,now=self.now,pages=([buy_raw,parent_raw,child_raw],[raw_parent,raw_child,ownraw])))
                    own_native=exact_original(thirdbook,symbol=symbol,broker_order_no="97",requested=1,filled=1,open_qty=0,
                        price=third_price,submitted_at=third_at,status="FILLED")
                    self.assertIsNotNone(own_native)
                    with self.engine.begin() as db:db.execute(source_table.insert().values(attempt=stage3,kind="THIRD_BOOK",
                        body=thirdbook.raw_pages_json,digest=thirdbook.raw_pages_digest))
                    source3=dg(dict(kind="US_ORIGINAL_NATIVE_THIRD_FULL_FAKE_BOOK_V1",attempt_id=stage3,client_key=p3.client_key,
                        book=thirdbook.raw_pages_digest,raw=own_native["raw"]))
                    self.assertEqual("ACK_BOUND_NO_DISPATCH",self.profile.measure(self,"ack",lambda:rt.receipts.bind_ack(side="SELL",identity=sell,symbol=symbol,
                        attempt_id=stage3,client_key=p3.client_key,broker_order_no="97",exchange="NASD",proof_digest=source3,authoritative_ack=True)))
                    no_cancel_third=TerminalCancellationEvidence("97","98",p3.client_key,sell.trade_date,"NASD",1,0,1,0,"f"*64,True)
                    self.assertTrue(no_cancel_third.valid());pre_cancel3=full_snapshot()
                    self.assertEqual("US_STANDARD_TP1_SECOND_CANCEL_PREFIX_UNPROVEN",IsolatedCancelRecovery(g).apply(
                        identity=sell,symbol=symbol,attempt_id=stage3,proof=no_cancel_third))
                    self.assertEqual(pre_cancel3,full_snapshot())
                    obs3=SettlementObservation("practice","US",sell.account_id,sell.trading_epoch_id,sell.strategy_owner,sell.lifecycle_id,
                        p3.client_key,sell.trade_date,"NASD","97","SELL",1,1,"KIS_ORDER_CUMULATIVE_ACTUAL",source3,"USD",third_price)
                    rec3=self.profile.measure(self,"receive",lambda:rt.receipts.receive(identity=sell,symbol=symbol,attempt_id=stage3,observation=obs3,authoritative_fill=True))
                    before_rec3=full_snapshot()
                    # Clean interpreter applies only the original pending native
                    # receipt after independent durable historical verification.
                    # Original parent source remains separate; no WS owner/token
                    # is restored in the child, no new claim or transport.
                    rootpath=Path(os.environ["SOURCE_ROOT"]).resolve();workerpath=rootpath/"validation/us_tp1_history_paired_cold_receipt_worker_0102.py"
                    workerenv={k:os.environ[k] for k in ("PATH","HOME","TMPDIR","MPLCONFIGDIR","SOURCE_ROOT")}
                    workerenv.update(CC_V4_ISOLATED_PG="1",ALLOW_REAL_ORDER="0",DRY_RUN="1",DISABLE_REAL_TRADING="1",
                        KIS_ENV="practice",STRATEGY_ENV="practice",KIS_HTTP_BLOCK="1",PYTHON_DOTENV_DISABLED="1",CC_V4_PROFILE_VARIANT=os.environ["CC_V4_PROFILE_VARIANT"])
                    cold_args=dict(market=self.us.market,account=self.us.account,epoch=self.us.epoch,trade_date=self.us.trading_date.isoformat(),
                        pending_digest=rec3,historical_digest=partial2,parent_pid=os.getpid())
                    cold_start=perf_counter();cold=subprocess.run([sys.executable,"-I",str(workerpath)],input=json.dumps(cold_args),text=True,capture_output=True,
                        cwd=str(rootpath),env=workerenv,timeout=180)
                    self.cold_worker_wall_ms=(perf_counter()-cold_start)*1000
                    self.assertEqual(0,cold.returncode,cold.stdout+"\n"+cold.stderr)
                    markers=[ln.removeprefix("US_TP1_COLD_RECEIPT_RECOVERY ") for ln in cold.stdout.splitlines() if ln.startswith("US_TP1_COLD_RECEIPT_RECOVERY ")]
                    self.assertEqual(1,len(markers),cold.stdout)
                    cold_result=json.loads(markers[0]);rec3_ms=cold_result.pop("receipt_ms");sql_count=cold_result.pop("cold_sql_count")
                    sql_cursor_ms=cold_result.pop("cold_sql_cursor_ms");sql_by_op=cold_result.pop("cold_sql_by_op")
                    self.assertGreater(sql_count,0);self.assertEqual(sql_count,sum(sql_by_op.values()))
                    self.profile.boundaries["cold_receipt"]=dict(wall_ms=rec3_ms,sql_count=sql_count,sql_cursor_ms=sql_cursor_ms,sql_by_op=sql_by_op,
                        callback_count={"ColdSelectedUSReceiptValidator.receipt_base":1})
                    self.assertGreater(rec3_ms,0)
                    self.assertEqual(dict(independent_interpreter=True,prior_histories_proven=True,old_no_source_denied=True,
                        missing_preimage_denied=True,coherent_native_source_denied=True,late_prior_debt_denied=True,app_only_denied=True,
                        paired_replay_denied=True,after_claim_rollback=True,actual_original_atomic_applied=True,applied_once=True,
                        retained_prior_receipts=True,exact_positive_delta_8_tables=True,original_insert_1_1=True,exact_stage_qty=3,local_custody=1,custody_uncertain=True,
                        source_authenticated=False,current_owner_restored=False,full_old_token_reconstructed=False,
                        direct_claim_reserve_arm_dispatch_denied=True,new_fake_orders=0,actual_orders=0,stage_completed=False,
                        order_authorized=False),cold_result)
                    self.assertNotEqual(before_rec3,full_snapshot())
                    app3key=canonical_settlement_key(obs3);ev3key=_evidence_id(obs3)
                    print("US_TP1_COLD_RECEIPT_RECOVERY_PARENT "+json.dumps(dict(load=n,worker_exit=cold.returncode,receipt_ms=rec3_ms,
                        parent_retained_source_is_not_cold_live_recovery=True,**cold_result),sort_keys=True,separators=(",",":")),flush=True)
                    with self.engine.connect() as db:
                        a3=one(db,g.actions,dict(action_key=sell.action_key));tt3=one(db,g.attempts,dict(attempt_id=stage3))
                        rr3=one(db,g.reservations,dict(attempt_id=stage3));cc3=one(db,g.custody,physical)
                        app3=one(db,applications,dict(settlement_key=app3key));ev3=one(db,settlement_evidence,dict(evidence_id=ev3key))
                        self.assertEqual((3,0,None,"SATISFIED",3,"FILLED",1,True,1,True),(a3["cumulative_filled_qty"],a3["remaining_target_qty"],
                            a3["active_attempt_id"],a3["action_state"],tt3["attempt_no"],tt3["attempt_state"],rr3["filled"],rr3["terminal"],cc3["holding"],cc3["uncertain"]))
                        self.assertEqual((1,1,third_price,"SETTLED",ev3key),(app3["applied_qty"],app3["priced_qty"],app3["applied_notional"],app3["settlement_status"],app3["last_evidence_id"]))
                        self.assertEqual((1,third_price,None),(ev3["confirmed_cumulative_qty"],ev3["execution_price"],ev3["execution_qty"]))
                        ca3=one(db,self.buy.cash,dict(market="US",account=sell.account_id));old_ca3=next(x for x in before_rec3[self.buy.cash.name] if x["market"]=="US" and x["account"]==sell.account_id)
                        self.assertEqual((old_ca3["spendable_micros"],old_ca3["revision"]+1,True),(ca3["spendable_micros"],ca3["revision"],ca3["uncertain"]))
                    settled3=full_snapshot();self.assertEqual("APPLIED",rt.receipts.drain(rec3));self.assertEqual(settled3,full_snapshot())
                    # Current physical source must explicitly reflect one
                    # protected share after full immutable TP1 target3.
                    self.now+=timedelta(seconds=1);self.position_qty=1;hp_one=self.holdings(True);calls3=[0]
                    def source_one(ss):
                        calls3[0]+=1;return witness(ss,self.account,self.now,tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in hp_one.proven))
                    bal3=self.profile.measure(self,"post_source",lambda:rt.refresh_pb1_balance_source(read_balance=source_one))
                    self.assertEqual("BALANCE_SOURCE_VERIFIED",bal3.source_status);self.assertEqual(1,calls3[0]);snap3=dict(bal3.snapshots)[symbol]
                    done3_before=full_snapshot();t0=perf_counter()
                    def read_done3():
                        with self.engine.begin() as db:return authority3.completed(db,sell,stage3,snap3)
                    done3=self.profile.measure(self,"done",read_done3)
                    done3_ms=(perf_counter()-t0)*1000
                    self.assertEqual(dict(status="DONE_CONFIRMED_AUDIT_ONLY",target=3,confirmed=3,remaining=0,holding=1,
                        sell_notional=later+offer_price+third_price,stage_completed=False,order_authorized=False),done3)
                    self.assertEqual(done3_before,full_snapshot())
                    if getattr(self,"_done_mutations",False):
                        self.assertEqual("C",os.environ["CC_V4_DONE_VARIANT"])
                        mutation_hits=[]
                        def alter_after_completion_read(db,case_name):
                            mutation_hits.append(case_name)
                            if case_name=="FIRST_EVENT":
                                db.execute(rt._inbox.events.update().where(rt._inbox.events.c.identity==root.first_event_id)
                                    .values(no_order_reason="fixture-completed-after-hold"))
                            elif case_name=="PRIOR_RAW":
                                old=one(db,source_table,dict(attempt=stage2,kind="SECOND_CANCEL_SOURCE"))
                                body=json.loads(old["body"]);body["query_id"]="coherent-completion-source-change"
                                db.execute(source_table.update().where(source_table.c.attempt==stage2,source_table.c.kind=="SECOND_CANCEL_SOURCE")
                                    .values(body=dump(body),digest=dg(body)))
                            elif case_name=="THIRD_RAW":
                                old=one(db,source_table,dict(attempt=stage3,kind="THIRD_BOOK"))
                                body=json.loads(old["body"]);body["query"]["query_id"]="coherent-completion-third-book"
                                db.execute(source_table.update().where(source_table.c.attempt==stage3,source_table.c.kind=="THIRD_BOOK")
                                    .values(body=dump(body),digest=dg(body)))
                            elif case_name=="HIST_TARGET":
                                old=dict(one(db,reg.targets,stagekey));body=json.loads(old["body"])
                                hist=open_seal(body["historical_source"],"US_HISTORICAL_FIRST_TARGET_FIXTURE_V1")
                                hist["risk"]["verified_native_risk_row"]=False;body["historical_source"]=seal("US_HISTORICAL_FIRST_TARGET_FIXTURE_V1",hist)
                                new=_dump(body);db.execute(reg.targets.update().where(g._where(reg.targets,stagekey)).values(body=new,digest=sha256(new.encode()).hexdigest()))
                            elif case_name=="HIST_BUY":
                                k=dict(market="US",account=sell.account_id,owner=sell.strategy_owner,cycle=sell.lifecycle_id)
                                old=dict(one(db,reg.native_enrollment,k));body=json.loads(old["body"]);binding=json.loads(body["envelope"])
                                wire=open_seal(binding["historical_native_wire"],"US_HISTORICAL_NATIVE_WIRE_FIXTURE_V1");wire["term"]+=1
                                binding["historical_native_wire"]=seal("US_HISTORICAL_NATIVE_WIRE_FIXTURE_V1",wire)
                                body["envelope"]=_dump(binding);body["market_binding_digest"]=dg(binding)
                                new=_dump(body);db.execute(reg.native_enrollment.update().where(g._where(reg.native_enrollment,k)).values(body=new,digest=sha256(new.encode()).hexdigest()))
                            elif case_name=="HIST_THIRD":
                                old=dict(one(db,g.us_standard_tp1_third_proofs,dict(attempt_id=stage3)));body=json.loads(old["payload"])
                                hist=open_seal(body["historical_source"],"US_HISTORICAL_STAGE_CONTEXT_FIXTURE_V1")
                                hist["runner"]["high_verified"]=False;body["historical_source"]=seal("US_HISTORICAL_STAGE_CONTEXT_FIXTURE_V1",hist)
                                new=_dump(body);db.execute(g.us_standard_tp1_third_proofs.update().where(g.us_standard_tp1_third_proofs.c.attempt_id==stage3)
                                    .values(payload=new,proof_digest=sha256(new.encode()).hexdigest()))
                            elif case_name=="ECONOMICS":
                                db.execute(settlement_evidence.update().where(settlement_evidence.c.client_order_key==p2.client_key).values(execution_qty=1))
                            elif case_name=="POLL_ROSTER":
                                p=one(db,g.balance_poll_state,dict(market="US",account=sell.account_id))
                                roster=json.loads(json.dumps(p["verified_roster"]));roster["rows"].append(["EXTRA",1,1])
                                db.execute(g.balance_poll_state.update().where(g._where(g.balance_poll_state,
                                    dict(market="US",account=sell.account_id))).values(verified_roster=roster))
                            elif case_name=="CUSTODY_REVISION":
                                db.execute(g.custody.update().where(g._where(g.custody,physical)).values(revision=g.custody.c.revision+1))
                            elif case_name=="CASH_REFRESH":
                                db.execute(rt._cash_gate.cash_refreshes.update().where(rt._cash_gate.cash_refreshes.c.attempt_id=="a").values(proof_digest="e"*64))
                            elif case_name=="CLAIM_AUDIT":
                                db.execute(g.actions.update().where(g.actions.c.action_key==sell.action_key).values(claim_conflicts=g.actions.c.claim_conflicts+1))
                            elif case_name=="ORPHAN_RECEIPT":
                                old=dict(one(db,g.receipts,dict(digest=rec3)))
                                db.execute(g.receipts.insert().values(**(old|{"digest":"f"*64,"attempt_id":"orphan-completion-receipt"})))
                            else:raise AssertionError("unknown terminal completion mutation")
                        # Only explicit test mutation uses a savepoint; the
                        # actual original writer/custody and candidate remain unchanged.
                        cases=(("_active","PRIOR_RAW"),("_inventory","HIST_TARGET"),
                              *tuple(("_source_current",x) for x in ("FIRST_EVENT","PRIOR_RAW","THIRD_RAW","HIST_TARGET","HIST_BUY","HIST_THIRD",
                                  "ECONOMICS","POLL_ROSTER","CUSTODY_REVISION","CASH_REFRESH","CLAIM_AUDIT","ORPHAN_RECEIPT")))
                        for method,case_name in cases:
                            obj=authority3 if method=="_active" else authority3.audit
                            original=getattr(obj,method);start_hits=len(mutation_hits)
                            def after_callback(db,*args,**kwargs):
                                value=original(db,*args,**kwargs)
                                alter_after_completion_read(db,case_name)
                                return value
                            with self.engine.begin() as db:
                                sp=db.begin_nested()
                                try:
                                    with patch.object(obj,method,side_effect=after_callback):
                                        self.assertIsNone(authority3.completed(db,sell,stage3,snap3),(method,case_name))
                                    self.assertEqual([case_name],mutation_hits[start_hits:])
                                finally:sp.rollback()
                            self.assertEqual(done3_before,full_snapshot(),case_name)
                        # Final raw read itself may finish after original
                        # 30s source TTL. No mutable callback or SQL follows.
                        old_now=self.now;counts=[];orig_read=Terminal3CompletionRawContext.read
                        def expire_after_raw(raw):
                            result=orig_read(raw);counts.append(True)
                            if len(counts)==2:self.now=old_now+timedelta(seconds=31)
                            return result
                        try:
                            with patch.object(Terminal3CompletionRawContext,"read",expire_after_raw):
                                self.assertIsNone(read_done3())
                            self.assertEqual(2,len(counts))
                        finally:self.now=old_now
                        self.assertEqual(done3_before,full_snapshot())
                        self.assertEqual(done3,read_done3())
                        self.assertEqual(done3_before,full_snapshot())
                        print("US_TP1_DONE_RAW_MUTATIONS "+json.dumps(dict(load=n,denied=len(cases),clock_denied=1,
                            exact_restore=True,callbacks=len(mutation_hits),no_authority=True),sort_keys=True),flush=True)
                    from trader.us.market_state_overlay import build_profit_capture_intents
                    pos_one=position|{"qty":1,"orderable_qty":1,"current_price":float(third_price),"price":float(third_price)}
                    self.assertEqual([],build_profit_capture_intents([pos_one],{"profit_capture_enabled":True},now=self.now,
                        profit_capture_state={symbol:{"tp1_done":True,"tp2_done":False,"tp3_done":False}}))
                    q4=self.native_quote(symbol,third_price+D(".01"),bid=third_price+D(".01"),ask=third_price+D(".02"))
                    self.assertEqual(("QUEUED",),rt.offer_quote(q4));fourth_claim=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
                    fourth=rt.reserve_native_standard_tp1_third(fourth_claim,**(kw3|dict(holdings=hp_one,position=pos_one,custody_snapshot_id=snap3,attempt_id="blocked-fourth")))
                    self.assertNotEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",fourth.status)
                    self.assertEqual(3,self.count(g.reservations));self.assertEqual(4,self.count(g.dispatch_journal));self.assertEqual([stage3],fake3.requests)
                    from trader.compact_core_v4.decision_inputs import bind_quote
                    from trader.compact_core_v4.us_runner_protection import evaluate_us_runner_protection
                    from trader.compact_core_v4.us_hard_stop_protection import evaluate_us_hard_stop
                    one_item=next(x for x in bind_quote(q4,rt._workset) if x.lane is Lane.PB1_PROTECTION)
                    one_r=runner|{"verified_high":float(q4.bid)}
                    healthy_runner=evaluate_us_runner_protection(one_item,holdings=hp_one,position=pos_one,evidence=one_r,
                        native_mark=float(q4.bid),native_price_field="bid")
                    self.assertEqual(("HOLD","ONE_SHARE_RUNNER"),(healthy_runner["action"],healthy_runner["reason"]))
                    runner_exit=evaluate_us_runner_protection(one_item,holdings=hp_one,position=pos_one,evidence=one_r|{"trend_state":"EXIT"},
                        native_mark=float(q4.bid),native_price_field="bid")
                    self.assertEqual(("SELL",1),(runner_exit["action"],runner_exit["qty"]))
                    low_one=(entry*D(".85")).quantize(D(".01"))
                    low_quote_one=self.native_quote(symbol,low_one,bid=low_one,ask=low_one+D(".01"))
                    low_item_one=next(x for x in bind_quote(low_quote_one,rt._workset) if x.lane is Lane.PB1_PROTECTION)
                    hard_one=evaluate_us_hard_stop(low_item_one,holdings=hp_one,position=pos_one,evidence=evidence,now=self.now,
                        max_quote_age=timedelta(seconds=5),native_price_field="bid")
                    self.assertEqual(1,hard_one.sell_qty)
                    # Late contradictory prior native increase and new same
                    # third economics retain PENDING, block new diagnostic.
                    late2=replace(obs2,cumulative_qty=2,evidence_digest=dg(dict(fixture_late_prior=source2)))
                    late2rec=rt.receipts.receive(identity=sell,symbol=symbol,attempt_id=stage2,observation=late2,authoritative_fill=True)
                    late_before=full_snapshot()
                    with self.assertRaises(SettlementConflict):rt.receipts.drain(late2rec)
                    self.assertEqual(late_before,full_snapshot())
                    alt3=replace(obs3,evidence_digest=dg(dict(fixture_late_third=source3)))
                    alt3rec=rt.receipts.receive(identity=sell,symbol=symbol,attempt_id=stage3,observation=alt3,authoritative_fill=True)
                    alt3before=full_snapshot()
                    with self.assertRaises(SettlementConflict):rt.receipts.drain(alt3rec)
                    self.assertEqual(alt3before,full_snapshot())
                    with self.engine.begin() as db:
                        self.assertEqual("PENDING",one(db,g.receipts,dict(digest=late2rec))["state"])
                        self.assertEqual("PENDING",one(db,g.receipts,dict(digest=alt3rec))["state"])
                        self.assertIsNone(authority3.completed(db,sell,stage3,snap3))
                    print("US_TP1_ACTUAL_THIRD_TERMINAL_REMAINDER_ONE",dict(load=n,target=3,first_native=1,second_native=1,third_native=1,
                        confirmed=3,remaining_target=0,fresh_custody=1,sell_notional=str(later+offer_price+third_price),typed_done=True,
                        product_stage_completed=False,order_authorized=False,real_orders=0,fake_sell=3,fourth_order=0,
                        old_generic_denied=True,naked_original_bound_claim_denied=True,naked_alias_and_lost_authority_denied=True,missing_prior_second_marker_denied=True,missing_marker_preio_receipt_denied=True,prior_cancel_corrupt_denied=True,
                        after_callback_first_event_denied=True,app_only_denied=True,late_prior_and_same_third_pending=True,
                        after_claim_rollback=True,duplicate_receipt_unchanged=True,no_tp2_tp3_partial=True,third_cancel_denied=True,
                        app_evidence_replay_denied=True,runner_exit=runner_exit['qty'],hard_stop=hard_one.sell_qty,
                        reserve_ms=reserve3_ms,arm_ms=arm3_ms,fake_ms=fake3_ms,receipt_ms=rec3_ms,done_ms=done3_ms,account_GET=calls3[0]),flush=True)
                    return
                # A different late same-economics raw witness is retained as
                # unresolved PENDING, not reinterpreted into a new completion.
                alt_obs=replace(obs2,evidence_digest=dg(dict(fixture_late_duplicate=source2)))
                alt_digest=rt.receipts.receive(identity=sell,symbol=symbol,attempt_id=stage2,observation=alt_obs,authoritative_fill=True)
                pending_debt=full_snapshot()
                with self.assertRaises(SettlementConflict):rt.receipts.drain(alt_digest)
                self.assertEqual(pending_debt,full_snapshot())
                with self.engine.begin() as db:
                    self.assertIsNotNone(g._locked(db,g.writer,dict(market="US",account=sell.account_id),"term"))
                    self.assertIsNotNone(g._locked(db,g.custody,physical,"holding"))
                    self.assertEqual("PENDING",one(db,g.receipts,dict(digest=alt_digest))["state"])
                    self.assertIsNone(second_route.terminal_second(db,sell,stage2,native_cancel))
                print("US_TP1_ACTUAL_SECOND_PARTIAL_CANCEL_ORDERLESS",dict(load=n,target=3,first_native_fill=1,second_native_fill=1,
                    second_native_cancelled=1,stage_confirmed=2,remaining_target=1,fresh_custody=2,diagnostic_qty=1,
                    original_cancel_base0_rollback=True,typed_cancel_stage_base=1,distinct_client_ordinal=True,partial_applied=True,
                    exact_app_only_denied=True,exact_app_evidence_replay_denied=True,wrong_mode_denied=True,raw_corrupt_denied=True,coherent_wrong_child_and_future_cancel_denied=True,
                    prior_economics_corrupt_denied=True,cancel_after_claim_rollback=True,old_generic_actual_kind_denied=True,
                    stage_completed=False,order_authorized=False,late_same_economics_pending=True,third_denied=third.status,third_order=0,actual_orders=0,fake_sell=2,
                    partial_apply_ms=part_ms,cancel_ms=cancel_ms,orderless_audit_ms=audit_ms,account_GET=get_calls[0]),flush=True)
                return
            partial_snapshot=full_snapshot()
            with self.assertRaisesRegex(SettlementConflict,"US_STANDARD_TP1_SECOND_RECEIPT_PREFIX_UNPROVEN"):
                rt.receipts.drain(partial2)
            self.assertEqual(partial_snapshot,full_snapshot())
            self.now+=timedelta(seconds=1);cat=self.now.replace(microsecond=0)
            raw_parent=raw_order(self.us,symbol=symbol,order_no="95",submitted_at=second_at,qty=2,filled=1,
                      open_qty=0,price=offer_price,status="CANCELLED")
            raw_child=raw_order(self.us,symbol=symbol,order_no="96",submitted_at=cat,qty=1,filled=0,open_qty=0,
                      price=D(0),status="CANCELLED",original_order_no="95")
            cancel2=read_fake_book(self.us,now=self.now,pages=([parent_raw,child_raw],[buy_raw,raw_parent,raw_child]))
            native2=exact_terminal_cancel(cancel2,symbol=symbol,broker_order_no="95",cancel_order_no="96",requested=2,
                        filled=1,cancelled=1,price=offer_price,submitted_at=second_at)
            self.assertIsNotNone(native2)
            with self.engine.begin() as db:
                db.execute(source_table.insert().values(attempt=stage2,kind="SECOND_CANCEL_BOOK",body=cancel2.raw_pages_json,
                                    digest=cancel2.raw_pages_digest))
            with self.engine.connect() as db:
                inv=one(db,g.custody,physical);old=one(db,g.reservations,dict(attempt_id=stage2));a=one(db,g.actions,dict(action_key=sell.action_key))
                self.assertEqual((0,False,1,2,stage2),(old["filled"],old["terminal"],a["cumulative_filled_qty"],a["remaining_target_qty"],a["active_attempt_id"]))
                # Reported native economics1 are not local applied qty.
                native_cancel=TerminalCancellationEvidence("95","96",p2.client_key,sell.trade_date,"NASD",2,1,1,0,
                    cancel2.raw_pages_digest,True,CancellationCustodyWitness(1,inv["revision"],inv["snapshot_id"],inv["holding"],offer_price,source2))
                self.assertTrue(native_cancel.valid())
            before_cancel=full_snapshot()
            cancel_result=IsolatedCancelRecovery(g).apply(identity=sell,symbol=symbol,attempt_id=stage2,proof=native_cancel)
            self.assertEqual("CANCEL_ORIGINAL_ACK_OR_RESERVATION_UNPROVEN",cancel_result)
            self.assertEqual(before_cancel,full_snapshot())
            completion=USCompletionFixture(rt,reg,source_table,mode=COMPLETE_MODE)
            incomplete=completion.read(sell,symbol,writer_term=1,snapshot_id=fresh_snap,clock=lambda:self.now)
            self.assertEqual("WAIT_UNRESOLVED_NATIVE_EVIDENCE",incomplete.status)
            self.assertFalse(incomplete.stage_done_diagnostic);self.assertFalse(incomplete.order_authorized)
            # Explicit fresh native quote; old source/cancel cannot authorize
            # new ordinal3 or a fresh TP1 target while own leg2 is unresolved.
            q3=self.native_quote(symbol,offer_price+D(".01"),bid=offer_price+D(".01"),ask=offer_price+D(".02"))
            self.assertEqual(("QUEUED",),rt.offer_quote(q3));c3n=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
            third=rt.reserve_native_standard_tp1_second(c3n,**(second_kw|{"attempt_id":"blocked-ordinal3"}))
            self.assertNotEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",third.status)
            self.assertEqual(2,self.count(g.reservations));self.assertEqual(1,self.count(g.us_standard_tp1_second_proofs))
            self.assertEqual(3,self.count(g.dispatch_journal));self.assertEqual([stage2],fake2.requests)
            print("US_TP1_SECOND_PARTIAL_CANCEL_INCOMPLETE",dict(load=n,frozen_target=3,prior_confirmed=1,
                native_second_partial=1,native_second_cancelled=1,local_second_applied=0,stage_confirmed=1,
                remaining_target=2,second_receipt="PENDING",cancel_result=cancel_result,typed_done=False,
                third_denied=third.status,third_orders=0,fake_sell=2,actual_orders=0,
                original_partial_get=book2.pages,original_cancel_get=cancel2.pages),flush=True)
            return
        raw2=raw_order(self.us,symbol=symbol,order_no="95",submitted_at=second_at,qty=2,filled=2,
                     open_qty=0,price=offer_price,status="FILLED")
        book2=read_fake_book(self.us,now=self.now,pages=([parent_raw,child_raw],[buy_raw,raw2]))
        exact2=exact_original(book2,symbol=symbol,broker_order_no="95",requested=2,filled=2,open_qty=0,
                       price=offer_price,submitted_at=second_at,status="FILLED")
        self.assertIsNotNone(exact2)
        with self.engine.begin() as db:
            db.execute(source_table.insert().values(attempt=stage2,kind="SECOND_BOOK",body=book2.raw_pages_json,digest=book2.raw_pages_digest))
        source2=dg(dict(kind="US_ORIGINAL_NATIVE_SECOND_CANDIDATE_FAKE_BOOK_V1",attempt_id=stage2,
                         client_key=p2.client_key,book=book2.raw_pages_digest,raw=exact2["raw"]))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",rt.receipts.bind_ack(side="SELL",identity=sell,symbol=symbol,
                 attempt_id=stage2,client_key=p2.client_key,broker_order_no="95",exchange="NASD",proof_digest=source2,authoritative_ack=True))
        obs2=SettlementObservation("practice","US",sell.account_id,sell.trading_epoch_id,sell.strategy_owner,sell.lifecycle_id,
                p2.client_key,sell.trade_date,"NASD","95","SELL",2,2,"KIS_ORDER_CUMULATIVE_ACTUAL",source2,"USD",offer_price)
        rec2=rt.receipts.receive(identity=sell,symbol=symbol,attempt_id=stage2,observation=obs2,authoritative_fill=True)
        # Receipt prefix corruption must fail in the original same economic
        # transaction and roll provisional application/evidence back.
        with self.engine.connect() as db:
            a=one(db,g.actions,dict(action_key=sell.action_key));t=one(db,g.attempts,dict(attempt_id=stage2))
            self.assertEqual(("ACKED",True,0,"IN_FLIGHT",1,2),(t["attempt_state"],t["authoritative"],t["cumulative_filled_qty"],
                  a["action_state"],a["cumulative_filled_qty"],a["remaining_target_qty"]))
        before2=full_snapshot()
        with self.engine.begin() as db:
            db.execute(g.actions.update().where(g.actions.c.action_key==sell.action_key).values(cumulative_filled_qty=None,remaining_target_qty=None))
        bad_ack=full_snapshot()
        with self.assertRaisesRegex(SettlementConflict,"US_STANDARD_TP1_SECOND_RECEIPT_PREFIX_UNPROVEN"):
            rt.receipts.drain(rec2)
        self.assertEqual(bad_ack,full_snapshot())
        with self.engine.begin() as db:
            db.execute(g.actions.update().where(g.actions.c.action_key==sell.action_key).values(cumulative_filled_qty=1,remaining_target_qty=2))
        self.assertEqual(before2,full_snapshot())
        with self.engine.begin() as db:
            db.execute(source_table.update().where(source_table.c.attempt==stage2,source_table.c.kind=="SECOND_BOOK")
                      .values(digest="f"*64))
        corrupted=full_snapshot()
        with self.assertRaisesRegex(SettlementConflict,"US_STANDARD_TP1_SECOND_RECEIPT_PREFIX_UNPROVEN"):
            rt.receipts.drain(rec2)
        self.assertEqual(corrupted,full_snapshot())
        with self.engine.begin() as db:
            db.execute(source_table.update().where(source_table.c.attempt==stage2,source_table.c.kind=="SECOND_BOOK")
                      .values(digest=book2.raw_pages_digest))
        self.assertEqual(before2,full_snapshot())
        # Original first SELL cumulative receipt evidence scope/quantity
        # cannot drift after arm while keeping applied amount unchanged.
        with self.engine.begin() as db:
            db.execute(settlement_evidence.update().where(settlement_evidence.c.client_order_key==proof.client_key).values(execution_qty=1))
        bad_old_evidence=full_snapshot()
        with self.assertRaisesRegex(SettlementConflict,"US_STANDARD_TP1_SECOND_RECEIPT_PREFIX_UNPROVEN"):
            rt.receipts.drain(rec2)
        self.assertEqual(bad_old_evidence,full_snapshot())
        with self.engine.begin() as db:
            db.execute(settlement_evidence.update().where(settlement_evidence.c.client_order_key==proof.client_key).values(execution_qty=None))
        self.assertEqual(before2,full_snapshot())
        # Same callback mutation controls in actual original receipt drain;
        # application/evidence were staged in the same transaction. Each
        # prefix rejection must roll the malicious fixture mutation back too.
        for mutation_case in ("TARGET","ENROLLMENT","CASH_REFRESH","FIRST_TARGET_EVENT","ORPHAN_RUNNER_REFRESH"):
            calls0=len(mutation_calls)
            with patch.object(second_route,"source",source_mutation(mutation_case)):
                with self.assertRaisesRegex(SettlementConflict,"US_STANDARD_TP1_SECOND_RECEIPT_PREFIX_UNPROVEN"):
                    rt.receipts.drain(rec2)
            self.assertEqual([mutation_case],mutation_calls[calls0:])
            self.assertEqual(before2,full_snapshot())
        original_record=g.claims.record_observation
        trace=[]
        def fail_after_claim(id2,**kw):
            actual=original_record(id2,**kw)
            trace.append((actual.target_qty,actual.cumulative_filled_qty,actual.remaining_target_qty,actual.action_state))
            raise RuntimeError("fixture-after-ordinal2-economic-claim")
        with patch.object(g.claims,"record_observation",side_effect=fail_after_claim):
            with self.assertRaisesRegex(RuntimeError,"fixture-after-ordinal2-economic-claim"):
                rt.receipts.drain(rec2)
        self.assertEqual([(3,3,0,"SATISFIED")],trace);self.assertEqual(before2,full_snapshot())
        t_start=perf_counter();self.assertEqual("APPLIED",rt.receipts.drain(rec2));receipt2_ms=(perf_counter()-t_start)*1000
        complete=full_snapshot()
        self.assertEqual(rec2,rt.receipts.receive(identity=sell,symbol=symbol,attempt_id=stage2,observation=obs2,authoritative_fill=True))
        self.assertEqual("APPLIED",rt.receipts.drain(rec2));self.assertEqual("APPLIED",rt.receipts.drain(part_receipt))
        self.assertEqual(complete,full_snapshot())
        # Existing economic evidence with a genuinely PENDING receipt
        # (artificial old split-commit scenario) must fail closed. Historical
        # APPLIED replay above remains read-only even after restart.
        with self.engine.begin() as db:
            stored_p2=dict(one(db,g.us_standard_tp1_second_proofs,dict(attempt_id=stage2)))
            db.execute(g.receipts.update().where(g.receipts.c.digest==rec2).values(state="PENDING"))
            db.execute(g.us_standard_tp1_second_proofs.delete().where(g.us_standard_tp1_second_proofs.c.attempt_id==stage2))
        missing_marker=full_snapshot()
        with self.assertRaisesRegex(SettlementConflict,"US_STANDARD_TP1_SECOND_RECEIPT_PREFIX_UNPROVEN"):
            rt.receipts.drain(rec2)
        self.assertEqual(missing_marker,full_snapshot())
        with self.engine.begin() as db:db.execute(g.us_standard_tp1_second_proofs.insert().values(**stored_p2))
        pending_replay=full_snapshot()
        with self.assertRaisesRegex(SettlementConflict,"US_STANDARD_TP1_SECOND_RECEIPT_REPLAY_UNPROVEN"):
            rt.receipts.drain(rec2)
        self.assertEqual(pending_replay,full_snapshot())
        with self.engine.begin() as db:db.execute(g.receipts.update().where(g.receipts.c.digest==rec2).values(state="APPLIED"))
        self.assertEqual(complete,full_snapshot())
        with self.engine.connect() as db:
            a=one(db,g.actions,dict(action_key=sell.action_key));r1=one(db,g.reservations,dict(attempt_id=proof.attempt_id))
            r2=one(db,g.reservations,dict(attempt_id=stage2));c=one(db,g.custody,physical)
            a1=one(db,g.attempts,dict(attempt_id=proof.attempt_id));a2=one(db,g.attempts,dict(attempt_id=stage2))
            acts_rows=db.execute(sa.select(applications.c.client_order_key,applications.c.applied_qty,applications.c.applied_notional,
                     applications.c.settlement_status).where(applications.c.side=="SELL")).all()
            self.assertEqual((3,3,0,1,None,"SATISFIED"),(a["target_qty"],a["cumulative_filled_qty"],a["remaining_target_qty"],
                       a["filled_qty_before_attempt"],a["active_attempt_id"],a["action_state"]))
            self.assertEqual((1,2,True,True,"CANCELLED_PARTIAL_FILL","FILLED"),
                       (r1["filled"],r2["filled"],r1["terminal"],r2["terminal"],a1["attempt_state"],a2["attempt_state"]))
            self.assertEqual({(proof.client_key,1,later,"PARTIALLY_SETTLED"),(p2.client_key,2,2*offer_price,"SETTLED")},set(tuple(x) for x in acts_rows))
            self.assertEqual((1,1,True),(c["holding"],c["orderable"],c["uncertain"]))
            cash=one(db,self.buy.cash,dict(market="US",account=sell.account_id))
            oldcash=next(r for r in before2[self.buy.cash.name] if r["market"]=="US" and r["account"]==sell.account_id)
            self.assertEqual((oldcash["spendable_micros"],oldcash["revision"]+1,True),(cash["spendable_micros"],cash["revision"],cash["uncertain"]))
        self.assertEqual(2,self.count(g.reservations));self.assertEqual(3,self.count(g.dispatch_journal))
        self.assertEqual([stage2],fake2.requests)
        # Clean terminal economics are not yet a confirmed current
        # residual. Actual original complete account source must reflect1.
        completion=USCompletionFixture(rt,reg,source_table,mode=COMPLETE_MODE)
        self.assertFalse(completion.read(sell,symbol,writer_term=1,snapshot_id=fresh_snap,clock=lambda:self.now).stage_done_diagnostic)
        self.now+=timedelta(seconds=1);self.position_qty=1;hp1=self.holdings(True)
        fresh_calls=[0]
        def clean_source(ss):
            fresh_calls[0]+=1
            return witness(ss,self.account,self.now,tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in hp1.proven))
        done_bal=rt.refresh_pb1_balance_source(read_balance=clean_source)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",done_bal.source_status);self.assertEqual(1,fresh_calls[0])
        done_snap=dict(done_bal.snapshots)[symbol]
        before_done_audit=full_snapshot();started_done=perf_counter()
        done=completion.read(sell,symbol,writer_term=1,snapshot_id=done_snap,clock=lambda:self.now)
        completion_ms=(perf_counter()-started_done)*1000
        self.assertEqual(("DONE_CONFIRMED_AUDIT_ONLY",3,3,0,1,later+2*offer_price,True,False,False),
            (done.status,done.target_qty,done.confirmed_qty,done.remaining_target,done.current_holding,done.sell_notional,
             done.stage_done_diagnostic,done.product_stage_completed,done.order_authorized))
        self.assertEqual(before_done_audit,full_snapshot())
        # Read-only completed-stage proof uses actual same-writer source;
        # deny each coherent or orphaned fixture mutation, then restore all.
        with self.engine.begin() as db:
            db.execute(sa.select(g.writer).where(g.writer.c.market=="US",g.writer.c.account==sell.account_id).with_for_update()).one()
            db.execute(sa.select(g.custody).where(g._where(g.custody,physical)).with_for_update()).one()
            def completed_now():
                return completion.read_locked(db,sell,symbol,writer_term=1,snapshot_id=done_snap,clock=lambda:self.now)
            self.assertEqual(done,completed_now())
            for audit_case in ("ORPHAN_TARGET","ORPHAN_ENROLLMENT","ORPHAN_BUY_REFRESH","ACTION_OWNER","ACTION_EPOCH",
                               "ACTIVE_BALANCE_LEASE","EXTRA_COMPLETE_NATIVE_ROW"):
                savepoint=db.begin_nested()
                try:
                    if audit_case=="ORPHAN_TARGET":
                        orphan=dict(one(db,reg.targets,stagekey));orphan["cycle"]="orphan-target-cycle"
                        db.execute(reg.targets.insert().values(**orphan))
                    elif audit_case=="ORPHAN_ENROLLMENT":
                        orphan=dict(one(db,reg.native_enrollment,{k:v for k,v in stagekey.items() if k!="stage"}))
                        orphan.update(cycle="orphan-enroll-cycle",attempt_id="orphan-enroll-attempt")
                        db.execute(reg.native_enrollment.insert().values(**orphan))
                    elif audit_case=="ORPHAN_BUY_REFRESH":
                        orphan=dict(one(db,self.buy.cash_refreshes,dict(attempt_id="a")));orphan.update(attempt_id="orphan-refresh-attempt",snapshot_id="orphan-cash-refresh-snapshot")
                        db.execute(self.buy.cash_refreshes.insert().values(**orphan))
                    elif audit_case=="ACTION_OWNER":
                        db.execute(g.actions.update().where(g.actions.c.action_key==sell.action_key).values(strategy_owner="FOREIGN"))
                    elif audit_case=="ACTION_EPOCH":
                        db.execute(g.actions.update().where(g.actions.c.action_key==sell.action_key).values(trading_epoch_id="foreign-epoch"))
                    elif audit_case=="ACTIVE_BALANCE_LEASE":
                        db.execute(g.balance_poll_state.update().where(g._where(g.balance_poll_state,dict(market="US",account=sell.account_id)))
                                   .values(active_token="c"*32,lease_until_ms=10000000000))
                    elif audit_case=="EXTRA_COMPLETE_NATIVE_ROW":
                        extra=json.loads(book2.raw_pages_json)
                        extra["pages"][-1]["response"]["output"].append(raw_order(self.us,symbol="ORPHAN",order_no="99",submitted_at=second_at,
                              qty=1,filled=1,open_qty=0,price=offer_price,status="FILLED"))
                        extra["query"]["raw_rows"]+=1;extra["query"]["filtered_rows"]+=1
                        # Preserve coherent complete raw source shape and SHA;
                        # only the closed actual native order identity changes.
                        db.execute(source_table.update().where(source_table.c.attempt==stage2,source_table.c.kind=="SECOND_BOOK")
                                   .values(body=dump(extra),digest=dg(extra)))
                    self.assertEqual("TYPED_STAGE_COMPLETION_UNPROVEN",completed_now().status,audit_case)
                finally:savepoint.rollback()
                self.assertEqual(done,completed_now(),audit_case)
        self.assertEqual(before_done_audit,full_snapshot())
        # Actual original downstream policy and candidate STR05 read-only
        # collision. Stage done diagnostic is NOT written to a product row.
        from trader.us.market_state_overlay import build_profit_capture_intents
        from trader.compact_core_v4.decision_inputs import bind_quote
        from trader.compact_core_v4.us_hard_stop_protection import evaluate_us_hard_stop
        from trader.compact_core_v4.us_runner_protection import evaluate_us_runner_protection
        from trader.compact_core_v4.us_tp1_policy_review import GivebackObservation,ReviewContract,giveback_review
        pos1=position|{"qty":1,"orderable_qty":1,"current_price":float(entry*D("1.10")),"price":float(entry*D("1.10"))}
        flags={symbol:{"tp1_done":done.stage_done_diagnostic,"tp2_done":False,"tp3_done":False,"tp1_pending":False}}
        self.assertEqual([],build_profit_capture_intents([pos1],{"profit_capture_enabled":True},now=self.now,profit_capture_state=flags))
        if self.now.second<2:self.now+=timedelta(seconds=2)
        high=(entry*D("1.10")).quantize(D(".01"))
        freshq=self.native_quote(symbol,high,bid=high,ask=high+D(".01"))
        item=next(x for x in bind_quote(freshq,rt._workset) if x.lane is Lane.PB1_PROTECTION)
        one_runner=runner|{"verified_high":float(high)}
        orig_run=evaluate_us_runner_protection(item,holdings=hp1,position=pos1,evidence=one_runner,native_mark=float(high),native_price_field="bid")
        self.assertEqual(("HOLD","ONE_SHARE_RUNNER"),(orig_run["action"],orig_run["reason"]))
        orig_exit=evaluate_us_runner_protection(item,holdings=hp1,position=pos1,evidence=one_runner|{"trend_state":"EXIT"},
                                               native_mark=float(high),native_price_field="bid")
        self.assertEqual(("SELL",1,"R1_TREND_EXIT"),(orig_exit["action"],orig_exit["qty"],orig_exit["reason"]))
        review=ReviewContract(json.dumps(binding["candidate_payload"],sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False),binding["candidate_sha"])
        completed_end=item.event.source_at.replace(second=0,microsecond=0)
        realized=done.sell_notional-entry*done.confirmed_qty
        give=GivebackObservation(scope,review.digest,self.now,completed_end,entry,item.quote.bid,item.event.source_at,item.event.observed_at,
            completed_end-timedelta(minutes=1),realized+high-entry,cost,entry,realized,1,1,1,True,True,True,True,
            "NOT_TRIGGERED","CLEAR",BASIS,event_identity(item),encode(item)[1],"b"*64,"c"*64)
        # Completed-minute/peak attestation is synthetic for this isolated
        # one-share policy diagnostic, not a historical or external source.
        gb=giveback_review(review=review,base_contract=base,observation=give)
        self.assertEqual("STR05_NO_PARTIAL_QUANTITY",gb.status)
        self.assertEqual(0,gb.target_qty)
        low=(entry*D(".85")).quantize(D(".01"))
        lowq=self.native_quote(symbol,low,bid=low,ask=low+D(".01"))
        lowitem=next(x for x in bind_quote(lowq,rt._workset) if x.lane is Lane.PB1_PROTECTION)
        hard=evaluate_us_hard_stop(lowitem,holdings=hp1,position=pos1,evidence=evidence,now=self.now,
                          max_quote_age=timedelta(seconds=5),native_price_field="bid")
        self.assertEqual(1,hard.sell_qty)
        self.assertEqual(3,self.count(g.dispatch_journal))
        print("US_TP1_TYPED_COMPLETION_SELECTIVE",dict(load=n,target=3,confirmed=3,remaining_target=0,
            explicit_fresh_custody=1,typed_done=done.stage_done_diagnostic,product_stage_completed=False,
            tp2_tp3_original_intents=0,runner_healthy=orig_run["reason"],runner_exit=orig_exit["qty"],
            str05=gb.status,hard_stop=hard.sell_qty,new_order_authority=False,original_account_GET=fresh_calls[0],
            completion_ms=completion_ms,synthetic_bar_peak_evidence=True),flush=True)
        # New native observation of the same full economics is intentionally
        # not a completion in this full-only ordinal2 prototype. Distinct
        # evidence would otherwise take the original zero-delta path.
        alt_source=dg(dict(kind="SECOND_SAME_ECONOMICS_ADDITIONAL_FAKE_WITNESS",base=source2))
        alt_obs=replace(obs2,evidence_digest=alt_source)
        alt_receipt=rt.receipts.receive(identity=sell,symbol=symbol,attempt_id=stage2,observation=alt_obs,authoritative_fill=True)
        alt_before=full_snapshot()
        with self.assertRaisesRegex(SettlementConflict,"US_STANDARD_TP1_SECOND_RECEIPT_REPLAY_UNPROVEN"):
            rt.receipts.drain(alt_receipt)
        self.assertEqual(alt_before,full_snapshot())
        with self.engine.connect() as db:self.assertEqual("PENDING",one(db,g.receipts,dict(digest=alt_receipt))["state"])
        after_debt=completion.read(sell,symbol,writer_term=1,snapshot_id=done_snap,clock=lambda:self.now)
        self.assertEqual("WAIT_UNRESOLVED_NATIVE_EVIDENCE",after_debt.status);self.assertFalse(after_debt.stage_done_diagnostic)
        # Late contradictory old first fill is kept unresolved, never silently
        # normalised as a successful second stage or re-sent. Exact prior
        # APPLIED replay earlier was unchanged.
        self.now+=timedelta(seconds=1)
        late_raw=raw_order(self.us,symbol=symbol,order_no="93",submitted_at=submitted,qty=3,filled=2,
                          open_qty=0,price=later,status="CANCELLED")
        late_book=read_fake_book(self.us,now=self.now,pages=([late_raw],))
        late=exact_original(late_book,symbol=symbol,broker_order_no="93",requested=3,filled=2,open_qty=0,
                        price=later,submitted_at=submitted,status="CANCELLED")
        self.assertIsNotNone(late)
        late_digest=dg(dict(kind="US_LATE_CONTRADICTORY_FIRST_FAKE_SOURCE",raw=late["raw"],book=late_book.raw_pages_digest))
        late_obs=SettlementObservation("practice","US",sell.account_id,sell.trading_epoch_id,sell.strategy_owner,sell.lifecycle_id,
                     proof.client_key,sell.trade_date,"NASD","93","SELL",3,2,"KIS_ORDER_CUMULATIVE_ACTUAL",late_digest,"USD",later)
        pending=rt.receipts.receive(identity=sell,symbol=symbol,attempt_id=proof.attempt_id,observation=late_obs,authoritative_fill=True)
        conflicted=full_snapshot()
        with self.assertRaisesRegex(SettlementConflict,"ISOLATED_FILL_DELTA_CONFLICT"):
            rt.receipts.drain(pending)
        self.assertEqual(conflicted,full_snapshot())
        with self.engine.connect() as db:
            self.assertEqual("PENDING",one(db,g.receipts,dict(digest=pending))["state"])
            self.assertEqual(3,one(db,g.actions,dict(action_key=sell.action_key))["cumulative_filled_qty"])
        self.assertEqual(3,self.count(g.dispatch_journal));self.assertEqual([stage2],fake2.requests)
        print("US_TP1_DEDICATED_ORDINAL2_FULL_RECEIPT",dict(load=n,target=3,first_fill=1,second_fill=2,
            stage_cumulative=3,remaining=0,first_notional=str(later),second_notional=str(2*offer_price),
            stage_notional=str(later+2*offer_price),holding=1,local_stage_action="SATISFIED",
            product_stage_completed=False,first_frozen_unchanged=True,distinct_native_client_attempt=True,
            fake_sell=2,actual_orders=0,retry_fake_only=True,third_order=0,late_old_contradiction_pending=True,
            stale_source_preio_denied=True,preio_false_zero_denied=True,ack_null_aggregate_denied=True,prior_evidence_corruption_denied=True,
            pending_replay_missing_marker_denied=True,duplicate_economics_pending=True,
            after_leg_root_refresh_event_mutations_denied=8,orphan_runner_refresh_denials=2,exact_atomic_rollbacks=10,receipt_replay_unchanged=True,
            native_quote_expired_before_receipt=True,raw_source_authenticated=False,
            reserve_ms=reserve2_ms,arm_ms=arm2_ms,fake_ms=fake2_ms,receipt_ms=receipt2_ms,
            elapsed_ms=(perf_counter()-start)*1000),flush=True)
