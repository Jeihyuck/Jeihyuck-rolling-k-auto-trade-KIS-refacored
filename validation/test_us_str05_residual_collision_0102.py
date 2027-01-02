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
from us_str05_typed_decision_0102 import SelectedTerminalBuyLocalWitness,TerminalBuyLocalSeal
from us_str05_residual_collision_0102 import read_selected_residual
from tempfile import TemporaryDirectory
from tp1_common_locked_continuation import _primitive
from trader.us.utils.order_no import normalize_us_order_no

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

    def test_actual_str05_economic_signal_with_unpaid_tp1(self):
        self.profile=ThirdBoundaryProfiler()
        self.exercise(case="str05_residual")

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
        historical_rt=self.runtime
        with self.engine.begin() as db:
            local_witness=SelectedTerminalBuyLocalWitness.capture(db,historical_rt,enrollment_table=probe.table,buy_identity=ident,
                receipt_digest=rec,symbol=symbol,verify_historical_buy=verify_historical,snapshot="postbuy-holding",term=1,cash_proof=cashproof)
        terminal_observed_at=local_witness.observed_at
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
        # Actual first full completed minute captured before any first target
        # or SELL; no peak backstamp. Separate second capture follows actual
        # terminal-cancel evidence in the next completed minute.
        temp=TemporaryDirectory(prefix="str05-residual-fixture-");self.addCleanup(temp.cleanup)
        path=Path(temp.name)/"native-held.sqlite3"
        first_start=next_full_minute(terminal_observed_at)
        peak_observed=first_start+timedelta(minutes=1,seconds=1)
        self.assertGreaterEqual(peak_observed,self.now)
        self.now=peak_observed
        first_raw=held_row(self.us,first_start,mark)
        peak_cap=capture_held(self.us,symbol=symbol,now=self.now,rows=[first_raw])
        win=self.runtime._gate.window
        source_kwargs=dict(symbol=symbol,session_open=win.start,session_close=win.market_close,terminal_observed_at=terminal_observed_at)
        first_bar=verified_store(peak_cap,self.us,now=self.now,db_path=path,minimum=1,**source_kwargs)[0]
        self.assertEqual(mark,first_bar.close)
        self.now+=timedelta(seconds=1);self.prove_current_protection(holdings=hp);snap=self.protection_snaps[symbol]
        current["now"]=self.now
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
        self.now+=timedelta(seconds=1);later=(entry*D("1.041")).quantize(D(".01"))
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

        # Current completed-minute capture follows actual complete terminal
        # source; use source-realistic high covering later native fake fill
        # and old completed peak, not future high to trigger earlier signal.
        self.assertLess(native_source.observed_at,first_start+timedelta(minutes=2))
        self.now=first_start+timedelta(minutes=2,seconds=2)
        close_px=(entry*D(".999")).quantize(D(".01"))
        current_raw=held_row(self.us,first_start+timedelta(minutes=1),close_px)
        current_raw.update(open=str(mark),high=str(later+D(".01")),low=str(close_px-D(".01")))
        current_cap=capture_held(self.us,symbol=symbol,now=self.now,rows=[current_raw,first_raw])
        bar1,bar2=verified_store(current_cap,self.us,now=self.now,db_path=path,minimum=2,**source_kwargs)
        self.assertEqual((mark,close_px),(bar1.close,bar2.close))
        # Reopened current runtime, exact complete account source after the
        # new completed minute. Old runtime retained only historical witness.
        self.assertEqual("BALANCE_SOURCE_VERIFIED",(latest_bal:=rt.refresh_pb1_balance_source(read_balance=fresh_source)).source_status)
        fresh_snap=dict(latest_bal.snapshots)[symbol]
        quote3=self.native_quote(symbol,close_px,bid=close_px,ask=close_px+D(".01"))
        self.assertEqual(("QUEUED",),rt.offer_quote(quote3))
        c3=rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual(ClockSource.NATIVE_EXCHANGE,c3.item.event.clock_source)
        pos3=position|{"qty":3,"orderable_qty":3}
        runner3=runner|{"verified_high":float(max(bar1.high,bar2.high))}
        with self.engine.begin() as db:
            self.assertIsNotNone(g._locked(db,g.writer,dict(market="US",account=sell.account_id),"term"))
            self.assertIsNotNone(g._locked(db,g.custody,physical,"holding"))
            root=build_root(db);leg=build_leg(db,root);cust=build_current(db,root)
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
            book_rows=c.execute(sa.select(source_table).limit(3)).mappings().all()
            expected={(proof.attempt_id,"PARTIAL_BOOK",partial_book.raw_pages_json,partial_book.raw_pages_digest),
                (proof.attempt_id,"CANCEL_SOURCE",dump(native_source.payload()),native_source.sha256)}
            req(len(book_rows)==2 and {(x["attempt"],x["kind"],x["body"],x["digest"]) for x in book_rows}==expected,
                "complete exact native raw source fixture inventory")
            # Complete terminal source contains exactly original BUY92,
            # parent SELL93 and distinct cancel94; no additional raw rows.
            actual=verify_book(terminal_book);pp=verify_book(partial_book)
            req(actual is not None and len(actual)==3 and pp is not None and len(pp)==1
                and {r["canonical_order_no"] for r in actual}=={normalize_us_order_no(x) for x in ("92","93","94")}
                and pp[0]["canonical_order_no"]==normalize_us_order_no("93"),"complete distinct raw original order identities")
            native_buy=next(r for r in actual if r["canonical_order_no"]==normalize_us_order_no("92"))
            req(native_buy["raw"]==buy_raw and native_buy["normalization_result"]=="normalized" and native_buy["broker_operation"]=="ORDER"
                and native_buy["symbol"]==symbol and native_buy["side"]=="BUY" and native_buy["exchange"]=="NASD"
                and native_buy["us_trade_date"]==sell.trade_date.isoformat() and native_buy["status"]=="FILLED"
                and all(native_buy[x] is True for x in ("requested_qty_present","filled_qty_present","remaining_qty_present","broker_open_qty_present"))
                and (native_buy["requested_qty"],native_buy["filled_qty"],native_buy["broker_open_qty"])==(4,4,0)
                and D(native_buy["raw"]["ft_ccld_unpr3"])==D(str(native_buy["avg_price"]))==entry,
                "exact terminal BUY gross economics in actual full fake native book")
            return (build_root(c)==rr and len(legs)==1 and build_leg(c,rr)==legs[0]
                and build_current(c,rr).source_digest==cust.source_digest and prior==common_root(c)[1])
        params=dict(rt=rt,reg=reg,historical_rt=historical_rt,local_witness=local_witness,local_seal=local_witness.seal,
             sell=sell,claim=c3,holdings=hp3,position=pos3,evidence=evidence,risk=risk,runner=runner3,gate=self.proof_gate,owner=owner,
             peak=peak_cap,current=current_cap,db_path=path,snapshot=fresh_snap,term=1,basis=BASIS,
             source_table=source_table,read_root=common_root,read_leg=common_leg,read_current=common_current,
             verify_market_inventory=common_market_inventory)
        def full_snapshot():
            with self.engine.connect() as db:
                tables=list(g.metadata.tables.values())+[applications,settlement_evidence,reg.targets,reg.native_enrollment,
                    rt._inbox.events,rt._inbox.lanes,rt._inbox.symbols,rt._buy.outcomes,rt._sell.outcomes,source_table,self.buy.cash,self.buy.reserved,self.buy.cash_refreshes,self.buy.sell_cash_refreshes]
                return tuple((t.name,tuple(sorted(dump(_primitive(dict(r))) for r in db.execute(sa.select(t)).mappings().all()))) for t in tables)
        original=full_snapshot()
        def decide(**changes):
            with self.engine.begin() as db:return read_selected_residual(db,**(params|changes))
        result=decide()
        self.assertEqual(("STR05_UNPAID_SIBLING_TARGET",0,False),(result.status,result.target_qty,result.order_authorized))
        data=json.loads(result.body)
        self.assertEqual(("STR05_REVIEW_TARGET",1,"US_REVIEW_TP1_STATE_BLOCKED",3,1,2,3,0),
             tuple(data[k] for k in ("raw_economic_status","raw_economic_qty","selected_status","target","confirmed","unpaid","holding","new_str05_qty")))
        self.assertEqual((cost,3*entry,later-entry,4*mark-cost,later-entry+3*close_px-3*entry),
             tuple(D(data[k]) for k in ("gross_initial_cost","gross_remaining_cost","gross_realized_pnl","gross_peak_cycle_profit","gross_completed_profit")))
        self.assertTrue(100*D(data["gross_peak_cycle_profit"])>=3*cost and 100*D(data["gross_completed_profit"])<=cost
            and D(data["gross_fresh_profit"])==D(data["gross_completed_profit"]))
        self.assertFalse(data["original_exit_priority"]);self.assertFalse(data["original_tp_priority"]);self.assertFalse(data["stage_completed"])
        self.assertEqual(frozen.digest,data["existing_tp1_frozen_digest"])
        self.assertEqual(original,full_snapshot())
        # Genuine original higher priority continues to suppress new STR05.
        priority=decide(runner=runner3|{"trend_state":"EXIT"})
        self.assertEqual(("STR05_ORIGINAL_EXIT_PRIORITY",0,False),(priority.status,priority.target_qty,priority.order_authorized))
        self.assertEqual(original,full_snapshot())
        # All actual original source/economic adverse changes must deny
        # diagnostic target, never hide a prior incomplete stage.
        forged=json.loads(local_witness.seal.body);forged["terminal_local_observed_at"]=(terminal_observed_at-timedelta(minutes=1)).isoformat()
        f=TerminalBuyLocalSeal(dump(forged),dg(forged))
        cases=[dict(local_witness=replace(local_witness,seal=f),local_seal=f),dict(peak=current_cap),dict(snapshot="wrong-source"),
               dict(owner=replace(owner,term=owner.term+1)),dict(position=pos3|{"entry_price":float(entry+D(".01"))})]
        for change in cases:
            out=decide(**change);self.assertFalse(out.order_authorized);self.assertEqual(0,out.target_qty)
            self.assertIsNone(out.body)
        old_now=self.now
        try:
            self.now+=timedelta(seconds=6);out=decide();self.assertEqual(0,out.target_qty);self.assertIsNone(out.body)
        finally:self.now=old_now
        self.assertEqual(original,full_snapshot())
        for mutation in ("SELL_ECONOMICS","CANCEL_RAW","PENDING_RECEIPT","FIRST_TARGET_EVENT","OTHER_SOURCE","LANE_TERM","SYMBOL_ROSTER"):
            with self.engine.begin() as db:
                sp=db.begin_nested()
                try:
                    if mutation=="SELL_ECONOMICS":
                        db.execute(applications.update().where(applications.c.client_order_key==proof.client_key).values(applied_notional=later+D(".01")))
                    elif mutation=="CANCEL_RAW":
                        bad=json.loads(dump(native_source.payload()));bad["cancel_order_no"]="97"
                        db.execute(source_table.update().where(source_table.c.attempt==proof.attempt_id,source_table.c.kind=="CANCEL_SOURCE")
                            .values(body=dump(bad),digest=dg(bad)))
                    elif mutation=="PENDING_RECEIPT":
                        db.execute(g.receipts.update().where(g.receipts.c.digest==part_receipt).values(state="PENDING"))
                    elif mutation=="FIRST_TARGET_EVENT":
                        db.execute(rt._inbox.events.update().where(rt._inbox.events.c.identity==root.first_event_id).values(no_order_reason="unrelated-fixture-reason"))
                    elif mutation=="LANE_TERM":
                        db.execute(rt._inbox.lanes.update().where(rt._inbox.lanes.c.key==rt._inbox.key(self.us,Lane.PB1_PROTECTION)).values(term=2))
                    elif mutation=="SYMBOL_ROSTER":
                        db.execute(rt._inbox.symbols.delete().where(rt._inbox.symbols.c.lane_key==rt._inbox.key(self.us,Lane.PB1_PROTECTION),
                            rt._inbox.symbols.c.symbol==symbol))
                    else:
                        db.execute(source_table.insert().values(attempt="str05-orphan-fixture",kind="PARTIAL_BOOK",
                           body=partial_book.raw_pages_json,digest=partial_book.raw_pages_digest))
                    denied=read_selected_residual(db,**params)
                    self.assertEqual((0,False,None),(denied.target_qty,denied.order_authorized,denied.body),mutation)
                finally:sp.rollback()
            self.assertEqual(original,full_snapshot(),mutation)
        # Same-writer mutation after the final historical-witness callback
        # must be detected by independent final raw inventory, not stale
        # previously compared objects. Roll back the adverse fixture only.
        verify_original=SelectedTerminalBuyLocalWitness.verify
        for mutation in ("LATE_FIRST_TARGET","LATE_SOURCE","LATE_ROSTER"):
            calls=[]
            def changed(witness,db,*args,**kw):
                actual=verify_original(witness,db,*args,**kw);calls.append(mutation)
                if len(calls)==2:
                    if mutation=="LATE_FIRST_TARGET":
                        db.execute(rt._inbox.events.update().where(rt._inbox.events.c.identity==root.first_event_id).values(no_order_reason="late-unrelated-fixture"))
                    elif mutation=="LATE_SOURCE":
                        db.execute(source_table.insert().values(attempt="late-str05-orphan",kind="PARTIAL_BOOK",
                            body=partial_book.raw_pages_json,digest=partial_book.raw_pages_digest))
                    else:
                        db.execute(rt._inbox.symbols.delete().where(rt._inbox.symbols.c.lane_key==rt._inbox.key(self.us,Lane.PB1_PROTECTION),
                            rt._inbox.symbols.c.symbol==symbol))
                return actual
            with self.engine.begin() as db:
                sp=db.begin_nested()
                try:
                    with patch.object(SelectedTerminalBuyLocalWitness,"verify",changed):
                        denied=read_selected_residual(db,**params)
                    self.assertEqual([mutation,mutation],calls)
                    self.assertEqual((0,False,None),(denied.target_qty,denied.order_authorized,denied.body),mutation)
                finally:sp.rollback()
            self.assertEqual(original,full_snapshot(),mutation)
        self.assertEqual(result,decide())
        self.assertEqual(original,full_snapshot())
        self.assertEqual([proof.attempt_id],fake.requests)
        self.assertEqual(1,self.count(g.reservations));self.assertEqual(2,self.count(g.dispatch_journal));self.assertEqual(1,self.count(g.cancel_proofs))
        self.assertEqual(0,self.count(g.us_standard_tp1_second_proofs));self.assertEqual(0,self.count(g.us_standard_tp1_third_proofs))
        print("US_STR05_ACTUAL_TP1_RESIDUAL_COLLISION "+json.dumps(dict(load=n,actual_buy=4,buy_cost=str(cost),
            actual_sell=1,sell_notional=str(later),frozen_tp1=3,unpaid_tp1=2,current_holding=3,
            gross_peak_pct=str(100*D(data["gross_peak_cycle_profit"])/cost),gross_completed_pct=str(100*D(data["gross_completed_profit"])/cost),
            independent_str05_economic_target=1,actual_str05_new_target=0,status=result.status,
            higher_original_priority=priority.status,pre_sale_peak_capture=True,actual_complete_native_source=True,
            reopened_current_runtime=True,old_witness_historical_only=True,all_prior_sell_economics_verified=True,
            negative_controls=len(cases)+1+7+3,all_state_unchanged=True,stage_completed=False,actual_fake_buy=1,actual_fake_sell=1,
            str05_fake_sell=0,actual_order=0,order_authorized=False,source_authenticated=False),sort_keys=True),flush=True)
