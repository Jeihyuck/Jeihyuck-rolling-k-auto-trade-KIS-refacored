"""Actual US selected target3 partial native receipt, complete fake cancel book, baseline retry block.

Uses exact validated dedicated initial TP1 route, original BUY4/SELL3 fake
transport, original partial and terminal cancellation economics, no retry order.
"""
from contextlib import ExitStack
from copy import deepcopy
from dataclasses import replace
from datetime import timedelta,datetime
from decimal import Decimal as D
from hashlib import sha256
from time import perf_counter
from unittest.mock import patch
from dataclasses import asdict
import importlib.util,sys
from pathlib import Path
import json,os
import sqlalchemy as sa
from sqlalchemy.sql.elements import quoted_name
from trader.compact_core_v4.decision_events import ClockSource,Lane
from trader.compact_core_v4.decision_payload import _dump
from trader.us.entry_exit_contract import build_us_entry_exit_contract,verify_us_entry_exit_contract
from trader.compact_core_v4.us_tp1_policy_review import ReviewScope
from trader.compact_core_v4.us_tp1_native_buy_review import ProspectiveUSReviewPlan,build_adapter,verify_historical_adapter
from trader.compact_core_v4.us_tp1_native_target import AppliedBuyFixture,PriorFeatureFixture,derive_first_target
from trader.compact_core_v4.us_standard_tp1_native_fixture import USStandardTP1FixtureRoute,tp1_identity
from trader.compact_core_v4.cancel_recovery import IsolatedCancelRecovery,TerminalCancellationEvidence,CancellationCustodyWitness
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.balance_custody_evidence import account_source_digest,account_balance_current
from trader.settlement.core import SettlementObservation
from trader.settlement.schema import applications, evidence as settlement_evidence
from trader.compact_core_v4.settlement_inbox import _digest as receipt_digest_fn
from trader.compact_core_v4.decision_payload import encode,decode
from test_balance_poll import witness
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
from tp1_common_target_fixture_registry import FixtureDecision,key_for
from tp1_common_orderless_continuation import (StageTargetRoot,NativeCancelSourceFixture,StageAttemptTerminalAudit,
    StageActionAudit,ContinuationCustodyAudit,audit_continuation,generic_cancel_row_is_source_proof)
from tp1_common_locked_continuation import PriorTerminalRoot,read_locked_continuation,MODE,_primitive,IncompleteInventory
from us_tp1_native_cancel_fixture import (raw_order,read_fake_book,verify_book,exact_original,exact_terminal_cancel,
    dump,dg,FakeBook)

class NativeUSPartialCancelCase(PreparedLifecycle):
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

    def test_selected_target3_actual_partial_cancel_no_retry(self):
        n=int(os.environ["CC_V4_TP1_LOAD"]);start=perf_counter()
        self.position_qty=4;self.prepare(n)
        self.inputs["qty"]=4;self.policy=self.policy|{"original_qty":4}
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
        self.assertIsNotNone(decision);self.assertEqual(("SELECTIVE75",3),(decision["classification"],decision["target_qty"]))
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
                  mode="ISOLATED_VALIDATION_FAKE_TRANSPORT_ONLY")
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
        def build_root(c,*,source=None,return_buy=False):
            if source is None:
                en,buy=reg._native_projection(c,stagekey);row=one(c,reg.targets,stagekey)
                req(en is not None and buy is not None and buy.order_authorized is False and row is not None,"target enrollment")
                retained=reg._verified_target(c,row,stagekey,en)
            else:
                retained,buy=reg._us_projected_retained_target(c,stagekey,source)
                req(buy is not None and buy.order_authorized is False,"exact projected native BUY")
            req(retained is not None and retained.digest==frozen.digest and retained.order_authorized is False,"first target")
            d=json.loads(retained.body);binding2=json.loads(buy.binding_json)
            req(buy.verified_applied_qty==4 and buy.verified_applied_notional==cost and binding2["legacy_sha"]==base["sha256"],"terminal original BUY")
            root=StageTargetRoot(sell,symbol,retained.body,retained.digest,binding2["candidate_sha"],base["sha256"],kind,
                   buy.enrollment_digest,buy.receipt_digest,d["target_qty"],d["holding"],d["event_id"],d["event_digest"],
                   datetime.fromisoformat(d["observed_at"]))
            req(root.valid(),"common root")
            return (root,buy) if return_buy else root
        def build_leg(c,root):
            a=one(c,g.actions,dict(action_key=sell.action_key));t=one(c,g.attempts,dict(attempt_id=proof.attempt_id))
            r=one(c,g.reservations,dict(attempt_id=proof.attempt_id));p=one(c,g.us_standard_tp1_proofs,dict(attempt_id=proof.attempt_id))
            j=one(c,g.dispatch_journal,dict(attempt_id=proof.attempt_id));ackrow=one(c,g.ack_bindings,dict(attempt_id=proof.attempt_id))
            rr=one(c,g.receipts,dict(digest=part_receipt));cr=one(c,g.cancel_proofs,dict(attempt_id=proof.attempt_id))
            req(all(x is not None for x in (a,t,r,p,j,ackrow,rr,cr)),"all original rows")
            req(a["target_qty"]==3 and a["cumulative_filled_qty"]==1 and a["remaining_target_qty"]==2
                and a["active_attempt_id"] is None and a["action_state"]=="PARTIALLY_SATISFIED"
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
            self.assertEqual(["float_IEEE_exact",(0.1).hex()],_primitive(0.1))
            self.assertNotEqual(_primitive(0.1),_primitive(D("0.1")))
            self.assertNotEqual(_primitive(0.1),_primitive(["float_IEEE_exact",(0.1).hex()]))
            self.assertNotEqual(_primitive(-0.0),_primitive(0.0))
            self.assertEqual(_primitive({quoted_name("client_key",True):"fixture"}),_primitive({"client_key":"fixture"}))
            with self.assertRaises(IncompleteInventory):_primitive({1:"not a SQL label"})
            with self.assertRaises(IncompleteInventory):_primitive(float("nan"))
            with self.assertRaises(IncompleteInventory):_primitive(float("inf"))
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
                    and build_current(c,rr)==cust and prior==common_root(c)[1])
            from tp1_common_us_read_projection import USNativeReadProjection
            from tp1_common_us_statement_template import USNativeStatementTemplate
            from tp1_native_buy_enrollment_probe import key as native_enrollment_key
            import tp1_common_us_read_projection as source_module
            from tp1_common_locked_continuation import raw_allocation_mode
            from tp1_common_canonical_alloc_controls_0102 import check_exact_canonical_allocation
            canonical_controls=check_exact_canonical_allocation(self)
            use_template=[True];fast_mode=[False];active_template=[None];template_builds=[0]
            def new_template(c):
                template_builds[0]+=1
                return USNativeStatementTemplate.build(c,runtime=rt,enrollment_table=reg.native_enrollment,target_table=reg.targets)
            def source_args():
                return dict(runtime=rt,enrollment_table=reg.native_enrollment,
                    enrollment_key=native_enrollment_key(reg.buy_identity),identity=reg.buy_identity,
                    symbol=reg.buy_symbol,receipt_digest=reg.original_receipt_digest,target_table=reg.targets,target_key=stagekey)
            def source_reader(c):
                template=(active_template[0] or new_template(c)) if use_template[0] else None
                return USNativeReadProjection(c,**source_args(),_template=template)
            def project_mode(mode,fast,call):
                prior=(use_template[0],fast_mode[0]);use_template[0]=mode;fast_mode[0]=fast
                try:return call()
                finally:use_template[0],fast_mode[0]=prior
            def run_locked(c,**kw):
                # Explicit one template per complete locked invocation, no
                # persistence across callbacks from another writer transaction.
                if active_template[0] is not None:raise AssertionError("overlapping fixture template scope")
                if use_template[0] and kw.get("read_root") is common_root_projected:active_template[0]=new_template(c)
                try:
                    with raw_allocation_mode(fast_mode[0]):return read_locked_continuation(c,**kw)
                finally:active_template[0]=None
            def root_snapshot(c):
                source=source_reader(c);rr,b=build_root(c,source=source,return_buy=True)
                p=PriorTerminalRoot(b.context.identity,b.context.attempt_id,b.context.client_key,"BUY",
                    b.verified_applied_qty,b.verified_applied_notional,b.receipt_digest,b.enrollment_digest)
                src=dg(dict(original_target=rr.target_digest,buy_enrollment=b.enrollment_digest,
                    original_receipt=b.receipt_digest,market_stage_proof=proof.digest))
                return (rr,(p,),src),source
            def common_root_projected(c):
                value,source=root_snapshot(c)
                req(source.revalidate(),"fresh exact native snapshot after market verifier")
                return value
            def common_market_inventory_projected(c,rr,prior,inventory,legs,*,_current_reader=build_current):
                book_rows=c.execute(sa.select(source_table).limit(3)).mappings().all()
                expected={(proof.attempt_id,"PARTIAL_BOOK",partial_book.raw_pages_json,partial_book.raw_pages_digest),
                    (proof.attempt_id,"CANCEL_SOURCE",dump(native_source.payload()),native_source.sha256)}
                req(len(book_rows)==2 and {(x["attempt"],x["kind"],x["body"],x["digest"]) for x in book_rows}==expected,
                    "complete exact native raw source fixture inventory")
                result,source=root_snapshot(c)
                # Preserve independent LEG/CURRENT proof checks and ensure
                # the immutable original BUY source remains exact AFTER them.
                valid=(result[0]==rr and result[1]==prior and len(legs)==1
                    and build_leg(c,rr)==legs[0] and _current_reader(c,rr)==cust)
                return valid and source.revalidate()
            old_kw=dict(runtime=rt,identity=sell,symbol=symbol,writer_term=1,snapshot_id=fresh_snap,
                market_proof_table=g.us_standard_tp1_proofs,market_source_tables=(source_table,),
                market_root_tables=(reg.native_enrollment,reg.targets),read_root=common_root,read_leg=common_leg,
                read_current=common_current,verify_market_inventory=common_market_inventory,mode=MODE)
            new_kw=old_kw|dict(read_root=common_root_projected,verify_market_inventory=common_market_inventory_projected)
            exact_controls=[];locked_results={}
            variants=(("ORIGINAL",old_kw,False,False),("PROJECTED_REBUILD",new_kw,False,False),
                ("TEMPLATE_ONLY",new_kw,True,False),("CANONICAL_ONLY",new_kw,False,True),("COMBINED_UNION",new_kw,True,True))
            for variant,kw,templated,fast in variants:
                use_template[0]=templated;fast_mode[0]=fast
                if variant=="TEMPLATE_ONLY":
                    # One-load localized diagnostic only. Constructor and
                    # direct root callback exceptions must be visible here;
                    # preserve normal fail-closed wrapper behavior.
                    diagnostic_source=source_reader(db)
                    self.assertTrue(diagnostic_source.cardinality_valid)
                    import tp1_common_typed_contract_bridge as bridge_module
                    original_check=bridge_module.check
                    def trace_check(ok,reason):
                        if not ok:print("US_SNAPSHOT_DIRECT_PREDICATE_DENIED",reason,flush=True)
                        return original_check(ok,reason)
                    with patch.object(bridge_module,"check",side_effect=trace_check):
                        direct=read_typed_enrollment(db,runtime=rt,enrollment_table=reg.native_enrollment,
                            identity=reg.buy_identity,symbol=reg.buy_symbol,receipt_digest=reg.original_receipt_digest,
                            verify_historical_adapter=reg.verify_historical_buy,_us_projection=diagnostic_source)
                        self.assertEqual("TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY",direct.status,"projected direct native source")
                        diagnostic_root,source=root_snapshot(db)
                        self.assertEqual(common_root(db),diagnostic_root)
                        self.assertTrue(source.revalidate(),"explicit independent source snapshot")
                    print("US_SNAPSHOT_DIRECT_ROOT_VERIFIED",flush=True)
                start_locked=perf_counter()
                locked=run_locked(db,**kw)
                locked_ms=(perf_counter()-start_locked)*1000
                self.assertEqual("REMAINDER_AUDIT_ONLY",locked.status)
                self.assertEqual(audit_result,locked.continuation)
                self.assertFalse(locked.order_authorized);self.assertFalse(locked.stage_completed)
                self.assertEqual(64,len(locked.inventory_digest))
                # Typed incomplete-source gates (not generic caller success).
                cases=[
                    ("ROOT_SOURCE_UNPROVEN",kw|{"read_root":lambda c:(root,(),"f"*64)}),
                    ("NATIVE_TERMINAL_LEG_SOURCE_UNPROVEN",kw|{"read_leg":lambda *x:None}),
                    ("NATIVE_SOURCE_INVENTORY_UNPROVEN",kw|{"verify_market_inventory":lambda *x:False}),
                    ("CURRENT_WRITER_CUSTODY_UNPROVEN",kw|{"snapshot_id":"not-current"})]
                for status,options2 in cases:
                    denied=run_locked(db,**options2)
                    self.assertEqual(status,denied.status);self.assertFalse(denied.order_authorized)
                # Unlike the earlier known selected-anchor fixture controls, this
                # independent generic closed-world audit rejects an unscoped
                # orphan row without any known action/attempt/client/physical key.
                with db.begin_nested() as sp:
                    jcopy=dict(one(db,g.dispatch_journal,dict(attempt_id=proof.attempt_id)))
                    db.execute(g.dispatch_journal.insert().values(**(jcopy|{"attempt_id":"unscoped-common-orphan",
                        "action_key":"e"*64,"token_digest":"f"*64})))
                    denied=run_locked(db,**kw)
                    self.assertEqual("ORPHAN_OR_MISSING_"+g.dispatch_journal.name.upper(),denied.status)
                    self.assertFalse(denied.order_authorized);sp.rollback()
                with db.begin_nested() as sp:
                    rcopy=dict(one(db,g.receipts,dict(digest=part_receipt)))
                    db.execute(g.receipts.insert().values(**(rcopy|{"digest":"e"*64,"attempt_id":"unscoped-common-receipt","symbol":"OTHER"})))
                    denied=run_locked(db,**kw)
                    self.assertEqual("ORPHAN_OR_UNRESOLVED_RECEIPT",denied.status);sp.rollback()
                # Original selected evidence price/qty storage is checked exactly
                # rather than only the expected latest application projection.
                with db.begin_nested() as sp:
                    db.execute(settlement_evidence.update().where(settlement_evidence.c.client_order_key==proof.client_key).values(execution_qty=999))
                    denied=run_locked(db,**kw)
                    self.assertEqual("EXACT_ECONOMIC_EVIDENCE_UNPROVEN",denied.status);sp.rollback()
                # Fresh action reread after current market source callback:
                # synthetic out-of-band mutation in this savepoint, not product.
                calls2=[0]
                def change_after_current(c,rr,inventory):
                    value=build_current(c,rr);calls2[0]+=1
                    if calls2[0]==2:
                        c.execute(g.actions.update().where(g.actions.c.action_key==sell.action_key).values(remaining_target_qty=1))
                    return value
                with db.begin_nested() as sp:
                    denied=run_locked(db,**(kw|{"read_current":change_after_current}))
                    self.assertEqual(2,calls2[0]);self.assertEqual("CURRENT_CUSTODY_OR_DEBT_UNPROVEN",denied.status)
                    self.assertFalse(denied.order_authorized);sp.rollback()
                # Actual current callback can return the old exact value while
                # changing retained raw source/account poll behind it. The final
                # independent no-callback fingerprint must deny both.
                def after_poll(c,rr,inventory):
                    value=build_current(c,rr);calls3[0]+=1
                    if calls3[0]==2:
                        c.execute(g.balance_poll_state.update().where(g._where(g.balance_poll_state,dict(market="US",account=sell.account_id)))
                            .values(verified_token="changed-after-current",failures=1))
                    return value
                calls3=[0]
                with db.begin_nested() as sp:
                    denied=run_locked(db,**(kw|{"read_current":after_poll}))
                    self.assertEqual(2,calls3[0]);self.assertEqual("CURRENT_CUSTODY_OR_DEBT_UNPROVEN",denied.status)
                    self.assertFalse(denied.order_authorized);sp.rollback()
                def after_raw(c,rr,inventory):
                    value=build_current(c,rr);calls4[0]+=1
                    if calls4[0]==2:
                        forged=native_source.payload()|{"query_id":"changed-after-current"}
                        c.execute(source_table.update().where(source_table.c.attempt==proof.attempt_id,
                            source_table.c.kind=="CANCEL_SOURCE").values(body=dump(forged),digest=dg(forged)))
                    return value
                calls4=[0]
                with db.begin_nested() as sp:
                    denied=run_locked(db,**(kw|{"read_current":after_raw}))
                    self.assertEqual(2,calls4[0]);self.assertEqual("CURRENT_CUSTODY_OR_DEBT_UNPROVEN",denied.status)
                    self.assertFalse(denied.order_authorized);sp.rollback()
                # The same final no-callback compare must protect the original
                # candidate target, typed BUY commitment and terminal cash refresh.
                def mutate_root_after_current(table,field):
                    calls_local=[0]
                    def source(c,rr,inventory):
                        value=build_current(c,rr);calls_local[0]+=1
                        if calls_local[0]==2:
                            original=c.execute(sa.select(table)).mappings().one();obj=json.loads(original["body"])
                            obj[field]="coherently-rehashed-after-current"
                            canonical=dump(obj)
                            c.execute(table.update().values(body=canonical,digest=dg(obj)))
                        return value
                    with db.begin_nested() as sp:
                        denied=run_locked(db,**(kw|{"read_current":source}))
                        self.assertEqual(2,calls_local[0]);self.assertEqual("CURRENT_CUSTODY_OR_DEBT_UNPROVEN",denied.status)
                        self.assertFalse(denied.order_authorized);sp.rollback()
                mutate_root_after_current(reg.targets,"decision_price")
                mutate_root_after_current(reg.native_enrollment,"native_evidence")
                calls5=[0]
                def after_refresh(c,rr,inventory):
                    value=build_current(c,rr);calls5[0]+=1
                    if calls5[0]==2:c.execute(self.buy.cash_refreshes.delete().where(self.buy.cash_refreshes.c.attempt_id=="a"))
                    return value
                with db.begin_nested() as sp:
                    denied=run_locked(db,**(kw|{"read_current":after_refresh}))
                    self.assertEqual(2,calls5[0]);self.assertEqual("CURRENT_CUSTODY_OR_DEBT_UNPROVEN",denied.status)
                    self.assertFalse(denied.order_authorized);sp.rollback()
                # Independent OUTER current callback occurs after market
                # inventory's own revalidation. First TP1 decision event
                # (actual NO_ORDER) is separate from later order event.
                distinct_first=json.loads(frozen.body)["event_id"]
                self.assertNotEqual(distinct_first,json.loads(proof.body)["event_id"])
                self.assertEqual("NO_ORDER",one(db,rt._inbox.events,dict(identity=distinct_first))["state"])
                calls6=[0]
                def after_outer_first_event(c,rr,inventory):
                    value=build_current(c,rr);calls6[0]+=1
                    if calls6[0]==2:
                        self.assertEqual(1,c.execute(rt._inbox.events.update().where(
                            rt._inbox.events.c.identity==distinct_first).values(digest="d"*64)).rowcount)
                    return value
                with db.begin_nested() as sp:
                    denied=run_locked(db,**(kw|{"read_current":after_outer_first_event}))
                    self.assertEqual(2,calls6[0]);self.assertEqual("CURRENT_CUSTODY_OR_DEBT_UNPROVEN",denied.status)
                    self.assertFalse(denied.order_authorized);sp.rollback()
                restored=run_locked(db,**kw)
                self.assertEqual(locked,restored)
                exact_controls.append(variant);locked_results[variant]=locked
                print("COMMON_LOCKED_CONTINUATION_ACTUAL_US",dict(load=n,variant=variant,stage_roots=2,selected_attempts=1,remaining=2,
                    diagnostic_qty=locked.continuation.diagnostic_qty,source_inventory_digest=locked.inventory_digest,
                    typed_incomplete_sources=4,unscoped_orphan_controls=2,exact_evidence_corruption_denied=True,
                    fresh_action_change_denied=True,after_current_poll_change_denied=True,after_current_raw_rehash_denied=True,
                    after_current_target_and_enrollment_rehash_denied=True,after_current_cash_refresh_removal_denied=True,after_outer_first_target_event_denied=True,
                    restored=True,order_authorized=False,stage_completed=False,
                    local_audit_ms=locked_ms,raw_source_authenticated=False),flush=True)
            self.assertEqual([x[0] for x in variants],exact_controls)
            self.assertTrue(all(x==locked_results["ORIGINAL"] for x in locked_results.values()))
            use_template[0]=True;fast_mode[0]=False
            self.assertEqual(run_locked(db,**old_kw),run_locked(db,**new_kw))
            # Per-source projection parity in actual retained US BUY (not a
            # new native book or authority); exact independent old predicate.
            args=dict(runtime=rt,enrollment_table=reg.native_enrollment,identity=reg.buy_identity,
                symbol=reg.buy_symbol,receipt_digest=reg.original_receipt_digest)
            original_verifier=reg.verify_historical_buy
            def native_read(projected=False,verifier=original_verifier):
                return read_typed_enrollment(db,**args,verify_historical_adapter=verifier,
                    _us_projection=source_reader(db) if projected else None)
            expected_buy=native_read();good="TYPED_TERMINAL_BUY_COMMITMENT_AUDIT_ONLY"
            bad="TYPED_ENROLLMENT_OR_ORIGINAL_BUY_UNPROVEN"
            self.assertEqual(good,expected_buy.status);self.assertEqual(expected_buy,native_read(True))
            # Exact same template must bind FRESH parameters/rows on every
            # execution. A wrong key or missing first target cannot inherit
            # the previous successful row; all old canonical fingerprints equal.
            tp=new_template(db);args0=source_args()
            exact_project=USNativeReadProjection(db,**args0)
            exact_templated=USNativeReadProjection(db,**args0,_template=tp)
            self.assertEqual(exact_project.fingerprint,exact_templated.fingerprint)
            for changed in (dict(receipt_digest="f"*64),dict(target_key=stagekey|{"cycle":"wrong-target-cycle"}),
                            dict(enrollment_key=args0["enrollment_key"]|{"cycle":"wrong-enrollment-cycle"})):
                old_source=USNativeReadProjection(db,**(args0|changed))
                fresh_source=USNativeReadProjection(db,**(args0|changed),_template=tp)
                self.assertEqual(old_source.fingerprint,fresh_source.fingerprint,changed)
                self.assertNotEqual(exact_templated.fingerprint,fresh_source.fingerprint)
            self.assertEqual(exact_templated.fingerprint,USNativeReadProjection(db,**args0,_template=tp).fingerprint)
            with db.begin_nested() as sp:
                with self.assertRaises(ValueError):
                    USNativeReadProjection(db,**args0,_template=tp)
                sp.rollback()
            with self.engine.connect() as other:
                with self.assertRaises(ValueError):
                    tp.validate(other,runtime=rt,enrollment_table=reg.native_enrollment,target_table=reg.targets)
            with self.assertRaises(ValueError):
                tp.validate(db,runtime=rt,enrollment_table=reg.targets,target_table=reg.targets)
            # Legacy and new exact alias predicate for multiple fresh seed
            # presentations, including no-numeric, zero, max width and rejected
            # Unicode. No corrupted receipt is treated as economic authority.
            with db.begin_nested() as sp:
                alias_template=new_template(db)
                original_raw=deepcopy(one(db,g.receipts,dict(digest=reg.original_receipt_digest))["body"])
                for raw_number in ("92","00092","0000","12345678901234567890","opaque-fixture","１２３",None):
                    body=deepcopy(original_raw);body["observation"]["broker_order_no"]=raw_number
                    self.assertEqual(1,db.execute(g.receipts.update().where(g.receipts.c.digest==reg.original_receipt_digest)
                        .values(body=body)).rowcount)
                    left=USNativeReadProjection(db,**args0)
                    right=USNativeReadProjection(db,**args0,_template=alias_template)
                    self.assertEqual(left.fingerprint,right.fingerprint,raw_number)
                    self.assertEqual(left.alias_conflict,right.alias_conflict)
                sp.rollback()
            self.assertEqual(expected_buy,native_read(True))

            aid=expected_buy.context.attempt_id
            br=rt._cash_gate.reserved;outcome=rt._buy.outcomes;acktable=g.ack_bindings
            approw=db.execute(sa.select(applications).where(applications.c.client_order_key==expected_buy.context.client_key)).mappings().one()
            ek=approw["settlement_key"];eid=approw["last_evidence_id"]
            buyout=one(db,outcome,dict(attempt_id=aid))
            def update(table,key,**values):
                self.assertEqual(1,db.execute(table.update().where(g._where(table,key)).values(**values)).rowcount)
            def delete(table,key):
                self.assertEqual(1,db.execute(table.delete().where(g._where(table,key))).rowcount)
            def copyrow(table,key,**values):
                db.execute(table.insert().values(**(dict(one(db,table,key))|values)))
            controls=[
                ("missing_enrollment","TYPED_ENROLLMENT_ABSENT",lambda:delete(reg.native_enrollment,dict(attempt_id=aid))),
                ("missing_outcome",bad,lambda:delete(outcome,dict(attempt_id=aid))),
                ("missing_event",bad,lambda:delete(rt._inbox.events,dict(identity=buyout["identity"]))),
                ("missing_reservation",bad,lambda:delete(br,dict(attempt_id=aid))),
                ("missing_ack",bad,lambda:delete(acktable,dict(attempt_id=aid))),
                ("missing_journal",bad,lambda:delete(g.dispatch_journal,dict(attempt_id=aid))),
                ("missing_receipt",bad,lambda:delete(g.receipts,dict(digest=reg.original_receipt_digest))),
                ("malformed_receipt_seed",bad,lambda:update(g.receipts,dict(digest=reg.original_receipt_digest),body={"observation":[]})),
                ("missing_application",bad,lambda:delete(applications,dict(settlement_key=ek))),
                ("missing_evidence",bad,lambda:delete(settlement_evidence,dict(evidence_id=eid))),
                ("missing_cash_refresh",bad,lambda:delete(rt._cash_gate.cash_refreshes,dict(attempt_id=aid))),
                ("changed_outcome_price",bad,lambda:update(outcome,dict(attempt_id=aid),price_micros=buyout["price_micros"]+1)),
                ("changed_amount",bad,lambda:update(applications,dict(settlement_key=ek),applied_notional=cost+D(1))),
                ("changed_ack",bad,lambda:update(acktable,dict(attempt_id=aid),client_key="wrong-client")),
                ("extra_numeric_alias_peer",bad,lambda:copyrow(acktable,dict(attempt_id=aid),attempt_id="projection-alias-peer",broker_order_no="00092")),
                ("other_attempt",bad,lambda:copyrow(g.attempts,dict(attempt_id=aid),attempt_id="projected-other-attempt",attempt_no=2,client_order_key="other")),
                ("other_pending",bad,lambda:copyrow(g.receipts,dict(digest=reg.original_receipt_digest),digest="f"*64,state="PENDING")),
                ("other_cancel",bad,lambda:db.execute(g.cancel_proofs.insert().values(attempt_id=aid,market="US",
                    account=ident.account_id,trade_date=ident.trade_date,exchange="NASD",cancel_order_no="97",proof_digest="f"*64,filled=1,cancelled=3))),
            ]
            labels=[]
            for label,status,mutate in controls:
                with db.begin_nested() as sp:
                    mutate();left=native_read();right=native_read(True)
                    self.assertEqual((status,left),(right.status,right),label)
                    self.assertFalse(right.order_authorized);sp.rollback()
                self.assertEqual(expected_buy,native_read());self.assertEqual(expected_buy,native_read(True));labels.append(label)
            # Exact original BUY outcome has unique attempt_id; physical
            # duplicate fanout is impossible under its actual constraints.
            # Also prove projected reader rejects any future duplicate rows.
            with db.begin_nested() as sp:
                with self.assertRaises(sa.exc.IntegrityError):
                    copyrow(outcome,dict(attempt_id=aid),identity="f"*64)
                sp.rollback()
            raw_rows=USNativeReadProjection._rows
            def duplicate_result(c,q,params=None):
                rows=raw_rows(c,q,params=params)
                self.assertEqual(1,len(rows));return list(rows)+list(rows)
            with patch.object(USNativeReadProjection,"_rows",side_effect=duplicate_result):
                self.assertEqual(bad,native_read(True).status)
            self.assertEqual(expected_buy,native_read());self.assertEqual(expected_buy,native_read(True))
            # Untrusted receipt-key seed drift: perturb only its first use.
            native_seed=source_module._seed;seed_calls=[0]
            def altered_seed(obs0):
                val=native_seed(obs0);seed_calls[0]+=1
                return ("d"*64,"e"*64,val[2]) if seed_calls[0]==1 else val
            with patch.object(source_module,"_seed",side_effect=altered_seed):
                self.assertEqual(bad,native_read(True).status)
            self.assertGreaterEqual(seed_calls[0],2)
            self.assertEqual(expected_buy,native_read(True))
            # Callback changes opaque refresh proof without invalidating old
            # shape checks; anchored second raw snapshot must deny even if
            # historical market verifier returned genuine success.
            market_calls=[0]
            def mutate_after_verified(binding,*,ctx):
                ok=original_verifier(binding,ctx=ctx);market_calls[0]+=1
                update(rt._cash_gate.cash_refreshes,dict(attempt_id=aid),proof_digest="f"*64)
                return ok
            with db.begin_nested() as sp:
                with patch.object(reg,"verify_historical_buy",side_effect=mutate_after_verified):
                    denied=run_locked(db,**new_kw)
                    self.assertNotEqual("REMAINDER_AUDIT_ONLY",denied.status);self.assertFalse(denied.order_authorized)
                self.assertEqual(1,market_calls[0]);sp.rollback()
            self.assertEqual(expected_buy,native_read(True))
            # First target decision event differs from later stage SELL
            # event and is not in the outer linked outcome projection.
            # Last market current callback can mutate it after root verification;
            # projected independent final snapshot must include it.
            first_target_id=json.loads(frozen.body)["event_id"]
            self.assertNotEqual(first_target_id,json.loads(proof.body)["event_id"])
            market_inventory_calls=[0];current_mutations=[0]
            def after_first_target(c,rr):
                value=build_current(c,rr);current_mutations[0]+=1
                self.assertEqual(1,c.execute(rt._inbox.events.update().where(
                    rt._inbox.events.c.identity==first_target_id).values(digest="d"*64)).rowcount)
                return value
            def final_market(c,rr,prior,inventory,legs):
                market_inventory_calls[0]+=1
                return common_market_inventory_projected(c,rr,prior,inventory,legs,
                    _current_reader=after_first_target if market_inventory_calls[0]==2 else build_current)
            with db.begin_nested() as sp:
                denied=run_locked(db,**(new_kw|dict(verify_market_inventory=final_market)))
                self.assertEqual("CURRENT_CUSTODY_OR_DEBT_UNPROVEN",denied.status)
                self.assertEqual((2,1),(market_inventory_calls[0],current_mutations[0]));self.assertFalse(denied.order_authorized)
                sp.rollback()
            self.assertEqual(run_locked(db,**old_kw),run_locked(db,**new_kw))
            # Actual PG READ COMMITTED split snapshot demonstration. Original
            # writer/custody remain locked, separate fixture corruption writes
            # only two unlocked historical tables. No valid instant during
            # switch: root valid/amount invalid -> root invalid/amount valid.
            self.assertEqual("READ COMMITTED",db.get_isolation_level())
            def switch(price,notional):
                with self.engine.begin() as external:
                    external.exec_driver_sql("SET LOCAL lock_timeout = '2s'")
                    self.assertEqual(1,external.execute(outcome.update().where(outcome.c.attempt_id==aid).values(price_micros=price)).rowcount)
                    self.assertEqual(1,external.execute(applications.update().where(applications.c.settlement_key==ek).values(applied_notional=notional)).rowcount)
            price=buyout["price_micros"]
            def split_after_root(binding,*,ctx):
                ok=original_verifier(binding,ctx=ctx)
                switch(price+1,cost)
                return ok
            try:
                switch(price,cost+D(1));self.assertEqual(bad,native_read().status)
                self.assertEqual(expected_buy,native_read(verifier=split_after_root))
                self.assertEqual(bad,native_read().status)
            finally:switch(price,cost)
            try:
                switch(price,cost+D(1));self.assertEqual(bad,native_read(True).status)
                self.assertEqual(bad,native_read(True,verifier=split_after_root).status)
                self.assertEqual(bad,native_read(True).status)
            finally:switch(price,cost)
            self.assertEqual(expected_buy,native_read());self.assertEqual(expected_buy,native_read(True))
            exact_result=run_locked(db,**old_kw)
            self.assertEqual(exact_result,run_locked(db,**new_kw))
            print("COMMON_US_TYPED_SINGLE_SNAPSHOT_PARITY",dict(load=n,controls=labels,restored=len(labels),seed_drift=True,
                duplicate_physical_outcome_constraint_and_projected_fanout_denied=True,after_market_callback_mutation_denied=True,first_target_NO_ORDER_event_mutation_denied=True,old_split_wrong_audit=True,new_same_snapshot_denied=True,
                no_authority=True,original_callbacks_preserved=True),flush=True)
            from tp1_locked_projection_benchmark_0102 import compare_exact_locked_reads
            # Same private callback-copy mutation control in baseline and
            # combined candidate. No shared raw DB rows or authority.
            for templated,fast in ((False,False),(True,True)):
                calls=[]
                def mutate_link_copy(c,r,linked,prefix):
                    got=common_leg(c,r,linked,prefix);calls.append("LEG")
                    linked.attempt["requested_qty"]=999;return got
                def mutate_current_copy(c,r,inventory):
                    got=common_current(c,r,inventory);calls.append("CURRENT")
                    inventory.linked[0].action["target_qty"]=999
                    inventory.market_sources[0][1][0]["body"]="mutated-private-view"
                    return got
                def mutate_market_copy(c,r,prior,inventory,ll):
                    got=common_market_inventory_projected(c,r,prior,inventory,ll);calls.append("MARKET")
                    inventory.applications[0]["applied_qty"]=999
                    return got
                copied=project_mode(templated,fast,lambda:run_locked(db,**(new_kw|dict(read_leg=mutate_link_copy,
                    read_current=mutate_current_copy,verify_market_inventory=mutate_market_copy))))
                self.assertEqual(exact_result,copied)
                self.assertEqual((2,2,2),(calls.count("LEG"),calls.count("CURRENT"),calls.count("MARKET")))
            projected_old=lambda:project_mode(False,False,lambda:run_locked(db,**new_kw))
            projected_template=lambda:project_mode(True,True,lambda:run_locked(db,**new_kw))
            self.assertEqual(exact_result,projected_old());self.assertEqual(exact_result,projected_template())
            # Predeclared comparison only: projected query rebuild with old
            # canonical/copies vs combined template + exact canonical/copy.
            # Earlier component results retained, not replaced.
            summary=compare_exact_locked_reads(db,projected_old,projected_template,lambda v:self.assertEqual(exact_result,v))
            print("COMMON_US_TYPED_PROJECTION_BENCHMARK",dict(load=n,comparison="PROJECTED_REBUILD_VS_TEMPLATE_CANONICAL_UNION",**summary),flush=True)
            # Separate allocation instrument; preserve original uninstrumented
            # benchmark and exact all old corruption controls unchanged.
            from tp1_common_allocation_profile_0102 import profile_exact_allocations
            allocations=profile_exact_allocations(projected_old,projected_template,lambda v:self.assertEqual(exact_result,v))
            print("COMMON_US_TYPED_ALLOCATION_PROFILE",dict(load=n,comparison="PROJECTED_REBUILD_VS_TEMPLATE_CANONICAL_UNION",**allocations),flush=True)
            counts=allocations["deterministic_path_counts"];co=counts["ORIGINAL"];cn=counts["PROJECTED"]
            self.assertEqual((450,18),(co["extract_per_field_deepcopy_calls"],cn["extract_per_field_deepcopy_calls"]))
            self.assertEqual((432,432),(co["extract_exact_immutable_leaf_calls"],cn["extract_exact_immutable_leaf_calls"]))
            self.assertEqual((450,450),(co["extract_returned_columns"],cn["extract_returned_columns"]))
            self.assertEqual(54,co["pure_dump_calls"]-cn["pure_dump_calls"])
            for k in ("primitive_calls","row_digest_calls","row_digest_input_rows","outer_dump_calls",
                    "outer_deepcopy_input_LinkedAttempt","outer_deepcopy_input_BoundedLinkedInventory","bridge_deepcopy_top_calls"):
                self.assertEqual(co[k],cn[k],k)
            self.assertEqual(summary["summary"]["ORIGINAL"]["select_count"],summary["summary"]["PROJECTED"]["select_count"])
            print("COMMON_US_TEMPLATE_CANONICAL_UNION",dict(load=n,controls=canonical_controls,
                all_five_mode_exact=True,actual_field_copy_calls=[450,18],duplicate_serializations_removed=54,
                same_callback_copies=True,callback_copy_mutation_isolated=True,exact_source_and_fingerprint=True,
                same_select_count=True,order_authorized=False),flush=True)
            from tp1_common_template_gc_profile_0102 import compare_gc_observation
            gc_profile=compare_gc_observation(projected_old,projected_template,lambda v:self.assertEqual(exact_result,v))
            builds_before=template_builds[0];full_queries=[]
            original_rows=USNativeReadProjection._rows
            def record_full(c,q,params=None):
                full_queries.append(params is not None)
                return original_rows(c,q,params=params)
            with patch.object(USNativeReadProjection,"_rows",side_effect=record_full):
                self.assertEqual(exact_result,projected_template())
            self.assertEqual(1,template_builds[0]-builds_before)
            self.assertGreater(len(full_queries),1);self.assertTrue(all(full_queries))
            print("COMMON_US_TEMPLATE_FRESH_SQL_AND_GC",dict(load=n,comparison="PROJECTED_REBUILD_VS_TEMPLATE_CANONICAL_UNION",one_template_per_invocation=True,
                fresh_projection_selects=len(full_queries),original_all_source_controls=True,parameter_seed_controls=10,
                transaction_and_table_controls=3,**gc_profile),flush=True)
        # Neither current dedicated first-claim route nor exact old generic
        # lower reserve can authorize continuation. The latter is diagnostic
        # only: direct original method on the same isolated schema, no arm.
        route=USStandardTP1FixtureRoute(rt,registry=reg,gate=self.proof_gate,owner=owner,basis=BASIS,
                  mode="ISOLATED_VALIDATION_FAKE_TRANSPORT_ONLY")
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
