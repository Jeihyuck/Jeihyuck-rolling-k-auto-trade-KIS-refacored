"""Isolated actual original prepared-native US entry callback; no actual orders."""
from dataclasses import replace
from hashlib import sha256
from time import perf_counter
from unittest.mock import patch
import json,os
from trader.compact_core_v4 import buy_decision_handoff
from trader.compact_core_v4.decision_events import ClockSource,Lane
from trader.compact_core_v4.decision_payload import _dump
from trader.us.entry_exit_contract import build_us_entry_exit_contract,verify_us_entry_exit_contract
from trader.compact_core_v4.us_tp1_policy_review import ReviewScope,ReviewContract,verify_review
from trader.compact_core_v4.us_tp1_native_buy_review import ProspectiveUSReviewPlan,build_adapter,verify_adapter
from tests.compact_core_v4_db.test_us_prepared_lifecycle import PreparedLifecycle

class ProspectiveNativeUS(PreparedLifecycle):
    def test_actual_native_buy_callback_and_restart_historical_scope(self):
        self.prepare(int(os.environ["CC_V4_TP1_LOAD"]));self.prove_current_protection()
        self.assertEqual(ClockSource.NATIVE_EXCHANGE,self.inputs["quote"].event.clock_source)
        self.assertEqual(("QUEUED",),self.runtime.offer_bars(((self.item.bar,self.item.window),)))
        claim=self.runtime.claim_next(Lane.ENTRY,term=1).claim
        ident=self.inputs["identity"];symbol=self.symbol
        with patch.dict(os.environ,dict(US_SWING_EXIT_MODE="V3_ACTIVE_PRACTICE",US_SWING_V3_DEPLOY_APPROVED="1",KIS_ENV="practice")):
            base=build_us_entry_exit_contract(dict(symbol=symbol,strategy_owner="US_STANDARD",sleeve_id="US_STANDARD",
                position_action="NEW_POSITION_BUY",book="SWING_BOOK",horizon="SWING_CARRY",
                entry_style_selected="entry_pullback",strategy="us_pb1"))
        self.assertTrue(verify_us_entry_exit_contract(base));self.assertEqual("us_entry_exit_contract_v3",base["version"])
        scope=ReviewScope(ident.account_id,ident.trading_epoch_id,symbol,ident.lifecycle_id,
                          "fixture-explicit-new-position-lifecycle")
        definition=sha256(_dump([scope.payload(),"fixture-explicit-new-portfolio"]).encode()).hexdigest()
        plan=ProspectiveUSReviewPlan(scope,"fixture-explicit-new-portfolio",definition,_dump(base),
            base["sha256"],"SELECTIVE",True)
        # Original native evaluator calls its original handoff. Capture exact
        # original canonical input proof from original serializer invocation.
        handoff=self.runtime._buy;orig_eval=handoff.reserve_us_native_advisory
        orig_handoff=handoff.reserve_then_complete;orig_dump=buy_decision_handoff._dump
        ctx={};state={}
        def capture_dump(v):
            raw=orig_dump(v)
            if type(v) is list and v and v[0]=="US_NATIVE_TIMING_V1":
                self.assertNotIn("native_preimage",ctx);ctx["native_preimage"]=raw
            return raw
        def capture_eval(actual,**kw):
            self.assertEqual(claim,actual)
            ctx.update({k:kw[k] for k in ("quote","style","now","prep","thresholds","verified_quote_owner","max_quote_age","policy_witness")})
            return orig_eval(actual,**kw)
        def capture_reserve(actual,**native):
            self.assertEqual(claim,actual);state["native"]=dict(native)
            start=perf_counter()
            state["candidate"]=build_adapter(plan,fence=self.runtime._native_quote_fence,gate=self.proof_gate,
                owner=self.proof_owner,ident=ident,symbol=symbol,claim=actual,ctx=ctx,native=native)
            state["elapsed_ms"]=(perf_counter()-start)*1000
            return orig_handoff(actual,**native)
        with patch.object(handoff,"reserve_us_native_advisory",side_effect=capture_eval),\
             patch.object(handoff,"reserve_then_complete",side_effect=capture_reserve),\
             patch.object(buy_decision_handoff,"_dump",side_effect=capture_dump):
            self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.runtime,claim,self.policy))
        saved=state["candidate"];native=state["native"]
        self.assertEqual("US_SELECTIVE",saved["mode"]);self.assertEqual("ENTRY_PULLBACK",saved["entry_style"])
        self.assertEqual("entry_pullback",saved["normalized_style"]);self.assertEqual(base,saved["base_payload"])
        self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(self.g.dispatch_journal))
        self.assertIsNotNone(verify_review(ReviewContract(json.dumps(saved["candidate_payload"],sort_keys=True,separators=(",",":"),ensure_ascii=False),saved["candidate_sha"]),
                            base_contract=base,scope=scope))
        args=dict(owner=self.proof_owner,ident=ident,symbol=symbol,claim=claim,ctx=ctx,native=native)
        self.assertTrue(verify_adapter(saved,plan,**args))
        # Alternate self-consistent candidate body, original scope, current
        # active quote and historical preimage cannot silently replace plans.
        for bad in (dict(saved,candidate_sha="f"*64),dict(saved,buy_event_digest="f"*64),
                    dict(saved,market_envelope_json="{}"),dict(saved,candidate_lifecycle_id="other"),
                    dict(saved,legacy_sha="f"*64),dict(saved,candidate_portfolio_epoch_id="other")):
            self.assertFalse(verify_adapter(bad,plan,**args))
        for changed in (replace(plan,portfolio_epoch_id="other"),replace(plan,expected_base_sha="f"*64),
                        replace(plan,scope=replace(scope,symbol="OTHER")),replace(plan,mode="FULL")):
            self.assertFalse(verify_adapter(saved,changed,**args))
        quote=ctx["quote"];fence=self.runtime._native_quote_fence
        proxy=replace(quote,event=replace(quote.event,source_at=quote.event.observed_at,
                                            clock_source=ClockSource.LOCAL_RECEIPT_PROXY))
        for changed_ctx in (dict(ctx,quote=proxy),dict(ctx,style="ENTRY_MOMENTUM"),
                dict(ctx,native_preimage="[]"),dict(ctx,verified_quote_owner=False)):
            with self.assertRaises(ValueError):build_adapter(plan,fence=fence,gate=self.proof_gate,
                **dict(args,ctx=changed_ctx))
        # A valid exact new native packet retires the prior observation as
        # current owner input. It cannot change the old historical body.
        self.native_quote(symbol,quote.last,bid=quote.bid,ask=quote.ask)
        with self.assertRaises(ValueError):
            build_adapter(plan,fence=fence,gate=self.proof_gate,**args)
        self.assertTrue(verify_adapter(saved,plan,**args))
        self.restart(self.holdings(),self.expected)
        self.assertTrue(verify_adapter(saved,plan,**args));self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(self.g.dispatch_journal))
        self.assertTrue(self.proof_gate.quarantine(self.proof_owner))
        with self.assertRaises(ValueError):build_adapter(plan,fence=self.runtime._native_quote_fence,gate=self.proof_gate,**args)
        self.assertTrue(verify_adapter(saved,plan,**args))
        print("US_TYPED_NATIVE_FIXTURE",dict(load=os.environ["CC_V4_TP1_LOAD"],elapsed_ms=state["elapsed_ms"],
            clock=quote.event.clock_source.value,candidate_scope="prospective_fixture",
            reservation=1,dispatch=0,original_contract="v3",historical_authority=False,
            bad_body=6,bad_plan=4,bad_current_context=4),flush=True)
