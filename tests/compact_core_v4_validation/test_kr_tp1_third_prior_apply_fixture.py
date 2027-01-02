"""Actual selected same-input third PENDING native receipt prior-only guard.
All old original and cold source validation remain separate.
"""
from dataclasses import replace
from copy import deepcopy
from contextlib import ExitStack
from types import MethodType
from unittest.mock import patch
from datetime import timedelta
import json
import sqlalchemy as sa
from test_kr_tp1_third_native_profile import KRThirdNativeProfile,BoundaryProfile
from test_kr_tp1_third_final_fixture import KRActualThirdFinal
from kr_tp1_third_final_fixture import THIRD_SPEC
from kr_tp1_selected_cancel_fixture import ATTEMPT,FillCapture,one
from kr_tp1_selected_retry_fixture import SPEC
from kr_tp1_third_prior_apply_fixture import installed
from trader.settlement.core import SettlementConflict,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence
from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt

class PriorApplyMode:
    use_fresh_union=False
    def setUp(self):
        super().setUp()
        self.prior_reports=[];cm=installed(self.prior_reports,use_fresh_union=self.use_fresh_union);cm.__enter__()
        self.addCleanup(cm.__exit__,None,None,None)

class KRPriorApplyNativeControls(PriorApplyMode,KRActualThirdFinal):
    """Rerun exact original selected fault/legacy/whole lifecycle tests."""

class KRPriorApplyProfile(PriorApplyMode,KRThirdNativeProfile):
    def test_exact_third_prior_apply_profile(self):
        prof=BoundaryProfile(self.engine);self.positive(prof)
        self.assertEqual(2,len(self.prior_reports))
        own,replay=self.prior_reports
        self.assertEqual(1,own["original_prior_checks_in_apply"])
        self.assertEqual(2,own["reused_prior_only"])
        self.assertTrue(own["final_pre_economic_guard"])
        self.assertGreater(own["native_nonlock_dml_after_guard"],0)
        self.assertGreater(own["post_dml_original_checks"],0)
        self.assertEqual(0,replay["reused_prior_only"]);self.assertFalse(replay["final_pre_economic_guard"])
        self.assertGreater(replay["outside_original_checks"],0)
        self.assertEqual(self.use_fresh_union,own["fresh_union_enabled"])
        self.assertEqual(5,own["raw_guards"])
        self.assertEqual(5 if self.use_fresh_union else 0,own["fresh_union_reads"])
        self.assertEqual(0,replay["fresh_union_reads"])
        self.assertEqual(12,len(prof.records));self.assertEqual(1,sum(x["fake_posts"] for x in prof.records))
        print("KR_TP1_THIRD_PRIOR_APPLY_PROFILE",json.dumps(dict(engine=self.engine.dialect.name,
            sample=getattr(self,"sample","independent"),mode=("FRESH_TYPED_UNION_PRIOR_PREFIX_NATIVE_APPLY" if self.use_fresh_union else "GUARDED_PRIOR_PREFIX_ONLY_NATIVE_APPLY"),
            real_orders=0,candidate_fake_posts=1,callback_times_inclusive_non_additive=True,
            first_two_setup_excluded=True,total_wall_ms=sum(x["wall_ms"] for x in prof.records),
            total_queries=sum(x["queries"] for x in prof.records),boundaries=prof.records,
            native_receipt_windows=self.prior_reports),sort_keys=True))

class KRPriorApplyFaults(KRActualThirdFinal):
    use_fresh_union=False
    def pending_third(self):
        claim,hp,snapshot,cutoff,reader=self.fixture_third();m=self.third;e=self.executor
        with m.installed():
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",m.reserve(claim,hp,snapshot).status)
            permit=m.preio.arm_selected(THIRD_SPEC.attempt,snapshot);self.assertIsNotNone(permit)
            self.assertEqual("FAKE_ACK_OBSERVED",m.preio.dispatch_selected(permit,self.transport))
            ack,book=self.third_sources(m,2,26);m.acks[THIRD_SPEC.stage]=ack;m.books[THIRD_SPEC.stage]=book
            bound=dict(identity=e.identity,symbol=self.symbol,attempt_id=THIRD_SPEC.attempt,client_key=THIRD_SPEC.client)
            self.assertEqual("ACK_BOUND_NO_DISPATCH",m.receipts.bind_sell_ack(**bound,receipt=ack))
            self.now+=timedelta(seconds=2)
            rr=m.receipts.receive_sell(**bound,broker_order_no=THIRD_SPEC.odno,book=book)
        return rr,ack,book

    def raw_mutation(self,c,table,column,key,value,expected):
        # Known scratch actual selected table/key only. Native txn rolls back.
        cursor=c.connection.driver_connection.cursor()
        try:
            mark="%s" if c.dialect.name=="postgresql" else "?"
            cursor.execute("UPDATE "+table+" SET "+column+"="+mark+" WHERE "+key+"="+mark,(value,expected))
            self.assertEqual(1,cursor.rowcount)
        finally:cursor.close()

    def test_exact_prior_only_in_apply_mutation_and_post_dml_guard(self):
        rr,ack,book=self.pending_third();m=self.third;before=self.exact_third_snapshot()
        with self.engine.connect() as c:
            native=one(c,self.g.receipts,digest=rr);_,_,obs,_,_=_decode_sell_receipt(native,rr)
        key=canonical_settlement_key(obs);eid=_evidence_id(obs)
        original_source=m.second.cancel2;original_cap=m.second.cap
        for kind in ("observed_prior_dml","raw_prior_dml","mutated_prior_source","equivalent_replaced_prior_cap","mutated_projection_keys",
                     "raw_own_application","raw_own_evidence","late_last_guard_prior_dml","late_position_callback_raw_dml"):
            seen=[];report=[];position_mutations=[];armed=[]
            def fault(c,manager,phase):
                if kind in ("late_last_guard_prior_dml","late_position_callback_raw_dml"):
                    if phase!="BEFORE_LAST_PRE_ECONOMIC_GUARD":return
                elif phase!="BEFORE_REPEATED_PRIOR_PROOF":return
                seen.append(phase);self.assertIs(manager,m)
                if kind=="observed_prior_dml":
                    tab=m.second.cancel_sidecar;c.execute(tab.update().where(tab.c.attempt_id==SPEC.attempt).values(digest="e"*64))
                elif kind in ("raw_prior_dml","late_last_guard_prior_dml"):
                    self.raw_mutation(c,"cc_v4_fixture_kr_tp1_ordinal2_cancel_source","digest","attempt_id","e"*64,SPEC.attempt)
                elif kind=="mutated_prior_source":
                    m.second.cancel2=replace(original_source,raw_pages_digest="f"*64)
                elif kind=="equivalent_replaced_prior_cap":
                    m.second.cap=deepcopy(original_cap)
                elif kind=="mutated_projection_keys":
                    prior=m.second.prior;ctx=prior._retry_prior.get()
                    self.assertIsNotNone(ctx)
                    # This is an adversarial changed current projection
                    # context; original enclosing scope still resets it.
                    prior._retry_prior.set((ctx[0],ctx[1],ctx[2]+((m.g.attempts,"attempt_id","unproved-extra"),)))
                elif kind=="late_position_callback_raw_dml":
                    armed.append(c)
                elif kind=="raw_own_application":
                    self.raw_mutation(c,applications.name,"applied_qty","settlement_key",1,key)
                elif kind=="raw_own_evidence":
                    self.raw_mutation(c,evidence.name,"execution_price","evidence_id",27,eid)
            try:
                with ExitStack() as stack:
                    if kind=="late_position_callback_raw_dml":
                        original_position=self.position
                        # Bind one known test wrapper BEFORE optimizer start.
                        # Its exact self/function is pinned, and the genuine
                        # original position callback still returns its value.
                        def position(owner,*a,**kw):
                            result=original_position(*a,**kw)
                            if armed and not position_mutations:
                                self.raw_mutation(armed[0],"cc_v4_fixture_kr_tp1_ordinal2_cancel_source",
                                    "digest","attempt_id","e"*64,SPEC.attempt)
                                position_mutations.append(True)
                            return result
                        stack.enter_context(patch.object(self,"position",new=MethodType(position,self)))
                    stack.enter_context(m.installed());stack.enter_context(installed(report,fault=fault,use_fresh_union=self.use_fresh_union))
                    with self.assertRaises((SettlementConflict,ValueError)):m.receipts.drain_sell(rr)
            finally:m.second.cancel2=original_source;m.second.cap=original_cap
            self.assertEqual(1,len(seen),(kind,seen));self.assertEqual(1,len(report))
            self.assertEqual([True] if kind=="late_position_callback_raw_dml" else [],position_mutations,kind)
            self.assertFalse(report[0]["final_pre_economic_guard"],kind)
            self.assertEqual(before,self.exact_third_snapshot(),kind)
        report=[]
        with m.installed(),installed(report,use_fresh_union=self.use_fresh_union):
            self.assertEqual("APPLIED",m.receipts.drain_sell(rr))
            h=self.custody();self.assertEqual((0,True),(h["holding"],h["uncertain"]))
            m.closed[THIRD_SPEC.stage]=FillCapture(rr,book,ack,self.now,h["snapshot_id"],h["revision"])
            m.balance=self.fresh(0)
            self.assertEqual("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",m.read_terminal().status)
            after=self.exact_third_snapshot()
            self.assertEqual("APPLIED",m.receipts.drain_sell(rr))
            self.assertEqual(after,self.exact_third_snapshot())
        self.assertEqual(2,len(report));own,replay=report
        self.assertEqual(1,own["original_prior_checks_in_apply"])
        self.assertEqual(2,own["reused_prior_only"]);self.assertTrue(own["final_pre_economic_guard"])
        self.assertGreater(own["post_dml_original_checks"],0);self.assertGreater(own["native_nonlock_dml_after_guard"],0)
        self.assertFalse(replay["final_pre_economic_guard"]);self.assertEqual(0,replay["reused_prior_only"])
        self.assertGreater(replay["outside_original_checks"],0)
        self.assertEqual(5,own["raw_guards"])
        self.assertEqual(5 if self.use_fresh_union else 0,own["fresh_union_reads"])
        self.assertEqual(0,replay["fresh_union_reads"])
        self.assertEqual(["a","stop",ATTEMPT,SPEC.attempt,THIRD_SPEC.attempt],self.transport.requests)
        print("KR_TP1_PRIOR_APPLY_MUTATION_CONTROLS",json.dumps(dict(exact_negative_count=9,fresh_union_mode=self.use_fresh_union,
            prior_dml_raw_and_source_projection_held=True,actual_transient_own_app_evidence_mutation_held=True,
            last_pre_economic_guard_mutation_held=True,late_bound_position_callback_raw_mutation_held=True,exact_native_rollback=True,final_holding=0,
            actual_applied_replay_unchanged=True,native_receipt_windows=report,real_orders=0,
            order_authorized=False,stage_authorized=False),sort_keys=True))

class KRFusedPriorApplyNativeControls(KRPriorApplyNativeControls):
    use_fresh_union=True

class KRFusedPriorApplyProfile(KRPriorApplyProfile):
    use_fresh_union=True

class KRFusedPriorApplyFaults(KRPriorApplyFaults):
    use_fresh_union=True
