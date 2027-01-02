"""Validation-only common typed bridge negative controls on original BUY entry."""
from hashlib import sha256
import unittest
import json

import test_tp1_native_buy_enrollment_fixture as fixtures
from tp1_common_typed_contract_bridge import SelectedTypedFixtureEnrollmentProbe
from tp1_native_buy_enrollment_probe import dg
from trader.compact_core_v4.decision_events import ClockSource
from trader.compact_core_v4.decision_payload import encode
from trader.settlement.schema import metadata as settlement_md


def synthetic_rejected_binding(*,ident,symbol,claim,ctx,native):
    """Shape only, always rejected by independent market verifier."""
    _,d=encode(claim.item)
    base={"sha256":dg({"fixture_legacy_noncontract":True})}
    payload={"fixture_rejected_candidate":True}
    raw=json.dumps(payload,sort_keys=True,separators=(",",":"))
    return dict(candidate_payload=payload,candidate_sha=dg(payload),base_payload=base,legacy_sha=base["sha256"],
        mode="KR_SELECTIVE",entry_style=ctx["style"],normalized_style=ctx["style"],buy_event_digest=d,
        buy_event_at=ctx["now"].isoformat(),candidate_lifecycle_id=None,
        candidate_portfolio_epoch_id=native["_kr_buy_proof"]["portfolio_epoch_id"],
        lifecycle_provenance="UNPROVEN_NATIVE_LIFECYCLE",market_envelope_json=raw,
        market_envelope_sha=sha256(raw.encode()).hexdigest())


class KRCommonTypedNegative(fixtures.AtomicFixtureChecks,unittest.TestCase):
    setUp=fixtures.KRAtomicEnrollment.setUp
    tearDown=fixtures.KRAtomicEnrollment.tearDown
    count=fixtures.KRAtomicEnrollment.count
    make=fixtures.KRAtomicEnrollment.make
    make_ws=fixtures.KRAtomicEnrollment.make_ws
    ws_trade=fixtures.KRAtomicEnrollment.ws_trade
    setup_native_buy=fixtures.KRAtomicEnrollment.setup_native_buy

    def test_native_preimage_and_rejected_adapters_leave_original_unchanged(self):
        rt,ident,args,arm=self.setup_native_buy()
        settlement_md.drop_all(self.engine);settlement_md.create_all(self.engine);self._settlement_created=True
        calls=[]
        def malformed(**kw):
            ctx=kw["ctx"];native=kw["native"]
            _,d=encode(kw["claim"].item)
            self.assertEqual(ClockSource.NATIVE_EXCHANGE,ctx["quote"].event.clock_source)
            self.assertEqual(17,len(ctx["native_evidence_preimage"]))
            self.assertEqual(("KR_NATIVE_WS_TIMING_V2",d),tuple(ctx["native_evidence_preimage"][:2]))
            self.assertEqual(native["_native_evidence"],sha256(ctx["native_preimage"].encode()).hexdigest())
            calls.append("malformed-builder")
            return {}
        def unused(*a,**kw):
            self.fail("malformed market binding must not invoke verifier")
        p=self.probe=SelectedTypedFixtureEnrollmentProbe(rt,ident=ident,symbol="005930",claim=self.claim,
            style=args["style"],build_adapter=malformed,verify_current_adapter=unused)
        p.metadata.drop_all(self.engine);p.metadata.create_all(self.engine)
        before=self.original_snapshot(rt)
        call=lambda:rt.reserve_verified_entry(self.claim,**args)
        with self.assertRaisesRegex(RuntimeError,"market adapter binding fields"):
            with p.capture():call()
        self.assertEqual(0,p.insert_count);self.no_claim_or_enrollment(p,rt)
        self.assertEqual(before,self.original_snapshot(rt))

        def mutating_builder(**kw):
            binding=synthetic_rejected_binding(**kw)
            # Accidental nested mutation of adapter copy may not alter the
            # original native proof / verifier input / actual handoff.
            kw["ctx"]["native_evidence_preimage"][1]="mutated-copy"
            kw["native"]["_kr_buy_proof"]["event_digest"]="mutated-copy"
            calls.append("mutating-builder")
            return binding
        def reject(binding,**kw):
            _,d=encode(kw["claim"].item)
            self.assertEqual(d,kw["ctx"]["native_evidence_preimage"][1])
            self.assertEqual(d,kw["native"]["_kr_buy_proof"]["event_digest"])
            self.assertEqual(kw["native"]["_native_evidence"],sha256(kw["ctx"]["native_preimage"].encode()).hexdigest())
            calls.append("verifier-reject")
            return False
        p.build_adapter=mutating_builder;p.verify_current_adapter=reject
        with self.assertRaisesRegex(RuntimeError,"market current typed contract verification"):
            with p.capture():call()
        self.assertEqual(["malformed-builder","mutating-builder","verifier-reject"],calls)
        self.assertEqual(0,p.insert_count);self.no_claim_or_enrollment(p,rt)
        self.assertEqual(before,self.original_snapshot(rt))
        # Unselected original legacy BUY still uses unchanged original path.
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",call().status)
        self.assertEqual(1,self.count(self.g.actions));self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(p.table));self.assertEqual(0,self.count(self.g.dispatch_journal))
        print("COMMON_TYPED_NEGATIVE",json.dumps({"market":"KR","original_preimage_fields":17,
            "native_clock":"NATIVE_EXCHANGE","malformed_adapters_denied":1,"unverified_adapter_denied":1,
            "deep_copy_preserved_original":True,"candidate_enrollment_rows":0,"legacy_buy_reservation":1,"fake_posts":0},sort_keys=True))


class USCommonTypedNegative(fixtures.AtomicFixtureChecks,unittest.TestCase):
    setUp=fixtures.USAtomicEnrollment.setUp
    tearDown=fixtures.USAtomicEnrollment.tearDown
    count=fixtures.USAtomicEnrollment.count
    setup_runtime=fixtures.USAtomicEnrollment.setup_runtime
    make=fixtures.USAtomicEnrollment.make

    def test_original_receipt_proxy_not_upgraded_to_typed_enrollment(self):
        self.setup_runtime();rt=self.runtime;ident=self.inputs["identity"]
        self.assertEqual(ClockSource.LOCAL_RECEIPT_PROXY,self.quote.event.clock_source)
        def unused(*a,**kw):self.fail("receipt-proxy quote must not reach market adapter")
        p=self.probe=SelectedTypedFixtureEnrollmentProbe(rt,ident=ident,symbol=self.symbol,claim=self.claim,
            style=self.inputs["style"],build_adapter=unused,verify_current_adapter=unused)
        p.metadata.drop_all(self.engine);p.metadata.create_all(self.engine)
        before=self.original_snapshot(rt)
        call=lambda:rt.reserve_verified_entry(self.claim,policy=self.policy,**self.inputs)
        with self.assertRaisesRegex(RuntimeError,"typed selected candidate exchange clock required"):
            with p.capture():call()
        self.assertEqual(0,p.insert_count);self.no_claim_or_enrollment(p,rt)
        self.assertEqual(before,self.original_snapshot(rt))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",call().status)
        self.assertEqual(1,self.count(self.g.actions));self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(p.table));self.assertEqual(0,self.count(self.g.dispatch_journal))
        print("COMMON_TYPED_NEGATIVE",json.dumps({"market":"US","original_quote_clock":"LOCAL_RECEIPT_PROXY",
            "selected_typed_denied_before_adapter":True,"candidate_enrollment_rows":0,"legacy_buy_reservation":1,
            "fake_posts":0,"no_source_upgrade":True},sort_keys=True))


if __name__=="__main__":
    unittest.main(verbosity=2)
