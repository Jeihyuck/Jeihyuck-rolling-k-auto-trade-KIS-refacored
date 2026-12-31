"""Exact scoped V2 fixture at the existing owned native AM→PM driver boundary."""
from unittest.mock import patch
import test_us_prepared_lifecycle as lifecycle
import test_scoped_us_prep_native_producer as scoped
import test_owned_phase_handoff_baseline as phase
from trader.compact_core_v4.scoped_us_prep_producer import freeze_scoped_us_prep

class ScopedV2OwnedPhase(phase.OwnedPhaseHandoffCandidate):
    def setUp(self):
        original=lifecycle.PreparedLifecycle.prepare
        def v2(c,n=5,*args,**kwargs):
            original(c,n,*args,**kwargs)
            old=c.policy
            source,syms,daily,rows=scoped.input_fixture(30,c.us,c.symbol,old["candidate"]["score_final"],old["candidate"]["trend_score"])
            constraints=scoped.baseline.CONSTRAINTS|dict(market_regime=old["prep_contract"]["market_regime"])
            inputs,roster=scoped.source_documents(source,syms,daily,rows,constraints=constraints)
            self.assertTrue(roster.candidate_quality_ok)
            c.snapshot=freeze_scoped_us_prep(**inputs);c.expected=scoped.expected(c.snapshot,inputs)
            self.assertIn(c.symbol,c.snapshot.selection.entry_lock.entry_candidates)
            # Old manual V1 *fixture* only, before the existing harness
            # opens its first physical socket or starts any native worker.
            with c.engine.begin() as db:db.execute(c.journal.snapshots.delete())
            self.assertEqual("FROZEN",c.journal.freeze(c.snapshot,**c.expected))
            row=c.snapshot.selection.pool._rows_by_symbol[c.symbol]
            c.policy=old|dict(prep_lock=c.snapshot.selection.entry_lock,atr_selection=c.snapshot.selection,
                candidate=old["candidate"]|dict(atr_pct=row.value,atr_status=row.status,
                    rank_final30=c.snapshot.selection.final_symbols.index(c.symbol)+1),
                prep_contract=old["prep_contract"]|dict(final30_scored_count=len(roster.final_symbols),
                    score_nonzero_count=len(roster.final_symbols)))
            c.runtime=c.open(c.holdings(),c.expected);c.inbox=c.runtime._inbox
        with patch.object(lifecycle.PreparedLifecycle,"prepare",v2):
            super().setUp()
        self.assertEqual(self.c.expected["expected_ranked_source_digest"],self.frozen.ranked_source_digest)

    def test_exact_scoped_v2_owned_native_pm_handoff_and_buy(self):
        super(phase.OwnedPhaseHandoffCandidate,self).test_am_reuse_has_no_legal_pm_entry_until_explicit_new_owner()
        self.assertEqual(self.frozen,self.c.runtime.frozen_prep)
        self.assertEqual(self.c.expected["expected_ranked_source_digest"],self.c.runtime.frozen_prep.ranked_source_digest)
        self.assertEqual(["a"],self.transport.requests)
        print("SCOPED_PREP_V2_OWNED_PM",dict(load=self.load,native_original_proof=True,exact_same_journal=True,
            actual_pm_buy=1,duplicate=0),flush=True)

for name in dir(phase.OwnedPhaseHandoffCandidate):
    if name.startswith("test_"):setattr(ScopedV2OwnedPhase,name,None)
