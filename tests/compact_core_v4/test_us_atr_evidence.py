from dataclasses import replace
from datetime import date
from decimal import Decimal
import unittest
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.prep_workset import PrepLockEvidence,build_workset
from trader.compact_core_v4.us_atr_evidence import build_us_atr_pool,USATRSelection

class USATREvidence(unittest.TestCase):
    def setUp(self):
        self.scope=Scope("US","fake",date(2026,12,24),"e")
        self.syms=tuple(f"S{i}" for i in range(211))
        self.lock=PrepLockEvidence(self.scope,self.syms[:4],self.syms[4:8],
            frozenset(self.syms[:8]),"a"*64,True)

    def build(self,rows):
        return build_us_atr_pool(self.scope,rows,source_digest="b"*64,verified_source=True)

    def test_211_all_invalid_retains_observation_and_protection_only(self):
        pool=self.build([dict(symbol=s,atr_pct=0,atr_status="INSUFFICIENT_VALID_TR") for s in self.syms])
        self.assertEqual((),pool.valid_symbols)
        chosen=USATRSelection(pool,self.syms[:21],self.lock)
        lock=chosen.entry_lock
        self.assertEqual(frozenset(),lock.entry_candidates)
        self.assertEqual(self.lock.hot,lock.hot);self.assertEqual(self.lock.warm,lock.warm)
        work=build_workset(scope=self.scope,pb1_holdings=frozenset({"TMO"}),
            infinite_holdings=frozenset({"TQQQ"}),verified_position_ownership=True,prep=lock)
        self.assertEqual("PREP_OBSERVATION_ONLY",work.prep_state)
        self.assertEqual(frozenset({"TMO"}),work.workset.pb1_holdings)
        self.assertEqual(frozenset({"TQQQ"}),work.workset.infinite_holdings)
        self.assertEqual(frozenset(self.syms[:8]),work.workset.observation_candidates)
        self.assertIsNone(chosen.verify_candidate(self.lock,dict(symbol="S0",atr_pct=.04,atr_status="OK",rank_final30=1),21))

    def test_21_valid_ranked_input_no_invalid_refill_or_policy_override(self):
        pool=self.build([dict(symbol=s,atr_pct=Decimal(".04") if i<21 else 0,atr_status="OK" if i<21 else "INSUFFICIENT_VALID_TR")
                         for i,s in enumerate(self.syms)])
        self.assertEqual(self.syms[:21],pool.valid_symbols)
        selection=USATRSelection(pool,pool.valid_symbols,self.lock)
        self.assertEqual(self.lock,selection.entry_lock)
        cand=dict(symbol="S0",atr_pct=.04,atr_status="OK",rank_final30=1)
        self.assertIsNotNone(selection.verify_candidate(self.lock,cand,21))
        self.assertIsNone(selection.verify_candidate(self.lock,cand,30))
        self.assertIsNone(selection.verify_candidate(self.lock,cand|dict(atr_pct=.05),21))
        self.assertIsNone(selection.verify_candidate(self.lock,cand|dict(atr_status="ERROR"),21))
        self.assertIsNone(selection.verify_candidate(self.lock,cand|dict(rank_final30=2),21))
        unsafe=USATRSelection(pool,self.syms[:30],self.lock)
        self.assertFalse(unsafe.entry_lock.entry_candidates)
        # Risk-Off/observation-only input is not promoted.
        risk_off=USATRSelection(pool,pool.valid_symbols,replace(self.lock,entry_candidates=frozenset()))
        self.assertFalse(risk_off.entry_lock.entry_candidates)

    def test_duplicate_unverified_and_wrong_scope_rejected(self):
        r=dict(symbol="S0",atr_pct=.04,atr_status="OK")
        with self.assertRaises(ValueError):self.build([r,r])
        with self.assertRaises(ValueError):
            build_us_atr_pool(self.scope,[r],source_digest="b"*64,verified_source=False)
        pool=self.build([r])
        with self.assertRaises(ValueError):
            USATRSelection(pool,("UNKNOWN",),self.lock)
        with self.assertRaises(ValueError):
            USATRSelection(pool,("S0",),replace(self.lock,scope=replace(self.scope,epoch="other")))
        self.assertEqual((),self.build([r|dict(atr_pct=True)]).valid_symbols)
        self.assertEqual((),self.build([r|dict(atr_status="INSUFFICIENT_VALID_TR")]).valid_symbols)

    def test_prep_digest_is_not_recomputed_per_intraday_candidate(self):
        from unittest.mock import patch
        pool=self.build([dict(symbol=s,atr_pct=.04,atr_status="OK") for s in self.syms])
        selection=USATRSelection(pool,self.syms[:30],self.lock)
        with patch("trader.compact_core_v4.us_atr_evidence.hashlib.sha256",
                   side_effect=AssertionError("intraday full-pool hash prohibited")):
            digests={selection.verify_candidate(self.lock,dict(symbol=s,atr_pct=.04,atr_status="OK",rank_final30=i+1),30)
                     for _ in range(30) for i,s in enumerate(self.syms[:8])}
        self.assertEqual(1,len(digests));self.assertNotIn(None,digests)
