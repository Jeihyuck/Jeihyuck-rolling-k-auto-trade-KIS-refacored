from datetime import date
from decimal import Decimal
from dataclasses import FrozenInstanceError
import unittest
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.us_atr_evidence import build_us_atr_pool
from trader.compact_core_v4.prep_workset import PrepLockEvidence,build_workset
from trader.compact_core_v4.native_us_final30_quality import _REQUIRED_COLS
from trader.compact_core_v4.native_us_selector import effective_final30_cap_violations
from trader.compact_core_v4.us_prep_selector import select_us_prep,bind_selected_us_prep

CLUSTERS=("INDUSTRIAL","FINANCIAL","HEALTHCARE","CONSUMER_STAPLES","ENERGY_MATERIALS","DEFENSIVE_UTILITY","AI_SEMI")
SCOPE=Scope("US","fake",date(2026,12,24),"epoch")
CONSTRAINTS=dict(market_regime="NEUTRAL",allow_new_buy=True,force_entry_block=False,max_ai_tech_ratio=.4,max_single_cluster_ratio=.3)

def rows_for(n,valid_n=None):
    valid_n=n if valid_n is None else valid_n
    rows=[];atr=[]
    for i in range(n):
        symbol=f"S{i:03}"
        row={k:.5 for k in _REQUIRED_COLS}
        row.update(symbol=symbol,exchange="NASDAQ",asset_type="stock",theme_cluster=CLUSTERS[i%len(CLUSTERS)],
                   score_final=1-i/(2*max(n,1)),agent_a_score=.8,agent_b_score=.7,
                   entry_style_selected="pb1_pullback",source_tags=[],reason_json={},trade_date="2026-12-24",
                   close=100.,ma20=90.,ma50=80.,atr_pct=.04 if i<valid_n else 0.,
                   atr_status="OK" if i<valid_n else "INSUFFICIENT_VALID_TR")
        rows.append(row);atr.append(dict(symbol=symbol,atr_pct=row["atr_pct"],atr_status=row["atr_status"]))
    return build_us_atr_pool(SCOPE,atr,source_digest="a"*64,verified_source=True),rows

def run(pool,rows,**changes):
    return select_us_prep(pool,rows,**(dict(constraints=CONSTRAINTS,rotation_regime="NEUTRAL",
        blocked_clusters=frozenset(),standby_capacity_priority=False,verified_native_scores=True)|changes))

def lock_for(roster):
    syms=roster.observation_symbols
    return PrepLockEvidence(SCOPE,syms[:4],syms[4:8],frozenset(syms),"b"*64,True)

class NativePrepSelection(unittest.TestCase):
    def test_sparse_25_21_and_8_native_quality_not_30_hard_requirement(self):
        for n,ready in ((30,True),(25,True),(21,True),(8,False),(0,False)):
            with self.subTest(n=n):
                pool,rows=rows_for(n);r=run(pool,rows)
                self.assertEqual(n,len(r.final_symbols))
                self.assertEqual(ready,r.candidate_quality_ok)
                self.assertEqual(tuple(range(1,n+1)),tuple(x["rank_final30"] for x in r.final30_scored))
                self.assertEqual(min(n,8),len(r.observation_symbols))
                selection=bind_selected_us_prep(pool,r,lock_for(r))
                self.assertEqual(ready,bool(selection.entry_lock.entry_candidates))
                self.assertTrue(all("rank_final30" not in x["reason_json"] for x in rows))

    def test_mixed_211_to_21_no_invalid_refill_and_all_bad_diagnostic(self):
        for good in (21,0):
            pool,rows=rows_for(211,good);r=run(pool,rows)
            self.assertEqual(good,r.atr_valid_candidate_count)
            if good:
                self.assertEqual(21,len(r.final_symbols))
                self.assertTrue(set(r.final_symbols)<=set(pool.valid_symbols))
                self.assertTrue(r.candidate_quality_ok)
            else:
                self.assertFalse(r.candidate_quality_ok)
                self.assertEqual(8,len(r.observation_symbols))
                sel=bind_selected_us_prep(pool,r,lock_for(r))
                self.assertFalse(sel.entry_lock.entry_candidates)
                w=build_workset(scope=SCOPE,pb1_holdings=frozenset({"TMO"}),infinite_holdings=frozenset({"TQQQ"}),
                    verified_position_ownership=True,prep=sel.entry_lock)
                self.assertEqual("PREP_OBSERVATION_ONLY",w.prep_state)
                self.assertEqual(frozenset({"TMO"}),w.workset.pb1_holdings)
                self.assertEqual(frozenset({"TQQQ"}),w.workset.infinite_holdings)

    def test_sector_caps_actual_denominator_and_risk_off_not_promoted(self):
        pool,rows=rows_for(25)
        for row in rows[:16]:row["theme_cluster"]="AI_SEMI"
        r=run(pool,rows)
        self.assertLess(len(r.final_symbols),25)
        if r.final_symbols:
            self.assertFalse(effective_final30_cap_violations(list(r.final30_scored),CONSTRAINTS,"NEUTRAL"))
        self.assertFalse(r.candidate_quality_ok)
        risk=run(pool,rows,constraints=CONSTRAINTS|dict(market_regime="RISK_OFF",allow_new_buy=False))
        self.assertFalse(risk.candidate_quality_ok)
        self.assertFalse(bind_selected_us_prep(pool,risk,lock_for(risk)).entry_lock.entry_candidates)

    def test_wrong_atr_or_blocked_cluster_and_bad_lock(self):
        pool,rows=rows_for(30);rows[0]["atr_pct"]=.05
        r=run(pool,rows,blocked_clusters=frozenset({"AI_SEMI"}))
        self.assertNotIn(rows[0]["symbol"],r.final_symbols)
        self.assertFalse(any(x["theme_cluster"]=="AI_SEMI" for x in r.final30_scored))
        with self.assertRaises(ValueError):bind_selected_us_prep(pool,r,PrepLockEvidence(SCOPE,("S000",),(),frozenset({"S000"}),"b"*64,True))
        with self.assertRaises(FrozenInstanceError):r.candidate_quality_ok=True
        with self.assertRaises(ValueError):run(pool,rows,verified_native_scores=False)
        with self.assertRaises(ValueError):run(pool,rows,constraints=CONSTRAINTS|{"max_ai_tech_ratio":float("nan")})
