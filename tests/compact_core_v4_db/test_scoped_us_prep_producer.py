"""Scoped native-shaped US PREP producer predecessor controls (no KIS I/O)."""
import os
from copy import deepcopy
from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.us_atr_daily_source import DailyATRSource,required_completed_sessions,freeze_daily_source
from trader.compact_core_v4.native_us_final30_quality import _REQUIRED_COLS
from trader.compact_core_v4.native_us_selector import effective_final30_cap_violations
from trader.compact_core_v4.us_prep_selector import select_us_prep,bind_selected_us_prep
from trader.compact_core_v4.us_prep_freeze import freeze_us_prep
from trader.compact_core_v4.prep_workset import PrepLockEvidence,build_workset
from trader.compact_core_v4.durable_us_prep import IsolatedUSPrepJournal

SCOPE=Scope("US","isolated-native-prep",date(2026,12,31),"isolated-epoch")
GENERATION="original-native-prep-generation"
CLUSTERS=("INDUSTRIAL","FINANCIAL","HEALTHCARE","CONSUMER_STAPLES","ENERGY_MATERIALS","DEFENSIVE_UTILITY","OTHER","AI_SEMI")
CONSTRAINTS=dict(market_regime="DEFENSIVE",allow_new_buy=True,force_entry_block=False,max_ai_tech_ratio=.20,max_single_cluster_ratio=.15)

def native_inputs(n):
    dates=required_completed_sessions(SCOPE)
    source=DailyATRSource(SCOPE,GENERATION,dates,"KIS_US_DAILY",True,.25,.20)
    symbols=tuple(f"SC{i:03}" for i in range(n))
    daily={symbol:[dict(symbol=symbol,market="US",date=d,source=source.native_source,complete=True,
        open=Decimal("100.25")+i,high=Decimal("101.50")+i,low=Decimal("99.25")+i,close=Decimal("100.75")+i)
        for i,d in enumerate(dates)] for symbol in symbols}
    pool,_=freeze_daily_source(source,symbols,daily)
    rows=[]
    for i,symbol in enumerate(symbols):
        atr=pool._rows_by_symbol[symbol]
        row={k:.5 for k in _REQUIRED_COLS}
        row.update(symbol=symbol,exchange="NASDAQ",asset_type="stock",theme_cluster=CLUSTERS[i%len(CLUSTERS)],
            sector=CLUSTERS[i%len(CLUSTERS)],score_final=1-i/(2*max(n,1)),agent_a_score=.8,agent_b_score=.7,
            entry_style_selected="pb1_pullback",source_tags=[],reason_json={},trade_date=SCOPE.trading_date.isoformat(),
            close=100.,ma20=90.,ma50=80.,atr_pct=atr.value,atr_status=atr.status)
        rows.append(row)
    return source,symbols,daily,rows

def selected(pool,rows,**kwargs):
    return select_us_prep(pool,rows,**(dict(constraints=CONSTRAINTS,rotation_regime="NEUTRAL",
        blocked_clusters=frozenset(),standby_capacity_priority=False,verified_native_scores=True)|kwargs))

def lock_for(roster):
    observed=roster.observation_symbols
    return PrepLockEvidence(SCOPE,observed[:4],observed[4:8],frozenset(observed),"a"*64,True)

def commitments(snapshot):
    return dict(expected_scope=SCOPE,expected_generation=GENERATION,expected_digest=snapshot.digest,
        expected_source_digest=snapshot.selection.pool.source_digest,
        expected_native_lock_digest=snapshot.selection.source_lock.native_lock_digest)

class ScopedPrepBaseline(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory()
        url="postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated" if os.getenv("CC_V4_ISOLATED_PG")=="1" else f"sqlite:///{Path(self.tmp.name)/'prep.sqlite'}"
        self.engine=sa.create_engine(url)
        self.journal=IsolatedUSPrepJournal(self.engine)
        self.journal.metadata.drop_all(self.engine);self.journal.metadata.create_all(self.engine)
    def tearDown(self):
        self.journal.metadata.drop_all(self.engine);self.engine.dispose();self.tmp.cleanup()

    def test_direct_durable_freeze_can_bypass_native_underfilled_gate(self):
        for n,expected in ((8,False),(20,True),(30,True)):
            source,symbols,daily,rows=native_inputs(n)
            pool,_=freeze_daily_source(source,symbols,daily)
            roster=selected(pool,rows)
            self.assertEqual(n,len(roster.final_symbols))
            self.assertEqual(expected,roster.candidate_quality_ok)
            self.assertFalse(effective_final30_cap_violations(list(roster.final30_scored),CONSTRAINTS,"NEUTRAL"))
            lock=lock_for(roster)
            bound=bind_selected_us_prep(pool,roster,lock)
            self.assertEqual(expected,bool(bound.entry_lock.entry_candidates))
            snap=freeze_us_prep(source,symbols,daily,roster.final_symbols,lock)
            exp=commitments(snap)
            self.assertEqual("FROZEN",self.journal.freeze(snap,**exp))
            restored=IsolatedUSPrepJournal(self.engine).restore(**exp)
            work=build_workset(scope=SCOPE,pb1_holdings=frozenset({"AAPL"}),infinite_holdings=frozenset({"TQQQ"}),
                verified_position_ownership=True,prep=restored.selection.entry_lock)
            self.assertEqual("PREP_VERIFIED",work.prep_state)
            self.assertEqual(8,len(work.workset.entry_candidates));self.assertEqual(frozenset({"AAPL"}),work.workset.pb1_holdings)
            self.assertEqual(frozenset({"TQQQ"}),work.workset.infinite_holdings)
            with self.engine.begin() as db:db.execute(self.journal.snapshots.delete())
            print("SCOPED_PREP_BASELINE",dict(load=n,native_candidate_quality=expected,direct_freeze_entry=8,
                source_dates=len(source.completed_sessions),caps=[.15,.20],protection_unchanged=True),flush=True)

    def test_wrong_trade_date_ranked_row_is_not_linked_to_source_scope(self):
        source,symbols,daily,rows=native_inputs(30)
        pool,_=freeze_daily_source(source,symbols,daily)
        rows[0]["trade_date"]="2026-12-30"
        roster=selected(pool,rows)
        self.assertTrue(roster.candidate_quality_ok)
        self.assertIn(symbols[0],roster.final_symbols)
        self.assertEqual("2026-12-30",next(r["trade_date"] for r in roster.final30_scored if r["symbol"]==symbols[0]))
        print("SCOPED_PREP_BASELINE_WRONG_ROW_DATE",dict(admitted_to_selector=True,scope_date=SCOPE.trading_date.isoformat(),rank_date=rows[0]["trade_date"]),flush=True)

    def test_bad_daily_source_does_not_reenter_selector_but_direct_freeze_can_skip_quality(self):
        source,symbols,daily,rows=native_inputs(30)
        daily[symbols[-1]].pop()
        daily[symbols[-2]].append(deepcopy(daily[symbols[-2]][-1]))
        daily[symbols[-3]][-1]["complete"]=False
        daily[symbols[-4]][-1]["source"]="OTHER_SOURCE"
        for s in symbols[19:-4]:
            for bar in daily[s][-6:]:bar["high"]=None
        pool,_=freeze_daily_source(source,symbols,daily)
        self.assertEqual(19,len(pool.valid_symbols))
        roster=selected(pool,rows);self.assertFalse(roster.candidate_quality_ok)
        self.assertTrue(set(roster.final_symbols)<=set(pool.valid_symbols))
        self.assertGreaterEqual(len(roster.observation_symbols),1)
        lock=lock_for(roster)
        snap=freeze_us_prep(source,symbols,daily,roster.final_symbols,lock)
        self.assertTrue(snap.selection.entry_lock.entry_candidates)
        print("SCOPED_PREP_BASELINE_DAILY",dict(valid=len(pool.valid_symbols),final=len(roster.final_symbols),
            quality=False,direct_freeze_admission=len(snap.selection.entry_lock.entry_candidates)),flush=True)
