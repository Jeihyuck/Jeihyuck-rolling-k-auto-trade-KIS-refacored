"""V2 scoped PREP original source composition, native replay and actual fake lifecycle."""
from copy import deepcopy
from datetime import datetime,time
from hashlib import sha256
from statistics import mean,median
from time import perf_counter
import json
import os
import unittest
from zoneinfo import ZoneInfo
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.decision_payload import _scope,_dump
from trader.compact_core_v4.us_atr_daily_source import DailyATRSource,required_completed_sessions,freeze_daily_source
from trader.compact_core_v4.us_prep_freeze import restore_us_prep,freeze_us_prep
from trader.compact_core_v4.scoped_us_prep_producer import freeze_scoped_us_prep
from trader.compact_core_v4.prep_workset import build_workset
from trader.compact_core_v4.durable_us_prep import IsolatedUSPrepJournal
import test_scoped_us_prep_producer as baseline
import test_us_prepared_lifecycle as lifecycle

NY=ZoneInfo("America/New_York")
def raw(value):return json.dumps(value,sort_keys=True,separators=(",",":"),default=str,allow_nan=False)
def digest(payload):return sha256(payload.encode()).hexdigest()

def input_fixture(n,scope=baseline.SCOPE,target=None,target_score=None,target_trend=None):
    original,symbols,daily,rows=baseline.native_inputs(n)
    dates=required_completed_sessions(scope)
    source=DailyATRSource(scope,baseline.GENERATION,dates,original.native_source,True,original.max_bar_tr_pct,original.max_atr_pct)
    syms=list(symbols)
    if target is not None:syms[2]=target
    revised={}
    for old,new,row in zip(symbols,syms,rows):
        revised[new]=[dict(bar,symbol=new,date=day) for bar,day in zip(daily[old],dates)]
        row.update(symbol=new,trade_date=scope.trading_date.isoformat())
    pool,_=freeze_daily_source(source,tuple(syms),revised)
    for row in rows:
        atr=pool._rows_by_symbol[row["symbol"]]
        row.update(atr_pct=atr.value,atr_status=atr.status)
        if target is not None:
            row["score_final"]=target_score*(.9 if row["symbol"]!=target else 1)
            if row["symbol"]==target:row["trend_score"]=target_trend
    return source,tuple(syms),revised,rows

def source_documents(source,syms,daily,rows,*,constraints=None,lock_mutation=None,
                     rank_mutation=None,daily_mutation=None):
    scope=source.scope;gen=source.generation
    def common(version,i):
        return dict(version=version,scope=_scope(scope),generation=gen,source_id="isolated-original-native-fixture-"+version,
            generated_at=datetime.combine(scope.trading_date,time(8,i),NY).isoformat(),
            captured_at=datetime.combine(scope.trading_date,time(8,i+1),NY).isoformat())
    d=common("US_NATIVE_COMPLETED_DAILY_PREP_V1",0)|dict(completed_sessions=[x.isoformat() for x in source.completed_sessions],
        native_source=source.native_source,max_bar_tr_pct=source.max_bar_tr_pct,max_atr_pct=source.max_atr_pct,rows=deepcopy(daily))
    if daily_mutation:daily_mutation(d)
    dp=raw(d);dd=digest(dp)
    c=constraints or baseline.CONSTRAINTS
    r=common("US_NATIVE_RANKED_PREP_V1",2)|dict(original_daily_digest=dd,rows=deepcopy(rows),constraints=c,
        rotation_regime="NEUTRAL",blocked_clusters=[],standby_capacity_priority=False)
    canonical_daily=json.loads(dp)["rows"]
    pool,_=freeze_daily_source(source,syms,canonical_daily)
    roster=baseline.selected(pool,rows,constraints=c)
    if rank_mutation:rank_mutation(r)
    rp=raw(r);rd=digest(rp)
    observed=roster.observation_symbols
    l=common("US_NATIVE_PREP_LOCK_V1",4)|dict(original_daily_digest=dd,ranked_source_digest=rd,
        final_symbols=list(roster.final_symbols),hot=list(observed[:4]),warm=list(observed[4:8]),entry_candidates=sorted(observed))
    if lock_mutation:lock_mutation(l)
    lp=raw(l);ld=digest(lp)
    kwargs=dict(scope=scope,generation=gen,ranked_payload=rp,daily_payload=dp,lock_payload=lp,
        expected_ranked_source_digest=rd,expected_original_daily_digest=dd,
        expected_native_lock_digest=ld,expected_source_digest=pool.source_digest)
    return kwargs,roster

def expected(snap,kwargs):
    return dict(expected_scope=kwargs["scope"],expected_generation=kwargs["generation"],expected_digest=snap.digest,
        expected_source_digest=kwargs["expected_source_digest"],expected_native_lock_digest=kwargs["expected_native_lock_digest"],
        expected_ranked_source_digest=kwargs["expected_ranked_source_digest"],expected_original_daily_digest=kwargs["expected_original_daily_digest"])

def rebind_rank(kwargs,ranked_raw):
    rd=digest(ranked_raw);lock=json.loads(kwargs["lock_payload"]);lock["ranked_source_digest"]=rd;lp=raw(lock)
    return kwargs|dict(ranked_payload=ranked_raw,expected_ranked_source_digest=rd,lock_payload=lp,expected_native_lock_digest=digest(lp))

class ScopedPrepNative(baseline.ScopedPrepBaseline):
    test_bad_daily_source_does_not_reenter_selector_but_direct_freeze_can_skip_quality=None
    test_direct_durable_freeze_can_bypass_native_underfilled_gate=None
    test_wrong_trade_date_ranked_row_is_not_linked_to_source_scope=None

    def test_exact_native_8_20_30_journal_restart_and_legacy_separation(self):
        for n,allowed in ((8,False),(20,True),(30,True)):
            source,syms,daily,rows=input_fixture(n)
            old=deepcopy(rows);kwargs,roster=source_documents(source,syms,daily,rows)
            snap=freeze_scoped_us_prep(**kwargs);exp=expected(snap,kwargs)
            self.assertEqual(old,rows)
            self.assertEqual(roster.final_symbols,snap.selection.final_symbols)
            self.assertEqual(n,len(snap.native_score_rows))
            self.assertEqual(allowed,bool(snap.selection.entry_lock.entry_candidates))
            self.assertEqual("FROZEN",self.journal.freeze(snap,**exp))
            self.engine.dispose();self.journal=IsolatedUSPrepJournal(self.engine)
            restored=self.journal.restore(**exp);self.assertEqual(snap,restored)
            self.assertEqual("DUPLICATE",self.journal.freeze(snap,**exp))
            with self.assertRaises(ValueError):
                self.journal.restore(**{k:v for k,v in exp.items() if k not in ("expected_ranked_source_digest","expected_original_daily_digest")})
            work=build_workset(scope=source.scope,pb1_holdings=frozenset({"AAPL"}),infinite_holdings=frozenset({"TQQQ"}),
                verified_position_ownership=True,prep=restored.selection.entry_lock)
            self.assertEqual("PREP_VERIFIED" if allowed else "PREP_OBSERVATION_ONLY",work.prep_state)
            self.assertEqual(8 if allowed else 0,len(work.workset.entry_candidates))
            self.assertEqual(8,len(work.workset.observation_candidates))
            self.assertEqual(frozenset({"AAPL"}),work.workset.pb1_holdings)
            self.assertEqual(frozenset({"TQQQ"}),work.workset.infinite_holdings)
            old_snap=freeze_us_prep(source,syms,daily,roster.final_symbols,baseline.lock_for(roster))
            # An independently committed scoped source cannot be downgraded
            # to the old direct/manual envelope by changing the outer hash.
            with self.assertRaises(ValueError):
                restore_us_prep(old_snap.payload,**(exp|dict(expected_digest=old_snap.digest,
                    expected_source_digest=old_snap.selection.pool.source_digest,
                    expected_native_lock_digest=old_snap.selection.source_lock.native_lock_digest)))
            with self.engine.begin() as db:db.execute(self.journal.snapshots.delete())
            print("SCOPED_PREP_FIXED",dict(load=n,entry=len(work.workset.entry_candidates),observation=8,
                native_quality=allowed,source_dates=15,exact_restart=True,legacy_downgrade_denied=True,existing_protection=True),flush=True)

    def test_wrong_date_duplicate_rank_raw_source_and_scope_generation(self):
        source,syms,daily,rows=input_fixture(30);kwargs,_=source_documents(source,syms,daily,rows)
        snap=freeze_scoped_us_prep(**kwargs)
        for mut in (
            lambda d:d["rows"][0].update(trade_date="2026-12-30"),
            lambda d:d["rows"].append(deepcopy(d["rows"][0])),
            lambda d:d.update(generation="foreign"),
            lambda d:d.update(scope=["US","wrong","2026-12-31","isolated-epoch"]),
            lambda d:d.update(captured_at="2026-12-31T09:31:00-05:00"),
            lambda d:d["rows"][0].pop("score_final"),
            lambda d:d["rows"][0].update(theme_cluster="FINANCIAL"),
            lambda d:d.update(original_daily_digest="e"*64),
        ):
            data=json.loads(kwargs["ranked_payload"]);mut(data)
            with self.assertRaises(ValueError):freeze_scoped_us_prep(**rebind_rank(kwargs,raw(data)))
        broken=kwargs["ranked_payload"].replace('"version":','"version":"extra","version":',1)
        with self.assertRaises(ValueError):freeze_scoped_us_prep(**rebind_rank(kwargs,broken))
        deep='{"nested":'+'['*1200+'0'+']'*1200+'}'
        with self.assertRaises(ValueError):freeze_scoped_us_prep(**rebind_rank(kwargs,deep))
        lock=json.loads(kwargs["lock_payload"]);lock["final_symbols"].reverse();lp=raw(lock)
        with self.assertRaises(ValueError):freeze_scoped_us_prep(**(kwargs|dict(lock_payload=lp,expected_native_lock_digest=digest(lp))))
        with self.assertRaises(ValueError):freeze_scoped_us_prep(**(kwargs|dict(expected_source_digest="f"*64)))
        d=json.loads(snap.payload);d[5]=["SC000"];tamper=_dump(d)
        with self.assertRaises(ValueError):restore_us_prep(tamper,**(expected(snap,kwargs)|dict(expected_digest=digest(tamper))))
        self.assertEqual(snap,restore_us_prep(snap.payload,**expected(snap,kwargs)))
        print("SCOPED_PREP_SOURCE_NEGATIVES",dict(wrong_date=True,duplicate_rank=True,duplicate_raw=True,scope=True,
            generation=True,late_source=True,missing_score=True,source_lineage=True,final_lock=True,rehashed_derived=True,
            malformed_nesting=True,false_theme=True),flush=True)

    def test_native_211_raw_candidates_21_valid_retain_shortlist_and_no_invalid_refill(self):
        source,syms,daily,rows=input_fixture(211)
        rows[0]["entry_style_selected"]="momentum_pullback"
        for sym in syms[21:]:
            daily[sym][-1]["complete"]=False
        kwargs,roster=source_documents(source,syms,daily,rows)
        snap=freeze_scoped_us_prep(**kwargs)
        self.assertEqual(21,len(snap.selection.pool.valid_symbols))
        self.assertEqual(21,len(roster.final_symbols));self.assertTrue(roster.candidate_quality_ok)
        self.assertEqual(8,len(snap.selection.entry_lock.entry_candidates))
        self.assertTrue(set(snap.selection.final_symbols)<=set(snap.selection.pool.valid_symbols))
        self.assertEqual("ENTRY_PULLBACK",next(r[4] for r in snap.native_score_rows if r[0]==syms[0]))
        self.assertEqual("momentum_pullback",json.loads(json.loads(snap.payload)[1])["rows"][0]["entry_style_selected"])
        self.assertEqual(snap,restore_us_prep(snap.payload,**expected(snap,kwargs)))
        print("SCOPED_PREP_NATIVE_211",dict(original=211,eligible=21,final=21,invalid_refill=0,entry=8,restart=True),flush=True)

    def test_scoped_startup_cost_same_native_inputs_and_same_valid_membership(self):
        for n in (8,20,30,211):
            source,syms,daily,rows=input_fixture(n)
            if n==211:
                for sym in syms[21:]:daily[sym][-1]["complete"]=False
            kwargs,roster=source_documents(source,syms,daily,rows)
            frozen_membership=None;samples={"legacy":[],"scoped":[]}
            for i in range(10):
                for arm in (("legacy","scoped") if i%2==0 else ("scoped","legacy")):
                    start=perf_counter()
                    if arm=="legacy":
                        # Pre-existing explicit/manual V1 can be used safely
                        # when the selection quality gate is called explicitly.
                        # Same original rank/daily inputs, not same proof depth.
                        from trader.compact_core_v4.us_prep_selector import bind_selected_us_prep
                        pool,_=freeze_daily_source(source,syms,daily)
                        native=baseline.selected(pool,rows)
                        lock=baseline.lock_for(native)
                        safe=bind_selected_us_prep(pool,native,lock)
                        snap=freeze_us_prep(source,syms,daily,native.final_symbols,safe.source_lock)
                        got=restore_us_prep(snap.payload,**baseline.commitments(snap))
                    else:
                        snap=freeze_scoped_us_prep(**kwargs)
                        got=restore_us_prep(snap.payload,**expected(snap,kwargs))
                    samples[arm].append((perf_counter()-start)*1000.)
                    membership=(got.selection.pool.valid_symbols,got.selection.final_symbols,
                        tuple(sorted(got.selection.entry_lock.entry_candidates)))
                    if frozen_membership is None:frozen_membership=membership
                    self.assertEqual(frozen_membership,membership)
            def stats(values):
                q=sorted(values)
                return dict(mean=mean(q),p50=median(q),p95=q[-1],maximum=q[-1],all=values)
            print("SCOPED_PREP_STARTUP_COST",dict(load=n,legacy=stats(samples["legacy"]),scoped=stats(samples["scoped"]),
                same_membership=True,actual_original_source_proof_added=True,intraday_path=False),flush=True)

    def test_bad_daily_and_original_risk_off_preserve_observation_not_buy(self):
        source,syms,daily,rows=input_fixture(30)
        daily[syms[-1]].pop();daily[syms[-2]].append(deepcopy(daily[syms[-2]][-1]))
        daily[syms[-3]][-1]["complete"]=False;daily[syms[-4]][-1]["source"]="OTHER_SOURCE"
        for sym in syms[19:-4]:
            for bar in daily[sym][-6:]:bar["high"]=None
        kwargs,roster=source_documents(source,syms,daily,rows)
        snap=freeze_scoped_us_prep(**kwargs)
        self.assertEqual(19,len(snap.selection.pool.valid_symbols));self.assertEqual(roster.final_symbols,snap.selection.final_symbols)
        self.assertFalse(snap.selection.entry_lock.entry_candidates);self.assertEqual(8,len(snap.selection.entry_lock.hot+snap.selection.entry_lock.warm))
        self.assertTrue(set(roster.final_symbols)<=set(snap.selection.pool.valid_symbols))
        source,syms,daily,rows=input_fixture(30)
        risk=baseline.CONSTRAINTS|dict(market_regime="RISK_OFF",allow_new_buy=False,force_entry_block=True)
        kwargs,roster=source_documents(source,syms,daily,rows,constraints=risk)
        snap=freeze_scoped_us_prep(**kwargs)
        self.assertFalse(roster.candidate_quality_ok);self.assertFalse(snap.selection.entry_lock.entry_candidates)
        self.assertEqual(8,len(snap.selection.entry_lock.hot+snap.selection.entry_lock.warm))
        print("SCOPED_PREP_DAILY_RISK",dict(valid=19,invalid=11,invalid_refill=0,malformed_entry=0,risk_off_entry=0,observe=8),flush=True)

class ScopedPrepLifecycle(lifecycle.PreparedLifecycle):
    def prepare(self,n=5,candidate_count=30,**unused):
        super().prepare(n)
        original_policy=self.policy
        source,syms,daily,rows=input_fixture(candidate_count,self.us,self.symbol,original_policy["candidate"]["score_final"],
             original_policy["candidate"]["trend_score"])
        constraints=baseline.CONSTRAINTS|dict(market_regime=original_policy["prep_contract"]["market_regime"])
        kwargs,roster=source_documents(source,syms,daily,rows,constraints=constraints)
        self.assertEqual(candidate_count>=20,roster.candidate_quality_ok)
        self.snapshot=freeze_scoped_us_prep(**kwargs);self.expected=expected(self.snapshot,kwargs)
        self.assertEqual(candidate_count>=20,self.symbol in self.snapshot.selection.entry_lock.entry_candidates)
        # Replace the old *fixture* setup row before any old native work or
        # order is executed; the real immutable journal API never replaces a
        # scope. The candidate's exact proof remains durable on every restart.
        with self.engine.begin() as db:db.execute(self.journal.snapshots.delete())
        self.assertEqual("FROZEN",self.journal.freeze(self.snapshot,**self.expected))
        row=self.snapshot.selection.pool._rows_by_symbol[self.symbol]
        self.policy=original_policy|dict(prep_lock=self.snapshot.selection.entry_lock,atr_selection=self.snapshot.selection,
            candidate=original_policy["candidate"]|dict(atr_pct=row.value,atr_status=row.status,
                rank_final30=self.snapshot.selection.final_symbols.index(self.symbol)+1),
            prep_contract=original_policy["prep_contract"]|dict(final30_scored_count=len(roster.final_symbols),
                score_nonzero_count=len(roster.final_symbols)))
        self.runtime=self.open(self.holdings(),self.expected);self.inbox=self.runtime._inbox

    def test_scoped_extended_null_commitments_cannot_downgrade_existing_legacy_runtime(self):
        lifecycle.PreparedLifecycle.prepare(self,5)
        self.assertEqual("PREP_VERIFIED",self.runtime.prep_state)
        old_expected=self.expected
        for changes in (dict(expected_ranked_source_digest=None,expected_original_daily_digest=None),
                        dict(expected_ranked_source_digest="a"*64,expected_original_daily_digest=None)):
            with self.assertRaises(ValueError):self.journal.restore(**(old_expected|changes))
            self.restart(self.holdings(),old_expected|changes)
            self.assertEqual("PREP_UNVERIFIED_OBSERVATION_EMPTY",self.runtime.prep_state)
            self.assertEqual(frozenset(self.held),self.runtime.verified_workset.prep_result.workset.pb1_holdings)
            self.assertEqual((),self.runtime.offer_bars(((self.item.bar,self.item.window),)))
        self.restart(self.holdings(),old_expected)
        self.assertEqual("PREP_VERIFIED",self.runtime.prep_state)
        print("SCOPED_PREP_NULL_DOWNGRADE",dict(legacy_explicit_still_valid=True,scoped_null_denied=True,
            partial_digest_denied=True,old_protected=5,entry=0),flush=True)

    def test_scoped_deep_malformed_journal_keeps_existing_holding_protection(self):
        self.prepare(5)
        original=self.snapshot;body=json.loads(original.payload)
        malformed='{"nested":'+'['*1200+'0'+']'*1200+'}'
        lock=json.loads(body[3]);lock["ranked_source_digest"]=digest(malformed);lp=raw(lock)
        body[1]=malformed;body[3]=lp;payload=_dump(body)
        e=self.expected|dict(expected_digest=digest(payload),expected_ranked_source_digest=digest(malformed),
            expected_native_lock_digest=digest(lp))
        with self.engine.begin() as db:
            db.execute(self.journal.snapshots.update().values(payload=payload,digest=e["expected_digest"]))
        self.restart(self.holdings(),e)
        self.assertEqual("PREP_UNVERIFIED_OBSERVATION_EMPTY",self.runtime.prep_state)
        self.assertEqual(frozenset(self.held),self.runtime.verified_workset.prep_result.workset.pb1_holdings)
        self.assertEqual((),self.runtime.offer_bars(((self.item.bar,self.item.window),)))
        self.prove_current_protection()
        with self.engine.begin() as db:
            self.g._locked(db,self.g.writer,dict(market="US",account=self.account),"term")
            self.assertIsNotNone(self.runtime._prepared_protection.current(db,self.holdings(),1))
            db.execute(self.journal.snapshots.update().values(payload=original.payload,digest=original.digest))
        self.restart(self.holdings(),self.expected)
        self.assertEqual("PREP_VERIFIED",self.runtime.prep_state)
        print("SCOPED_PREP_MALFORMED_RESTART",dict(deep_original_denied=True,actual_native_hold=5,restored_exact=True,entry_from_malformed=0),flush=True)

    def test_scoped_underfilled_current_runtime_never_offers_entry(self):
        self.prepare(5,candidate_count=8);self.prove_current_protection()
        self.assertEqual("PREP_OBSERVATION_ONLY",self.runtime.prep_state)
        self.assertIn(self.symbol,self.runtime.verified_workset.prep_result.workset.observation_candidates)
        self.assertEqual((),self.runtime.offer_bars(((self.item.bar,self.item.window),)))
        self.assertIsNone(self.runtime.claim_next(Lane.ENTRY,term=1).claim)
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.dispatch_journal))
        self.restart(self.holdings(),self.expected)
        self.assertEqual("PREP_OBSERVATION_ONLY",self.runtime.prep_state)
        self.assertEqual(frozenset(self.held),self.runtime.verified_workset.prep_result.workset.pb1_holdings)
        self.assertEqual((),self.runtime.offer_bars(((self.item.bar,self.item.window),)))
        self.restart(self.holdings(),self.expected|dict(expected_ranked_source_digest="f"*64))
        self.assertEqual("PREP_UNVERIFIED_OBSERVATION_EMPTY",self.runtime.prep_state)
        self.assertEqual(frozenset(self.held),self.runtime.verified_workset.prep_result.workset.pb1_holdings)
        print("SCOPED_PREP_RUNTIME_UNDERFILLED",dict(observation=8,buy_claim=0,old_protected=5,exact_restart=True,
            invalid_rank_blocks_entry_only=True,duplicate=0),flush=True)

    def test_scoped_wrong_native_score_or_regime_blocks_real_reservation(self):
        self.prepare(5);self.prove_current_protection()
        self.assertEqual(("QUEUED",),self.runtime.offer_bars(((self.item.bar,self.item.window),)))
        claim=self.runtime.claim_next(Lane.ENTRY,term=1).claim;self.assertIsNotNone(claim)
        for changed in (self.policy|dict(candidate=self.policy["candidate"]|dict(score_final=self.policy["candidate"]["score_final"]+.01)),
                self.policy|dict(candidate=self.policy["candidate"]|dict(trend_score=self.policy["candidate"]["trend_score"]+.01)),
                self.policy|dict(prep_contract=self.policy["prep_contract"]|dict(market_regime="RISK_ON"))):
            self.assertEqual("US_PREP_JOURNAL_COMMITMENT_UNPROVEN",self.reserve(self.runtime,claim,changed))
        altered=self.policy|dict(candidate=self.policy["candidate"]|dict(entry_style="ENTRY_MOMENTUM"))
        self.assertEqual("US_PREP_JOURNAL_COMMITMENT_UNPROVEN",self.runtime.reserve_verified_entry(claim,
            policy=altered,**(self.inputs|dict(style="ENTRY_MOMENTUM"))).status)
        self.assertEqual(0,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.dispatch_journal))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.runtime,claim,self.policy))
        self.assertEqual(1,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.dispatch_journal))
        print("SCOPED_PREP_NATIVE_SCORE_BIND",dict(score=True,trend=True,regime=True,style=True,forged_reserved=0,valid_reserved=1,submitted=0),flush=True)

    def test_scoped_full_native_5(self):self.exercise(5)
    def test_scoped_full_native_10(self):self.exercise(10)
    def test_scoped_full_native_15(self):self.exercise(15)

for _name in dir(lifecycle.PreparedLifecycle):
    if _name.startswith("test_"):setattr(ScopedPrepLifecycle,_name,None)
