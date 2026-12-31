from dataclasses import replace
from datetime import date,timedelta
from decimal import Decimal
from hashlib import sha256
import json
import unittest
from unittest.mock import patch
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.decision_payload import _dump
from trader.compact_core_v4.prep_workset import PrepLockEvidence,build_workset
from trader.compact_core_v4.us_atr_daily_source import DailyATRSource
from trader.compact_core_v4.us_prep_freeze import freeze_us_prep,restore_us_prep


def fixture(scope=None, generation="prep-generation", invalid=False):
    scope=scope or Scope("US","fake",date(2026,12,24),"epoch")
    dates=tuple(d for d in (scope.trading_date-timedelta(days=i) for i in range(21,0,-1)) if d.weekday()<5)
    source=DailyATRSource(scope,generation,dates,"KIS_US_DAILY",True,.25,.20)
    symbols=tuple(f"S{i}" for i in range(211))
    daily={s:[dict(symbol=s,date=d,source=source.native_source,open=Decimal("100.25")+i,
                   high=None if invalid or n>=21 else Decimal("101.50")+i,
                   low=Decimal("99.25")+i,close=Decimal("100.75")+i)
              for i,d in enumerate(dates)] for n,s in enumerate(symbols)}
    lock=PrepLockEvidence(scope,symbols[:4],symbols[4:8],frozenset(symbols[:8]),"a"*64,True)
    return source,symbols,daily,lock


def commitments(snapshot,generation):
    return dict(expected_scope=snapshot.selection.pool.scope,expected_generation=generation,
                expected_digest=snapshot.digest,expected_source_digest=snapshot.selection.pool.source_digest,
                expected_native_lock_digest=snapshot.selection.source_lock.native_lock_digest)


class USPrepFreeze(unittest.TestCase):
    def setUp(self):
        # Pure offline tests use the known December 2026 fixture calendar,
        # not a YAML loader. The missing-calendar path has its own test.
        loaded=patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None)
        loaded.start();self.addCleanup(loaded.stop)

    def test_exact_restart_and_no_intraday_recompute(self):
        source,symbols,daily,lock=fixture()
        snap=freeze_us_prep(source,symbols,daily,symbols[:21],lock)
        rebuilt=restore_us_prep(snap.payload,**commitments(snap,source.generation))
        self.assertEqual(snap,rebuilt)
        row=rebuilt.selection.pool.rows[0]
        cand=dict(symbol=row.symbol,atr_pct=row.value,atr_status=row.status,rank_final30=1)
        with patch("trader.compact_core_v4.us_prep_freeze.compute_atr_pct",side_effect=AssertionError("tick recompute")):
            self.assertEqual(snap.selection.verify_candidate(lock,cand,21),rebuilt.selection.verify_candidate(lock,cand,21))
        self.assertIsNotNone(rebuilt.selection.verify_candidate(lock,cand,21))

    def test_tamper_and_rehashed_false_atr_rejected(self):
        source,symbols,daily,lock=fixture()
        snap=freeze_us_prep(source,symbols,daily,symbols[:21],lock)
        exp=commitments(snap,source.generation)
        for change in (dict(expected_generation="other"),dict(expected_scope=replace(source.scope,epoch="other")),
                       dict(expected_native_lock_digest="b"*64),dict(expected_source_digest="c"*64)):
            with self.assertRaises(ValueError):restore_us_prep(snap.payload,**(exp|change))
        data=json.loads(snap.payload);data[1][-1][0][2]=.99
        payload=_dump(data)
        with self.assertRaises(ValueError):restore_us_prep(payload,**exp)
        with self.assertRaisesRegex(ValueError,"ATR replay disagrees"):
            restore_us_prep(payload,**(exp|dict(expected_digest=sha256(payload.encode()).hexdigest(),
                expected_source_digest=sha256(_dump(data[1]).encode()).hexdigest())))

    def test_failed_source_and_risk_off_are_not_promoted(self):
        source,symbols,daily,lock=fixture(invalid=True)
        daily[symbols[-1]][-1]["source"]="WRONG"
        daily[symbols[-2]].pop()
        snap=freeze_us_prep(source,symbols,daily,symbols[:21],lock)
        rebuilt=restore_us_prep(snap.payload,**commitments(snap,source.generation))
        self.assertFalse(rebuilt.selection.entry_lock.entry_candidates)
        self.assertEqual("INVALID_DAILY_SOURCE",rebuilt.selection.pool.rows[-1].status)
        self.assertEqual("INCOMPLETE_COMPLETED_SESSIONS",rebuilt.selection.pool.rows[-2].status)
        w=build_workset(scope=source.scope,pb1_holdings=frozenset({"TMO"}),infinite_holdings=frozenset({"TQQQ"}),
                        verified_position_ownership=True,prep=rebuilt.selection.entry_lock)
        self.assertEqual("PREP_OBSERVATION_ONLY",w.prep_state)
        self.assertEqual(frozenset({"TMO"}),w.workset.pb1_holdings)
        self.assertEqual(frozenset({"TQQQ"}),w.workset.infinite_holdings)
        source,symbols,daily,lock=fixture()
        snap=freeze_us_prep(source,symbols,daily,symbols[:21],replace(lock,entry_candidates=frozenset()))
        self.assertFalse(restore_us_prep(snap.payload,**commitments(snap,source.generation)).selection.entry_lock.entry_candidates)

    def test_invalid_hot_warm_lock_rejected_before_freeze(self):
        source,symbols,daily,lock=fixture()
        with self.assertRaises(ValueError):freeze_us_prep(source,symbols,daily,symbols[:21],replace(lock,hot=symbols[:5]))

