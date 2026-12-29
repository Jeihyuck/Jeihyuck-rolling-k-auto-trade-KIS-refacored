"""Exact date-specific opening proof/observer regression; no broker transport."""
import ast
from datetime import date,datetime,time,timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch
from zoneinfo import ZoneInfo
import logging

from trader.kr.opening_bar_contract import inspect_completed_bar_coverage, clean_completed_bars
from trader.kr.entry_opportunity_v3 import candidate_geometry
from trader.kr.entry_timing_shadow import evaluate_kr_timing_shadow
from trader.kr.opening_intelligence import analyze_opening
from trader.kr.regular_opening_clock import opening_clock

KST=ZoneInfo("Asia/Seoul")
LATE=date(2027,1,4)
NORMAL=date(2026,12,30)


def at(day,h,m=0):
    return datetime.combine(day,time(h,m),KST)


def rows(day,h,n):
    start=at(day,h)
    return [dict(date=day.isoformat(),time=(start+timedelta(minutes=i)).strftime("%H%M%S"),
                 open=100,high=101,low=99,close=100,volume=10) for i in range(n)]


class DelayedOpeningGeometry(TestCase):
    def test_same_input_geometry_shifted_one_hour(self):
        for day,h in ((NORMAL,9),(LATE,10)):
            with self.subTest(day=day):
                before=inspect_completed_bar_coverage(rows=rows(day,h,8),now=at(day,h,8))
                self.assertEqual(("WAIT",8),(before["state"],before["opening_count"]))
                result=inspect_completed_bar_coverage(rows=rows(day,h,38),now=at(day,h,38))
                self.assertEqual(("COVERED",30,8,True),(result["state"],result["opening_count"],
                    result["post_open_count"],result["native_post_open_window_ready"]))
                self.assertEqual([],result["opening_unobserved_minutes"])

    def test_preopen_native_rows_never_join_delayed_proof(self):
        now=at(LATE,10,8)
        data=rows(LATE,9,60)+rows(LATE,10,8)
        b=clean_completed_bars(data,now)
        self.assertEqual(8,len(b))
        report=inspect_completed_bar_coverage(rows=data,now=now)
        self.assertEqual("WAIT",report["state"])
        self.assertEqual(["10:%02d"%i for i in range(8,30)],report["opening_unobserved_minutes"])
        verdict=candidate_geometry(family="PULLBACK",opening=[],post=b,now=now,independent=True,original_setup_ok=True)
        self.assertEqual("INVALID_SESSION",verdict["reason"])

    def test_shadow_waits_for_actual_opening_window(self):
        result=evaluate_kr_timing_shadow(style="ENTRY_MOMENTUM",samples=[],observed_at=at(LATE,10,8),trigger_ok=True)
        self.assertEqual("OPENING_COLLECTION_WINDOW",result["reason"])

    def test_read_only_intelligence_counts_from_actual_open(self):
        for day,h in ((NORMAL,9),(LATE,10)):
            now=at(day,h,30)
            proof={"source":"KIS_FHKST03010200","trade_date":day.isoformat(),
                   "as_of":now.isoformat(),"bars":rows(day,h,30),"sha256":"synthetic"}
            result=analyze_opening(proof=proof,now=now)
            self.assertEqual((30,30,0,True),(result["opening_count"],result.get("opening_expected"),
                result.get("opening_missing"),result.get("opening_range_complete")))
            self.assertFalse(result["is_order_authorization"])

    def test_prep_entry_and_minute_wakes_share_the_opening_boundary(self):
        from trader.kr import entry_priority_queue as prep
        from trader.kr import locked_minute_events as minute
        from trader.kr.minute_event_monitor import coalesce_fresh_notifications
        scope="practice:00000000:00"
        lock={"hot":["000001"],"warm":[]}
        for day,h in ((NORMAL,9),(LATE,10)):
            early=at(day,h,29);ready=at(day,h,30)
            with patch.object(prep,"load_prep_collection",return_value=lock) as read:
                self.assertEqual("KR_PREP_LOCK_OPENING_30MIN",prep.locked_new_entry_reason(date=day.isoformat(),account_scope=scope,code="000001",now=early))
                read.assert_not_called()
                self.assertIsNone(prep.locked_new_entry_reason(date=day.isoformat(),account_scope=scope,code="000001",now=ready))
            with patch.object(minute,"load_prep_collection",return_value=lock) as read:
                self.assertEqual("OUT_OF_SCOPE",minute.publish_completed_minute(date=day.isoformat(),account_scope=scope,code="000001",observed_at=early,proof=None)["state"])
                read.assert_not_called()
                self.assertEqual("UNVERIFIED_PROOF",minute.publish_completed_minute(date=day.isoformat(),account_scope=scope,code="000001",observed_at=ready,proof=None)["state"])
            e={"code":"000001","tier":"HOT","bar_ts":at(day,h,28).isoformat(),"is_order_authorization":False}
            self.assertEqual([],coalesce_fresh_notifications([e],now=early,date=day.isoformat()))
            self.assertEqual([e],coalesce_fresh_notifications([e],now=ready,date=day.isoformat()))

    def test_entry_quote_wake_cannot_bypass_delayed_opening(self):
        root=Path(__file__).resolve().parents[2]
        tree=ast.parse((root/"trader/kr/quote_wake.py").read_text())
        fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="_valid_entry_wake")
        ns=dict(KST=KST,opening_clock=opening_clock,time=time,datetime=datetime)
        exec(compile(ast.Module(body=[fn],type_ignores=[]),"<actual wake gate>","exec"),ns)
        gate=ns["_valid_entry_wake"]
        target={"code":"000001","is_order_authorization":False}
        for day,h in ((NORMAL,9),(LATE,10)):
            for minute,expected in ((29,False),(30,True)):
                now=at(day,h,minute)
                result={**target,"latest_bar_ts":(now-timedelta(minutes=1)).isoformat()}
                self.assertEqual(expected,gate(target,result,now,now))

    def test_observer_actual_early_gate_and_repair_anchor(self):
        # Compile the production read-only entry point (not a reimplementation).
        root=Path(__file__).resolve().parents[2]
        tree=ast.parse((root/"scripts/kr_opening_observer.py").read_text())
        fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="run_once")
        code=ast.Module(body=[ast.ImportFrom(module="__future__",names=[ast.alias(name="annotations")],level=0),fn],type_ignores=[])
        ns=dict(KST=KST,opening_clock=opening_clock,dtime=time,
                collection_session_close=lambda:time(15,30),get_account_key=lambda **kw:"fake",
                time=SimpleNamespace(monotonic=lambda:0,sleep=lambda sec:None),
                load_opening_proof=lambda **kw:None,_repair_opening_due=lambda code:True,
                _repair_conflict_due=lambda code:False,_recent_gap_anchor=lambda *args:None,
                _stale_minute_anchor=lambda *args:None,_request_completed_rows=lambda rows,now:rows,
                logger=logging.getLogger("observer-test"))
        exec(compile(ast.fix_missing_locations(code),"<observer production function>","exec"),ns)
        calls=[]
        api=SimpleNamespace(get_intraday_candles_today=lambda code,**kw:calls.append(kw["start_hhmm"]) or [])
        run=ns["run_once"]
        self.assertEqual("OUTSIDE_SESSION",run(kis=api,codes=["000001"],observed_at=at(LATE,9,59),sleep_between=0)["state"])
        self.assertEqual([],calls)
        for day,h in ((NORMAL,9),(LATE,10)):
            calls.clear()
            run(kis=api,codes=["000001"],observed_at=at(day,h,38),sleep_between=0)
            self.assertEqual([f"{h:02d}3800",f"{h:02d}2900"],calls)
            self.assertEqual(f"{h:02d}1500",opening_clock(day,15).strftime("%H%M%S"))
