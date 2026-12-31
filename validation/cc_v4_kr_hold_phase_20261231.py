"""Conditional same-proof native KR threshold HOLD phase trace (validation only).

Run only on disposable isolated PG, same original exact fixture in each arm.
Per-phase spans are inclusive and nested; do not add as wall time. All
20 recorded samples retained after the fixture's original one warmup.
"""
import functools
import gc
import json
import os
import pathlib
import sys
import unittest
from contextlib import ExitStack
from time import perf_counter_ns,process_time_ns
from unittest.mock import patch

import sqlalchemy as sa

def require():
    if not (os.getenv("CC_V4_ISOLATED_PG")=="1" and os.getenv("GITHUB_ACTIONS")=="true"
            and os.getenv("V4_DISPOSABLE_CI_SCHEMA")=="1" and os.getenv("DRY_RUN")=="1"
            and os.getenv("KIS_ENV")=="practice" and os.getenv("LIVE_TRADING_ENABLED")=="0"
            and os.getenv("ALLOW_REAL_ORDER")=="0"):
        raise RuntimeError("explicit disposable local PG only")


require()
source=pathlib.Path("tests/compact_core_v4_db/run_isolated.py").read_text()
exec(source.partition("sys.addaudithook(guard)")[0]+"sys.addaudithook(guard)")
import test_kr_native_hold_health as fixture
import trader.compact_core_v4.kr_session_runtime as runtime
import trader.compact_core_v4.kr_native_hold_health as health


def bucket(statement):
    s=statement.strip().lower()
    if "set_config(" in s:return "timeout_config"
    if s.startswith("update ") and "cc_v4_iso_decision" in s:return "event_write"
    if "cc_v4_iso_custody" in s:return "custody_guard"
    if "cc_v4_iso_balance_poll" in s:return "account_source"
    if "cc_v4_iso_writer" in s:return "writer"
    if "cc_v4_iso_decision_lane" in s:return "lane"
    if "cc_v4_iso_decision_event" in s:return "event"
    if "stage" in s or "outcome" in s:return "stage_or_outcome"
    return "other"


class PhaseTrace(fixture.KRHoldHealth):
    def setUp(self):
        require();super().setUp()
        self.samples=[];self.active=None
        stack=ExitStack();self.addCleanup(stack.close)
        def wrapped(fn,name):
            @functools.wraps(fn)
            def call(*a,**kw):
                row=self.active
                if row is None:return fn(*a,**kw)
                start=perf_counter_ns();cpu=process_time_ns()
                try:return fn(*a,**kw)
                finally:
                    cell=row["phases"].setdefault(name,dict(n=0,wall_ms=0.,cpu_ms=0.))
                    cell["n"]+=1
                    cell["wall_ms"]+=(perf_counter_ns()-start)/1e6
                    cell["cpu_ms"]+=(process_time_ns()-cpu)/1e6
            return call
        for obj,name in (
            (runtime,"propose_pb1_protection"),
            (health,"complete_native_threshold_hold"),
            (health,"_seed"),(health,"_guard"),(health,"account_balance_current"),
            (health,"read_stage_ledger"),(health,"valid_native_threshold_hold")):
            stack.enter_context(patch.object(obj,name,wrapped(getattr(obj,name),name)))
        engine=self.h.engine
        def before(conn,cursor,statement,parameters,context,many):
            if self.active is not None:
                context._cc_kr_hold_trace=(perf_counter_ns(),bucket(statement))
        def after(conn,cursor,statement,parameters,context,many):
            saved=getattr(context,"_cc_kr_hold_trace",None)
            if self.active is None or saved is None:return
            del context._cc_kr_hold_trace
            started,key=saved
            cell=self.active["sql"].setdefault(key,dict(n=0,wall_ms=0.))
            cell["n"]+=1;cell["wall_ms"]+=(perf_counter_ns()-started)/1e6
        sa.event.listen(engine,"before_cursor_execute",before)
        sa.event.listen(engine,"after_cursor_execute",after)
        self.addCleanup(lambda:sa.event.remove(engine,"before_cursor_execute",before))
        self.addCleanup(lambda:sa.event.remove(engine,"after_cursor_execute",after))
        original=self.h.evaluate
        def evaluate(*a,**kw):
            row=dict(phases={},sql={},wall_ms=0.,cpu_ms=0.,gc_collections=0)
            start=perf_counter_ns();cpu=process_time_ns();g0=sum(x["collections"] for x in gc.get_stats())
            self.active=row
            try:return original(*a,**kw)
            finally:
                self.active=None
                row["wall_ms"]=(perf_counter_ns()-start)/1e6;row["cpu_ms"]=(process_time_ns()-cpu)/1e6
                row["gc_collections"]=sum(x["collections"] for x in gc.get_stats())-g0
                self.samples.append(row)
        self.h.evaluate=evaluate

    def test_exact_same_proof_trace(self):
        fixture.KRHoldHealth.test_actual_native_hold_same_input_and_historical_restart(self)
        self.assertEqual(21,len(self.samples));rows=self.samples[1:]
        self.assertTrue(all(r["wall_ms"]>0 and r["phases"]["complete_native_threshold_hold"]["n"]==1 and r["sql"] for r in rows))
        print("V4_KR_HOLD_PHASE_TRACE="+json.dumps({"rows":rows},sort_keys=True),flush=True)


if __name__=="__main__":
    suite=unittest.TestSuite([PhaseTrace("test_exact_same_proof_trace")])
    result=unittest.TextTestRunner(verbosity=2).run(suite)
    raise SystemExit(0 if result.testsRun==1 and not result.skipped and result.wasSuccessful() else 1)
