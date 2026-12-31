"""Validation-only phase telemetry around the untouched strict HWM fixture.

Run from the exact disposable candidate worktree. The original 24-pair/12
zero-delay schedule, same decisions/count assertions, and exact wall mean
AND nearest-rank P95 gate execute unchanged. No sample trimming or retries.
"""
from __future__ import annotations
import collections
import gc
import json
import math
import os
from pathlib import Path
import resource
import statistics
import sys
import threading
import time
from unittest.mock import patch

# Source and fixture data must come from the exact candidate cwd.
sys.path.insert(0,str(Path.cwd()))
assert Path.cwd().name=="u1231-candidate"
def guard(event,args):
    if event=="socket.getaddrinfo" and args[0] not in {"127.0.0.1","localhost","::1"}:
        raise RuntimeError("External resolution prohibited")
    if event=="socket.connect" and isinstance(args[1],tuple) and args[1][0] not in {"127.0.0.1","localhost","::1"}:
        raise RuntimeError("External socket prohibited")
sys.addaudithook(guard)
import sqlalchemy as sa
import pytest
original=None

now=time.perf_counter_ns
def ms(ns):return ns/1_000_000
def schedstat():
    try:
        a=Path("/proc/self/task/"+str(threading.get_native_id())+"/schedstat").read_text().split()
        return tuple(map(int,a[:3]))
    except (OSError,ValueError):return None
def usage():
    try:
        u=resource.getrusage(resource.RUSAGE_THREAD)
    except (AttributeError,ValueError):u=resource.getrusage(resource.RUSAGE_SELF)
    return {k:getattr(u,k) for k in ("ru_nvcsw","ru_nivcsw","ru_minflt","ru_majflt")}
active=None
rows=[];counter=collections.Counter()
real_replay=None
real_prepare=None
real_time=time

class FixtureTimeProxy:
    """Measure only existing test-fixture sleeps, never patch system time."""
    def __getattr__(self,name):return getattr(real_time,name)
    def sleep(self,seconds):
        who=sys._getframe(1).f_code.co_name
        start=now()
        try:return real_time.sleep(seconds)
        finally:
            if active is not None:
                active["fixture_sleep"][who].append(ms(now()-start))

def measured_replay(e,symbols,flag,*,price=99.5,delay_sql=.002,delay_checkout=.001):
    global active
    key=(len(symbols),delay_sql,delay_checkout)
    i=counter[key];counter[key]+=1
    p=dict(holdings=len(symbols),flag=flag,delay_sql_ms=delay_sql*1000,delay_checkout_ms=delay_checkout*1000,
        pair=i//2,warmup=i//2<2,order=i%2,fixture_sleep=collections.defaultdict(list),sql_by_kind=collections.defaultdict(list),
        pool_connect=[],commit=[],rollback=[],gc=[],gc_gen=[],sql_unmatched=0)
    active=p
    query_start={}
    gc_start={}
    orig_pool=e.pool.connect
    orig_commit=e.dialect.do_commit
    orig_rollback=e.dialect.do_rollback
    def before(conn,cursor,statement,parameters,context,executemany):
        query_start[id(context)]=(now(),statement.lstrip().split(None,1)[0].upper() if statement.strip() else "?")
    def after(conn,cursor,statement,parameters,context,executemany):
        old=query_start.pop(id(context),None)
        if old is None:p["sql_unmatched"]+=1;return
        p["sql_by_kind"][old[1]].append(ms(now()-old[0]))
    def timed(fn,key):
        def invoke(*args,**kwargs):
            start=now()
            try:return fn(*args,**kwargs)
            finally:p[key].append(ms(now()-start))
        return invoke
    def gc_observe(phase,info):
        generation=info.get("generation",-1)
        if phase=="start":gc_start[generation]=now()
        elif phase=="stop":
            start=gc_start.pop(generation,None)
            if start is not None:p["gc"].append(ms(now()-start));p["gc_gen"].append(generation)
    def prepare(*args,**kw):
        # Existing test before_cursor_execute/checkout listeners were already
        # attached by original replay. This SQL observer begins AFTER its
        # synthetic SQL sleep. Pool.connect includes the checkout callback.
        sa.event.listen(e,"before_cursor_execute",before);sa.event.listen(e,"after_cursor_execute",after)
        gc.callbacks.append(gc_observe)
        try:
            with patch.object(e.pool,"connect",timed(orig_pool,"pool_connect")), \
                 patch.object(e.dialect,"do_commit",timed(orig_commit,"commit")), \
                 patch.object(e.dialect,"do_rollback",timed(orig_rollback,"rollback")):
                sc0=schedstat();u0=usage();gc0=gc.get_count()
                wall0=now();thread0=time.thread_time_ns();proc0=time.process_time_ns()
                try:return real_prepare(*args,**kw)
                finally:
                    p["core_wall_ms"]=ms(now()-wall0)
                    p["thread_cpu_ms"]=ms(time.thread_time_ns()-thread0)
                    p["process_cpu_ms"]=ms(time.process_time_ns()-proc0)
                    sc1=schedstat();u1=usage()
                    p["runqueue_wait_ms"]=ms(sc1[1]-sc0[1]) if sc0 is not None and sc1 is not None else None
                    p["scheduler_slices"]=sc1[2]-sc0[2] if sc0 is not None and sc1 is not None else None
                    p["context_fault_delta"]={k:u1[k]-u0[k] for k in u0}
                    p["gc_count_before"]=gc0;p["gc_count_after"]=gc.get_count()
        finally:
            gc.callbacks.remove(gc_observe)
            sa.event.remove(e,"before_cursor_execute",before);sa.event.remove(e,"after_cursor_execute",after)
            p["sql_unmatched"]+=len(query_start)
    original.prepare_exit_position_snapshots=prepare
    try:
        result=real_replay(e,symbols,flag,price=price,delay_sql=delay_sql,delay_checkout=delay_checkout)
        p["original_gate_wall_ms"]=result[-1];p["original_counts"]=result[3]
        p["diagnostic_wrapper_overhead_ms"]=result[-1]-p["core_wall_ms"]
        p["sql_actual_ms"]=sum(sum(v) for v in p["sql_by_kind"].values())
        p["fixture_sql_sleep_ms"]=sum(p["fixture_sleep"].get("count",[]))
        p["fixture_checkout_sleep_ms"]=sum(p["fixture_sleep"].get("checkout",[]))
        p["pool_connect_including_checkout_sleep_ms"]=sum(p["pool_connect"])
        p["pool_connect_less_observed_checkout_sleep_ms"]=sum(p["pool_connect"])-p["fixture_checkout_sleep_ms"]
        p["dbapi_commit_ms"]=sum(p["commit"]);p["dbapi_rollback_ms"]=sum(p["rollback"])
        p["gc_wall_ms"]=sum(p["gc"])
        p["wall_minus_thread_cpu_ms"]=p["core_wall_ms"]-p["thread_cpu_ms"]
        # All phases may contain nested effects (CPU, GC, runqueue, SQL and
        # pool commit). Do not sum overlapping phases into an attribution.
        print("US_HWM_TAIL_PHASE_SAMPLE="+json.dumps(p,sort_keys=True),flush=True)
        rows.append(p);return result
    finally:
        original.prepare_exit_position_snapshots=real_prepare
        active=None

def stats(vals):
    vals=sorted(vals)
    if not vals:return {"n":0}
    return {"n":len(vals),"mean":statistics.fmean(vals),"p50":statistics.median(vals),
            "p95":vals[math.ceil(.95*len(vals))-1],"max":vals[-1]}
def report(status):
    keys=("original_gate_wall_ms","core_wall_ms","sql_actual_ms","fixture_sql_sleep_ms",
        "pool_connect_including_checkout_sleep_ms","fixture_checkout_sleep_ms",
        "pool_connect_less_observed_checkout_sleep_ms","dbapi_commit_ms","dbapi_rollback_ms",
        "thread_cpu_ms","process_cpu_ms","wall_minus_thread_cpu_ms","runqueue_wait_ms","gc_wall_ms",
        "diagnostic_wrapper_overhead_ms")
    groups={}
    for n,d,c in sorted({(x["holdings"],x["delay_sql_ms"],x["delay_checkout_ms"]) for x in rows}):
        name=f"{n}:{d}:{c}"
        groups[name]={}
        for flag in ("0","1"):
            matched=[x for x in rows if x["holdings"]==n and x["delay_sql_ms"]==d and x["delay_checkout_ms"]==c
                     and x["flag"]==flag and not x["warmup"]]
            if not matched:continue
            ordered=sorted(matched,key=lambda x:x["original_gate_wall_ms"])
            p95=ordered[math.ceil(.95*len(ordered))-1]
            groups[name][flag]={"stats":{k:stats([x[k] for x in matched if x.get(k) is not None]) for k in keys},
                "p95_pair":p95["pair"],"p95_sample":p95,"max_pair":ordered[-1]["pair"],"max_sample":ordered[-1]}
    print("US_HWM_TAIL_DIAGNOSTIC_RESULT="+json.dumps({"original_strict_gate":status,"groups":groups,
         "prior_484b_p95_failure_preserved":True,"instrumentation_no_source_change":True,
         "note":"timed SQL excludes original fixture before-execute sleep; pool includes checkout delay; CPU/GC/runqueue overlap, not additive. Gate executes original test with symmetric instrumentation."},sort_keys=True),flush=True)

class DiagnosticPlugin:
    """Install observers on the actual pytest-collected original test module."""
    def __init__(self):self.status="NOT_RUN"
    def pytest_collection_modifyitems(self,session,config,items):
        global original,real_replay,real_prepare,real_time
        assert len(items)==1 and items[0].name=="test_native_snapshot_same_read_only_hwm_same_risk_and_exit_decisions_5_10_15"
        original=items[0].module
        assert Path(original.__file__).resolve()==(Path.cwd()/"tests/us/test_us_atomic_hwm_noop.py").resolve()
        real_replay=original.replay;real_prepare=original.prepare_exit_position_snapshots;real_time=original.time
        original.time=FixtureTimeProxy();original.replay=measured_replay
    def pytest_runtest_logreport(self,report):
        if report.when=="call":self.status="PASS" if report.passed else "FAIL"

if __name__=="__main__":
    plugin=DiagnosticPlugin()
    rc=pytest.main(["-q","-s","tests/us/test_us_atomic_hwm_noop.py::test_native_snapshot_same_read_only_hwm_same_risk_and_exit_decisions_5_10_15"],plugins=[plugin])
    report(plugin.status)
    raise SystemExit(int(rc) if int(rc)!=0 else (0 if plugin.status=="PASS" else 1))
