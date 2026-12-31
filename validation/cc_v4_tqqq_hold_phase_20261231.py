"""Validation-only TQQQ native HOLD phase attribution, no product source changes.

Same actual test fixture and canonical HOLD route as strict benchmark.
Inclusive function and SQL/GC timings deliberately are not additive.
Only fixed isolated PG, existing network/transport audit hook.
"""
from contextlib import ExitStack
from collections import defaultdict
import gc,json,os,sys,time
from pathlib import Path
from unittest.mock import patch
import sqlalchemy as sa

sys.path.insert(0,str(Path.cwd()/"tests"/"compact_core_v4_db"))
from trader.compact_core_v4 import tqqq_hold_completion as hold,tqqq_protection as policy,tqqq_exit_ledger as ledger
from test_owned_tqqq_health import OwnedTQQQHealth
import test_tqqq_protection_hold_runtime as fixture

base=os.getenv("CC_V4_TQQQ_HEALTH_BASELINE")=="1"
assert os.getenv("CC_V4_ISOLATED_PG")=="1"
if not base:
    from trader.compact_core_v4 import tqqq_health_evidence as health

def main(rep):
    t=fixture.TQQQProtectionHold("test_gap_hold_releases_exact_claim_next_quote_sells_once")
    helper=OwnedTQQQHealth("test_same_input_native_hold_writer_critical_timing")
    t.setUp();cur={};samples=[]
    def before(conn,cursor,stmt,params,ctx,many):
        if cur:cur["sql_start"][id(ctx)]=time.perf_counter_ns()
    def after(conn,cursor,stmt,params,ctx,many):
        if not cur:return
        started=cur["sql_start"].pop(id(ctx),None)
        if started is None:raise AssertionError("unpaired SQL timing")
        ms=(time.perf_counter_ns()-started)/1e6
        op=stmt.lstrip().partition(" ")[0].upper()
        cur["sql_count"]+=1;cur["sql_ms"]+=ms
        cur["sql_max_ms"]=max(cur["sql_max_ms"],ms)
        cur["sql_by_op"][op]+=ms
        already_locked=cur["writer_lock"] is not None
        if "CC_V4_ISO_WRITER" in stmt.upper() and "FOR UPDATE" in stmt.upper():
            assert cur["writer_lock"] is None
            cur["writer_lock"]=time.perf_counter_ns();cur["writer_select_ms"]=ms
        if already_locked:cur["locked_sql_ms"]+=ms
    def commit(conn):
        if cur and cur["writer_lock"] is not None:
            cur["writer_ms"]=(time.perf_counter_ns()-cur["writer_lock"])/1e6
    def gc_phase(phase,info):
        if not cur:return
        if phase=="start":cur["gc_start"]=time.perf_counter_ns()
        elif phase=="stop" and cur["gc_start"] is not None:
            cur["gc_ms"]+=(time.perf_counter_ns()-cur["gc_start"])/1e6
            cur["gc_count"]+=1;cur["gc_start"]=None
    def traced(name,fn):
        def wrapped(*args,**kwargs):
            start=time.perf_counter_ns()
            try:return fn(*args,**kwargs)
            finally:
                if cur:
                    ms=(time.perf_counter_ns()-start)/1e6
                    cur["phase_inclusive_ms"][name]+=ms
                    cur["phase_max_call_ms"][name]=max(cur["phase_max_call_ms"][name],ms)
        return wrapped
    try:
        t.init()
        sa.event.listen(t.engine,"before_cursor_execute",before)
        sa.event.listen(t.engine,"after_cursor_execute",after)
        sa.event.listen(t.engine,"commit",commit)
        gc.callbacks.append(gc_phase)
        with ExitStack() as stack:
            stack.enter_context(patch.object(policy,"evaluate_tqqq_protection",traced("native_policy_eval",policy.evaluate_tqqq_protection)))
            stack.enter_context(patch.object(ledger,"first_exit",traced("prior_stage_pre",ledger.first_exit)))
            stack.enter_context(patch.object(hold,"first_exit",traced("prior_stage_locked",hold.first_exit)))
            stack.enter_context(patch.object(hold,"complete_protection_only_hold",traced("no_order_completion_inclusive",hold.complete_protection_only_hold)))
            if not base:
                stack.enter_context(patch.object(health,"evaluate_tqqq_protection",traced("health_policy_re_evaluation",health.evaluate_tqqq_protection)))
                stack.enter_context(patch.object(health,"prepare_hold_health",traced("health_prepare_outside_writer",health.prepare_hold_health)))
                stack.enter_context(patch.object(health,"build_hold_health",traced("health_locked_seal",health.build_hold_health)))
            from datetime import timedelta
            for i in range(21):
                t.now+=timedelta(seconds=1)
                claim=helper.native_claim(t,"50.70")
                cur.update(sql_start={},sql_count=0,sql_ms=0.,sql_max_ms=0.,sql_by_op=defaultdict(float),
                    writer_lock=None,writer_select_ms=None,writer_ms=None,locked_sql_ms=0.,
                    gc_start=None,gc_ms=0.,gc_count=0,phase_inclusive_ms=defaultdict(float),phase_max_call_ms=defaultdict(float))
                start=time.perf_counter_ns();cpu=time.process_time_ns()
                result=t.reserve(claim,"50.70",attempt=f"phase-{i}")
                elapsed=(time.perf_counter_ns()-start)/1e6;cpu_ms=(time.process_time_ns()-cpu)/1e6
                assert result.status=="TQQQ_NATIVE_PROTECTION_HOLD_RECORDED"
                assert cur["sql_count"]==12 and not cur["sql_start"] and cur["writer_ms"] is not None
                assert 0<cur["writer_ms"]<=elapsed
                row={k:v for k,v in cur.items() if k not in ("sql_start","writer_lock","gc_start")}
                row.update(total_ms=elapsed,cpu_ms=cpu_ms,rep=rep,index=i,baseline=base)
                cur.clear()
                if not base:assert t.event(claim)["coverage_proof"] is not None
                if i:samples.append(row)
        assert len(samples)==20 and t.count(t.g.reservations)==0
        for row in samples:
            print("V4_TQQQ_PHASE_SAMPLE="+json.dumps(row,sort_keys=True),flush=True)
    finally:
        if gc_phase in gc.callbacks:gc.callbacks.remove(gc_phase)
        for name,fn in (("before_cursor_execute",before),("after_cursor_execute",after),("commit",commit)):
            if sa.event.contains(t.engine,name,fn):sa.event.remove(t.engine,name,fn)
        t.tearDown();t.doCleanups()

if __name__=="__main__":
    main(int(sys.argv[1]))
