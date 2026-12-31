"""Validation-only same safety workload timing. No product fast path."""
import argparse,json,statistics,time,unittest
from contextlib import ExitStack
from unittest.mock import patch
import sqlalchemy as sa
import trader.compact_core_v4.us_runner_stage_ledger as ledger_module
from trader.compact_core_v4.us_runner_stage_ledger import read_runner_stages
from tests.compact_core_v4.test_us_runner_native_proposal import runner_inputs
import test_us_pb1_hold_runtime as fixture

def run(n,arm,rep):
    h=fixture.USPB1HoldRuntime("test_3_10_20_30_holdings_hold_then_multi_stop_while_other_lanes_wait")
    h.setup_case(n)
    try:
        samples=[];phases=[];current=None
        def timed(name,fn):
            def wrapped(*a,**kw):
                wall=time.perf_counter_ns();cpu=time.process_time_ns()
                try:return fn(*a,**kw)
                finally:
                    if current is not None:
                        current[name+"_wall"]=current.get(name+"_wall",0)+(time.perf_counter_ns()-wall)/1e6
                        current[name+"_cpu"]=current.get(name+"_cpu",0)+(time.process_time_ns()-cpu)/1e6
            return wrapped
        def before_cursor(*args):
            if current is not None:current["cursor_start"]=time.perf_counter_ns()
        def after_cursor(*args):
            if current is not None:current["cursor_wall"]=current.get("cursor_wall",0)+(time.perf_counter_ns()-current.pop("cursor_start"))/1e6
        with h.engine.begin() as db:
            writer=h.g._locked(db,h.g.writer,dict(market="US",account=h.account),"term")
            assert writer["epoch"]==h.s.epoch and writer["term"]==1
            sa.event.listen(h.engine,"before_cursor_execute",before_cursor)
            sa.event.listen(h.engine,"after_cursor_execute",after_cursor)
            try:
                with ExitStack() as stack:
                    for name in ("runner_scoped_orphan","_runner_scoped_orphan_template","_foreign_runner_projection","_foreign_runner_proven",
                                 "_runner_stage_statement","_build_runner_stage_statement","_runner_values"):
                        fn=getattr(ledger_module,name,None)
                        if fn is not None:stack.enter_context(patch.object(ledger_module,name,timed(name,fn)))
                    stack.enter_context(patch.object(db,"execute",timed("execute",db.execute)))
                    for wave in range(4):
                        for symbol in h.symbols:
                            _,a=runner_inputs(h.s,symbol=symbol,cycle="cycle-"+symbol)
                            st=a["stage"];current={}
                            start=time.perf_counter_ns();cpu=time.process_time_ns()
                            got=read_runner_stages(db,h.g,scope=h.s,symbol=symbol,cycle=st.cycle,
                                native_lifecycle=st.native_lifecycle,portfolio_epoch=st.portfolio_epoch,
                                contract_sha=st.contract_sha,outcomes=h.rt._sell.outcomes,events=h.rt._inbox.events)
                            current["total_wall"]=(time.perf_counter_ns()-start)/1e6
                            current["total_cpu"]=(time.process_time_ns()-cpu)/1e6
                            current["execute_non_cursor_wall"]=current["execute_wall"]-current["cursor_wall"]
                            samples.append(current["total_wall"]);phases.append(current);current=None
                            assert (got.partial,got.final)==("NOT_TRIGGERED","NOT_TRIGGERED")
            finally:
                sa.event.remove(h.engine,"before_cursor_execute",before_cursor)
                sa.event.remove(h.engine,"after_cursor_execute",after_cursor)
        start=time.perf_counter_ns()
        sql=h.exercise_load(n)
        duration=(time.perf_counter_ns()-start)/1e6
        result=dict(arm=arm,rep=rep,load=n,samples=samples,mean=statistics.mean(samples),
            p50=statistics.median(samples),max_ms=max(samples),full_native_fixture_ms=duration,
            sql_per_hold=sql[0],sql_per_stop=sql[1],valid_hold=n-1,fake_stop=min(n-1,5),duplicates=0)
        print("RUNNER_SCOPED_COST",json.dumps(result,sort_keys=True),flush=True)
        print("RUNNER_SCOPED_PHASE_COST",json.dumps(dict(arm=arm,rep=rep,load=n,phases=phases),sort_keys=True),flush=True)
    finally:h.cleanup_case()

if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--load",type=int,required=True)
    p.add_argument("--arm",required=True);p.add_argument("--rep",type=int,required=True);a=p.parse_args()
    run(a.load,a.arm,a.rep)
