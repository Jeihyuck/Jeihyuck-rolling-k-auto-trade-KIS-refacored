"""Validation-only same safety workload timing. No product fast path."""
import argparse,json,statistics,time,unittest
from trader.compact_core_v4.us_runner_stage_ledger import read_runner_stages
from tests.compact_core_v4.test_us_runner_native_proposal import runner_inputs
import test_us_pb1_hold_runtime as fixture

def run(n,arm,rep):
    h=fixture.USPB1HoldRuntime("test_3_10_20_30_holdings_hold_then_multi_stop_while_other_lanes_wait")
    h.setup_case(n)
    try:
        samples=[]
        with h.engine.begin() as db:
            writer=h.g._locked(db,h.g.writer,dict(market="US",account=h.account),"term")
            assert writer["epoch"]==h.s.epoch and writer["term"]==1
            for wave in range(4):
                for symbol in h.symbols:
                    _,a=runner_inputs(h.s,symbol=symbol,cycle="cycle-"+symbol)
                    st=a["stage"]
                    start=time.perf_counter_ns()
                    got=read_runner_stages(db,h.g,scope=h.s,symbol=symbol,cycle=st.cycle,
                        native_lifecycle=st.native_lifecycle,portfolio_epoch=st.portfolio_epoch,
                        contract_sha=st.contract_sha,outcomes=h.rt._sell.outcomes,events=h.rt._inbox.events)
                    samples.append((time.perf_counter_ns()-start)/1e6)
                    assert (got.partial,got.final)==("NOT_TRIGGERED","NOT_TRIGGERED")
        start=time.perf_counter_ns()
        sql=h.exercise_load(n)
        duration=(time.perf_counter_ns()-start)/1e6
        result=dict(arm=arm,rep=rep,load=n,samples=samples,mean=statistics.mean(samples),
            p50=statistics.median(samples),max_ms=max(samples),full_native_fixture_ms=duration,
            sql_per_hold=sql[0],sql_per_stop=sql[1],valid_hold=n-1,fake_stop=min(n-1,5),duplicates=0)
        print("RUNNER_SCOPED_COST",json.dumps(result,sort_keys=True),flush=True)
    finally:h.cleanup_case()

if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--load",type=int,required=True)
    p.add_argument("--arm",required=True);p.add_argument("--rep",type=int,required=True);a=p.parse_args()
    run(a.load,a.arm,a.rep)
