"""Validation-only GC observer on matched whole proof calls.

No GC setting/threshold changes, no manual collect, no timing acceptance.
Observer events can perturb timing/allocation; only observed intervals.
"""
import gc
from time import perf_counter_ns,thread_time_ns
from threading import get_ident


def _sample(call,assert_exact):
    state=(gc.isenabled(),gc.get_threshold(),tuple(gc.callbacks))
    if not state[0]:raise AssertionError("preserve active GC")
    tid=get_ident();events=[];opened={};errors=[]
    def observe(phase,info):
        th=get_ident();gen=info["generation"];key=(th,gen)
        if phase=="start":
            if key in opened:errors.append("nested_generation")
            opened[key]=(perf_counter_ns(),thread_time_ns())
        elif phase=="stop":
            begin=opened.pop(key,None)
            if begin is None:errors.append("unmatched_stop");return
            events.append(dict(generation=gen,main_thread=th==tid,wall_ns=perf_counter_ns()-begin[0],
                thread_cpu_ns=thread_time_ns()-begin[1],collected=info["collected"],uncollectable=info["uncollectable"]))
    gc.callbacks.append(observe)
    try:result=call()
    finally:
        gc.callbacks.remove(observe)
        assert state==(gc.isenabled(),gc.get_threshold(),tuple(gc.callbacks))
    assert not errors and not opened
    assert_exact(result)
    return events


def compare_gc_observation(old,new,assert_exact):
    modes={"REBUILT":old,"TEMPLATE":new};rows={k:[] for k in modes}
    for i in range(12):
        order=("REBUILT","TEMPLATE") if i%2==0 else ("TEMPLATE","REBUILT")
        for tag in order:rows[tag].append(dict(pair=i+1,events=_sample(modes[tag],assert_exact)))
    summary={}
    for tag,group in rows.items():
        ev=[x for row in group for x in row["events"]]
        summary[tag]=dict(generation_counts={str(i):sum(x["generation"]==i for x in ev) for i in (0,1,2)},
            observed_gc_ms=sum(x["wall_ns"] for x in ev)/1e6,main_thread_gc_events=sum(x["main_thread"] for x in ev))
    return dict(gc_pairs=12,observed_gc=rows,gc_summary=summary,no_gc_config_or_manual_collection=True,
        diagnostic_only=True,no_causal_or_performance_acceptance=True)
