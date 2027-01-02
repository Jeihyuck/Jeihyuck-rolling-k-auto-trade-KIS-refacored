"""Validation-only exact terminal _project interval and GC observation.

Fixed paired diagnostic, not another timing acceptance. No SQL params, raw
native fields, credentials, forced collection, or GC settings change.
"""
from hashlib import sha256
from time import perf_counter_ns,thread_time_ns
from threading import get_ident
from unittest.mock import patch
import gc
import sqlalchemy as sa
from trader.compact_core_v4.us_standard_tp1_third_fixture import USStandardTP1ThirdFixture


def observe_done_project(fixture,invoke):
    states=(gc.isenabled(),gc.get_threshold(),tuple(gc.callbacks))
    if not states[0]:raise AssertionError("original GC must remain enabled")
    engine=fixture.engine;main=get_ident();active=[];traces=[];errors=[]
    orig=USStandardTP1ThirdFixture._project

    def on_gc(phase,info):
        if not active:return
        record=active[-1];key=(get_ident(),info["generation"])
        if phase=="start":
            if key in record["gc_open"]:errors.append("duplicate GC start")
            record["gc_open"][key]=(perf_counter_ns(),thread_time_ns())
        elif phase=="stop":
            start=record["gc_open"].pop(key,None)
            if start is None:errors.append("unmatched GC stop");return
            w=perf_counter_ns();cpu=thread_time_ns()
            record["gc"].append(dict(generation=key[1],main_thread=key[0]==main,
                start_ms=(start[0]-record["start"])/1e6,end_ms=(w-record["start"])/1e6,
                wall_ms=(w-start[0])/1e6,thread_cpu_ms=(cpu-start[1])/1e6,
                collected=info["collected"],uncollectable=info["uncollectable"]))

    def before(c,cursor,sql,params,context,executemany):
        if not active:return
        record=active[-1];key=id(context)
        if executemany or key in record["sql_open"]:errors.append("unexpected project SQL boundary")
        normalized=" ".join(sql.split())
        shape=sha256(normalized.encode("utf-8")).hexdigest()[:16]
        now=perf_counter_ns()
        record["sql_open"][key]=(now,thread_time_ns(),shape,normalized.split(" ",1)[0].upper())

    def after(c,cursor,sql,params,context,executemany):
        if not active:return
        record=active[-1];key=id(context)
        started=record["sql_open"].pop(key,None)
        if started is None:errors.append("unmatched project cursor");return
        now=perf_counter_ns();cpu=thread_time_ns()
        record["sql"].append(dict(shape=started[2],op=started[3],
            start_ms=(started[0]-record["start"])/1e6,end_ms=(now-record["start"])/1e6,
            cursor_ms=(now-started[0])/1e6,cursor_thread_cpu_ms=(cpu-started[1])/1e6))

    def wrapped(instance,c,proof,phase,*a,**kw):
        if active:raise AssertionError("unexpected nested _project")
        before_source=dict(fixture._common_source_counts)
        payload_bytes=len(proof.body.encode("utf-8"))
        rec=dict(index=len(traces)+1,phase=phase,payload_bytes=payload_bytes,gc=[],sql=[],gc_open={},sql_open={})
        # Time original body only; observer construction is outside duration.
        rec["start"]=perf_counter_ns();cpu_start=thread_time_ns();active.append(rec)
        try:return orig(instance,c,proof,phase,*a,**kw)
        finally:
            end=perf_counter_ns();cpu_end=thread_time_ns()
            assert active.pop() is rec
            if rec["gc_open"] or rec["sql_open"]:errors.append("unfinished project observer")
            wall=(end-rec["start"])/1e6
            sql=rec["sql"]
            gaps=[];last=0.0
            for index,item in enumerate(sql,1):
                gaps.append(dict(after_cursor=index-1,before_cursor=index,start_ms=last,end_ms=item["start_ms"],
                    gap_ms=max(0.0,item["start_ms"]-last)))
                last=item["end_ms"]
            gaps.append(dict(after_cursor=len(sql),before_cursor=None,start_ms=last,end_ms=wall,gap_ms=max(0.0,wall-last)))
            largest=max(gaps,key=lambda x:x["gap_ms"])
            overlap=[]
            for ev in rec["gc"]:
                span=max(0.0,min(largest["end_ms"],ev["end_ms"])-max(largest["start_ms"],ev["start_ms"]))
                if span>0:overlap.append(dict(generation=ev["generation"],main_thread=ev["main_thread"],overlap_ms=span,
                    observed_gc_wall_ms=ev["wall_ms"]))
            traces.append(dict(project=rec["index"],phase=phase,payload_bytes=payload_bytes,wall_ms=wall,
                main_thread_cpu_ms=(cpu_end-cpu_start)/1e6,cursor_ms=sum(x["cursor_ms"] for x in sql),
                cursor_count=len(sql),sql=sql,largest_gap=largest,gc_events=rec["gc"],observed_gc_overlap_largest_gap=overlap,
                common_source_delta={k:v-before_source[k] for k,v in fixture._common_source_counts.items()}))

    gc.callbacks.append(on_gc)
    sa.event.listen(engine,"before_cursor_execute",before);sa.event.listen(engine,"after_cursor_execute",after)
    try:
        with patch.object(USStandardTP1ThirdFixture,"_project",wrapped):
            result=invoke()
    finally:
        sa.event.remove(engine,"before_cursor_execute",before);sa.event.remove(engine,"after_cursor_execute",after)
        gc.callbacks.remove(on_gc)
        assert states==(gc.isenabled(),gc.get_threshold(),tuple(gc.callbacks))
    assert not errors and not active
    assert len(traces)==4 and all(x["phase"]=="TERMINAL" and x["cursor_count"]>0 for x in traces)
    return result,dict(projects=traces,gc_configuration_unchanged=True,diagnostic_only=True,
        no_server_or_scheduler_causal_claim=True,no_performance_acceptance=True,
        scope="exact original done _project calls, not projected root callbacks")
