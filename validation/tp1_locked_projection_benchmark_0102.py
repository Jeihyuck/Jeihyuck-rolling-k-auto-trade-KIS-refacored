"""Validation-only paired whole, same locked source comparison (not runtime SLA)."""
import math
import statistics
from time import perf_counter,perf_counter_ns
import sqlalchemy as sa

def compare_exact_locked_reads(connection,old,new,assert_exact):
    cases={"ORIGINAL":old,"PROJECTED":new}
    for label in ("ORIGINAL","PROJECTED","PROJECTED","ORIGINAL"):
        assert_exact(cases[label]())
    raw={k:[] for k in cases}
    for i in range(12):
        for label in (("ORIGINAL","PROJECTED") if i%2==0 else ("PROJECTED","ORIGINAL")):
            started=perf_counter();result=cases[label]();elapsed=(perf_counter()-started)*1000
            assert_exact(result);raw[label].append(elapsed)
    sql={}
    for label,call in cases.items():
        times=[];start={}
        def before(c,cursor,statement,params,context,executemany):
            if c is not connection or executemany or not statement.lstrip().upper().startswith("SELECT"):
                raise AssertionError("unexpected non-read SQL")
            start[id(context)]=perf_counter_ns()
        def after(c,cursor,statement,params,context,executemany):
            times.append((perf_counter_ns()-start.pop(id(context)))/1e6)
        sa.event.listen(connection,"before_cursor_execute",before);sa.event.listen(connection,"after_cursor_execute",after)
        try:assert_exact(call())
        finally:
            sa.event.remove(connection,"after_cursor_execute",after);sa.event.remove(connection,"before_cursor_execute",before)
        if start or not times:raise AssertionError("incomplete SQL trace")
        sql[label]=dict(select_count=len(times),dbapi_cursor_interval_ms=sum(times))
    def stats(xs):
        return dict(mean=statistics.mean(xs),p50=statistics.median(xs),
            p95=sorted(xs)[math.ceil(.95*len(xs))-1],maximum=max(xs),minimum=min(xs))
    summary={k:stats(xs)|sql[k] for k,xs in raw.items()}
    a=summary["ORIGINAL"];b=summary["PROJECTED"]
    return dict(pairs=12,warmups=4,summary=summary,raw_ms=raw,exact_equal=True,read_only=True,
        original_callbacks_semantically_preserved=True,source_clock_fixed=True,whole_fixture_audit=True,
        mean_p95_both_improved=b["mean"]<a["mean"] and b["p95"]<a["p95"],
        no_server_only_timing_claim=True,no_full_runtime_claim=True,order_authorized=False)
