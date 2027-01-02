"""Validation-only exact locked US continuation diagnostic profiler."""
from collections import Counter
import cProfile
import hashlib
import math
import pstats
import re
import statistics
import sys
from time import perf_counter,perf_counter_ns

import sqlalchemy as sa

def profile_exact_locked_read(connection,call,expected,assert_exact):
    """Five identical read repetitions, two warmup, one SQL count, one cProfile.

    Same isolated original writer transaction and fixed fixture source clock.
    Every successful return equals prior complete proof; no authority/callback
    changes. SQL timing means local DBAPI cursor event interval, not exclusive
    database server time; profile groups and CPU stack cumulative times overlap.
    """
    if not connection.in_transaction() or expected.order_authorized or expected.stage_completed:
        raise AssertionError("exact read-only locked source required")
    for _ in range(2): assert_exact(call())
    times=[]
    for _ in range(5):
        t=perf_counter();value=call();times.append((perf_counter()-t)*1000);assert_exact(value)
    events=[];pending={};shapes=Counter();groups=Counter();rows=Counter()
    def before(conn,cursor,statement,parameters,context,executemany):
        if conn is not connection or executemany or not statement.lstrip().upper().startswith("SELECT"):
            raise AssertionError("non-SELECT or unexpected connection in diagnostic")
        f=sys._getframe();wanted={"read_bounded_linked_inventory","locked_source","common_root",
            "common_leg","common_current","common_market_inventory","verify_root","verify_attempt","verify_current"}
        names=[]
        while f:
            if f.f_code.co_name in wanted:names.append(f.f_code.co_name)
            f=f.f_back
        key=">".join(reversed(names)) or "other"
        shape=re.sub(r"\\s+"," ",statement).strip()
        dig=hashlib.sha256(shape.encode("utf-8")).hexdigest()[:12]
        pending[id(context)]=(perf_counter_ns(),key,dig)
    def after(conn,cursor,statement,parameters,context,executemany):
        b,key,dig=pending.pop(id(context))
        events.append((key,dig,(perf_counter_ns()-b)/1e6))
        groups[key]+=1;shapes[dig]+=1
        if cursor.rowcount>=0:rows[key]+=cursor.rowcount
    sa.event.listen(connection,"before_cursor_execute",before)
    sa.event.listen(connection,"after_cursor_execute",after)
    try:
        t=perf_counter();value=call();trace_ms=(perf_counter()-t)*1000
    finally:
        sa.event.remove(connection,"before_cursor_execute",before)
        sa.event.remove(connection,"after_cursor_execute",after)
    assert_exact(value)
    if pending or not events or sum(groups.values())!=len(events) or sum(shapes.values())!=len(events):
        raise AssertionError("incomplete cursor events")
    prof=cProfile.Profile()
    t=perf_counter();prof.enable()
    try:value=call()
    finally:prof.disable()
    cpu_profile_wall_ms=(perf_counter()-t)*1000;assert_exact(value)
    stats=pstats.Stats(prof).stats
    top=[]
    for (file,line,name),(cc,nc,tt,ct,_) in sorted(stats.items(),key=lambda it:it[1][3],reverse=True)[:20]:
        top.append(dict(file=file.rsplit("/",1)[-1],line=line,name=name,primitive_calls=cc,total_calls=nc,
            own_ms=round(tt*1000,4),cumulative_ms=round(ct*1000,4)))
    focus=[]
    relevant={"read_locked_continuation","read_bounded_linked_inventory","locked_source","_primitive","_rows_digest",
        "_receipt_economics","_row_digest","decode","encode","digest","dump","deepcopy","_native_projection",
        "build_root","build_leg","build_current","common_root","common_leg","common_current",
        "common_market_inventory","hash_text","loads","dumps"}
    for (file,line,name),(cc,nc,tt,ct,_) in stats.items():
        if name in relevant:
            focus.append(dict(file=file.rsplit("/",1)[-1],line=line,name=name,primitive_calls=cc,total_calls=nc,
                own_ms=round(tt*1000,4),cumulative_ms=round(ct*1000,4)))
    totals=Counter()
    for key,dig,elapsed in events:totals[key]+=elapsed
    return dict(profile_only=True,source_clock_fixed=True,exact_equality=True,order_authorized=False,
        repetitions=5,warmup=2,p50_ms=statistics.median(times),p95_ms=sorted(times)[math.ceil(.95*len(times))-1],
        max_ms=max(times),mean_ms=statistics.mean(times),raw_ms=times,trace_ms=trace_ms,profile_wall_ms=cpu_profile_wall_ms,
        sql_count=len(events),sql_distinct_shapes=len(shapes),sql_counts_by_path=dict(groups),sql_rows_by_path=dict(rows),
        sql_top_shape_counts=shapes.most_common(10),cursor_interval_total_ms=sum(x[2] for x in events),
        cursor_interval_by_path_ms={k:round(v,4) for k,v in totals.items()},top_profile=top,
        focused_profile=sorted(focus,key=lambda r:r["cumulative_ms"],reverse=True),
        no_server_only_timing_claim=True,no_full_runtime_claim=True)
