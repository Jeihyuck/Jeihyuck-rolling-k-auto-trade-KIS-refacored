"""Validation only: isolate allocation pressure in the exact common US proof reader.

No algorithm changes. Tracemalloc peak/live counts are instrumentation-dependent,
not allocations over time, speed measurements, or proof of production GC cause.
No forced collection, GC threshold change, or suppression.
"""
from collections import Counter
from pathlib import Path
from contextlib import contextmanager
from copy import deepcopy as stock_deepcopy
from datetime import date
from decimal import Decimal
import gc
import tracemalloc

import tp1_common_locked_continuation as outer
import tp1_common_orderless_continuation as pure
import tp1_common_us_read_projection as projection
import tp1_common_typed_contract_bridge as bridge


def _memory_sample(call,assert_exact):
    if tracemalloc.is_tracing():raise AssertionError("independent trace must start disabled")
    gc_state=(gc.isenabled(),gc.get_threshold(),tuple(gc.callbacks))
    tracemalloc.start(1)
    try:
        before=tracemalloc.take_snapshot()
        start=tracemalloc.get_traced_memory()[0]
        tracemalloc.reset_peak()
        result=call()
        # Read peak before snapshot and comparison allocate their own data.
        current,peak=tracemalloc.get_traced_memory()
        after=tracemalloc.take_snapshot()
        assert_exact(result)
        diffs=after.compare_to(before,"filename")
        selected=[]
        for d in diffs:
            if d.count_diff<=0 and d.size_diff<=0:continue
            filename=Path(d.traceback[0].filename).name
            selected.append(dict(file=filename,count_diff=d.count_diff,bytes_diff=d.size_diff))
        selected.sort(key=lambda x:(-x["bytes_diff"],-x["count_diff"],x["file"]))
        return dict(peak_above_start_bytes=max(0,peak-start),live_change_bytes=current-start,
            net_live_blocks=sum(d.count_diff for d in diffs),
            positive_filename_live_delta_blocks=sum(max(0,d.count_diff) for d in diffs),
            top_positive_live_by_filename=selected[:8])
    finally:
        tracemalloc.stop()
        assert gc_state==(gc.isenabled(),gc.get_threshold(),tuple(gc.callbacks))


@contextmanager
def _count_paths():
    # Plain wrappers, not Mock: no retained argument histories. Separate
    # deterministic counters from traced memory and ordinary wall timing.
    counters=Counter();saved=[]
    def swap(module,name,replacement):
        saved.append((module,name,getattr(module,name)));setattr(module,name,replacement)
    prim=outer._primitive;rows=outer._rows_digest;extract=outer._extract
    odump=outer.dump;pdump=pure.dump
    def primitive(v):
        counters["primitive_calls"]+=1
        counters["primitive_type_"+type(v).__name__]+=1
        return prim(v)
    def row_digest(v):
        counters["row_digest_calls"]+=1
        counters["row_digest_input_rows"]+=len(v)
        return rows(v)
    def row_extract(row,table):
        before_copy=counters["outer_deepcopy_top_calls"]
        result=extract(row,table);counters["extract_calls"]+=1
        if result is not None:
            counters["extract_returned_columns"]+=len(result)
            counters["extract_per_field_deepcopy_calls"]+=counters["outer_deepcopy_top_calls"]-before_copy
            counters["extract_exact_immutable_leaf_calls"]+=sum(
                type(v) in (type(None),bool,int,str,float,Decimal,date) for v in result.values())
        return result
    def make_dump(fn,where):
        def measured(v):
            raw=fn(v)
            counters[where+"_dump_calls"]+=1
            counters[where+"_dump_ascii_chars"]+=len(raw)
            return raw
        return measured
    def make_copy(fn,where):
        def measured(v,*a,**k):
            counters[where+"_deepcopy_top_calls"]+=1
            counters[where+"_deepcopy_input_"+type(v).__name__]+=1
            return fn(v,*a,**k)
        return measured
    try:
        swap(outer,"_primitive",primitive);swap(projection,"_primitive",primitive)
        swap(outer,"_rows_digest",row_digest);swap(outer,"_extract",row_extract)
        swap(outer,"dump",make_dump(odump,"outer"))
        swap(pure,"dump",make_dump(pdump,"pure"))
        swap(outer,"deepcopy",make_copy(outer.deepcopy,"outer"))
        swap(bridge,"deepcopy",make_copy(bridge.deepcopy,"bridge"))
        yield counters
    finally:
        for module,name,fn in reversed(saved):setattr(module,name,fn)


def profile_exact_allocations(original,projected,assert_exact):
    gc_state=(gc.isenabled(),gc.get_threshold(),tuple(gc.callbacks))
    assert gc_state[0] and not tracemalloc.is_tracing()
    variants={"ORIGINAL":original,"PROJECTED":projected}
    # One baseline warmup each. Preserve previously tested 12 ordinary wall
    # pairs in caller; no wall samples here under tracing or counters.
    for name in variants:assert_exact(variants[name]())
    blocks={"ORIGINAL":[],"PROJECTED":[]};counts={}
    for idx in range(3):
        order=("ORIGINAL","PROJECTED") if idx%2==0 else ("PROJECTED","ORIGINAL")
        for name in order:
            sample=_memory_sample(variants[name],assert_exact)
            blocks[name].append(dict(pair=idx+1,**sample))
    for name in variants:
        with _count_paths() as c:
            assert_exact(variants[name]())
        counts[name]=dict(sorted(c.items()))
    assert gc_state==(gc.isenabled(),gc.get_threshold(),tuple(gc.callbacks)) and not tracemalloc.is_tracing()
    return dict(tracemalloc_depth=1,pairs=3,profile_only=True,independent_counter_invocations=2,
        gc_enabled_unchanged=True,not_total_allocations=True,not_timing_or_release_evidence=True,
        tracemalloc=blocks,deterministic_path_counts=counts)
