"""Targeted actual ACK interval diagnostic; not a rerun performance gate.

Same prior tested isolated native ordinal2 fixture/variants, load15 because
prior paired sample 7 PROJECTED ACK was 71.45ms. All raw samples preserved;
do not overwrite previous uninstrumented P95, even if tail never recurs.
"""
import math
import statistics
import unittest
import json
import os
from tp1_us_ordinal2_projection_benchmark import fresh_db
from test_us_tp1_ordinal2_candidate_0102 import NativeUSOrdinal2Candidate


def stats(xs):
    return dict(mean=statistics.mean(xs),p50=statistics.median(xs),p95=sorted(xs)[math.ceil(.95*len(xs))-1],maximum=max(xs))
def run_ack_diagnostic():
    assert int(os.environ["CC_V4_TP1_LOAD"])==15
    labels=("ORIGINAL","PROJECTED");raw={label:[] for label in labels}
    exact_signature=None;sql_signature=None;total=0
    def sample(variant,measured):
        nonlocal exact_signature,sql_signature,total
        fresh_db()
        case=NativeUSOrdinal2Candidate("test_selected_target3_dedicated_ordinal2_full_receipt_conservation")
        case._projection_benchmark_variant=variant;case._ack_interval_diagnostic=True
        result=unittest.TextTestRunner(verbosity=1).run(unittest.TestSuite([case]))
        assert result.testsRun==1 and not result.skipped and result.wasSuccessful()
        fixed={k:v for k,v in case._projection_benchmark_result.items() if not k.endswith("_ms")}
        if exact_signature is None:exact_signature=fixed
        assert fixed==exact_signature
        trace=case._ack_interval_trace
        signature=tuple((q["checkout_ordinal"],q["kind"],q["shape"],q["path"]) for q in trace["sql"])
        fresh_db();total+=1
        print("US_ORDINAL2_ACK_GC_TRACE",json.dumps(dict(variant=variant,measured=measured,trace=trace,
            same_actual_economic_fault_signature=True,fresh_fixture=True),sort_keys=True),flush=True)
        if sql_signature is None:sql_signature=signature
        assert signature==sql_signature,"actual ACK SQL/path changed between variants"
        if measured:raw[variant].append(trace)
    for label in ("ORIGINAL","PROJECTED","PROJECTED","ORIGINAL"):sample(label,False)
    for i in range(12):
        for label in labels if i%2==0 else tuple(reversed(labels)):sample(label,True)
    assert total==28 and all(len(x)==12 for x in raw.values())
    keys=("wall_ms","main_thread_cpu_ms","wall_minus_thread_cpu_ms","cursor_wall_total_ms","noncursor_wall_residual_ms")
    summary={k:{field:stats([r[field] for r in rows]) for field in keys} for k,rows in raw.items()}
    tails={k:[dict(sample=i+1,wall_ms=r["wall_ms"],gc_events=r["gc_events"],alias_builder=r["alias_builder"],cursor_wall_total_ms=r["cursor_wall_total_ms"],
        noncursor_wall_residual_ms=r["noncursor_wall_residual_ms"],main_thread_cpu_ms=r["main_thread_cpu_ms"],
        max_cursor_ms=max(q["cursor_wall_ms"] for q in r["sql"]),witness=r["witness"],errors=r["witness_errors"])
        for i,r in enumerate(rows) if r["wall_ms"]>=30] for k,rows in raw.items()}
    print("US_ORDINAL2_ACK_GC_DIAGNOSTIC",json.dumps(dict(load=15,pairs=12,warmups=4,total=total,
        sql_count=len(sql_signature),exact_same_sql_shapes_path_sequence=True,sql_signature=sql_signature,
        summary=summary,observed_over_30ms=tails,original_uninstrumented_prior_P95_ms={"ORIGINAL":15.614792000008038,"PROJECTED":71.45027300003903},
        no_replacement_of_prior_performance=True,exact_signature=exact_signature,diagnostic_only=True,
        previous_instrumented_tail_ms=80.353443,previous_gap_ms=66.49202,gc_not_disabled_or_retuned=True,no_unobserved_causal_attribution=True,no_product=True,actual_orders=0),sort_keys=True),flush=True)
