"""Validation-only paired actual typed US ordinal2 lifecycle measurement.

No product, real transport, actual credentials or stage authorization. Each
sample executes the complete existing native-shaped fake lifecycle, all
original adverse controls, exact shutdown/receipt/replay/late conflict. The
positive boundary sum excludes fixture waits/fault injections and source GET
setup; full fixture elapsed separately includes them.
"""
import math
import statistics
import unittest
import json
import os
from time import perf_counter
from contextlib import closing
import psycopg2
from test_us_tp1_ordinal2_candidate_0102 import NativeUSOrdinal2Candidate

FIELDS=("reserve_ms","arm_ms","fake_ms","ack_ms","receive_ms","receipt_ms")

def fresh_db():
    with closing(psycopg2.connect(host="127.0.0.1",port=5432,user="postgres",password="postgres",dbname="cc_v4_isolated")) as conn:
        conn.set_session(readonly=True)
        with conn.cursor() as cur:
            cur.execute("SELECT current_database(),current_user,current_setting('transaction_read_only'),current_setting('server_version_num')")
            name,user,ro,server=cur.fetchone()
            assert (name,user,ro)==("cc_v4_isolated","postgres","on") and server.startswith("16")
            cur.execute("SELECT tablename FROM pg_tables WHERE schemaname='public' ORDER BY tablename")
            assert not cur.fetchall(),"isolated fixture did not fully tear down"
def stats(samples):
    return dict(mean=statistics.mean(samples),p50=statistics.median(samples),
        p95=sorted(samples)[math.ceil(.95*len(samples))-1],maximum=max(samples),minimum=min(samples))

def run_benchmark():
    labels=("ORIGINAL","PROJECTED");cases={v:[] for v in labels}
    exact_signature=None;total=0
    def sample(variant,measured):
        nonlocal exact_signature,total
        fresh_db()
        case=NativeUSOrdinal2Candidate("test_selected_target3_dedicated_ordinal2_full_receipt_conservation")
        case._projection_benchmark_variant=variant
        suite=unittest.TestSuite([case]);t=perf_counter()
        result=unittest.TextTestRunner(verbosity=1).run(suite)
        fixture_wall_ms=(perf_counter()-t)*1000
        assert result.testsRun==1 and not result.skipped and result.wasSuccessful()
        native=case._projection_benchmark_result
        fixed={k:v for k,v in native.items() if not k.endswith("_ms")}
        if exact_signature is None:exact_signature=fixed
        assert fixed==exact_signature,"actual identical strategy/economic/fault signature"
        assert (fixed["target"],fixed["stage_cumulative"],fixed["remaining"],fixed["holding"],
            fixed["fake_sell"],fixed["actual_orders"],fixed["third_order"],fixed["product_stage_completed"],
            fixed["exact_atomic_rollbacks"],fixed["receipt_replay_unchanged"])==(3,3,0,1,2,0,0,False,9,True)
        timing={k:native[k] for k in FIELDS}
        timing["positive_boundaries_ms"]=sum(timing.values())
        timing["fixture_method_ms"]=native["elapsed_ms"]
        timing["full_fixture_wall_ms"]=fixture_wall_ms
        assert all(type(v) is float and math.isfinite(v) and v>=0 for v in timing.values())
        fresh_db();total+=1
        if measured:cases[variant].append(timing)
        print("US_ORDINAL2_ACTUAL_PROJECTION_SAMPLE",json.dumps(dict(variant=variant,measured=measured,
            fresh_before_after=True,exact_signature=True,timing=timing),sort_keys=True),flush=True)
    for label in ("ORIGINAL","PROJECTED","PROJECTED","ORIGINAL"):sample(label,False)
    for i in range(12):
        for label in labels if i%2==0 else tuple(reversed(labels)):sample(label,True)
    assert total==28 and all(len(x)==12 for x in cases.values())
    summary={label:{field:stats([x[field] for x in cases[label]]) for field in cases[label][0]} for label in labels}
    old=summary["ORIGINAL"]["positive_boundaries_ms"];new=summary["PROJECTED"]["positive_boundaries_ms"]
    print("US_ORDINAL2_ACTUAL_PROJECTION_BENCHMARK",json.dumps(dict(load=int(os.environ["CC_V4_TP1_LOAD"]),
        pairs=12,warmups=4,total_fresh_native_fixtures=total,summary=summary,raw=cases,exact_signature=exact_signature,
        positive_boundaries_are_separate_nonoverlapping_calls=True,not_wall_clock_between_order_and_fill=True,
        original_active_first_target_event_binding_residual=True,no_product=True,actual_orders=0,
        paired_positive_mean_p95_improved=new["mean"]<old["mean"] and new["p95"]<old["p95"]),sort_keys=True),flush=True)
