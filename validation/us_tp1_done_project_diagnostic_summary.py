"""Validation-only done _project diagnostic. No re-ranking or acceptance."""
import ast,json,sys
from pathlib import Path

P="US_TP1_THIRD_BOUNDARY_PROFILE "
R="US_TP1_ACTUAL_THIRD_TERMINAL_REMAINDER_ONE "
D="US_TP1_DONE_PROJECT_DIAGNOSTIC "
def summarize(path):
    lines=Path(path).read_text().splitlines()
    results=[ast.literal_eval(s.split(R,1)[1]) for s in lines if s.startswith(R)]
    profiles=[json.loads(s.split(P,1)[1]) for s in lines if s.startswith(P)]
    traces=[json.loads(s.split(D,1)[1]) for s in lines if s.startswith(D)]
    assert len(results)==len(profiles)==len(traces)==12
    sig={k:v for k,v in results[0].items() if not k.endswith("_ms")}
    assert all({k:v for k,v in row.items() if not k.endswith("_ms")}==sig for row in results)
    assert (sig["confirmed"],sig["remaining_target"],sig["fresh_custody"],sig["real_orders"],sig["fourth_order"])==(3,0,1,0,0)
    assert sig["load"]==15 and sig["typed_done"] is True and sig["order_authorized"] is False
    wanted=[(v,i) for i in range(1,7) for v in (("B","C") if i%2 else ("C","B"))]
    assert [(p["variant"],p["sample"]) for p in profiles]==wanted==[(t["variant"],t["sample"]) for t in traces]
    assert all(t["gc_configuration_unchanged"] and t["diagnostic_only"] and t["no_performance_acceptance"] for t in traces)
    cases={"B":[],"C":[]};sql_signatures=[];sizes=[]
    for p,t in zip(profiles,traces):
        calls=t["projects"]
        assert len(calls)==4 and [x["project"] for x in calls]==[1,2,3,4] and all(x["phase"]=="TERMINAL" for x in calls)
        assert p["boundaries"]["done"]["callback_count"]["USStandardTP1ThirdFixture._project"]==4
        flat=[e for call in calls for e in call["gc_events"]]
        widest=max(calls,key=lambda x:x["largest_gap"]["gap_ms"])
        rec=dict(sample=p["sample"],project_wall_ms=[x["wall_ms"] for x in calls],
            project_main_thread_cpu_ms=[x["main_thread_cpu_ms"] for x in calls],
            project_cursor_ms=[x["cursor_ms"] for x in calls],project_cursor_counts=[x["cursor_count"] for x in calls],
            payload_bytes=[x["payload_bytes"] for x in calls],
            root_callback_delta=p["common_boundary_counts"]["done"]["root_callbacks"],
            root_callback_inclusive_ms=p["boundaries"]["done"]["callback_inclusive_ms"]["USStandardTP1SecondFixture._root"],
            project_source_callback_deltas=[x["common_source_delta"] for x in calls],
            gc_gen2_events=[e for e in flat if e["generation"]==2],
            largest_gap=dict(project=widest["project"],**widest["largest_gap"]),
            observed_gc_overlap_largest_gap=widest["observed_gc_overlap_largest_gap"])
        cases[t["variant"]].append(rec)
        sql_signatures.append(tuple(tuple((z["op"],z["shape"]) for z in x["sql"]) for x in calls))
        sizes.append(tuple(x["payload_bytes"] for x in calls))
    return dict(load=15,fixed_pairs=6,exact_economic_signature=sig,
        observed_project_calls_per_case=4,same_sql_shape_sequence_all_cases=all(x==sql_signatures[0] for x in sql_signatures),
        same_payload_byte_lengths_all_cases=all(s==sizes[0] for s in sizes),
        observed_no_market_source_callback_inside_project=all(not any(d.values()) for rows in cases.values() for row in rows for d in row["project_source_callback_deltas"]),
        cases=cases,prior_full_BC_run=53296102325,prior_load15_done_mean_B_ms=238.391,prior_load15_done_mean_C_ms=306.4875,
        prior_load15_done_p95_B_ms=274.585,prior_load15_done_p95_C_ms=359.465,
        retained_prior_disposition="HOLD",diagnostic_only=True,no_replacement_or_performance_acceptance=True,
        no_gc_tuning=True,no_retroactive_causal_claim=True,no_order_authorized=True)

if __name__=="__main__":
    print("US_TP1_DONE_PROJECT_DIAGNOSTIC_SUMMARY "+json.dumps(summarize(sys.argv[1]),sort_keys=True,separators=(",",":"),allow_nan=False),flush=True)
