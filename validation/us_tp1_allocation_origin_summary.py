"""Compare fixed instrumented native lifecycle pairs without performance gate."""
import json,sys
from pathlib import Path
from collections import Counter,defaultdict
from us_tp1_done_project_diagnostic_summary import summarize as prior_summarize
MARK="US_TP1_ALLOCATION_ORIGIN_DIAGNOSTIC "
def summarize(path):
    previous=prior_summarize(path)
    lines=Path(path).read_text().splitlines()
    rows=[json.loads(s[len(MARK):]) for s in lines if s.startswith(MARK)]
    wanted=[(v,i) for i in range(1,7) for v in (("B","C") if i%2 else ("C","B"))]
    assert len(rows)==12 and [(r["variant"],r["sample"]) for r in rows]==wanted
    cases={"B":[],"C":[]}
    for row in rows:
        assert row["gc_configuration_unchanged"] and row["observer_perturbs_timing"] and row["no_performance_acceptance"]
        assert row["tracked_list_disappearance_is_not_death"] and row["known_deaths_not_total_gc_collected"]
        assert row["birth_capture_scope"]=="statement_template_build_only" and row["tracked_list_census_scope"]=="actual_done_project_only"
        assert row["previous_timeout"]==53299126849
        assert all(c["phase"]=="statement_template_build" or not c["first_weakref_observed_by_type"] for c in row["calls"])
        assert all(not e["tracked_list_census_performed"] or e["boundary"]=="done" and e["done_project"] is not None for e in row["gen2_events"])
        assert row["done_projects"]==[1,2,3,4]
        phase={}
        for call in row["calls"]:
            p=phase.setdefault(call["phase"],dict(calls=0,observed_original_wall_ms=0.0,observed_original_thread_cpu_ms=0.0,
                first_weakrefs=0,new_visible=0,first_weakrefs_by_type=Counter(),direct_roots=Counter(),by_boundary=Counter()))
            p["calls"]+=1;p["observed_original_wall_ms"]+=call["original_wall_ms"];p["observed_original_thread_cpu_ms"]+=call["original_thread_cpu_ms"]
            p["first_weakrefs"]+=sum(call["first_weakref_observed_by_type"].values());p["new_visible"]+=sum(call["new_visible_by_exact_type"].values())
            p["first_weakrefs_by_type"].update(call["first_weakref_observed_by_type"]);p["direct_roots"].update(call["direct_new_template_root_types"])
            p["by_boundary"][call["boundary"]]+=1
        for p in phase.values():p["first_weakrefs_by_type"]=p["first_weakrefs_by_type"].most_common(15)
        if row["variant"]=="C":
            assert phase["statement_template_build"]["calls"]==93 and phase["statement_template_build"]["by_boundary"]["done"]==2
        else:assert "statement_template_build" not in phase
        done=[e for e in row["gen2_events"] if e["boundary"]=="done"]
        project=[e for e in done if e["done_project"] is not None]
        cases[row["variant"]].append(dict(sample=row["sample"],phases=phase,gen2_all_count=len(row["gen2_events"]),
            done_gen2_events=done,project_gen2_events=project,
            exact_weakrefs_still_alive=row["exact_weakrefs_still_alive"],total_first_weakref_observations=row["total_first_weakref_observations"]))
    return dict(exact_previous_project_observation=previous,allocation_cases=cases,load=15,fixed_pairs=6,
        original_prior_done_diagnostic_run=53297534081,prior_broad_instrumentation_timeout=53299126849,retained_previous_full_disposition="HOLD",
        source_type_observation_only=True,no_gc_tuning=True,no_performance_acceptance=True,no_retroactive_causal_claim=True,no_order_authorized=True)
if __name__=="__main__":
    print("US_TP1_ALLOCATION_ORIGIN_SUMMARY "+json.dumps(summarize(sys.argv[1]),sort_keys=True,separators=(",",":"),allow_nan=False),flush=True)
