"""Validation-only exact matched B vs C third lifecycle report.

Performance HOLD is distinct from functional parity. No GC tuning, source
or authority inference; fixed predeclared load pairs, no selective exclusions.
"""
import ast,json,math,statistics,sys
from pathlib import Path

PROFILE="US_TP1_THIRD_BOUNDARY_PROFILE "
RESULT="US_TP1_ACTUAL_THIRD_TERMINAL_REMAINDER_ONE "
ADVERSE="US_TP1_THIRD_RAW_FINGERPRINT_ADVERSE "
PATH6=("reserve","arm","fake","ack","receive","drain")
ALL=("pre_source","reserve","arm","fake","native_book","ack","receive","drain","post_source","done")

def stats(xs):
    return dict(mean=statistics.mean(xs),p50=statistics.median(xs),
        p95=sorted(xs)[math.ceil(.95*len(xs))-1],maximum=max(xs),minimum=min(xs))

def read_log(path):
    lines=Path(path).read_text().splitlines()
    profiles=[json.loads(s.split(PROFILE,1)[1]) for s in lines if s.startswith(PROFILE)]
    results=[ast.literal_eval(s.split(RESULT,1)[1]) for s in lines if s.startswith(RESULT)]
    adverse=[json.loads(s.split(ADVERSE,1)[1]) for s in lines if s.startswith(ADVERSE)]
    assert len(profiles)==len(results)==25 and len(adverse)==1
    d=adverse[0]
    assert (d["prepare_denied"],d["linked_denied"],d["after_signal_denied"],d["late_after_final_raw_clock_denied"])==(9,7,2,2)
    assert d["all_restored"] is True and d["original_negative_controls_retained"] is True and d["order_authorized"] is False
    signature={k:v for k,v in results[0].items() if not k.endswith("_ms")}
    assert all({k:v for k,v in r.items() if not k.endswith("_ms")}==signature for r in results)
    assert (signature["target"],signature["confirmed"],signature["remaining_target"],signature["fresh_custody"],
        signature["real_orders"],signature["fourth_order"],signature["fake_sell"])==(3,3,0,1,0,0,3)
    assert signature["typed_done"] is True and signature["product_stage_completed"] is False and signature["order_authorized"] is False
    functional=profiles[0]
    assert (functional["variant"],functional["sample"],functional["adverse"],functional["common_union"])==("C",0,True,True)
    pairs={"B":{},"C":{}}
    for p in profiles[1:]:
        label=p["variant"];sample=p["sample"]
        assert label in pairs and sample not in pairs[label] and 1<=sample<=12 and p["adverse"] is False
        assert p["common_union"] is (label=="C") and set(p["boundaries"])==set(ALL)
        assert set(p["common_boundary_counts"])==set(ALL)
        for name,ct in p["common_boundary_counts"].items():
            assert ct["canonical_rows_digest_calls"]==ct["canonical_extract_calls"]==0 # timing pairs uninstrumented counters
            if label=="B":assert ct["template_graphs"]==ct["fresh_snapshot_attempts"]==0
            if label=="C":assert ct["fresh_snapshot_attempts"]==2*ct["template_graphs"]
        if label=="C":assert p["common_boundary_counts"]["reserve"]["template_graphs"]>0
        pairs[label][sample]=p
    assert all(sorted(v)==list(range(1,13)) for v in pairs.values())
    assert [(p["variant"],p["sample"]) for p in profiles[1:]]==[(v,i) for i in range(1,13) for v in (("B","C") if i%2 else ("C","B"))]
    per={}
    raw={}
    for label,by_id in pairs.items():
        vals=list(by_id.values())
        raw[label]={name:[v["boundaries"][name]["wall_ms"] for v in vals] for name in ALL}
        raw[label]["dispatch_through_receipt"]= [sum(v["boundaries"][name]["wall_ms"] for name in PATH6) for v in vals]
        raw[label]["all_ten_boundaries"]=[sum(v["boundaries"][name]["wall_ms"] for name in ALL) for v in vals]
        per[label]={k:stats(xs) for k,xs in raw[label].items()}
        per[label]["sql_counts"]={name:[v["boundaries"][name]["sql_count"] for v in vals] for name in ALL}
        per[label]["template_builds"]={name:[v["common_boundary_counts"][name]["template_graphs"] for v in vals] for name in ALL}
        per[label]["fresh_source_attempts"]={name:[v["common_boundary_counts"][name]["fresh_snapshot_attempts"] for v in vals] for name in ALL}
    b=per["B"];c=per["C"]
    faster=all(c[m][k]<b[m][k] for m in ("dispatch_through_receipt","all_ten_boundaries") for k in ("mean","p95"))
    ack_nonregression=c["ack"]["p95"]<=b["ack"]["p95"] and c["ack"]["maximum"]<=b["ack"]["maximum"]
    all_nonregression=all(c[name]["p95"]<=b[name]["p95"] for name in ALL)
    gate=faster and ack_nonregression and all_nonregression
    return dict(load=signature["load"],pairs=12,fresh_test_cases=24,functional_adverse_case=True,
        exact_economic_safety_signature=signature,raw_boundary_wall_ms=raw,summary=per,
        after_dynamic_source_controls=d,canonical_functional_boundary_counts=functional["common_boundary_counts"],
        same_actual_native_order_lifecycle=True,aggregate_mean_p95_improved=faster,ack_p95_max_nonregression=ack_nonregression,
        all_measured_boundary_p95_nonregression=all_nonregression,strict_performance_gate_pass=gate,
        performance_disposition="ISOLATED_MEAN_P95_PASS_ONLY" if gate else "HOLD",
        no_real_auth_or_product=True,not_full_tick_or_server_timing=True)

if __name__=="__main__":
    assert len(sys.argv)==2
    print("US_TP1_THIRD_COMMON_UNION_PAIRED_SUMMARY "+json.dumps(read_log(sys.argv[1]),sort_keys=True,separators=(",",":"),allow_nan=False),flush=True)
