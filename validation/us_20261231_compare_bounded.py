"""Same-input #844 exact integrated source vs earlier union. No live broker."""
import json, math, statistics, sys
from pathlib import Path
folder=Path(sys.argv[1]);unavailable=bool(int(sys.argv[2]));rc=int(sys.argv[3])
counts=(5,10,15); reps=range(4); expected={(n,r) for n in counts for r in reps}
def load(name):
    records={}
    for line in (folder/(name+".log")).read_text().splitlines():
        if not line.startswith("US_BOUNDED_NATIVE_PROBE="):continue
        row=json.loads(line.split("=",1)[1]);key=(row["count"],row["case_rep"])
        if key in records:raise RuntimeError("duplicate measurement "+repr(key))
        records[key]=row
    return records
prior,candidate=load("prior"),load("candidate")
complete=set(prior)==set(candidate)==expected
def stats(vals):
    vals=sorted(x for x in vals if isinstance(x,(float,int)) and math.isfinite(x))
    return dict(n=len(vals),mean=statistics.fmean(vals),p50=statistics.median(vals),
                p95=vals[max(0,math.ceil(.95*len(vals))-1)],max=max(vals)) if vals else dict(n=0)
bad=[]
for key in expected&set(prior)&set(candidate):
    p,c=prior[key],candidate[key]
    if p["proposed"] or not c["proposed"] or p["unavailable"]!=unavailable or c["unavailable"]!=unavailable:
        bad.append((key,"wrong exact source arm"));continue
    same=p["posts"]==c["posts"]
    safe=(same and not c["first_posts"] and c["reader_reaped"] is True and c["first_reason"]=="US_PRE_ROUTE_NATIVE_BALANCE_UNAVAILABLE"
          and c["scheduler_parent_ast_tested"] is True and len({tuple(x) for x in c["posts"]})==len(c["posts"])
          and not any(x[0]=="BUY" for x in p["posts"]+c["posts"]) and c["first_wall_virtual"]<22
          and p["first_wall_virtual"]>=65)
    if unavailable:
        safe=safe and not c["posts"] and c["end_qualified"]==0 and not c["end_authoritative"]
    else:
        safe=(safe and c["posts"]==[["SELL","AAPL",6,89.82]] and c["prewarm_calls"]==1==p["prewarm_calls"]
              and c["end_qualified"]==key[0] and c["end_authoritative"] and c["end_full_roster"]
              and c["actual_native_full_roster_gap_sec"] is not None and 0<=c["actual_native_full_roster_gap_sec"]<=60
              and c["signal_to_fake_http_virtual"]<60)
    if not safe:bad.append((key,"safety/decision/coverage mismatch"))
paths=("first_wall_virtual","first_wall_actual","total_path_actual","next_wall_virtual",
       "signal_to_fake_http_virtual","actual_native_full_roster_gap_sec","full_observation_gap_sec","native_calls")
timing={arm:{str(n):{k:stats([row.get(k) for (count,rep),row in records.items()
                  if count==n and rep>0]) for k in paths} for n in counts} for arm,records in (("prior",prior),("candidate",candidate))}
result=dict(prior_cases=len(prior),candidate_cases=len(candidate),complete=complete,fixture_rc=rc,
    same_input_safety_and_decision_parity=complete and not bad,issues=bad,
    true_source_unavailable=unavailable,measured_same_work_timing=timing,
    specific_65s_available_full_roster_gap_pass=(not unavailable and complete and not bad),
    unavailable_full_roster_status=("UNVERIFIED_NO_NATIVE_SOURCE" if unavailable else "NATIVE_CURRENT_ROSTER_EVALUATED"),
    overall_target_verified=False,actual_complete_home_session_loop_exercised=False,
    scope="prior exact union vs #844 added exact union; actual Tick/PG/native WS with fake source; parent scheduler AST+cadence and serial actual isolated Tick recovery, virtual 5x artificial source delay; no live KIS")
result["validation_passed"]=complete and not bad and rc==0
print("US_20261231_BOUNDED_EXACT_REPORT="+json.dumps(result,sort_keys=True))
raise SystemExit(0 if result["validation_passed"] else 1)
