"""Validation-only reports. Missing or unsafe samples never count as passing."""
import json,math,os,statistics,sys
from pathlib import Path
root=Path(sys.argv[1]); kind=sys.argv[2]; fixture_rc=int(sys.argv[3])
def rows(side,marker):
    p=root/(side+".log")
    if not p.exists():return []
    result=[]
    for line in p.read_text(errors="replace").splitlines():
        if marker in line:
            try:result.append(json.JSONDecoder().raw_decode(line.split(marker,1)[1])[0])
            except ValueError:continue
    return result
def stats(v):
    v=sorted(v)
    return dict(n=len(v),mean=statistics.mean(v),p50=statistics.median(v),p95=v[math.ceil(.95*len(v))-1],max=max(v)) if v else {"n":0}
def bykey(r,keys):
    found={}
    for x in r:
        k=tuple(x[a] for a in keys)
        if k in found:raise ValueError(("duplicate measurement",k))
        found[k]=x
    return found
arms=("baseline","candidate")
out={"scope":"actual scheduled production Tick entrypoint + isolated PG + fake native broker; synthetic time/data, not KIS/home operation","kind":kind,"fixture_rc":fixture_rc,"overall_target_verified":False}
passed=fixture_rc==0
expected={(n,r) for n in (5,10,15) for r in (0,1,2,3)}
if kind in ("coverage","simultaneous"):
    marker="US_P0_COVERAGE_RESULT=" if kind=="coverage" else "US_P0_SIMULTANEOUS_RESULT="
    raw={s:rows(s,marker) for s in arms}
    tick={s:rows(s,"US_P0_COVERAGE_INTEGRATED=") for s in arms}
    exact=all(set(bykey(raw[s],("count","case_rep")))==expected for s in arms)
    out["complete"]=exact
    out["raw"]=raw
    out["timing"]={s:{str(n):stats([x["tick_wall_sec"] for x in tick[s] if x["count"]==n and x["case_rep"]>0]) for n in (5,10,15)} for s in arms}
    out["safety_zero_duplicate"]=exact and all(x.get("duplicate_orders")==0 for s in arms for x in raw[s])
    if kind=="coverage":
        out["candidate_skip_recovered"]=exact and all(all(not t["entry_blocked_after"] for t in x["skipped_ticks"]) for x in raw["candidate"])
        out["candidate_buy_acceptor_reached"]=exact and all(x["recovered_buy_reached_acceptor"] for x in raw["candidate"])
        out["candidate_max_gap_le_60"]=exact and all(float(x.get("max_gap_sec") or 1e99)<=60 for x in raw["candidate"])
        # A valid signal should reach risk after real evidence; no BUY required
        # if independent safety/strategy checks deny execution.
        passed=passed and out["candidate_skip_recovered"] and out["candidate_buy_acceptor_reached"] and out["candidate_max_gap_le_60"]
    else:
        out["candidate_buy_acceptor_reached"]=exact and all(x["buy_reached_acceptor"] for x in raw["candidate"])
        out["candidate_protective_send"]=exact and all(len(x["protection_sell_calls"])==1 for x in raw["candidate"])
        passed=passed and out["candidate_buy_acceptor_reached"] and out["candidate_protective_send"]
    passed=passed and exact and out["safety_zero_duplicate"]
else:
    stable={s:bykey(rows(s,"US_P0_SCHEDULED_NATIVE="),("count","case_rep","replicate")) for s in arms}
    expected_stable={(n,r,k) for n,r in expected for k in range(4)}
    marker={"buy":"US_P0_SCHEDULED_POSITIVE=","partial":"US_P0_MATRIX_PARTIAL=","full":"US_P0_MATRIX_FULL=","outage":"US_P0_MATRIX_OUTAGE="}[kind]
    events={s:bykey(rows(s,marker),("count","case_rep")) for s in arms}
    complete=all(set(stable[s])==expected_stable and set(events[s])==expected for s in arms)
    mismatch=[]
    common=set(stable["baseline"]) & set(stable["candidate"])
    for k in common:
        a,b=(stable[s][k] for s in arms)
        for f in ("decisions","candidate_symbols","broker_calls"):
            if a[f]!=b[f]:mismatch.append((k,f))
    keys={"buy":["broker_calls","filled_qty","duplicate_orders"],"partial":["requested","partial_cumulative","terminal_cumulative","remaining_position_qty","broker_calls","duplicate_orders"],"full":["requested","terminal_cumulative","remaining_position_qty","broker_calls","duplicate_orders"],"outage":["new_generation_verified","extra_orders","candidate_symbols"]}[kind]
    for k in set(events["baseline"]) & set(events["candidate"]):
        a,b=(events[s][k] for s in arms)
        for f in keys:
            if a[f]!=b[f]:mismatch.append((k,f))
    times={"buy":["buy_wall_sec","accepted_ready_to_fake_native_boundary_s"],"partial":["tick_wall_s","signal_to_fake_prehttp_s","settle_wall_s"],"full":["tick_wall_s","signal_to_fake_prehttp_s","settle_wall_s"],"outage":["stale_fence_wall_s","dead_fence_wall_s","restart_and_recovery_tick_s"]}[kind]
    out.update(complete=complete,decision_economic_mismatch=mismatch,
        stable={s:{str(n):stats([x["elapsed"] for x in stable[s].values() if x["count"]==n and not x["warmup"]]) for n in (5,10,15)} for s in arms},
        scenario={s:{str(n):{m:stats([x[m] for x in events[s].values() if x["count"]==n and x["case_rep"]>0]) for m in times} for n in (5,10,15)} for s in arms},
        metrics_raw={s:list(events[s].values()) for s in arms})
    # Target thresholds are synthetic only, and do not certify scheduling,
    # full-candidate evaluation policy or the operating PC.
    out["same_inputs_complete_parity"]=complete and not mismatch
    passed=passed and complete and not mismatch
out["validation_passed"]=passed
print("US_20261231_SAME_INPUT_REPORT="+json.dumps(out,sort_keys=True))
(root/"report.json").write_text(json.dumps(out,indent=2))
sys.exit(0 if passed else 1)
