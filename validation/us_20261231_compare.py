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
if kind in ("strategy_ws","strategy_ws_guarded"):
    records={s:bykey(rows(s,"US_P0_NATIVE_WS_STRATEGY="),("count","case_rep","replicate")) for s in arms}
    fills={s:bykey(rows(s,"US_P0_NATIVE_WS_FILL="),("count","case_rep")) for s in arms}
    expected_ticks={(n,r,k) for n,r in expected for k in range(4)}
    complete=all(set(records[s])==expected_ticks and set(fills[s])==expected for s in arms)
    mismatch=[]
    def exact_decision(row):
        return (row["candidate_symbols"],row["broker_calls"],
            [(x["input_symbols"],x["phase2_symbols"],x["blocked"],x["opportunities"],x["intents"]) for x in row["entry_observations"]],
            [(q["symbol"],q["exchange"],q["last"],q["bid"],q["ask"]) for q in row["ws_evidence"]])
    for k in set(records["baseline"]) & set(records["candidate"]):
        if exact_decision(records["baseline"][k])!=exact_decision(records["candidate"][k]):mismatch.append((k,"decision_or_quote"))
    for k in set(fills["baseline"]) & set(fills["candidate"]):
        if fills["baseline"][k]!=fills["candidate"][k]:mismatch.append((k,"native_fill"))
    def proof_ok(x,arm):
        evidence=x["ws_evidence"]
        return (len(evidence)==8 and all(q["bid"]>0 and q["ask"]>=q["bid"] and 0<=q["age"]<=5 for q in evidence)
            and len(x["entry_observations"])>=1
            and len(x["entry_observations"][0]["phase2_symbols"])==8
            and (arm=="baseline" or all(q["native_clock_ok"] is True for q in evidence)))
    out.update(complete=complete,decision_economic_mismatch=mismatch,
        raw={s:list(records[s].values()) for s in arms},fills={s:list(fills[s].values()) for s in arms},
        actual_native_ws_proof=complete and all(proof_ok(x,s) for s in arms for x in records[s].values()),
        positive_strategy_native_fill=complete and all(x["filled_qty"]>0 and x["order_count"]==1 and
            x["duplicate_orders"]==0 and x["duplicate_fill_count"]==0 for s in arms for x in fills[s].values()),
        negative_control=complete and all(not x["broker_calls"] for s in arms for x in records[s].values() if x["kind"]=="negative"),
        timing={s:{str(n):{kind:dict(tick=stats([x["tick_wall_sec"] for x in records[s].values() if x["count"]==n and x["kind"]==kind and not x["warmup"]]),
               entry=stats([sum(q["elapsed"] for q in x["entry_observations"]) for x in records[s].values() if x["count"]==n and x["kind"]==kind and not x["warmup"]])) for kind in ("negative","positive")} for n in (5,10,15)} for s in arms})
    if kind=="strategy_ws_guarded":
        out["actual_current_parent_coverage"]=complete and all(x["parent_coverage"]["current_proof_required"] and x["parent_coverage"]["qualified"]==x["count"] and x["parent_coverage"]["authoritative"] for x in records["candidate"].values() if x["kind"]=="positive")
        passed=passed and out["actual_current_parent_coverage"]
    passed=passed and complete and not mismatch and out["actual_native_ws_proof"] and out["positive_strategy_native_fill"] and out["negative_control"]
elif kind=="strategy":
    records={a:bykey(rows(a,"US_P0_ACTUAL_STRATEGY="),("count","case_rep","replicate")) for a in arms}
    expected_strategy={(n,r,k) for n,r in expected for k in range(4)}
    exact=all(set(records[a])==expected_strategy for a in arms)
    mismatch=[]
    for k in set(records["baseline"]) & set(records["candidate"]):
        a,b=(records[x][k] for x in arms)
        def identity(r):
            return (r["candidate_symbols"],r["broker_calls"],[(x["input_symbols"],x["phase2_symbols"],x["blocked"],x["intents"]) for x in r["entry_observations"]])
        if identity(a)!=identity(b):mismatch.append(k)
    out.update(complete=exact,decision_economic_mismatch=mismatch,
         real_strategy=True,
         phase2_covered={a:{str(n):[len(x["entry_observations"][0]["phase2_symbols"]) if x["entry_observations"] else 0 for k,x in records[a].items() if k[0]==n] for n in (5,10,15)} for a in arms},
         timing={a:{str(n):dict(tick=stats([x["tick_wall_sec"] for x in records[a].values() if x["count"]==n and not x["warmup"]]),
             entry=stats([sum(q["elapsed"] for q in x["entry_observations"]) for x in records[a].values() if x["count"]==n and not x["warmup"]])) for n in (5,10,15)} for a in arms})
    passed=passed and exact and not mismatch and all(
        bool(x["entry_observations"]) and len(x["entry_observations"][0]["phase2_symbols"])==8 for a in arms for x in records[a].values())
elif kind in ("starvation_ready","starvation_writer_loss"):
    data={a:bykey(rows(a,"US_P0_PROTECTION_STARVATION="),("count","case_rep")) for a in arms}
    recovery={a:bykey(rows(a,"US_P0_PROTECTION_STARVATION_RECOVERY="),("count","case_rep")) for a in arms}
    exact=all(set(data[a])==expected for a in arms)
    recovery_exact=(all(set(recovery[a])==expected for a in arms) if kind=="starvation_ready"
                    else all(not recovery[a] for a in arms))
    def gap_ok(x):
        return (x["actual_first_callback_gap_sec"] is not None and
            float(x["actual_first_callback_gap_sec"])<=60 and x["qualified_evaluations"]==x["count"])
    def safety_ok(x):
        return x["worker_pid_alive"] and not any(o[0]=="BUY" for o in x["broker_calls"]) and (kind!="starvation_writer_loss" or not x["broker_calls"])
    out.update(complete=exact and recovery_exact, raw={a:list(data[a].values()) for a in arms},
        recovery={a:list(recovery[a].values()) for a in arms},
        virtual_delay_sec=65, virtual_not_operational_timing=True,
        candidate_qualified_60s=exact and all(gap_ok(x) for x in data["candidate"].values()),
        candidate_safety=exact and all(safety_ok(x) for x in data["candidate"].values()),
        recovery_candidate_acceptor=(recovery_exact and all(x["buy_reached_acceptor"] and x["all_candidates_seen"]
            and x["qualified_evaluations"]==x["count"] for x in recovery["candidate"].values())
            if kind=="starvation_ready" else None),
        timing={a:{str(n):dict(
            real_tick_wall=stats([x["real_tick_wall_seconds"] for x in data[a].values() if x["count"]==n and x["case_rep"]>0]),
            virtual_callback_gap=stats([x["actual_first_callback_gap_sec"] for x in data[a].values()
                if x["count"]==n and x["case_rep"]>0 and x["actual_first_callback_gap_sec"] is not None]),
            real_recovery_wall=stats([x["real_tick_wall_seconds"] for x in recovery[a].values() if x["count"]==n and x["case_rep"]>0]))
            for n in (5,10,15)} for a in arms})
    passed=passed and out["complete"] and out["candidate_qualified_60s"] and out["candidate_safety"] and (
        kind!="starvation_ready" or out["recovery_candidate_acceptor"])
elif kind in ("coverage","simultaneous"):
    marker="US_P0_COVERAGE_RESULT=" if kind=="coverage" else "US_P0_SIMULTANEOUS_RESULT="
    raw={s:rows(s,marker) for s in arms}
    tick={s:rows(s,"US_P0_COVERAGE_INTEGRATED=") for s in arms}
    exact=all(set(bykey(raw[s],("count","case_rep")))==expected for s in arms)
    out["complete"]=exact
    out["raw"]=raw
    out["timing"]={s:{str(n):stats([x["tick_wall_sec"] for x in tick[s] if x["count"]==n and x["case_rep"]>0]) for n in (5,10,15)} for s in arms}
    out["safety_zero_duplicate"]=exact and all(x.get("duplicate_orders")==0 for s in arms for x in raw[s])
    tick_keys=("count","case_rep","tick")
    indexed={s:bykey(tick[s],tick_keys) for s in arms}
    paired=set(indexed["baseline"]) & set(indexed["candidate"])
    out["matched_tick_timing"]={s:{str(n):stats([indexed[s][k]["tick_wall_sec"] for k in paired if k[0]==n and k[1]>0]) for n in (5,10,15)} for s in arms}
    out["matched_tick_timing_note"]="Matched ids only; decisions/authority may differ, not equal-work performance proof."
    if kind=="coverage":
        out["candidate_skip_recovered"]=exact and all(all(not t["entry_blocked_after"] for t in x["skipped_ticks"]) for x in raw["candidate"])
        out["candidate_buy_acceptor_reached"]=exact and all(x["recovered_buy_reached_acceptor"] for x in raw["candidate"])
        out["candidate_actual_native_quote_receipt"]=exact and all(any(t["native_price_receipts"]>0 and t["native_price_source_counts"].get("KIS_LIVE",0)>0 and t["qualified_evaluations"]==x["count"] for t in tick["candidate"] if t["count"]==x["count"] and t["case_rep"]==x["case_rep"]) for x in raw["candidate"])
        passed=passed and out["candidate_actual_native_quote_receipt"]
        out["candidate_max_gap_le_60"]=exact and all(x.get("max_gap_sec") is not None and float(x["max_gap_sec"])<=60 for x in raw["candidate"]) and all(x["qualified_evaluations"]==x["count"] for x in tick["candidate"] if x["full_roster"] and x["authoritative"] and x["tick"] not in {5,6,7}) and all(any(t["qualified_evaluations"]==x["count"] for t in tick["candidate"] if t["count"]==x["count"] and t["case_rep"]==x["case_rep"]) for x in raw["candidate"])
        negatives={s:bykey(rows(s,"US_P0_NEGATIVE_QUOTE="),("count","case_rep","defect")) for s in arms}
        expected_neg={(n,r,d) for n,r in expected for d in ("STALE","UNKNOWN_SOURCE")}
        out["negative_quote_safety"]=all(set(negatives[s])==expected_neg and all(x["qualified"]==0 and x["entry_blocked"] and not any(o[0]=="BUY" for o in x["broker_calls"]) for x in negatives[s].values()) for s in arms)
        passed=passed and out["negative_quote_safety"]
        # A valid signal should reach risk after real evidence; no BUY required
        # if independent safety/strategy checks deny execution.
        passed=passed and out["candidate_skip_recovered"] and out["candidate_buy_acceptor_reached"] and out["candidate_max_gap_le_60"]
    else:
        out["candidate_buy_acceptor_reached"]=exact and all(x["current_buy_acceptor_after_fresh_balance"] for x in raw["candidate"])
        out["candidate_initial_gate_valid"]=exact and all(x["coverage_gate_passed"] for x in raw["candidate"])
        out["candidate_protective_send"]=exact and all(len(x["protection_sell_calls"])==1 for x in raw["candidate"])
        passed=passed and out["candidate_buy_acceptor_reached"] and out["candidate_initial_gate_valid"] and out["candidate_protective_send"]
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
