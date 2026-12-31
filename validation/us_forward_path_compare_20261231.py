"""Complete same-input profile, not source change or performance acceptance."""
import json,math,statistics,sys
from pathlib import Path
root=Path(sys.argv[1]);count=int(sys.argv[2]);rc=int(sys.argv[3])
arms=("base","candidate")
def rows(arm,mark):
    out={}
    for line in (root/(arm+".log")).read_text(errors="replace").splitlines():
        if mark not in line:continue
        try:r=json.JSONDecoder().raw_decode(line.split(mark,1)[1])[0]
        except ValueError:continue
        key=(r["count"],r["delay_ms"],r["case_rep"])
        assert key not in out,("duplicate result",key,arm,mark)
        out[key]=r
    return out
def stats(v):
    v=sorted(v);return dict(n=len(v),mean=statistics.mean(v),p50=statistics.median(v),p95=v[math.ceil(.95*len(v))-1],max=v[-1]) if v else {"n":0}
data={a:rows(a,"US_NATIVE_FORWARD_PROFILE=") for a in arms}
econ={a:rows(a,"US_NATIVE_FORWARD_ECONOMICS=") for a in arms}
expected={(count,delay,rep) for delay in (0,20) for rep in range(4)}
complete=all(set(data[a])==expected and set(econ[a])==expected for a in arms)
parity=complete and all(econ["base"][k]==econ["candidate"][k] and data["base"][k]["decision"]==data["candidate"][k]["decision"] and data["base"][k]["orders"]==data["candidate"][k]["orders"] and data["base"][k]["posts"]==data["candidate"][k]["posts"] for k in expected)
def success(r):
    return bool(r["profile"]["callback_to_submitted_ms"] is not None and r["profile"]["submitted_to_boundary_ms"] is not None and r["orders"]==[{"status":"ACK","reason":None,"broker_submit":None}] and r["posts"]==[["SELL","AAPL",1,104.]])
complete=complete and all(success(data[a][k]) for a in arms for k in expected)
report={"count":count,"fixture_rc":rc,"complete":complete,"economic_parity":parity,"timing":{}}
for delay in (0,20):
    cur={}
    for a in arms:
        samples=[x["profile"] for (_,d,_),x in data[a].items() if d==delay]
        metrics={field:stats([x[field] for x in samples if x[field] is not None]) for field in ("route_to_boundary_ms","callback_to_submitted_ms","submitted_to_boundary_ms")}
        phases={}
        for phase in ("pre_http_callback_started","claim_submitted"):
            sql_types=sorted({k for x in samples for k in x["phase_sql"][phase]})
            methods=sorted({k for x in samples for k in x["methods"][phase]})
            phases[phase]=dict(sql_count=stats([sum(v["count"] for v in x["phase_sql"][phase].values()) for x in samples]),
              native_sql_wall_ms=stats([sum(v["wall_ms"] for v in x["phase_sql"][phase].values()) for x in samples]),
              fixture_delay_ms=stats([sum(v["fixture_ms"] for v in x["phase_sql"][phase].values()) for x in samples]),
              sql_types={k:dict(count=stats([x["phase_sql"][phase].get(k,{}).get("count",0) for x in samples]),
                                wall_ms=stats([x["phase_sql"][phase].get(k,{}).get("wall_ms",0) for x in samples])) for k in sql_types},
              commits=stats([x["phase_commits"][phase]["wall_ms"] for x in samples]),
              checkout_count=stats([x["phase_checkouts"][phase]["count"] for x in samples]),
              checkout_wall_ms=stats([x["phase_checkouts"][phase]["wall_ms"] for x in samples]),
              methods={k:dict(count=stats([x["methods"][phase].get(k,{}).get("count",0) for x in samples]),
                              inclusive_wall_ms=stats([x["methods"][phase].get(k,{}).get("inclusive_wall_ms",0) for x in samples])) for k in methods},
              observed_blocked=sum(x["phase_waits"][phase]["blocked"] for x in samples))
        cur[a]=dict(metrics=metrics,phases=phases)
    report["timing"][delay]=cur
report["same_input_success"]=bool(complete and parity and rc==0)
report["scope"]="actual native TP1 producer+JIT+Router and Stage4 worker PG, fake broker. Same controls; diagnostics only, no operating latency claim; inclusive method times not additive."
(root/"report.json").write_text(json.dumps(report,indent=2))
print("US_NATIVE_FORWARD_PAIRED_REPORT="+json.dumps(report,sort_keys=True),flush=True)
sys.exit(0 if report["same_input_success"] else 1)
