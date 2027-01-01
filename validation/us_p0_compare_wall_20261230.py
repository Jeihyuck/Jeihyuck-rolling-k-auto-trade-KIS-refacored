"""Pair actual measured wall rows; missing rows remain failure, never pass."""
import json, math, statistics, sys
PREFIX="US_P0_COMBINED_BENCHMARK="
def read(path):
    out={}
    with open(path,encoding="utf-8") as f:
        for line in f:
            if PREFIX not in line: continue
            try: row=json.JSONDecoder().raw_decode(line.split(PREFIX,1)[1])[0]
            except ValueError: continue
            key=(row["holdings"],row["scenario"],row["replicate"])
            if key in out: raise ValueError("duplicate sample: "+str(key))
            out[key]=row
    return out
def metric(row,key):
    if key.startswith("phase_"):
        v=row.get("latency_metrics",{}).get(key[len("phase_"):])
        return float(v)/1000 if v is not None else None
    if key.startswith("sql_"):
        return row.get("sql",{}).get(key[4:])
    return row.get(key)
def summary(rows, key):
    vals=sorted(float(metric(r,key)) for r in rows if metric(r,key) is not None)
    if not vals: return None
    return {"n":len(vals),"mean":statistics.mean(vals),"p50":statistics.median(vals),
            "p95":vals[math.ceil(.95*len(vals))-1],"max":vals[-1]}
a,b=map(read,sys.argv[1:3])
expected={(h,s,r) for h in (5,10,15) for s in ("no_trade","new","partial","delayed","restart")
          for r in range(4)}
keys=("candidate_symbols","exit_snapshots","exit_decisions","broker_calls","buy_qty","settled_qty")
conflicts=[k for k in a.keys()&b.keys() if any(a[k][x]!=b[k][x] for x in keys)]
print(json.dumps({"source":"isolated_scaled_forced_time_tick_NOT_operating_replay",
  "baseline_completed":len(a),"candidate_completed":len(b),
  "baseline_missing":[list(k) for k in sorted(expected-a.keys())],
  "candidate_missing":[list(k) for k in sorted(expected-b.keys())],
  "decision_conflicts":[list(k) for k in sorted(conflicts)],
  "groups":[{"holdings":h,"scenario":s,
    "baseline":{k:summary([a[q] for q in a if q[:2]==(h,s) and q[2]>0],k)
                for k in ("tick_wall_sec","steady_wall_sec","settlement_wall_sec","quote_count","sql_read","sql_write","phase_exit_engine_ms","phase_entry_engine_ms","phase_position_reconcile_ms","phase_order_route_ms","phase_unaccounted_ms")},
    "candidate":{k:summary([b[q] for q in b if q[:2]==(h,s) and q[2]>0],k)
                for k in ("tick_wall_sec","steady_wall_sec","settlement_wall_sec","quote_count","sql_read","sql_write","phase_exit_engine_ms","phase_entry_engine_ms","phase_position_reconcile_ms","phase_order_route_ms","phase_unaccounted_ms")}}
    for h in (5,10,15) for s in ("no_trade","new","partial","delayed","restart")]},sort_keys=True))
sys.exit(0 if a.keys()==expected and b.keys()==expected and not conflicts else 1)
