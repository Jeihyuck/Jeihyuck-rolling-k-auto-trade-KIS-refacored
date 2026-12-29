"""Compare Stage4 actual cycle wall and phase timers; never add to Tick time."""
import json,math,statistics,sys
def parse(path):
    rows={};faults={}
    with open(path,encoding="utf-8") as f:
      for line in f:
        for prefix,store in (("US_P0_STAGE4_BENCHMARK=",rows),("US_P0_STAGE4_FAULT_RECOVERY=",faults)):
          if prefix not in line:continue
          try:r=json.JSONDecoder().raw_decode(line.split(prefix,1)[1])[0]
          except ValueError:continue
          key=(r["count"],r.get("replicate",-1))
          if key in store:raise ValueError("duplicate")
          store[key]=r
    return rows,faults
def stats(vals):
 v=sorted(vals)
 return None if not v else {"n":len(v),"mean":statistics.mean(v),"p50":statistics.median(v),"p95":v[math.ceil(.95*len(v))-1],"max":v[-1]}
a,af=parse(sys.argv[1]);b,bf=parse(sys.argv[2])
expected={(n,r) for n in (5,10,15) for r in range(4)}
expected_fault={(n,-1) for n in (5,10,15)}
conflicts=[k for k in a.keys()&b.keys() if any(a[k].get(f)!=b[k].get(f) for f in ("economics","unresolved","case"))]
out={"label":"actual_stage4_worker_cycle_synthetic_GET/SQL_delay_not_operating",
 "complete_baseline":len(a),"complete_candidate":len(b),"fault_baseline":len(af),"fault_candidate":len(bf),
 "conflicts":conflicts,"results":[]}
for n in (5,10,15):
 result={"fill_count":n}
 for lbl,rows in (("baseline",a),("candidate",b)):
  v=[r for k,r in rows.items() if k[0]==n and k[1]>0]
  result[lbl]={"wall_sec":stats([r["wall_sec"] for r in v]),
               "phase_sec":{p:stats([r["phases_ms"][p]/1000 for r in v if p in r["phases_ms"]]) for p in sorted({k for r in v for k in r["phases_ms"]})},
               "calls":{p:stats([r["calls"][p] for r in v]) for p in ("get","read","write","other")}}
 out["results"].append(result)
print(json.dumps(out,sort_keys=True))
sys.exit(0 if a.keys()==b.keys()==expected and af.keys()==bf.keys()==expected_fault and not conflicts else 1)
