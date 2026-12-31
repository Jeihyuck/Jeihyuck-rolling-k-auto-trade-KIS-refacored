"""Diagnostic, preserve preceding failure, no cherry-picking or trimming."""
import collections,math,json,statistics,sys
from pathlib import Path
p=Path(sys.argv[1]);data={}
for line in (p/"pairs.log").read_text(errors="replace").splitlines():
    if "US_MIXED_DIAGNOSTIC_PAIR=" in line:
        row=json.JSONDecoder().raw_decode(line.split("US_MIXED_DIAGNOSTIC_PAIR=",1)[1])[0]
        k=(row["pair"],row["arm"]);assert k not in data
        data[k]=row
assert set(data)=={(pair,arm) for pair in range(24) for arm in ("baseline","proposed")}
assert all(data[pair,"baseline"]["economic_digest"]==data[pair,"proposed"]["economic_digest"] for pair in range(24))
report={}
for arm in ("baseline","proposed"):
    samples=sorted([r for k,r in data.items() if k[1]==arm],key=lambda r:r["whole_reconcile_ms"])
    v=[r["whole_reconcile_ms"] for r in samples]
    def explain(r):
        x=r["profile"]
        return {"pair":r["pair"],"whole_reconcile_ms":r["whole_reconcile_ms"],"snapshot_ms":x["wall_ms"],
          "actual_sql_ms":sum(x["actual_sql_ms"].values()),"lock_sql_ms":x["lock_sql_ms"],"commit_ms":x["commit_ms"],
          "checkout_ms":x["pool_ms"],"cpu_ms":x["cpu_ms"],"gc_samples":x["gc_samples"],"lock_wait_samples":x["lock_wait_samples"],
          "commit_wait_events":x["commit_overlap_wait_counts"],"observed_wait_events":x["pg_wait_counts"]}
    report[arm]={"n":len(v),"mean":statistics.mean(v),"p50":statistics.median(v),"p95":v[math.ceil(.95*len(v))-1],"max":v[-1],
       "p95_phase":explain(samples[math.ceil(.95*len(v))-1]),"max_phase":explain(samples[-1]),
       "all_phases":[explain(r) for r in samples]}
report["no_decision_economic_mismatch"]=True
report["qualification"]="Diagnostic with controlled identical local PG inputs and concurrent wait sampler; previous 6-pair 5/15 p95 regression remains"
(p/"diagnostic.json").write_text(json.dumps(report,indent=2))
print("US_MIXED_TAIL_DIAG="+json.dumps(report,sort_keys=True))
