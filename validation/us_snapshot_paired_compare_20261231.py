"""Same native snapshot baseline vs prototype: validation-only."""
import collections,json,math,statistics,sys
from pathlib import Path
root=Path(sys.argv[1]); count=int(sys.argv[2]); fixture_rc=int(sys.argv[3])
arms=("baseline","proposed")
def rows(arm,file,marker):
    path=root/(arm+"-"+file+".log")
    if not path.exists():return []
    ret=[]
    for line in path.read_text(errors="replace").splitlines():
        if marker in line:
            ret.append(json.JSONDecoder().raw_decode(line.split(marker,1)[1])[0])
    return ret
def stats(v):
    v=sorted(v)
    return dict(n=len(v),mean=statistics.mean(v),p50=statistics.median(v),p95=v[math.ceil(.95*len(v))-1],max=max(v)) if v else {"n":0}
def idx(rows,keys):
    result={}
    for x in rows:
        k=tuple(x[s] for s in keys)
        assert k not in result,("duplicate",k)
        result[k]=x
    return result
def exact_decision(row):
    return (row["candidate_symbols"],row["broker_calls"],
            [(x["input_symbols"],x["phase2_symbols"],x["blocked"],x["opportunities"],x["intents"]) for x in row["entry_observations"]],
            [(q["symbol"],q["exchange"],q["last"],q["bid"],q["ask"]) for q in row["ws_evidence"]])
out={"scope":"authoritative actual native snapshot+Tick, fake broker, isolated PG; not operational KIS latency",
"count":count,"fixture_rc":fixture_rc,"safety":True,"mismatch":[],"normal":{},"mixed":{}}
for delay in (0,20):
    file="normal-"+str(delay)
    data={a:idx(rows(a,file,"US_P0_NATIVE_WS_STRATEGY="),("count","case_rep","replicate")) for a in arms}
    fills={a:idx(rows(a,file,"US_P0_NATIVE_WS_FILL="),("count","case_rep")) for a in arms}
    ks={(count,r,k) for r in range(4) for k in range(4)}
    fs={(count,r) for r in range(4)}
    complete=all(set(data[a])==ks and set(fills[a])==fs for a in arms)
    out["safety"] &= complete
    for k in set(data["baseline"])&set(data["proposed"]):
        if exact_decision(data["baseline"][k])!=exact_decision(data["proposed"][k]):
            out["mismatch"].append((delay,k,"decision_or_quote"))
    for k in set(fills["baseline"])&set(fills["proposed"]):
        if fills["baseline"][k]!=fills["proposed"][k]:out["mismatch"].append((delay,k,"native_fill"))
    d={}
    for a in arms:
        observed=list(data[a].values()); f=list(fills[a].values())
        valid=all(len(x["ws_evidence"])==8 and len(x["entry_observations"])>=1 and len(x["entry_observations"][0]["phase2_symbols"])==8 and all(q["bid"]>0 and q["ask"]>=q["bid"] and 0<=q["age"]<=5 and q["native_clock_ok"] is True for q in x["ws_evidence"]) and (x["kind"]!="positive" or (x["parent_coverage"]["current_proof_required"] and x["parent_coverage"]["qualified"]==count and x["parent_coverage"]["authoritative"])) and (x["kind"]!="negative" or not x["broker_calls"]) for x in observed)
        valid=valid and all(x["filled_qty"]>0 and x["order_count"]==1 and x["duplicate_orders"]==x["duplicate_fill_count"]==0 for x in f)
        prof=[x for x in rows(a,file,"US_SNAPSHOT_BASELINE_PROFILE=") if x["source"]=="kis_reconcile_balance" and x["count"]==count]
        valid &= bool(prof) and all(x["success"] and x["injected_per_sql_ms"]==delay for x in prof)
        out["safety"] &= valid
        d[a]={"positive_tick_s":stats([x["tick_wall_sec"] for x in observed if x["kind"]=="positive" and not x["warmup"]]),"negative_tick_s":stats([x["tick_wall_sec"] for x in observed if x["kind"]=="negative" and not x["warmup"]]),"snapshot_ms":stats([x["wall_ms"] for x in prof]),"sql":stats([x["sql_count"] for x in prof]),"epoch_reads":stats([x["sql_groups"].get("SELECT:trading_epochs",0) for x in prof]),"raw_repeated":stats([x["identical_raw_inputs"] for x in prof]),"all_eight_candidates":valid}
    out["normal"][delay]=d
mixed={a:idx(rows(a,"mixed","US_MIXED_REPEAT_NATIVE_SNAPSHOT="),("count","delay","repeat")) for a in arms}
expected={(count,d,k) for d in (0,20) for k in range(6)}
out["safety"] &= all(set(mixed[a])==expected for a in arms)
for k in set(mixed["baseline"])&set(mixed["proposed"]):
    x,y=(mixed[a][k] for a in arms)
    if not x["exact_durable_same"] or not y["exact_durable_same"] or x["economic_digest"]!=y["economic_digest"]:out["mismatch"].append((k,"mixed_durable"))
for marker in ("US_MIXED_PRICE_CHANGE_PROVEN=","US_MIXED_QTY_CHANGE_FENCED="):
    events={a:rows(a,"mixed",marker) for a in arms}
    out["safety"] &= all(len(events[a])==1 and events[a][0]["immutable_orders_fills_stages"] for a in arms)
    if all(events.values()) and events["baseline"][0]["economic_digest"]!=events["proposed"][0]["economic_digest"]:
        out["mismatch"].append((marker,"changed_receipt"))
for delay in (0,20):
    report={}
    for a in arms:
        p=[x for x in rows(a,"mixed","US_SNAPSHOT_BASELINE_PROFILE=") if x["source"]=="kis_reconcile_balance" and x["injected_per_sql_ms"]==delay]
        out["safety"] &= len(p)==6 and all(x["success"] for x in p)
        report[a]={"reconcile_ms":stats([x["whole_reconcile_ms"] for k,x in mixed[a].items() if k[1]==delay]),"snapshot_ms":stats([x["wall_ms"] for x in p]),"sql":stats([x["sql_count"] for x in p]),"epoch_reads":stats([x["sql_groups"].get("SELECT:trading_epochs",0) for x in p])}
    out["mixed"][delay]=report
if count==10:
    lock=rows("proposed","lock","US_SNAPSHOT_LOCK_SCOPE_CONCURRENCY=")
    out["concurrency"]=lock
    out["safety"] &= len(lock)==1 and all(lock[0].values())
out["same_input_safety_pass"]=bool(out["safety"] and not out["mismatch"] and fixture_rc==0)
print("US_SNAPSHOT_PAIRED_SOURCE_REPORT="+json.dumps(out,sort_keys=True),flush=True)
(root/"report.json").write_text(json.dumps(out,indent=2))
sys.exit(0 if out["same_input_safety_pass"] else 1)
