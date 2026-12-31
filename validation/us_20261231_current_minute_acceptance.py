"""Latest-base stack actual native minute acceptance; validation-only."""
import json,sys
from pathlib import Path
path=Path(sys.argv[1]);rc=int(sys.argv[2])
scenarios=("negative-0","negative-1","negative-2","partial-wide-book","lost-child","wrong-generation","coverage-guard","positive")
rows={};fills={}
for line in path.read_text(errors="replace").splitlines():
    for marker,data,fields in (("US_NATIVE_FOCUSED_MINUTE=",rows,("count","case_rep","scenario")),
            ("US_P0_NATIVE_WS_FILL=",fills,("count","case_rep"))):
        if marker in line:
            try:r=json.JSONDecoder().raw_decode(line.split(marker,1)[1])[0]
            except ValueError:continue
            k=tuple(r[x] for x in fields);assert k not in data,k;data[k]=r
assert rc==0,rc
assert set(rows)=={(n,rep,s) for n in (5,10,15) for rep in (0,1) for s in scenarios},sorted(rows)
assert set(fills)=={(n,rep) for n in (5,10,15) for rep in (0,1)}
totals={}
for (n,rep,s),r in rows.items():
    d=r["durable"];focus=set(r["focus_symbols"])
    assert set(d)==focus and len(d)==r["focused_members"],(n,rep,s,r)
    for item in d.values():
        c=item["classification"];totals[c]=totals.get(c,0)+1
    if s.startswith("negative"):
        assert len(d)==8 and all(x["classification"]=="STRATEGY_EVALUATED" and x["state"]=="DONE" for x in d.values()),r
        assert r["result_scope"]["entry_engine_completed"] and r["result_scope"]["ordinary_route_count"]==0 and not r["posts"],r
    elif s=="positive":
        assert r["posts"]==[["BUY","GD",15,99.4]],r
        assert r["result_scope"]["entry_engine_completed"] and r["result_scope"]["attempted_buy_symbols"]==["GD"],r
        assert len(d)==8 and all(x["classification"]=="STRATEGY_EVALUATED" and x["state"]=="DONE" for x in d.values()),r
    elif s=="partial-wide-book":
        assert len(d)==6 and "APP" in d and "GD" not in d and "RTX" not in d,r
        assert d["APP"]["classification"]=="PRE_SEND_BLOCKED",r
        assert all(x["classification"]=="STRATEGY_EVALUATED" for sym,x in d.items() if sym!="APP"),r
        assert any(o[:3]==["APP","WAIT","spread_exceeds_limit"] for x in r["actual_diagnostics"] for o in x["opportunities"]),r
        assert not r["posts"],r
    elif s in ("lost-child","wrong-generation"):
        assert not r["posts"] and all(x["classification"]=="SUBMIT_UNCERTAIN" and x["state"]=="UNCERTAIN" for x in d.values()),r
    else:
        assert r["guard_skip"] and not r["posts"] and all(x["classification"]=="SKIPPED_GUARD" for x in d.values()),r
for k,r in fills.items():
    assert r["order_count"]==1 and r["duplicate_orders"]==0 and r["duplicate_fill_count"]==0,(k,r)
assert totals=={"STRATEGY_EVALUATED":222,"PRE_SEND_BLOCKED":6,"SUBMIT_UNCERTAIN":96,"SKIPPED_GUARD":48},totals
print("US_CURRENT_NATIVE_MINUTE_ACCEPTANCE="+json.dumps({"counts":totals,"case_count":len(rows),"fills":list(fills.values()),"passed":True},sort_keys=True))
