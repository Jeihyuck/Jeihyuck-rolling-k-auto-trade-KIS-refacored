"""Compare exact native focused minute production path; no operating claims."""
import json,sys
from pathlib import Path
root=Path(sys.argv[1]);count=int(sys.argv[2]);rc=int(sys.argv[3])
arms=("current","proposed");scenarios=("negative-0","negative-1","negative-2","partial-wide-book","lost-child","wrong-generation","coverage-guard","positive")
def parse(a,marker,keys):
    ret={}
    for line in (root/(a+".log")).read_text(errors="replace").splitlines():
        if marker not in line:continue
        try:r=json.JSONDecoder().raw_decode(line.split(marker,1)[1])[0]
        except ValueError:continue
        k=tuple(r[x] for x in keys);assert k not in ret
        ret[k]=r
    return ret
rows={a:parse(a,"US_NATIVE_FOCUSED_MINUTE=",("count","case_rep","scenario")) for a in arms}
fills={a:parse(a,"US_P0_NATIVE_WS_FILL=",("count","case_rep")) for a in arms}
expected={(count,rep,s) for rep in (0,1) for s in scenarios}
complete=all(set(rows[a])==expected and set(fills[a])=={(count,0),(count,1)} for a in arms)
errors=[]
def check(x,msg):
    if not x:errors.append(msg)
for k in expected&set(rows["current"])&set(rows["proposed"]):
    old,new=(rows[a][k] for a in arms);scenario=k[-1]
    focus=set(old["focus_symbols"]);check(focus==set(new["focus_symbols"]),(k,"focus changed"))
    check(old["posts"]==new["posts"] and old["ordinary_orders"]==new["ordinary_orders"],(k,"order result changed"))
    def actual(row):
        return [(x["input_symbols"],x["phase2_symbols"],x["blocked"],x["opportunities"],x["intents"]) for x in row["actual_diagnostics"]]
    check(actual(old)==actual(new),(k,"strategy result changed"))
    check(len(focus)==old["focused_members"]==new["focused_members"],(k,"member count mismatch"))
    if scenario.startswith("negative"):
        check(len(focus)==8 and not old["posts"] and len(old["actual_diagnostics"])==1,(k,"bad actual negative"))
        check(all(v["classification"]=="PRE_SEND_BLOCKED" for v in old["durable"].values()),(k,"prior native WAIT defect not retained"))
        check(all(v["classification"]=="STRATEGY_EVALUATED" and v["state"]=="DONE" for v in new["durable"].values()),(k,"native WAIT not fixed"))
        check(new["result_scope"]["entry_engine_completed"] and new["result_scope"]["ordinary_route_count"]==0,(k,"proof incomplete"))
    elif scenario=="positive":
        check(len(focus)==8 and old["posts"]==[["BUY","GD",15,99.4]],(k,"actual positive BUY missing"))
        check(new["result_scope"]["entry_engine_completed"] and new["result_scope"]["attempted_buy_symbols"]==["GD"],(k,"positive exact scope missing"))
        check(old["durable"]["GD"]["classification"]=="STRATEGY_EVALUATED" and
              sum(v["classification"]=="PRE_SEND_BLOCKED" for v in old["durable"].values())==7,(k,"prior WAIT classification not retained"))
        check(all(v["classification"]=="STRATEGY_EVALUATED" and v["state"]=="DONE" for v in new["durable"].values()),(k,"mixed BUY+WAIT not terminal"))
    elif scenario=="partial-wide-book":
        check(len(focus)==6 and "APP" in focus and "GD" not in focus and "RTX" not in focus,(k,"partial focus invalid"))
        check(new["durable"]["APP"]["classification"]=="PRE_SEND_BLOCKED",(k,"wide spread became strategy WAIT"))
        check(all(v["classification"]=="STRATEGY_EVALUATED" for sym,v in new["durable"].items() if sym!="APP"),(k,"partial valid WAIT not classified"))
        check(any(o[:3]==["APP","WAIT","spread_exceeds_limit"] for x in new["actual_diagnostics"] for o in x["opportunities"]),(k,"actual wide bid/ask risk not exercised"))
    elif scenario in ("lost-child","wrong-generation"):
        check(all(v["classification"]=="SUBMIT_UNCERTAIN" and v["state"]=="UNCERTAIN" for v in new["durable"].values()),(k,"unknown or wrong scope upgraded"))
        check(old["durable"]==new["durable"] and not new["posts"],(k,"uncertainty semantics changed"))
    elif scenario=="coverage-guard":
        check(old["guard_skip"] and new["guard_skip"] and not new["posts"],(k,"actual guard not observed"))
        check(old["durable"]==new["durable"] and all(v["classification"]=="SKIPPED_GUARD" for v in new["durable"].values()),(k,"guard skip changed"))
for k in set(fills["current"])&set(fills["proposed"]):
    check(fills["current"][k]==fills["proposed"][k],(k,"fill changed"))
    check(fills["proposed"][k]["order_count"]==1 and fills["proposed"][k]["duplicate_orders"]==0 and fills["proposed"][k]["duplicate_fill_count"]==0,(k,"duplicate order/fill"))
report=dict(count=count,fixture_rc=rc,complete=complete,errors=errors,passed=complete and not errors and rc==0,
    scope="actual PREP lock, native WS frames and SQLite minute poll, real Tick/risk/order/Stage4 PG + fake broker, strict parent durable ACK. Synthetic input only; original 1913 not reclassified.",
    reports={a:{str(rep):{s:{"outcome":r["outcome"],"members":r["focused_members"],
             "durable":r["durable"],"audit":r["audit"],"posts":r["posts"],"child_status":r["child_status"]}
             for (n,p,s),r in rows[a].items() if p==rep} for rep in (0,1)} for a in arms})
(root/"minute_report.json").write_text(json.dumps(report,indent=2))
print("US_NATIVE_TYPED_WAIT_REPORT="+json.dumps(report,sort_keys=True),flush=True)
sys.exit(0 if report["passed"] else 1)
