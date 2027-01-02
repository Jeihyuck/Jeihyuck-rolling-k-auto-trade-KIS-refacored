"""Balanced repeated source-only old/selected paired timings; raw all arms."""
import hashlib,json,math,os,random,statistics,subprocess,sys
from pathlib import Path
n=int(os.environ["SOURCE_LOAD"]);root=Path(os.environ["RUNNER_TEMP"])
expected={"old":{"client":"fbfe63b2456f7a2f247a36d0921ed003fd65f42a","runner":"c0392780930e0ba7b5a27634023be38298e69176"},
"selected":{"client":"aaf478c783e1831cd0bd535308075830a3d5ccef","runner":"bae22fa66be7073828428bc132a32be3d0b8e6d2","helper":"f50897632e93e3835b3b1b4aa7ee7076d1b72704"}}
all_samples=[]
def save_progress():
    (root/"source-performance-partial.json").write_text(json.dumps({"samples":all_samples},sort_keys=True,indent=2)+"\n")
def sample(arm):
    cwd=root/arm
    env={k:os.environ[k] for k in ("PATH","HOME","RUNNER_TEMP") if k in os.environ}
    env.update(HOME=str(root),TMPDIR=str(root),MPLCONFIGDIR=str(root/"font"),PYTHONPATH=str(cwd)+":"+str(cwd/"tests/kr"),
        SOURCE_ROOT=str(cwd),GITHUB_ACTIONS="true",KIS_ENV="practice",STRATEGY_ENV="practice",ALLOW_REAL_ORDER="0",DISABLE_REAL_TRADING="1",
        LIVE_TRADING_ENABLED="0",KIS_HTTP_BLOCK="1",PYTHON_DOTENV_DISABLED="1",PYTEST_DISABLE_PLUGIN_AUTOLOAD="1",SOURCE_ARM=arm,
        SOURCE_LOAD=str(n),SOURCE_CLIENT_BLOB=expected[arm]["client"],SOURCE_RUNNER_BLOB=expected[arm]["runner"],
        SOURCE_HELPER_BLOB=expected[arm].get("helper",""))
    p=subprocess.run([sys.executable,str(cwd/"tests/kr/da_kr_hard_source_perf_worker_0102.py")],cwd=cwd,env=env,capture_output=True,text=True,timeout=40)
    if p.returncode!=0:
        all_samples.append({"arm":arm,"returncode":p.returncode,"stdout":p.stdout,"stderr":p.stderr});save_progress()
        print(p.stdout);print(p.stderr);raise RuntimeError("source worker failed")
    markers=[line for line in p.stdout.splitlines() if line.startswith("DA_KR_HARD_SOURCE_PERF ")]
    assert len(markers)==1
    result=json.loads(markers[0].split(" ",1)[1]);assert result["arm"]==arm and result["holds"]==n
    all_samples.append(result);save_progress();return result
def paired(first):
    second="selected" if first=="old" else "old"
    results={first:sample(first),second:sample(second)}
    a,b=results["old"],results["selected"]
    assert a["body"]==b["body"] and a["trace"]==b["trace"] and a["gets"]==b["gets"]==4
    return {"first":first,**results}
warmup=[paired("old"),paired("selected")]
order=["old"]*10+["selected"]*10;random.Random(20270102+n).shuffle(order)
pairs=[paired(x) for x in order]
for i,p in enumerate(pairs):print("DA_KR_HARD_SOURCE_PAIR "+json.dumps(dict(load=n,index=i,**p),sort_keys=True))
def stat(x):
    z=sorted(x);return dict(mean=statistics.mean(z),p95=z[math.ceil(.95*len(z))-1],max=z[-1])
gates=[]
for phase in ("cold","warm","invalidated"):
    for metric in ("wall_ms","cpu_ms"):
        a=stat([p["old"]["timing"][phase][metric] for p in pairs]);b=stat([p["selected"]["timing"][phase][metric] for p in pairs])
        gates.append(dict(phase=phase,metric=metric,old=a,selected=b,checks={k:b[k]<=a[k] for k in a}))
summary=dict(holds=n,pairs=len(pairs),all_equivalent=True,source_only=True,gates=gates,
    selected_lookup={metric:stat([x[metric] for p in pairs for x in p["selected"]["selected_lookup"]]) for metric in ("wall_ms","cpu_ms")},
    all_strict=all(all(g["checks"].values()) for g in gates),production=False)
raw=dict(warmup=warmup,pairs=pairs,summary=summary)
(root/"source-performance.json").write_text(json.dumps(raw,sort_keys=True,indent=2)+"\n")
print("DA_KR_HARD_SOURCE_PERF_SUMMARY "+json.dumps(summary,sort_keys=True))
# Explicit unchanged strict no-regression gate. Preserve raw regardless.
assert summary["all_strict"],"SOURCE_ONLY_STRICT_NONREGRESSION_FAILED"
