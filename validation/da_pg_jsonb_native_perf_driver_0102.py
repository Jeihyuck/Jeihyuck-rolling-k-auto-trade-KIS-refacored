"""Balanced matched exact original native KR route; separate private evidence only."""
import json,os,sys,subprocess,random,statistics,math
from pathlib import Path
assert os.environ["GITHUB_ACTIONS"]=="true"
root=Path(os.environ["RUNNER_TEMP"]);workspace=Path(os.environ["GITHUB_WORKSPACE"])
load=int(os.environ["DA_HARD_RESIDUAL_LOAD"]);assert load in (5,10,15)
pins={"old":"4194fc7b59eba19894773162fafbbb13c371c3e7","fixed":"d3443ecc5f7dccb3016d4fcf679311154ac7c75b"}
def canon(v):return json.dumps(v,sort_keys=True,separators=(",",":"),allow_nan=False)
def read(proc,prefix):
    while True:
        line=proc.stdout.readline()
        if not line:raise RuntimeError("native worker terminated: "+str(proc.poll()))
        if line.startswith(prefix):return json.loads(line[len(prefix):])
        print("COMPILER_WORKER_DIAGNOSTIC "+line.rstrip(),flush=True)
workers={}
try:
    for arm in ("old","fixed"):
        tree=root/("compiler-perf-"+arm)
        env={k:os.environ[k] for k in ("PATH","HOME","TMPDIR","MPLCONFIGDIR","GITHUB_ACTIONS","GITHUB_WORKSPACE")}
        env.update(PYTHONPATH=str(tree),SOURCE_ROOT=str(tree),EXPECTED_REPOS=pins[arm],DA_COMPILER_ARM=arm,
            KIS_ENV="practice",STRATEGY_ENV="practice",ALLOW_REAL_ORDER="0",DISABLE_REAL_TRADING="1",LIVE_TRADING_ENABLED="0",
            KIS_HTTP_BLOCK="1",PYTHON_DOTENV_DISABLED="1",PYTEST_DISABLE_PLUGIN_AUTOLOAD="1",
            DA_PG_SA_VERSION="2.0.46",DA_HARD_LOGICAL_PRIVATE_PG="1")
        proc=subprocess.Popen([sys.executable,str(workspace/"validation/da_pg_jsonb_native_perf_worker_0102.py")],cwd=tree,env=env,stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True,bufsize=1)
        workers[arm]=proc
        r=read(proc,"COMPILER_READY ");assert r=={"arm":arm,"repo_blob":pins[arm]}
    order=["old","fixed"]*10
    random.Random(20270102+load).shuffle(order);order=["old","fixed"]+order
    assert order[2:].count("old")==order[2:].count("fixed")==10
    print("DA_COMPILER_PERF_ORDER "+canon(dict(load=load,order=order,warmups=2)),flush=True)
    rows=[]
    for i,first in enumerate(order):
        pair={}
        for arm in (first,"fixed" if first=="old" else "old"):
            proc=workers[arm];proc.stdin.write(canon(dict(load=load,pair=i))+"\n");proc.stdin.flush()
            r=read(proc,"COMPILER_RESULT ")
            assert r["arm"]==arm and r["load"]==load and r["pair"]==i and r["repo_blob"]==pins[arm]
            assert r["real_orders"]==0 and r["source_auth"] is False
            pair[arm]=r
        a,b=pair["old"],pair["fixed"]
        assert a["economics"]==b["economics"]
        for k in ("all","select","insert","update","delete"):assert a["sql"][k]==b["sql"][k],(k,a["sql"],b["sql"])
        sample=dict(load=load,pair=i,first=first,warmup=i<2,**pair);rows.append(sample)
        print("DA_COMPILER_PERF_RAW "+canon(sample),flush=True)
    assert len(rows)==22
    measured=rows[2:];strict=[]
    def values(arm,metric):
        if metric in ("lifecycle_wall_ms","lifecycle_cpu_ms","fixture_wall_ms","fixture_cpu_ms"):return [r[arm][metric] for r in measured]
        phase,kind=metric.split(":");return [sum(v[kind] for v in r[arm]["phases"][phase]) for r in measured]
    for metric in ("lifecycle_wall_ms","lifecycle_cpu_ms","fixture_wall_ms","fixture_cpu_ms",
                   "tick:wall_ms","tick:cpu_ms","settle:wall_ms","settle:cpu_ms","engine:wall_ms","engine:cpu_ms"):
        stats={}
        for arm in ("old","fixed"):
            v=sorted(values(arm,metric));assert len(v)==20 and all(math.isfinite(x) and x>0 for x in v)
            stats[arm]={"mean":statistics.mean(v),"p95":v[math.ceil(.95*len(v))-1],"max":max(v)}
        result={k:stats["fixed"][k]<=stats["old"][k] for k in ("mean","p95","max")}
        strict.append(all(result.values()))
        print("DA_COMPILER_PERF_COST "+canon(dict(load=load,metric=metric,n=20,**stats,strict=result)),flush=True)
    out=root/f"da-compiler-native-perf-{load}.json"
    out.write_text(canon(dict(load=load,pairs=rows,strict_pass=sum(strict),strict_total=len(strict),scope="actual original native two protective SELLs; n holding roster; no +8 candidate integration")),encoding="utf8")
    print("DA_COMPILER_PERF_STRICT "+canon(dict(load=load,passed=sum(strict),total=len(strict),full_8_candidate_gate="HOLD")),flush=True)
    assert len(strict)==10 and all(strict),"strict scoped native performance regression"
finally:
    for proc in workers.values():
        if proc.poll() is None:
            try:proc.stdin.write('"STOP"\n');proc.stdin.flush();proc.wait(timeout=5)
            except Exception:proc.kill();proc.wait()
