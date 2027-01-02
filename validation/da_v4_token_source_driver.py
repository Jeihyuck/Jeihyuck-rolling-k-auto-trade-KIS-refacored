"""Balanced matched source fixture process orchestration; no runtime import/network."""
import json,os,subprocess,sys,random,math,statistics
from pathlib import Path
def canon(v):return json.dumps(v,sort_keys=True,separators=(",",":"),allow_nan=False)
assert os.environ["GITHUB_ACTIONS"]=="true"
repo=Path(os.environ["GITHUB_WORKSPACE"])
base=Path(os.environ["RUNNER_TEMP"])
market=os.environ["TOKEN_TREE"]
blobs={"da":{"old":"eb5e015fbeb40570a34afa7f9152f97280985a76","fixed":"bd96ee150b8f6fd25c3153f9a620e64d01e41e02"},
       "v4":{"old":"2f96a8af1f41f228f1e3f24e3e05b5105ab4b438","fixed":"c8afd9587649ff561599347c95ea48be3d5394ae"}}[market]
workers={}
def read(proc,prefix):
    while True:
        line=proc.stdout.readline()
        if not line:raise RuntimeError("source worker terminated: "+str(proc.poll()))
        if line.startswith(prefix):
            return json.loads(line[len(prefix):])
        print("SOURCE_WORKER_DIAGNOSTIC "+line.rstrip(),flush=True)
try:
    for arm in ("old","fixed"):
        tree=base/("source-"+market+"-"+arm)
        env={k:os.environ[k] for k in ("PATH","HOME","TMPDIR","MPLCONFIGDIR","GITHUB_ACTIONS")}
        env.update(PYTHONPATH=str(tree),TOKEN_SOURCE_TREE=str(tree),TOKEN_EXPECTED_BLOB=blobs[arm],TOKEN_ARM=arm,
            KIS_ENV="practice",ALLOW_REAL_ORDER="0",DISABLE_REAL_TRADING="1",DRY_RUN="1",
            KIS_HTTP_BLOCK="1",KIS_HTTP_ENABLED="0",OFFLINE_MODE="1",PYTHON_DOTENV_DISABLED="1",
            US_BALANCE_EXCHANGES="NASD,NYSE,AMEX",US_SHARED_KIS_LIMITER_ENABLED="0",US_KIS_GLOBAL_RATE_GOVERNOR="0")
        proc=subprocess.Popen([sys.executable,str(repo/"validation/da_v4_token_source_worker.py")],cwd=tree,env=env,stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True,bufsize=1)
        workers[arm]=proc
        ready=read(proc,"TOKEN_READY ")
        assert ready["arm"]==arm and ready["blob"]==blobs[arm]
        print("DA_V4_TOKEN_SOURCE_EXACT "+canon(dict(tree=market,**ready)),flush=True)
    all_samples=[];strict=[]
    for load in (5,10,15):
        order=["old","fixed"]*10
        random.Random(20270102+load).shuffle(order)
        order=["old","fixed"]+order
        assert order[2:].count("old")==order[2:].count("fixed")==10
        print("DA_V4_TOKEN_SOURCE_ORDER "+canon(dict(tree=market,load=load,order=order,warmup_pairs=2)),flush=True)
        for i,first in enumerate(order):
            pair={}
            for arm in (first,"fixed" if first=="old" else "old"):
                proc=workers[arm]
                proc.stdin.write(canon({"load":load,"pair":i})+"\n");proc.stdin.flush()
                r=read(proc,"TOKEN_RESULT ")
                assert r["arm"]==arm and r["pair"]==i and r["blob"]==blobs[arm]
                assert not r["broker_authenticated"] and not r["order_authority"]
                pair[arm]=r
            for phase in ("cold","warm"):
                a,b=pair["old"][phase],pair["fixed"][phase]
                for k in ("counts","request_sha","raw_sha","result_sha","holding_count","candidate_count","bar_rows"):
                    assert a[k]==b[k],(market,load,i,phase,k,a[k],b[k])
            sample=dict(tree=market,load=load,pair=i,first=first,warmup=i<2,**pair)
            all_samples.append(sample)
            print("DA_V4_TOKEN_SOURCE_RAW "+canon(sample),flush=True)
        rows=[r for r in all_samples if r["load"]==load and not r["warmup"]]
        for phase in ("cold","warm"):
            for metric in ("wall_ms","cpu_ms"):
                stats={}
                for arm in ("old","fixed"):
                    v=sorted(r[arm][phase][metric] for r in rows)
                    assert len(v)==20
                    stats[arm]={"mean":statistics.mean(v),"p95":v[math.ceil(.95*len(v))-1],"max":max(v)}
                strict.append(stats["fixed"]["mean"]<=stats["old"]["mean"] and stats["fixed"]["p95"]<=stats["old"]["p95"])
                print("DA_V4_TOKEN_SOURCE_COST "+canon(dict(tree=market,load=load,phase=phase,metric=metric,n=20,**stats,
                    mean_nonregression=stats["fixed"]["mean"]<=stats["old"]["mean"],p95_nonregression=stats["fixed"]["p95"]<=stats["old"]["p95"])),flush=True)
    assert len(all_samples)==66
    out=base/("token-source-"+market+"-all-raw.json")
    out.write_text(canon({"tree":market,"pairs":all_samples,"broker_authenticated":False,"order_authority":False}),encoding="utf8")
    print("DA_V4_TOKEN_SOURCE_SCOPE HOLD: actual client source only; no simultaneous native strategy/protection/order/Tick or practice acceptance",flush=True)
    print("DA_V4_TOKEN_SOURCE_STRICT "+canon(dict(tree=market,passed=sum(strict),total=len(strict))),flush=True)
    assert len(strict)==12 and all(strict),"strict source wall/CPU mean/P95 regression"
finally:
    for proc in workers.values():
        if proc.poll() is None:
            try:proc.stdin.write('"STOP"\n');proc.stdin.flush();proc.wait(timeout=5)
            except Exception:proc.kill();proc.wait()
