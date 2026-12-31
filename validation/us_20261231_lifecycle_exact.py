
"""Validation-only native PostgreSQL comparison of two exact repository trees.

Uses the unchanged original lifecycle test's native schema and replay helpers
in separate persistent Python workers, sequentially interleaved on one PG
service. No production credentials, orders, DB changes or relaxed thresholds.
"""
from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import random
import statistics
import subprocess
import sys

PORT=int(os.environ['PGPORT'])

def guard(event,args):
    if event in ("socket.connect","socket.getaddrinfo"):
        if not ((event=="socket.getaddrinfo" and args[0]=="127.0.0.1")
                or (event=="socket.connect" and args[1]==("127.0.0.1",PORT))):
            raise RuntimeError("External socket blocked in lifecycle validation")

def digest(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,default=str,
        separators=(",",":")).encode()).hexdigest()

def worker():
    sys.addaudithook(guard)
    with contextlib.redirect_stdout(sys.stderr):
        from tests.us import test_us_lifecycle_exact_noop_read as original
        fixture=original.fixture_db()
        e,_=fixture.__enter__()
    try:
        positions=None
        initial=None
        for raw in sys.stdin:
            try:
                msg=json.loads(raw)
                with contextlib.redirect_stdout(sys.stderr):
                    if msg["cmd"]=="seed":
                        syms=original.SYMS[:int(msg["holdings"])]
                        original.seed(e,syms)
                        positions=[original.pos(s) for s in syms]
                        initial=original.persisted(e)
                        result={"ok":True,"initial":digest(initial)}
                    elif msg["cmd"]=="run":
                        replay,calls,elapsed=original.replay(
                            e,positions,str(msg["flag"]),latency_model=bool(msg["delay"]))
                        assert len(replay[0])==len(positions)
                        assert replay[2]==initial
                        assert all(x and x[1]=="SELL" and x[2]==10 for x in replay[3])
                        assert calls["writes"]==0
                        result={"ok":True,"decision_digest":digest(replay),
                                "calls":calls,"elapsed_ms":elapsed}
                    else:
                        raise ValueError("unknown worker request")
                print(json.dumps(result),flush=True)
            except BaseException as exc:
                # The inputs are synthetic; emit only exception class, never
                # traceback containing environmental connection configuration.
                print(json.dumps({"ok":False,"error_type":type(exc).__name__}),flush=True)
                return 1
    finally:
        with contextlib.redirect_stdout(sys.stderr):
            fixture.__exit__(None,None,None)

class Worker:
    def __init__(self,root):
        root=str(Path(root).resolve())
        self.proc=subprocess.Popen([sys.executable,str(Path(__file__).resolve()),"--worker"],
            stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,
            env={**os.environ,"PYTHONPATH":root},cwd=root,text=True,bufsize=1)
    def request(self,**command):
        self.proc.stdin.write(json.dumps(command)+"\n");self.proc.stdin.flush()
        row=self.proc.stdout.readline()
        if not row:
            raise RuntimeError("isolated worker stopped")
        value=json.loads(row)
        if not value.get("ok"):
            raise RuntimeError("isolated worker failure: "+str(value.get("error_type")))
        return value
    def close(self):
        if self.proc.poll() is None:
            self.proc.stdin.close()
            try:self.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.proc.terminate();self.proc.wait(timeout=10)
        if self.proc.stdout:self.proc.stdout.close()

def summary(values):
    ordered=sorted(values)
    return dict(mean_ms=statistics.mean(ordered),p50_ms=statistics.median(ordered),
        p95_ms=ordered[(95*len(ordered)+99)//100-1],max_ms=max(ordered))

def run(base,candidate,pairs):
    labels={"base":base,"candidate":candidate}
    workers={key:Worker(path) for key,path in labels.items()}
    failures=[]
    try:
        for delay in (False,True):
            for holdings in (5,10,15):
                initial=[w.request(cmd="seed",holdings=holdings)["initial"] for w in workers.values()]
                assert initial[0]==initial[1],"initial economics differ between exact trees"
                arms=[("base","0"),("base","1"),("candidate","0"),("candidate","1")]
                rng=random.Random(812+holdings+100*int(delay))
                schedules=[arms[(k%4):]+arms[:(k%4)] for k in range(pairs)]
                rng.shuffle(schedules)
                data={arm:[] for arm in arms};observed_counts={}
                for repeat,order in enumerate([arms]+schedules):
                    rows={}
                    for ref,flag in order:
                        rows[(ref,flag)]=workers[ref].request(cmd="run",flag=flag,delay=delay)
                    assert len({v["decision_digest"] for v in rows.values()})==1
                    for ref in labels:
                        old,new=rows[(ref,"0")]["calls"],rows[(ref,"1")]["calls"]
                        assert new["cursor"]<old["cursor"] and new["checkout"]<old["checkout"]
                        assert old["writes"]==new["writes"]==0
                    assert rows[("base","0")]["calls"]==rows[("candidate","0")]["calls"]
                    assert rows[("base","1")]["calls"]==rows[("candidate","1")]["calls"]
                    observed_counts={ref+"_"+flag:v["calls"] for (ref,flag),v in rows.items()}
                    if repeat:
                        for arm,v in rows.items():data[arm].append(v["elapsed_ms"])
                stats={ref+"_"+flag:summary(v) for (ref,flag),v in data.items()}
                gates={}
                for ref in labels:
                    previous,optimized=stats[ref+"_0"],stats[ref+"_1"]
                    # Exactly the original test's two strict thresholds,
                    # unchanged; do not relabel a failing performance case.
                    gates[ref]={"mean":optimized["mean_ms"]<previous["mean_ms"],
                                "p95":optimized["p95_ms"]<previous["p95_ms"]}
                    if not all(gates[ref].values()):
                        failures.append([ref,holdings,int(delay),gates[ref]])
                print("US_LIFECYCLE_EXACT_BASE_CANDIDATE",json.dumps({
                    "holdings":holdings,"pairs":pairs,"delay_sql_ms":2 if delay else 0,
                    "delay_checkout_ms":1 if delay else 0,"same_decision":True,
                    "counts":observed_counts,"stats":stats,"original_gates":gates},
                    sort_keys=True),flush=True)
    finally:
        for w in workers.values():w.close()
    print("US_LIFECYCLE_EXACT_PERFORMANCE_GATES",json.dumps(failures),flush=True)
    return int(bool(failures))

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--worker",action="store_true")
    p.add_argument("--base")
    p.add_argument("--candidate")
    p.add_argument("--pairs",type=int,default=40)
    a=p.parse_args()
    if a.worker:
        raise SystemExit(worker())
    if not a.base or not a.candidate or a.pairs!=40:
        raise SystemExit("exact 40-pair validation required")
    raise SystemExit(run(a.base,a.candidate,a.pairs))
