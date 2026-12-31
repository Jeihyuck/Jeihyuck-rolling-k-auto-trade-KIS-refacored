"""Detached no-#840 alternative. All other exact a18 product bytes remain."""
import hashlib, json, pathlib, re, subprocess, sys
root=pathlib.Path(sys.argv[1]).resolve()
BASE="a18a0f40f6d14740c6f596bd222ce4a7b2fd2fca"
BATCH="d355f90ed0ad1304586368ad3aa010bc712c8a5c"
PRIOR="1bcce2e1e951df88a1cfd55839308a784cc9eeb0"
runtime="trader/compact_core_v4/us_session_runtime.py"
ledger="trader/compact_core_v4/us_runner_stage_ledger.py"
runner="tests/compact_core_v4_db/run_isolated.py"
batch_module="trader/compact_core_v4/us_pb1_ready_hold_batch.py"
batch_test="tests/compact_core_v4_db/test_us_pb1_ready_hold_batch.py"
batch_workflow=".github/workflows/compact-core-v4-us-ready-hold-batch.yml"
def git(*a):
    return subprocess.check_output(["git","-C",str(root),*a],text=True).strip()
def original(sha,path):
    return subprocess.check_output(["git","-C",str(root),"show",f"{sha}:{path}"]).decode()
def method(source,name):
    matches=list(re.finditer(r"(?m)^    def "+re.escape(name)+r"\(",source))
    assert len(matches)==1,name
    start=matches[0].start()
    next_=re.search(r"(?m)^    def ",source[start+8:])
    end=start+8+next_.start() if next_ else len(source)
    return source[start:end]
assert git("rev-parse","HEAD")==BASE and not git("status","--porcelain")
for p in (ledger,batch_module,batch_test,batch_workflow):
    assert (root/p).read_text()==original(BATCH,p),p
s=(root/runtime).read_text(); before=s
a=method(original(BATCH,runtime),"_evaluate_pb1_hold_reason")
b=method(original(BATCH,runtime),"complete_pb1_hold")
c=method(original(BATCH,runtime),"complete_pb1_ready_holds")
assert s.count(a+b+c)==1 and s.count(a)==1 and s.count(b)==1 and s.count(c)==1
old=method(original(PRIOR,runtime),"complete_pb1_hold")
s=s.replace(a+b+c,old)
assert method(s,"complete_pb1_hold")==old and "def complete_pb1_ready_holds(" not in s
assert s.replace(old,a+b+c)==before
(root/runtime).write_text(s)
(root/ledger).write_text(original(PRIOR,ledger))
r=(root/runner).read_text()
marker='    ("CC_V4_READY_HOLD_REPLAY","test_us_pb1_ready_hold_batch.py"),\n'
assert r.count(marker)==1
(root/runner).write_text(r.replace(marker,""))
for p in (batch_module,batch_test,batch_workflow):(root/p).unlink()
changed={runtime,ledger,runner,batch_module,batch_test,batch_workflow}
assert set(git("diff","--name-only").splitlines())==changed
for directory in ("trader","tests/compact_core_v4_db"):
    for p in (root/directory).rglob("*.py"):
        t=p.read_text()
        for needle in ("us_pb1_ready_hold_batch","complete_pb1_ready_holds","_evaluate_pb1_hold_reason","runner_stage_scope_valid"):
            assert needle not in t,(p,needle)
git("add","-u")
tree=git("write-tree")
print("V4_NO840_SOURCE_MANIFEST",json.dumps(dict(base=BASE,batch_head=BATCH,independent_prior=PRIOR,
    tree=tree,changed=sorted(changed),removed=[batch_module,batch_test,batch_workflow],
    current_runtime=git("hash-object",runtime),prior_stage_ledger=git("hash-object",ledger),
    exact_old_hold_sha256=hashlib.sha256(old.encode()).hexdigest(),all_other_product_bytes_unchanged=True,
    batch_gate_still_held=True,no_waiver=True),sort_keys=True),flush=True)
