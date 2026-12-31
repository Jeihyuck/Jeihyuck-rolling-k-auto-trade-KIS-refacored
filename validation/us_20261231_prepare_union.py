"""DO NOT MERGE: pinned validation matrix only; no external broker or database.

This driver requires checked-out validation branch plus detached worktrees.
The candidate is created exclusively by git merge of the pinned PR heads.
Any conflict fails validation; no automatic resolution or ref update.
"""
import json,os,subprocess,sys
from pathlib import Path
ROOT=Path.cwd()
OUT=Path(os.environ["RUNNER_TEMP"])
MANIFEST=json.loads((ROOT/"validation/us_20261231_union_manifest.json").read_text())
BASE=MANIFEST["baseline"]
VARIANT=os.getenv("UNION_VARIANT","core5_d")
PINS=MANIFEST["pins"] if VARIANT=="core5_d" else MANIFEST["aux_variants"][VARIANT]
def git(cwd,*args,check=True):
    return subprocess.run(["git",*args],cwd=cwd,text=True,check=check,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
def display(proc):
    print(proc.stdout,flush=True)
    return proc
def prepare():
    a=OUT/"u1231-base"; b=OUT/"u1231-candidate"
    for folder in (a,b):
        display(git(ROOT,"worktree","add","--detach",str(folder),BASE))
    merges=[]; prior_commit=None; prior_tree=None
    for p in PINS:
        sha=p["sha"]
        assert len(sha)==40 and git(ROOT,"cat-file","-t",sha).stdout.strip()=="commit"
        if p.get("expected_parents"):
            assert git(ROOT,"show","-s","--format=%P",sha).stdout.split()==p["expected_parents"],p
        for required in p.get("required_ancestors",[]):
            assert git(ROOT,"merge-base","--is-ancestor",required,sha,check=False).returncode==0,p
        required_base=p.get("frozen_stack_base",BASE)
        ancestor=git(b,"merge-base","--is-ancestor",required_base,sha,check=False)
        if ancestor.returncode!=0:
            raise RuntimeError("PR no longer descends from its exact recorded base: "+str(p))
        if p["pr"]==844:
            prior_commit=git(b,"rev-parse","HEAD").stdout.strip()
            prior_tree=git(b,"rev-parse","HEAD^{tree}").stdout.strip()
            # Current merged-base prior #844 tree is recorded, never assumed equal to historical union.
        current=git(b,"rev-parse","HEAD").stdout.strip()
        raw=git(b,"merge-tree","--write-tree",current,sha,check=False)
        display(raw)
        if raw.returncode:
            print("US_UNION_RAW_CONFLICT="+json.dumps(p),flush=True)
            raise SystemExit(2)
        predicted=raw.stdout.strip()
        result=git(b,"-c","user.email=validation@example.invalid","-c","user.name=isolated validation",
                   "merge","--no-ff","--no-edit",sha,check=False)
        display(result)
        if result.returncode:
            display(git(b,"status","--short",check=False))
            display(git(b,"diff","--name-only","--diff-filter=U",check=False))
            print("US_UNION_CONFLICT="+json.dumps(p),flush=True)
            raise SystemExit(2)
        actual_tree=git(b,"rev-parse","HEAD^{tree}").stdout.strip()
        assert actual_tree==predicted,(p,predicted,actual_tree)
        merges.append(dict(p,tree=actual_tree))
    for p in PINS:
        assert git(b,"merge-base","--is-ancestor",p["sha"],"HEAD",check=False).returncode==0
    st=git(b,"status","--porcelain").stdout.strip(); assert not st,st
    folders=[a,b]
    if prior_commit:
        prior=OUT/"u1231-prior";display(git(ROOT,"worktree","add","--detach",str(prior),prior_commit));folders.append(prior)
        assert prior_tree==git(prior,"rev-parse","HEAD^{tree}").stdout.strip()
    data=dict(variant=VARIANT,base=BASE,baseline_tree=git(a,"rev-parse","HEAD^{tree}").stdout.strip(),
            prior_union_commit=prior_commit,prior_union_tree=prior_tree,
            union_commit=git(b,"rev-parse","HEAD").stdout.strip(),union_tree=git(b,"rev-parse","HEAD^{tree}").stdout.strip(),merge_steps=merges)
    print("US_20261231_UNION="+json.dumps(data),flush=True)
    (OUT/"union.json").write_text(json.dumps(data,indent=2))
    for folder in folders:
        dst=folder/"validation";dst.mkdir(exist_ok=True)
        for name in ("us_20261231_native_fixture.py","us_20261231_stage4_fixture.py","us_20261231_compare.py","us_20261231_compare_stage4.py"):
            (dst/name).write_bytes((ROOT/"validation"/name).read_bytes())
if __name__=="__main__":prepare()
