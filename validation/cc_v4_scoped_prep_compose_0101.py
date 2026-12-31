"""Exact additive #865 raw composition against validation-only proposed tree."""
import json
import pathlib
import subprocess
import sys

BASE="d232515e7375610fc4e94e9bcbdd788dbb818827"
PIN="b3a3380a953850a9c56049bbb49922d669a7bb10"
TREE="69e5628fe45cf443c746ca440a638a226be782c6"
SESSION="trader/compact_core_v4/us_prepared_session.py"
RESERVATION=".github/workflows/compact-core-v4-reservation-offline.yml"
FILES={
    ".github/workflows/cc-v4-scoped-us-prep-producer.yml",
    RESERVATION,
    ".github/workflows/compact-core-v4-us-prepared-coverage.yml",
    "tests/compact_core_v4_db/test_scoped_us_prep_alias_pair.py",
    "tests/compact_core_v4_db/test_scoped_us_prep_native_producer.py",
    "tests/compact_core_v4_db/test_scoped_us_prep_producer.py",
    "trader/compact_core_v4/scoped_us_prep_producer.py",
    "trader/compact_core_v4/us_prep_freeze.py",
    "trader/compact_core_v4/us_prep_selector.py",
    SESSION,
}
def git(root,*cmd,check=True):
    r=subprocess.run(["git","-C",str(root),*cmd],text=True,capture_output=True)
    if check and r.returncode:raise RuntimeError(r.stdout+r.stderr)
    return r

def text(root,*cmd):return git(root,*cmd).stdout.strip()
def blob(root,rev,path):return git(root,"show",rev+":"+path).stdout
def replace_exact(source,old,new):
    assert source.count(old)==1,old
    return source.replace(old,new,1)

def expected_session(root,prior):
    old=blob(root,BASE,SESSION);incoming=blob(root,PIN,SESSION);previous=blob(root,prior,SESSION)
    original=old
    pairs=[
        ('import sqlalchemy as sa\n','import re\nimport sqlalchemy as sa\nfrom trader.us.pb1.us_explain import normalize_us_entry_style\n'),
        ('        if commitments is not None:\n            try:\n                if (type(commitments) is not dict or set(commitments)!=expected_fields\n                        or commitments["expected_scope"]!=window.scope):\n                    raise ValueError("expected PREP commitments required")\n',
         '        scoped_fields=expected_fields|{"expected_ranked_source_digest","expected_original_daily_digest"}\n        if commitments is not None:\n            try:\n                if (type(commitments) is not dict or set(commitments) not in (expected_fields,scoped_fields)\n                        or commitments["expected_scope"]!=window.scope):\n                    raise ValueError("expected PREP commitments required")\n                if set(commitments)==scoped_fields and any(type(commitments[k]) is not str\n                        or not re.fullmatch(r"[0-9a-f]{64}",commitments[k])\n                        for k in ("expected_ranked_source_digest","expected_original_daily_digest")):\n                    raise ValueError("both scoped PREP source commitments required")\n'),
    ]
    old_tail='        return policy|{"prep_lock":selection.entry_lock,"atr_selection":selection}\n\n    def reserve_verified_entry'
    new_prefix=incoming[incoming.index('        if self._prepared.ranked_source_digest is not None:'):incoming.index(old_tail)]
    pairs.append((old_tail,new_prefix+old_tail))
    for a,b in pairs:
        old=replace_exact(old,a,b);previous=replace_exact(previous,a,b)
    assert old==incoming and original!=incoming
    compile(previous,SESSION,"exec")
    return previous

def main():
    root=pathlib.Path(sys.argv[1]);report=pathlib.Path(sys.argv[2])
    prior=text(root,"rev-parse","HEAD")
    assert text(root,"rev-parse","HEAD^{tree}")==TREE and not text(root,"status","--porcelain")
    assert git(root,"merge-base","--is-ancestor",BASE,PIN,check=False).returncode==0
    assert set(text(root,"diff","--name-only",BASE,PIN).splitlines())==FILES
    expected={}
    for p in FILES:
        if p==SESSION:expected[p]=expected_session(root,prior)
        elif p==RESERVATION:
            old=blob(root,BASE,p);incoming=blob(root,PIN,p);prior_body=blob(root,prior,p)
            a="websockets==15.0.1";b="websockets==15.0.1 PyYAML==6.0.5"
            assert replace_exact(old,a,b)==incoming
            assert prior_body.count("timeout-minutes: 20")==1
            expected[p]=replace_exact(prior_body,a,b)
        else:
            # Any other concurrent source delta is an unexpected conflict,
            # not silently replaced by the incoming candidate.
            p_before=git(root,"rev-parse",prior+":"+p,check=False)
            p_base=git(root,"rev-parse",BASE+":"+p,check=False)
            assert p_before.returncode==p_base.returncode
            if p_before.returncode==0:assert p_before.stdout==p_base.stdout
            expected[p]=blob(root,PIN,p)
    result=git(root,"-c","user.name=validation only","-c","user.email=validation@example.invalid",
        "-c","commit.gpgsign=false","merge","--no-ff","--no-edit",PIN,check=False)
    state=dict(predecessor=prior,predecessor_tree=TREE,source_pin=PIN,raw_rc=result.returncode,
        raw_log=result.stdout+result.stderr,conflicts=text(root,"diff","--name-only","--diff-filter=U").splitlines())
    report.write_text(json.dumps(state,indent=2))
    print("SCOPED_PREP_RAW_COMPOSITION="+json.dumps(state),flush=True)
    assert result.returncode==0 and not state["conflicts"]
    assert set(text(root,"diff","--name-only",prior,"HEAD").splitlines())==FILES
    for p,value in expected.items():assert blob(root,"HEAD",p)==value,p
    assert not text(root,"status","--porcelain")
    assert text(root,"diff","--check",prior,"HEAD")=="" 
    assert git(root,"merge-base","--is-ancestor",PIN,"HEAD",check=False).returncode==0
    state.update(tree=text(root,"rev-parse","HEAD^{tree}"),expected_files=sorted(FILES),exact_additive_source=True)
    report.write_text(json.dumps(state,indent=2));print("SCOPED_PREP_RAW_COMPOSITION="+json.dumps(state),flush=True)
if __name__=="__main__":main()
