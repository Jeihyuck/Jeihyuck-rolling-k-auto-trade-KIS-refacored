"""Exact detached synthetic source-tree manifest. No remote writes or broker I/O."""
import base64,json,pathlib,subprocess,sys
root=pathlib.Path(sys.argv[1]).resolve()
def git(*a):
    return subprocess.check_output(["git","-C",str(root),*a])
def chunks(label,sha,data):
    encoded=base64.b64encode(data).decode()
    parts=[encoded[i:i+12000] for i in range(0,len(encoded),12000)]
    for i,part in enumerate(parts):print(label,json.dumps(dict(sha=sha,index=i,part=part)),flush=True)
    return len(parts)
def tree(ref):
    rows={}
    for record in git("ls-tree","-r","-z",ref).split(b"\0"):
        if not record:continue
        meta,path=record.split(b"\t",1);mode,kind,sha=meta.decode().split()
        rows[path.decode()]=(mode,kind,sha)
    return rows
base="d232515e7375610fc4e94e9bcbdd788dbb818827"
expected="69e5628fe45cf443c746ca440a638a226be782c6"
assert git("rev-parse","HEAD^{tree}").decode().strip()==expected
if sys.argv[2:]==["--candidate"]:
    paths=("trader/compact_core_v4/isolated_us_session_driver.py","trader/compact_core_v4/owned_native_balance_cadence.py",
        "trader/compact_core_v4/owned_legacy_v2_observer.py")
    for path in paths:
        data=(root/path).read_bytes();sha=git("hash-object",path).decode().strip()
        n=chunks("V4_LEGACY_CANDIDATE_CHUNK",sha,data)
        print("V4_LEGACY_CANDIDATE_BLOB",json.dumps({"path":path,"sha":sha,"chunks":n}),flush=True)
    raise SystemExit
assert not git("status","--porcelain").strip()
refs=[base,*sys.argv[2:],"d616c92808510b22ad98763004697abef32ce31b","9c9a51493579352fae7fd695dd908cbbeec6323a",
    "e7da212a2ec041441b3c299acda124739b1811d3","dcfa23b7c27aef5da686a45d924b90e64894047c",
    "2675421f7081b05cf4f4341468b228c694c569ec","48d2d14a9823072c3d21ea762fe02df6b51f5670",
    "d355f90ed0ad1304586368ad3aa010bc712c8a5c","ee2ab2138b0becd74c27729ac4be561d0e810455",
    "71d47daf8ea2bf83cbbf3ed0e4381127c300e694","a42701a066f0a2d17f626b6dd301ec4bc893bf07",
    "42f58bcfd65f8c5131b9700e57825d79c53a863a","3b34b90aaae2e6a674f4abe4c1109ba1cd338229",
    "0c4b5df61c24022144654ad648a15476dac48331"]
original=tree(base);composed=tree("HEAD")
known={a[2] for ref in refs for a in tree(ref).values()}
unknown=[]
for path in sorted(set(original)|set(composed)):
    old=original.get(path);new=composed.get(path)
    if old==new:continue
    mode,kind,sha=new or (*old[:2],None)
    record=dict(path=path,mode=mode,type=kind,sha=sha)
    if sha is not None and sha not in known:
        assert kind=="blob" and path.startswith(("trader/compact_core_v4/","tests/compact_core_v4_db/","tests/compact_core_v4/","validation/",".github/workflows/","docs/compact_core_v4/","migrations/")),path
        data=git("cat-file","blob",sha)
        assert len(data)<500000 and data.decode("utf-8"),path
        record["chunks"]=chunks("V4_LEGACY_BASE_CHUNK",sha,data);unknown.append(path)
    print("V4_LEGACY_BASE_ENTRY",json.dumps(record),flush=True)
print("V4_LEGACY_BASE_COMPLETE",json.dumps(dict(base=base,tree=expected,entries=sum(original.get(k)!=composed.get(k) for k in set(original)|set(composed)),unknown=unknown)),flush=True)
