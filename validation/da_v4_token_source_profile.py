"""Fixed instrumented CPU attribution only on exact prior source workload."""
import cProfile,io,json,os,pstats,runpy,sys,tempfile,time
from pathlib import Path
root=Path(os.environ["GITHUB_WORKSPACE"])
sys.stdin=io.StringIO("")
scope=runpy.run_path(str(root/"validation/da_v4_token_source_worker.py"),run_name="__main__")
phase=scope["phase"];client=scope["client"];mod=scope["mod"];arm=scope["arm"]
source_names={"phase","get_us_balance","_get_us_balance_single_exchange","_merge_duplicate_symbols","get_us_price","get_us_intraday_1m_page","_get","_build_headers","get_access_token","_get_access_token_for","_request_new_token","_capture_token_owner","_require_token_owner","_safe_header_text","key","usable","_read_token_file","_write_token_file","_scoped_token_path","_token_cache_paths"}
std_names={"new","__init__","_init_hmac","hexdigest","digest","_current","dumps","encode","<built-in method _hashlib.hmac_new>","<built-in method _hashlib.openssl_sha256>","<built-in method builtins.all>","<built-in method builtins.ord>"}
def profile_one(c,n,label):
    p=cProfile.Profile(timer=time.process_time)
    result=p.runcall(phase,c,n,label)
    # Functional checks from exact existing fixture retained; do not expose
    # profiler-under-instrumentation elapsed as performance evidence.
    assert result["holding_count"]==n and result["candidate_count"]==8 and result["bar_rows"]==240
    counts=result["counts"]
    s=pstats.Stats(p)
    selected=[]
    for (file,line,name),(primitive,calls,self_time,cumulative,callers) in s.stats.items():
        basename=Path(file).name
        if (basename in {"kis_us_client.py","da_v4_token_source_worker.py"} and name in source_names) or (name in std_names and (basename in {"hmac.py","__init__.py","encoder.py","~"} or file=="~")):
            selected.append(dict(file=basename,line=line,function=name,primitive=primitive,calls=calls,self_ms=1000*self_time,inclusive_ms=1000*cumulative))
    selected.sort(key=lambda x:(x["file"],x["line"],x["function"]))
    assert selected
    return dict(phase=label,load=n,arm=arm,total_profiled_process_cpu_ms=1000*s.total_tt,total_calls=s.total_calls,counts=counts,selected=selected)
for n in (5,10,15):
    with tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"],prefix="source-profile-") as d:
        before=Path.cwd();os.chdir(d)
        try:
            mod._TOKEN_CACHE={"access_token":None,"expires_at":None} if arm=="old" else {}
            cold=profile_one(client(),n,"cold");warm=profile_one(client(),n,"warm")
            assert cold["counts"]["token"]==1 and warm["counts"]["token"]==0
            print("TOKEN_OWNER_CPU_ATTRIBUTION "+json.dumps(dict(tree=os.environ["TOKEN_TREE"],cold=cold,warm=warm),sort_keys=True),flush=True)
        finally:os.chdir(before)
