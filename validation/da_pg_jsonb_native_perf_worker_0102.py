"""Exact original 2.0.46 private PG native lifecycle parity timing only."""
import contextlib,io,json,os,sys,time,hashlib,tempfile,runpy,ipaddress,statistics,math
from pathlib import Path
import requests,pytest,sqlalchemy as sa
assert os.environ["GITHUB_ACTIONS"]=="true" and os.environ["ALLOW_REAL_ORDER"]=="0"
assert os.environ["DA_HARD_LOGICAL_PRIVATE_PG"]=="1" and sa.__version__=="2.0.46"
URL="postgresql+psycopg2://postgres:fixture-only@127.0.0.1:5432/da_hard_logical_isolated"
def guard(e,a):
    if e in {"socket.connect","socket.connect_ex","socket.getaddrinfo","socket.sendto","subprocess.Popen","os.system","os.exec","os.spawn","os.posix_spawn"}:raise RuntimeError("no external network/process")
sys.addaudithook(guard)
requests.sessions.Session.request=lambda *a,**k: (_ for _ in ()).throw(AssertionError("no real HTTP"))
from trader.db import repos
from trader import pb1_engine,reconcile_kis
def blob(p):
    raw=p.read_bytes();return hashlib.sha1(("blob "+str(len(raw))+chr(0)).encode()+raw).hexdigest()
root=Path(os.environ["SOURCE_ROOT"])
fixture_path=Path(os.environ["GITHUB_WORKSPACE"])/"validation/test_da_original_pg_native_compiler_0102.py"
assert blob(fixture_path)=="64c0fab53f13e9c021e4144e6ec16f85cd347c1d"
for module,pin,path in ((repos,os.environ["EXPECTED_REPOS"],"trader/db/repos.py"),(pb1_engine,"fee878c4333fa162957da17343cb6cbe6bfc9a7c","trader/pb1_engine.py"),(reconcile_kis,"b43816a03812e76fc25d9e3e4b5ec2109c8c3958","trader/reconcile_kis.py")):
    path=root/path;assert Path(module.__file__).resolve()==path.resolve() and blob(path)==pin
fixture=runpy.run_path(str(fixture_path))
fn=fixture["test_original_pg_native_cumulative_compiler"];g=fn.__globals__
original={k:g[k] for k in ("engine","tick","settle")}
arm=os.environ["DA_COMPILER_ARM"]
def verify_db(conn,empty):
    r=conn.exec_driver_sql("SELECT current_database(),current_user,inet_server_addr()::text,inet_server_port(),current_setting('server_version_num'),to_regclass('public.orders')").one()
    assert r[0]=="da_hard_logical_isolated" and r[1]=="postgres" and r[3]==5432
    peer=ipaddress.ip_interface(r[2]).ip
    assert peer.version==4 and peer.is_private and 160000<=int(r[4])<170000
    if empty:
        assert r[5] is None
        assert conn.exec_driver_sql("SELECT COUNT(*) FROM pg_tables WHERE schemaname='public'").scalar_one()==0
def reset(*,initial=False):
    admin=sa.create_engine(URL)
    try:
        with admin.begin() as conn:
            verify_db(conn,True if initial else False)
            if not initial:
                conn.exec_driver_sql("DROP SCHEMA public CASCADE")
                conn.exec_driver_sql("CREATE SCHEMA public")
                verify_db(conn,True)
    finally:admin.dispose()
def canon(v):return json.dumps(v,sort_keys=True,separators=(",",":"),allow_nan=False)
def run(load,pair):
    metrics={k:[] for k in ("tick","settle","engine")};starts={};sql={"all":0,"select":0,"insert":0,"update":0,"delete":0,"compatible_fill_upsert":0,"original_fill_upsert":0};active=False
    def wrap(name):
        def actual(*a,**kw):
            nonlocal active
            if not active and name=="engine":
                active=True;starts["wall"]=time.perf_counter_ns();starts["cpu"]=time.process_time_ns()
            wall=time.perf_counter_ns();cpu=time.process_time_ns()
            try:return original[name](*a,**kw)
            finally:metrics[name].append({"wall_ms":(time.perf_counter_ns()-wall)/1e6,"cpu_ms":(time.process_time_ns()-cpu)/1e6})
        return actual
    def track(conn,cursor,stmt,params,ctx,many):
        if not active:return
        sql["all"]+=1;k=stmt.lstrip().split(maxsplit=1)[0].lower()
        if k in ("select","insert","update","delete"):sql[k]+=1
        if "INSERT INTO fills" in stmt:
            if "jsonb_extract_path_text" in stmt:sql["compatible_fill_upsert"]+=1
            else:sql["original_fill_upsert"]+=1
    for k in original:g[k]=wrap(k)
    sa.event.listen(sa.engine.Engine,"after_cursor_execute",track)
    output=io.StringIO();owned=False
    try:
        reset(initial=True);owned=True
        with tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"],prefix="native-compiler-fixture-") as d:
            with pytest.MonkeyPatch.context() as m:
                m.setenv("DA_HARD_RESIDUAL_LOAD",str(load))
                t=time.perf_counter_ns();c=time.process_time_ns()
                with contextlib.redirect_stdout(output):
                    fn(m,Path(d))
                end=time.perf_counter_ns();endcpu=time.process_time_ns()
        assert active and len(metrics["tick"])==4 and len(metrics["settle"])==2 and len(metrics["engine"])==4
        lines=output.getvalue().splitlines()
        rows=[json.loads(x.split("DA_PG_COMPILER ",1)[1]) for x in lines if x.startswith("DA_PG_COMPILER ")]
        assert len(rows)==1
        r=rows[0]
        assert r["version"]=="2.0.46" and r["holds"]==load and r["result"]=="ORIGINAL_NATIVE_LIFECYCLE"
        assert r["remaining"]==7 and r["fakes"]==[["123450",3],["123451",10]]
        assert r["target_economics"]==[3,"282.0",1] and r["sibling_economics"]==[10,"940.0",1]
        assert r["native_gets"]==8 and not r["actual_orders"] and not r["source_auth"] and not r["production"]
        assert (sql["compatible_fill_upsert"],sql["original_fill_upsert"])==((0,4) if arm=="old" else (4,0)),sql
        econ={k:r[k] for k in ("holds","remaining","fakes","target_economics","sibling_economics","native_gets")}
        econ["first"]={k:v for k,v in r["first"].items() if k!="key"}
        econ["outcomes"]=[{k:x[k] for k in ("window","decision","result","skip","submitted","qty_before")} for x in r["outcomes"]]
        assert [x["result"] for x in econ["outcomes"]]==["EXECUTION_ACTION_ALREADY_SATISFIED"]*2
        result=dict(arm=arm,load=load,pair=pair,repo_blob=os.environ["EXPECTED_REPOS"],economics=econ,sql=sql,phases=metrics,
            lifecycle_wall_ms=(end-starts["wall"])/1e6,lifecycle_cpu_ms=(endcpu-starts["cpu"])/1e6,
            fixture_wall_ms=(end-t)/1e6,fixture_cpu_ms=(endcpu-c)/1e6,real_orders=0,source_auth=False)
        assert all(math.isfinite(result[k]) and result[k]>0 for k in ("lifecycle_wall_ms","lifecycle_cpu_ms","fixture_wall_ms","fixture_cpu_ms"))
        return result
    except BaseException:
        print("DA_COMPILER_ORIGINAL_FIXTURE_FAILURE "+output.getvalue(),file=sys.stderr,flush=True)
        raise
    finally:
        active=False
        sa.event.remove(sa.engine.Engine,"after_cursor_execute",track)
        for k,v in original.items():g[k]=v
        if owned:reset()
print("COMPILER_READY "+canon(dict(arm=arm,repo_blob=os.environ["EXPECTED_REPOS"])),flush=True)
for line in sys.stdin:
    x=json.loads(line)
    if x=="STOP":break
    print("COMPILER_RESULT "+canon(run(x["load"],x["pair"])),flush=True)
