"""No KIS or production DB: real Linux inherited locks + SQLite liveness rows."""
import os
import sys
import subprocess
import fcntl
import json
import uuid
from pathlib import Path
from datetime import datetime, timezone
import pytest
import sqlalchemy as sa

from trader.kr import session_child_identity as ident
from scripts.kr_session_child_run_finalizer import close_returned_child_runs

ROOT=Path(__file__).resolve().parents[2]
DAY="2026-12-29"
def run_child(lock_env, fd, cwd, code):
    return subprocess.run([sys.executable,"-c",code],cwd=cwd,env={
        **os.environ, **lock_env, "PYTHONPATH":str(ROOT)+os.pathsep+os.getenv("PYTHONPATH",""),
    },pass_fds=(fd,),text=True,capture_output=True,check=True)

def make_lock(cwd,session):
    path=cwd/"runtime"/"locks"/f"kr-{session}.lock"
    path.parent.mkdir(parents=True,exist_ok=True)
    fd=os.open(path,os.O_RDWR|os.O_CREAT,0o600)
    token=str(uuid.uuid4())
    fcntl.flock(fd,fcntl.LOCK_EX)
    os.write(fd,json.dumps({"pid":os.getpid(),"owner_token":token,"market":"KR","session":session,"trade_date":DAY}).encode())
    return fd,{"WSL_RUN_MARKET":"KR","WSL_RUN_SESSION":session,"KIS_ENV":"practice","STRATEGY_ENV":"practice",
              "NULLIM_TRADE_DATE":DAY,"NULLIM_SESSION_LOCK_FILE":str(path.relative_to(cwd)),
              "NULLIM_SESSION_LOCK_TOKEN":token,"NULLIM_SESSION_LOCK_FD":str(fd),"LOCK_DELEGATED":"0"}

def test_exact_lock_and_return(tmp_path):
    fd,env=make_lock(tmp_path,"am")
    try:
        result=run_child(env,fd,tmp_path,"from trader.kr.session_child_identity import *; import json; print(json.dumps(bind_child(verified_wrapper_owner('practice','am'))))")
        marker=json.loads(result.stdout)
        assert marker["state"]=="STARTED"
        code=("from trader.kr.session_child_identity import *; import time; "
              "o=verified_wrapper_owner('practice','am',direct_parent=True); "
              "m=returned_marker(o,start_ns=0,end_ns=time.time_ns(),child_rc=137); print(m['child_pid'])")
        assert int(run_child(env,fd,tmp_path,code).stdout)==marker["child_pid"]
        for override in ({"NULLIM_SESSION_LOCK_TOKEN":str(uuid.uuid4())},{"LOCK_DELEGATED":"1"},{"KIS_ENV":"real"}):
            code="from trader.kr.session_child_identity import *; print(verified_wrapper_owner('practice','am'))"
            assert run_child({**env,**override},fd,tmp_path,code).stdout.strip()=="None"
    finally:
        os.close(fd)

def test_am_to_pm_cross_session_actual_lock(tmp_path):
    fd,env=make_lock(tmp_path,"am")
    pmfd,pmenv=make_lock(tmp_path,"afternoon")
    p=None
    try:
        code=("from trader.kr.session_child_identity import *; import time,json; "
              "print(json.dumps(bind_child(verified_wrapper_owner('practice','am'))),flush=True); time.sleep(60)")
        p=subprocess.Popen([sys.executable,"-c",code],cwd=tmp_path,env={**os.environ,**env,
            "PYTHONPATH":str(ROOT)+os.pathsep+os.getenv("PYTHONPATH","")},pass_fds=(fd,),stdout=subprocess.PIPE,text=True)
        assert json.loads(p.stdout.readline())["state"]=="STARTED"
        pm_code="from trader.kr.session_child_identity import *; import json; print(json.dumps(bind_child(verified_wrapper_owner('practice','afternoon'))))"
        assert json.loads(run_child(pmenv,pmfd,tmp_path,pm_code).stdout)["state"]=="PREVIOUS_CHILD_STILL_PRESENT"
        p.terminate();p.wait(timeout=5)
        assert json.loads(run_child(pmenv,pmfd,tmp_path,pm_code).stdout)["state"]=="STARTED"
    finally:
        if p is not None and p.poll() is None:p.kill();p.wait()
        os.close(fd);os.close(pmfd)

def test_exact_liveness_rows_no_cross_session_and_idempotent():
    from trader.db.schema import schema_for_engine
    engine=sa.create_engine("sqlite://")
    table=schema_for_engine(engine).runs
    table.create(engine)
    start=datetime(2026,12,29,1,tzinfo=timezone.utc)
    ns=int(start.timestamp())*10**9
    am=ident.WrapperOwner("a"*64,"am",DAY,1)
    pm=ident.WrapperOwner("b"*64,"afternoon",DAY,2)
    marker={"owner_sha":am.digest,"session":am.session,"trade_date":DAY,"wrapper_pid":am.pid,
            "start_realtime_ns":ns,"state":"STARTED"}
    ids=[uuid.uuid4() for _ in range(5)]
    with engine.begin() as c:
        for row_id,owner,scope,status in zip(ids,[am,pm,None,am,am],["practice","practice","practice","real","practice"],
                                                 ["STARTED","STARTED","STARTED","STARTED","OK"]):
            c.execute(sa.insert(table).values(run_id=str(row_id),env=scope,strategy="pb1_pullback_close",
                started_at=start,status=status,config_json=owner.fields() if owner else {}))
    kw=dict(owner=am,start_ns=ns,end_ns=ns+10**9,child_rc=137,marker=marker)
    assert close_returned_child_runs(engine,**kw)["updated_count"]==1
    assert close_returned_child_runs(engine,**kw)["updated_count"]==0
    with engine.connect() as c:
        rows={str(r.run_id):r.status for r in c.execute(sa.select(table.c.run_id,table.c.status))}
    assert rows==dict(zip(map(str,ids),["SESSION_CHILD_EXIT_UNVERIFIED","STARTED","STARTED","STARTED","OK"]))
    with pytest.raises(RuntimeError):close_returned_child_runs(engine,**{**kw,"marker":{**marker,"owner_sha":pm.digest}})
