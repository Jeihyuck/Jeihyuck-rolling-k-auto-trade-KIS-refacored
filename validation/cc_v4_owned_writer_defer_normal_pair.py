"""Paired existing actual owned lifecycle; no source or fixture changes."""
from pathlib import Path
import os,sys,unittest,ipaddress
from threading import Lock
from time import perf_counter
from unittest.mock import patch
ns={};exec(compile(Path("tests/compact_core_v4_db/run_isolated.py").read_text().split("sys.addaudithook(guard)")[0],"<exact-existing-guard>","exec"),ns)
sys.addaudithook(ns["guard"])
import sqlalchemy as sa
from trader.compact_core_v4 import isolated_us_session_driver as driver
from test_owned_us_session_driver import OwnedDriverTest
from test_owned_kr_session_driver import OwnedKRDriver
from trader.compact_core_v4.decision_events import Lane
assert Path(driver.__file__).resolve().is_relative_to(Path.cwd())
assert all(os.environ.get(k)==v for k,v in dict(GITHUB_ACTIONS="true",V4_DISPOSABLE_CI_SCHEMA="1",CC_V4_ISOLATED_PG="1",DRY_RUN="1",KIS_ENV="practice",LIVE_TRADING_ENABLED="0",ALLOW_REAL_ORDER="0").items())
def reset_disposable():
    db=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated")
    try:
        u=db.url;assert (u.get_backend_name(),u.host,u.port,u.database,u.username)==("postgresql","127.0.0.1",5432,"cc_v4_isolated","postgres")
        with db.begin() as c:
            name,user,addr,port=c.execute(sa.text("select current_database(),current_user,host(inet_server_addr()),inet_server_port()")).one()
            assert (name,user,port)==("cc_v4_isolated","postgres",5432)
            ip=ipaddress.IPv4Address(addr)
            assert ip.is_loopback or any(ip in ipaddress.IPv4Network(x) for x in ("10.0.0.0/8","172.16.0.0/12","192.168.0.0/16"))
            c.exec_driver_sql("DROP SCHEMA public CASCADE");c.exec_driver_sql("CREATE SCHEMA public")
    finally:db.dispose()
n=int(os.environ["CC_V4_DRIVER_LOAD"]);failed=0
for cls,name in ((OwnedDriverTest,"test_owned_native_workers_with_blocked_stage4"),(OwnedKRDriver,"test_owned_kr_native_protection_parallel_buy_and_blocked_recovery")):
    reset_disposable()
    case=cls(name);seen=[];guard=Lock()
    fn=driver._IsolatedOwnedProtectionDriver._execute
    def measured(owner,claim,*args,**kwargs):
        start=perf_counter();status="UNRETURNED"
        try:
            status=fn(owner,claim,*args,**kwargs)
            return status
        except BaseException as exc:
            status="EXCEPTION:"+type(exc).__name__
            raise
        finally:
            ended=perf_counter()
            if claim.lane is Lane.PB1_PROTECTION:
                with guard:seen.append((claim.item.event.symbol,claim.identity,status,(ended-start)*1000,start,ended))
    start=perf_counter()
    with patch.object(driver._IsolatedOwnedProtectionDriver,"_execute",measured):
        r=unittest.TextTestRunner(verbosity=2).run(unittest.TestSuite([case]))
    elapsed=(perf_counter()-start)*1000
    if r.testsRun!=1 or r.skipped or not r.wasSuccessful():
        failed+=1
        print("OWNED_STAGE_A_NORMAL_FAILED",dict(market="US" if cls is OwnedDriverTest else "KR",n=n,seen=seen,elapsed=elapsed),flush=True)
        continue
    healthy=set(case.symbols[2:]);assert len(healthy)==n-2
    holds=[x for x in seen if x[0] in healthy and x[2] in ("CANONICAL_HOLD_RECORDED","CANONICAL_KR_PB1_THRESHOLD_HOLD_RECORDED")]
    sells=[x for x in seen if x[0] in healthy and x[2]=="EXACT_SELL_RESERVATION_LINK"]
    assert len(holds)==2*(n-2) and len(sells)==n-2
    assert len({x[1] for x in holds+sells})==len(holds+sells)
    assert len(case.fake.requests)==n==len(set(case.fake.requests))
    def full(group):
        walls=[];attempt_ms=[]
        for terminal in group:
            attempts=[x for x in seen if x[1]==terminal[1]]
            assert attempts and terminal[5]>=min(x[4] for x in attempts)
            walls.append((terminal[5]-min(x[4] for x in attempts))*1000)
            attempt_ms.append(sum(x[3] for x in attempts))
        return walls,attempt_ms
    hold_wall,hold_attempt=full(holds);sell_wall,sell_attempt=full(sells)
    print("OWNED_STAGE_A_NORMAL_PAIR",dict(market="US" if cls is OwnedDriverTest else "KR",n=n,
        hold=[x[3] for x in holds],sell=[x[3] for x in sells],elapsed=elapsed,signal=case.signal_ms,
        hold_wall=hold_wall,hold_attempt=hold_attempt,sell_wall=sell_wall,sell_attempt=sell_attempt,
        all_execute_inclusive_work_ms=sum(x[3] for x in seen),all_attempts=[dict(symbol=x[0],event=x[1],status=x[2],ms=x[3]) for x in seen],
        defer_status=[x[2] for x in seen if "WRITER_DEFER" in x[2]],orders=n,duplicate=0),flush=True)
assert not failed
