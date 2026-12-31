"""Actual original-vs-current V4 native proof profile; diagnostic only."""
from collections import Counter,defaultdict
from contextlib import ExitStack
from functools import wraps
from hashlib import sha256
import importlib
import ipaddress
import json
import os
import re
import sys
import time
from decimal import Decimal
import sqlalchemy as sa
from unittest.mock import patch

from cc_v4_incident_native_replay_20261231 import scaled_us_case,snapshot,reset_independent_fixture

def strict_reset():
    assert os.getenv("CC_V4_ISOLATED_PG")=="1" and os.getenv("V4_DISPOSABLE_CI_SCHEMA")=="1"
    assert os.getenv("GITHUB_ACTIONS")=="true" and os.getenv("KIS_ENV")=="practice" and os.getenv("DRY_RUN")=="1"
    assert os.getenv("LIVE_TRADING_ENABLED")=="0" and os.getenv("ALLOW_REAL_ORDER")=="0"
    engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated")
    try:
        with engine.connect() as db:
            addr,port,db_name,user=db.exec_driver_sql(
                "SELECT host(inet_server_addr()), inet_server_port(), current_database(), current_user").one()
            assert engine.url.host=="127.0.0.1" and engine.url.port==5432
            assert (port,db_name,user)==(5432,"cc_v4_isolated","postgres")
            assert ipaddress.ip_address(addr).is_private or ipaddress.ip_address(addr).is_loopback
    finally:engine.dispose()
    reset_independent_fixture()

def profile(n,arm,rep):
    strict_reset()
    t,action=scaled_us_case(n)
    t.setUp()
    phases=defaultdict(lambda:[0,0.,0.])
    active=[]
    holds=[]
    checks=[]
    verification_groups=[]
    sql=[]
    times={}
    tx_seq=[0]
    absent=[]
    def mark(label,elapsed,cpu):
        s=phases[label];s[0]+=1;s[1]+=elapsed;s[2]+=cpu
    def get(module):
        try:return importlib.import_module(module)
        except ModuleNotFoundError as exc:
            if exc.name==module:
                absent.append(module);return None
            raise
    def instrument(stack,module,name,label,*,track_hold=False,track_contract=False):
        if module is None or not hasattr(module,name):
            absent.append(label);return
        fn=getattr(module,name)
        @wraps(fn)
        def wrapped(*a,**kw):
            a0=time.perf_counter();p0=time.process_time()
            group=None
            if track_hold:
                group={"id":len(holds),"calls":Counter(),"verify_wall_ms":0.,"verify_cpu_ms":0.,"contracts":Counter()}
                holds.append(group)
            active.append((label,group))
            try:return fn(*a,**kw)
            finally:
                wall=(time.perf_counter()-a0)*1000;cpu=(time.process_time()-p0)*1000
                active.pop()
                mark(label,wall,cpu)
                if track_contract:
                    parent=next((g for _,g in reversed(active) if g is not None),None)
                    if parent is not None:
                        parent["calls"][label]+=1;parent["verify_wall_ms"]+=wall;parent["verify_cpu_ms"]+=cpu
                        contract=a[0] if a else kw.get("contract")
                        # Only a synthetic digest's equality class, never the
                        # original row/body or account, is retained.
                        k=contract.get("sha256") if type(contract) is dict else None
                        parent["contracts"][str(k)]+=1
                if group is not None:
                    group["total_wall_ms"]=wall;group["total_cpu_ms"]=cpu
        stack.enter_context(patch.object(module,name,wrapped))
    base="trader.compact_core_v4."
    name=lambda x:get(base+x)
    def begin(conn):
        tx_seq[0]+=1;conn.info["profile_tx"]=tx_seq[0]
    def before(conn,cursor,statement,params,context,many):
        times[id(context)]=(time.perf_counter(),tuple(label for label,_ in active),conn.info.get("profile_tx"),
            sha256((statement+"\0"+repr(params)).encode()).hexdigest(),
            tuple(sorted(set(re.findall(r"cc_v4_[a-z_]+",statement)))),statement.lstrip().split()[0].upper())
    def after(conn,cursor,statement,params,context,many):
        entry=times.pop(id(context),None)
        if entry is None:return
        start,path,tx,fingerprint,tables,op=entry
        sql.append((tx,path,op,tables,fingerprint,(time.perf_counter()-start)*1000))
    try:
        sa.event.listen(t.engine,"begin",begin)
        sa.event.listen(t.engine,"before_cursor_execute",before)
        sa.event.listen(t.engine,"after_cursor_execute",after)
        with ExitStack() as st:
            hard=name("us_hard_stop_protection");soft=name("us_soft_stop_protection");runner=name("us_runner_protection")
            policy=get("trader.us.entry_exit_contract")
            for module,label in ((hard,"contract.hard_alias"),(runner,"contract.runner_alias"),(policy,"contract.global_verifier")):
                instrument(st,module,"verify_us_entry_exit_contract",label,track_contract=True)
            instrument(st,hard,"us_entry_exit_contract_integrity_state","contract.integrity")
            instrument(st,hard,"evaluate_us_hard_stop","policy.hard")
            instrument(st,soft,"evaluate_us_hard_stop","policy.hard_in_soft")
            instrument(st,soft,"evaluate_us_soft_stop","policy.soft")
            instrument(st,runner,"evaluate_us_runner_protection","policy.runner")
            runtime=name("us_session_runtime")
            rt=getattr(runtime,"IsolatedUSSessionRuntime",None)
            for method,label,group in (("_evaluate_pb1_hold_reason","native.pure_hold",True),
                    ("complete_pb1_hold","native.hold_complete",False),
                    ("refresh_pb1_balance_source","native.balance_refresh",False),
                    ("refresh_custody","native.custody_refresh",False),
                    ("poll_balance_source","native.poll_balance",False)):
                instrument(st,rt,method,label,track_hold=group)
            hold=name("us_pb1_hold_completion")
            for method,label in (("read_runner_stages","native.hold_stage_read"),("account_balance_current","native.hold_balance_check"),
                    ("_hold_guard_statement","native.hold_guard_shape"),("complete_verified_hold","native.hold_transaction")):
                instrument(st,hold,method,label)
            prepared=name("us_prepared_protection")
            for method,label in (("build_hold_coverage","native.hold_proof_body"),("account_balance_current","coverage.balance_row"),
                    ("account_source_digest","coverage.source_digest"),("decode","coverage.event_decode")):
                instrument(st,prepared,method,label)
            if prepared is not None:
                instrument(st,prepared.IsolatedPreparedUSProtectionGate,"current","coverage.current")
                instrument(st,prepared._CoverageCurrent,"live","coverage.live")
            start=time.perf_counter();extra=action();whole=(time.perf_counter()-start)*1000
            evidence=snapshot(t)
        sa.event.remove(t.engine,"begin",begin)
        sa.event.remove(t.engine,"before_cursor_execute",before)
        sa.event.remove(t.engine,"after_cursor_execute",after)
        # Exact repeated SELECT shapes/parameters in the same transaction
        # are diagnostic only; writer/clock/generation fences still run.
        dup=defaultdict(list)
        for tx,path,op,tables,h,wall in sql:
            if tx is not None and op=="SELECT" and path:dup[(tx,h,tables)].append((path,wall))
        duplicates=[]
        for (tx,h,tables),hits in dup.items():
            if len(hits)>1:
                duplicates.append(dict(tx=tx,tables=tables,calls=len(hits),
                    wall_ms=sum(x[1] for x in hits),phases=[x[0][-1] for x in hits]))
        return dict(load=n,arm=arm,rep=rep,whole_ms=whole,fixture_phases=extra.get("phases",{}),
            inclusive={k:dict(calls=v[0],wall_ms=v[1],cpu_ms=v[2]) for k,v in sorted(phases.items())},
            holds=[dict(total_wall_ms=g.get("total_wall_ms"),total_cpu_ms=g.get("total_cpu_ms"),
                verification_calls=dict(g["calls"]),verification_wall_ms=g["verify_wall_ms"],
                verification_cpu_ms=g["verify_cpu_ms"],unique_contract_hashes=len(g["contracts"])) for g in holds],
            same_tx_repeated_selects=duplicates,sql_count=len(sql),absent=absent,
            abandoned_sql=len(times),economics=evidence)
    finally:
        for event,fn in (("begin",begin),("before_cursor_execute",before),("after_cursor_execute",after)):
            if sa.event.contains(t.engine,event,fn):sa.event.remove(t.engine,event,fn)
        t.tearDown()

if __name__=="__main__":
    n,arm,rep=sys.argv[1:]
    print("V4_SOURCE_PROOF_PROFILE="+json.dumps(profile(int(n),arm,int(rep)),sort_keys=True,default=str),flush=True)
