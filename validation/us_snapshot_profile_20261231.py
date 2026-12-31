"""Read-only synthetic/native snapshot persistence baseline profile (no source patch).

Actual exact #828 production reconcile/save from isolated PostgreSQL, same
canonical fixture and original legacy evidence; fake native custody transport.
No original account data, external KIS, order execution, or production DB.
"""
from __future__ import annotations
import ast
import collections
import copy
import hashlib
import importlib
import importlib.util
import inspect
import json
import math
import os
from pathlib import Path
import re
import statistics
import sys
import time
from unittest.mock import patch

def socket_guard(event,args):
    if event=="socket.getaddrinfo" and args[0] not in {"127.0.0.1","localhost","::1"}:raise RuntimeError("External resolution prohibited")
    if event=="socket.connect" and isinstance(args[1],tuple) and args[1][0] not in {"127.0.0.1","localhost","::1"}:raise RuntimeError("External socket prohibited")
sys.addaudithook(socket_guard)
import pytest
import sqlalchemy as sa
from sqlalchemy import text
from tests.us.test_us_postgres_integration_real import amgn_pg_engine
from trader.us.db import repos

def ms():return time.perf_counter_ns()/1_000_000
def safe_repr(row):
    fields=("symbol","exchange","qty","holding_qty","orderable_qty","sellable_qty","avg_cost","avg_price_usd",
            "current_px","current_price_usd","market_value_usd","unrealized_pnl_usd","meta")
    return json.dumps({k:row.get(k) for k in fields},sort_keys=True,default=str)
def tables(sql):
    s=sql.lower()
    names=[name for name in ("us_positions","us_orders","us_order_intents","us_fills","us_position_risk_state",
                 "us_profit_capture_lifecycle","trading_epochs","portfolio_epochs","us_execution_claims","us_execution_attempts")
                 if re.search(r"\b"+name+r"\b",s)]
    op=s.lstrip().split(None,1)[0].upper() if s.strip() else "UNKNOWN"
    return op+":"+(",".join(names) or "_")
class SnapshotProfiler:
    def __init__(self,delay):
        self.real=repos.save_position_snapshot;self.delay=delay
        self.last={};self.rows=[]
    def wrapper(self,positions,*args,**kwargs):
        e=repos._get_engine_or_none()
        if e is None:return self.real(positions,*args,**kwargs)
        assert e.url.host in {"127.0.0.1","localhost"} and e.url.database=="us_ci_amgn_original_buy_proof", e.url.database
        pairs={(str(p.get("symbol")),str(p.get("exchange"))):safe_repr(p) for p in positions}
        source_key=(kwargs.get("close_source"),kwargs.get("trade_date"))
        before=self.last.get(source_key,{})
        injected=self.delay if source_key[0]=="kis_reconcile_balance" else 0
        cnt=collections.Counter();wall=collections.defaultdict(float);begins={}
        fixture_wait=0.;commits=[];pool=[]
        original_commit=e.dialect.do_commit;original_pool=e.pool.connect
        def before_sql(conn,cursor,sql,params,ctx,many):
            nonlocal fixture_wait
            kind=tables(sql);cnt[kind]+=1
            if injected:
                t=ms();time.sleep(injected/1000.);fixture_wait+=ms()-t
            begins[id(ctx)]=(kind,ms())
        def after_sql(conn,cursor,sql,params,ctx,many):
            item=begins.pop(id(ctx),None)
            if item:wall[item[0]]+=ms()-item[1]
        def timed(fn,out):
            def wrap(*a,**kw):
                t=ms()
                try:return fn(*a,**kw)
                finally:out.append(ms()-t)
            return wrap
        sa.event.listen(e,"before_cursor_execute",before_sql);sa.event.listen(e,"after_cursor_execute",after_sql)
        t=ms();ok=False
        try:
            with patch.object(e.dialect,"do_commit",timed(original_commit,commits)),patch.object(e.pool,"connect",timed(original_pool,pool)):
                ret=self.real(positions,*args,**kwargs);ok=True
            return ret
        finally:
            elapsed=ms()-t
            sa.event.remove(e,"before_cursor_execute",before_sql);sa.event.remove(e,"after_cursor_execute",after_sql)
            if ok:self.last[source_key]=pairs
            row=dict(index=len(self.rows),pid=os.getpid(),source=source_key[0],trade_date=source_key[1],count=len(positions),
                raw_keys=len(pairs),identical_raw_inputs=sum(before.get(k)==v for k,v in pairs.items()),
                authoritative=kwargs.get("authoritative_positions"),preserve_previous=kwargs.get("preserve_previous_positions"),
                wall_ms=elapsed,sql_count=sum(cnt.values()),sql_groups=dict(cnt),actual_sql_ms=dict(wall),
                injected_per_sql_ms=injected,actual_injected_sleep_ms=fixture_wait,commit_ms=sum(commits),pool_ms=sum(pool),
                no_order=True,success=ok)
            self.rows.append(row);print("US_SNAPSHOT_BASELINE_PROFILE="+json.dumps(row,sort_keys=True),flush=True)

def _legacy_helper():
    p=Path.cwd()/"validation/snapshot_legacy_819_seed.py";assert p.is_file()
    spec=importlib.util.spec_from_file_location("snapshot_legacy_819_seed",p)
    mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod)
    return mod

def _run_legacy_seed_loop(helper,fn_name,engine):
    # Reuse exactly the existing #819 synthetic original-order/fill/risk
    # fixture loop, but active epoch and canonical positions already seeded
    # by exact union fixture. No deletion of current canonical rows.
    fn=getattr(helper,fn_name)
    node=ast.parse(inspect.getsource(fn)).body[0]
    with_node=next(n for n in node.body if isinstance(n,ast.With))
    loop=next(n for n in with_node.body if isinstance(n,ast.For) and ast.unparse(n.iter)=="LEGACY")
    fragment=ast.With(items=with_node.items,body=[loop],type_comment=None)
    scope={**vars(helper),"pg_engine":engine,"e":engine}
    exec(compile(ast.fix_missing_locations(ast.Module(body=[fragment],type_ignores=[])),"<exact-819-original-fixture-loop>","exec"),scope)

def test_direct_mixed_same_native_rows(amgn_pg_engine,monkeypatch):
    from validation import us_20261231_native_fixture as fx
    from trader.us.execution.reconcile import reconcile_positions
    from trader.account_state import get_account_key
    e=amgn_pg_engine
    assert e.url.host in {"127.0.0.1","localhost"} and e.url.database=="us_ci_amgn_original_buy_proof"
    for k,v in {"KIS_ENV":"practice","STRATEGY_ENV":"practice","CANO":"00000000","ACNT_PRDT_CD":"01",
        "WSL_RUN_MARKET":"US","TRADING_REGION":"US","US_ORDER_ARMED":"0","US_KIS_ORDER_ALLOWED":"0",
        "PBCORE_DB_URL":e.url.render_as_string(hide_password=False),"DATABASE_URL":e.url.render_as_string(hide_password=False)}.items():
        monkeypatch.setenv(k,v)
    from trader.us import config as us_config
    importlib.reload(us_config)
    account=get_account_key(env="practice")
    n=int(os.environ["SNAPSHOT_PROFILE_COUNT"]);assert n in (5,10,15)
    positions,raw=fx.seed(e,account,n-3,"snapshot-mixed-profile-"+str(n))
    helper=_legacy_helper();helper.ACCOUNT=account;helper.EPOCH=fx.EPOCH;helper.TD=fx.TD
    _run_legacy_seed_loop(helper,"setup",e);_run_legacy_seed_loop(helper,"seed_balance",e)
    for s in helper.LEGACY:
        positions.append(dict(symbol=s,exchange="NYSE",qty=4,avg_cost=100.,current_px=104.,orderable_qty=4,market_value_usd=416.))
    positions.append(dict(symbol="TQQQ",exchange="NASDAQ",qty=3,avg_cost=100.,current_px=104.,orderable_qty=3,market_value_usd=312.))
    assert len(positions)==n
    broker=fx.Broker(positions,raw);provider=fx.Provider(broker);provider.native_source=True
    initial_immutable=helper.durable(e)[1:]
    result0=reconcile_positions(provider=provider,trade_date=fx.TD)
    assert result0["status"]=="OK" and result0["position_count"]==n
    before=helper.durable(e)[0]
    for delay in (0,20):
        with patch.object(repos,"save_position_snapshot",SnapshotProfiler(delay).wrapper):
            for repeat in range(6):
                t=ms();result=reconcile_positions(provider=provider,trade_date=fx.TD);elapsed=ms()-t
                assert result["status"]=="OK" and result["position_count"]==n
                durable=helper.durable(e)
                assert durable[0]==before,"same native raw row must keep exact economic/scope snapshot"
                assert durable[1:]==initial_immutable
                print("US_MIXED_REPEAT_NATIVE_SNAPSHOT="+json.dumps(dict(count=n,delay=delay,repeat=repeat,
                   whole_reconcile_ms=elapsed,exact_durable_same=True,current_verified=n-3,legacy_verified=2,unproved_special=1)),flush=True)
    # One real native price change must update economic record without
    # changing original immutable orders/fills/stages or other holdings.
    first=positions[0]["symbol"];positions[0]["current_px"]=106.
    positions[0]["market_value_usd"]=positions[0]["qty"]*106.
    t=ms();r=reconcile_positions(provider=provider,trade_date=fx.TD);elapsed=ms()-t
    assert r["status"]=="OK"
    rows=helper.durable(e)
    cur=[x for x in rows[0] if str(x["as_of"])==fx.TD and x["symbol"]==first]
    assert len(cur)==1 and float(cur[0]["current_px"])==106.
    assert rows[1:]==initial_immutable
    print("US_MIXED_PRICE_CHANGE_PROVEN="+json.dumps(dict(count=n,whole_reconcile_ms=elapsed,immutable_orders_fills_stages=True)),flush=True)
    # Qty mismatch on legacy native custody updates custody only, without
    # fabricating original-proof adoption or new order/fill authority.
    leg=next(x for x in positions if x["symbol"]=="DHR")
    leg.update(qty=3,orderable_qty=3,market_value_usd=312.)
    t=ms();r=reconcile_positions(provider=provider,trade_date=fx.TD);elapsed=ms()-t
    assert r["status"]=="OK"
    rows=helper.durable(e);current=[x for x in rows[0] if str(x["as_of"])==fx.TD and x["symbol"]=="DHR"]
    assert len(current)==1 and int(current[0]["qty"])==3
    runtime=[x for x in r["positions"] if x["symbol"]=="DHR"]
    assert runtime and runtime[0].get("lineage_identity_status")!="VERIFIED_LEGACY_ORIGINAL"
    assert rows[1:]==initial_immutable
    print("US_MIXED_QTY_CHANGE_FENCED="+json.dumps(dict(count=n,whole_reconcile_ms=elapsed,unproven_legacy_not_adopted=True,immutable_orders_fills_stages=True)),flush=True)

if __name__=="__main__":
    assert Path.cwd().name=="u1231-candidate"
    n=int(os.environ["SNAPSHOT_PROFILE_COUNT"]);delay=int(os.environ.get("SNAPSHOT_PROFILE_DELAY_MS","0"))
    mode=os.environ.get("SNAPSHOT_PROFILE_MODE","mixed")
    if mode=="normal":
        profiler=SnapshotProfiler(delay);repos.save_position_snapshot=profiler.wrapper
        rep=int(os.environ.get("SNAPSHOT_PROFILE_REP","0"))
        target=f"validation/us_20261231_native_fixture.py::test_scheduled_native_scope[strategy_ws_guarded-{rep}-{n}]"
    else:target="validation/us_snapshot_profile_20261231.py::test_direct_mixed_same_native_rows"
    raise SystemExit(pytest.main(["-q","-s",target]))
