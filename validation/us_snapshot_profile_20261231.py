"""Read-only synthetic/native snapshot persistence baseline profile (no source patch).

Actual exact #828 production reconcile/save from isolated PostgreSQL, same
canonical fixture and original legacy evidence; fake native custody transport.
No original account data, external KIS, order execution, or production DB.
"""
from __future__ import annotations
import ast
import collections
import gc
import threading
import random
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
        self.diagnostic=os.getenv('SNAPSHOT_MIXED_DIAGNOSTIC')=='1'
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
        commit_spans=[];lock_sql_ms=[];pids=set();samples=[];gc_samples=[];gc_start={};observer_errors=[]
        sample_lock=threading.Lock();stop=threading.Event();sampler=None
        def gc_event(phase,info):
            gen=info["generation"]
            if phase=="start":gc_start[gen]=ms()
            elif gen in gc_start:gc_samples.append((gen,ms()-gc_start.pop(gen)))
        def observe():
            # Dedicated local observer, never part of application transaction.
            # Sampling adds symmetric DB load; this is diagnosis, not a SLA.
            monitor=sa.create_engine(e.url,isolation_level="AUTOCOMMIT",pool_size=1,max_overflow=0)
            try:
                with monitor.connect() as c:
                    while not stop.wait(.003):
                        with sample_lock: ids=list(pids)
                        if not ids:continue
                        a=ms()
                        for row in c.execute(text("""SELECT pid,state,wait_event_type,wait_event,cardinality(pg_blocking_pids(pid)) AS blockers
                          FROM pg_stat_activity WHERE pid=ANY(CAST(:pids AS integer[]))"""),{"pids":ids}).mappings():
                            samples.append((a,ms(),row["state"],row["wait_event_type"],row["wait_event"],int(row["blockers"] or 0)))
            except BaseException as error:
                observer_errors.append(type(error).__name__)
            finally:monitor.dispose()
        original_commit=e.dialect.do_commit;original_pool=e.pool.connect
        def before_sql(conn,cursor,sql,params,ctx,many):
            nonlocal fixture_wait
            kind=tables(sql);cnt[kind]+=1
            if self.diagnostic:
                pid=conn.connection.driver_connection.get_backend_pid()
                with sample_lock:pids.add(pid)
                if 'FOR SHARE NOWAIT' in sql.upper():kind='LOCK_ACTIVE_EPOCH_FOR_SHARE_NOWAIT'
            if injected:
                t=ms();time.sleep(injected/1000.);fixture_wait+=ms()-t
            begins[id(ctx)]=(kind,ms())
        def after_sql(conn,cursor,sql,params,ctx,many):
            item=begins.pop(id(ctx),None)
            if item:
                dt=ms()-item[1];wall[item[0]]+=dt
                if item[0]=='LOCK_ACTIVE_EPOCH_FOR_SHARE_NOWAIT':lock_sql_ms.append(dt)
        def timed(fn,out):
            def wrap(*a,**kw):
                t=ms()
                try:return fn(*a,**kw)
                finally:
                    end=ms();out.append(end-t)
                    if self.diagnostic and out is commits:commit_spans.append((t,end))
            return wrap
        sa.event.listen(e,"before_cursor_execute",before_sql);sa.event.listen(e,"after_cursor_execute",after_sql)
        if self.diagnostic:
            sampler=threading.Thread(target=observe,daemon=True);sampler.start();gc.callbacks.append(gc_event)
        t=ms();cpu=time.process_time_ns();ok=False
        try:
            with patch.object(e.dialect,"do_commit",timed(original_commit,commits)),patch.object(e.pool,"connect",timed(original_pool,pool)):
                ret=self.real(positions,*args,**kwargs);ok=True
            return ret
        finally:
            elapsed=ms()-t
            cpu_ms=(time.process_time_ns()-cpu)/1_000_000
            if self.diagnostic:
                gc.callbacks.remove(gc_event);stop.set();sampler.join(timeout=2.)
                assert not sampler.is_alive() and not observer_errors,observer_errors
            sa.event.remove(e,"before_cursor_execute",before_sql);sa.event.remove(e,"after_cursor_execute",after_sql)
            if ok:self.last[source_key]=pairs
            row=dict(index=len(self.rows),pid=os.getpid(),source=source_key[0],trade_date=source_key[1],count=len(positions),
                raw_keys=len(pairs),identical_raw_inputs=sum(before.get(k)==v for k,v in pairs.items()),
                authoritative=kwargs.get("authoritative_positions"),preserve_previous=kwargs.get("preserve_previous_positions"),
                wall_ms=elapsed,sql_count=sum(cnt.values()),sql_groups=dict(cnt),actual_sql_ms=dict(wall),
                injected_per_sql_ms=injected,actual_injected_sleep_ms=fixture_wait,commit_ms=sum(commits),pool_ms=sum(pool),
                no_order=True,success=ok)
            if self.diagnostic:
                overlapping=[x for x in samples if any(x[0]<=b and x[1]>=a for a,b in commit_spans)]
                row.update(cpu_ms=cpu_ms,gc_samples=gc_samples,lock_sql_ms=sum(lock_sql_ms),
                    lock_wait_samples=[x[2:] for x in samples if x[3]=="Lock" or x[5]],
                    pg_wait_counts=dict(collections.Counter(str((x[2],x[3],x[4],x[5])) for x in samples)),
                    commit_overlap_wait_counts=dict(collections.Counter(str((x[2],x[3],x[4],x[5])) for x in overlapping)))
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


def economic_digest(e,helper):
    rows,orders,fills,stages=helper.durable(e)
    positions=[{**{k:str(x.get(k)) for k in ("as_of","symbol","exchange","qty","avg_cost","current_px",
                  "unrealized_pnl_usd","account_id","portfolio_epoch_id","position_cycle_id")},
                "contract_sha":(x.get("meta") or {}).get("entry_exit_contract_sha256"),
                "owner":(x.get("meta") or {}).get("strategy_owner"),
                "lifecycle":(x.get("meta") or {}).get("position_lifecycle_id"),
                "lineage_status":(x.get("meta") or {}).get("lineage_identity_status")} for x in rows]
    immutable=[[(str(v) if not isinstance(v,dict) else {k:v.get(k) for k in ("entry_exit_contract_sha256","fill_evidence_type","is_synthetic","strategy_owner","position_lifecycle_id","position_cycle_id","cumulative_filled_qty")}) for v in row] for group in (orders,fills,stages) for row in group]
    return hashlib.sha256(json.dumps({"positions":positions,"immutable":immutable},sort_keys=True,default=str).encode()).hexdigest()

def test_direct_mixed_same_native_rows(amgn_pg_engine,monkeypatch):
    from validation import us_20261231_native_fixture as fx
    from trader.us.execution.reconcile import reconcile_positions
    from trader.account_state import get_account_key
    e=amgn_pg_engine
    assert e.url.host in {"127.0.0.1","localhost"} and e.url.database=="us_ci_amgn_original_buy_proof"
    for k,v in {"KIS_ENV":"practice","STRATEGY_ENV":"practice","CANO":"00000000","ACNT_PRDT_CD":"01",
        "WSL_RUN_MARKET":"US","TRADING_REGION":"US","US_ORDER_ARMED":"0","US_KIS_ORDER_ALLOWED":"0",
        "US_SWING_EXIT_MODE":"V3_ACTIVE_PRACTICE","US_SWING_V3_DEPLOY_APPROVED":"1",
        "US_ATOMIC_CLAIM_OUTBOX_ENABLED":"1","US_RECONCILE_WORKER_MODE":"WORKER",
        "US_RISK_STATE_FORCE_SCHEMA_DDL":"0","US_ACCOUNT_RESERVATION_MODE":"ENFORCE",
        "PBCORE_DB_URL":e.url.render_as_string(hide_password=False),"DATABASE_URL":e.url.render_as_string(hide_password=False)}.items():
        monkeypatch.setenv(k,v)
    from trader.us import config as us_config
    importlib.reload(us_config)
    account=get_account_key(env="practice")
    n=int(os.environ["SNAPSHOT_PROFILE_COUNT"]);assert n in (5,10,15)
    positions,raw=fx.seed(e,account,n-3,"snapshot-mixed-profile-"+str(n))
    helper=_legacy_helper();helper.ACCOUNT=account;helper.EPOCH=fx.EPOCH;helper.TD=fx.TD
    with monkeypatch.context() as legacy_v2:
        # Existing historical contract is V2, current source remains V3.
        legacy_v2.setenv("US_SWING_EXIT_MODE","LEGACY_V2");legacy_v2.setenv("US_SWING_V3_DEPLOY_APPROVED","0")
        _run_legacy_seed_loop(helper,"setup",e);_run_legacy_seed_loop(helper,"seed_balance",e)
    for s in helper.LEGACY:
        positions.append(dict(symbol=s,exchange="NYSE",qty=4,avg_cost=100.,current_px=104.,orderable_qty=4,market_value_usd=416.))
    positions.append(dict(symbol="TQQQ",exchange="NASDAQ",qty=3,avg_cost=100.,current_px=104.,orderable_qty=3,market_value_usd=312.))
    assert len(positions)==n
    broker=fx.Broker(positions,raw);provider=fx.Provider(broker);provider.native_source=True
    initial_immutable=helper.durable(e)[1:]
    result0=reconcile_positions(provider=provider,trade_date=fx.TD)
    assert result0["status"]=="OK" and result0["position_count"]==n
    proof_status=[(x.get("meta") or {}).get("lineage_identity_status") or x.get("lineage_identity_status") for x in result0["positions"]]
    assert proof_status.count("VERIFIED_ORIGINAL_KIS_BUY")==n-3 and proof_status.count("VERIFIED_LEGACY_ORIGINAL")==2,proof_status
    before=helper.durable(e)[0]
    if os.getenv("SNAPSHOT_MIXED_DIAGNOSTIC")=="1":
        # Paired crossover on the same exact proposed source with real PG:
        # flag OFF is the original lookup path, flag ON is the new lock path.
        # Twenty-four predetermined balanced pairs; no retries or trimming.
        profiler=SnapshotProfiler(0)
        ordering=[("baseline","proposed")]*12+[("proposed","baseline")]*12
        random.Random(20261231).shuffle(ordering)
        with patch.object(repos,"save_position_snapshot",profiler.wrapper):
            for pair,arm_order in enumerate(ordering):
                for arm in arm_order:
                    monkeypatch.setenv("US_SNAPSHOT_LOCKED_ACTIVE_EPOCH_REUSE_ENABLED","1" if arm=="proposed" else "0")
                    t=ms();result=reconcile_positions(provider=provider,trade_date=fx.TD);elapsed=ms()-t
                    assert result["status"]=="OK" and result["position_count"]==n
                    durable=helper.durable(e)
                    assert durable[0]==before and durable[1:]==initial_immutable
                    print("US_MIXED_DIAGNOSTIC_PAIR="+json.dumps(dict(count=n,pair=pair,arm=arm,whole_reconcile_ms=elapsed,
                        profile=profiler.rows[-1],economic_digest=economic_digest(e,helper))),flush=True)
        monkeypatch.setenv("US_SNAPSHOT_LOCKED_ACTIVE_EPOCH_REUSE_ENABLED","1")
    else:
        for delay in (0,20):
            with patch.object(repos,"save_position_snapshot",SnapshotProfiler(delay).wrapper):
                for repeat in range(6):
                    t=ms();result=reconcile_positions(provider=provider,trade_date=fx.TD);elapsed=ms()-t
                    assert result["status"]=="OK" and result["position_count"]==n
                    durable=helper.durable(e)
                    assert durable[0]==before,"same native raw row must keep exact economic/scope snapshot"
                    assert durable[1:]==initial_immutable
                    print("US_MIXED_REPEAT_NATIVE_SNAPSHOT="+json.dumps(dict(count=n,delay=delay,repeat=repeat,
                       whole_reconcile_ms=elapsed,exact_durable_same=True,current_verified=n-3,legacy_verified=2,unproved_special=1,economic_digest=economic_digest(e,helper))),flush=True)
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
    print("US_MIXED_PRICE_CHANGE_PROVEN="+json.dumps(dict(count=n,whole_reconcile_ms=elapsed,immutable_orders_fills_stages=True,economic_digest=economic_digest(e,helper))),flush=True)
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
    print("US_MIXED_QTY_CHANGE_FENCED="+json.dumps(dict(count=n,whole_reconcile_ms=elapsed,unproven_legacy_not_adopted=True,immutable_orders_fills_stages=True,economic_digest=economic_digest(e,helper))),flush=True)



@pytest.mark.skipif(os.getenv("US_SNAPSHOT_LOCKED_ACTIVE_EPOCH_REUSE_ENABLED")!="1",reason="validation-only proposed locked proof")
def test_transaction_bound_epoch_proof_and_concurrent_close(amgn_pg_engine,monkeypatch):
    from trader.us.original_buy_lineage import (_lock_snapshot_active_epoch,_locked_snapshot_epoch_account,
        load_verified_us_original_buy_scope)
    from trader.db.schema import schema_for_engine
    from trader.account_state import get_account_key
    import trader.account_state as account_state
    e=amgn_pg_engine;epoch="e3d79991-73aa-425d-971b-cbb80c7e9c10"
    assert e.url.host in {"127.0.0.1","localhost"} and e.url.database=="us_ci_amgn_original_buy_proof"
    for k,v in {"KIS_ENV":"practice","STRATEGY_ENV":"practice","CANO":"00000000","ACNT_PRDT_CD":"01","WSL_RUN_MARKET":"US"}.items():
        monkeypatch.setenv(k,v)
    account=get_account_key(env="practice")
    schema_for_engine(e).trading_epochs.create(e,checkfirst=True)
    with e.begin() as c:
        c.execute(text("INSERT INTO trading_epochs(trading_epoch_id,env,account_id,status,reason) VALUES (:e,'practice',:a,'ACTIVE','ISOLATED_LOCK_PROOF')"),{"e":epoch,"a":account})
    with e.begin() as c:
        with c.begin_nested():
            proof=_lock_snapshot_active_epoch(c,epoch)
        assert _locked_snapshot_epoch_account(proof,c,epoch)==account
        assert _locked_snapshot_epoch_account(proof,c,"foreign") is None
        assert _locked_snapshot_epoch_account(proof,c,epoch,expected_account="foreign") is None
        assert _locked_snapshot_epoch_account(object(),c,epoch) is None
        with pytest.raises(RuntimeError,match="US_SNAPSHOT_ACTIVE_EPOCH_UNVERIFIED"):
            _lock_snapshot_active_epoch(c,"")
        with e.begin() as other:
            assert _locked_snapshot_epoch_account(proof,other,epoch) is None
            identity={"env":"practice","account_id":account,"trading_epoch_id":epoch,"strategy_owner":"US_STANDARD"}
            assert load_verified_us_original_buy_scope(symbol="PG",trade_date="2026-12-29",qty=3,identity=identity,conn=other,_snapshot_epoch_proof=proof) is None
            # PostgreSQL SHARE lock must survive the acquisition SAVEPOINT.
            with pytest.raises(sa.exc.DBAPIError) as blocked:
                with other.begin_nested():
                    other.execute(text("SET LOCAL lock_timeout='100ms'"))
                    other.execute(text("UPDATE trading_epochs SET status='ENDED' WHERE trading_epoch_id=:e"),{"e":epoch})
            assert getattr(blocked.value.orig,"pgcode",None)=="55P03" or getattr(blocked.value.orig,"sqlstate",None)=="55P03"
        with monkeypatch.context() as drift:
            drift.setattr(account_state,"get_account_key",lambda **kw:"practice:foreign-account")
            assert _locked_snapshot_epoch_account(proof,c,epoch) is None
        assert _locked_snapshot_epoch_account(proof,c,epoch)==account
    assert _locked_snapshot_epoch_account(proof,c,epoch) is None
    # Existing canonical epoch close, before new proof, must reject the actual
    # authoritative persistence path promptly rather than fall back to a
    # stale epoch. All DML here only disposable PostgreSQL.
    with e.connect() as other:
        tx=other.begin()
        try:
            other.execute(text("UPDATE trading_epochs SET status='ENDED' WHERE trading_epoch_id=:e"),{"e":epoch})
            before=ms()
            with pytest.raises(sa.exc.DBAPIError) as blocked:
                repos.save_position_snapshot([{"symbol":"PG","exchange":"NYSE","qty":3,"avg_cost":100.,"current_px":101.}],
                    trade_date="2026-12-29",balance_fetch_status="OK",balance_parse_status="OK",
                    authoritative_positions=True,preserve_previous_positions=False)
            assert getattr(blocked.value.orig,"pgcode",None)=="55P03" or getattr(blocked.value.orig,"sqlstate",None)=="55P03"
            assert ms()-before<2000.,"NOWAIT must not block on epoch rollover"
        finally:tx.rollback()
    with e.connect() as c:
        assert c.execute(text("SELECT count(*) FROM us_positions WHERE symbol='PG'")).scalar_one()==0
    # Once actual epoch has ended, lock cannot be minted and persisted qty
    # cannot be given a surviving practice transaction's authority.
    with e.begin() as c:
        c.execute(text("UPDATE trading_epochs SET status='ENDED' WHERE trading_epoch_id=:e"),{"e":epoch})
    with e.begin() as c:
        with pytest.raises(RuntimeError,match="US_SNAPSHOT_ACTIVE_EPOCH_CHANGED"):
            _lock_snapshot_active_epoch(c,epoch)
    print("US_SNAPSHOT_LOCK_SCOPE_CONCURRENCY="+json.dumps(dict(lock_survived_savepoint=True,wrong_conn_denied=True,
          wrong_epoch_account_denied=True,account_switch_denied=True,proof_after_commit_denied=True,
          existing_epoch_close_nowait_rejected=True,ended_epoch_denied=True,no_snapshot_mutation=True)),flush=True)


if __name__=="__main__":
    assert Path.cwd().name in ("u1231-candidate","u1231-snapshot-proposed")
    n=int(os.environ["SNAPSHOT_PROFILE_COUNT"]);delay=int(os.environ.get("SNAPSHOT_PROFILE_DELAY_MS","0"))
    mode=os.environ.get("SNAPSHOT_PROFILE_MODE","mixed")
    if mode=="normal":
        profiler=SnapshotProfiler(delay);repos.save_position_snapshot=profiler.wrapper
        rep=int(os.environ.get("SNAPSHOT_PROFILE_REP","0"))
        target=f"validation/us_20261231_native_fixture.py::test_scheduled_native_scope[strategy_ws_guarded-{rep}-{n}]"
    elif mode=="lock":target="validation/us_snapshot_profile_20261231.py::test_transaction_bound_epoch_proof_and_concurrent_close"
    else:target="validation/us_snapshot_profile_20261231.py::test_direct_mixed_same_native_rows"
    raise SystemExit(pytest.main(["-q","-s",target]))
