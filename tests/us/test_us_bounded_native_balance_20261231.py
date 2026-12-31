"""Bounded practice native custody reader: fake transport, isolated PostgreSQL only."""
from __future__ import annotations
import ast
import copy
import inspect
import json
import multiprocessing as mp
import os
from pathlib import Path
import signal
import threading
import time
from types import SimpleNamespace
import pytest
from sqlalchemy import text
from tests.us.test_us_postgres_integration_real import amgn_pg_engine

TD="2026-12-29"
EPOCH="e3d79991-73aa-425d-971b-cbb80c7e9c10"


def _spawn_native(*,env,admitted_scope,deadline):
    from unittest.mock import patch
    from trader.us.runner.protection_balance_observation import refresh_readonly
    class NativeFixture:
        def __init__(self,**kw):
            self._cano="00000000";self._acnt_prdt_cd="01";self._env="practice"
        def get_us_balance(self,force_refresh=False):
            assert force_refresh
            row={"ovrs_pdno":"AAPL","ovrs_excg_cd":"NASD","ovrs_cblc_qty":"6","ord_psbl_qty":"6",
                 "pchs_avg_pric":"100","ovrs_now_pric":"90","ovrs_stck_evlu_amt":"540"}
            return {"rt_cd":"0","balance_complete":True,"balance_authoritative":True,
                    "failed_exchanges":{},"balance_conflicts":[],"queried_exchanges":["NASD","NYSE","AMEX"],
                    "exchange_result_counts":{"NASD":1,"NYSE":0,"AMEX":0},
                    "raw_by_exchange":{"NASD":{"rt_cd":"0","output1":[row]},"NYSE":{"rt_cd":"0","output1":[]},"AMEX":{"rt_cd":"0","output1":[]}},
                    "output1":[row],"output2":{}}
    with patch("trader.us.execution.kis_us_client.KisUSClient",NativeFixture):
        return refresh_readonly(env=env,admitted_scope=admitted_scope,deadline=deadline)


def _spawn_stall(*,env,admitted_scope,deadline):
    signal.signal(signal.SIGTERM,signal.SIG_IGN)
    Path(os.environ["US_BOUNDED_TEST_PID"]).write_text(str(os.getpid()))
    time.sleep(60.)
    raise RuntimeError("fixture stall")


@pytest.fixture
def scope(monkeypatch,amgn_pg_engine):
    from trader.account_state import get_account_key
    from trader.db.schema import schema_for_engine
    from trader.us.utils.session_guard import _child_fence_scope
    assert amgn_pg_engine.url.host in {"127.0.0.1","localhost"}
    assert amgn_pg_engine.url.database=="us_ci_amgn_original_buy_proof"
    for k,v in {"KIS_ENV":"practice","STRATEGY_ENV":"practice","CANO":"00000000","ACNT_PRDT_CD":"01",
                "WSL_RUN_MARKET":"US","TRADING_REGION":"US","US_SHARED_KIS_LIMITER_ENABLED":"1",
                "PBCORE_DB_URL":amgn_pg_engine.url.render_as_string(hide_password=False),
                "DATABASE_URL":amgn_pg_engine.url.render_as_string(hide_password=False)}.items():
        monkeypatch.setenv(k,v)
    # Parent config may already have been imported by broader regression.
    # Align only synthetic broker configuration; leave canonical scope gate
    # intact. Spawn child independently imports the same synthetic env.
    from trader.us import config as us_cfg
    for field,value in {"CANO":"00000000","ACNT_PRDT_CD":"01","KIS_ENV":"practice"}.items():
        monkeypatch.setattr(us_cfg,field,value)
    monkeypatch.setenv("CANO_US","00000000")
    monkeypatch.setenv("ACNT_PRDT_CD_US","01")
    account=get_account_key(env="practice")
    schema_for_engine(amgn_pg_engine).trading_epochs.create(amgn_pg_engine,checkfirst=True)
    with amgn_pg_engine.begin() as conn:
        conn.execute(text("INSERT INTO trading_epochs(trading_epoch_id,env,account_id,status,reason) VALUES (:e,'practice',:a,'ACTIVE','BOUNDED_TEST')"),{"e":EPOCH,"a":account})
    current=_child_fence_scope("practice");assert current
    return current


def _ctx(tick):
    from trader.us.execution.tick_context import TickExecutionContext
    return TickExecutionContext(trade_date=TD,session="am",session_run_id="bounded-ci",
                                session_generation=1,tick_id=tick,deadline=time.monotonic()+50.)


def test_actual_spawn_receipt_and_post_scope_freshness(scope,monkeypatch):
    from trader.us.runner import bounded_native_balance as b
    from trader.us.execution.reconcile import reconcile_positions
    assert b._context().get_start_method()=="spawn"
    ctx=_ctx("fresh");receipt=b.read_bounded(env="practice",admitted_scope=scope,context=ctx,timeout=15.,_source_reader=_spawn_native)
    prewarm=[]
    provider=SimpleNamespace(_tick_context=_ctx("wrong"),_prewarm_verified_us_holdings=lambda *args:prewarm.append(args))
    with pytest.raises(b.NativeBalanceUnavailable):reconcile_positions(provider=provider,trade_date=TD,bounded_native_receipt=receipt)
    provider._tick_context=ctx
    assert receipt.consume(provider)["balance_authoritative"] is True
    assert prewarm and ctx.balance_snapshot
    with pytest.raises(b.NativeBalanceUnavailable):receipt.consume(provider)
    ctx=_ctx("slow-scope");receipt=b.read_bounded(env="practice",admitted_scope=scope,context=ctx,timeout=15.,_source_reader=_spawn_native)
    provider._tick_context=ctx;before=copy.deepcopy(ctx.balance_snapshot)
    original=b._scope
    def slow(scope):
        value=original(scope);time.sleep(5.10);return value
    with monkeypatch.context() as m:
        m.setattr(b,"_scope",slow)
        with pytest.raises(b.NativeBalanceUnavailable):receipt.consume(provider)
    assert ctx.balance_snapshot==before and len(prewarm)==1


def test_actual_spawn_active_cancel_and_reap(scope,monkeypatch,tmp_path):
    from trader.us.runner import bounded_native_balance as b
    assert b._context().get_start_method()=="spawn"
    pidpath=tmp_path/"pid";monkeypatch.setenv("US_BOUNDED_TEST_PID",str(pidpath))
    ctx=_ctx("cancel")
    def cancel():
        deadline=time.monotonic()+10.
        while not pidpath.exists() and time.monotonic()<deadline:time.sleep(.02)
        ctx.cancellation_token.set()
    thread=threading.Thread(target=cancel,daemon=True);thread.start()
    start=time.monotonic()
    with pytest.raises(b.NativeBalanceUnavailable) as e:
        b.read_bounded(env="practice",admitted_scope=scope,context=ctx,timeout=20.,_source_reader=_spawn_stall)
    thread.join(1.)
    assert str(e.value)=="NATIVE_BALANCE_READ_CANCELLED" and e.value.reaped and time.monotonic()-start<12
    assert pidpath.exists() and not Path("/proc/"+pidpath.read_text()).exists()


def test_serial_retry_policy_and_parent_priority():
    from trader.us.runner.bounded_native_balance import RetryAdmission
    from trader.us.runner import trade_session_runner as runner
    from trader.us.runner.session_cadence import SessionCadence
    from datetime import datetime,timedelta,timezone
    good={"reason":"US_PRE_ROUTE_NATIVE_BALANCE_UNAVAILABLE","current_tick_no_submit_proven":True,
          "reader_reaped":True,"orders":[],"orders_sent":0,"orders_ack":0}
    retry=RetryAdmission()
    for bad in (dict(good,reader_reaped=False),dict(good,orders_sent=1),dict(good,current_tick_no_submit_proven=False)):
        assert not retry.offer(bad,slot=0,isolated_child_reaped=True,seconds_until_cutoff=200)
    assert retry.offer(good,slot=0,isolated_child_reaped=True,seconds_until_cutoff=200)
    cadence=SessionCadence(0.,300.);assert cadence.begin(0.).consumed
    source=inspect.getsource(runner);tree=ast.parse(source)
    take=next(n for n in ast.walk(tree) if isinstance(n,ast.Assign) and "_native_balance_retry.take(" in ast.unparse(n))
    code=compile(ast.Module(body=[take],type_ignores=[]),"<retry-take>","exec")
    now=datetime.now(timezone.utc)
    ns={"_cadence":cadence,"_native_balance_retry":retry,"_wakeup_for_tick":"ACTIVE",
        "graceful_deadline":now+timedelta(seconds=200),"_now_ny":lambda _:now}
    exec(code,ns);assert retry.pending_slot==0 and not ns["_native_recheck_for_tick"]
    ns["_wakeup_for_tick"]=None;exec(code,ns);assert ns["_native_recheck_for_tick"]
    assert not cadence.begin(20.,protective=True).consumed and cadence.next_index==1
    assert not retry.offer(good,slot=0,isolated_child_reaped=True,seconds_until_cutoff=200)
    assert retry.offer(good,slot=1,isolated_child_reaped=True,seconds_until_cutoff=200)
    assert not retry.take(seconds_until_cutoff=24.9)
    at=source.index("if _native_balance_retry.pending_slot is not None:")
    assert source.rfind("if _active_protective_followup is not None:",0,at)>0
    assert source.rfind("if (_entry_profit_followup is not None",0,at)>0



def test_no_active_epoch_cannot_launch_or_consume_native_balance(scope,amgn_pg_engine,monkeypatch):
    from trader.us.runner import bounded_native_balance as b
    from trader.us.db.repos import _us_execution_claim_scope
    ctx=_ctx("epoch-still-active")
    receipt=b.read_bounded(env="practice",admitted_scope=scope,context=ctx,timeout=15.,_source_reader=_spawn_native)
    assert receipt.identity["epoch"]==EPOCH
    before=copy.deepcopy(ctx.balance_snapshot);prewarm=[]
    provider=SimpleNamespace(_tick_context=ctx,_prewarm_verified_us_holdings=lambda *a:prewarm.append(a))
    # Close only the isolated disposable fixture epoch. The production
    # repository's historical compatibility fallback is not active authority.
    with amgn_pg_engine.begin() as conn:
        conn.execute(text("UPDATE trading_epochs SET status='CLOSED',ended_at=now() WHERE trading_epoch_id=:e"),{"e":EPOCH})
    from trader.db.trading_epoch import TradingEpochError
    # Canonical WSL US enforces active epoch and raises before fallback.
    with pytest.raises(TradingEpochError,match="ACTIVE_TRADING_EPOCH_MISSING"):
        _us_execution_claim_scope()
    with pytest.raises(b.NativeBalanceUnavailable) as denied:
        receipt.consume(provider)
    assert str(denied.value)=="NATIVE_BALANCE_RECEIPT_SCOPE_UNVERIFIED" and denied.value.reaped
    assert ctx.balance_snapshot==before and not prewarm
    launched=[]
    monkeypatch.setattr(b,"_context",lambda:launched.append(True))
    with pytest.raises(b.NativeBalanceUnavailable) as denied:
        b.read_bounded(env="practice",admitted_scope=scope,context=_ctx("no-active-epoch"),
                       timeout=15.,_source_reader=_spawn_native)
    assert str(denied.value)=="NATIVE_BALANCE_SCOPE_UNVERIFIED" and denied.value.reaped and not launched
    # Reproduce actual compatibility fallback in the same disposable DB
    # with noncanonical test env. New bounded guard still denies it; the
    # global legacy compatibility policy is untouched.
    with monkeypatch.context() as compatibility:
        compatibility.setenv("WSL_RUN_MARKET","")
        compatibility.setenv("TRADING_EPOCH_ENFORCE","0")
        assert _us_execution_claim_scope()["trading_epoch_id"]=="legacy-unscoped-0052"
        with pytest.raises(b.NativeBalanceUnavailable) as denied:
            b.read_bounded(env="practice",admitted_scope=scope,context=_ctx("legacy-fallback"),
                           timeout=15.,_source_reader=_spawn_native)
        assert str(denied.value)=="NATIVE_BALANCE_SCOPE_UNVERIFIED" and denied.value.reaped and not launched
        with pytest.raises(b.NativeBalanceUnavailable):receipt.consume(provider)
        assert ctx.balance_snapshot==before and not prewarm



@pytest.mark.parametrize("reaped",[True,False])
@pytest.mark.parametrize("phase",["acquisition","receipt"])
def test_actual_guarded_tick_branch_typed_failure_no_legacy_fallback(monkeypatch,reaped,phase):
    import logging
    from trader.us.runner import bounded_native_balance as b,trade_tick_runner as runner
    from trader.us.execution import reconcile
    tree=ast.parse(inspect.getsource(runner))
    fn=next(n for n in ast.walk(tree) if isinstance(n,ast.FunctionDef) and any(
        isinstance(c,ast.Assign) and any(isinstance(t,ast.Name) and t.id=="should_reconcile_balance" for t in c.targets) for c in n.body))
    start=next(i for i,c in enumerate(fn.body) if isinstance(c,ast.Assign) and any(
        isinstance(t,ast.Name) and t.id=="should_reconcile_balance" for t in c.targets))
    end=next(i for i in range(start,len(fn.body)) if isinstance(fn.body[i],ast.Try))
    # Actual guarded portion stays a function, so its real early return and
    # finally block execute normally, rather than an artificial module return.
    fixture_fn=ast.FunctionDef(name="actual_reconcile_branch",args=ast.arguments(posonlyargs=[],args=[],kwonlyargs=[],kw_defaults=[],defaults=[]),
        body=fn.body[start:end+1]+[ast.Return(value=ast.Name(id="recon",ctx=ast.Load()))],decorator_list=[])
    receipt=object();calls=[]
    def acquire(**kw):
        calls.append("bounded_acquire")
        if phase=="acquisition":raise b.NativeBalanceUnavailable("TEST_NATIVE_FAILURE",reaped)
        return receipt
    def reconcile_check(**kw):
        assert kw.get("bounded_native_receipt") is receipt,"unbounded fallback invoked"
        calls.append("bounded_consume")
        raise b.NativeBalanceUnavailable("TEST_NATIVE_FAILURE",reaped)
    monkeypatch.setenv("US_RECONCILE_WORKER_MODE","WORKER")
    monkeypatch.setattr(b,"read_bounded",acquire)
    monkeypatch.setattr(reconcile,"reconcile_positions",reconcile_check)
    context=_ctx("typed-failure-branch")
    ns={"reconcile_only_until_clean":False,"session":"am","tick_index":1,"balance_reconcile_interval":1,
        "provider":object(),"trade_date":TD,"env":"practice","offline":False,"os":os,"time":time,"tick_context":context,
        "require_protection_coverage":True,"protection_account_scope":{"env":"practice","account_digest":"fixture"},
        "logger":logging.getLogger("actual_reconcile_branch")}
    exec(compile(ast.fix_missing_locations(ast.Module(body=[fixture_fn],type_ignores=[])),"<actual_guarded_reconcile_branch>","exec"),ns)
    result=ns["actual_reconcile_branch"]()
    assert result["reason"]=="US_PRE_ROUTE_NATIVE_BALANCE_UNAVAILABLE"
    assert result["status"]==("WARN_KIS_TEMPORARY_ERROR" if reaped else "FAILED")
    assert result["severity"]==("RECOVERABLE" if reaped else "FATAL")
    assert result["reader_reaped"] is reaped and result["native_reader_reap_unverified"] is (not reaped)
    assert result["current_tick_no_submit_proven"] is True and result["orders"]==[] and result["orders_sent"]==result["orders_ack"]==0
    assert not result["entry_can_proceed"] and not result["exit_can_proceed"] and result["block_new_entry"]
    assert calls==(["bounded_acquire"] if phase=="acquisition" else ["bounded_acquire","bounded_consume"])
