"""Native terminal full-exit wake and fresh-zero protection denial on real PG.

Actual reconciliation/runner branches and native all-venue validator, synthetic
account/rows and fake KIS source. Snapshot writer injected PG rollback reproduces
the already-observed position persistence failure. No real order or network.
"""
from __future__ import annotations
import ast
import copy
from dataclasses import replace
import hashlib
import json
import logging
import os
import time
from datetime import datetime,timezone,timedelta
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
import sqlalchemy as sa
from trader.us.db import repos
from trader.us.execution import reconcile
from trader.us.runner import trade_tick_runner as ticks

DAY="2026-12-31"
RAW="fixture-practice-account"
ACCOUNT=hashlib.sha256(RAW.encode()).hexdigest()
EPOCH="fixture-epoch"
SCOPE={"env":"practice","account_digest":ACCOUNT}
LS="FIXTURE"
PG="postgresql+psycopg2://fixture:fixture@127.0.0.1:55440/us_sell_refresh"
BASE=os.getenv("US_TERMINAL_SELL_EXPECT_OLD")=="1"
requires_pg=pytest.mark.skipif(os.getenv("US_TERMINAL_SELL_TEST_PG")!="1",
    reason="isolated local PostgreSQL fixture only")


def _runner_blocks():
    tree=ast.parse(Path(ticks.__file__).read_text())
    fn=next(n for n in ast.walk(tree) if isinstance(n,ast.FunctionDef) and any(
        isinstance(c,ast.Assign) and any(isinstance(t,ast.Name) and t.id=="should_reconcile_balance" for t in c.targets)
        for c in n.body))
    def assigns(node,name):
        return isinstance(node,ast.Assign) and any(isinstance(t,ast.Name) and t.id==name for t in node.targets)
    first=next(i for i,c in enumerate(fn.body) if assigns(c,"should_reconcile_balance"))
    end=next(i for i in range(first,len(fn.body)) if isinstance(fn.body[i],ast.Try))
    second=next(i for i,c in enumerate(fn.body) if isinstance(c,ast.ImportFrom) and c.module=="trader.us.db.repos"
        and any(a.asname=="db_load_positions" for a in c.names))
    end2=next(i for i in range(second,len(fn.body)) if isinstance(fn.body[i],ast.Try)
              and any(isinstance(x,ast.ImportFrom) and x.module=="trader.us.position_lifecycle_state" for x in fn.body[i].body))
    code=lambda body:compile(ast.Module(body=body,type_ignores=[]),"exact_tick_branch","exec")
    return code(fn.body[first:end+1]),code(fn.body[second:end2])


def scoped(symbol,qty=7):
    life="life-"+symbol;port="port-"+symbol
    return dict(as_of=DAY,symbol=symbol,exchange="NASD",qty=qty,account_id=ACCOUNT,
        trading_epoch_id=EPOCH,portfolio_epoch_id=port,position_cycle_id=life,
        avg_cost=100,current_px=93,meta=dict(broker_account_hash=ACCOUNT,
          strategy_owner="US_STANDARD",position_lifecycle_id=life,position_cycle_id=life,
          portfolio_epoch_id=port,env="practice",lineage_identity_status="VERIFIED_CURRENT_EPOCH_CONTINUITY",
          balance_source="kis_balance_authoritative"))


def native(rows):
    raw=[{"ovrs_pdno":x["symbol"],"ovrs_cblc_qty":str(x["qty"]),"ovrs_excg_cd":"NASD"} for x in rows]
    return dict(positions=rows,position_symbols=[x["symbol"] for x in rows],
        raw_output1_count=len(rows),normalized_position_count=len(rows),balance_parse_status="OK",
        balance_complete=True,balance_authoritative=True,total_pvs="1000",
        raw_balance=dict(rt_cd="0",balance_complete=True,balance_authoritative=True,
            failed_exchanges={},balance_conflicts=[],queried_exchanges=["NASD","NYSE","AMEX"],
            raw_by_exchange={"NASD":{"rt_cd":"0","output1":raw},"NYSE":{"rt_cd":"0","output1":[]},
                "AMEX":{"rt_cd":"0","output1":[]}},
            exchange_result_counts={"NASD":len(raw),"NYSE":0,"AMEX":0},output1=raw))


class Case:
    def __init__(self,engine,monkeypatch,n):
        self.e=engine;self.calls=0;self.fail=True
        self.rows=[scoped(LS)]+[scoped("S"+str(i),10) for i in range(n-1)]
        self.native_rows=[dict(symbol=p["symbol"],qty=p["qty"]) for p in self.rows if p["symbol"]!=LS]
        self.mutate_native=None
        self.first,self.second=_runner_blocks()
        self.ctx=SimpleNamespace(metrics={},balance_snapshot=None,balance_snapshot_at=None,positions_by_symbol={},invalidated_symbols=set())
        with engine.begin() as db:
            db.exec_driver_sql("""
              CREATE TABLE trading_epochs(trading_epoch_id text,env text,account_id text,status text,
                   started_at timestamptz default now(),created_at timestamptz default now());
              CREATE TABLE us_positions(as_of date,symbol text,exchange text,qty integer,account_id text,
                  trading_epoch_id text,portfolio_epoch_id text,position_cycle_id text,
                  avg_cost numeric,current_px numeric,meta jsonb);
              CREATE TABLE us_orders(id integer,trade_date date,env text,symbol text,side text,status text,dry_run boolean,
                  qty_requested integer,qty_filled integer,order_no text,client_order_key text,account_id text,
                  trading_epoch_id text,portfolio_epoch_id text,position_cycle_id text,meta jsonb,created_at timestamptz);
              CREATE TABLE us_fills(trade_date date,symbol text,side text,order_no text,client_order_key text,
                  account_id text,trading_epoch_id text,portfolio_epoch_id text,position_cycle_id text,qty integer,
                  price_usd numeric, meta jsonb);
              CREATE TABLE us_execution_claims(action_key text,env text,market text,account_id text,trading_epoch_id text,
                  trade_date date,strategy_owner text,portfolio_epoch_id text,position_cycle_id text,lifecycle_id text,
                  action_state text,active_attempt_id text,claim_conflicts integer,target_qty integer,
                  cumulative_filled_qty integer,remaining_target_qty integer);
              CREATE TABLE us_execution_attempts(action_key text,attempt_id text,client_order_key text,
                  attempt_no integer,attempt_state text,authoritative boolean,requested_qty integer,
                  cumulative_filled_qty integer);
              CREATE TABLE us_order_events(trade_date date,symbol text,side text,client_order_key text,
                  submit_attempt_id text,event_type text,account_id text,trading_epoch_id text,portfolio_epoch_id text,
                  position_cycle_id text,position_lifecycle_id text,canonical_broker_order_no text,
                  requested_qty numeric,cumulative_filled_qty numeric,payload jsonb);
            """)
            db.execute(sa.text("INSERT INTO trading_epochs(trading_epoch_id,env,account_id,status) VALUES (:ep,'practice',:raw,'ACTIVE')"),
                {"ep":EPOCH,"raw":RAW})
            db.execute(sa.text("""INSERT INTO us_positions VALUES(CAST(:as_of AS date),:symbol,:exchange,:qty,:account_id,
                :trading_epoch_id,:portfolio_epoch_id,:position_cycle_id,:avg_cost,:current_px,CAST(:meta AS jsonb))"""),
                [{**p,"meta":json.dumps(p["meta"])} for p in self.rows])
            # The retained stale holding is 7; one original partial SELL3
            # and final persistent SELL4 account for it. The earlier SELL7
            # is no longer in this snapshot, but remains in the ledger.
            for i,qty,reason in ((1,7,"swing_giveback_partial_v3"),(2,3,"soft_stop_loss"),(3,4,"persistent_soft_stop_full_exit")):
                meta=self.rows[0]["meta"]|dict(execution_action_key="claim"+str(i),submit_attempt_id="attempt"+str(i),
                    exit_reason=reason,source_endpoint="KIS_INQUIRE_CCNL",pre_order_holding_qty=qty if i==3 else 14,
                    pre_order_position_qty=qty if i==3 else 14,pre_order_orderable_qty=qty if i==3 else 14,
                    expected_post_order_qty=0 if i==3 else 7,pre_order_position_source="kis_broker_balance_pre_submit")
                p=dict(i=i,qty=qty,day=DAY,sym=LS,account=ACCOUNT,ep=EPOCH,port="port-"+LS,life="life-"+LS,
                    order=str(100+i),client="key"+str(i),claim="claim"+str(i),attempt="attempt"+str(i),
                    meta=json.dumps(meta),ts=datetime(2026,12,31,16,30,i,tzinfo=timezone.utc),
                    fm=json.dumps(meta|dict(fill_evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL",is_synthetic=False,
                        source="broker_order_observation",cumulative_filled_qty=qty)),
                    event_meta=json.dumps(dict(settlement_atomic=True,source="broker_order_observation")))
                db.execute(sa.text("""INSERT INTO us_orders VALUES(:i,CAST(:day AS date),'practice',:sym,'SELL','FILLED',false,
                    :qty,:qty,:order,:client,:account,:ep,:port,:life,CAST(:meta AS jsonb),:ts)"""),p)
                db.execute(sa.text("""INSERT INTO us_fills VALUES(CAST(:day AS date),:sym,'SELL',:order,:client,:account,:ep,:port,:life,
                    :qty,93,CAST(:fm AS jsonb))"""),p)
                db.execute(sa.text("""INSERT INTO us_execution_claims VALUES(:claim,'practice','US',:account,:ep,
                    CAST(:day AS date),'US_STANDARD',:port,:life,:life,'SATISFIED',NULL,0,:qty,:qty,0)"""),p)
                db.execute(sa.text("""INSERT INTO us_execution_attempts VALUES(:claim,:attempt,:client,1,'FILLED',true,:qty,:qty)"""),p)
                db.execute(sa.text("""INSERT INTO us_order_events VALUES(CAST(:day AS date),:sym,'SELL',:client,:attempt,'ORDER_FILLED',
                    :account,:ep,:port,:life,:life,:order,:qty,:qty,CAST(:event_meta AS jsonb))"""),p)
            # Existing independent abandoned claim remains untouched.
            db.execute(sa.text("""INSERT INTO us_execution_claims VALUES('old-open','practice','US',:account,:ep,
                CAST(:day AS date),'US_STANDARD',:port,:life,:life,'OPEN',NULL,0,18,0,18)"""),p)
            db.exec_driver_sql("INSERT INTO us_execution_attempts VALUES('old-open','old-attempt','old-key',1,'ABANDONED_PRE_SUBMIT',true,18,NULL)")
        monkeypatch.setenv("WSL_RUN_MARKET","US");monkeypatch.setenv("US_RECONCILE_WORKER_MODE","WORKER")
        monkeypatch.setattr(repos,"_get_engine_or_none",lambda:engine)
        monkeypatch.setattr("trader.account_state.resolve_env_name",lambda *_a,**_k:"practice")
        monkeypatch.setattr("trader.account_state.get_account_key",lambda *_a,**_k:RAW)
        monkeypatch.setattr("trader.us.utils.session_guard._child_fence_scope",lambda *_a,**_k:SCOPE)
        monkeypatch.setattr(repos,"save_position_snapshot",self.save)
    def get_balance(self,force_refresh=False):
        assert force_refresh
        self.calls+=1
        b=native(self.native_rows)
        if self.mutate_native:self.mutate_native(b)
        self.ctx.balance_snapshot=b;self.ctx.balance_snapshot_at=time.monotonic()
        return b
    def save(self,positions,**kw):
        # Real PostgreSQL transaction, simulated writer fault after partial
        # write. Never fake a successful partial commit. Existing #863
        # tests exercise the original writer rollback itself separately.
        with self.e.begin() as db:
            for p in self.rows:
                qty=next((x["qty"] for x in positions if x["symbol"]==p["symbol"]),0)
                db.execute(sa.text("UPDATE us_positions SET qty=:q WHERE symbol=:s"),{"q":qty,"s":p["symbol"]})
            if self.fail:db.exec_driver_sql("SELECT nonexistent_fixture_snapshot_column")
        return len(positions)
    def db_qty(self):
        with self.e.connect() as db:
            return db.execute(sa.text("SELECT qty FROM us_positions WHERE symbol=:s"),{"s":LS}).scalar_one()
    def run(self,index):
        self.ctx.balance_snapshot=None; self.ctx.balance_snapshot_at=None
        self.ctx.positions_by_symbol={}; self.ctx.invalidated_symbols=set()
        ns=dict(reconcile_only_until_clean=False,session="am",tick_index=index,balance_reconcile_interval=3,
            provider=self,trade_date=DAY,env="practice",offline=False,os=os,time=time,logger=logging.getLogger("terminal-sell-fixture"),
            tick_context=self.ctx,require_protection_coverage=True,protection_account_scope=SCOPE,_stage4_mode=True,
            entry_can_proceed=False,tqqq_policy_override_allowed=False)
        started=time.monotonic();exec(self.first,ns)
        recon=ns["recon"]
        ns["recon_positions"]=recon.get("positions",[])
        ns["authoritative_recon"]=(recon.get("status")=="OK" and recon.get("balance_fetch_status")=="OK"
            and recon.get("authoritative_positions") is True and recon.get("preserve_previous_positions") is False)
        ns["intentional_balance_skip"]=recon.get("status")=="SKIPPED_BALANCE_RECONCILE"
        exec(self.second,ns)
        return ns,recon,(time.monotonic()-started)*1000


@pytest.fixture
def case(monkeypatch):
    engines=[]
    def make(n=5):
        base=sa.create_engine(PG);schema="fixture_"+uuid4().hex
        with base.begin() as c:c.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
        eng=sa.create_engine(PG,connect_args={"options":f"-csearch_path={schema}"})
        engines.append((base,eng,schema))
        return Case(eng,monkeypatch,n)
    yield make
    for base,eng,schema in reversed(engines):
        eng.dispose()
        with base.begin() as c:c.exec_driver_sql(f'DROP SCHEMA "{schema}" CASCADE')
        base.dispose()


@requires_pg
@pytest.mark.parametrize("n",[5,10,15])
def test_exact_skip_and_fresh_complete_zero_after_real_rollback(case,n,monkeypatch):
    f=case(n)
    # Old skip never asks native. Existing scheduled full read then obtains
    # true zero but rolls back both the stale symbol and other holdings.
    times=[];routed=[]
    from trader.us.execution import order_router
    def no_native(intent,**kw):
        routed.append(intent["symbol"])
        return {"status":"WARN_DUPLICATE_EXIT_BLOCKED" if intent["symbol"]==LS else "DRY_RUN",
                "intent":intent,"broker_submit":False}
    monkeypatch.setattr(order_router,"route_order",no_native)
    for index in (29,30):
        ns,r,ms=f.run(index);times.append(ms)
        assert f.db_qty()==7
        assert len(ns["current_positions"])==n  # accounting and coverage unchanged
        eligible=ns.get("_protection_positions",ns["current_positions"])
        if BASE:
            assert len(eligible)==n and LS in {p["symbol"] for p in eligible}
            assert r["status"]==("SKIPPED_BALANCE_RECONCILE" if index==29 else "POSITION_PERSIST_ERROR")
        else:
            assert r["status"]=="POSITION_PERSIST_ERROR"
            assert not ns["authoritative_recon"] and r["block_new_entry"] is True
            assert tuple(ns["_terminal_zero_proofs"])==(LS,)
            assert len(eligible)==n-1 and LS not in {p["symbol"] for p in eligible}
            assert not ns["entry_can_proceed"] and not ns["tqqq_policy_override_allowed"]
            assert set(ns["tick_context"]._native_zero_terminal_proofs)=={LS}
        # An independent overlay can still emit a stale candidate from the
        # conservative accounting roster. Exercise the actual final router
        # wrapper; the broker boundary is a fixture, never a real POST.
        f.ctx.positions_by_symbol={p["symbol"]:p for p in ns["current_positions"]}
        out=ticks.route_exit_orders_immediately(
            [{**f.ctx.positions_by_symbol[s],"side":"SELL","qty":7,"exit_type":"persistent_soft_stop_full_exit",
              "reason":"fixture-stop"} for s in (LS,"S0")],
            buy_daily_notional=0,position_count=n,effective_budget=1000,signal_only=True,
            kis_order_allowed=False,current_position_symbols={LS,"S0"},context=f.ctx)
        assert any(d["symbol"]=="S0" for d in out["decisions"])
        if not BASE:
            assert next(d for d in out["decisions"] if d["symbol"]==LS)["skip_reason"]=="NATIVE_TERMINAL_ZERO_CUSTODY_OBSERVED"
    assert routed.count(LS)==(2 if BASE else 0) and routed.count("S0")==2
    assert f.calls==(1 if BASE else 2)
    with f.e.connect() as db:
        assert db.execute(sa.text("SELECT count(*) FROM us_fills")).scalar_one()==3
        assert db.execute(sa.text("SELECT action_state FROM us_execution_claims WHERE action_key='old-open'")).scalar_one()=="OPEN"
        assert db.execute(sa.text("SELECT count(*) FROM us_order_events")).scalar_one()==3
    print("TERMINAL_ZERO_REPLAY",dict(old=BASE,holdings=n,native_GET=f.calls,stale_protection_evaluations=2 if BASE else 0,
        writes_rolled_back=True,old_open_retained=True,actual_order=0,tick_ms=times),flush=True)


@requires_pg
def test_successful_forced_refresh_removes_stale_row_without_repeat_get(case):
    f=case();f.fail=False
    if BASE:pytest.skip("candidate only")
    ns,r,_=f.run(29)
    assert r["status"]=="OK" and f.calls==1 and f.db_qty()==0
    assert LS not in {p["symbol"] for p in ns["current_positions"]}
    _,r,_=f.run(31)
    assert r["status"]=="SKIPPED_BALANCE_RECONCILE" and f.calls==1


@requires_pg
@pytest.mark.parametrize("variant",["partial","foreign_scope","synthetic","missing_atomic","attempt_uncertain","later_buy",
    "fresh_positive","incomplete","raw_conflict","unknown_scope","expired"])
def test_unproven_zero_never_skips_protection(case,variant):
    if BASE:pytest.skip("candidate only")
    f=case()
    mutations={
      "partial":"UPDATE us_orders SET status='PARTIALLY_FILLED',qty_filled=3 WHERE id=3",
      "foreign_scope":"UPDATE us_fills SET position_cycle_id='foreign' WHERE order_no='103'",
      "synthetic":"UPDATE us_fills SET meta=jsonb_set(meta,'{is_synthetic}','true') WHERE order_no='103'",
      "missing_atomic":"DELETE FROM us_order_events WHERE submit_attempt_id='attempt3'",
      "attempt_uncertain":"UPDATE us_execution_attempts SET attempt_state='UNRESOLVED',authoritative=false WHERE attempt_id='attempt3'",
      "later_buy":"INSERT INTO us_orders SELECT 4,trade_date,env,symbol,'BUY','FILLED',false,1,1,'104','key4',account_id,trading_epoch_id,portfolio_epoch_id,'new-life',meta,created_at+INTERVAL '1 second' FROM us_orders WHERE id=3",
    }
    if variant in mutations:
        with f.e.begin() as db:db.exec_driver_sql(mutations[variant])
    elif variant=="fresh_positive":
        f.native_rows.append(dict(symbol=LS,qty=2))
    elif variant=="incomplete":
        f.mutate_native=lambda b:b["raw_balance"].update(queried_exchanges=["NASD"])
    elif variant=="raw_conflict":
        f.mutate_native=lambda b:b["raw_balance"].update(balance_conflicts=[LS])
    ns,r,_=f.run(30)
    if variant in ("unknown_scope","expired"):
        from trader.us.runner.terminal_sell_balance_refresh import fresh_closed_position_proofs_for_failed_snapshot
        assert fresh_closed_position_proofs_for_failed_snapshot(positions=ns["current_positions"],recon=r,
          native_balance=ns["_coverage_native_balance"],started=time.monotonic()-61 if variant=="expired" else ns["_position_reconcile_started"],
          received=ns["_coverage_native_received"],trade_date=DAY,env="practice",
          admitted_scope={"env":"practice","account_digest":"foreign"} if variant=="unknown_scope" else SCOPE)=={}
    else:
        assert ns["_terminal_zero_proofs"]=={}
        assert LS in {p["symbol"] for p in ns["_protection_positions"]}
    assert f.db_qty()==7


@requires_pg
def test_epoch_rollover_after_exact_proof_statement_never_wakes_or_excludes(case):
    if BASE:pytest.skip("candidate only")
    f=case()
    from trader.us.runner.terminal_sell_balance_refresh import terminal_full_sell_refresh_symbols
    positions=repos.load_positions(DAY,include_epoch_mismatches=True)
    assert terminal_full_sell_refresh_symbols(positions=positions,trade_date=DAY,
        env="practice",admitted_scope=SCOPE)==(LS,)
    changed=[]
    def rollover(conn,cursor,statement,parameters,context,executemany):
        if "WITH active_epoch AS" not in statement or changed:return
        changed.append(True)
        with f.e.begin() as db:
            db.exec_driver_sql("UPDATE trading_epochs SET status='ENDED'")
            db.execute(sa.text("""INSERT INTO trading_epochs(trading_epoch_id,env,account_id,status)
              VALUES ('new-epoch','practice',:account,'ACTIVE')"""),{"account":RAW})
    sa.event.listen(f.e,"after_cursor_execute",rollover)
    try:
        result=terminal_full_sell_refresh_symbols(positions=positions,trade_date=DAY,
            env="practice",admitted_scope=SCOPE)
        assert changed and result==()
    finally:sa.event.remove(f.e,"after_cursor_execute",rollover)
    assert f.calls==0 and f.db_qty()==7


@requires_pg
def test_ordinary_no_terminal_hint_uses_one_statement_and_multiple_epoch_fails_closed(case):
    if BASE:pytest.skip("candidate only")
    f=case()
    from trader.us.runner.terminal_sell_balance_refresh import terminal_full_sell_refresh_symbols
    positions=repos.load_positions(DAY,include_epoch_mismatches=True)
    calls=[]
    def count(conn,cursor,statement,parameters,context,executemany):
        calls.append(statement)
    sa.event.listen(f.e,"before_cursor_execute",count)
    try:
        result=terminal_full_sell_refresh_symbols(positions=positions,trade_date=DAY,env="practice",admitted_scope=SCOPE)
        assert result==(LS,) and len(calls)==2
        with f.e.begin() as db:
            db.execute(sa.text("""INSERT INTO trading_epochs(trading_epoch_id,env,account_id,status)
               VALUES ('another','practice',:account,'ACTIVE')"""),{"account":RAW})
        calls.clear()
        assert terminal_full_sell_refresh_symbols(positions=positions,trade_date=DAY,
            env="practice",admitted_scope=SCOPE)==()
        assert len(calls)==1
        with f.e.begin() as db:
            db.exec_driver_sql("DELETE FROM trading_epochs WHERE trading_epoch_id='another'")
            db.exec_driver_sql("DELETE FROM us_order_events WHERE submit_attempt_id='attempt3'")
        calls.clear()
        assert terminal_full_sell_refresh_symbols(positions=positions,trade_date=DAY,
            env="practice",admitted_scope=SCOPE)==()
        assert len(calls)==1
    finally:sa.event.remove(f.e,"before_cursor_execute",count)
    assert f.calls==0 and f.db_qty()==7


@requires_pg
@pytest.mark.parametrize("variant",["new_intent_cycle","new_context_cycle","new_epoch","new_account","qty_changed",
    "invalidated","expired","unknown_intent","missing_context"])
def test_changed_exact_lifecycle_or_authority_keeps_canonical_route(case,monkeypatch,variant):
    if BASE:pytest.skip("candidate only")
    f=case();ns,r,_=f.run(30)
    from trader.us.runner.terminal_sell_balance_refresh import (
        skip_exact_native_zero_exit,protection_positions_without_exact_native_zero)
    old=copy.deepcopy(next(p for p in ns["current_positions"] if p["symbol"]==LS))
    intent=copy.deepcopy(old)|dict(side="SELL",qty=7,exit_type="persistent_soft_stop_full_exit",reason="fixture")
    f.ctx.positions_by_symbol={LS:copy.deepcopy(old)}
    assert skip_exact_native_zero_exit(intent,f.ctx)
    assert protection_positions_without_exact_native_zero([old],f.ctx._native_zero_terminal_proofs,f.ctx)==[]
    def cycle(row):
        row.update(position_cycle_id="new-life",position_lifecycle_id="new-life")
        row["meta"].update(position_cycle_id="new-life",position_lifecycle_id="new-life")
    if variant=="new_intent_cycle":cycle(intent)
    elif variant=="new_context_cycle":cycle(f.ctx.positions_by_symbol[LS])
    elif variant=="new_epoch":
        f.ctx.positions_by_symbol[LS]["trading_epoch_id"]="new-epoch"
        intent["trading_epoch_id"]="new-epoch"
    elif variant=="new_account":
        f.ctx.positions_by_symbol[LS]["account_id"]="foreign"
        intent["account_id"]="foreign"
    elif variant=="qty_changed":f.ctx.positions_by_symbol[LS]["qty"]=8
    elif variant=="invalidated":f.ctx.invalidated_symbols.add(LS)
    elif variant=="expired":
        f.ctx._native_zero_terminal_proofs[LS]=replace(f.ctx._native_zero_terminal_proofs[LS],expires_mono=time.monotonic()-1)
    elif variant=="unknown_intent":
        intent={"symbol":LS,"side":"SELL","qty":7,"exit_type":"persistent_soft_stop_full_exit","reason":"fixture"}
    elif variant=="missing_context":f.ctx.positions_by_symbol={}
    assert not skip_exact_native_zero_exit(intent,f.ctx)
    if variant not in ("new_intent_cycle","unknown_intent"):
        assert protection_positions_without_exact_native_zero([old],f.ctx._native_zero_terminal_proofs,f.ctx)==[old]
    if variant=="new_context_cycle":
        new=f.ctx.positions_by_symbol[LS]
        assert protection_positions_without_exact_native_zero([new],f.ctx._native_zero_terminal_proofs,f.ctx)==[new]
    calls=[]
    monkeypatch.setattr("trader.us.execution.order_router.route_order",
        lambda i,**kw:calls.append(i["symbol"]) or {"status":"WARN_DUPLICATE_EXIT_BLOCKED","intent":i,"broker_submit":False})
    result=ticks.route_exit_orders_immediately([intent],buy_daily_notional=0,position_count=5,
        effective_budget=1000,signal_only=True,kis_order_allowed=False,current_position_symbols={LS},context=f.ctx)
    assert calls==[LS] and result["decisions"][0]["action"]=="DEDUP"
    assert f.db_qty()==7
