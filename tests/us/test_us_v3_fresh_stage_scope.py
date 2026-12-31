"""One fresh V3 stage truth query. Native disposable PostgreSQL only."""
from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timezone
import hashlib, os, random, statistics, time, uuid
from unittest.mock import patch

import pytest
import sqlalchemy as sa

from trader.us.db import repos
from trader.us.entry_exit_contract import build_us_entry_exit_contract
from trader.us.pb1.swing_runner_exit_v3 import evaluate_v3_from_position
from trader.us.execution.v3_stage_truth import read_v3_lifecycle_stage_states

ACCOUNT="practice:stage-fixture"
HASH=hashlib.sha256(ACCOUNT.encode()).hexdigest()
NOW=datetime(2026,12,29,18,0,tzinfo=timezone.utc)
TD="2026-12-29"
OLD="2026-12-29T16:00:00+00:00"
SYMS=["PG","REGN","GD","APP","ZS","LSCC","PANW","AAPL","MSFT","V","MA","JPM","COST","KO","JNJ"]
ENV={"WSL_RUN_MARKET":"US","KIS_ENV":"practice","STRATEGY_ENV":"practice",
     "US_ORDER_ARMED":"1","US_V3_STAGE_SCOPE_ONE_QUERY_ENABLED":"1",
     "US_SWING_EXIT_MODE":"V3_ACTIVE_PRACTICE","US_SWING_V3_DEPLOY_APPROVED":"1"}

def fixture_url():
    if os.getenv("US_V3_STAGE_SCOPE_TEST_PG")=="1":
        return "postgresql+psycopg://fixture:fixture@127.0.0.1:55438/us_stage_scope"
    for db in ("us_ci","kr_ci"):
        if os.getenv("PBCORE_TEST_POSTGRES_URL")==f"postgresql+psycopg2://postgres:postgres@localhost:5432/{db}":
            return f"postgresql+psycopg://postgres:postgres@127.0.0.1:5432/{db}"
    pytest.skip("exact isolated PostgreSQL fixture not enabled")

@contextmanager
def fixture_db():
    url=fixture_url();schema="us_stage_scope_"+uuid.uuid4().hex[:16]
    admin=sa.create_engine(url)
    with admin.begin() as c:c.exec_driver_sql(f"CREATE SCHEMA {schema}")
    e=sa.create_engine(url,connect_args={"options":f"-c search_path={schema}"},pool_size=1,max_overflow=0)
    try:
        with patch.dict(os.environ,ENV),patch.object(repos,"_get_engine_or_none",return_value=e), \
             patch("trader.account_state.get_account_key",return_value=ACCOUNT), \
             patch("trader.account_state.resolve_env_name",return_value="practice"), \
             patch("trader.us.pb1.v3_atr_readonly_cache.load_verified_kis_daily_cache",return_value=None):
            with e.begin() as c:
                c.exec_driver_sql("""
                  CREATE TABLE trading_epochs (
                    trading_epoch_id TEXT PRIMARY KEY, env TEXT, account_id TEXT,
                    status TEXT, started_at TIMESTAMPTZ, created_at TIMESTAMPTZ)
                """)
                c.execute(sa.text("""
                  INSERT INTO trading_epochs VALUES
                    ('active','practice',:account,'ACTIVE',NOW(),NOW()),
                    ('old','practice',:account,'ENDED',NOW(),NOW())
                """),{"account":ACCOUNT})
                c.exec_driver_sql("""
                  CREATE TABLE us_execution_claims (
                    env TEXT, market TEXT, account_id TEXT, strategy_owner TEXT,
                    lifecycle_id TEXT, position_cycle_id TEXT, portfolio_epoch_id TEXT,
                    action_instance TEXT, action TEXT, action_state TEXT,trading_epoch_id TEXT)
                """)
            yield e
    finally:
        e.dispose()
        with admin.begin() as c:c.exec_driver_sql(f"DROP SCHEMA {schema} CASCADE")
        admin.dispose()

def position(s):
    contract=build_us_entry_exit_contract({
        "symbol":s,"strategy_owner":"US_STANDARD","position_action":"NEW_POSITION_BUY",
        "book":"SWING_BOOK","horizon":"SWING_CARRY"})
    assert contract["version"]=="us_entry_exit_contract_v3"
    lid="life-"+s
    trend={"lifecycle_id":lid,"last_daily_update_trade_date":TD,"trend_data_quality":"ok",
           "daily_history_quality":"OK","trend_state":"HEALTHY"}
    p={"symbol":s,"exchange":"NASDAQ","strategy_owner":"US_STANDARD",
       "qty":10,"orderable_qty":10,"entry_price":100,
       "position_lifecycle_id":lid,"position_cycle_id":lid,"portfolio_epoch_id":"portfolio-"+s,
       "risk_state":{"state":{"lifecycle":{"lifecycle_id":lid,"position_cycle_id":lid,
                         "portfolio_epoch_id":"portfolio-"+s,"high_watermark":120.0,
                         "high_watermark_source":"us_position_risk_state","high_watermark_at":OLD},
                              "trend":deepcopy(trend)}},
       "trend":trend}
    return p,contract

def stage_args(p,contract):
    return {"lifecycle_id":p["position_lifecycle_id"],"position_cycle_id":p["position_cycle_id"],
            "portfolio_epoch_id":p["portfolio_epoch_id"],"contract_sha":contract["sha256"]}

def add_claim(c,p,contract,state,*,epoch="old",action="PROFIT_DEFENSE_PARTIAL",account=HASH,
              portfolio=None):
    c.execute(sa.text("""
      INSERT INTO us_execution_claims VALUES
        ('practice','US',:account,'US_STANDARD',:life,:cycle,:portfolio,:sha,:action,:state,:epoch)
    """),{"account":account,"life":p["position_lifecycle_id"],"cycle":p["position_cycle_id"],
          "portfolio":portfolio or p["portfolio_epoch_id"],"sha":contract["sha256"],
          "action":action,"state":state,"epoch":epoch})

def seed(e,items):
    with e.begin() as c:
        c.exec_driver_sql("DELETE FROM us_execution_claims")
        for i,(p,contract) in enumerate(items):
            if i%3==1:add_claim(c,p,contract,"SATISFIED")
            elif i%3==2:add_claim(c,p,contract,"UNCERTAIN",epoch="active")

def stats(values):
    v=sorted(values)
    return {"mean_ms":statistics.mean(v),"p50_ms":statistics.median(v),
            "p95_ms":v[(95*len(v)+99)//100-1],"max_ms":max(v)}

def replay(e,items,flag,*,delay_sql=.002,delay_checkout=.001):
    counts={"cursor":0,"checkout":0}
    def cursor(*a):
        counts["cursor"]+=1
        if delay_sql:time.sleep(delay_sql)
    def checkout(*a):
        counts["checkout"]+=1
        if delay_checkout:time.sleep(delay_checkout)
    sa.event.listen(e,"before_cursor_execute",cursor);sa.event.listen(e,"checkout",checkout)
    try:
        with patch.dict(os.environ,{"US_V3_STAGE_SCOPE_ONE_QUERY_ENABLED":flag}):
            start=time.perf_counter()
            outputs=[]
            # Actual V3 evaluator is reached by both safety and trend
            # passes. Change trend between observations, keep DB stage truth
            # fresh in both. No transport or order writer is invoked.
            for phase in ("HEALTHY","TRIM"):
                for original,contract in items:
                    p=deepcopy(original);p["trend"]["trend_state"]=phase
                    outputs.append(evaluate_v3_from_position(
                        position=p,current_price=112.,now=NOW,contract=contract))
            elapsed=(time.perf_counter()-start)*1000
    finally:
        sa.event.remove(e,"before_cursor_execute",cursor);sa.event.remove(e,"checkout",checkout)
    return outputs,counts,elapsed

def test_actual_two_v3_evaluations_5_10_15_same_sell_decisions():
    with fixture_db() as e:
        for n in (5,10,15):
            items=[position(s) for s in SYMS[:n]]
            # Candidate set stays fixed; this benchmark times the two actual
            # sell V3 strategy evaluations, not a complete BUY evaluation.
            candidates=list(SYMS[:4])+["EXAA","EXBB","EXCC","EXDD"]
            assert len(candidates)==8
            # The prior 3 fixed-order pairs make nearest-rank p95 the
            # maximum, and always run the baseline before the optimized
            # arm. Preserve the actual wall-time gate with balanced seeded
            # pairs and no post-hoc retry, filtering, or trimming.
            for delay_sql,delay_checkout,repeats in ((.002,.001,24),(0,0,12)):
                samples={"0":[],"1":[]};counts={};deltas=[]
                schedule=[("0","1"),("1","0")]*(repeats//2)
                random.Random(20261231+n).shuffle(schedule)
                # One predetermined warmup per orientation.
                for repeat,order in enumerate([("0","1"),("1","0")]+schedule):
                    pair={}
                    for flag in order:
                        seed(e,items)
                        pair[flag]=replay(e,items,flag,delay_sql=delay_sql,
                                          delay_checkout=delay_checkout)
                        if repeat>=2:samples[flag].append(pair[flag][-1])
                    a,b=pair["0"],pair["1"]
                    assert a[0]==b[0]
                    assert len(a[0])==2*n and any(x["action"]=="SELL" for x in a[0])
                    assert a[1]["checkout"]==4*n and b[1]["checkout"]==2*n
                    assert a[1]["cursor"]==6*n and b[1]["cursor"]==2*n
                    actual={f:pair[f][1] for f in ("0","1")}
                    if counts:assert actual==counts
                    counts=actual
                    if repeat>=2:deltas.append(a[-1]-b[-1])
                baseline=stats(samples["0"]); optimized=stats(samples["1"])
                print("US_V3_STAGE_FRESH_ACTUAL_EVALUATOR_SYNTHETIC",{
                    "holdings":n,"unchanged_candidates":8,"repeats":repeats,
                    "delay_sql_ms":delay_sql*1000,"delay_checkout_ms":delay_checkout*1000,
                    "counts":counts,"baseline":baseline,"optimized":optimized,
                    "paired_wins":sum(d>0 for d in deltas),
                    "paired_delta_ms":stats(deltas),"raw_ms":samples})
                # Zero-delay host timings are an additional observation.
                # The original controlled mean AND p95 gate stays strict.
                if delay_sql:
                    assert optimized["mean_ms"]<baseline["mean_ms"]
                    assert optimized["p95_ms"]<baseline["p95_ms"]


def test_prior_epoch_precedence_and_changed_stage_between_checks():
    with fixture_db() as e:
        p,contract=position("PG");args=stage_args(p,contract)
        for flag in ("0","1"):
            seed(e,[(p,contract)])
            with patch.dict(os.environ,{"US_V3_STAGE_SCOPE_ONE_QUERY_ENABLED":flag}):
                first=evaluate_v3_from_position(position=p,current_price=112.,now=NOW,contract=contract)
                assert first["action"]=="SELL" and first["qty"]==5
                with e.begin() as c:
                    add_claim(c,p,contract,"SATISFIED")  # old epoch original cycle
                    add_claim(c,p,contract,"UNCERTAIN",epoch="active")
                    add_claim(c,p,contract,"OPEN",account="different-account")
                    add_claim(c,p,contract,"OPEN",action="RUNNER_FINAL",portfolio="wrong-portfolio")
                assert read_v3_lifecycle_stage_states(**args)=={
                    "PROFIT_DEFENSE_PARTIAL":"ACTIVE_ORDER","RUNNER_FINAL":"NOT_TRIGGERED"}
                second=evaluate_v3_from_position(position=p,current_price=112.,now=NOW,contract=contract)
                assert second["action"]=="HOLD" and second["partial_budget_state"]=="ACTIVE_ORDER"
                with e.begin() as c:
                    c.exec_driver_sql("DELETE FROM us_execution_claims WHERE trading_epoch_id='active'")
                p2=deepcopy(p);p2["trend"]["trend_state"]="EXIT";p2["qty"]=5;p2["orderable_qty"]=5
                third=evaluate_v3_from_position(position=p2,current_price=112.,now=NOW,contract=contract)
                assert third["action"]=="SELL" and third["stage"]=="RUNNER_FINAL" and third["qty"]==5
                with e.begin() as c:add_claim(c,p,contract,"REJECTED")
                assert read_v3_lifecycle_stage_states(**args)["PROFIT_DEFENSE_PARTIAL"]=="BLOCKED"

def test_unknown_active_scope_native_error_and_non_target_fallback():
    with fixture_db() as e:
        p,contract=position("PG");args=stage_args(p,contract)
        unknown={"PROFIT_DEFENSE_PARTIAL":"UNKNOWN","RUNNER_FINAL":"UNKNOWN"}
        with e.begin() as c:
            c.exec_driver_sql("UPDATE trading_epochs SET status='ENDED'")
        assert read_v3_lifecycle_stage_states(**args)==unknown
        with e.begin() as c:
            c.exec_driver_sql("UPDATE trading_epochs SET status='ACTIVE'")
        assert read_v3_lifecycle_stage_states(**args)==unknown  # contradictory two active epochs
        with e.begin() as c:
            c.exec_driver_sql("UPDATE trading_epochs SET status='ENDED' WHERE trading_epoch_id='old'")
        seen=[]
        def poison(conn,cursor,stmt,params,ctx,em):
            if "WITH active_scope AS" in stmt:
                seen.append(stmt);return "SELECT no_such_fixture_column",{}
            return stmt,params
        sa.event.listen(e,"before_cursor_execute",poison,retval=True)
        try: assert read_v3_lifecycle_stage_states(**args)==unknown
        finally:sa.event.remove(e,"before_cursor_execute",poison)
        assert len(seen)==1
        # Non-target scope uses the original separately-scoped read, not the
        # optimization; it still cannot turn DB errors into NOT_TRIGGERED.
        seen.clear()
        sa.event.listen(e,"before_cursor_execute",poison,retval=True)
        try:
            with patch.dict(os.environ,{"US_ORDER_ARMED":"0"}):
                assert read_v3_lifecycle_stage_states(**args)=={
                    "PROFIT_DEFENSE_PARTIAL":"NOT_TRIGGERED","RUNNER_FINAL":"NOT_TRIGGERED"}
        finally:sa.event.remove(e,"before_cursor_execute",poison)
        assert not seen
