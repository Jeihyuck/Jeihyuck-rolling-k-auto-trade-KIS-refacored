"""Exact native PG trend leaf replay for the real sell-evaluation runner.

A synthetic holdings/candidate fixture, not a replay of actual broker orders.
"""
from __future__ import annotations
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timezone
import os
import statistics
import time
import uuid
from unittest.mock import patch

import pytest
import sqlalchemy as sa

from trader.us.db import repos
from trader.us.position_trend_state import (
    choose_trend_time_exit, filter_add_to_existing_by_trend_state,
)
from trader.us.trend_exact_row_save import try_save_exact_trend_leaf
from trader.us.runner.trade_tick_runner import _update_position_trends_for_tick
from trader.us.market_calendar import previous_completed_us_session

TD = "2026-12-29"
NOW = datetime(2026,12,29,15,0,tzinfo=timezone.utc)
OLD = "2026-12-29T14:45:00+00:00"
ACCOUNT = "practice:fixture-account"
EPOCH = "fixture-trend-active-epoch"
SYMS = ["DHR","PG","REGN","TMO","GD","APP","ZS","LSCC","PANW","AAPL",
        "MSFT","V","MA","JPM","COST"]
ENV = {"WSL_RUN_MARKET":"US","KIS_ENV":"practice","STRATEGY_ENV":"practice",
       "US_ORDER_ARMED":"1","US_TREND_EXACT_ROW_SAVE_ENABLED":"1",
       "US_RISK_STATE_FORCE_SCHEMA_DDL":"0","PBCORE_TEST_POSTGRES_URL":""}


def fixture_url():
    # Only exact disposable GitHub PostgreSQL fixtures; never accept DB_URL.
    if os.getenv("US_TREND_EXACT_TEST_PG") == "1":
        return "postgresql+psycopg://fixture:fixture@127.0.0.1:55436/us_trend_exact"
    for db in ("us_ci", "kr_ci"):
        if os.getenv("PBCORE_TEST_POSTGRES_URL") == (
                f"postgresql+psycopg2://postgres:postgres@localhost:5432/{db}"):
            return f"postgresql+psycopg://postgres:postgres@127.0.0.1:5432/{db}"
    pytest.skip("exact isolated PostgreSQL service not enabled")


@contextmanager
def fixture_db():
    url=fixture_url()
    schema="us_trend_exact_"+uuid.uuid4().hex[:16]
    admin=sa.create_engine(url)
    with admin.begin() as c:
        c.exec_driver_sql(f"CREATE SCHEMA {schema}")
    e=sa.create_engine(url, connect_args={"options":f"-c search_path={schema}"},
                       pool_size=1,max_overflow=0)
    def epoch(conn=None, required=None):
        # Same query-shaped latency for both sides. Real active-epoch account
        # logic belongs to its existing tests; no real account exists here.
        assert conn is not None
        return conn.execute(sa.text("SELECT :id"), {"id":EPOCH}).scalar_one()
    try:
        with patch.dict(os.environ,ENV), \
             patch.object(repos,"_get_engine_or_none",return_value=e), \
             patch.object(repos,"_active_us_epoch",side_effect=epoch), \
             patch("trader.account_state.get_account_key",return_value=ACCOUNT):
            with e.begin() as c: repos._ensure_us_position_risk_state_table(c)
            yield e
    finally:
        e.dispose()
        with admin.begin() as c:
            c.exec_driver_sql(f"DROP SCHEMA {schema} CASCADE")
        admin.dispose()


def life(symbol):
    return {"lifecycle_id":"life-"+symbol,"position_cycle_id":"life-"+symbol,
            "portfolio_epoch_id":"portfolio-"+symbol,"env":"practice","account_id":ACCOUNT,
            "trading_epoch_id":EPOCH,"strategy_owner":"US_STANDARD","is_open":True,
            "last_seen_qty":10,"high_watermark":110.5,"high_watermark_at":OLD,
            "high_watermark_source":"us_position_risk_state"}


def old_trend(symbol):
    prior=previous_completed_us_session(TD).isoformat()
    return {"lifecycle_id":"life-"+symbol,"updated_at":OLD,
            "daily_metrics_trade_date":TD,"daily_metrics_as_of":prior,
            "daily_history_quality":"OK","ma20":102.0,"ma50":100.0,"ma150":95.0,
            "ma200":90.0,"rs_20d":-0.01,"rs_60d":0.02,"daily_bar_count":260,
            "last_daily_update_trade_date":TD,"final30_absent_streak":2,
            "below_ma20_streak":2,"below_ma50_streak":1,"trend_trim_pending":False,
            "trend_trim_done":False,"time_stop_trim_pending":True,
            "time_stop_trim_order_key":"fixture-order-"+symbol,
            "time_stop_trim_done":False,"trend_exit_done":False}


def seed(e, symbols, *, missing_trend=False, prior_date=False):
    with e.begin() as c:
        c.execute(sa.text("DELETE FROM us_position_risk_state"))
        for i,symbol in enumerate(symbols):
            state={"lifecycle":life(symbol),"trend":old_trend(symbol),
                   "soft_stop_execution":{"soft_stop_partial_done":True,"position_lifecycle_id":"life-"+symbol},
                   "opaque_evidence":{"proof":"unchanged"}}
            if missing_trend and i==0: state.pop("trend")
            c.execute(sa.text("""
              INSERT INTO us_position_risk_state
              (trading_epoch_id,trade_date,symbol,state,updated_at,
               soft_stop_breach_count,first_soft_stop_seen_at,last_soft_stop_seen_at,
               lowest_price_since_breach,last_price,last_pnl_pct)
              VALUES (:ep,:td,:sym,CAST(:state AS jsonb),CAST(:stamp AS timestamptz),
                      2,CAST(:stamp AS timestamptz),CAST(:stamp AS timestamptz),91,99,-.01)
            """),{"ep":EPOCH,"td":"2026-12-28" if prior_date and i==0 else TD,
                  "sym":symbol,"state":repos._json_param(state),"stamp":OLD})


def inputs(symbols):
    positions=[{"symbol":s,"exchange":"NASDAQ","qty":10,"orderable_qty":10,
                "entry_price":100.0,"resolved_current_price":99.0 if i%2 else 106.0,
                "holding_trade_days":3,"position_lifecycle_id":"life-"+s}
               for i,s in enumerate(symbols)]
    # Eight candidate slots, four of which are already held.
    candidates=list(symbols[:4])+["EXAA","EXBB","EXCC","EXDD"]
    locked=[{"symbol":s,"trade_date":TD,"score":1.0,"score_final":1.0,
             "trend_score":0.4,"exchange":"NASDAQ"} for s in candidates]
    return positions,locked,[{"symbol":s,"side":"BUY"} for s in candidates]


class Provider:
    def get_current_price(self,*args):
        raise AssertionError("synthetic snapshot has resolved price; no quote I/O")
    def get_daily_prices(self,*args,**kwargs):
        raise AssertionError("no broker daily call")


def readback(e):
    with e.connect() as c:
        return [dict(r) for r in c.execute(sa.text("""
          SELECT trading_epoch_id,trade_date,symbol,soft_stop_breach_count,
                 first_soft_stop_seen_at,last_soft_stop_seen_at,lowest_price_since_breach,
                 last_price,last_pnl_pct,state
          FROM us_position_risk_state ORDER BY trade_date,symbol
        """)).mappings()]


def stats(values):
    v=sorted(values)
    return {"mean_ms":statistics.mean(v),"p50_ms":statistics.median(v),
            "p95_ms":v[(95*len(v)+99)//100-1],"max_ms":max(v)}


def replay(e,symbols,flag,*,measure=True):
    positions,locked,buys=inputs(symbols)
    counts={"cursor":0,"checkout":0}
    def cursor(*args):
        counts["cursor"]+=1
        if measure: time.sleep(.002)
    def checkout(*args):
        counts["checkout"]+=1
        if measure: time.sleep(.001)
    sa.event.listen(e,"before_cursor_execute",cursor)
    sa.event.listen(e,"checkout",checkout)
    try:
        with patch.dict(os.environ,{"US_TREND_EXACT_ROW_SAVE_ENABLED":flag}), \
             patch("trader.us.db.price_daily_repo.load_recent_us_daily_bars", return_value=[]):
            start=time.perf_counter()
            out,summary,_,_=_update_position_trends_for_tick(
                positions=positions,provider=Provider(),trade_date=TD,now=NOW,
                locked_watchlist_cache=locked,watchlist_cache_source="synthetic")
            sells=[choose_trend_time_exit(p,p["trend"],
                      pnl_pct=(p["resolved_current_price"]-100)/100,orderable_qty=10)
                   for p in out]
            kept,blocked=filter_add_to_existing_by_trend_state(buys,out)
            elapsed=(time.perf_counter()-start)*1000
    finally:
        sa.event.remove(e,"before_cursor_execute",cursor)
        sa.event.remove(e,"checkout",checkout)
    return (out,summary,sells,kept,blocked),readback(e),counts,elapsed


def test_real_runner_5_10_15_holdings_and_eight_buy_candidates_same_inputs():
    with fixture_db() as e:
        for n in (5,10,15):
            symbols=SYMS[:n]
            timings={"0":[],"1":[]}
            aggregate={}
            # One warmup, then at least three timed repetitions each.
            for repeat in range(4):
                pair={}
                for flag in ("0","1"):
                    seed(e,symbols)
                    pair[flag]=replay(e,symbols,flag)
                    if repeat:
                        timings[flag].append(pair[flag][3])
                old,new=pair["0"],pair["1"]
                assert old[:2]==new[:2]  # decisions, flags, persisted scalars + JSON
                assert old[2]["checkout"]==1+2*n
                assert new[2]["checkout"]==1+n
                assert new[2]["cursor"]<old[2]["cursor"]
                aggregate={flag:pair[flag][2] for flag in ("0","1")}
            print("US_TREND_EXACT_ACTUAL_RUNNER_SYNTHETIC",
                  {"holdings":n,"candidates":8,"repeats":3,"delay_sql_ms":2,
                   "delay_checkout_ms":1,"counts":aggregate,
                   "baseline":stats(timings["0"]),"optimized":stats(timings["1"])})


def test_changed_stage_qty_hwm_and_prior_or_new_state_never_fast_overwritten():
    with fixture_db() as e:
        seed(e,["PG"])
        old=repos.load_us_position_risk_state("PG",TD)
        updated=dict(old["state"]["trend"],updated_at=NOW.isoformat())
        # Stage4 changes stage and lifecycle after the earlier snapshot.
        with e.begin() as c:
            c.execute(sa.text("""
                UPDATE us_position_risk_state
                SET state=jsonb_set(jsonb_set(jsonb_set(state,'{trend,trend_trim_done}','true'),
                    '{lifecycle,last_seen_qty}','7'),'{lifecycle,high_watermark}','120'),
                    updated_at=NOW()
                WHERE symbol='PG' AND trade_date=:td AND trading_epoch_id=:ep
            """),{"td":TD,"ep":EPOCH})
        changed=readback(e)
        assert try_save_exact_trend_leaf(symbol="PG",trade_date=TD,trend=updated,
                   lifecycle_id="life-PG",preloaded_latest_risk=old) is None
        assert readback(e)==changed
        # Legacy fresh save must retain all stage/HWM/soft counter evidence.
        result=replay(e,["PG"],"1",measure=False)
        leaf=result[1][0]["state"]
        assert leaf["lifecycle"]["last_seen_qty"]==7 and leaf["lifecycle"]["high_watermark"]==120
        assert leaf["trend"]["trend_trim_done"] is True and result[1][0]["soft_stop_breach_count"]==2
        # New and prior-day rows retain existing fallback semantics.
        for case in ("missing_trend","prior_date"):
            pair={}
            for flag in ("0","1"):
                seed(e,["PG"],**{case:True})
                pair[flag]=replay(e,["PG"],flag,measure=False)
            assert pair["0"][:2]==pair["1"][:2]


def test_wrong_owner_account_epoch_scope_and_native_update_failure_no_mutation():
    with fixture_db() as e:
        seed(e,["PG"]); row=repos.load_us_position_risk_state("PG",TD)
        trend=dict(row["state"]["trend"],updated_at=NOW.isoformat())
        before=readback(e)
        for field,value in (("account_id","other"),("strategy_owner","US_INFINITE"),
                            ("position_cycle_id","other"),("high_watermark",99)):
            altered=deepcopy(row); altered["state"]["lifecycle"][field]=value
            assert try_save_exact_trend_leaf(symbol="PG",trade_date=TD,trend=trend,
                      lifecycle_id="life-PG",preloaded_latest_risk=altered) is None
        with patch.dict(os.environ,{"KIS_ENV":"real"}):
            assert try_save_exact_trend_leaf(symbol="PG",trade_date=TD,trend=trend,
                      lifecycle_id="life-PG",preloaded_latest_risk=row) is None
        assert readback(e)==before
        seen=[]
        def poison(conn,cursor,stmt,params,context,executemany):
            if "UPDATE us_position_risk_state AS target" in stmt:
                seen.append(stmt)
                return "SELECT no_such_fixture_column",{}
            return stmt,params
        sa.event.listen(e,"before_cursor_execute",poison,retval=True)
        try:
            with pytest.raises(sa.exc.DBAPIError):
                try_save_exact_trend_leaf(symbol="PG",trade_date=TD,trend=trend,
                           lifecycle_id="life-PG",preloaded_latest_risk=row)
        finally:
            sa.event.remove(e,"before_cursor_execute",poison)
        assert len(seen)==1 and readback(e)==before
