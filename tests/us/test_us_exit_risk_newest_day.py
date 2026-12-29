"""Fresh exact newest-day resolver projection. Native disposable PostgreSQL."""
from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timezone, timedelta, date
import os
import statistics
import time
import uuid
from unittest.mock import patch

import pytest
import sqlalchemy as sa

from trader.us.db import repos
from trader.us.pb1.us_exit_engine import evaluate_exit
from trader.us.pb1.us_exit_position_resolver import enrich_us_positions_for_exit, _position_identity
from trader.us.pb1.exit_risk_newest_day import load_exit_risk_candidates
from trader.us.entry_exit_contract import build_us_entry_exit_contract


TD="2026-12-29"
NOW=datetime(2026,12,29,18,0,tzinfo=timezone.utc)
OLD="2026-12-29T16:45:00+00:00"
ACCOUNT="practice:fixture"
EPOCH="fixture-active"
SYMS=["PG","REGN","GD","APP","ZS","LSCC","PANW","AAPL","MSFT","V",
      "MA","JPM","COST","KO","JNJ"]
ENV={"WSL_RUN_MARKET":"US","KIS_ENV":"practice","STRATEGY_ENV":"practice",
     "US_ORDER_ARMED":"1","US_ATOMIC_SOFT_STOP_ENABLED":"1",
     "US_EXIT_RISK_NEWEST_DAY_ENABLED":"1","US_EXIT_QUOTE_PREFETCH_ENABLED":"0",
     "US_RISK_STATE_FORCE_SCHEMA_DDL":"0","PBCORE_TEST_POSTGRES_URL":"",
     "US_OPEN_VOL_GUARD_ENABLED":"0"}


def fixture_url():
    if os.getenv("US_EXIT_NEWEST_DAY_TEST_PG")=="1":
        return "postgresql+psycopg://fixture:fixture@127.0.0.1:55439/us_exit_newest_day"
    for db in ("us_ci","kr_ci"):
        if os.getenv("PBCORE_TEST_POSTGRES_URL")==f"postgresql+psycopg2://postgres:postgres@localhost:5432/{db}":
            return f"postgresql+psycopg://postgres:postgres@127.0.0.1:5432/{db}"
    pytest.skip("exact isolated PostgreSQL fixture not enabled")


@contextmanager
def fixture_db():
    url=fixture_url(); schema="us_exit_newest_day_"+uuid.uuid4().hex[:16]
    admin=sa.create_engine(url)
    with admin.begin() as c:c.exec_driver_sql(f"CREATE SCHEMA {schema}")
    e=sa.create_engine(url,connect_args={"options":f"-c search_path={schema}"},pool_size=1,max_overflow=0)
    other=sa.create_engine(url,connect_args={"options":f"-c search_path={schema}"})
    try:
        with patch.dict(os.environ,ENV), \
             patch.object(repos,"_get_engine_or_none",return_value=e), \
             patch("trader.account_state.get_account_key",return_value=ACCOUNT), \
             patch("trader.account_state.resolve_env_name",return_value="practice"), \
             patch("trader.us.stop_policy_revision.attach_approved_revisions",side_effect=lambda positions:positions):
            with e.begin() as c:
                c.exec_driver_sql("""
                    CREATE TABLE trading_epochs (
                      trading_epoch_id TEXT PRIMARY KEY, env TEXT NOT NULL,
                      account_id TEXT NOT NULL, status TEXT NOT NULL,
                      started_at TIMESTAMPTZ NOT NULL, created_at TIMESTAMPTZ NOT NULL)
                """)
                c.exec_driver_sql("CREATE UNIQUE INDEX fixture_one_active ON trading_epochs(env,account_id) WHERE status='ACTIVE'")
                c.execute(sa.text("INSERT INTO trading_epochs VALUES (:ep,'practice',:account,'ACTIVE',NOW(),NOW())"),{"ep":EPOCH,"account":ACCOUNT})
                repos._ensure_us_position_risk_state_table(c)
                # Real empty native pending-SELL relation, not a failing query
                # or a patched guard. No order is ever inserted or submitted.
                c.exec_driver_sql("""
                    CREATE TABLE us_orders(symbol TEXT, side TEXT, trade_date DATE,
                       status TEXT, dry_run BOOLEAN, trading_epoch_id TEXT,
                       updated_at TIMESTAMPTZ, created_at TIMESTAMPTZ)
                """)
            yield e,other
    finally:
        e.dispose();other.dispose()
        with admin.begin() as c:c.exec_driver_sql(f"DROP SCHEMA {schema} CASCADE")
        admin.dispose()


def pos(sym, qty=10):
    contract=build_us_entry_exit_contract({
        "symbol":sym,"strategy_owner":"US_STANDARD","sleeve_id":"US_STANDARD",
        "book":"SWING_BOOK","horizon":"SWING_CARRY","exit_policy":"US_SWING_DEFAULT",
        "entry_strategy":"us_pb1","entry_signal_type":"pullback",
        "entry_style_selected":"ENTRY_PULLBACK","reasons":["ENTRY_PULLBACK"],
        "score_breakdown":{"pullback":0.8},"filters_passed":["score","risk"],
    })
    return {"symbol":sym,"exchange":"NASDAQ","qty":qty,"orderable_qty":qty,
            "entry_price":100.0,"env":"practice","account_id":ACCOUNT,
            "trading_epoch_id":EPOCH,"portfolio_epoch_id":"portfolio-"+sym,
            "position_cycle_id":"life-"+sym,"position_lifecycle_id":"life-"+sym,
            "strategy_owner":"US_STANDARD","meta":{"entry_exit_contract":contract},
            "holding_trade_days":2}


def seed(e,symbols,*,high=101.0,qty=10,burden=1):
    with e.begin() as c:
        c.execute(sa.text("DELETE FROM us_position_risk_state"))
        for sym in symbols:
            life={"env":"practice","account_id":ACCOUNT,"trading_epoch_id":EPOCH,
                  "portfolio_epoch_id":"portfolio-"+sym,"position_cycle_id":"life-"+sym,
                  "lifecycle_id":"life-"+sym,"strategy_owner":"US_STANDARD",
                  "is_open":True,"last_seen_qty":qty,"high_watermark":high,
                  "high_watermark_at":OLD,"high_watermark_source":"us_position_risk_state",
                  "opened_at":OLD,"opened_trade_date":TD,"opened_at_source":"confirmed_buy_fill"}
            state={"lifecycle":life,"trend":{"lifecycle_id":"life-"+sym,"trend_trim_done":True},
                   "soft_stop_execution":{"position_lifecycle_id":"life-"+sym,"soft_stop_partial_done":False},
                   "other_proof":{"unchanged":True}}
            # 24 days/symbol approximates the observed 48,622 / 2,208
            # raw rows/position; fixture data are entirely invented.
            # Leaf includes a real frozen contract to model actual JSON width.
            state["lifecycle"]["entry_policy"]={"entry_exit_contract":pos(sym)["meta"]["entry_exit_contract"]}
            rows=[]
            for d in range(24):
                td=(date.fromisoformat(TD)-timedelta(days=d)).isoformat()
                rows.append({"ep":EPOCH,"td":td,"sym":sym,"state":repos._json_param(state),"at":OLD,"cnt":burden})
            c.execute(sa.text("""
                INSERT INTO us_position_risk_state
                (trading_epoch_id,trade_date,symbol,state,updated_at,soft_stop_breach_count,
                 first_soft_stop_seen_at,last_soft_stop_seen_at,lowest_price_since_breach,last_price,last_pnl_pct)
                VALUES (:ep,:td,:sym,CAST(:state AS jsonb),CAST(:at AS timestamptz),:cnt,
                        CAST(:at AS timestamptz),CAST(:at AS timestamptz),96.5,96.5,-.035)
            """),rows)


def stats(values):
    v=sorted(values)
    return {"mean_ms":statistics.mean(v),"p50_ms":statistics.median(v),
            "p95_ms":v[(95*len(v)+99)//100-1],"max_ms":max(v)}


def decisions(resolved):
    out=[]
    with patch("trader.us.protective_stop_obligation.record_confirmed_stop",return_value=True):
        for p in resolved:
            intent=evaluate_exit(p, 90.0, now=NOW, include_trend_time=False)
            out.append(None if intent is None else tuple(intent.get(k) for k in ("symbol","side","qty","exit_type","reason")))
    return out


def replay(e,positions,flag):
    calls={"cursor":0,"checkout":0,"risk_rows":0}
    def count(*a):calls["cursor"]+=1
    def checkout(*a):calls["checkout"]+=1
    def after(conn,cursor,stmt,*a):
        if "candidate_rank" in stmt:
            calls["risk_rows"] += cursor.rowcount
    sa.event.listen(e,"before_cursor_execute",count)
    sa.event.listen(e,"after_cursor_execute",after)
    sa.event.listen(e,"checkout",checkout)
    try:
        with patch.dict(os.environ,{"US_EXIT_RISK_NEWEST_DAY_ENABLED":flag}):
            start=time.perf_counter()
            result=enrich_us_positions_for_exit(deepcopy(positions),trade_date=TD,env="practice")
            elapsed=(time.perf_counter()-start)*1000
    finally:
        sa.event.remove(e,"before_cursor_execute",count)
        sa.event.remove(e,"after_cursor_execute",after)
        sa.event.remove(e,"checkout",checkout)
    return result,decisions(result[0]),calls,elapsed


def test_actual_resolver_full_scope_and_sell_parity_5_10_15():
    with fixture_db() as (e,_):
        for n in (5,10,15):
            syms=SYMS[:n]
            seed(e,syms)
            positions=[pos(s) for s in syms]
            candidates=list(range(8))  # unchanged, no BUY evaluation in this component
            samples={"0":[],"1":[]};counts={}
            for repeat in range(41):
                pair={}
                for flag in (("0","1") if repeat%2==0 else ("1","0")):
                    pair[flag]=replay(e,positions,flag)
                    if repeat:samples[flag].append(pair[flag][-1])
                assert pair["0"][:2]==pair["1"][:2]
                assert all(x and x[1]=="SELL" and x[2]==10 for x in pair["1"][1])
                assert pair["0"][2]["risk_rows"]==24*n
                assert pair["1"][2]["risk_rows"]==n
                assert pair["0"][2]["cursor"]==pair["1"][2]["cursor"]
                counts={f:pair[f][2] for f in ("0","1")}
            print("US_EXIT_NEWEST_DAY_ACTUAL_RESOLVER",{"holdings":n,"unchanged_candidates":len(candidates),
                  "repeated_samples":40,"counts":counts,"no_artificial_delay":True,
                  "baseline":stats(samples["0"]),"optimized":stats(samples["1"])})
            assert stats(samples["1"])["mean_ms"] < stats(samples["0"])["mean_ms"]
            assert stats(samples["1"])["p95_ms"] < stats(samples["0"])["p95_ms"]


def test_foreign_newer_row_prior_scope_malformed_and_fresh_change():
    with fixture_db() as (e,_):
        symbols=["PG","REGN","GD","APP","ZS"];seed(e,symbols)
        positions=[pos(s) for s in symbols]
        # PG: newest canonical row becomes foreign -> older exact match.
        # REGN: malformed newest state -> older exact match.
        # GD: current canonical row and an additional same-date prior epoch;
        # retain both ties even though only one matches the current epoch.
        with e.begin() as c:
            c.execute(sa.text("""UPDATE us_position_risk_state SET state=jsonb_set(state,'{lifecycle,account_id}','"foreign"') WHERE symbol='PG' AND trade_date=:td"""),{"td":TD})
            c.execute(sa.text("""UPDATE us_position_risk_state SET state='"legacy-malformed"'::jsonb WHERE symbol='REGN' AND trade_date=:td"""),{"td":TD})
            c.execute(sa.text("""
                INSERT INTO us_position_risk_state(trading_epoch_id,trade_date,symbol,state,updated_at)
                VALUES('prior',:td,'GD','{"lifecycle":{"lifecycle_id":"life-GD","env":"practice","account_id":"foreign","strategy_owner":"US_STANDARD"}}',NOW())
            """),{"td":TD})
        identities={p["symbol"]:_position_identity(p,env="practice") for p in positions}
        rows,narrowed=load_exit_risk_candidates(symbols,TD,identities)
        assert narrowed=={"GD","APP","ZS"}
        assert len(rows["PG"])==24 and len(rows["REGN"])==24 and len(rows["GD"])==2
        before=replay(e,positions,"0");after=replay(e,positions,"1")
        assert before[:2]==after[:2]
        # Second observation must see the now-new state, no cross-call cache.
        with e.begin() as c:
            c.execute(sa.text("""UPDATE us_position_risk_state SET state=jsonb_set(state,'{lifecycle,high_watermark}','150') WHERE symbol='GD' AND trading_epoch_id=:ep AND trade_date=:td"""),{"ep":EPOCH,"td":TD})
        second=replay(e,positions,"1");third=replay(e,positions,"0")
        assert second[:2]==third[:2]
        assert second[0][0][2]["high_watermark"]==150
        assert after[0][0][2]["high_watermark"]!=150
        # Duplicate identities do not narrow shared symbol (no synthetic identity).
        duplicated=positions+[dict(positions[2],position_lifecycle_id="other")]
        assert replay(e,duplicated,"0")[:2]==replay(e,duplicated,"1")[:2]
