"""Native atomic HWM no-op snapshot replay; all brokers/db isolated."""
from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timezone
import os
import statistics
import random
import time
import uuid
from unittest.mock import patch

import pytest
import sqlalchemy as sa

from trader.us.db import repos
from trader.us.pb1.us_exit_engine import prepare_exit_position_snapshots, evaluate_exit
from trader.us.entry_exit_contract import build_us_entry_exit_contract
from trader.us.atomic_hwm_noop import take_committed_noop

TD="2026-12-29"
NOW=datetime(2026,12,29,18,0,tzinfo=timezone.utc)
OLD="2026-12-29T16:45:00+00:00"
ACCOUNT="practice:fixture"
EPOCH="fixture-active"
SYMS=["PG","REGN","GD","APP","ZS","LSCC","PANW","AAPL","MSFT","V",
      "MA","JPM","COST","KO","JNJ"]
ENV={"WSL_RUN_MARKET":"US","KIS_ENV":"practice","STRATEGY_ENV":"practice",
     "US_ORDER_ARMED":"1","US_ATOMIC_SOFT_STOP_ENABLED":"1",
     "US_ATOMIC_HWM_NOOP_ENABLED":"1","US_EXIT_QUOTE_PREFETCH_ENABLED":"0",
     "US_RISK_STATE_FORCE_SCHEMA_DDL":"0","PBCORE_TEST_POSTGRES_URL":"",
     "US_OPEN_VOL_GUARD_ENABLED":"0"}


def fixture_url():
    if os.getenv("US_ATOMIC_HWM_TEST_PG")=="1":
        return "postgresql+psycopg://fixture:fixture@127.0.0.1:55437/us_atomic_hwm"
    for db in ("us_ci","kr_ci"):
        if os.getenv("PBCORE_TEST_POSTGRES_URL")==f"postgresql+psycopg2://postgres:postgres@localhost:5432/{db}":
            return f"postgresql+psycopg://postgres:postgres@127.0.0.1:5432/{db}"
    pytest.skip("exact isolated PostgreSQL fixture not enabled")


@contextmanager
def fixture_db():
    url=fixture_url(); schema="us_atomic_hwm_"+uuid.uuid4().hex[:16]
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
            c.execute(sa.text("""
                INSERT INTO us_position_risk_state
                (trading_epoch_id,trade_date,symbol,state,updated_at,soft_stop_breach_count,
                 first_soft_stop_seen_at,last_soft_stop_seen_at,lowest_price_since_breach,last_price,last_pnl_pct)
                VALUES (:ep,:td,:sym,CAST(:state AS jsonb),CAST(:at AS timestamptz),:cnt,
                        CAST(:at AS timestamptz),CAST(:at AS timestamptz),96.5,96.5,-.035)
            """),{"ep":EPOCH,"td":TD,"sym":sym,"state":repos._json_param(state),"at":OLD,"cnt":burden})


class Provider:
    def __init__(self,price):self.price=price
    def get_current_price(self,symbol,exchange):
        return {"last":self.price if not isinstance(self.price,dict) else self.price[symbol],
                "asof":NOW.isoformat(),"source":"WS_FIXTURE","quality":"OK"}


def persisted(e):
    with e.connect() as c:
        return [dict(row) for row in c.execute(sa.text("""
            SELECT symbol,soft_stop_breach_count,first_soft_stop_seen_at,last_soft_stop_seen_at,
                   lowest_price_since_breach,last_price,last_pnl_pct,state
            FROM us_position_risk_state ORDER BY symbol
        """)).mappings()]


def comparable(snap):
    # Only actual wall-clock receipt/DB write stamps are not same-input values.
    keys=("symbol","qty","entry_price","resolved_current_price","resolved_pnl_pct",
          "high_watermark","high_watermark_at","high_watermark_source",
          "position_lifecycle_id","soft_stop_breach_count","soft_stop_partial_done")
    out={k:snap.get(k) for k in keys}
    out["risk_state"]={k:v for k,v in (snap.get("risk_state") or {}).items() if k!="updated_at"}
    return out


def decisions(snapshots):
    # Actual exit evaluation, separate safety and trend time pass. No route,
    # submit or transport allowed. Recorded obligations are isolated fakes.
    out=[]
    with patch("trader.us.protective_stop_obligation.record_confirmed_stop",return_value=True):
        for include_trend in (False,True):
            for p in snapshots:
                it=evaluate_exit(p,float(p["resolved_current_price"]),now=NOW,
                                 include_trend_time=include_trend)
                out.append(None if it is None else
                           tuple(it.get(k) for k in ("symbol","side","qty","exit_type","reason")))
    return out


def stats(values):
    v=sorted(values)
    return {"mean_ms":statistics.mean(v),"p50_ms":statistics.median(v),
            "p95_ms":v[(95*len(v)+99)//100-1],"max_ms":max(v)}


def replay(e,symbols,flag,*,price=99.5,delay_sql=.002,delay_checkout=.001):
    calls={"cursor":0,"checkout":0};callbacks=[]
    def count(*a):
        calls["cursor"]+=1
        if delay_sql:time.sleep(delay_sql)
    def checkout(*a):
        calls["checkout"]+=1
        if delay_checkout:time.sleep(delay_checkout)
    sa.event.listen(e,"before_cursor_execute",count);sa.event.listen(e,"checkout",checkout)
    try:
        with patch.dict(os.environ,{"US_ATOMIC_HWM_NOOP_ENABLED":flag}):
            start=time.perf_counter()
            snaps=prepare_exit_position_snapshots([pos(s) for s in symbols],Provider(price),NOW,
                      on_snapshot_ready=lambda p:callbacks.append(p["symbol"]))
            elapsed=(time.perf_counter()-start)*1000
    finally:
        sa.event.remove(e,"before_cursor_execute",count);sa.event.remove(e,"checkout",checkout)
    assert callbacks==symbols and len(snaps)==len(symbols)
    return [comparable(p) for p in snaps],persisted(e),decisions(snaps),calls,elapsed


def test_native_snapshot_same_read_only_hwm_same_risk_and_exit_decisions_5_10_15():
    with fixture_db() as (e,_):
        for n in (5,10,15):
            symbols=SYMS[:n]
            # Fixed 8 candidate workload remains unchanged; this benchmark only
            # times the actual snapshot preparation, not their BUY evaluations.
            candidates=[{"symbol":s,"side":"BUY"} for s in
                        list(symbols[:4])+["EXAA","EXBB","EXCC","EXDD"]]
            assert len(candidates)==8
            # Keep the original real elapsed-time gate with its exact delay
            # model. Three repeats made nearest-rank P95 the single worst
            # sample. Balanced reproducible random ordering removes the
            # fixed baseline-first bias; no retry, trimming or outlier removal.
            for delay_sql,delay_checkout,repeats in ((.002,.001,24),(0,0,12)):
                samples={"0":[],"1":[]}; counts={}; deltas=[]
                schedule=[("0","1"),("1","0")]*(repeats//2)
                random.Random(20261231+n).shuffle(schedule)
                # One warmup for each orientation, excluded a priori.
                for repeat,order in enumerate([("0","1"),("1","0")]+schedule):
                    pair={}
                    for flag in order:
                        seed(e,symbols)
                        pair[flag]=replay(e,symbols,flag,delay_sql=delay_sql,
                                          delay_checkout=delay_checkout)
                        if repeat>=2:samples[flag].append(pair[flag][-1])
                    a,b=pair["0"],pair["1"]
                    assert a[:3]==b[:3]
                    assert a[3]["checkout"]==2*n and b[3]["checkout"]==n
                    assert b[3]["cursor"]<a[3]["cursor"]
                    actual={f:pair[f][3] for f in ("0","1")}
                    if counts:assert counts==actual
                    counts=actual
                    if repeat>=2:deltas.append(a[-1]-b[-1])
                baseline=stats(samples["0"]); optimized=stats(samples["1"])
                print("US_ATOMIC_HWM_ACTUAL_SNAPSHOT_SYNTHETIC",{
                    "holdings":n,"unchanged_candidates":8,"repeats":repeats,
                    "delay_sql_ms":delay_sql*1000,"delay_checkout_ms":delay_checkout*1000,
                    "counts":counts,"baseline":baseline,"optimized":optimized,
                    "paired_wins":sum(d>0 for d in deltas),
                    "paired_delta_ms":stats(deltas),"raw_ms":samples})
                # Zero-delay local host data is a separate observation; the
                # original controlled-delay gate remains strict on measured
                # wall mean AND nearest-rank P95, not synthetic arithmetic.
                if delay_sql:
                    assert optimized["mean_ms"] < baseline["mean_ms"]
                    assert optimized["p95_ms"] < baseline["p95_ms"]


def test_new_high_and_confirmed_soft_breach_still_same_after_atomic_path():
    with fixture_db() as (e,_):
        for price in (105.0,96.5,93.0):
            pair={}
            for flag in ("0","1"):
                seed(e,["PG"]);pair[flag]=replay(e,["PG"],flag,price=price)
            assert pair["0"][:3]==pair["1"][:3]
            row=pair["1"][1][0]
            if price>101:
                assert row["state"]["lifecycle"]["high_watermark"]==price
            else:
                assert row["state"]["lifecycle"]["high_watermark"]==101
                assert row["soft_stop_breach_count"]==2
            if price==93.0:
                assert any(it and it[1]=="SELL" and it[2]==10 for it in pair["1"][2])


def test_epoch_lock_held_through_risk_commit_and_proof_cannot_be_reused():
    with fixture_db() as (e,other):
        seed(e,["PG"])
        p=pos("PG"); seen=[]
        def verify_lock(conn,cursor,stmt,*args):
            if "INSERT INTO us_position_risk_state AS old" not in stmt:return
            with other.connect() as c:
                with pytest.raises(sa.exc.DBAPIError) as err:
                    with c.begin():
                        c.exec_driver_sql("SET LOCAL lock_timeout='50ms'")
                        c.execute(sa.text("UPDATE trading_epochs SET status='ENDED' WHERE trading_epoch_id=:ep"),{"ep":EPOCH})
                assert err.value.orig.sqlstate=="55P03"
                seen.append(True)
        sa.event.listen(e,"after_cursor_execute",verify_lock)
        try:
            committed=repos.update_us_soft_stop_risk_state_atomic(
                symbol="PG",trade_date=TD,pnl_pct=-.005,current_price=99.5,
                now=NOW,soft_stop_pct=.03,hwm_position=p,hwm_entry_price=100.0)
        finally:
            sa.event.remove(e,"after_cursor_execute",verify_lock)
        assert seen==[True]
        p["risk_state"]=committed
        args=dict(committed=committed,position=p,symbol="PG",trade_date=TD,
                  lifecycle_id="life-PG",current_price=99.5,entry_price=100.0,now=NOW)
        assert take_committed_noop(**args)["high_watermark"]==101
        assert take_committed_noop(**args) is None
        # A new observation / changed quantity can never consume an old proof.
        seed(e,["PG"])
        p=pos("PG");committed=repos.update_us_soft_stop_risk_state_atomic(
                symbol="PG",trade_date=TD,pnl_pct=-.005,current_price=99.5,
                now=NOW,soft_stop_pct=.03,hwm_position=p,hwm_entry_price=100.0)
        p["risk_state"]=committed;p["qty"]=7
        assert take_committed_noop(**{**args,"committed":committed,"position":p}) is None


def _baseline_atomic_risk_writer():
    """Exact 12/30 operating source, not an approximation of the old query."""
    import ast
    import subprocess
    base = "4b21e46253ae6ef0b6160c1f997172de3c5c6120"
    source = subprocess.check_output(
        ["git", "show", base + ":trader/us/db/repos.py"], text=True)
    node = next(n for n in ast.parse(source).body
                if isinstance(n, ast.FunctionDef)
                and n.name == "update_us_soft_stop_risk_state_atomic")
    namespace = dict(vars(repos))
    exec(compile(ast.Module(body=[node], type_ignores=[]), "<operating-risk-writer>", "exec"),
         namespace)
    return namespace[node.name]


def _epoch_fused_snapshot(e, symbols, writer, price, *, delay_sql_ms=0):
    counts={"cursor":0,"checkout":0}; callbacks=[]
    def count(*_):
        counts["cursor"]+=1
        if delay_sql_ms: time.sleep(delay_sql_ms/1000)
    def checkout(*_): counts["checkout"]+=1
    sa.event.listen(e,"before_cursor_execute",count)
    sa.event.listen(e,"checkout",checkout)
    try:
        with patch.object(repos,"update_us_soft_stop_risk_state_atomic",writer):
            start=time.perf_counter()
            snapshots=prepare_exit_position_snapshots(
                [pos(s) for s in symbols],Provider(price),NOW,
                on_snapshot_ready=lambda p:callbacks.append(p["symbol"]))
            actions=decisions(snapshots)
            elapsed=(time.perf_counter()-start)*1000
    finally:
        sa.event.remove(e,"before_cursor_execute",count)
        sa.event.remove(e,"checkout",checkout)
    assert callbacks==symbols and len(snapshots)==len(symbols)
    return [comparable(p) for p in snapshots], persisted(e), actions, counts, elapsed


def test_epoch_fused_actual_native_snapshot_and_two_exit_passes():
    with fixture_db() as (e,_):
        baseline=_baseline_atomic_risk_writer()
        candidate=repos.update_us_soft_stop_risk_state_atomic
        writers={"baseline":baseline,"candidate":candidate}
        for n in (5,10,15):
            symbols=SYMS[:n]
            # Both normal and hard-stop inputs use identical frozen prices.
            # No external KIS connection or actual broker order is permitted.
            prices={s:(93.0 if i==0 else 99.5) for i,s in enumerate(symbols)}
            for delay, repeats in ((0,30),(2,20),(20,10)):
                import random
                rng=random.Random(744+n+delay)
                orders=[list(writers),list(reversed(writers))]*(repeats//2)
                rng.shuffle(orders)
                samples={k:[] for k in writers}; counts={}
                pair_deltas=[]
                for repeat, order in enumerate([list(writers)]+orders):
                    pair={}
                    for name in order:
                        seed(e,symbols)
                        pair[name]=_epoch_fused_snapshot(
                            e,symbols,writers[name],prices,delay_sql_ms=delay)
                        if repeat: samples[name].append(pair[name][-1])
                    a,b=pair["baseline"],pair["candidate"]
                    assert a[:3]==b[:3]  # snapshot, durable risk, every protective/trend policy action
                    assert any(x and x[0]==symbols[0] and x[1]=="SELL" for x in b[2])
                    assert a[3]["checkout"]==b[3]["checkout"]
                    assert a[3]["cursor"]-b[3]["cursor"]==n
                    counts={k:pair[k][3] for k in writers}
                    if repeat: pair_deltas.append(b[-1]-a[-1])
                print("US_ATOMIC_EPOCH_FUSED_ACTUAL_SNAPSHOT",{
                    "holdings":n,"repeats":repeats,"delay_sql_ms":delay,
                    "paired_candidate_minus_base_median_ms":statistics.median(pair_deltas),
                    "paired_candidate_wins":sum(x<0 for x in pair_deltas),
                    "counts":counts,"baseline":stats(samples["baseline"]),
                    "candidate":stats(samples["candidate"])})


def test_epoch_fused_rejects_missing_and_ambiguous_active_without_writing():
    with fixture_db() as (e,_):
        seed(e,["PG"])
        before=persisted(e)
        args=dict(symbol="PG",trade_date=TD,pnl_pct=-.04,current_price=96,
                  now=NOW,soft_stop_pct=.03,hwm_position=pos("PG"),hwm_entry_price=100)
        with e.begin() as c:
            c.execute(sa.text("UPDATE trading_epochs SET status='ENDED'"))
        with pytest.raises(RuntimeError,match="US_ATOMIC_HWM_ACTIVE_EPOCH_UNVERIFIED"):
            repos.update_us_soft_stop_risk_state_atomic(**args)
        assert persisted(e)==before
        with e.begin() as c:
            c.exec_driver_sql("DROP INDEX fixture_one_active")
            c.execute(sa.text("UPDATE trading_epochs SET status='ACTIVE'"))
            c.execute(sa.text("INSERT INTO trading_epochs VALUES ('duplicate','practice',:a,'ACTIVE',NOW(),NOW())"),{"a":ACCOUNT})
        with pytest.raises(RuntimeError,match="US_ATOMIC_HWM_ACTIVE_EPOCH_UNVERIFIED"):
            repos.update_us_soft_stop_risk_state_atomic(**args)
        assert persisted(e)==before
        with e.begin() as c:c.exec_driver_sql("DROP TABLE trading_epochs")
        with pytest.raises(RuntimeError,match="US_ATOMIC_HWM_ACTIVE_EPOCH_TABLE_MISSING"):
            repos.update_us_soft_stop_risk_state_atomic(**args)
        assert persisted(e)==before


def test_epoch_fused_new_generation_never_reuses_old_hwm_identity():
    with fixture_db() as (e,_):
        seed(e,["PG"])
        stale=pos("PG")
        with e.begin() as c:
            c.execute(sa.text("UPDATE trading_epochs SET status='ENDED'"))
            c.execute(sa.text("INSERT INTO trading_epochs VALUES ('next','practice',:a,'ACTIVE',NOW(),NOW())"),{"a":ACCOUNT})
        committed=repos.update_us_soft_stop_risk_state_atomic(
            symbol="PG",trade_date=TD,pnl_pct=-.005,current_price=99.5,
            now=NOW,soft_stop_pct=.03,hwm_position=stale,hwm_entry_price=100)
        assert committed["trading_epoch_id"]=="next"
        assert getattr(committed,"_one_observation_hwm_noop",None) is None
        with e.connect() as c:
            rows=c.execute(sa.text("SELECT trading_epoch_id, soft_stop_breach_count FROM us_position_risk_state ORDER BY trading_epoch_id")).all()
        assert rows==[(EPOCH,1),("next",0)]
