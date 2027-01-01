"""Validation-only scaled isolated Tick benchmark.

Not an operating or original-market replay. Actual run_trade_tick, PB1 exit
snapshots + safety/trend evaluators, risk/claim/router and PostgreSQL native
cumulative ledger are exercised. Complete frozen entry evidence, native
balances/fills/ACK polling, original-position resolver, market overlay and
cluster guards are deterministic fixture boundaries. Stage4 worker and
session scheduling use separate regression tests, not this forced-time Tick.
No HTTP, real KIS, operating DB, or order.
"""
from __future__ import annotations

import time
import os
import pytest
import uuid
import json
from sqlalchemy import text
from datetime import date, timedelta

from trader.us.runner.trade_tick_runner import run_trade_tick
from tests.us.test_us_postgres_integration_real import pg_engine


TICKERS = "GD APP ZS LSCC PANW RTX CME REGN".split()
HOLDINGS = "AAPL MSFT NVDA AMZN GOOGL META TSLA AMD MRVL QCOM AVGO ORCL CRM IBM INTC".split()
TARGETS = {"new":("GD",8),"partial":("APP",6),"delayed":("ZS",10),"restart":("PANW",3)}
SCENARIOS = ("no_trade","new","partial","delayed","restart")


@pytest.fixture
def safe_pg_engine(request):
    from sqlalchemy.engine import make_url
    db=make_url(os.environ["PBCORE_TEST_POSTGRES_URL"])
    if db.host not in {"127.0.0.1","localhost","::1"} or db.database!="us_ci":
        pytest.fail("refusing non-disposable database")
    return request.getfixturevalue("pg_engine")


@pytest.mark.parametrize("count", (5,10,15))
@pytest.mark.parametrize("scenario", SCENARIOS)
@pytest.mark.parametrize("replicate", (0,1,2,3))
def test_isolated_tick_wall(monkeypatch, tmp_path, safe_pg_engine, count, scenario, replicate):
    pg_engine=safe_pg_engine
    from trader.us.db import repos
    from trader.us.execution import order_router
    from trader.us.runner import trade_tick_runner
    # This acceptance is executed twice in the same PostgreSQL service (full suite
    # and the explicit metrics step), and is parametrized.  Durable order keys
    # must therefore identify this individual scenario run rather than collide
    # with evidence intentionally left by a preceding invocation.
    run_token = uuid.uuid4().hex[:12]
    from sqlalchemy.engine import make_url
    db = make_url(os.environ["PBCORE_TEST_POSTGRES_URL"])
    assert db.host in {"127.0.0.1","localhost","::1"} and db.database == "us_ci"


    for key, value in {
        "DRY_RUN": "0", "KIS_ENV": "practice", "STRATEGY_ENV": "practice",
        "TRADING_REGION": "US", "US_AGENT_ENABLED": "1",
        "US_PAPER_TRADING_ENABLED": "1", "US_KIS_ORDER_ALLOWED": "1",
        "US_SESSION_WINDOW_VALID": "1", "US_PREP_CONTRACT_OK": "1",
        "US_BALANCE_AVAILABLE": "1", "US_TQQQ_INFINITE_ENABLED": "0",
        "US_MAX_DAILY_NOTIONAL_USD": "100000",
        "US_MAX_TOTAL_NOTIONAL_USD": "100000",
        "US_ENTRY_EVAL_TIMEOUT_SEC": "20", "US_TICK_DEADLINE_SEC": "360",
        "US_TICK_TIMEOUT_SEC": "360", "US_ALLOW_LEGACY_PREP_FOR_TEST": "1",
        "US_ORDER_JOURNAL_DIR": str(tmp_path / "journal"),
        "US_MIN_ENTRY_EVAL_BUDGET_SEC": "5",
        "US_TICK_NONCRITICAL_MIN_REMAINING_SEC": "5",
    }.items():
        monkeypatch.setenv(key, value)

    # This scenario must be independent of the workflow's default disarmed
    # flags. Enable only the existing mock practice fixture, which blocks
    # every requests Session.request before enabling the practice router.
    # Never relax CI job-level or production order permissions.
    from tests.us.test_us_postgres_integration_real import _enable_mock_practice_router_permissions
    _enable_mock_practice_router_permissions(monkeypatch)

    # Real postgres and the production claim acquisition code are kept on.
    # A DB-offline run is expected to block BUY, never fabricate a mock ACK.
    monkeypatch.setattr(repos, "_active_us_epoch", lambda *_a, **_kw: "incident-epoch")
    repos.reset_memory_stores()
    monkeypatch.setenv("CANO","00000000") # synthetic, not a credential
    monkeypatch.setenv("ACNT_PRDT_CD","01")
    from trader.account_state import get_account_key
    fixture_account=get_account_key(env="practice")
    with pg_engine.begin() as conn:
        conn.execute(text("""CREATE TABLE IF NOT EXISTS us_position_risk_state(
            trade_date DATE NOT NULL, symbol TEXT NOT NULL,
            soft_stop_breach_count INTEGER NOT NULL DEFAULT 0,
            first_soft_stop_seen_at TIMESTAMPTZ, last_soft_stop_seen_at TIMESTAMPTZ,
            lowest_price_since_breach NUMERIC, last_price NUMERIC, last_pnl_pct NUMERIC,
            state JSONB NOT NULL DEFAULT '{}'::jsonb, updated_at TIMESTAMPTZ DEFAULT NOW(),
            trading_epoch_id TEXT NOT NULL)"""))
        conn.execute(text("""CREATE UNIQUE INDEX IF NOT EXISTS
            uq_us_position_risk_state_epoch_date_symbol
            ON us_position_risk_state(trading_epoch_id,trade_date,symbol)"""))
        conn.execute(text("DELETE FROM us_position_risk_state WHERE trading_epoch_id='incident-epoch'"))
        conn.execute(text("DELETE FROM us_positions"))
    positions = [{
        "symbol":symbol,"exchange":"NASDAQ","qty":2,"orderable_qty":2,
        "entry_price":100.0,"avg_price_usd":100.0,"current_price_usd":100.0,
        "position_lifecycle_id":"fixture-"+symbol,"strategy_owner":"US_STANDARD",
        "trading_epoch_id":"incident-epoch","position_cycle_id":"fixture-"+symbol,
        "portfolio_epoch_id":"fixture-p","env":"practice","account_id":fixture_account,
        "entry_price_source":"fixture_entry_price","holding_trade_days":4,
        "opened_trade_date":"2026-10-01","max_price":100.0,
    } for symbol in HOLDINGS[:count]]
    with pg_engine.begin() as conn:
        for p in positions:
            lifecycle={k:p[k] for k in ("env","account_id","trading_epoch_id",
                   "portfolio_epoch_id","position_cycle_id","strategy_owner","opened_trade_date")}
            lifecycle.update(lifecycle_id=p["position_lifecycle_id"],is_open=True,
                             high_watermark=100.0,holding_trade_days=3)
            conn.execute(text("INSERT INTO us_position_risk_state (trading_epoch_id,trade_date,symbol,last_price,last_pnl_pct,state) VALUES ('incident-epoch','2026-10-06',:symbol,100,0,CAST(:state AS jsonb))"),
                         {"symbol":p["symbol"],"state":json.dumps({"lifecycle":lifecycle})})
    monkeypatch.setattr("trader.us.pb1.us_exit_position_resolver.enrich_us_positions_for_exit",
        lambda rows,**kw: ([dict(p) for p in rows],{"total":len(rows),"ok":len(rows),"missing":0,
            "sources":{"synthetic_fixture":len(rows)},"missing_symbols":[]}))
    from trader.us.db import price_daily_repo
    end=date(2026,10,5)
    daily=[{"trade_date":(end-timedelta(days=i)).isoformat(),"close":100.0,
            "open":100.0,"high":101.0,"low":99.0,"volume":10000}
           for i in range(260, -1, -1)]
    monkeypatch.setattr(price_daily_repo,"load_recent_us_daily_bars",lambda **kwargs: list(daily))
    monkeypatch.setenv("US_PROTECTIVE_STOP_LEDGER_MODE","OFF")
    monkeypatch.setenv("US_EXIT_QUOTE_PREFETCH_ENABLED","0")
    monkeypatch.setenv("US_MAX_POSITIONS","35")
    monkeypatch.setenv("US_BLOCK_NEW_ENTRY_AFTER_ET","15:45")
    monkeypatch.setenv("US_STRATEGY_ENGINE","pb1")
    monkeypatch.setenv("US_ENTRY_ENABLED","1")
    monkeypatch.setenv("US_EXIT_ENABLED","1")
    monkeypatch.setattr("trader.us.watchlist_quality.US_MIN_LOCKED_WATCHLIST_COUNT",8)

    from sqlalchemy import event
    sql_executions = {"read": 0, "write": 0}
    def record_statement(_conn, _cursor, statement, _params, _context, _many):
        time.sleep(.01)  # fixed synthetic DB roundtrip, not operating latency
        command = str(statement).lstrip().split(maxsplit=1)[0].upper()
        if command in {"SELECT", "WITH"}:
            sql_executions["read"] += 1
        elif command in {"INSERT", "UPDATE", "DELETE"}:
            sql_executions["write"] += 1
    event.listen(pg_engine, "before_cursor_execute", record_statement)
    # A real practice order is routed to this stub, never the network.
    class Broker:
        stats = {}
        def __init__(self):
            self.buy_calls = []
            self.sell_calls = []
            self.submission_sequence = []
        def place_us_buy_order(self, symbol, exchange, qty, price):
            self.buy_calls.append((symbol, exchange, qty, price))
            self.submission_sequence.append(("BUY", symbol))
            return {"rt_cd": "0", "output": {"ODNO": f"MOCK-BUY-{len(self.buy_calls)}"}}
        def place_us_sell_order(self, symbol, exchange, qty, price):
            self.sell_calls.append((symbol, exchange, qty, price))
            self.submission_sequence.append(("SELL", symbol))
            return {"rt_cd": "0", "output": {"ODNO": f"MOCK-SELL-{len(self.sell_calls)}"}}
        def get_orderable_cash(self, symbol, exchange, price):
            return 15000.0
        def get_balance(self, force_refresh=False):
            return {"positions": [dict(p) for p in positions], "balance_parse_status": "OK",
                    "balance_authoritative": True, "balance_complete": True}
    broker = Broker()

    delay_events = []
    class Provider:
        def __init__(self, offline=False):
            self.offline = offline
        def _get_client(self):
            return broker
        def get_orderable_cash(self, symbol, exchange, price):
            time.sleep(0.005)
            delay_events.append("cash")
            return 15000.0
        def get_current_price(self, symbol, exchange):
            time.sleep(0.005)
            delay_events.append("quote")
            return {"last": 10.0 if symbol in TICKERS else 100.0, "source": "fixture-native-quote", "quality": "ok"}
        def get_balance(self, force_refresh=False):
            return broker.get_balance(force_refresh)
    monkeypatch.setattr("trader.us.data_provider.USDataProvider", Provider)
    monkeypatch.setattr("trader.us.market_calendar.is_us_trading_day", lambda _day: True)
    monkeypatch.setattr("trader.us.market_calendar.market_phase", lambda _now: "REGULAR_MID")
    monkeypatch.setattr("trader.us.budget.resolve_us_order_budget", lambda _cash: {
        "effective_order_budget_usd": 10000.0, "capital_usd_cap": 10000.0,
    })
    def slow_balance(**_kwargs):
        time.sleep(0.005)
        delay_events.append("balance")
        return {
            "status": "OK", "positions": [dict(p) for p in positions], "position_count": len(positions),
            "position_symbols": [p["symbol"] for p in positions], "balance_fetch_status": "OK",
            "balance_parse_status": "OK", "authoritative_positions": True,
            "preserve_previous_positions": False, "total_pvs": 0.0,
            "total_pvs_semantics": "holdings_market_value_usd",
            "account_equity_usd": 15000.0,
            "account_equity_source": "kis_broker_authoritative",
        }
    monkeypatch.setattr("trader.us.execution.reconcile.reconcile_positions", slow_balance)

    def slow_fills(**_kwargs):
        time.sleep(0.005)
        delay_events.append("fills")
        return {"status": "OK", "fills": []}
    monkeypatch.setattr("trader.us.execution.fills.get_fills_today", slow_fills)
    def reconcile_ack_stub(**_kw):
        unresolved = False
        return {
            "status": "WARN" if unresolved else "OK",
            "pending_count": int(unresolved),
            "unresolved_count": int(unresolved),
            "confirmed_count": 0,
            "open_order_pending_count": int(unresolved),
            "symbols_by_status": {},
        }
    monkeypatch.setattr(
        "trader.us.execution.reconcile.reconcile_ack_orders_with_balance",
        reconcile_ack_stub,
    )
    monkeypatch.setattr("trader.us.db.repos.load_today_symbols_sold", lambda **_kw: set())
    monkeypatch.setattr("trader.us.db.repos.save_position_snapshot", lambda *_a, **_kw: 0)
    monkeypatch.setattr("trader.us.db.repos.save_reconcile_log", lambda *_a, **_kw: True)
    monkeypatch.setattr("trader.us.db.repos.get_today_buy_orders_count", lambda *_a, **_kw: 0)
    monkeypatch.setattr("trader.us.db.repos.load_today_committed_buy_notional", lambda *_a, **_kw: 0.0)
    monkeypatch.setattr("trader.us.execution.order_journal.append_order_event", lambda *_a, **_kw: True)
    monkeypatch.setattr("trader.us.market_state_overlay.evaluate_us_market_state", lambda **_kw: {
        "market_state": "NORMAL", "market_regime": "RISK_ON",
        "allow_new_buy": True, "allow_add_to_existing": True,
        "exposure_multiplier": 1.0, "force_entry_block": False,
        "max_single_cluster_ratio": 1.0, "max_ai_tech_ratio": 1.0,
    })
    monkeypatch.setattr("trader.us.portfolio_cluster_guard.evaluate_portfolio_cluster_guard",
                        lambda *_a, **_kw: {
                            "portfolio_cluster_guard_status": "OK",
                            "portfolio_ai_tech_weight": 0.0,
                            "portfolio_cluster_cap_violations": [],
                            "cluster_guard_trim_intents": [],
                            "cluster_guard_trim_notional": 0.0,
                        })
    monkeypatch.setattr("trader.us.runner.trade_tick_runner.evaluate_balance_error_circuit",
                        lambda *_a, **_kw: {"entry_can_proceed": True,
                                            "balance_consecutive_failed_ticks": 0})
    monkeypatch.setattr("trader.us.execution.order_router.same_day_semantic_sell_exists",
                        lambda *_a, **_kw: False)

    rows = [
        {"symbol": name, "exchange": "NASDAQ", "score": 0.95 - i * .003,
         "score_final": 0.95 - i * .003, "trend_score": .90,
         "theme_cluster": "OTHER", "rank_final30": i + 1,
         "classification_source": "locked_final30_fixture",
         "position_state": "NOT_HELD", "position_action": "OPEN_NEW_POSITION",
         "fixture_bucket": "HOT" if i<4 else "WARM"}
        for i, name in enumerate(TICKERS)
    ]
    prep_contract = {
        "status": "OK", "contract_version": "us_sector_rotation_v3",
        "market_regime_version": "us_leading_regime_v1",
        "entry_can_proceed": 1, "trade_can_proceed": 1,
        "final30_trade_ready": True, "cluster_contract_ok": True,
        "cap_violations": [], "trade_block_reason": "",
        "rotation_regime": "BROAD_UP", "allow_new_buy": True,
        "allow_ai_tech_buy": True, "capital_scale": 1.0,
        "max_new_positions": 3, "effective_max_new_positions": 3,
    }
    prep = {"status": "OK", "result": prep_contract}
    seen_eval = []
    accepted_intents = []

    from trader.us.pb1.us_pb1_engine import USPb1Engine
    def fixture_entries(self, *_args, **kwargs):
        watched = _args[6]
        seen_eval.extend(row["symbol"] for row in watched)
        self.last_entry_diagnostics = {"blocked": [], "accepted":0}
        if scenario == "no_trade":
            return []
        symbol, qty = TARGETS[scenario]
        assert symbol in seen_eval, seen_eval
        intent = {
            "symbol":symbol,"exchange":"NASDAQ","trade_date":"2026-10-06",
            "side":"BUY","qty":qty,"limit_price":10.0,"notional_usd":10.0*qty,
            "client_order_key":f"fixture-{run_token}-{symbol}",
            "strategy_owner":"US_STANDARD","strategy_name":"US_STANDARD",
            "position_action":"OPEN_NEW_POSITION","position_state":"NOT_HELD",
            "theme_cluster":"OTHER","classification_source":"locked_final30_fixture",
            "score_final":.95,"rank_final30":TICKERS.index(symbol)+1,
            "market_state":"NORMAL","market_regime":"RISK_ON",
            "meta":{"position_action":"OPEN_NEW_POSITION","position_state":"NOT_HELD",
                    "theme_cluster":"OTHER","classification_source":"locked_final30_fixture",
                    "score_final":.95,"rank_final30":TICKERS.index(symbol)+1,
                    "market_state":"NORMAL","market_regime":"RISK_ON"},
        }
        accepted = kwargs["intent_acceptor"](intent)
        self.last_entry_diagnostics["accepted"]=int(accepted.allowed)
        if accepted.allowed:
            accepted_intents.append(dict(intent))
        return [intent] if accepted.allowed else []
    monkeypatch.setattr(USPb1Engine,"evaluate_entries",fixture_entries)
    monkeypatch.setattr(trade_tick_runner,"_get_strategy_engine",
                        lambda **kw: USPb1Engine(**kw))
    from trader.us.pb1 import us_exit_engine
    prepared = []
    exit_decisions = []
    exit_passes=[]
    orig_prepare = us_exit_engine.prepare_exit_position_snapshots
    orig_generate = us_exit_engine.generate_exit_intents
    from functools import wraps
    @wraps(orig_prepare)
    def capture_prepare(*args,**kwargs):
        result=orig_prepare(*args,**kwargs)
        prepared.extend(p["symbol"] for p in result)
        return result
    @wraps(orig_generate)
    def capture_generate(*args,**kwargs):
        start=time.perf_counter()
        result=orig_generate(*args,**kwargs)
        exit_passes.append({"trend":bool(kwargs.get("include_trend_time",True)),"wall_sec":time.perf_counter()-start,"symbols":sorted(p["symbol"] for p in kwargs.get("prepared_snapshots",[]))})
        exit_decisions.extend((x.get("symbol"),x.get("side"),x.get("qty")) for x in result)
        return result
    monkeypatch.setattr(us_exit_engine,"prepare_exit_position_snapshots",capture_prepare)
    monkeypatch.setattr(us_exit_engine,"generate_exit_intents",capture_generate)
    sql_executions.update(read=0,write=0)
    start=time.perf_counter()
    result = run_trade_tick(
        session="am",env="practice",offline=False,
        force_now="2026-10-06T10:20:00-04:00", tick_index=1,
        kis_order_allowed=True,prep_status_cache=prep,locked_watchlist_cache=rows,
        prep_cache_source="test",watchlist_cache_source="test",
        entry_can_proceed=True,exit_can_proceed=True)
    wall=time.perf_counter()-start
    assert result["status"] not in {"FAILED","ERROR"}, result
    assert sorted(set(prepared)) == sorted(HOLDINGS[:count]), (prepared,result)
    assert set(seen_eval)==set(TICKERS),(seen_eval,result)
    assert not exit_decisions and not broker.sell_calls,(exit_decisions,result)
    assert sql_executions["read"]>0,sql_executions
    wall_sql=dict(sql_executions)
    first_quote_count=delay_events.count("quote")
    assert {x["trend"] for x in exit_passes}=={False,True},exit_passes
    assert all(set(x["symbols"])==set(HOLDINGS[:count]) for x in exit_passes),exit_passes
    measured_exit_passes=list(exit_passes)
    steady_wall=None
    steady_sql=None
    settlement_wall=None
    final_qty=0
    if scenario=="no_trade":
        assert not broker.buy_calls
        prepared.clear();seen_eval.clear();exit_passes.clear();exit_decisions.clear()
        sql_executions.update(read=0,write=0)
        st=time.perf_counter()
        again=run_trade_tick(session="am",env="practice",offline=False,
          force_now="2026-10-06T10:21:00-04:00",tick_index=2,balance_reconcile_interval=1,kis_order_allowed=True,
          prep_status_cache=prep,locked_watchlist_cache=rows,prep_cache_source="test",
          watchlist_cache_source="test",entry_can_proceed=True,exit_can_proceed=True)
        steady_wall=time.perf_counter()-st
        steady_sql=dict(sql_executions)
        assert again["status"] not in {"FAILED","ERROR"},again
        assert sorted(set(prepared))==sorted(HOLDINGS[:count]) and set(seen_eval)==set(TICKERS)
        assert {x["trend"] for x in exit_passes}=={False,True}
        assert not broker.buy_calls and not broker.sell_calls and not exit_decisions
    else:
        symbol,requested=TARGETS[scenario]
        assert len(broker.buy_calls)==1,(broker.buy_calls,result)
        assert broker.buy_calls[0][0]==symbol and broker.buy_calls[0][2]==requested,broker.buy_calls
        assert accepted_intents
        if scenario=="restart":
            pg_engine.dispose()
            repos.reset_memory_stores()
        before=len(broker.submission_sequence)
        duplicate=order_router.route_order(
            accepted_intents[0],kis_client=broker,current_daily_notional_usd=0.0,
            total_portfolio_usd=15000.0,available_cash_usd=15000.0,
            current_position_symbols=set(HOLDINGS[:count]))
        assert duplicate["status"]!="ACK"
        assert len(broker.submission_sequence)==before
        with pg_engine.connect() as conn:
            row=conn.execute(text("SELECT client_order_key,order_no FROM us_orders WHERE trade_date='2026-10-06' AND symbol=:sym AND side='BUY'"),{"sym":symbol}).mappings().one()
        final_qty=requested if scenario!="partial" else max(1,requested-2)
        broker_status="FILLED" if final_qty==requested else "PARTIALLY_FILLED"
        def settle():
            return repos.apply_broker_order_observation(
                trade_date="2026-10-06",client_order_key=row["client_order_key"],
                raw_order_no=row["order_no"],canonical_order_no=row["order_no"],
                symbol=symbol,side="BUY",requested_qty=requested,
                filled_qty=final_qty,remaining_qty=requested-final_qty,
                broker_status=broker_status,evidence_type="KIS_ORDER_CUMULATIVE_ACTUAL",
                raw_row={"requested_qty":requested,"filled_qty":final_qty,
                         "remaining_qty":requested-final_qty,"avg_price":10.0,
                         "symbol":symbol,"side":"BUY","order_no":row["order_no"]})
        st=time.perf_counter()
        if scenario=="delayed":
            time.sleep(.04)
        assert settle()["status"]=="OK"
        assert settle()["status"]=="OK"
        settlement_wall=time.perf_counter()-st
        pg_engine.dispose()
        with pg_engine.connect() as conn:
            proof=conn.execute(text("SELECT o.qty_filled,f.qty AS fill_qty FROM us_orders o JOIN us_fills f ON f.client_order_key=o.client_order_key WHERE o.trade_date='2026-10-06' AND o.symbol=:sym AND o.side='BUY'"),{"sym":symbol}).mappings().one()
        assert int(proof["qty_filled"])==int(proof["fill_qty"])==final_qty,proof
    row={"measurement":"isolated_scaled_wall_NOT_operating_tick",
         "holdings":count,"scenario":scenario,"replicate":replicate,
         "warmup":replicate==0,"tick_wall_sec":wall,
         "latency_metrics":{k:v for k,v in result.items() if k.endswith("_ms") and isinstance(v,(float,int))},
         "settlement_wall_sec":settlement_wall,"sql":wall_sql,"fixed_sql_delay_ms":10,
         "steady_wall_sec":steady_wall,"steady_sql":steady_sql,"exit_passes":measured_exit_passes,
         "quote_count":first_quote_count,
         "candidate_symbols":sorted(seen_eval),
         "exit_snapshots":sorted(prepared),"exit_decisions":exit_decisions,
         "broker_calls":[[a,b] for a,b in broker.submission_sequence],
         "buy_qty":broker.buy_calls[0][2] if broker.buy_calls else 0,
         "settled_qty":final_qty,
         "decision_fixture":True,"native_balance_fills_ack_fixture":True,
         "stage4_worker_active":False,"failure":False}
    print("US_P0_COMBINED_BENCHMARK="+json.dumps(row,sort_keys=True))
