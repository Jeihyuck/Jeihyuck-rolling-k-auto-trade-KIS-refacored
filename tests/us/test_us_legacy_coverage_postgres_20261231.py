"""Real isolated PostgreSQL proof-to-coverage acceptance (dedicated service)."""
import pytest
from tests.us.test_us_legacy_nine_active_sell_20261111 import (
    scenario, EPOCH, RAW_ACCOUNT, SYMBOL,
)

def test_coverage_legacy_original_bridge_actual_isolated_postgresql(scenario,monkeypatch):
    """Native PG read-only advisory queries feed the real coverage producer.

    Explicit fixture-only DB URL, temp tables, fake account, no order transport.
    No operations on any application or hosted database.
    """
    import json,os
    from contextlib import contextmanager
    from sqlalchemy import create_engine,text
    from sqlalchemy.engine import make_url
    from trader.us.db import repos
    from trader.us.execution.us_legacy_nine_active_sell import enrich_legacy_nine_v2_decision_position
    from trader.us.runner.protection_coverage import ProtectionCoverageEvidence,ProtectionCoverageTracker
    url=os.getenv("US_COVERAGE_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("dedicated isolated PostgreSQL fixture not configured")
    parsed=make_url(url)
    assert parsed.drivername.startswith("postgresql")
    assert parsed.host in ("127.0.0.1","localhost") and parsed.database=="coverage_fixture"
    db,transport,_=scenario
    engine=create_engine(url,future=True)
    try:
        with engine.begin() as conn:
            for ddl in (
                """CREATE TEMP TABLE us_positions(symbol text, qty integer, exchange text,
                    as_of date, meta jsonb, account_id text, trading_epoch_id text,
                    portfolio_epoch_id text, position_cycle_id text,
                    created_at timestamptz default now()) ON COMMIT DROP""",
                """CREATE TEMP TABLE us_position_risk_state(trade_date date,state jsonb,
                    symbol text,trading_epoch_id text) ON COMMIT DROP""",
                """CREATE TEMP TABLE us_orders(id bigserial,trade_date date,order_no text,
                    qty_requested integer,qty_filled integer,status text,meta jsonb,
                    account_id text,trading_epoch_id text,portfolio_epoch_id text,
                    position_cycle_id text,client_order_key text,symbol text,side text,
                    env text,dry_run boolean) ON COMMIT DROP""",
                """CREATE TEMP TABLE us_fills(id bigserial,trade_date date,order_no text,
                    side text,qty integer,meta jsonb,account_id text,trading_epoch_id text,
                    portfolio_epoch_id text,position_cycle_id text,client_order_key text,
                    symbol text) ON COMMIT DROP""",
                """CREATE TEMP TABLE us_profit_capture_lifecycle(trade_date date,
                    position_lifecycle_id text,stage text,stage_status text,symbol text,
                    trading_epoch_id text) ON COMMIT DROP""",
            ):
                conn.exec_driver_sql(ddl)
            conn.execute(text("""INSERT INTO us_positions(symbol,qty,exchange,as_of,meta,
              trading_epoch_id) VALUES(:symbol,:qty,:exchange,:as_of,CAST(:meta AS jsonb),:epoch)"""),
              {**db.position,"meta":json.dumps(db.position["meta"]),"epoch":EPOCH})
            conn.execute(text("""INSERT INTO us_position_risk_state VALUES
                (:trade_date,CAST(:state AS jsonb),:symbol,:epoch)"""),
                {"trade_date":db.history["trade_date"],"state":json.dumps({"lifecycle":db.history["lifecycle"]}),
                 "symbol":SYMBOL,"epoch":EPOCH})
            for side,rows in [("BUY",[db.buy]),("SELL",db.sell_orders)]:
                for row in rows:
                    conn.execute(text("""INSERT INTO us_orders(trade_date,order_no,qty_requested,
                      qty_filled,status,meta,trading_epoch_id,symbol,side,env,dry_run)
                      VALUES(:trade_date,:order_no,:qty_requested,:qty_filled,:status,
                        CAST(:meta AS jsonb),:epoch,:symbol,:side,'practice',false)"""),
                      {**row,"meta":json.dumps(row["meta"]),"epoch":EPOCH,"symbol":SYMBOL,"side":side})
            for row in db.fills:
                conn.execute(text("""INSERT INTO us_fills(trade_date,order_no,side,qty,meta,
                  trading_epoch_id,symbol) VALUES(:trade_date,:order_no,:side,:qty,
                    CAST(:meta AS jsonb),:epoch,:symbol)"""),
                    {**row,"meta":json.dumps(row["meta"]),"epoch":EPOCH,"symbol":SYMBOL})
            for row in db.stages:
                conn.execute(text("""INSERT INTO us_profit_capture_lifecycle VALUES
                    (:trade_date,:position_lifecycle_id,:stage,:stage_status,:symbol,:epoch)"""),
                    {**row,"symbol":SYMBOL,"epoch":EPOCH})
            class TestEngine:
                @contextmanager
                def connect(self):
                    yield conn
            monkeypatch.setattr(repos,"_get_engine_or_none",lambda:TestEngine())
            monkeypatch.setattr(repos,"_active_us_epoch",lambda *a,**k:EPOCH)
            position={"symbol":SYMBOL,"qty":4,"exchange":"NYSE","strategy_owner":"US_STANDARD","meta":{}}
            enriched=enrich_legacy_nine_v2_decision_position(position,trade_date="2026-11-11")
            assert enriched is not position
            assert enriched["_legacy_nine_db_original_provenance"]["verified_holding_qty"]==4
            enriched.update(resolved_entry_price=100,resolved_current_price=101,
                exit_quote_evidence={"price":101,"source":"KIS_LIVE","quality":"FRESH","asof_epoch":1000})
            ev=ProtectionCoverageEvidence([enriched],authoritative=True,observed_mono=10,env="practice",full_roster=True)
            ev.evaluated(enriched,outcome="HOLD",completed_mono=11,now_epoch=1001)
            assert ProtectionCoverageTracker(0).observe_tick({"protection_coverage":ev.result()},11)["status"]=="OK"
            assert not enriched.get("portfolio_epoch_id")
            assert not enriched.get("automated_sell_authorized")
            # A duplicate native original fill invalidates the original bridge.
            conn.exec_driver_sql("""INSERT INTO us_fills(trade_date,order_no,side,qty,meta,trading_epoch_id,symbol)
                  SELECT trade_date,order_no,side,qty,meta,trading_epoch_id,symbol
                    FROM us_fills WHERE side='SELL'""")
            bad=enrich_legacy_nine_v2_decision_position(position,trade_date="2026-11-11")
            assert bad is position
            assert not transport.order_days_requested
    finally:
        engine.dispose()
