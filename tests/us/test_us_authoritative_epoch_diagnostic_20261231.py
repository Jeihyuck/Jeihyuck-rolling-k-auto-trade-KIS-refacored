"""Authoritative US snapshot epoch errors: diagnostic-only, native isolated PG."""
from __future__ import annotations

import logging
from types import SimpleNamespace

import pytest
import sqlalchemy as sa
from sqlalchemy import text

from trader.db import trading_epoch as epoch
from trader.us.db import repos
from trader.us.execution import reconcile
from tests.us.test_us_postgres_integration_real import amgn_pg_engine

MARKER = "[US_POSITIONS][EPOCH_LOOKUP_FAILURE]"
TD = "2026-12-31"
EPOCH = "diagnostic-fixture-epoch"
SAFE_ACCOUNT = "practice:00000000:01"


@pytest.fixture
def scope(monkeypatch):
    for key,value in {"KIS_ENV":"practice","STRATEGY_ENV":"practice",
                        "CANO":"00000000","ACNT_PRDT_CD":"01",
                        "WSL_RUN_MARKET":"US"}.items():
        monkeypatch.setenv(key,value)
    return SAFE_ACCOUNT


def test_epoch_diagnostic_preserves_chained_cause_and_scope(caplog,scope,monkeypatch):
    class FixtureDriverError(RuntimeError):
        sqlstate="57014"
    driver=FixtureDriverError("private original SQL + account " + SAFE_ACCOUNT)
    class Conn:
        def execute(self,*args,**kwargs):
            raise driver
    monkeypatch.setattr(epoch,"inspect",lambda conn:SimpleNamespace(has_table=lambda table:True))
    with caplog.at_level(logging.WARNING):
        with epoch.us_authoritative_snapshot_epoch_diagnostics():
            for _ in range(2):
                with pytest.raises(epoch.TradingEpochError,match="ACTIVE_TRADING_EPOCH_UNAVAILABLE") as exc:
                    epoch.active_trading_epoch_id(Conn(),env="practice",account_id=scope)
                assert exc.value.__cause__ is driver
        # Scope is reset on success or exception; unrelated path logs nothing new.
        with pytest.raises(epoch.TradingEpochError):
            epoch.active_trading_epoch_id(Conn(),env="practice",account_id=scope)
    records=[r.getMessage() for r in caplog.records if MARKER in r.getMessage()]
    assert len(records)==2
    assert "lookup_ordinal=1 phase=initial stage=active_select" in records[0]
    assert "lookup_ordinal=2 phase=repeat stage=active_select" in records[1]
    assert all("sqlstate=57014" in row and "error_type=FixtureDriverError" in row for row in records)
    assert all(SAFE_ACCOUNT not in row and "private original SQL" not in row for row in records)


def test_table_not_visible_keeps_original_fail_closed_error(caplog,scope,monkeypatch):
    monkeypatch.setattr(epoch,"inspect",lambda conn:SimpleNamespace(has_table=lambda table:False))
    with caplog.at_level(logging.WARNING):
        with epoch.us_authoritative_snapshot_epoch_diagnostics():
            with pytest.raises(epoch.TradingEpochError,match="ACTIVE_TRADING_EPOCH_UNAVAILABLE") as exc:
                epoch.active_trading_epoch_id(object(),env="practice",account_id=scope)
            assert isinstance(exc.value.__cause__,epoch.TradingEpochError)
            assert "ACTIVE_TRADING_EPOCH_TABLE_MISSING" in str(exc.value.__cause__)
    records=[r.getMessage() for r in caplog.records if MARKER in r.getMessage()]
    assert len(records)==1 and "stage=table_not_visible" in records[0]
    assert "sqlstate=UNKNOWN" in records[0] and SAFE_ACCOUNT not in records[0]


@pytest.mark.parametrize("failure",["inspect_first","select_repeat"])
def test_actual_authoritative_snapshot_preserves_previous_and_rolls_back(amgn_pg_engine,scope,monkeypatch,caplog,failure):
    from trader.db.schema import schema_for_engine
    import trader.us.original_buy_lineage as lineage
    import trader.us.execution.us_legacy_nine_active_sell as legacy
    e=amgn_pg_engine
    assert e.url.host in {"127.0.0.1","localhost"} and e.url.database=="us_ci_amgn_original_buy_proof"
    schema_for_engine(e).trading_epochs.create(e,checkfirst=True)
    with e.begin() as conn:
        conn.execute(text("INSERT INTO trading_epochs(trading_epoch_id,env,account_id,status,reason) VALUES (:e,'practice',:a,'ACTIVE','ISOLATED_DIAGNOSTIC')"),{"e":EPOCH,"a":scope})

    # Isolate the authoritative custody/policy path from optional original
    # BUY proof lookups. Neither fake proof authorizes any order.
    monkeypatch.setattr(lineage,"verified_new_buy_snapshot_identity",lambda **kw:None)
    monkeypatch.setattr(lineage,"verified_carried_us_snapshot_identity",lambda **kw:None)
    monkeypatch.setattr(legacy,"verified_legacy_snapshot_context",lambda *a,**kw:None)
    def raw(symbol,qty):
        return {"symbol":symbol,"exchange":"NASDAQ","qty":qty,"avg_cost":100,
                "current_px":101,"orderable_qty":qty,"meta":{}}
    # Baseline persisted previous holdings; must survive an interrupted full
    # authoritative snapshot, rather than closing or partially replacing.
    assert repos.save_position_snapshot([raw("OLD",3)],trade_date=TD,
        balance_fetch_status="OK",balance_parse_status="OK",
        authoritative_positions=True,preserve_previous_positions=False)==1
    payload=[raw("NEW1",2),raw("NEW2",4)]
    monkeypatch.setattr(reconcile,"_get_balance_force_refresh",lambda provider:{
        "positions":payload,"total_pvs":"606","raw_output1_count":2,
        "normalized_position_count":2,"position_symbols":["NEW1","NEW2"],
        "balance_parse_status":"OK","balance_complete":True,"balance_authoritative":True,
    })
    reached=[]
    actual_inspect=epoch.inspect
    def failing_inspect(conn):
        reached.append("initial")
        # Real native PostgreSQL error poisons the outer transaction.
        conn.exec_driver_sql("SELECT nonexistent_epoch_diagnostic_column")
        return actual_inspect(conn)
    def fail_third_select(conn,cursor,stmt,params,context,executemany):
        if "SELECT trading_epoch_id" not in stmt or "FROM trading_epochs" not in stmt:
            return
        reached.append("select")
        if len(reached)==3:
            # Initial scope plus first position's repeated policy lookup have
            # succeeded and the NEW1 row is already visible *inside* the tx.
            assert conn.execute(text("SELECT count(*) FROM us_positions WHERE symbol='NEW1'")).scalar_one()==1
            conn.exec_driver_sql("SELECT nonexistent_epoch_diagnostic_column")
    if failure=="inspect_first":
        monkeypatch.setattr(epoch,"inspect",failing_inspect)
    else:
        sa.event.listen(e,"before_cursor_execute",fail_third_select)
    try:
        with caplog.at_level(logging.WARNING):
            result=reconcile.reconcile_positions(provider=object(),trade_date=TD)
    finally:
        if failure=="select_repeat":
            sa.event.remove(e,"before_cursor_execute",fail_third_select)
        else:
            monkeypatch.setattr(epoch,"inspect",actual_inspect)
    assert result["status"]=="POSITION_PERSIST_ERROR"
    assert result["balance_fetch_status"]=="OK"
    assert result["preserve_previous_positions"] is True and result["block_new_entry"] is True
    assert "ACTIVE_TRADING_EPOCH_UNAVAILABLE" in result["error"]
    with e.connect() as conn:
        rows=conn.execute(text("SELECT symbol,qty FROM us_positions ORDER BY symbol")).all()
    assert rows==[("OLD",3)]
    records=[r.getMessage() for r in caplog.records if MARKER in r.getMessage()]
    assert len(records)==1
    expected=("lookup_ordinal=1 phase=initial stage=table_inspect" if failure=="inspect_first"
              else "lookup_ordinal=3 phase=repeat stage=active_select")
    assert expected in records[0] and "sqlstate=42703" in records[0]
    assert "owns_connection=0" in records[0] and SAFE_ACCOUNT not in records[0]
    assert "nonexistent_epoch_diagnostic_column" not in records[0]
    # No cached epoch or retry: a genuinely fresh later successful reconcile
    # is allowed and preserves the original stale-closure semantics.
    clean=reconcile.reconcile_positions(provider=object(),trade_date=TD)
    assert clean["status"]=="OK" and clean["position_snapshot_committed"] is True
    with e.connect() as conn:
        rows=conn.execute(text("SELECT symbol,qty FROM us_positions ORDER BY symbol")).all()
    assert rows==[("NEW1",2),("NEW2",4),("OLD",0)]
