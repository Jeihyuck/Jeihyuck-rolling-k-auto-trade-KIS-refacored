"""CLOSE notional report: one scoped native ledger, no journal cash replay."""
from __future__ import annotations

import hashlib
import json
import os
import time
from pathlib import Path
from uuid import uuid4

import pytest
import sqlalchemy as sa

from trader.us.runner import daily_report_runner as report_runner
from trader.us.db import repos
from trader.us.execution import order_journal, reconcile

DAY = "2026-12-31"
EPOCH = "fixture-epoch"
RAW_ACCOUNT = "fixture-account"
ACCOUNT = hashlib.sha256(RAW_ACCOUNT.encode("utf-8")).hexdigest()
PG = "postgresql+psycopg://fixture:fixture@127.0.0.1:55439/us_close_notional?sslmode=disable"
requires_pg = pytest.mark.skipif(os.getenv("US_CLOSE_NOTIONAL_TEST_PG") != "1",
                                 reason="isolated native PostgreSQL report fixture")


def _row(key, order, side, qty, price, *, day=DAY, epoch=EPOCH, account=ACCOUNT, meta=None):
    return dict(fill_idempotency_key=key, order_no=order, client_order_key="client-"+order,
                side=side, symbol="FIXTURE", account_id=account, trading_epoch_id=epoch,
                trade_date=day, qty=qty, price_usd=price,
                meta=json.dumps(meta or {"fill_evidence_type":"KIS_EXECUTION_ACTUAL"}))


def _journal(rows):
    """Multiple cumulative observations, never separate economic receipts."""
    events = []
    for i, row in enumerate(rows):
        base = dict(submit_attempt_id=f"attempt-{i}", broker_order_no=row["order_no"],
                    client_order_key=row["client_order_key"], side=row["side"],
                    trade_date=DAY, account_id=ACCOUNT, trading_epoch_id=EPOCH,
                    symbol="FIXTURE")
        for kind in ("BROKER_SUBMIT_STARTED", "BROKER_ACK_RECEIVED", "DB_ACK_PERSISTED"):
            events.append({**base, "event_type": kind})
        for j in range(4 if i == 0 else 3):
            events.append({**base, "event_type": "ORDER_PARTIALLY_FILLED" if i==j==0 else "ORDER_FILLED",
                           "raw_response_hash": f"observation-{i}-{j}",
                           "fill_price": row["price_usd"], "cumulative_filled_qty": row["qty"]})
        events.append(dict(events[-1]))  # exact journal notification replay
    return events


@pytest.fixture
def fixture(monkeypatch, tmp_path):
    control = sa.create_engine(PG)
    schema = "fixture_" + uuid4().hex
    with control.begin() as conn:
        conn.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
    engine = sa.create_engine(PG, connect_args={"options": f"-csearch_path={schema}"})
    with engine.begin() as conn:
        conn.exec_driver_sql("""CREATE TABLE us_fills(
          side text, symbol text, order_no text, client_order_key text,
          fill_idempotency_key text, account_id text, trading_epoch_id text,
          trade_date date, qty numeric, price_usd numeric, meta jsonb)""")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("US_DAILY_REPORT_BASE", "reports/us_daily")
    monkeypatch.setenv("US_RECONCILE_WORKER_MODE", "LEGACY")
    monkeypatch.setattr(repos, "_get_engine_or_none", lambda: engine)
    monkeypatch.setattr(repos, "_active_us_epoch", lambda *_a, **_k: EPOCH)
    monkeypatch.setattr("trader.account_state.get_account_key", lambda **_k: RAW_ACCOUNT)
    monkeypatch.setattr("trader.account_state.resolve_env_name", lambda: "practice")
    for name, val in (("load_locked_us_watchlist", []), ("load_us_prep_status", None),
                      ("load_positions", []), ("load_us_daily_orders_for_report", []),
                      ("load_today_fills", []), ("load_execution_claim_health", {"available": True}),
                      ("load_broker_recovery_health", {"available": True})):
        monkeypatch.setattr(repos, name, lambda *_a, _val=val, **_k: _val)
    monkeypatch.setattr(report_runner, "load_balance_confirmed_count", lambda *_a: 0)
    monkeypatch.setattr(report_runner, "load_router_summary_ack_count", lambda *_a, **_k: 0)
    monkeypatch.setattr(report_runner, "load_schedule_health_fallback",
                        lambda *_a, **_k: {"daily_sell_notional_filled": 99999.0,
                                           "daily_buy_notional_filled": 99999.0,
                                           "daily_net_notional_filled": 99999.0})
    monkeypatch.setattr(report_runner, "_load_close_final_balance_positions", lambda *_a: [])
    monkeypatch.setattr("trader.us.data_provider.USDataProvider", lambda **_k: object())
    monkeypatch.setattr(reconcile, "classify_ack_orders_with_final_balance",
                        lambda **_k: {"orders": [], "counts": {}, "pending_order_count": 0})
    from trader.us.runner import order_chain_verification
    monkeypatch.setattr(order_chain_verification, "audit_us_order_chains",
                        lambda *_a: {"status": "OK", "orders": []})
    events = []
    monkeypatch.setattr(order_journal, "load_order_events", lambda *_a, **_k: list(events))
    def insert(rows):
        with engine.begin() as conn:
            conn.execute(sa.text("""INSERT INTO us_fills VALUES(
              :side,:symbol,:order_no,:client_order_key,:fill_idempotency_key,:account_id,
              :trading_epoch_id,:trade_date,:qty,:price_usd,CAST(:meta AS jsonb))"""), rows)
    # Audit only report read path after fixture writes, not fixture creation.
    queries = []
    def listener(conn, cursor, statement, parameters, context, executemany):
        queries.append(statement.strip())
    sa.event.listen(engine, "before_cursor_execute", listener)
    def run(summary=None):
        root = Path("reports/us_daily") / DAY
        root.mkdir(parents=True, exist_ok=True)
        # Stale/zero CLOSE summary and scheduler payload must not replace
        # current-day canonical ledger values.
        (root/"close_summary.json").write_text(json.dumps(summary or {
            "daily_buy_notional_filled": 0.0, "daily_sell_notional_filled":0.0,
            "daily_net_notional_filled":0.0, "session_orders_sent":0,
            "session_fills_confirmed_notional":0.0, "daily_buy_notional_filled_usd":123.0,
        }))
        queries.clear()
        start=time.monotonic()
        result = report_runner.run_daily_report(
            trade_date=DAY, env="practice", session="close", offline=False,
            final_positions=[], close_order_classification={"orders":[], "counts":{}, "pending_order_count":0},
            broker_recovery_health={"available":True},
        )["report"]
        # Verify one existing native amount SELECT, no new economic write.
        assert not [s for s in queries if s.split()[0].upper() in {"INSERT","UPDATE","DELETE","TRUNCATE","ALTER","DROP"}]
        print(f"report elapsed_ms={(time.monotonic()-start)*1000:.2f} sql={len(queries)}")
        return result
    try:
        yield insert, run, events, queries, engine
    finally:
        engine.dispose()
        with control.begin() as conn:
            conn.exec_driver_sql(f'DROP SCHEMA "{schema}" CASCADE')
        control.dispose()


@requires_pg
def test_close_zero_phase_summary_four_native_fills_and_thirteen_journal_observations(fixture):
    insert, run, events, queries, engine = fixture
    # Synthetic identifiers; replay the four-execution/17-share/$3332.50
    # aggregate economics and zero-order final phase, not production records.
    meta = {"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL"}
    rows = [_row("f1","101","SELL",7,175.25,meta=meta), _row("f2","102","SELL",3,173.39,meta=meta),
            _row("f3","103","SELL",4,173.42,meta=meta), _row("f4","104","SELL",3,297.30,meta=meta)]
    insert(rows + [_row("old","999","SELL",100,99,day="2026-12-30"),
                   _row("other","998","SELL",100,99,epoch="other-epoch")])
    events[:] = _journal(rows)
    r = run()
    assert r["daily_sell_notional_total"] == pytest.approx(3332.50)
    assert r["journal_fill_observation_count"] == 13
    assert r["real_broker_sells"] == 4 and r["physical_fill_row_count"] == 4
    assert len(queries) == 1
    assert r["session_orders_sent"] == 0
    assert r["session_fills_confirmed_notional"] == 0
    assert r["daily_buy_notional_filled_usd"] == 123
    if os.getenv("US_CLOSE_NOTIONAL_EXPECT_OLD") == "1":
        # This branch is run only on the exact unmodified historical tree.
        assert r["daily_sell_notional_filled"] == 0.0
        assert r["daily_net_notional_filled"] == 0.0
        print("BASELINE_REPRODUCED native=3332.50 daily_alias=0 journal=13")
        return
    assert r["daily_sell_notional_filled"] == pytest.approx(3332.50)
    assert r["daily_buy_notional_filled"] == 0.0
    assert r["daily_cumulative_buy_notional_filled"] == 0.0
    assert r["daily_net_notional_filled"] == pytest.approx(-3332.50)
    assert r["daily_fill_notional_projection_status"] == "VERIFIED"
    # A stale restart summary and repeated journal replay cannot double count.
    second = run({"daily_sell_notional_filled": 6665, "daily_net_notional_filled": -6665})
    assert second["daily_sell_notional_filled"] == r["daily_sell_notional_filled"]
    assert second["daily_net_notional_filled"] == r["daily_net_notional_filled"]
    assert len(queries) == 1


@requires_pg
def test_partial_execution_repeat_synthetic_reconciliation_and_other_date(fixture):
    insert, run, events, queries, engine = fixture
    a = _row("p1","201","SELL",2,100)
    b = _row("p2","201","SELL",3,101)
    c = _row("b1","202","BUY",1,40)
    insert([a,a,b,c,
        _row("synthetic","201","SELL",99,99,
             meta={"fill_evidence_type":"BALANCE_DELTA_SYNTHETIC","is_synthetic":True}),
        _row("superseded","201","SELL",99,99,
             meta={"fill_evidence_type":"BALANCE_DELTA_SYNTHETIC","is_synthetic":True,"accounting_active":False}),
        _row("prior","201","SELL",99,99,day="2026-12-30")])
    events[:] = _journal([a,c])
    r=run()
    assert r["real_broker_sells"] == 2 and r["real_broker_buys"] == 1
    assert r["physical_fill_row_count"] == 6
    assert r["superseded_synthetic_row_count"] == 1
    assert r["daily_sell_notional_filled"] == 503
    assert r["daily_buy_notional_filled"] == 40
    assert r["daily_cumulative_buy_notional_filled"] == 40
    assert r["daily_net_notional_filled"] == -463
    assert r["daily_fill_notional_projection_status"] == "VERIFIED"
    assert len(queries) == 1


@requires_pg
def test_verified_empty_distinct_from_missing_scope_or_conflicting_native_identity(fixture, monkeypatch):
    insert, run, events, queries, engine = fixture
    r=run({"daily_buy_notional_filled":12,"daily_sell_notional_filled":34,"daily_net_notional_filled":-22})
    assert r["daily_fill_notional_projection_status"] == "VERIFIED_EMPTY"
    assert r["daily_buy_notional_filled"] == r["daily_sell_notional_filled"] == r["daily_net_notional_filled"] == 0
    with monkeypatch.context() as mm:
        mm.setattr(repos, "_active_us_epoch", lambda *_a, **_k: None)
        r=run()
        assert r["daily_fill_notional_projection_status"] == "UNVERIFIED"
        assert r["daily_sell_notional_filled"] is None
    insert([_row("same","201","SELL",2,100),_row("same","201","SELL",3,100)])
    r=run()
    assert r["daily_fill_notional_projection_status"] == "UNVERIFIED"
    assert r["daily_sell_notional_filled"] is None
    assert "DAILY_NATIVE_FILL_NOTIONAL_UNVERIFIED" in r["warnings"]
    # Unavailable DB read is UNKNOWN, not a new assertion of zero fills.
    with engine.begin() as conn:
        conn.exec_driver_sql("DROP TABLE us_fills")
    r=run()
    assert r["daily_fill_notional_projection_status"] == "UNVERIFIED"
    assert r["daily_sell_notional_filled"] is None


@requires_pg
@pytest.mark.parametrize("variant", ["wrong_account", "unknown_evidence", "missing_order",
                                    "missing_client", "fractional_qty", "mixed_cumulative",
                                    "two_cumulative", "nonfinite_notional"])
def test_no_native_certification_for_incomplete_or_overlapping_proof(fixture, variant):
    insert, run, events, queries, engine = fixture
    row = _row("f","201","SELL",2,100)
    rows = [row]
    if variant == "wrong_account":
        row["account_id"] = "not-active-account"
    elif variant == "unknown_evidence":
        row["meta"] = json.dumps({"fill_evidence_type":"UNKNOWN"})
    elif variant == "missing_order":
        row["order_no"] = ""
    elif variant == "missing_client":
        row["client_order_key"] = ""
    elif variant == "fractional_qty":
        row["qty"] = 0.5
    elif variant == "mixed_cumulative":
        rows.append(_row("cumulative","201","SELL",2,100,
                         meta={"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL"}))
    elif variant == "two_cumulative":
        row["meta"] = json.dumps({"fill_evidence_type":"KIS_ORDER_CUMULATIVE_ACTUAL"})
        rows.append(_row("different","201","SELL",3,100,
                         meta={"fill_evidence_type":"KIS_ORDER_DETAIL_ACTUAL"}))
    elif variant == "nonfinite_notional":
        row["qty"] = "1e200"
        row["price_usd"] = "1e200"
    insert(rows)
    r = run()
    assert r["daily_fill_notional_projection_status"] == "UNVERIFIED"
    assert r["daily_buy_notional_filled"] is None
    assert r["daily_sell_notional_filled"] is None
    assert r["daily_net_notional_filled"] is None
