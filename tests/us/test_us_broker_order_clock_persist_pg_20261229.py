"""Original KIS order clock persisted by real isolated PostgreSQL writer."""
import os
import json
import pytest

from .test_us_postgres_integration_real import pg_engine
from .test_us_broker_order_clock_persist_20261229 import apply

pytestmark = pytest.mark.skipif(not os.getenv("PBCORE_TEST_POSTGRES_URL"),
                               reason="isolated PostgreSQL URL not configured")


def test_pg_normalized_buy_order_clock_partial_full_and_replay(pg_engine, monkeypatch, tmp_path):
    from sqlalchemy import text
    from trader.us.data_provider import normalize_us_order_status_row
    from trader.us.execution import order_journal

    # Production database schema/migrations are constructed by the dedicated
    # isolated pg_engine fixture. No live KIS, no production credentials.
    monkeypatch.setenv("NULLIM_US_SETTLEMENT_ACTIVATE", "0")
    monkeypatch.setattr(order_journal, "journal_path", lambda _day: tmp_path / "events.jsonl")
    with pg_engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO us_orders
                (trade_date,client_order_key,symbol,exchange,side,qty_requested,
                 qty_filled,avg_price_usd,order_no,status,meta)
            VALUES ('2026-11-30','clock-fixture-order','TEST','NASDAQ','BUY',
                    2,0,NULL,'000091','ACK',CAST(:meta AS jsonb))
        """), {"meta":json.dumps({"entry_exit_contract_sha256":"original-test-digest"})})

    def broker_row(qty, time):
        return normalize_us_order_status_row({
            "odno":"000091", "pdno":"TEST", "sll_buy_dvsn_cd":"02",
            "ovrs_excg_cd":"NASD", "ft_ord_qty":"2",
            "ft_ccld_qty":str(qty), "nccs_qty":str(2-qty), "ft_ccld_unpr3":"100.0",
            "ord_dt":"20261130", "ord_tmd":time, "dmst_ord_dt":"20261201",
        })

    first = broker_row(1, "005000")
    assert first["submitted_at_utc"] == "2026-11-30T15:50:00+00:00"
    assert apply(first)["status"] == "OK"
    # Same exact order, later contradictory order timestamp. Its new cumulative
    # fill still settles; original source clock remains immutable.
    conflicting = broker_row(2, "005500")
    assert apply(conflicting)["status"] == "OK"
    assert apply(conflicting)["status"] == "OK"
    with pg_engine.connect() as conn:
        order = conn.execute(text("""
            SELECT qty_filled,status,meta FROM us_orders
            WHERE client_order_key='clock-fixture-order'
        """)).mappings().one()
        fills = conn.execute(text("""
            SELECT qty,filled_at,meta FROM us_fills
            WHERE client_order_key='clock-fixture-order'
        """)).mappings().all()
    assert order["qty_filled"] == 2 and order["status"] == "FILLED"
    assert len(fills) == 1 and fills[0]["qty"] == 2
    assert fills[0]["filled_at"] is None
    for meta in (order["meta"], fills[0]["meta"]):
        assert meta["broker_order_at"] == "2026-11-30T15:50:00+00:00"
        assert meta["broker_order_clock_provenance"] == "KIS_CCLD_NORMALIZED_RAW_EXACT_V1"
        assert meta["broker_execution_time_status"] == "UNKNOWN_KIS_ORDER_CUMULATIVE"
        assert meta["broker_executed_at"] is None
        assert meta["entry_exit_contract_sha256"] == "original-test-digest"
    assert order["meta"]["broker_order_clock_conflict"] == "RETAINED_ORIGINAL_CLOCK"
