"""Scheduled native Standard BUY current protection regression.

Separate from the unchanged two-case preclaim performance JUnit gate.
All actual PG route/claim/reservation helpers and fake broker are reused.
"""
import os
import pytest
from sqlalchemy import text
from tests.us.test_us_postgres_integration_real import amgn_pg_engine
from tests.us.test_us_buy_preclaim_fastpath_20261230 import (
    setup_route,reset,FakeBroker,route,SHAPES,
)
pytestmark=pytest.mark.skipif(not os.getenv("PBCORE_TEST_POSTGRES_URL"),
                            reason="disposable PostgreSQL CI only")


@pytest.mark.parametrize("fault",["valid","required_missing","required_false","required_error","late_expiry"])
def test_scheduled_standard_buy_requires_current_protection_at_real_router_boundary(
    amgn_pg_engine, monkeypatch, tmp_path, caplog, fault,
):
    engine = amgn_pg_engine
    router, repos, worker = setup_route(engine, monkeypatch)
    caplog.set_level("INFO", logger="trader.us.execution.submit_latency_trace")
    coverage = {"valid": fault != "required_false", "calls": 0}
    def protection():
        coverage["calls"] += 1
        if fault == "required_error":
            raise RuntimeError("fixture missing current coverage source")
        return coverage["valid"]
    class CoverageBroker(FakeBroker):
        def place_us_buy_order(self, sym, exchange, qty, price):
            # This is precisely the native callback after the simulated
            # authorization/rate wait, not an early entry decision.
            if fault == "late_expiry":
                coverage["valid"] = False
            return super().place_us_buy_order(sym, exchange, qty, price)
    monkeypatch.setattr(router, "NativeKisUSClient", CoverageBroker)
    reset(engine, monkeypatch, router, worker, tmp_path/fault)
    broker=CoverageBroker(worker)
    result=route(router, broker, SHAPES[0], caplog=caplog,
                 protection_required=True,
                 protection_reader=None if fault=="required_missing" else protection)
    if fault=="valid":
        assert result["status"]=="ACK",result
        assert broker.posts==[SHAPES[0]]
        assert coverage["calls"]==1
    else:
        assert result["status"]=="BROKER_SUBMIT_PRE_IO_FAILED",result
        assert result.get("broker_submit") is False and not broker.posts
        assert "US_PROTECTION_COVERAGE_FENCED_BEFORE_HTTP" in result.get("execution_integrity_error","")
        with engine.connect() as conn:
            assert conn.execute(text("""
              SELECT COUNT(*) FROM us_order_events
              WHERE event_type='BROKER_SUBMIT_ABORTED_PRE_IO'
            """)).scalar_one()==1
            assert conn.execute(text("SELECT COUNT(*) FROM us_orders")).scalar_one()==0
        assert coverage["calls"]==(0 if fault=="required_missing" else 1)
