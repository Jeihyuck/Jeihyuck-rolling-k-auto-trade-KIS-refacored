"""Measure the canonical KR practice reconciliation identity reads offline."""
from inspect import unwrap
from datetime import datetime, timezone
import pytest
import sqlalchemy as sa

from test_kr_broker_order_day_epoch_identity import _db, _upsert, _insert_existing
from trader.db.repos import OrdersRepo


@pytest.mark.parametrize("with_runtime_guard, expected_queries", [(False, 1), (True, 2)])
def test_two_identity_probes_share_one_statement(monkeypatch, with_runtime_guard, expected_queries):
    engine, schema = _db(monkeypatch)
    stamp = datetime(2026, 10, 30, 0, 15, tzinfo=timezone.utc)
    class LocalOrdersRepo(OrdersRepo):
        # Some other test modules install this same process-level guard.
        # Explicitly choose the unwrapped and installed paths here.
        upsert_reconciled_order = unwrap(OrdersRepo.upsert_reconciled_order)
        _pr125_response_merge_guard_installed = False
    if with_runtime_guard:
        from trader.kr import broker_truth_final_review_fixes as guards
        monkeypatch.setattr(guards, "OrdersRepo", LocalOrdersRepo)
        guards._install_order_response_merge_guard()
    repo = LocalOrdersRepo(engine)
    sample = dict(code="253590", key="test-original", odno="test-broker", stamp=stamp)
    order = _upsert(repo, **sample)
    queries = []

    @sa.event.listens_for(engine, "before_cursor_execute")
    def track(conn, cursor, statement, parameters, context, executemany):
        sql = " ".join(statement.lower().split())
        if sql.startswith("select") and "from orders" in sql and "orders.env =" in sql:
            queries.append(sql)

    assert _upsert(repo, **sample) == order
    assert len(queries) == expected_queries, queries


def test_different_broker_and_client_matches_still_reject(monkeypatch):
    engine, schema = _db(monkeypatch)
    stamp = datetime(2026, 10, 30, 0, 15, tzinfo=timezone.utc)
    with engine.begin() as conn:
        _insert_existing(schema, conn, code="253590", key="test-key-a", odno="test-a", day=stamp)
        _insert_existing(schema, conn, code="253590", key="test-key-b", odno="test-b", day=stamp)
    with pytest.raises(RuntimeError, match="KR_RECONCILE_ORDER_IDENTITY_COLLISION"):
        _upsert(OrdersRepo(engine), code="253590", key="test-key-b", odno="test-a", stamp=stamp)
