"""Real SQL push-down for dated KR practice open-order guards (no broker)."""
from datetime import date, datetime, timedelta, timezone
from inspect import unwrap

import pytest
import sqlalchemy as sa

from tests.kr.test_kr_20261006_execution_convergence import _db
from tests.kr.test_kr_pr249_kis_stub_end_to_end import _accepted_sell
from trader.db.repos import OrdersRepo
from trader.db.schema import schema_for_engine
from trader.kr.runtime_integrity_20260929_log_review import _build_get_open_orders_trade_date_guard


def test_date_object_and_string_select_only_kst_day_in_database():
    engine = _db()
    schema = schema_for_engine(engine)
    start = datetime(2026, 10, 21, 15, tzinfo=timezone.utc)
    end = start + timedelta(days=1)
    fixtures = [
        (start - timedelta(microseconds=1), "ACKED"),
        (start, "ACKED"),
        (end - timedelta(microseconds=1), "UNRESOLVED_ACK"),
        (end, "ACKED"),
        (start + timedelta(hours=1), "FILLED"),
    ]
    for i, (created_at, status) in enumerate(fixtures):
        _, ident = _accepted_sell(engine, code=f"{251970+i:06}", ordered_qty=10, pre_qty=10,
                                  avg_price=42000, odno=f"{41210+i:010}", order_key=f"dated-{i}")
        with engine.begin() as conn:
            conn.execute(sa.update(schema.orders).where(schema.orders.c.order_id == ident)
                         .values(created_at=created_at, status=status))

    class LocalRepo(OrdersRepo):
        get_open_orders = _build_get_open_orders_trade_date_guard(unwrap(OrdersRepo.get_open_orders))

        def _read_mappings_with_guard(self, stmt, *, op_name, fail_open):
            if op_name == "orders.get_open_orders":
                assert fail_open is False
                sql = " ".join(str(stmt).lower().split())
                assert "orders.created_at >=" in sql and "orders.created_at <" in sql
            return super()._read_mappings_with_guard(stmt, op_name=op_name, fail_open=fail_open)

    repo = LocalRepo(engine)
    # The native SQL selects only the two eligible current-day rows, not all
    # four open rows before Python filtering/current ownership work.
    for day in (date(2026, 10, 22), "2026-10-22", datetime(2026, 10, 22, 13), start):
        rows = repo.get_open_orders("practice", trade_date=day, include_stale=True, fail_open=False)
        assert {row["client_order_key"] for row in rows} == {"dated-1", "dated-2"}
        assert {row["status"] for row in rows} == {"ACKED", "UNRESOLVED_ACK"}

    class FailedRepo(LocalRepo):
        def _read_mappings_with_guard(self, stmt, *, op_name, fail_open):
            assert fail_open is False
            raise RuntimeError("DB_UNAVAILABLE")

    with pytest.raises(RuntimeError, match="DB_UNAVAILABLE"):
        FailedRepo(engine).get_open_orders("practice", trade_date=date(2026, 10, 22), fail_open=True)
