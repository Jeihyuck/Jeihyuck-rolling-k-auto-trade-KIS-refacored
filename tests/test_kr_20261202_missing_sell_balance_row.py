"""Regression for 2026-12-01 CJ ENM partial SELL balance promotion."""
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest

from trader.reconcile_kis import _promote_open_buy_orders_from_holdings


@pytest.mark.parametrize("status", ["ACKED", "SUBMITTED", "PARTIAL_FILLED", "UNRESOLVED_ACK"])
def test_absent_sell_holding_row_does_not_mutate_order_or_economics(status):
    orders, fills, positions = MagicMock(), MagicMock(), MagicMock()
    orders.get_open_orders.return_value = [{
        "order_id": "cj-enm-regression", "code": "035760", "side": "SELL",
        "status": status, "qty": 9, "kis_odno": "0000004755",
        "request_json": {"pre_order_holding_qty": 39, "submitted_qty": 9},
        "response_json": {"rt_cd": "0"},
    }]
    orders.list_recent_holdings_promoted_orders_for_repair.return_value = []
    result = _promote_open_buy_orders_from_holdings(
        env="practice", strategy="pb1_pullback_close", ctx_run_id=None,
        tick_ts=datetime(2026, 12, 1, 6, 16, tzinfo=timezone.utc),
        holdings_rows=[], orders_repo=orders, fills_repo=fills,
        positions_repo=positions,
    )
    assert result == {"orders": 0, "fills": 0, "codes": []}
    orders.upsert_reconciled_order.assert_not_called()
    assert not fills.mock_calls
    assert not positions.mock_calls
