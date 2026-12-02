"""V3 P13: never mislabel an order/observation time as a broker fill time."""
from datetime import datetime, timezone


def test_kis_cumulative_order_snapshot_preserves_unknown_execution_clock():
    from trader.us.execution.fills import get_fills_today

    class Client:
        def get_us_fills_today(self, trade_date=None):
            return [{
                "pdno": "ABBV", "ovrs_excg_cd": "NYSE",
                "sll_buy_dvsn_cd": "01", "odno": "0000874133",
                "ord_dt": "20261202", "ord_tmd": "000300",
                "dmst_ord_dt": "20261202",
                "ft_ord_qty": "5", "ft_ccld_qty": "5",
                "nccs_qty": "0", "ft_ord_unpr3": "195.00",
                "ft_ccld_unpr3": "195.00",
            }]

    class Provider:
        _offline = False
        _tick_context = None
        def _get_client(self):
            return Client()

    result = get_fills_today(provider=Provider(), trade_date="2026-12-01")
    assert result["status"] == "OK"
    assert len(result["fills"]) == 1
    fill = result["fills"][0]
    assert fill["qty"] == 5
    assert fill["filled_at"] is None
    assert fill["broker_executed_at"] is None
    assert fill["broker_execution_time_status"] == "UNKNOWN_KIS_ORDER_CUMULATIVE"
    assert fill["broker_order_at"] == fill["order_timestamp_utc"]
    assert fill["meta"]["order_timestamp"] != ""
    assert fill["meta"]["broker_execution_time_status"] == "UNKNOWN_KIS_ORDER_CUMULATIVE"
    assert fill["meta"]["fill_time_source"] == "UNKNOWN_NOT_ORDER_TIMESTAMP"
    assert fill["meta"]["broker_observed_at"] == fill["observed_at"]
    # A local reception timestamp is not broker execution proof.
    assert datetime.fromisoformat(fill["observed_at"]).astimezone(timezone.utc)
    assert fill["broker_order_at"] != fill["observed_at"]
