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



def test_fill_receive_to_commit_metrics_never_use_order_time_as_execution():
    from trader.us.execution.stage4_phase_latency import (
        verified_fill_receive_to_commit,
    )
    fills = [
        {"symbol": "ABBV", "order_timestamp_utc": "2026-12-01T15:00:00+00:00",
         "filled_at": None, "broker_executed_at": None,
         "execution_received_at": "2026-12-01T15:00:10+00:00"},
        {"symbol": "ICE", "order_timestamp_utc": "2026-12-01T15:00:00+00:00",
         "filled_at": None, "broker_executed_at": None,
         "execution_received_at": "2026-12-01T15:00:11+00:00"},
        {"symbol": "FUTURE",
         "execution_received_at": "2026-12-01T15:00:13+00:00"},
        {"symbol": "UNKNOWN", "execution_received_at": None},
    ]
    result = verified_fill_receive_to_commit(
        fills, committed_utc="2026-12-01T15:00:12+00:00",
    )
    assert result["metric"] == "FILL_RECEIVED_TO_DB_COMMIT"
    assert result["count"] == 2
    assert result["p50_ms"] == 1000.0
    assert result["p95_ms"] == 2000.0
    assert result["p99_ms"] == 2000.0
    assert result["negative_count"] == 1
    assert result["unknown_count"] == 1
    assert result["execution_to_commit_status"].startswith("UNKNOWN")


def test_fill_latency_missing_receipt_reports_unknown_not_zero():
    from trader.us.execution.stage4_phase_latency import (
        verified_fill_receive_to_commit,
    )
    report = verified_fill_receive_to_commit([
        {"symbol": "U", "order_timestamp_utc": "2026-12-01T13:00:00Z"},
    ], committed_utc="2026-12-01T15:00:12Z")
    assert report["count"] == 0
    assert report["p95_ms"] is None
    assert report["unknown_count"] == 1
