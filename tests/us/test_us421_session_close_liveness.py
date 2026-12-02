"""US P09: scheduled-session failures must reach the Close integrity report.

The status classifier is pure and runs without a KIS or Supabase connection.
"""
import pytest

from trader.us.runner.daily_report_runner import _scheduled_session_ended_failed


@pytest.mark.parametrize("row", [
    {"liveness_status": "FAILED_EARLY_TERMINATION",
     "final_status": "OK", "runtime_integrity_status": "OK"},
    {"final_status": "FAILED_EARLY_TERMINATION", "liveness_status": "OK"},
    {"status": "FAILED", "sell_liveness_status": "OK"},
    {"final_status": "FAILED_FILL_PERSISTENCE_AFTER_ORDERS_SENT"},
])
def test_final_session_failure_is_not_hidden_by_healthy_last_tick(row):
    assert _scheduled_session_ended_failed(row)


@pytest.mark.parametrize("row", [
    {"liveness_status": "OK", "final_status": "OK"},
    {"final_status": "SKIP", "liveness_status": "OK"},
    {"final_status": "OK_WITH_WARNINGS"},
    {}, None,
])
def test_normal_and_explicitly_skipped_session_is_not_marked_failed(row):
    assert not _scheduled_session_ended_failed(row)
