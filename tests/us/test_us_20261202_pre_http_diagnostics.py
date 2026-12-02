"""P10: actual PRE_IO failures remain typed and redact untrusted KIS text.

This is diagnostic-only, never a new permission to reach broker HTTP.
"""
import pytest
from trader.us.execution.order_router import classify_us_pre_http_failure_code


@pytest.mark.parametrize(("source", "code"), [
    ("US_ACCOUNT_RESERVATION_FENCED_BEFORE_HTTP", "US_ACCOUNT_RESERVATION_FENCED_BEFORE_HTTP"),
    ("US_ACCOUNT_SUBMITTED_AUTHORITY_FENCED_BEFORE_HTTP", "US_ACCOUNT_SUBMITTED_AUTHORITY_FENCED_BEFORE_HTTP"),
    ("US_STAGE4_WRITER_FENCED_BEFORE_HTTP", "US_STAGE4_WRITER_FENCED_BEFORE_HTTP"),
    ("US_TP_STAGE_CLAIM_FENCED_BEFORE_HTTP", "US_TP_STAGE_CLAIM_FENCED_BEFORE_HTTP"),
    ("US_TP_STAGE_CLAIM_FENCED_AFTER_QUOTE", "US_TP_STAGE_CLAIM_FENCED_AFTER_QUOTE"),
    ("US_TP_LIVE_QUOTE_EXPIRED", "US_TP_LIVE_QUOTE_EXPIRED"),
    ("US_TP_LIVE_THRESHOLD_LOST", "US_TP_LIVE_THRESHOLD_LOST"),
    ("US_PORT_GUARD_POLICY_OR_STAGE_UNVERIFIED_BEFORE_HTTP", "US_PORT_GUARD_POLICY_OR_STAGE_UNVERIFIED_BEFORE_HTTP"),
    ("US_LEGACY_NINE_PRE_HTTP_KIS_FENCED:unverified", "US_LEGACY_NINE_PRE_HTTP_KIS_FENCED"),
    ("CLAIM_OBSERVATION_FAILED_BEFORE_HTTP: DB_UNAVAILABLE", "CLAIM_OBSERVATION_FAILED_BEFORE_HTTP"),
    ("US_ENTRY_TIMING_WS_QUOTE_STALE", "US_ENTRY_TIMING_WS_QUOTE_STALE"),
])
def test_known_pre_io_guard_has_exact_safe_category(source, code):
    assert classify_us_pre_http_failure_code(RuntimeError(source)) == code


def test_unknown_setup_reason_is_safe_and_never_logs_credentials():
    secret = "bad endpoint token=secret-api-key account=12345678"
    assert classify_us_pre_http_failure_code(ValueError(secret)) == "pre_http_setup_failed"


def test_late_broker_guard_never_becomes_permissive_during_classification():
    for failure in ("US_ACCOUNT_SUBMITTED_AUTHORITY_FENCED_BEFORE_HTTP",
                    "US_TP_LIVE_QUOTE_EXPIRED"):
        assert classify_us_pre_http_failure_code(RuntimeError(failure)) != "pre_http_setup_failed"
