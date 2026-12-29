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


@pytest.mark.parametrize(("message", "expected"), [
    ("BUY order setup failed before broker HTTP: token=secret", "US_PRE_HTTP_BUY_SETUP_FAILED"),
    ("SELL order setup failed before broker HTTP: account=1234", "US_PRE_HTTP_SELL_SETUP_FAILED"),
    ("order request setup failed before broker HTTP: https://secret", "US_PRE_HTTP_REQUEST_SETUP_FAILED"),
    ("POST /broker/private failed before broker HTTP: token=secret", "US_PRE_HTTP_TRANSPORT_SETUP_FAILED"),
])
def test_native_setup_stage_is_classified_without_leaking_underlying_message(message, expected):
    code = classify_us_pre_http_failure_code(RuntimeError(message))
    assert code == expected
    assert "secret" not in code and "1234" not in code
    assert "/" not in code


def test_unknown_pre_http_transport_never_assumed_broker_filled():
    # Arbitrary exception text must remain generic, not a false broker ACK.
    assert classify_us_pre_http_failure_code(
        RuntimeError("KIS ACK=filled token=secret")
    ) == "pre_http_setup_failed"


def test_candidate_key_projection_returns_only_current_date_epoch_and_exact_key(monkeypatch):
    """Exercise real SQL, not a fake rows implementation; keep full API unchanged."""
    import sqlalchemy as sa
    from trader.us.db import repos

    engine = sa.create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE us_orders (trade_date TEXT, trading_epoch_id TEXT, "
            "client_order_key TEXT)"
        )
        conn.exec_driver_sql(
            "INSERT INTO us_orders VALUES (?, ?, ?)",
            [("2026-12-28", "epoch", f"order-{i}") for i in range(1000)]
            + [("2026-12-28", "epoch", "order-8"),
               ("2026-12-28", "other-epoch", "old-epoch"),
               ("2026-12-27", "epoch", "old-day")],
        )
    monkeypatch.setattr(repos, "_get_engine_or_none", lambda: engine)
    monkeypatch.setattr(repos, "_active_us_epoch", lambda _conn: "epoch")
    captured = []

    def capture(_conn, _cursor, statement, _params, _ctx, _multi):
        captured.append(statement)

    sa.event.listen(engine, "before_cursor_execute", capture)
    try:
        full = repos.load_today_order_keys("2026-12-28")
        assert len(full) == 1000
        for key in ("order-8", "unknown", "old-epoch", "old-day"):
            projected = repos.load_today_order_keys("2026-12-28", client_order_key=key)
            assert projected == ({key} if key in full else set())
        assert len(captured) == 5
        assert all("client_order_key=" in statement for statement in captured[1:])
    finally:
        sa.event.remove(engine, "before_cursor_execute", capture)
        engine.dispose()


def test_router_rechecks_exact_candidate_even_when_projected_set_is_empty(monkeypatch):
    """Actual route path, not a projected snapshot as submission authority."""
    from trader.us.execution import order_router
    from trader.us.db import repos
    from tests.us.test_us_route_order_claim_boundary import _intent, _route_fixture

    engine, _claims, broker = _route_fixture(monkeypatch)
    try:
        calls = []

        def exact_lookup(*, trade_date, client_order_key=None):
            calls.append((trade_date, client_order_key))
            return {"candidate-existing"}

        monkeypatch.setattr(repos, "load_today_order_keys", exact_lookup)
        intent = _intent("2026-12-28", side="SELL", client_order_key="candidate-existing")
        result = order_router.route_order(
            intent, kis_client=broker,
            current_position_symbols={"TEST_SYMBOL"}, projected_order_keys=set(),
        )
        assert calls == [("2026-12-28", "candidate-existing")]
        assert result["status"] == "WARN_DUPLICATE_EXIT_BLOCKED"
        assert broker.calls == 0
    finally:
        engine.dispose()
