"""US P0 V5 TP: one late GET after SUBMITTED and no bypass of post-HTTP fences.

No KIS transport, no persistent DB mutation, no order or synthetic fill.
The tests exercise the exact pure late-requote gate and inspect its actual
callsite in the canonical order router.
"""
from __future__ import annotations

import inspect

import pytest

from trader.us.execution import order_router
from trader.us.execution.kis_us_client import KisUSPreSubmitError


def intent():
    return {"side": "SELL", "symbol": "HCA", "limit_price": 103.0,
            "meta": {"profit_capture_stage": "tp1", "broker_avg_price": 100,
                     "tp_threshold_fraction": "0.03"}}


def quote(*, t: float, last: str = "104", quality: str = "FRESH",
          source: str = "KIS_LIVE"):
    return {"_quote_quality": quality, "_quote_source": source,
            "_quote_asof_epoch": t, "output": {"last": last}}


def test_fresh_tp_keeps_single_original_quote_no_additional_kis_get(monkeypatch):
    monkeypatch.setattr(order_router.time, "time", lambda: 100.0)
    original = quote(t=99)
    def forbidden(*_args):
        pytest.fail("fresh quote must not cause a second KIS GET")
    def forbidden_check():
        pytest.fail("fresh quote must not re-enter extra claim checks")
    assert order_router._refresh_expired_submitted_tp_quote_once(
        intent(), original, symbol="HCA", exchange="NYSE",
        quote_reader=forbidden, verify_current_authority=forbidden_check) is original


def test_slow_submitted_write_gets_one_new_quote_and_rechecks_authority(monkeypatch):
    clock = [121.0]
    monkeypatch.setattr(order_router.time, "time", lambda: clock[0])
    calls = []
    def reader(symbol, exchange):
        calls.append(("GET", symbol, exchange))
        return quote(t=clock[0], last="105")
    def check():
        calls.append(("RECHECK",))
    out = order_router._refresh_expired_submitted_tp_quote_once(
        intent(), quote(t=100), symbol="HCA", exchange="NYSE",
        quote_reader=reader, verify_current_authority=check)
    assert out["output"]["last"] == "105"
    assert calls == [("GET", "HCA", "NYSE"), ("RECHECK",)]


@pytest.mark.parametrize(("fresh", "reason"), [
    (quote(t=100, last="102"), "US_TP_LIVE_THRESHOLD_LOST"),
    (quote(t=100, quality="UNVERIFIED"), "US_TP_LIVE_QUOTE_UNVERIFIED"),
    (quote(t=100, source="WEBSOCKET_DERIVED"), "US_TP_LIVE_QUOTE_SOURCE_UNVERIFIED"),
    (quote(t=92), "US_TP_LIVE_QUOTE_EXPIRED"),
])
def test_refresh_never_accepts_stale_fake_or_below_tp(
        monkeypatch, fresh, reason):
    monkeypatch.setattr(order_router.time, "time", lambda: 100.0)
    checks = []
    with pytest.raises(KisUSPreSubmitError, match=reason):
        order_router._refresh_expired_submitted_tp_quote_once(
            intent(), quote(t=90), symbol="HCA", exchange="NYSE",
            quote_reader=lambda *_: fresh,
            verify_current_authority=lambda: checks.append(True))
    assert not checks


def test_stale_quote_without_reader_never_becomes_tradable(monkeypatch):
    monkeypatch.setattr(order_router.time, "time", lambda: 100.0)
    with pytest.raises(KisUSPreSubmitError, match="US_TP_LIVE_QUOTE_UNVERIFIED"):
        order_router._refresh_expired_submitted_tp_quote_once(
            intent(), quote(t=89), symbol="HCA", exchange="NYSE",
            quote_reader=None, verify_current_authority=lambda: None)


def test_refresh_get_failure_is_fenced_before_broker_http(monkeypatch):
    monkeypatch.setattr(order_router.time, "time", lambda: 100.0)
    def fetch(*_):
        raise RuntimeError("KIS GET unavailable")
    with pytest.raises(KisUSPreSubmitError, match="US_TP_LIVE_QUOTE_UNVERIFIED"):
        order_router._refresh_expired_submitted_tp_quote_once(
            intent(), quote(t=90), symbol="HCA", exchange="NYSE",
            quote_reader=fetch, verify_current_authority=lambda: None)


def test_refresh_authority_change_fences_and_does_not_retry(monkeypatch):
    monkeypatch.setattr(order_router.time, "time", lambda: 100.0)
    got = []
    def fetch(*_):
        got.append("GET")
        return quote(t=100)
    def worker_changed():
        got.append("CHECK")
        raise KisUSPreSubmitError("US_STAGE4_WRITER_FENCED_BEFORE_HTTP")
    with pytest.raises(KisUSPreSubmitError,
                       match="US_STAGE4_WRITER_FENCED_BEFORE_HTTP"):
        order_router._refresh_expired_submitted_tp_quote_once(
            intent(), quote(t=90), symbol="HCA", exchange="NYSE",
            quote_reader=fetch, verify_current_authority=worker_changed)
    assert got == ["GET", "CHECK"]


def test_refresh_ages_out_during_necessary_claim_recheck(monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(order_router.time, "time", lambda: clock[0])
    def slow_necessary_check():
        clock[0] += 6.0
    with pytest.raises(KisUSPreSubmitError, match="US_TP_LIVE_QUOTE_EXPIRED"):
        order_router._refresh_expired_submitted_tp_quote_once(
            intent(), quote(t=80), symbol="HCA", exchange="NYSE",
            quote_reader=lambda *_: quote(t=100),
            verify_current_authority=slow_necessary_check)


def test_no_attempt_refresh_for_nonexpired_invalid_original_quote(monkeypatch):
    monkeypatch.setattr(order_router.time, "time", lambda: 100.0)
    with pytest.raises(KisUSPreSubmitError, match="US_TP_LIVE_QUOTE_UNVERIFIED"):
        order_router._refresh_expired_submitted_tp_quote_once(
            intent(), quote(t=100, quality="UNVERIFIED"), symbol="HCA",
            exchange="NYSE", quote_reader=lambda *_: pytest.fail(
                "unverified original evidence cannot be upgraded to a live TP"),
            verify_current_authority=lambda: None)


def test_late_get_is_bound_to_actual_native_post_callback():
    src = inspect.getsource(order_router.route_order)
    assert '_refresh_expired_submitted_tp_quote_once(' in src
    assert 'assert_submitted_http_authority(' in src
    assert 'verify_us_tp_claim_stage_at_http_boundary(' in src
    assert 'read_worker_health(env=account_env)' in src
    assert 'US_TP_LIVE_QUOTE_EXPIRED' in src
    assert 'kis_client.place_us_sell_order' in src


def test_created_tp_claim_delay_gets_at_most_one_fresh_quote():
    recorded = []
    def verify(q):
        recorded.append(("CREATED_AUTHORITY", q["_quote_asof_epoch"]))
        if q["_quote_asof_epoch"] < 95.0:
            raise KisUSPreSubmitError("US_TP_LIVE_QUOTE_EXPIRED")
    def get():
        recorded.append(("GET",))
        return quote(t=100)
    result, consumed = order_router._verify_tp_quote_before_submit_with_one_refresh(
        quote(t=85), verify_created_authority=verify,
        read_new_quote=get,
    )
    assert result["_quote_asof_epoch"] == 100
    assert consumed is True
    assert recorded == [
        ("CREATED_AUTHORITY", 85), ("GET",), ("CREATED_AUTHORITY", 100)
    ]


def test_created_fresh_tp_does_not_call_second_kis_get():
    original = quote(t=100)
    q, consumed = order_router._verify_tp_quote_before_submit_with_one_refresh(
        original, verify_created_authority=lambda _: None,
        read_new_quote=lambda: pytest.fail("unexpected second KIS GET"),
    )
    assert q is original and consumed is False


def test_created_stage4_or_reservation_error_never_triggers_refresh():
    for code in (
        "US_STAGE4_WRITER_FENCED_BEFORE_HTTP",
        "US_ACCOUNT_RESERVATION_FENCED_BEFORE_HTTP",
        "US_TP_STAGE_CLAIM_FENCED_AFTER_QUOTE",
        "US_TICK_AUTHORITY_EXPIRED_BEFORE_HTTP",
        "US_TP_LIVE_THRESHOLD_LOST",
    ):
        def fail(_quote, c=code):
            raise KisUSPreSubmitError(c)
        with pytest.raises(KisUSPreSubmitError, match=code):
            order_router._verify_tp_quote_before_submit_with_one_refresh(
                quote(t=90), verify_created_authority=fail,
                read_new_quote=lambda: pytest.fail(
                    "non-quote failure must NEVER trigger KIS GET"),
            )


def test_created_second_authority_failure_remains_strictly_pre_http():
    events = []
    def verify(candidate):
        events.append(candidate["_quote_asof_epoch"])
        if candidate["_quote_asof_epoch"] < 95:
            raise KisUSPreSubmitError("US_TP_LIVE_QUOTE_EXPIRED")
        raise KisUSPreSubmitError("US_TP_STAGE_CLAIM_FENCED_AFTER_QUOTE")
    with pytest.raises(KisUSPreSubmitError,
                       match="US_TP_STAGE_CLAIM_FENCED_AFTER_QUOTE"):
        order_router._verify_tp_quote_before_submit_with_one_refresh(
            quote(t=80), verify_created_authority=verify,
            read_new_quote=lambda: quote(t=100),
        )
    assert events == [80, 100]


def test_created_requote_kis_get_error_cannot_retry_broker_post():
    def expired(_):
        raise KisUSPreSubmitError("US_TP_LIVE_QUOTE_EXPIRED")
    def broken():
        raise TimeoutError("KIS quote timeout")
    with pytest.raises(KisUSPreSubmitError, match="US_TP_LIVE_QUOTE_UNVERIFIED"):
        order_router._verify_tp_quote_before_submit_with_one_refresh(
            quote(t=50), verify_created_authority=expired,
            read_new_quote=broken,
        )


def test_native_tp_one_extra_get_budget_spans_created_and_submitted():
    src = inspect.getsource(order_router.route_order)
    assert '_verify_tp_quote_before_submit_with_one_refresh(' in src
    assert 'if _tp_requote_used:' in src
    assert 'one_shot_reason' in src
    assert '_refresh_expired_submitted_tp_quote_once(' in src
    assert 'get_us_price' in src


@pytest.mark.parametrize(("error", "expected"), [
    (RuntimeError("US_STAGE4_WRITER_STALE"), "US_STAGE4_WRITER_STALE"),
    (RuntimeError("US_STAGE4_WRITER_GENERATION_MISMATCH"),
     "US_STAGE4_WRITER_GENERATION_MISMATCH"),
    (RuntimeError("US_STAGE4_WRITER_NOT_READY"),
     "US_STAGE4_WRITER_NOT_READY"),
    (RuntimeError("US_STAGE4_WORKER_PROCESS_DEAD"),
     "US_STAGE4_WORKER_PROCESS_DEAD"),
    (RuntimeError("database URL with secret token=never-log"),
     "US_STAGE4_HEALTH_UNCLASSIFIED"),
    (ValueError("SQL query failed account_id=must-not-log"),
     "US_STAGE4_HEALTH_UNCLASSIFIED"),
])
def test_stage4_reason_telemetry_is_explicit_code_only(error, expected):
    assert order_router.safe_stage4_pre_http_failure_cause(error) == expected


def test_stage4_reason_can_recover_safe_code_from_exception_cause():
    try:
        try:
            raise RuntimeError("US_STAGE4_WRITER_STALE")
        except RuntimeError as original:
            raise OSError("connection dsn password=must-not-log") from original
    except OSError as wrapped:
        assert (order_router.safe_stage4_pre_http_failure_cause(wrapped)
                == "US_STAGE4_WRITER_STALE")
