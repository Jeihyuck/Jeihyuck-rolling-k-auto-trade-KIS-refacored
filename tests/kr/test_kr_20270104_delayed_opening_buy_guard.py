"""Jan 4 2027 KRX delayed-open PB1 practice BUY safety-only regression.

The normal proof fixture is a synthetic FakeKis/in-memory order test and
does not attest that delayed-open minute collection is complete.
"""
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pytest

from tests.kr.test_kr_entry_authoritative_gate_state import (
    _build_candidate, _make_engine, _install_native_minute_enforce_test_proof,
)

KST = ZoneInfo("Asia/Seoul")


def late_open_at(hour: int, minute: int, second: int = 0):
    return datetime(2027, 1, 4, hour, minute, second, tzinfo=KST)


@pytest.mark.parametrize("opening_enabled", ["0", "1"])
def test_actual_entry_cannot_bypass_delayed_opening_before_1030(monkeypatch, opening_enabled):
    _install_native_minute_enforce_test_proof(monkeypatch)
    monkeypatch.setattr("trader.pb1_engine.validate_tradeable", lambda kis, code: (True, "ok"))
    monkeypatch.setenv("KR_LOCKED_PREP_UNIVERSE_ENABLED", "0")
    monkeypatch.setenv("KR_OPENING_BUY_BLOCK_ENABLED", opening_enabled)
    monkeypatch.setenv("KR_MARKET_OPEN_HHMM", "09:00")
    monkeypatch.setenv("KR_OPENING_BUY_BLOCK_MINUTES", "30")
    engine = _make_engine()
    engine._now_kst = late_open_at(10, 8)

    status = engine._place_entry(_build_candidate("018260"))
    assert status["api_submitted"] == 0
    assert engine.kis.buy_calls == 0
    assert status["skipped_reason"] == "OPENING_30MIN_BUY_BLOCK"
    assert status["terminal_event"] == "FINAL_SKIP"


def test_1030_clears_only_date_specific_fence_and_existing_proof_still_required(monkeypatch):
    _install_native_minute_enforce_test_proof(monkeypatch)
    monkeypatch.setattr("trader.pb1_engine.validate_tradeable", lambda kis, code: (True, "ok"))
    monkeypatch.setenv("KR_LOCKED_PREP_UNIVERSE_ENABLED", "0")
    monkeypatch.setenv("KR_OPENING_BUY_BLOCK_ENABLED", "1")
    monkeypatch.setenv("KR_MARKET_OPEN_HHMM", "09:00")
    monkeypatch.setenv("KR_OPENING_BUY_BLOCK_MINUTES", "30")
    engine = _make_engine()
    engine._now_kst = late_open_at(10, 30)
    assert not engine._kr_20270104_delayed_opening_buy_blocked("018260")
    # First prove that releasing the opening fence is not itself BUY authority.
    monkeypatch.setenv("KR_PB1_ENTRY_TIMING_MODE", "OFF")
    blocked = engine._place_entry(_build_candidate("018260"))
    assert blocked["api_submitted"] == 0
    assert engine.kis.buy_calls == 0
    assert blocked["skipped_reason"] == "KR_ENTRY_TIMING_ENFORCE_REQUIRED"
    # Restore the independent existing, test-only native proof gate.
    monkeypatch.setenv("KR_PB1_ENTRY_TIMING_MODE", "ENFORCE")
    allowed = engine._place_entry(_build_candidate("018260"))
    assert allowed["api_submitted"] == 1
    assert engine.kis.buy_calls == 1


def test_pyramid_add_is_fenced_before_any_intent_or_broker(monkeypatch):
    _install_native_minute_enforce_test_proof(monkeypatch)
    engine = _make_engine()
    engine._now_kst = late_open_at(10, 8)
    monkeypatch.setenv("KR_OPENING_BUY_BLOCK_ENABLED", "0")

    def forbidden(*a, **k):
        pytest.fail("early delayed-open PB1 ADD reached order database")

    monkeypatch.setattr(engine.orders_repo, "get_order_by_client_order_key", forbidden)
    monkeypatch.setattr(engine.orders_repo, "create_intent_idempotent", forbidden)
    engine._place_add_on({"code": "018260", "strategy_owner": "KR_STANDARD"}, qty=1, price=10000)
    assert engine.kis.buy_calls == 0


def test_close_buy_central_pre_submit_is_also_fenced_early(monkeypatch):
    _install_native_minute_enforce_test_proof(monkeypatch)
    monkeypatch.setenv("KR_LOCKED_PREP_UNIVERSE_ENABLED", "0")
    engine = _make_engine()
    engine._now_kst = late_open_at(10, 8)
    verdict = engine._resolve_entry_pre_submit(
        cf=_build_candidate("018260"), stage="PB1-CLOSE", order_price=10000, order_type="LIMIT"
    )
    assert not verdict.ok
    assert verdict.reason_codes == ["OPENING_30MIN_BUY_BLOCK"]
    assert verdict.context["buy_start"] == "10:30:00"
    assert engine.kis.buy_calls == 0


def test_scope_and_actual_wall_clock_guard(monkeypatch):
    monkeypatch.setattr("trader.pb1_engine.now_kst", lambda: late_open_at(10, 29, 59))
    engine = _make_engine()
    # Even a captured evaluation clock from another date cannot bypass the wall clock.
    engine._now_kst = datetime(2026, 12, 30, 11, 0, tzinfo=KST)
    assert engine._kr_20270104_delayed_opening_buy_blocked("018260")
    assert not engine._kr_20270104_delayed_opening_buy_blocked("122630")
    assert not engine._kr_20270104_delayed_opening_buy_blocked("A122630")
    engine.env = "real"
    assert not engine._kr_20270104_delayed_opening_buy_blocked("018260")
    engine.env = "practice"
    monkeypatch.setattr(engine, "STRATEGY_NAME", "other_strategy")
    assert not engine._kr_20270104_delayed_opening_buy_blocked("018260")


def test_timezone_boundaries_and_ordinary_day_unchanged(monkeypatch):
    engine = _make_engine()
    ordinary = datetime(2026, 12, 30, 9, 10, tzinfo=KST)
    monkeypatch.setattr("trader.pb1_engine.now_kst", lambda: ordinary)
    engine._now_kst = late_open_at(10, 29, 59).astimezone(timezone.utc)
    assert engine._kr_20270104_delayed_opening_buy_blocked("018260")
    engine._now_kst = late_open_at(10, 30).astimezone(timezone.utc)
    assert not engine._kr_20270104_delayed_opening_buy_blocked("018260")
    engine._now_kst = ordinary
    assert not engine._kr_20270104_delayed_opening_buy_blocked("018260")
    monkeypatch.setenv("KR_OPENING_BUY_BLOCK_ENABLED", "1")
    monkeypatch.setenv("KR_MARKET_OPEN_HHMM", "09:00")
    monkeypatch.setenv("KR_OPENING_BUY_BLOCK_MINUTES", "30")
    assert engine._is_kr_opening_buy_blocked(ordinary) == (True, "09:30:00")
