import time

import pytest
from unittest.mock import patch

from trader.us.execution.kis_us_client import KisUSClient, KisUSTemporaryError
from trader.us.execution.order_economics import order_intent_economics_valid
from trader.us.execution.tick_context import TickExecutionContext
from trader.us.pb1.us_exit_engine import _make_exit_intent
from trader.us.runner.trade_session_runner import effective_child_tick_budget
from trader.us.runner.trade_tick_runner import (
    calculate_latency_accounting,
    is_recoverable_order_route_budget_error,
)
from trader.us.runner.status_contract import classify_runtime_integrity


@pytest.mark.parametrize(
    ("tick_result", "expected"),
    [
        (
            {"entry_can_proceed": False, "entry_block_reason": "sector_cap_violation_block"},
            "POLICY_ENTRY_BLOCKED",
        ),
        (
            {"entry_can_proceed": False, "entry_block_reason": "sector_cap_violation_block",
             "reconcile_entry_block": True},
            "RECONCILE_REQUIRED",
        ),
        (
            {"entry_contract_integrity_block_count": 1},
            "INTEGRITY_DEGRADED",
        ),
        (
            {"entry_can_proceed": True, "exit_route_liveness_failure": True},
            "LIVENESS_DEGRADED",
        ),
        (
            {"entry_can_proceed": True, "exit_route_reconcile_required": True},
            "RECONCILE_REQUIRED",
        ),
    ],
)
def test_runtime_integrity_classifies_policy_reconcile_integrity_and_liveness(tick_result, expected):
    assert classify_runtime_integrity(tick_result) == expected


@pytest.mark.parametrize("symbol,decision_price,qty", [
    ("MSFT", 499.79, 1),
    ("JPM", 301.25, 2),
])
def test_pb1_sell_uses_final_limit_price_for_economics(monkeypatch, symbol, decision_price, qty):
    monkeypatch.setattr(
        "trader.us.pb1.us_exit_engine.should_skip_exit_due_to_pending_sell",
        lambda *_: (False, None, None),
    )
    intent = _make_exit_intent(
        symbol, "NASDAQ", qty, decision_price, decision_price * 1.1,
        "hard_stop_loss", "incident replay", -10.0, -0.1,
        holding_qty=qty, orderable_qty=qty,
    )
    expected_limit = round(decision_price * 0.998, 4)
    assert intent["limit_price"] == expected_limit
    assert intent["notional_usd"] == round(qty * expected_limit, 4)
    assert intent["meta"]["decision_price"] == decision_price
    assert order_intent_economics_valid(intent)


def test_kis_retry_aborts_before_shared_tick_deadline(monkeypatch):
    requests = pytest.importorskip("requests")
    client = KisUSClient(offline=False)
    context = TickExecutionContext(
        "2026-09-01", "am", "run", 1, "tick",
        deadline=time.monotonic() + 0.08,
    )
    client.bind_tick_context(context)
    client._apply_rate_limit = lambda _path: None

    def timeout(*_args, **_kwargs):
        raise requests.exceptions.Timeout("slow KIS")

    monkeypatch.setattr(requests, "get", timeout)
    started = time.monotonic()
    with pytest.raises(KisUSTemporaryError, match="deadline budget exhausted"):
        client._get("/uapi/overseas-stock/v1/trading/inquire-balance", {}, {})
    assert time.monotonic() - started < 0.2
    assert client.stats["get_retry_count"] == 1


def test_order_route_budget_exhaustion_is_recoverable_not_fatal():
    assert is_recoverable_order_route_budget_error(
        KisUSTemporaryError("tick deadline budget exhausted before KIS request")
    )
    assert not is_recoverable_order_route_budget_error(RuntimeError("programming error"))


def test_order_post_timeout_is_never_blind_retried(monkeypatch):
    requests = pytest.importorskip("requests")
    client = KisUSClient(offline=False)
    calls = []
    client._apply_rate_limit = lambda _path: None
    monkeypatch.setattr(requests, "post", lambda *a, **k: calls.append((a, k)) or (_ for _ in ()).throw(requests.Timeout("accepted but response lost")))
    with pytest.raises(KisUSTemporaryError):
        client._post("/uapi/overseas-stock/v1/trading/order", {}, {})
    assert len(calls) == 1
    assert client.stats["post_retry_count"] == 0


def test_route_created_client_is_bound_to_same_context(monkeypatch):
    from trader.us.execution import order_router
    seen = {}

    class Client:
        def __init__(self, **_kwargs): pass
        def bind_tick_context(self, context):
            self._tick_context = context
            seen["context"] = context
            return self
        def place_us_buy_order(self, *_args):
            return {"output": {"ODNO": "BOUND-1"}}

    context = TickExecutionContext("2026-09-01", "am", "run", 1, "tick")
    monkeypatch.setenv("DRY_RUN", "0")
    monkeypatch.setenv("KIS_ENV", "practice")
    monkeypatch.setattr("trader.us.execution.kis_us_client.KisUSClient", Client)
    monkeypatch.setattr(order_router, "canonical_order_risk_check", lambda *a, **k: None)
    monkeypatch.setattr("trader.us.db.repos.load_today_order_keys", lambda **k: set())
    monkeypatch.setattr("trader.us.db.repos.save_order_intent", lambda *a, **k: True)
    monkeypatch.setattr("trader.us.db.repos.save_order_ack", lambda *a, **k: True)
    result = order_router.route_order({
        "symbol": "MSFT", "exchange": "NASDAQ", "side": "BUY", "qty": 1,
        "limit_price": 100, "notional_usd": 100, "client_order_key": "bound-route",
        "trade_date": "2026-09-01",
    }, context=context)
    assert seen["context"] is context
    assert result["status"] == "ACK"


def test_deadline_expiring_during_submit_journal_cannot_reach_broker(monkeypatch):
    from trader.us.execution import order_router, order_journal

    class Client:
        def __init__(self):
            self.submits = 0

        def bind_tick_context(self, context):
            return self

        def place_us_buy_order(self, *_args):
            self.submits += 1
            return {"output": {"ODNO": "LATE-1"}}

    context = TickExecutionContext(
        "2026-09-01", "am", "run", 1, "tick", deadline=time.monotonic() + 10,
    )
    client = Client()
    events = []

    def append_event(event_type, *_args, **_kwargs):
        events.append(event_type)
        if event_type == "BROKER_SUBMIT_STARTED":
            context.deadline = time.monotonic() - 1

    monkeypatch.setenv("DRY_RUN", "0")
    monkeypatch.setenv("KIS_ENV", "practice")
    monkeypatch.setattr(order_router, "canonical_order_risk_check", lambda *a, **k: None, raising=False)
    monkeypatch.setattr("trader.us.execution.order_router.resolve_dry_run_for_us_order", lambda: False)
    monkeypatch.setattr("trader.us.db.repos.save_order_intent", lambda *a, **k: True)
    monkeypatch.setattr("trader.us.db.repos.load_today_order_keys", lambda **k: set())
    monkeypatch.setattr(order_journal, "append_order_event", append_event)

    result = order_router.route_order(
        {
            "symbol": "MSFT", "exchange": "NASDAQ", "side": "BUY", "qty": 1,
            "limit_price": 100, "notional_usd": 100, "client_order_key": "late-deadline",
            "trade_date": "2026-09-01",
        },
        kis_client=client,
        context=context,
    )

    assert result["status"] == "ORDER_DISABLED_EXECUTION_CLAIM_RELEASE_FAILED"
    assert result["broker_submit"] is False
    assert result["retry_order"] is False
    assert result["requires_reconcile"] is True
    assert client.submits == 0
    assert events == ["BROKER_SUBMIT_STARTED", "BROKER_SUBMIT_ABORTED_BEFORE_BOUNDARY"]


def test_aborted_pre_boundary_submit_is_not_counted_as_broker_activity(monkeypatch):
    from trader.us.execution import order_journal

    monkeypatch.setattr(
        order_journal,
        "load_order_events",
        lambda *_args, **_kwargs: [
            {"event_type": "BROKER_SUBMIT_STARTED", "submit_attempt_id": "a1",
             "client_order_key": "k1", "side": "BUY"},
            {"event_type": "BROKER_SUBMIT_ABORTED_BEFORE_BOUNDARY",
             "submit_attempt_id": "a1", "client_order_key": "k1", "side": "BUY"},
        ],
    )

    counts = order_journal.aggregate_order_events("2026-09-01")
    assert counts["orders_sent_total"] == 0
    assert counts["unresolved_submit_attempt_count"] == 0


@pytest.mark.parametrize(
    "events, expected_unresolved",
    [
        (
            [{"event_type": "BROKER_SUBMIT_STARTED", "submit_attempt_id": "a1"}],
            1,
        ),
        (
            [
                {"event_type": "BROKER_SUBMIT_STARTED", "submit_attempt_id": "a1"},
                {"event_type": "BROKER_ACK_RECEIVED", "submit_attempt_id": "a1"},
            ],
            1,
        ),
        (
            [
                {"event_type": "BROKER_SUBMIT_STARTED", "submit_attempt_id": "a1"},
                {"event_type": "BROKER_ACK_RECEIVED", "submit_attempt_id": "a1"},
                {"event_type": "DB_ACK_PERSISTED", "submit_attempt_id": "a1"},
            ],
            0,
        ),
    ],
)
def test_order_journal_aggregation_surfaces_unresolved_submit_attempts(
    monkeypatch, events, expected_unresolved
):
    from trader.us.execution import order_journal

    monkeypatch.setattr(order_journal, "load_order_events", lambda *_a, **_k: events)

    assert order_journal.aggregate_order_events("2026-09-01")[
        "unresolved_submit_attempt_count"
    ] == expected_unresolved


def test_token_rate_limit_wait_obeys_short_deadline(monkeypatch, tmp_path):
    import trader.us.execution.kis_us_client as module
    client = KisUSClient(offline=False).bind_tick_context(TickExecutionContext(
        "2026-09-01", "am", "run", 1, "token", deadline=time.monotonic() + 2,
    ))
    # Same actual two-second bound and native tokenP timeout, now from
    # a genuine synthetic scoped credential and empty private cache.
    import requests
    from hashlib import sha256
    monkeypatch.setattr(module, "_TOKEN_CACHE", {})
    monkeypatch.setattr(module, "_token_cache_paths",
        lambda _env: (tmp_path / "legacy.json", tmp_path / "token.lock"))
    client._app_key = sha256(b"stock-budget-key").hexdigest()
    client._app_secret = sha256(b"stock-budget-secret").hexdigest()
    client._base_url = "https://broker.invalid"
    token_post = []
    def fake_token_timeout(url, *, json, timeout):
        assert url == client._base_url + module.TOKEN_PATH
        matched = (json.get("appkey"), json.get("appsecret")) == (client._app_key, client._app_secret)
        assert matched and json.get("grant_type") == "client_credentials"
        token_post.append(True)
        raise requests.exceptions.ReadTimeout("tokenP timeout")
    monkeypatch.setattr(requests, "post", fake_token_timeout)
    started = time.monotonic()
    with pytest.raises(KisUSTemporaryError, match="token refresh wait"):
        client.get_access_token()
    assert time.monotonic() - started < 0.2
    assert token_post == [True]


def test_expired_tick_context_loses_submit_authority():
    context = TickExecutionContext(
        "2026-09-01", "am", "run", 1, "tick", deadline=time.monotonic() - 0.01,
    )
    assert context.remaining_sec() == 0
    assert context.broker_submit_allowed() is False


def test_child_budget_reserves_parent_cleanup_and_honors_configured_deadline():
    assert effective_child_tick_budget(watchdog_sec=240, configured_deadline_sec=240, cleanup_reserve_sec=5) == 235
    assert effective_child_tick_budget(watchdog_sec=240, configured_deadline_sec=120, cleanup_reserve_sec=5) == 120


def test_latency_accounting_ignores_nested_child_timers_and_is_bounded():
    accounted, unaccounted = calculate_latency_accounting(100, {
        "position_reconcile_ms": 70, "balance_snapshot_ms": 60, "fill_fetch_ms": 50,
        "entry_engine_ms": 10,
    })
    assert accounted == 80
    assert unaccounted == 20
    assert 0 <= unaccounted <= 100


def test_three_exchange_balance_timeouts_share_one_stage_budget(monkeypatch):
    requests = pytest.importorskip("requests")
    client = KisUSClient(offline=False)
    client._build_headers = lambda _tr: {}
    client._apply_rate_limit = lambda _path: None
    monkeypatch.setenv("US_BALANCE_FETCH_BUDGET_SEC", "0.1")
    monkeypatch.setattr(requests, "get", lambda *a, **k: (_ for _ in ()).throw(requests.Timeout("slow exchange")))
    started = time.monotonic()
    result = client.get_us_balance(force_refresh=True)
    elapsed = time.monotonic() - started
    assert elapsed < 0.2
    assert result["balance_complete"] is False
    assert set(result["failed_exchanges"]) == {"NASD", "NYSE", "AMEX"}


def test_us_three_exchange_balance_respects_shared_stage_budget(monkeypatch):
    """The three-exchange sweep must leave the dedicated exit-routing reserve."""
    client = KisUSClient(offline=False)
    monkeypatch.setenv("US_BALANCE_FETCH_BUDGET_SEC", "10")
    monkeypatch.setenv("US_SELL_ROUTING_RESERVE_SEC", "3")
    client._tick_context = type("Tick", (), {"remaining_sec": lambda self: 4})()
    observed = []
    monkeypatch.setattr(client, "_get_us_balance_single_exchange", lambda exchange: (
        observed.append(client._stage_deadline - time.monotonic()) or {"output1": [], "output2": {}}
    ))

    result = client.get_us_balance(force_refresh=True)

    assert result["balance_complete"] is True
    assert observed and 0.8 <= observed[0] <= 1.1


def test_us_sell_routing_has_reserved_deadline_budget(monkeypatch):
    client = KisUSClient(offline=False)
    monkeypatch.setenv("US_BALANCE_FETCH_BUDGET_SEC", "30")
    monkeypatch.setenv("US_SELL_ROUTING_RESERVE_SEC", "2")
    client._tick_context = type("Tick", (), {"remaining_sec": lambda self: 2})()

    with pytest.raises(KisUSTemporaryError, match="budget exhausted"):
        client.get_us_balance(force_refresh=True)


def test_partial_exchange_balance_is_not_cached_or_authoritative(monkeypatch):
    from trader.us.execution.reconcile import reconcile_positions
    client = KisUSClient(offline=False)
    monkeypatch.setenv("US_BALANCE_FETCH_BUDGET_SEC", "1")

    def exchange(exchange_code):
        if exchange_code == "NYSE":
            raise KisUSTemporaryError("NYSE timeout")
        return {"output1": [{"ovrs_pdno": exchange_code, "ovrs_excg_cd": exchange_code,
                              "ovrs_cblc_qty": "1", "ord_psbl_qty": "1"}], "output2": {}}

    monkeypatch.setattr(client, "_get_us_balance_single_exchange", exchange)
    raw = client.get_us_balance(force_refresh=True)
    assert raw["balance_complete"] is False
    assert raw["balance_authoritative"] is False
    assert set(raw["failed_exchanges"]) == {"NYSE"}
    assert ("balance", ("NASD", "NYSE", "AMEX")) not in client._response_cache

    class Provider:
        def get_balance(self, force_refresh=False):
            return {"positions": [{"symbol": "LAST_GOOD", "qty": 3}],
                    "balance_complete": False, "balance_authoritative": False,
                    "failed_exchanges": raw["failed_exchanges"]}

    reconciled = reconcile_positions(provider=Provider(), trade_date="2026-09-01")
    assert reconciled["block_new_entry"] is True
    assert reconciled["preserve_previous_positions"] is True
    assert reconciled["authoritative_positions"] is False
    assert reconciled["positions"] == []


def test_us_partial_balance_never_overwrites_last_good_authoritative_snapshot(monkeypatch):
    client = KisUSClient(offline=False)
    monkeypatch.setenv("US_BALANCE_FETCH_BUDGET_SEC", "1")
    responses = iter([
        {"output1": [{"ovrs_pdno": "HELD", "ovrs_cblc_qty": "1"}], "output2": {}},
        KisUSTemporaryError("exchange timeout"),
    ])
    def exchange(_exchange):
        response = next(responses)
        if isinstance(response, Exception):
            raise response
        return response
    monkeypatch.setattr(client, "_get_us_balance_single_exchange", exchange)
    monkeypatch.setenv("US_BALANCE_EXCHANGES", "NASD")
    full = client.get_us_balance(force_refresh=True)
    monkeypatch.setenv("US_BALANCE_EXCHANGES", "NASD,NYSE")
    partial = client.get_us_balance(force_refresh=True)

    assert full["balance_authoritative"] is True
    assert partial["balance_authoritative"] is False
    assert client._response_cache[("balance", ("NASD",))][1] is full


def test_us_unknown_balance_is_not_zero_position():
    from trader.us.execution.reconcile import reconcile_positions

    class Provider:
        def get_balance(self, force_refresh=False):
            return {"positions": [], "balance_complete": False, "balance_authoritative": False}

    result = reconcile_positions(provider=Provider(), trade_date="2026-09-01")
    assert result["authoritative_positions"] is False
    assert result["preserve_previous_positions"] is True
    assert result["positions"] == []


def test_us_balance_timeout_blocks_buy_but_preserves_exit_monitoring():
    from trader.us.execution.reconcile import reconcile_positions

    class Provider:
        def get_balance(self, force_refresh=False):
            return {
                "positions": [{"symbol": "HELD", "qty": 1}],
                "balance_complete": False,
                "balance_authoritative": False,
            }

    result = reconcile_positions(provider=Provider(), trade_date="2026-09-01")
    assert result["block_new_entry"] is True
    assert result["preserve_previous_positions"] is True


def test_us_low_budget_exit_does_not_require_full_three_exchange_scan(monkeypatch):
    client = KisUSClient(offline=False)
    monkeypatch.setenv("US_BALANCE_FETCH_BUDGET_SEC", "30")
    monkeypatch.setenv("US_SELL_ROUTING_RESERVE_SEC", "1")
    client._tick_context = type("Tick", (), {
        "remaining_sec": lambda self: 2,
        "exchange_by_symbol": {"HELD": "NYSE"},
    })()
    queried = []
    monkeypatch.setattr(client, "_get_us_balance_single_exchange", lambda exchange: (
        queried.append(exchange) or {"output1": [], "output2": {}}
    ))

    client.get_us_balance(force_refresh=True)

    assert queried == ["NYSE"]


def test_balance_stage_overrides_restore_after_unexpected_processing_error(monkeypatch):
    client = KisUSClient(offline=False)
    original_deadline = time.monotonic() + 300
    client._stage_deadline = original_deadline
    client._stage_max_attempts = 5
    monkeypatch.setenv("US_BALANCE_FETCH_BUDGET_SEC", "1")
    monkeypatch.setattr(client, "_get_us_balance_single_exchange", lambda _exchange: {
        "output1": [], "output2": {},
    })
    monkeypatch.setattr(client, "_merge_duplicate_symbols", lambda _rows: (_ for _ in ()).throw(RuntimeError("fixture")))

    with pytest.raises(RuntimeError, match="fixture"):
        client.get_us_balance(force_refresh=True)

    assert client._stage_deadline == original_deadline
    assert client._stage_max_attempts == 5


def test_production_balance_budget_default_is_thirty_seconds(monkeypatch):
    monkeypatch.delenv("US_BALANCE_FETCH_BUDGET_SEC", raising=False)
    client = KisUSClient(offline=False)
    observed = []
    client._stage_deadline = None
    monkeypatch.setattr(client, "_get_us_balance_single_exchange", lambda _exchange: (
        observed.append(client._stage_deadline - time.monotonic()) or {"output1": [], "output2": {}}
    ))
    result = client.get_us_balance(force_refresh=True)
    assert result["balance_complete"] is True
    assert observed and 29.5 <= observed[0] <= 30.0
