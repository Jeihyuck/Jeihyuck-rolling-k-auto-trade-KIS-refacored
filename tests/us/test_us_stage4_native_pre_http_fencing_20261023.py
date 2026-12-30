"""A KIS POST never escapes a late tick fence and cannot fabricate HTTP evidence.

These are offline tests: requests.post is stubbed and no KIS credential is used.
"""
from __future__ import annotations

import time
from types import SimpleNamespace

import pytest
import requests

from trader.us.execution.kis_us_client import KisUSClient, KisUSPreSubmitError
from trader.us.execution.tick_context import TickExecutionContext


def test_pre_http_rejection_is_not_counted_as_a_kis_http_attempt(monkeypatch):
    from trader.us.execution import kis_us_client as kis
    monkeypatch.setenv("KIS_HTTP_BLOCK", "0")
    monkeypatch.setenv("OFFLINE_MODE", "0")
    monkeypatch.setenv("US_OFFLINE_MODE", "0")
    client = KisUSClient(offline=False)
    client._apply_rate_limit = lambda _path: None
    client._request_budget = lambda: 10.0
    order = []
    monkeypatch.setattr(kis, "record_kis_http_call",
                        lambda *_a, **_kw: order.append("HTTP_AUDIT"))
    monkeypatch.setattr(requests, "post",
                        lambda *_a, **_kw: order.append("POST") or
                        pytest.fail("real HTTP must never be invoked"))
    def reject():
        order.append("FENCE")
        raise KisUSPreSubmitError("US_TICK_AUTHORITY_EXPIRED_BEFORE_HTTP")
    client.set_before_order_http(reject)
    with pytest.raises(KisUSPreSubmitError):
        client._post("/uapi/overseas-stock/v1/trading/order", {}, {})
    assert order == ["FENCE"]
    assert client.stats["post_retry_count"] == 0


def test_successful_pre_http_callback_is_logged_before_exactly_one_post(monkeypatch):
    from trader.us.execution import kis_us_client as kis
    monkeypatch.setenv("KIS_HTTP_BLOCK", "0")
    monkeypatch.setenv("OFFLINE_MODE", "0")
    monkeypatch.setenv("US_OFFLINE_MODE", "0")
    client = KisUSClient(offline=False)
    client._apply_rate_limit = lambda _path: None
    client._request_budget = lambda: 10.0
    sequence = []
    monkeypatch.setattr(kis, "record_kis_http_call",
                        lambda *_a, **_kw: sequence.append("HTTP_AUDIT"))
    class Response:
        def raise_for_status(self): pass
        def json(self): return {"rt_cd": "0", "output": {"ODNO": "TEST-ONLY"}}
    monkeypatch.setattr(requests, "post",
                        lambda *_a, **_kw: sequence.append("POST") or Response())
    client.set_before_order_http(lambda: sequence.append("FENCE_PASS"))
    response = client._post("/uapi/overseas-stock/v1/trading/order", {}, {})
    assert response["rt_cd"] == "0"
    assert sequence == ["FENCE_PASS", "HTTP_AUDIT", "POST"]


@pytest.mark.parametrize("gate_failure", ["expired_tick", "stale_stage4", "stale_after_claim", "stale_after_submitted"])
def test_late_boundary_fences_before_broker_http(monkeypatch, gate_failure, caplog):
    caplog.set_level("INFO", logger="trader.us.execution.submit_latency_trace")
    from trader.us.execution import order_router, order_journal
    from trader.us.db import repos

    events = []
    observed = []
    class DelayedClient:
        def __init__(self):
            self.before_http = None
            self.http_calls = 0
        def bind_tick_context(self, _context): return self
        def set_before_order_http(self, callback): self.before_http = callback
        def clear_before_order_http(self): self.before_http = None
        def place_us_buy_order(self, *_args):
            # This is after the router's earlier check, just before HTTP.
            if gate_failure == "expired_tick":
                context.deadline = time.monotonic() - 1
            self.before_http()
            self.http_calls += 1
            return {"output": {"ODNO": "NEVER"}}

    client = DelayedClient()
    context = TickExecutionContext(
        "2026-09-01", "am", "run", 1, "tick",
        deadline=time.monotonic() + 30,
    )
    monkeypatch.setenv("KIS_ENV", "practice")
    monkeypatch.setenv("DRY_RUN", "0")
    monkeypatch.setenv("US_RECONCILE_WORKER_MODE",
                       "WORKER" if gate_failure.startswith("stale_") else "LEGACY")
    if gate_failure.startswith("stale_"):
        from trader.us.execution import authoritative_reconcile_worker as worker
        stage4_checks = []
        def stale_health(**_kwargs):
            stage4_checks.append(len(stage4_checks) + 1)
            if (gate_failure == "stale_stage4"
                    or (gate_failure == "stale_after_claim" and len(stage4_checks) >= 2)
                    or (gate_failure == "stale_after_submitted" and len(stage4_checks) >= 3)):
                raise RuntimeError("US_STAGE4_WRITER_STALE")
            return {"reconcile_status": "OK", "replay_status": "OK"}
        monkeypatch.setattr(worker, "read_worker_health", stale_health)
    monkeypatch.setenv("US_ACCOUNT_RESERVATION_MODE", "OFF")
    monkeypatch.setenv("US_ATOMIC_CLAIM_OUTBOX_ENABLED", "0")
    # A real router demands an immutable active epoch and canonical account
    # identity before claim construction; supply fixed test-only values.
    monkeypatch.setattr("trader.account_state.get_account_key",
                        lambda **_kw: "offline-practice-account")
    monkeypatch.setattr(order_router, "canonical_order_risk_check",
                        lambda *_a, **_kw: None, raising=False)
    monkeypatch.setattr(order_router, "resolve_dry_run_for_us_order",
                        lambda: False)
    monkeypatch.setattr(repos, "load_today_order_keys", lambda **_kw: set())
    monkeypatch.setattr(repos, "save_order_intent", lambda *_a, **_kw: True)
    monkeypatch.setattr(repos, "claim_execution_action",
                        lambda *_a, **_kw: SimpleNamespace(
                            acquired=True, action_key="offline-claim", reason=""))
    monkeypatch.setattr(repos, "record_execution_action_observation",
                        lambda *_a, **kw: observed.append(kw))
    monkeypatch.setattr(repos, "release_execution_action_before_submit",
                        lambda *_a, **_kw: True)
    monkeypatch.setattr(order_journal, "append_order_event",
                        lambda event_type, *_a, **_kw: events.append(event_type))
    result = order_router.route_order({
        "symbol": "MSFT", "exchange": "NASDAQ", "side": "BUY",
        "qty": 1, "limit_price": 100.0, "notional_usd": 100.0,
        "client_order_key": "stage4-post-callback-throttle",
        "trade_date": "2026-09-01", "trading_epoch_id": "offline-epoch",
        "strategy_owner": "US_STANDARD", "position_action": "NEW_POSITION_BUY",
    }, kis_client=client, context=context)
    assert result["status"] == "BROKER_SUBMIT_PRE_IO_FAILED"
    expected = ("US_TICK_AUTHORITY_EXPIRED_BEFORE_HTTP"
                if gate_failure == "expired_tick"
                else "US_STAGE4_WRITER_FENCED_BEFORE_HTTP")
    assert expected in result["execution_integrity_error"]
    assert result["broker_submit"] is False
    assert result["requires_reconcile"] is False
    assert client.http_calls == 0
    import json
    timing = [entry.getMessage() for entry in caplog.records
              if "[US_ORDER][ROUTE_TIMING]" in entry.getMessage()]
    assert len(timing) == 1 and "outcome=NO_BOUNDARY_OBSERVED" in timing[0]
    evidence = json.loads(timing[0].split(" evidence=", 1)[1])
    assert "broker_boundary" not in evidence["observed_at_utc"]
    assert evidence["elapsed_ms"]["submit_ready_to_broker_boundary_ms"] is None
    assert events == ["BROKER_SUBMIT_STARTED", "BROKER_SUBMIT_ABORTED_PRE_IO"]
    # US P0 December fix: any stale Stage4 proof detected by either
    # CREATED-only pre-quote check must fail before durable SUBMITTED.
    # No native HTTP, no invented ACK, no invalid transition: even the
    # post-claim second Stage4 check now happens while still CREATED.
    if gate_failure == "stale_after_submitted":
        assert any(x.get("state") == "SUBMITTED" for x in observed)
        assert len(stage4_checks) == 3
    else:
        assert not any(x.get("state") == "SUBMITTED" for x in observed)
        if gate_failure == "stale_after_claim":
            assert len(stage4_checks) == 2


def test_stage4_health_accepts_uuid_hex_and_hyphenated_database_value(monkeypatch):
    """Live writer historically generated .hex while PostgreSQL renders UUID."""
    import uuid
    from datetime import datetime, timezone
    from trader.us.db import repos
    from trader.us.execution import authoritative_reconcile_worker as worker
    writer_id = uuid.uuid4()
    class Result:
        def mappings(self): return self
        def first(self):
            return {
                "evidence_at": datetime.now(timezone.utc),
                "worker_state": "READY", "reconcile_status": "OK",
                "replay_status": "OK", "pending_count": 0,
                "unresolved_count": 0, "filled_rows": 0,
                "writer_generation": writer_id,
            }
    class Connection:
        def execute(self, *_args, **_kwargs): return Result()
        def __enter__(self): return self
        def __exit__(self, *_args): pass
    class Engine:
        def connect(self): return Connection()
    monkeypatch.setattr(repos, "_get_engine_or_none", lambda: Engine())
    monkeypatch.setattr(repos, "_us_execution_claim_scope", lambda: {
        "env": "practice", "account_id": "a"*64,
        "trading_epoch_id": "offline-epoch",
    })
    monkeypatch.setenv("US_RECONCILE_WORKER_MODE", "WORKER")
    monkeypatch.setenv("US_STAGE4_WRITER_AUTHORIZED", "1")
    monkeypatch.setenv("US_PROTECTIVE_STOP_LEDGER_MODE", "ENFORCE")
    monkeypatch.setenv("US_STAGE4_WORKER_ALIVE", "1")
    monkeypatch.setenv("US_STAGE4_EXPECTED_GENERATION", writer_id.hex)
    assert worker.read_worker_health()["worker_state"] == "READY"
    monkeypatch.setenv("US_STAGE4_EXPECTED_GENERATION", str(uuid.uuid4()))
    with pytest.raises(RuntimeError, match="GENERATION_MISMATCH"):
        worker.read_worker_health()
    monkeypatch.setenv("US_STAGE4_EXPECTED_GENERATION", "not-a-uuid")
    with pytest.raises(RuntimeError, match="GENERATION_MISMATCH"):
        worker.read_worker_health()


def test_session_runner_uses_canonical_uuid_for_stage4_generation():
    from pathlib import Path
    src = (Path(__file__).resolve().parents[2]
           / "trader/us/runner/trade_session_runner.py").read_text()
    assert 'os.environ["US_STAGE4_EXPECTED_GENERATION"] = str(_stage4_uuid.uuid4())' in src


def test_buy_candidate_timestamp_is_not_tick_start_or_another_key(monkeypatch):
    from trader.us.execution import submit_latency_trace as trace

    diagnostics = {}
    intent = {"symbol": "PG", "client_order_key": "key-pg"}
    reference = "2026-12-28T15:00:00+00:00"
    ready = (100., "2026-12-28T15:00:42+00:00")
    created = (100.1, "2026-12-28T15:00:42.1+00:00")
    accepted = (102., "2026-12-28T15:00:44+00:00")
    trace.remember_buy_ready(
        diagnostics, intent=intent, candidate_ready=ready,
        evidence_created=created, accepted_ready=accepted,
        evaluation_reference_at=reference,
    )
    assert intent == {"symbol": "PG", "client_order_key": "key-pg"}
    context = SimpleNamespace(_buy_ready_by_order_key=diagnostics["_process_local_buy_ready_by_key"])
    stamps = iter([(104., "2026-12-28T15:00:46+00:00"),
                   (106., "2026-12-28T15:00:48+00:00")])
    monkeypatch.setattr(trace, "observe_stamp", lambda: next(stamps))
    result = trace.OrderRouteLatency()
    result.bind_buy(context, order_key="key-other", symbol="PG")
    assert "strategy_decision_ready" not in result.marks
    result.bind_buy(context, order_key="key-pg", symbol="REGN")
    assert "strategy_decision_ready" not in result.marks
    result.bind_buy(context, order_key="key-pg", symbol="PG")
    result.mark("broker_boundary")
    evidence = result.payload()
    assert evidence["evaluation_reference_at"] == reference
    assert evidence["observed_at_utc"]["strategy_decision_ready"] == ready[1]
    assert evidence["elapsed_ms"]["strategy_decision_ready_to_broker_boundary_ms"] == 6000
    assert evidence["elapsed_ms"]["strategy_decision_ready_to_broker_ack_observed_ms"] is None

    # Two candidates with one key cannot attribute each other's timestamp.
    trace.remember_buy_ready(diagnostics, intent=intent, candidate_ready=ready,
                            evidence_created=created, accepted_ready=accepted,
                            evaluation_reference_at=reference)
    monkeypatch.setattr(trace, "observe_stamp", lambda: (104., "later"))
    result = trace.OrderRouteLatency()
    result.bind_buy(context, order_key="key-pg", symbol="PG")
    assert "strategy_decision_ready" not in result.marks


def test_actual_router_trace_links_selected_buy_key_and_ack(monkeypatch, caplog):
    import json
    from tests.us.test_us_route_order_claim_boundary import _route_fixture, _intent
    from trader.us.execution.order_router import route_order
    from trader.us.execution.submit_latency_trace import remember_buy_ready, observe_stamp

    monkeypatch.setenv("KIS_ENV", "practice")
    monkeypatch.setenv("US_RECONCILE_WORKER_MODE", "LEGACY")
    monkeypatch.setenv("US_ATOMIC_CLAIM_OUTBOX_ENABLED", "0")
    monkeypatch.setenv("US_ACCOUNT_RESERVATION_MODE", "OFF")
    caplog.set_level("INFO", logger="trader.us.execution.submit_latency_trace")
    engine, _claims, broker = _route_fixture(monkeypatch)
    try:
        context = TickExecutionContext(
            "2026-12-28", "am", "trace-run", 1, "trace-tick",
            deadline=time.monotonic() + 30,
        )
        intent = _intent("2026-12-28", client_order_key="trace-buy-key")
        stamp = observe_stamp()
        ready = (stamp[0]-2.0, "2026-12-28T15:00:42+00:00")
        diagnostics = {}
        remember_buy_ready(
            diagnostics, intent=intent, candidate_ready=ready, evidence_created=ready,
            accepted_ready=stamp, evaluation_reference_at="2026-12-28T15:00:00+00:00",
        )
        context._buy_ready_by_order_key = diagnostics["_process_local_buy_ready_by_key"]
        result = route_order(intent, kis_client=broker, context=context)
        assert result["status"] == "ACK", result
        assert broker.calls == 1
        timing = [entry.getMessage() for entry in caplog.records
                  if "outcome=ACK_JOURNAL_SAVED evidence=" in entry.getMessage()]
        assert len(timing) == 1
        assert f"attempt={result['intent']['submit_attempt_id']}" in timing[0]
        evidence = json.loads(timing[0].split(" evidence=", 1)[1])
        assert evidence["observed_at_utc"]["strategy_decision_ready"] == ready[1]
        assert evidence["elapsed_ms"]["strategy_decision_ready_to_broker_boundary_ms"] >= 2000
        assert evidence["elapsed_ms"]["broker_boundary_to_broker_call_returned_ms"] >= 0
        assert evidence["elapsed_ms"]["broker_ack_observed_to_ack_db_saved_ms"] >= 0
        assert "_process_local_buy_ready_by_key" not in result["intent"].get("meta", {})
    finally:
        engine.dispose()
