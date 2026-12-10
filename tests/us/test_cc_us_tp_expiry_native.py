import hashlib
import time
import logging
import pytest
from trader.us.db import repos

@pytest.mark.parametrize("fault",["first_read","after_submit"])
def test_native_router_distinguishes_initial_and_post_submit_expiry(monkeypatch, caplog, fault):
    """Exercise real order_router callback + TP lifecycle; no KIS HTTP."""
    from types import SimpleNamespace
    from datetime import datetime, timezone

    from trader.us.execution import order_router, order_journal
    from trader.us.execution.tick_context import TickExecutionContext

    monkeypatch.setattr(repos, "_get_engine_or_none", lambda: None)
    repos.reset_memory_stores()
    td, lifecycle, order_key = "2026-10-29", "gild-lifecycle", "US_PC_test_gild_tp1"
    repos.mark_us_profit_capture_stage(
        td, "GILD", "tp1", order_key=order_key, qty=5,
        position_lifecycle_id=lifecycle, status="PENDING",
    )
    events = []
    current=[100.0]
    reads=[]
    observed=[]
    class LocalClock:
        def time(self): return current[0]
        def __getattr__(self,key): return getattr(time,key)
    monkeypatch.setattr(order_router,"time",LocalClock())
    caplog.set_level(logging.INFO)

    class NoPostClient:
        def __init__(self):
            self.before_http = None
            self.http_calls = 0

        def bind_tick_context(self, _context):
            return self

        def set_before_order_http(self, callback):
            self.before_http = callback

        def clear_before_order_http(self):
            self.before_http = None

        def get_us_price(self,symbol,exchange):
            reads.append(symbol)
            asof = current[0]-6 if fault=="first_read" or len(reads)>1 else current[0]
            return {"_quote_quality":"FRESH","_quote_source":"KIS_LIVE","_quote_asof_epoch":asof,
                    "output":{"last":"163"}}

        def place_us_sell_order(self, *_args):
            # The Stage4 health recheck fails within the before-HTTP callback.
            assert self.before_http is not None
            self.before_http()
            self.http_calls += 1
            pytest.fail("broker POST must remain unreachable")

    client = NoPostClient()
    monkeypatch.setenv("KIS_ENV", "practice")
    monkeypatch.setenv("DRY_RUN", "0")
    monkeypatch.setenv("US_RECONCILE_WORKER_MODE", "LEGACY")
    monkeypatch.setenv("US_ACCOUNT_RESERVATION_MODE", "OFF")
    monkeypatch.setenv("US_ATOMIC_CLAIM_OUTBOX_ENABLED", "0")
    monkeypatch.setattr("trader.account_state.get_account_key",
                        lambda **_kw: "offline-practice-account")
    monkeypatch.setattr(order_router, "canonical_order_risk_check",
                        lambda *_a, **_kw: None, raising=False)
    monkeypatch.setattr(order_router, "same_day_semantic_sell_exists",
                        lambda *_a, **_kw: False)
    monkeypatch.setattr(order_router, "enrich_sell_exchange",
                        lambda *_a, **_kw: "NYSE")
    # The Stage4 fault occurs only after the independent fresh balance and
    # frozen TP checks have passed; isolate those checks with known evidence.
    monkeypatch.setattr(
        order_router, "_get_broker_position",
        lambda *_a, **_kw: {
            "symbol": "GILD", "qty": 22, "orderable_qty": 22,
            "currency": "USD", "avg_price": 157.43,
        },
    )
    monkeypatch.setattr(
        order_router, "_validate_take_profit_with_fresh_broker_position",
        lambda *_a, **_kw: {
            "ok": True, "broker_avg_price": 157.43, "return_rate": .03344,
        },
    )
    monkeypatch.setattr(order_router, "resolve_dry_run_for_us_order",
                        lambda: False)
    monkeypatch.setattr(repos, "load_today_order_keys", lambda **_kw: set())
    monkeypatch.setattr(repos, "save_order_intent", lambda *_a, **_kw: True)
    monkeypatch.setattr(repos, "claim_execution_action",
                        lambda *_a, **_kw: SimpleNamespace(
                            acquired=True, action_key="claim-gild", reason=""))
    def observe(*_a,**kw):
        observed.append(kw.get("state"))
        if kw.get("state")=="SUBMITTED" and fault=="after_submit":
            current[0]+=6
    monkeypatch.setattr(repos, "record_execution_action_observation",observe)

    def claim_release(*_a, **_kw):
        events.append(("CLAIM_RELEASE", None))
        return True

    monkeypatch.setattr(
        repos, "release_execution_action_before_submit", claim_release,
    )
    monkeypatch.setattr(
        order_journal, "append_order_event",
        lambda event_type, *args, **_kw: events.append((event_type, args[0].get("submit_attempt_id") if args else None)),
    )
    from trader.us.execution import authoritative_reconcile_worker as worker
    monkeypatch.setattr(
        worker, "read_worker_health",
        lambda **_kw: (_ for _ in ()).throw(RuntimeError("writer-fenced")),
    )
    context = TickExecutionContext(
        td, "am", "run-gild", 1, "tick-gild",
        deadline=time.monotonic() + 30,
    )
    result = order_router.route_order({
        "symbol": "GILD", "exchange": "NYSE", "side": "SELL",
        "qty": 5, "limit_price": 162.695,
        "notional_usd": 813.475, "client_order_key": order_key,
        "trade_date": td, "trading_epoch_id": "offline-epoch",
        "strategy_owner": "US_STANDARD",
        "position_lifecycle_id": lifecycle,
        "position_action": "TAKE_PROFIT_SELL",
        "reason": "TAKE_PROFIT_TP1",
        "meta": {
            "profit_capture_stage": "tp1",
            "position_lifecycle_id": lifecycle,
            "strategy_owner": "US_STANDARD",
            "reason": "TAKE_PROFIT_TP1",
            "last_profit_capture_at": datetime.now(timezone.utc).isoformat(),
            "broker_avg_price":"157.43", "tp_threshold_fraction":".03",
        },
    }, kis_client=client, context=context)
    assert result["broker_submit"] is False, result
    assert "US_TP_LIVE_QUOTE_EXPIRED" in result["execution_integrity_error"], result
    assert client.http_calls == 0
    native_attempt, = [attempt for kind, attempt in events if kind == "BROKER_SUBMIT_ABORTED_PRE_IO"]
    assert native_attempt
    ref = hashlib.sha256(f"us-tp-expiry:{native_attempt}".encode()).hexdigest()[:24]
    records=[r.message for r in caplog.records if "[US_TP_QUOTE_EXPIRY]" in r.getMessage()]
    assert records and all(line.endswith(f"attempt_ref={ref}") for line in records)
    if fault=="first_read":
        assert reads==["GILD"]
        assert "SUBMITTED" not in observed
        assert records==[f"[US_TP_QUOTE_EXPIRY] phase=FIRST_READ clock_class=OLDER_THAN_BUDGET attempt_ref={ref}"]
    else:
        assert reads==["GILD","GILD"]
        assert "SUBMITTED" in observed
        assert any("phase=AFTER_SUBMIT " in line for line in records)
        assert any("phase=LATE_READ_RETURNED " in line for line in records)
