import time
import pytest
from trader.us.db import repos

@pytest.mark.parametrize("fault",["baseline","fresh","low","reaged","reaged_new_limit","writer_fenced","lost_ack","get_timeout"])
def test_created_refresh_native_post_boundary(monkeypatch, tmp_path, fault):
    """Compare cached and refreshed quotes all the way through a fake native POST."""
    from types import SimpleNamespace
    from datetime import datetime, timezone

    from trader.us.execution import order_router, order_journal
    from trader.us.execution import kis_us_client as k
    from trader.us.execution.tick_context import TickExecutionContext
    import requests
    import sqlalchemy as sa
    from trader.execution_claims import DurableExecutionClaimRepo
    from trader.us.db.execution_claim_schema import metadata, us_execution_claims

    monkeypatch.setattr(repos, "_get_engine_or_none", lambda: None)
    repos.reset_memory_stores()
    td, lifecycle, order_key = "2026-10-29", "gild-lifecycle", f"US_PC_test_s07_gild_tp1_{fault}"
    repos.mark_us_profit_capture_stage(
        td, "GILD", "tp1", order_key=order_key, qty=5,
        position_lifecycle_id=lifecycle, status="PENDING",
    )
    events = []
    current=[time.time()]
    reads=[]
    observed=[]
    class LocalClock:
        def time(self): return current[0]
        def __getattr__(self,key): return getattr(time,key)
    monkeypatch.setattr(order_router,"time",LocalClock())
    monkeypatch.setattr(k, "time", LocalClock())
    monkeypatch.setenv("US_KIS_PRICE_CACHE_TTL_SEC", "20")
    client = k.KisUSClient(env="practice", offline=True)
    client._offline = False
    monkeypatch.setattr(client, "_assert_not_offline", lambda *_: None)
    monkeypatch.setattr(client, "_build_headers", lambda *_: {})
    monkeypatch.setattr(client, "_apply_rate_limit", lambda *_a, **_kw: None)
    monkeypatch.setattr(client, "_request_budget", lambda: 1.0)
    monkeypatch.setattr(k.us_cfg, "assert_us_paper_order_allowed", lambda: None)
    monkeypatch.setattr(k, "get_tr_info", lambda op: {
        "tr_id": op, "path": "/fake/" + op.replace("us_sell_order", "sell/order")})
    monkeypatch.setattr(k, "record_kis_http_call", lambda *_: None)
    cache_key = ("price", "GILD", client._resolve_quote_excd("NYSE"))
    client._response_cache[cache_key] = (current[0], {"output": {"last": "163"}})
    def fake_get(url, **kwargs):
        assert url.endswith("/fake/us_price")
        reads.append(url)
        if fault == "get_timeout":
            raise requests.exceptions.Timeout("synthetic price timeout")
        if fault in {"reaged", "reaged_new_limit"}:
            current[0] += 5.1 if fault == "reaged" else 8.1
        return SimpleNamespace(raise_for_status=lambda: None, headers={},
                               json=lambda: {"rt_cd": "0", "output": {"last": "158" if fault == "low" else "163"}})
    monkeypatch.setattr(requests, "get", fake_get)
    posts = []
    def fake_post(_url, *, headers, json, timeout):
        posts.append((json["PDNO"], json["ORD_QTY"]))
        if fault == "lost_ack":
            raise requests.exceptions.Timeout("synthetic lost ACK")
        return SimpleNamespace(raise_for_status=lambda: None,
                               json=lambda: {"rt_cd": "0", "output": {"ODNO": "FAKE0001"}})
    monkeypatch.setattr(requests, "post", fake_post)
    # CI stays signal-only outside this fixture; both HTTP verbs are fake here.
    monkeypatch.setattr(client, "_base_url", "https://offline-kis.invalid")
    monkeypatch.setenv("US_KIS_ORDER_ALLOWED", "1")
    # Keep the original 5s boundary covered in rollback mode; also exercise
    # the new 8s boundary on the same native order/SQLite claim path.
    monkeypatch.setenv("US_PRACTICE_TP_LIVE_QUOTE_GRACE", "0" if fault == "reaged" else "1")
    if fault == "baseline":
        monkeypatch.setattr(order_router, "_read_tp_created_refresh_quote",
                            lambda c, symbol, exch: c.get_us_price(symbol, exch))
    original = order_router._assert_tp_post_quote_submit_authority
    checks = []
    def delayed_check(*a, **kw):
        if not checks:
            current[0] += 5.25
        checks.append(True)
        if fault == "writer_fenced" and len(checks) == 2:
            monkeypatch.setenv("US_RECONCILE_WORKER_MODE", "WORKER")
        return original(*a, **kw)
    monkeypatch.setattr(order_router, "_assert_tp_post_quote_submit_authority", delayed_check)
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
    database_url = "sqlite:///" + str(tmp_path / "claims.sqlite")
    engine = sa.create_engine(database_url)
    metadata.create_all(engine)
    current_repo = [DurableExecutionClaimRepo(engine, us_execution_claims)]
    monkeypatch.setattr(repos, "_execution_claim_repo", lambda: current_repo[0])
    real_observation = repos.record_execution_action_observation
    def observe(*a, **kw):
        observed.append(kw.get("state"))
        return real_observation(*a, **kw)
    monkeypatch.setattr(repos, "record_execution_action_observation", observe)
    real_release = repos.release_execution_action_before_submit
    def claim_release(*a, **kw):
        events.append(("CLAIM_RELEASE", None))
        return real_release(*a, **kw)
    monkeypatch.setattr(repos, "release_execution_action_before_submit", claim_release)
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
    intent = {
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
            "return_rate_at_decision": .03344,
        },
    }
    from copy import deepcopy
    result = order_router.route_order(deepcopy(intent), kis_client=client, context=context)
    assert len(reads) == (0 if fault == "baseline" else 1), result
    if fault in {"fresh", "lost_ack"}:
        assert posts == [("GILD", "5")], result
        assert "SUBMITTED" in observed
        if fault == "fresh":
            assert result["status"] == "ACK", result
        else:
            assert result["status"] == "BROKER_SUBMIT_RESULT_UNKNOWN", result
            assert not any(kind == "CLAIM_RELEASE" for kind, _ in events), result
            engine.dispose()
            restarted_engine = sa.create_engine(database_url)
            current_repo[0] = DurableExecutionClaimRepo(restarted_engine, us_execution_claims)
            assert current_repo[0].health()["unresolved_execution_actions"] == 1
            intent["client_order_key"] += "_new_tick"
            after_restart = TickExecutionContext(td, "am", "restart", 2, "new-tick",
                                                 deadline=time.monotonic() + 30)
            repeat = order_router.route_order(intent, kis_client=client, context=after_restart)
            assert repeat["status"] == "ORDER_FENCED_UNRESOLVED_ACTION", repeat
            assert posts == [("GILD", "5")] and len(reads) == 1
            restarted_engine.dispose()
    else:
        assert not posts and "SUBMITTED" not in observed, result
        assert result["broker_submit"] is False, result
        if fault == "writer_fenced":
            assert "US_STAGE4_WRITER_FENCED_BEFORE_HTTP" in result["execution_integrity_error"]
        if fault == "get_timeout":
            assert "US_TP_LIVE_QUOTE_UNVERIFIED" in result["execution_integrity_error"]
            assert client.stats["get_retry_count"] == 0
