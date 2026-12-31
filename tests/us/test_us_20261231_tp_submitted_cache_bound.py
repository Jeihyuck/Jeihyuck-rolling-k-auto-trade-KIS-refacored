"""Exact native TP callback: aged KIS cache cannot short-circuit late refresh.

Real route_order, native get_us_price cache/TTL and native _post callback;
all broker transport and durable authority/persistence are isolated fixtures.
No credentials, network, actual orders or operating database.
"""
from datetime import datetime, timezone
import ast
import os
import statistics
import subprocess
import time
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from trader.us.db import repos
from trader.us.execution import kis_us_client as native, order_journal, order_router
from trader.us.execution.tick_context import TickExecutionContext


@pytest.mark.parametrize("fault,delay,expected_gets,expected_posts,expected_reason", [
    ("normal", 0.1, 1, 1, None),
    ("stale_cache", 10.369, 2, 1, None),
    ("below_threshold", 10.369, 2, 0, "US_TP_LIVE_THRESHOLD_LOST"),
    ("timeout", 10.369, 2, 0, "US_TP_LIVE_QUOTE_UNVERIFIED"),
    ("stale_fallback", 10.369, 2, 0, "US_TP_LIVE_QUOTE_UNVERIFIED"),
    ("created_refresh_consumed", 10.369, 2, 0, "US_TP_LIVE_QUOTE_EXPIRED"),
    ("negative_clock", 10.369, 2, 0, "US_TP_LIVE_QUOTE_EXPIRED"),
    ("worker_fenced", 10.369, 2, 0, "US_STAGE4_WRITER_FENCED_BEFORE_HTTP"),
    ("late_authority_delay", 10.369, 2, 0, "US_TP_LIVE_QUOTE_EXPIRED"),
])
def test_native_router_late_cache_refresh_reaches_only_exact_fake_http(
        monkeypatch, fault, delay, expected_gets, expected_posts, expected_reason):
    _run_route_case(monkeypatch, fault, delay, expected_gets, expected_posts, expected_reason)


def _run_route_case(monkeypatch, fault, delay, expected_gets, expected_posts, expected_reason,
                    *, baseline=False, native_stage_proof=None):
    import requests
    from trader.us import market_calendar
    from trader.us.execution import authoritative_reconcile_worker as worker

    monkeypatch.setattr(repos, "_get_engine_or_none", lambda: None)
    repos.reset_memory_stores()
    monkeypatch.setattr(order_router, "_SENT_ORDER_KEYS", set())
    td, cycle, key = "2026-10-29", "fixture-gild-cycle", f"US_PC_cache_bound_gild_tp1_{fault}"
    current = [100.0]
    calls, http_posts, journal, states, health, stage = [], [], [], [], [], []
    class LocalClock:
        def time(self): return current[0]
        def __getattr__(self, attr): return getattr(time, attr)
    monkeypatch.setattr(order_router, "time", LocalClock())
    monkeypatch.setattr(native, "time", LocalClock())

    # No constructor/auth token or actual native network invocation.
    client = native.KisUSClient.__new__(native.KisUSClient)
    client._env = "practice"
    client._base_url = "https://broker.invalid"
    client._cano, client._acnt_prdt_cd = "00000000", "00"
    client._response_cache, client._temporary_error_streak, client.stats = {}, {}, {"stale_price_fallback_count":0}
    client._tick_context = None
    client._before_order_http = None
    client._assert_not_offline = lambda *_: None
    client._build_headers = lambda *_: {}
    client._apply_rate_limit = lambda *_a, **_kw: None
    client._request_budget = lambda *_a, **_kw: 10.0
    def fake_get(path, *, headers, params, **options):
        assert path.endswith("/quotations/price"), path
        calls.append((params["SYMB"], dict(options), current[0]))
        if len(calls)==2:
            # Wall clock fixtures are deliberately modeled, never presented
            # as measured real KIS response timings.
            if fault in ("timeout","stale_fallback"):
                raise native.KisUSTemporaryError("isolated quote timeout")
            if fault=="negative_clock":
                current[0]-=1.4
            return {"rt_cd":"0","output":{"last":"160" if fault=="below_threshold" else "163"}}
        return {"rt_cd":"0","output":{"last":"163"}}
    client._get = fake_get
    if fault == "first_future":
        native_reader = client.get_us_price
        def future_quote(*args, **kwargs):
            q = native_reader(*args, **kwargs)
            return {**q, "_quote_asof_epoch": current[0]+1.4}
        client.get_us_price = future_quote
    class Response:
        def raise_for_status(self): pass
        def json(self): return {"rt_cd":"0","output":{"ODNO":"0000000123"}}
    def fake_post(url, **kwargs):
        assert url.startswith("https://broker.invalid/")
        http_posts.append((kwargs["json"]["PDNO"], kwargs["json"]["ORD_QTY"], current[0]))
        return Response()
    monkeypatch.setattr(requests, "post", fake_post)
    monkeypatch.setattr(requests, "get", lambda *_a, **_kw: pytest.fail("real GET forbidden"))
    monkeypatch.setattr(native, "record_kis_http_call", lambda *_a, **_kw: None)
    monkeypatch.setattr(market_calendar, "now_ny", lambda: datetime(
        2026,10,29,10,30,tzinfo=ZoneInfo("America/New_York")))
    monkeypatch.setattr(market_calendar, "us_calendar_load_error", lambda: None)

    for name,value in {
        "KIS_ENV":"practice", "DRY_RUN":"0", "US_RECONCILE_WORKER_MODE":"WORKER",
        "US_ACCOUNT_RESERVATION_MODE":"OFF", "US_ATOMIC_CLAIM_OUTBOX_ENABLED":"0",
        "US_KIS_ORDER_ALLOWED":"1", "US_KIS_PRICE_CACHE_TTL_SEC":"20",
        "US_PRACTICE_TP_LIVE_QUOTE_GRACE":"1", "WSL_RUN_MARKET":"",
    }.items():monkeypatch.setenv(name,value)
    monkeypatch.setattr(order_router.us_cfg, "assert_us_paper_order_allowed", lambda: None)
    monkeypatch.setattr("trader.account_state.get_account_key",lambda **_: "offline-practice-account")
    monkeypatch.setattr(order_router,"canonical_order_risk_check",lambda *_a, **_kw: None,raising=False)
    monkeypatch.setattr(order_router,"same_day_semantic_sell_exists",lambda *_a, **_kw: False)
    monkeypatch.setattr(order_router,"enrich_sell_exchange",lambda *_a, **_kw: "NYSE")
    monkeypatch.setattr(order_router,"_get_broker_position",lambda *_a, **_kw:{
        "symbol":"GILD","qty":22,"orderable_qty":22,"currency":"USD","avg_price":157.43})
    monkeypatch.setattr(order_router,"_validate_take_profit_with_fresh_broker_position",lambda *_a, **_kw:{
        "ok":True,"broker_avg_price":157.43,"return_rate":.03344})
    monkeypatch.setattr(order_router,"resolve_dry_run_for_us_order",lambda:False)
    monkeypatch.setattr(repos,"load_today_order_keys",lambda **_kw:set())
    monkeypatch.setattr(repos,"save_order_intent",lambda *_a, **_kw:True)
    monkeypatch.setattr(repos,"save_order_ack",lambda *_a, **_kw:True)
    def claim_action(*_args, **_kwargs):
        if fault == "claim_failure":
            raise RuntimeError("fixture durable authority unavailable")
        return SimpleNamespace(acquired=True,action_key="claim-gild",reason="")
    monkeypatch.setattr(repos,"claim_execution_action",claim_action)
    monkeypatch.setattr(repos,"reserve_us_profit_capture_stage_after_claim",lambda **_kw:True)
    def verify_stage(**kwargs):
        stage.append((len(calls),kwargs))
        return native_stage_proof(kwargs,states) if native_stage_proof is not None else True
    monkeypatch.setattr(repos,"verify_us_tp_claim_stage_at_http_boundary",verify_stage)
    def observe(*_a,**kw):
        states.append(kw.get("state"))
        if kw.get("state")=="SUBMITTED":
            current[0]+=delay
            if fault=="stale_fallback":
                for price_key in client._response_cache:
                    client._temporary_error_streak[price_key]=1
    monkeypatch.setattr(repos,"record_execution_action_observation",observe)
    monkeypatch.setattr(repos,"release_execution_action_before_submit",lambda *_a,**_kw:True)
    monkeypatch.setattr(order_journal,"append_order_event",
        lambda kind,*_a,**_kw:journal.append(kind))
    def worker_health(**_kw):
        health.append(len(calls))
        if fault=="writer_fenced_after_submit" and "SUBMITTED" in states:
            raise RuntimeError("US_STAGE4_WRITER_NOT_READY")
        if len(calls)==1 and fault=="created_refresh_consumed" and health.count(1)==1:
            current[0]+=9
        if len(calls)==2 and fault=="worker_fenced":
            raise RuntimeError("US_STAGE4_WRITER_NOT_READY")
        if len(calls)==2 and fault=="late_authority_delay":
            current[0]+=9
        return {"reconcile_status":"OK","replay_status":"NO_ACTIVE_CLAIMS"}
    monkeypatch.setattr(worker,"read_worker_health",worker_health)
    context=TickExecutionContext(td,"am","run-gild",1,"tick-gild",
        deadline=time.monotonic()+30)
    intent={
        "symbol":"GILD","exchange":"NYSE","side":"SELL","qty":5,
        "limit_price":162.695,"notional_usd":813.475,"client_order_key":key,
        "trade_date":td,"trading_epoch_id":"offline-epoch","strategy_owner":"US_STANDARD",
        "position_lifecycle_id":cycle,"position_action":"TAKE_PROFIT_SELL","reason":"TAKE_PROFIT_TP1",
        "meta":{"profit_capture_stage":"tp1","position_lifecycle_id":cycle,
            "strategy_owner":"US_STANDARD","reason":"TAKE_PROFIT_TP1",
            "last_profit_capture_at":datetime.now(timezone.utc).isoformat(),
            "broker_avg_price":"157.43","tp_threshold_fraction":".03",
            "tp_pending_deferred_to_claim":True},
    }
    route = order_router.route_order
    if baseline:
        # This commit is the exact deployed 12/30 operating router. Its
        # dependencies are the same fixed-input fixtures used by the candidate.
        source = subprocess.check_output([
            "git","show","4b21e46253ae6ef0b6160c1f997172de3c5c6120:trader/us/execution/order_router.py"
        ],text=True)
        node = next(n for n in ast.parse(source).body
                    if isinstance(n,ast.FunctionDef) and n.name=="route_order")
        ns = dict(vars(order_router))
        exec(compile(ast.Module([node],type_ignores=[]),"<operating-router>","exec"),ns)
        route = ns["route_order"]
    started=time.perf_counter()
    result=route(intent,kis_client=client,context=context)
    elapsed_ms=(time.perf_counter()-started)*1000
    assert len(calls)==expected_gets,result
    assert len(http_posts)==expected_posts,result
    if fault in ("first_future","claim_failure"):
        assert "SUBMITTED" not in states,result
    else:
        assert "SUBMITTED" in states,result
    if fault=="claim_failure":
        assert result["status"]=="ORDER_DISABLED_DURABLE_LEDGER_UNAVAILABLE"
        assert result.get("broker_submit") is False
        assert "BROKER_ACK_RECEIVED" not in journal
        repos.reset_memory_stores()
        return elapsed_ms
    if expected_gets==2:
        # Exactly one bounded native HTTP GET; no default 20s cache replay
        # and no internal retry quota expansion.
        assert calls[1][1]=={"max_attempts_override":1}
    if expected_posts:
        assert http_posts[0][:2]==("GILD","5")
        assert result["status"]=="ACK" and result["kis_ack"] is True,result
        assert "BROKER_ACK_RECEIVED" in journal
        assert "BROKER_SUBMIT_ABORTED_PRE_IO" not in journal
        if expected_gets==2:
            assert 2 in health and any(n==2 for n,_ in stage)
    else:
        assert result.get("broker_submit") is False,result
        assert expected_reason in result.get("execution_integrity_error",""),result
        assert "BROKER_SUBMIT_ABORTED_PRE_IO" in journal
        assert "BROKER_ACK_RECEIVED" not in journal
    if fault=="stale_fallback":assert client.stats["stale_price_fallback_count"]==1
    assert client._before_order_http is None
    print(f"TP_SUBMITTED_CACHE_FIXTURE fault={fault} gets={len(calls)} posts={len(http_posts)} "
          f"stage_checks={len(stage)} health_checks={len(health)} elapsed_ms={elapsed_ms:.3f}")
    repos.reset_memory_stores()
    return elapsed_ms


@pytest.mark.skipif(os.getenv("US_TP_43_SYNTHETIC_REPLAY") != "1",
                    reason="exact baseline SHA replay is mandatory in dedicated full-history CI")
def test_operating_43_result_partition_replay_no_real_broker(monkeypatch):
    """Original categories reproduced using synthetic quotes and authorities.

    26 aged late cache returns + one future clock, six writer fences, five
    unavailable claims, five successful ACKs. Outcomes on 26 valid replacement
    quotes MAY change; every fake send still needs exactly one valid opportunity.
    No inference about real fills, realized profit, or production latency.
    """
    scenarios = (
        [("normal", .1, 1, 1, None, 1, 1, None)]*5
        + [("stale_cache",10.369,1,0,"US_TP_LIVE_QUOTE_EXPIRED",2,1,None)]*26
        + [("first_future",.1,1,0,"US_TP_LIVE_QUOTE_EXPIRED",1,0,"US_TP_LIVE_QUOTE_EXPIRED")]
        + [("writer_fenced_after_submit",.1,1,0,"US_STAGE4_WRITER_FENCED_BEFORE_HTTP",1,0,"US_STAGE4_WRITER_FENCED_BEFORE_HTTP")]*6
        + [("claim_failure",.1,0,0,None,0,0,None)]*5
    )
    timings = {}
    for label,old in (("base",True),("candidate",False)):
        per_case = {}
        posts = 0
        for fault,delay,og,op,oreason,ng,np,nreason in scenarios:
            gets,sends,reason=(og,op,oreason) if old else (ng,np,nreason)
            with monkeypatch.context() as m:
                elapsed=_run_route_case(m,fault,delay,gets,sends,reason,baseline=old)
            per_case.setdefault(fault,[]).append(elapsed)
            posts += sends
        timings[label] = {key: {"count":len(values),"mean_ms":statistics.mean(values),
                                "p50_ms":statistics.median(values), "max_ms":max(values)}
                          for key,values in per_case.items()}
        assert posts == (5 if old else 31)
    print("TP_43_RESULT_SYNTHETIC_REPLAY", timings)
