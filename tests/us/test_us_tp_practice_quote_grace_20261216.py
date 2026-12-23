"""Practice US TP timing regression; full router/native order, fake DB/transport.

No credentials, databases, or external requests are permitted in this test.
"""
from datetime import datetime, timezone
from types import SimpleNamespace
import time
import requests
import pytest

@pytest.mark.parametrize("flag,age,quality,source,mode,expected",[
    (None,7,"FRESH","KIS_LIVE","ack",1),("0",7,"FRESH","KIS_LIVE","ack",0),
    (None,7,"FRESH","KIS_LIVE","timeout",1),
    ("1",9,"FRESH","KIS_LIVE","ack",0),("1",7,"FRESH_CACHE","KIS_CACHE","ack",0),
    ("0",7,"FRESH_CACHE","KIS_CACHE","ack",0),
    (None,7,"FRESH","KIS_LIVE","below",0),
    (None,7,"FRESH","KIS_LIVE","stale_writer",0),
])
def test_product_route_tp_20261216(monkeypatch, caplog, flag, age, quality, source, mode, expected):
    import logging
    caplog.set_level(logging.INFO)
    from trader.us.execution import order_router as r, order_journal as j, kis_us_client as k
    import socket
    def reject_network(*args, **kwargs):
        pytest.fail('real network forbidden in isolated order-router test')
    monkeypatch.setattr(requests.sessions.Session, 'request', reject_network)
    monkeypatch.setattr(socket.socket, 'connect', reject_network)
    from trader.us.db import repos
    for key,val in dict(KIS_HTTP_BLOCK="0",OFFLINE_MODE="0",US_OFFLINE_MODE="0",KIS_ENV="practice",DRY_RUN="0",US_RECONCILE_WORKER_MODE="LEGACY",US_ACCOUNT_RESERVATION_MODE="OFF",US_ATOMIC_CLAIM_OUTBOX_ENABLED="0",).items():
        monkeypatch.setenv(key,val)
    if flag is None:
        monkeypatch.delenv("US_PRACTICE_TP_LIVE_QUOTE_GRACE",raising=False)
    else:
        monkeypatch.setenv("US_PRACTICE_TP_LIVE_QUOTE_GRACE",flag)
    calls=[]; events=[]; states=[]
    if mode == 'stale_writer':
        from trader.us.execution import authoritative_reconcile_worker as worker
        monkeypatch.setenv('US_RECONCILE_WORKER_MODE','WORKER')
        health_reads=[]
        def health(**kw):
            health_reads.append(1)
            if len(health_reads)>1:
                raise RuntimeError('US_STAGE4_WRITER_STALE')
            return {'reconcile_status':'OK','replay_status':'OK'}
        monkeypatch.setattr(worker,'read_worker_health',health)
    def post(url, **kwargs):
        assert url.endswith("/uapi/overseas-stock/v1/trading/order")
        calls.append(url)
        if mode=="timeout":
            raise requests.exceptions.Timeout("mock ACK lost")
        return SimpleNamespace(raise_for_status=lambda: None,json=lambda: {"rt_cd":"0","output":{"ODNO":"9999999999"}})
    monkeypatch.setattr(requests,'post',post)
    # Opt in ONLY inside the fully stubbed CI test; the project can remain signal-only.
    monkeypatch.setenv("US_KIS_ORDER_ALLOWED", "1")
    monkeypatch.setattr(k,'record_kis_http_call',lambda *a,**kw: None)
    client=k.KisUSClient(offline=False)
    monkeypatch.setattr(client, '_base_url', 'https://offline-kis.invalid')
    for name,fn in {
        '_apply_rate_limit':lambda *a: None,'_request_budget':lambda:10,'_build_headers':lambda *a:{},
        'get_us_price':lambda *a: {"_quote_source":source,"_quote_quality":quality,"_quote_asof_epoch":time.time()-age,"output":{"last":"102" if mode=="below" else "104"}},
    }.items():
        monkeypatch.setattr(client,name,fn)
    from trader.us import config as paper_config
    for name, value in {
        "TRADING_REGION": "US", "KIS_ENV": "practice", "DRY_RUN": False,
        "US_PAPER_TRADING_ENABLED": True, "US_LIVE_TRADING_ENABLED": True,
    }.items():
        monkeypatch.setattr(paper_config, name, value)
    monkeypatch.setattr("trader.account_state.get_account_key",lambda **kw:"offline-practice-account")
    for name,fn in {
        'resolve_dry_run_for_us_order':lambda:False,
        'canonical_order_risk_check':lambda *a,**k:None,
        'enrich_sell_exchange':lambda *a,**k:"NYSE",
        '_get_broker_position':lambda *a,**k:{"symbol":"CME","qty":10,"orderable_qty":10,"currency":"USD","avg_price":100},
        'mark_order_intent_blocked':lambda *a,**kw:None,
    }.items():
        monkeypatch.setattr(r,name,fn)
    for name,fn in {
        'load_today_order_keys':lambda **kw:set(),
        'save_order_intent':lambda *a,**kw:True,
        'claim_execution_action':lambda *a,**kw:SimpleNamespace(acquired=True,action_key="offline-claim",reason=""),
        'record_execution_action_observation':lambda *a,**kw:states.append(kw.get('state')),
        'release_execution_action_before_submit':lambda *a,**kw:True,
        'verify_us_tp_claim_stage_at_http_boundary':lambda *a,**kw:True,
        'reserve_us_profit_capture_stage_after_claim':lambda *a,**kw:True,
        'release_us_profit_capture_pre_http_abort':lambda *a,**kw:True,
    }.items():
        monkeypatch.setattr(repos,name,fn)
    monkeypatch.setattr(j,'append_order_event',lambda name,*a,**kw:events.append(name))
    t=datetime.now(timezone.utc)
    intent={
        "symbol":"CME","exchange":"NYSE","side":"SELL","qty":2,"limit_price":104.0,"notional_usd":208.0,
        "client_order_key":f"US_PC_CME_TP1_FIXTURE_{flag}_{age}_{source}_{mode}","submit_attempt_id":"offline-one","trade_date":"2026-12-15",
        "trading_epoch_id":"offline-epoch","position_lifecycle_id":"offline-cycle","strategy_owner":"US_STANDARD",
        "reason":"TAKE_PROFIT_TP1",
        "meta":{"profit_capture_stage":"tp1","reason":"TAKE_PROFIT_TP1","last_profit_capture_at":t.isoformat(),
                "broker_avg_price":100,"tp_threshold_fraction":.03,"return_rate_at_decision":".04",
                "profit_capture_stage_target_qty":2,"profit_capture_sell_fraction":.25,
                "profit_capture_runner_min_remain_pct":.4},
    }
    from copy import deepcopy
    result=r.route_order(deepcopy(intent),kis_client=client,current_position_symbols={"CME"})
    assert len(calls)==expected,(result,states,events)
    if expected:
        if mode=="timeout":
            assert result.get("requires_reconcile") and result.get("retry_order") is False,(result,states,events)
            # Simulate the durable claim still fenced after ambiguous transmission.
            monkeypatch.setattr(repos,"claim_execution_action",lambda *a,**kw: SimpleNamespace(acquired=False,action_key="offline-claim",reason="UNCERTAIN"))
            second=r.route_order(deepcopy(intent),kis_client=client,current_position_symbols={"CME"})
            assert len(calls)==1 and second.get("broker_submit") is not True,(second,states,events)
        else:
            assert result["status"]=="ACK",(result,states,events)
        assert "SUBMITTED" in states
    else:
        assert ("STAGE4_WRITER_FENCED" if mode=="stale_writer" else "QUOTE_EXPIRED" if mode!="below" else "THRESHOLD_LOST") in str(result),(result,states,events)
        assert "SUBMITTED" not in states
        if "QUOTE_EXPIRED" in str(result) and source in {"KIS_LIVE", "KIS_CACHE"}:
            # Original CME failure category: actual router must expose the
            # last checked quote age and applicable budget, without raw IDs.
            import re
            expected_budget = 8000 if flag != "0" and source == "KIS_LIVE" and quality == "FRESH" else 5000
            records = [record.getMessage() for record in caplog.records
                       if "[US_TP_QUOTE_EXPIRY]" in record.getMessage()]
            assert records, "expiry evidence missing"
            for record in records:
                match = re.search(r"quote_age_ms=([0-9.]+) budget_ms=([0-9.]+) quote_source=(KIS_LIVE|KIS_CACHE)$", record)
                assert match, record
                assert float(match[1]) > expected_budget
                assert float(match[2]) == expected_budget and match[3] == source
                assert "offline-one" not in record and "US_PC_CME_TP1_FIXTURE" not in record


@pytest.mark.parametrize("process_env,account_env,native_env,expected", [
    ("practice","practice","practice",True),
    ("real","practice","practice",False),
    ("practice","real","practice",False),
    ("practice","practice","real",False),
    ("","practice","practice",False),
])
def test_tp_grace_is_guarded_by_all_practice_scopes(monkeypatch, process_env, account_env, native_env, expected):
    from trader.us.execution import order_router
    monkeypatch.setenv("KIS_ENV",process_env)
    monkeypatch.delenv("US_PRACTICE_TP_LIVE_QUOTE_GRACE", raising=False)
    client=object.__new__(order_router.NativeKisUSClient)
    client._env=native_env
    assert order_router._practice_tp_live_grace(client,account_env=account_env) is expected
    assert order_router._practice_tp_live_grace(SimpleNamespace(_env="practice"),account_env=account_env) is False
