"""Real KIS request guard, with injected fake limiter and fake HTTP only."""
from datetime import datetime
from zoneinfo import ZoneInfo
from types import SimpleNamespace

import pytest
import requests

from trader import kis_wrapper as kw
from trader.kr import kis_shared_http_budget
from trader.kr.session_stop import PB1SessionStopBeforeBuy, PB1SessionStopOrderOutcomeUnknown, call_pb1_buy

URL = "https://openapivts.koreainvestment.com:29443/uapi/domestic-stock/v1/trading/order-cash"


def fake_api(monkeypatch, flag, *, stop_in_limiter, request, method="POST", url=URL, timeout=(.01,.01)):
    # Exercise stop boundaries on a regular session, not CI host holiday.
    monkeypatch.setattr(kw, "now_kst", lambda: datetime(2026,7,7,10,0,tzinfo=ZoneInfo("Asia/Seoul")))
    monkeypatch.setenv("STRATEGY_MODE", "LIVE")
    monkeypatch.setenv("KIS_HTTP_ENABLED", "1")
    monkeypatch.setenv("DIAG_KIS_CALLS_ENABLED", "1")
    monkeypatch.setenv("FORCE_HTTP", "1")
    monkeypatch.setenv("KR_PB1_KIS_OBSERVER_BUDGET_ENABLED", "0")
    monkeypatch.setenv("KR_PB1_OBSERVER_ONLY", "0")
    monkeypatch.setenv("KR_KIS_NATIVE_HTTP_AUDIT", "0")
    monkeypatch.delenv("KR_TICK_ORIGIN_MONOTONIC", raising=False)
    monkeypatch.setattr(kis_shared_http_budget, "enabled", lambda env: False)
    monkeypatch.setattr(kw, "_breaker_check", lambda *a, **k: (False, None))
    failures = []
    monkeypatch.setattr(kw, "_breaker_record_temp_failure", lambda *a, **k: failures.append(1))
    monkeypatch.setattr(kw, "_breaker_record_success", lambda *a, **k: None)
    class Gate:
        def acquire(self, **_kwargs):
            if stop_in_limiter:
                flag["stop"] = True
            return 0.0
    monkeypatch.setattr(kw, "get_kis_gate", lambda: Gate())
    api = SimpleNamespace(
        env="practice", CANO="DUMMY", ACNT_PRDT_CD="00",
        _safe_attempts=3, _safe_max_seconds=5,
        _wait_for_http_gap=lambda *a, **k: None,
        _wait_before_data_request=lambda *a, **k: None,
        _rate_limit_safe_enabled=lambda: False,
        session=SimpleNamespace(request=request),
    )
    # Execute the real production method with fake dependencies. Never
    # instantiate a real account client or call token/network functions.
    def submit():
        return kw.KisAPI._safe_request(api, method, url, headers={}, data=b"{}", timeout=timeout)
    return submit, failures


def test_stop_after_limiter_never_reaches_actual_http(monkeypatch):
    flag={"stop":False}
    def request(*a,**k):
        raise AssertionError("broker transport not reached")
    submit,failures=fake_api(monkeypatch,flag,stop_in_limiter=True,request=request)
    with pytest.raises(PB1SessionStopBeforeBuy) as err:
        call_pb1_buy(lambda:flag["stop"],submit)
    assert not kw.is_kr_order_submit_outcome_ambiguous(err.value)
    assert failures==[]  # local stop must not open a breaker


def test_stop_after_native_http_starts_remains_ambiguous(monkeypatch):
    flag={"stop":False}
    requests_seen=[]
    def request(*a,**k):
        requests_seen.append(1)
        flag["stop"]=True
        raise requests.Timeout("accepted possibly but ACK lost")
    submit,failures=fake_api(monkeypatch,flag,stop_in_limiter=False,request=request)
    with pytest.raises(kw.KisTemporaryError) as err:
        call_pb1_buy(lambda:flag["stop"],submit)
    assert kw.is_kr_order_submit_outcome_ambiguous(err.value)
    assert requests_seen==[1]
    with pytest.raises(PB1SessionStopBeforeBuy):
        call_pb1_buy(lambda:flag["stop"],submit)
    assert requests_seen==[1]


def test_actual_pb1_checkpoint_with_retained_stop_callback():
    from trader.pb1_engine import PB1Engine
    engine=PB1Engine.__new__(PB1Engine)
    engine._kr_session_stop_requested=lambda:True
    assert engine._kr_pre_submit_checkpoint()==("KR_SESSION_STOP_REQUESTED",{})


def test_prior_boundary_stop_is_always_ambiguous():
    assert kw.is_kr_order_submit_outcome_ambiguous(PB1SessionStopOrderOutcomeUnknown("KR_SESSION_STOP_REQUESTED"))

# Full production _safe_request seams, no network or account client.
def test_session_term_blocks_balance_native_request_after_admission(monkeypatch):
    from trader.kr.session_stop import PB1SessionStopBeforeRead, session_drain_scope
    flag={"stop":False}
    seen=[]
    def request(*a,**k):
        seen.append(1)
        raise AssertionError("balance request must not be sent during drain")
    call,failures=fake_api(monkeypatch,flag,stop_in_limiter=True,request=request,
        method="GET",url=URL.replace("order-cash","inquire-balance"))
    monkeypatch.setattr(kw,"_kr_balance_fast_fail_enabled",lambda *a:False)
    with session_drain_scope(lambda:flag["stop"], lambda:kw.time.monotonic()):
        with pytest.raises(PB1SessionStopBeforeRead):
            call()
    assert seen==[] and failures==[]

def test_session_term_ccld_receipt_request_has_remaining_timeout(monkeypatch):
    from trader.kr.session_stop import session_drain_scope
    flag={"stop":True}
    seen=[]
    monkeypatch.setattr(kw.time,"monotonic",lambda:23.0)
    response=SimpleNamespace(status_code=200,text="",json=lambda:{"rt_cd":"0","output1":[]})
    def request(*a,**k):
        seen.append(k["timeout"])
        return response
    call,failures=fake_api(monkeypatch,flag,stop_in_limiter=False,request=request,
        method="GET",url=URL.replace("order-cash","inquire-daily-ccld"),timeout=(3,7))
    with session_drain_scope(lambda:flag["stop"], lambda:0.0):
        assert call() is response
    assert len(seen)==1 and sum(seen[0])<=2.0 and failures==[]
    assert response._nullim_http_request_id

def test_session_term_ack_response_is_preserved_after_native_send(monkeypatch):
    from trader.kr.session_stop import session_drain_scope
    flag={"stop":False}
    response=SimpleNamespace(status_code=200,text="",json=lambda:{"rt_cd":"0","output":{"ODNO":"0000000123"}})
    seen=[]
    def request(*a,**k):
        seen.append(1)
        flag["stop"]=True
        return response
    call,failures=fake_api(monkeypatch,flag,stop_in_limiter=False,request=request)
    with session_drain_scope(lambda:flag["stop"], lambda:kw.time.monotonic()):
        assert call_pb1_buy(lambda:flag["stop"],call) is response
    assert seen==[1] and failures==[]
    assert response.json()["output"]["ODNO"]=="0000000123"
