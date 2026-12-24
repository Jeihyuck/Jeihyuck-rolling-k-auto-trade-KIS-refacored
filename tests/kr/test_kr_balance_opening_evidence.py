"""Replay observed two-attempt opening forms with native fake KIS."""
from types import SimpleNamespace
from unittest.mock import MagicMock
import pytest
from urllib3.exceptions import MaxRetryError, ReadTimeoutError
from trader import kis_wrapper as kw
from test_kr_balance_retry_bound import make_circuit_api, response, GOOD
from test_kr_psbl_order_circuit import psbl_api


def wrapped_read_timeout():
    # A real requests ConnectionError can wrap urllib3's ReadTimeoutError.
    # No URL, exception message, account, or payload may be added to telemetry.
    return kw.requests.exceptions.ConnectionError(
        MaxRetryError(None, "/fake", ReadTimeoutError(None, "/fake", "private-fixture")))


@pytest.mark.parametrize("endpoint,second", [
    ("balance", "QUOTA_500"), ("balance", "READ_TIMEOUT"),
    ("psbl", "READ_TIMEOUT"),
])
def test_exact_opening_replay_and_attempt_detail(monkeypatch, caplog, endpoint, second):
    if endpoint=="balance":
        api,key,gate,_=make_circuit_api(monkeypatch)
        fetch=api.inquire_balance_all
        good=GOOD
    else:
        api,key,gate,_=psbl_api(monkeypatch)
        fetch=lambda:api._inquire_psbl_order("000001",100)
        good={"rt_cd":"0","output":{"ord_psbl_cash":"100"}}
    monkeypatch.setenv("KR_BALANCE_NATIVE_ATTEMPT_DETAIL","1")
    monkeypatch.setenv("KR_KIS_NATIVE_HTTP_AUDIT","1")
    monkeypatch.setenv("TRADER_RUN_ID","fake-session")
    monkeypatch.setenv("PB1_LOOP_TICK_INDEX","42")
    clock=[100.0]
    monkeypatch.setattr(kw.time,"monotonic",lambda:clock[0])
    monkeypatch.setattr(kw,"_kr_sleep_with_budget",lambda secs,**kwargs:clock.__setitem__(0,clock[0]+secs) or True)
    monkeypatch.setattr(kw.random,"uniform",lambda a,b:a)
    monkeypatch.setattr(kw,"_kr_bounded_timeout",lambda *a,**k:(3.,7.))
    monkeypatch.setenv("KR_SHARED_HTTP_BUDGET_ENABLED","1")
    from trader.kr import kis_shared_http_budget as shared
    admissions=[]
    penalties=[]
    monkeypatch.setattr(shared,"acquire",lambda **kw_: (admissions.append(kw_) or True,"GRANTED",0.0))
    monkeypatch.setattr(shared,"penalize",lambda **kw_: penalties.append(kw_) or True)
    def fake_request(*args,**kwargs):
        n=api.session.request.call_count
        if n==1 or (n==2 and second=="READ_TIMEOUT"):
            clock[0]+=7
            raise wrapped_read_timeout()
        if n==2:
            clock[0]+=5
            return SimpleNamespace(status_code=500,text="fixture",json=lambda:{
                "rt_cd":"1","msg_cd":"EGW00201","msg1":"초당 거래건수를 초과하였습니다."})
        clock[0]+=0.1
        return response(good)
    api.session.request.side_effect=fake_request
    caplog.set_level("INFO")
    with caplog.at_level("INFO"), pytest.raises(kw.KisTemporaryError,match="CIRCUIT_OPEN"):
        fetch()
    assert api.session.request.call_count==len(admissions)==2
    assert len(penalties)==(1 if second=="QUOTA_500" else 0)
    with pytest.raises(kw.KisTemporaryError,match="CIRCUIT_OPEN"):
        fetch()
    assert api.session.request.call_count==len(admissions)==2
    assert gate.call_count==1
    kw._KIS_BREAKER_STATE["endpoints"][key]["open_until"]=kw.time.time()-1
    assert fetch() is not None
    assert api.session.request.call_count==len(admissions)==3
    details=[m for m in caplog.messages if "[KR_BALANCE_HTTP_DETAIL]" in m]
    assert len(details)==3
    assert "attempt=1" in details[0] and "reason=READ_TIMEOUT" in details[0]
    assert "attempt_elapsed_sec=7.000" in details[0]
    assert "attempt=2" in details[1]
    assert ("reason=READ_TIMEOUT" if second=="READ_TIMEOUT" else "status=500 quota_reject=1") in details[1]
    assert ("attempt_elapsed_sec=7.000" if second=="READ_TIMEOUT" else "attempt_elapsed_sec=5.000") in details[1]
    assert "run_id=fake-session" in details[0] and "tick_index=42" in details[0]
    assert "private-fixture" not in "\n".join(details)


@pytest.mark.parametrize("degraded_ticks",[6,8])
def test_observed_degraded_ticks_do_not_repeat_native_http(monkeypatch, degraded_ticks):
    api,key,gate,sleep=make_circuit_api(monkeypatch)
    api.session.request.side_effect=wrapped_read_timeout()
    with pytest.raises(kw.KisBalanceUnavailable,match="CIRCUIT_OPEN"):
        api.inquire_balance_all()
    assert api.session.request.call_count==2
    for _ in range(degraded_ticks):
        with pytest.raises(kw.KisBalanceUnavailable,match="CIRCUIT_OPEN"):
            api.inquire_balance_all()
    assert api.session.request.call_count==2
    assert gate.call_count==1
    kw._KIS_BREAKER_STATE["endpoints"][key]["open_until"]=kw.time.time()-1
    api.session.request.side_effect=None
    api.session.request.return_value=response(GOOD)
    assert api.inquire_balance_all()["output1"]==GOOD["output1"]
    assert api.session.request.call_count==3


@pytest.mark.parametrize("environment,flag",[("practice","0"),("real","1")])
def test_detail_rollback_and_real_unchanged(monkeypatch,caplog,environment,flag):
    api,key,gate,_=make_circuit_api(monkeypatch,environment)
    monkeypatch.setenv("KR_BALANCE_NATIVE_ATTEMPT_DETAIL",flag)
    api.session.request.return_value=response(GOOD)
    with caplog.at_level("INFO"):
        assert api.inquire_balance_all()["output1"]==GOOD["output1"]
    assert "[KR_BALANCE_HTTP_DETAIL]" not in caplog.text
    assert api.session.request.call_count==1


def test_connection_refusal_is_not_misreported_as_timeout():
    from urllib3.exceptions import NewConnectionError
    error=kw.requests.exceptions.ConnectionError(
        MaxRetryError(None,"/fake",NewConnectionError(None,"refused")))
    assert kw._balance_read_transport_reason(error)=="CONNECT_ERROR"
