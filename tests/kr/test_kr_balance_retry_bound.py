"""Offline regression of native balance page and HTTP retry composition."""
from types import SimpleNamespace
from unittest.mock import MagicMock
import pytest
from trader import kis_wrapper as kw

def response(body):
    return SimpleNamespace(status_code=200, text="", json=lambda: dict(body))

DENIED = {"rt_cd":"1", "msg_cd":"EGW00201", "msg1":"초당 거래건수 초과"}
GOOD = {"rt_cd":"0", "output1":[{"pdno":"000001","hldg_qty":"5"}], "output2":{"ord_psbl_cash":"100"}}

def make_api(monkeypatch, env="practice"):
    for key, val in {"FORCE_HTTP":"1","DIAG_KIS_CALLS_ENABLED":"1","STRATEGY_MODE":"",
                     "KIS_DATA_RETRY_MAX":"5","KR_PB1_KIS_OBSERVER_BUDGET_ENABLED":"0",
                     "KR_SHARED_HTTP_BUDGET_ENABLED":"0"}.items():
        monkeypatch.setenv(key,val)
    monkeypatch.delenv("KR_BALANCE_BOUNDED_PAGE_RETRY", raising=False)
    monkeypatch.setattr(kw,"kis_http_enabled",lambda:True)
    monkeypatch.setattr(kw,"kis_http_allowed",lambda *a,**k:True)
    monkeypatch.setattr(kw,"_pick_tr",lambda *a:["VTTC8434R"])
    monkeypatch.setattr(kw,"_breaker_check",lambda *a,**k:(False,None))
    monkeypatch.setattr(kw,"_breaker_record_temp_failure",lambda *a,**k:None)
    monkeypatch.setattr(kw,"_breaker_record_success",lambda *a,**k:None)
    monkeypatch.setattr(kw,"_price_cache",SimpleNamespace(open_circuit=lambda **k:None))
    monkeypatch.setattr(kw,"_egw002_backoff_sleep",lambda **k:1.0)
    monkeypatch.setattr(kw,"_kr_sleep_with_budget",lambda *a,**k:True)
    cooldowns=[]
    monkeypatch.setattr(kw,"get_kis_gate",lambda:SimpleNamespace(
        acquire=lambda **k:0.0,set_global_cooldown=lambda *a,**k:cooldowns.append((a,k))))
    api=object.__new__(kw.KisAPI)
    api.env=env
    api.CANO="12345678"
    api.ACNT_PRDT_CD="01"
    api._safe_attempts=5
    api._safe_max_seconds=100.0
    api._safe_backoff_base=1.0
    api._safe_backoff_cap=5.0
    api._rate_limit_safe_enabled=lambda:False
    api._wait_for_http_gap=lambda *a,**k:None
    api._wait_before_data_request=lambda *a,**k:None
    api._headers=lambda *a:{}
    api._reset_session=lambda:None
    api.session=SimpleNamespace(request=MagicMock(return_value=response(DENIED)))
    return api,cooldowns

def test_practice_bound_persistent_quota_error(monkeypatch):
    api,cooldowns=make_api(monkeypatch)
    with pytest.raises(kw.KisBalanceUnavailable,match="EGW002"):
        api.inquire_balance_all()
    assert api.session.request.call_count==6
    assert len(cooldowns)==6

def test_recover_on_fifth_request_same_cursor(monkeypatch):
    api,cooldowns=make_api(monkeypatch)
    api.session.request.side_effect=[response(DENIED)]*4+[response(GOOD)]
    result=api.inquire_balance_all()
    assert result["output1"]==GOOD["output1"]
    assert result["output2"]==GOOD["output2"]
    assert api.session.request.call_count==5
    assert len(cooldowns)==4
    assert {(c.kwargs["params"]["CTX_AREA_FK100"],c.kwargs["params"]["CTX_AREA_NK100"]) for c in api.session.request.call_args_list}=={("","")}

def test_later_page_retries_dont_duplicate_holdings(monkeypatch):
    api,_=make_api(monkeypatch)
    first=dict(GOOD,ctx_area_fk100="abc",ctx_area_nk100="xyz")
    second={"rt_cd":"0","output1":[{"pdno":"000002","hldg_qty":"7"}],"output2":{"ord_psbl_cash":"0"}}
    api.session.request.side_effect=[response(first),response(DENIED),response(DENIED),response(second)]
    result=api.inquire_balance_all()
    assert result["output1"]==first["output1"]+second["output1"]
    assert result["output2"]==first["output2"]
    assert [c.kwargs["params"]["CTX_AREA_FK100"] for c in api.session.request.call_args_list]==["","abc","abc","abc"]

@pytest.mark.parametrize("env,flag",[("practice","0"),("real","1")])
def test_rollback_and_real_legacy_policy(monkeypatch,env,flag):
    api,_=make_api(monkeypatch,env)
    monkeypatch.setenv("KR_BALANCE_BOUNDED_PAGE_RETRY",flag)
    with pytest.raises(kw.KisBalanceUnavailable):
        api.inquire_balance_all()
    assert api.session.request.call_count==15

def test_deadline_exhaustion_does_not_return_partial_balance(monkeypatch):
    api,_=make_api(monkeypatch)
    first=dict(GOOD,ctx_area_fk100="abc",ctx_area_nk100="xyz")
    api.session.request.side_effect=lambda *args, **kwargs: response(first if api.session.request.call_count==1 else DENIED)
    monkeypatch.setattr(kw,"_kr_sleep_with_budget",lambda *a,**k:False)
    with pytest.raises(kw.KisBalanceUnavailable,match="DEADLINE"):
        api.inquire_balance_all()
    assert api.session.request.call_count==3

# F: exercise actual breaker state instead of replacing _breaker_check with
# a constant False, as the #468 HTTP-cap fixture deliberately does.
def make_circuit_api(monkeypatch, env="practice"):
    originals = {name: getattr(kw, name) for name in (
        "_breaker_check", "_breaker_record_temp_failure", "_breaker_record_success")}
    api, cooldowns = make_api(monkeypatch, env)
    for name, original in originals.items():
        monkeypatch.setattr(kw, name, original)
    monkeypatch.setenv("KR_KIS_DATA_BREAKER_ENABLED", "1")
    monkeypatch.setenv("KIS_BREAKER_THRESHOLD_BALANCE", "2")
    monkeypatch.delenv("KR_BALANCE_CIRCUIT_FAST_FAIL", raising=False)
    monkeypatch.setattr(kw, "_KIS_BREAKER_STATE", {"endpoints": {}})
    monkeypatch.setattr(kw, "_KIS_BREAKER_STATS", {"policy_count":0,"open_count":0,"blocked_count":0})
    monkeypatch.setattr(kw, "_KIS_BREAKER_OPEN_SEC", 60)
    gate = MagicMock(return_value=0.0)
    sleep = MagicMock(return_value=True)
    monkeypatch.setattr(kw, "get_kis_gate", lambda: SimpleNamespace(
        acquire=gate, set_global_cooldown=lambda *a, **k:cooldowns.append((a,k))))
    monkeypatch.setattr(kw, "_kr_sleep_with_budget", sleep)
    api._wait_for_http_gap = MagicMock()
    api._wait_before_data_request = MagicMock()
    key = kw._breaker_key("GET", f"{kw.API_BASE_URL}/uapi/domestic-stock/v1/trading/inquire-balance")
    return api, key, gate, sleep

def open_balance_circuit(key):
    kw._KIS_BREAKER_STATE["endpoints"][key] = {
        "failures":[kw.time.time()-1,kw.time.time()],
        "open_until":kw.time.time()+60}

def test_open_circuit_avoids_all_admissions_and_retries(monkeypatch):
    api,key,gate,sleep=make_circuit_api(monkeypatch)
    open_balance_circuit(key)
    with pytest.raises(kw.KisBalanceUnavailable,match="CIRCUIT_OPEN|FAST_FAIL"):
        api.inquire_balance_all()
    assert api.session.request.call_count==0
    assert gate.call_count==0
    assert api._wait_for_http_gap.call_count==0
    assert api._wait_before_data_request.call_count==0
    assert sleep.call_count==0

def test_real_circuit_opens_during_native_retries(monkeypatch):
    api,key,gate,sleep=make_circuit_api(monkeypatch)
    with pytest.raises(kw.KisBalanceUnavailable,match="CIRCUIT_OPEN|FAST_FAIL"):
        api.inquire_balance_all()
    assert api.session.request.call_count==2
    assert gate.call_count==1
    assert sleep.call_count==0
    until=kw._KIS_BREAKER_STATE["endpoints"][key]["open_until"]
    with pytest.raises(kw.KisBalanceUnavailable,match="CIRCUIT_OPEN|FAST_FAIL"):
        api.inquire_balance_all()
    assert gate.call_count==1
    assert api.session.request.call_count==2
    assert kw._KIS_BREAKER_STATE["endpoints"][key]["open_until"]==until

def test_expired_circuit_recovers_using_fresh_native_balance(monkeypatch):
    api,key,gate,sleep=make_circuit_api(monkeypatch)
    open_balance_circuit(key)
    kw._KIS_BREAKER_STATE["endpoints"][key]["open_until"]=kw.time.time()-1
    api.session.request.return_value=response(GOOD)
    assert api.inquire_balance_all()["output1"]==GOOD["output1"]
    assert api.session.request.call_count==1
    assert gate.call_count==1
    assert "open_until" not in kw._KIS_BREAKER_STATE["endpoints"][key]
    assert kw._KIS_BREAKER_STATE["endpoints"][key]["failures"]==[]

@pytest.mark.parametrize("env,flag",[("practice","0"),("real","1")])
def test_circuit_fast_fail_rollback_and_real_are_legacy(monkeypatch,env,flag):
    api,key,gate,sleep=make_circuit_api(monkeypatch,env)
    monkeypatch.setenv("KR_BALANCE_CIRCUIT_FAST_FAIL",flag)
    open_balance_circuit(key)
    with pytest.raises(kw.KisBalanceUnavailable,match="FAST_FAIL"):
        api.inquire_balance_all()
    assert api.session.request.call_count==0
    assert gate.call_count==3
    assert sleep.call_count==2

def test_circuit_open_on_continuation_discards_partial_balance(monkeypatch):
    api,key,gate,sleep=make_circuit_api(monkeypatch)
    api.session.request.return_value=response(dict(GOOD,ctx_area_fk100="next",ctx_area_nk100="next"))
    calls=[]
    def headers(*a):
        calls.append(1)
        if len(calls)>1:
            open_balance_circuit(key)
        return {}
    api._headers=headers
    with pytest.raises(kw.KisBalanceUnavailable,match="CIRCUIT_OPEN|FAST_FAIL"):
        api.inquire_balance_all()
    assert api.session.request.call_count==1
    assert gate.call_count==1
    assert sleep.call_count==0
