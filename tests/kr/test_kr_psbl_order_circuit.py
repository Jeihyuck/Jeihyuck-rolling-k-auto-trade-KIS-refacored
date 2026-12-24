"""Native practice psbl-order circuit: no retry/limiter while known open."""
from types import SimpleNamespace
from unittest.mock import MagicMock
import pytest
from trader import kis_wrapper as kw
from test_kr_balance_retry_bound import make_circuit_api, open_balance_circuit, response


def psbl_api(monkeypatch, env="practice"):
    api, _, gate, sleep = make_circuit_api(monkeypatch, env)
    key = kw._breaker_key("GET", f"{kw.API_BASE_URL}/uapi/domestic-stock/v1/trading/inquire-psbl-order")
    api._limiter = SimpleNamespace(wait=MagicMock())
    api._headers = MagicMock(return_value={})
    api._set_safe_mode = MagicMock()
    monkeypatch.delenv("KR_PSBL_ORDER_CIRCUIT_FAST_FAIL", raising=False)
    return api, key, gate, sleep


def test_known_open_avoids_headers_gate_retries_and_keeps_safe_mode(monkeypatch):
    api,key,gate,sleep = psbl_api(monkeypatch)
    open_balance_circuit(key)
    with pytest.raises(kw.KisTemporaryError, match="CIRCUIT_OPEN|FAST_FAIL"):
        api._inquire_psbl_order("000001", 100)
    assert api.session.request.call_count == 0
    assert gate.call_count == 0
    assert api._limiter.wait.call_count == 0
    assert api._headers.call_count == 0
    assert sleep.call_count == 0
    assert api._set_safe_mode.call_count == 1
    assert api._set_safe_mode.call_args.kwargs["reason"] == "psbl_order_temp_error"


def test_two_network_errors_open_circuit_no_third_admission(monkeypatch):
    api,key,gate,sleep = psbl_api(monkeypatch)
    api.session.request.side_effect = kw.requests.exceptions.ConnectionError("simulated")
    monkeypatch.setenv("KR_SHARED_HTTP_BUDGET_ENABLED","1")
    from trader.kr import kis_shared_http_budget as shared
    admissions=[]
    def acquire(**kwargs):
        admissions.append(kwargs)
        return (True, "GRANTED", 0.0) if len(admissions) <= 2 else (False,"DEADLINE",0.0)
    monkeypatch.setattr(shared,"acquire",acquire)
    monkeypatch.setattr(shared,"penalize",lambda **kwargs: True)
    with pytest.raises(kw.KisTemporaryError,match="CIRCUIT_OPEN|FAST_FAIL"):
        api._inquire_psbl_order("000001", 100)
    assert api.session.request.call_count == 2
    assert len(admissions) == 2
    assert gate.call_count == 1
    assert sleep.call_count == 1
    assert api._set_safe_mode.call_count == 1
    assert kw._KIS_BREAKER_STATE["endpoints"][key]["open_until"] > kw.time.time()


def test_expired_circuit_allows_fresh_orderable_cash(monkeypatch):
    api,key,gate,_ = psbl_api(monkeypatch)
    open_balance_circuit(key)
    kw._KIS_BREAKER_STATE["endpoints"][key]["open_until"] = kw.time.time()-1
    good={"rt_cd":"0","output":{"ord_psbl_cash":"100"}}
    api.session.request.return_value=response(good)
    assert api._inquire_psbl_order("000001",100)==good
    assert api.session.request.call_count==1
    assert gate.call_count==1
    assert api._set_safe_mode.call_count==0
    assert "open_until" not in kw._KIS_BREAKER_STATE["endpoints"][key]


@pytest.mark.parametrize("env,flag",[("practice","0"),("real","1")])
def test_rollback_and_real_keep_legacy_flow(monkeypatch,env,flag):
    api,key,gate,sleep=psbl_api(monkeypatch,env)
    monkeypatch.setenv("KR_PSBL_ORDER_CIRCUIT_FAST_FAIL",flag)
    open_balance_circuit(key)
    with pytest.raises(kw.KisTemporaryError,match="FAST_FAIL"):
        api._inquire_psbl_order("000001",100)
    assert gate.call_count==3
    assert api._headers.call_count==1
    assert sleep.call_count==2
    assert api.session.request.call_count==0
    assert api._set_safe_mode.call_count==1


def test_native_cash_fail_closed_provenance_and_safe_mode(monkeypatch):
    api,key,gate,_=psbl_api(monkeypatch)
    open_balance_circuit(key)
    api._orderable_cash_cache = None
    api._last_cash = None
    api._orderable_cash_cache_at = None
    api._write_orderable_cash_status = MagicMock()
    api.inquire_balance_all = MagicMock(side_effect=kw.KisBalanceUnavailable("fake balance unavailable"))
    amount, meta=api.get_orderable_cash("000001",100)
    assert amount==0
    assert not meta.get("native_source_verified")
    assert api._set_safe_mode.call_count==1
    assert api._write_orderable_cash_status.call_args.kwargs["cache_stale"] is True
    assert api.session.request.call_count==0


def test_psbl_open_does_not_change_native_balance_circuit_scope(monkeypatch):
    api, key, gate, _ = psbl_api(monkeypatch)
    open_balance_circuit(key)
    until=kw._KIS_BREAKER_STATE["endpoints"][key]["open_until"]
    good={"rt_cd":"0","output1":[{"pdno":"000001","hldg_qty":"5"}],"output2":{"ord_psbl_cash":"100"}}
    api.session.request.return_value=response(good)
    assert api.inquire_balance_all()["output1"]==good["output1"]
    assert gate.call_count==1
    assert kw._KIS_BREAKER_STATE["endpoints"][key]["open_until"]==until
    assert api._set_safe_mode.call_count==0


def test_existing_positive_cash_fallback_stays_unverified(monkeypatch):
    api,key,gate,_=psbl_api(monkeypatch)
    open_balance_circuit(key)
    api._orderable_cash_cache=200
    api._last_cash=200
    api._orderable_cash_cache_at=kw.now_kst()
    api._write_orderable_cash_status=MagicMock()
    amount,meta=api.get_orderable_cash("000001",100)
    assert amount==200
    assert meta["source"]=="psbl_order_cache"
    assert not meta.get("native_source_verified")
    assert api._set_safe_mode.call_count==1
    assert api._write_orderable_cash_status.call_args.kwargs["cache_stale"] is True
    assert api.session.request.call_count==0
