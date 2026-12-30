"""No native broker calls: exact balance attempt accounting and recovery lease."""
from threading import Event, Thread
from unittest.mock import MagicMock
import pytest
from trader import kis_wrapper as kw
from test_kr_balance_retry_bound import make_circuit_api, response, DENIED, GOOD, open_balance_circuit


def test_local_pre_request_deadline_never_counts_as_native_failure(monkeypatch):
    api,key,gate,sleep=make_circuit_api(monkeypatch)
    def local_timeout(*a,**k):
        raise kw.KisTemporaryError("KR_TICK_DEADLINE_EXHAUSTED_BEFORE_KIS_REQUEST")
    monkeypatch.setattr(kw,"_kr_bounded_timeout",local_timeout)
    with pytest.raises(kw.KisBalanceUnavailable):
        api.inquire_balance_all()
    assert api.session.request.call_count==0
    assert not kw._KIS_BREAKER_STATE["endpoints"].get(key,{}).get("failures")
    assert not kw._KIS_BREAKER_STATE["endpoints"].get(key,{}).get("open_until")


def test_single_http_200_quota_rejection_counts_once(monkeypatch):
    api,key,gate,sleep=make_circuit_api(monkeypatch)
    monkeypatch.setenv("KIS_DATA_RETRY_MAX","1")
    # One outer page attempt too: one actual native rejection cannot alone
    # spend the ordinary two-failure circuit threshold.
    with pytest.raises(kw.KisBalanceUnavailable):
        api.inquire_balance_all(max_empty_retry=0)
    assert api.session.request.call_count==1
    state=kw._KIS_BREAKER_STATE["endpoints"][key]
    assert len(state["failures"])==1
    assert not state.get("open_until")


def test_three_circuit_skips_do_not_request_headers_or_extend(monkeypatch,caplog):
    api,key,gate,sleep=make_circuit_api(monkeypatch)
    clock=[100.]
    monkeypatch.setattr(kw.time,"time",lambda:clock[0])
    open_balance_circuit(key)
    api._headers=MagicMock(return_value={})
    original=dict(kw._KIS_BREAKER_STATE["endpoints"][key])
    for t in (101.,110.,130.):
        clock[0]=t
        with pytest.raises(kw.KisBalanceCircuitOpen):
            api.inquire_balance_all()
    assert api._headers.call_count==0
    assert api.session.request.call_count==0
    assert gate.call_count==0
    assert kw._KIS_BREAKER_STATE["endpoints"][key]==original
    clock[0]=160.
    api.session.request.return_value=response(GOOD)
    assert api.inquire_balance_all()["output1"]==GOOD["output1"]
    assert api.session.request.call_count==1
    assert kw._KIS_BREAKER_STATE["endpoints"][key]["failures"]==[]
    assert "native_request=0" in caplog.text


def test_recovery_single_full_probe_per_account_while_active(monkeypatch):
    api,key,gate,sleep=make_circuit_api(monkeypatch)
    other=object.__new__(kw.KisAPI)
    other.__dict__.update(api.__dict__)
    other.session=type(api.session)(request=MagicMock(return_value=response(GOOD)))
    begun=Event(); release=Event(); results=[]
    def read(*args,**kwargs):
        begun.set()
        assert release.wait(2)
        return response(GOOD)
    api.session.request.side_effect=read
    def run():
        try:
            results.append(api.inquire_balance_all())
        except Exception as exc:
            results.append(exc)
    t=Thread(target=run);t.start()
    assert begun.wait(2)
    try:
        with pytest.raises(kw.KisBalanceUnavailable,match="INFLIGHT"):
            other.inquire_balance_all()
        assert other.session.request.call_count==0
    finally:
        release.set();t.join(2)
    assert not t.is_alive()
    assert results[0]["output1"]==GOOD["output1"]
    assert api.session.request.call_count==1
    # No shared cached balance/authority. The next explicit complete probe
    # can run after the lease is released.
    assert other.inquire_balance_all()["output1"]==GOOD["output1"]
    assert other.session.request.call_count==1


@pytest.mark.parametrize("malformed",[
    {"rt_cd":"0","output2":{"ord_psbl_cash":"100"}},
    {"output1":[],"output2":{"ord_psbl_cash":"100"}},
    {"rt_cd":"0","output1":[{"pdno":"000001","hldg_qty":"1"}],"output2":{}},
    {"rt_cd":"0","output1":[],"output2":[{"ord_psbl_cash":"100"}],"ctx_area_fk100":"MORE"},
])
def test_incomplete_close_snapshot_does_not_clear_failure_or_prove_empty(monkeypatch,malformed):
    api,key,gate,sleep=make_circuit_api(monkeypatch)
    kw._KIS_BREAKER_STATE["endpoints"][key]={"failures":[kw.time.time()-1]}
    api.session.request.return_value=response(malformed)
    with pytest.raises(kw.KisBalanceUnavailable):
        api.inquire_balance_all(max_empty_retry=0)
    assert len(kw._KIS_BREAKER_STATE["endpoints"][key]["failures"])==1
    assert api.session.request.call_count==1

def test_full_page_book_only_success_reset(monkeypatch):
    api,key,gate,sleep=make_circuit_api(monkeypatch)
    kw._KIS_BREAKER_STATE["endpoints"][key]={"failures":[kw.time.time()-1]}
    first=dict(GOOD,ctx_area_fk100="next",ctx_area_nk100="next")
    last={"rt_cd":"0","output1":[{"pdno":"000002","hldg_qty":"7"}]}
    def read(*a,**k):
        assert len(kw._KIS_BREAKER_STATE["endpoints"][key]["failures"])==1
        return response(first if api.session.request.call_count==1 else last)
    api.session.request.side_effect=read
    full=api.inquire_balance_all()
    assert api.session.request.call_count==2
    assert len(full["output1"])==2
    assert kw._KIS_BREAKER_STATE["endpoints"][key]["failures"]==[]


def test_after_failed_fresh_probe_cached_balance_is_not_reused(monkeypatch):
    api,key,gate,sleep=make_circuit_api(monkeypatch)
    api._balance_cache=GOOD
    api._balance_cache_at=kw.now_kst()
    api._kr_stage_deadline=None
    open_balance_circuit(key)
    with pytest.raises(kw.KisBalanceUnavailable):
        api.get_balance_cached(force=True)
    assert api._balance_cache is None and api._balance_cache_at is None
    assert api.session.request.call_count==0
    # Next read must not promote the discarded cache to verified native evidence.
    kw._KIS_BREAKER_STATE["endpoints"][key]["open_until"]=kw.time.time()-1
    api.session.request.return_value=response(GOOD)
    snap,source=api.get_balance_cached(force=False,return_source=True)
    assert source=="api"
    assert snap["output1"]==GOOD["output1"]
    assert api.session.request.call_count==1


def test_order_invalidation_during_probe_cannot_republish_stale_cache(monkeypatch):
    api,key,gate,sleep=make_circuit_api(monkeypatch)
    api._balance_cache=None;api._balance_cache_at=None
    api._kr_stage_deadline=None
    def order_before_response(*a,**k):
        api.invalidate_balance_cache(reason="synthetic_fill")
        return response(GOOD)
    api.session.request.side_effect=order_before_response
    with pytest.raises(kw.KisBalanceUnavailable,match="INVALIDATED"):
        api.get_balance_cached(force=True)
    assert api._balance_cache is None and api._balance_cache_at is None
    assert api.session.request.call_count==1
    api.session.request.side_effect=None
    api.session.request.return_value=response(GOOD)
    snap,source=api.get_balance_cached(force=False,return_source=True)
    assert source=="api" and snap["output1"]==GOOD["output1"]
    assert api.session.request.call_count==2


def test_missing_account_fixture_preserves_pagination_failure_guard(monkeypatch):
    api,key,gate,sleep=make_circuit_api(monkeypatch)
    # A fixture or partially constructed adapter can lack account metadata.
    # Lease must not replace the previously precise pagination failure.
    del api.CANO;del api.ACNT_PRDT_CD
    api._inquire_balance_page=MagicMock(return_value=dict(
        GOOD,ctx_area_fk100="next",ctx_area_nk100="next"))
    with pytest.raises(kw.KisBalanceUnavailable,match="PAGINATION_STALLED"):
        api.inquire_balance_all(max_pages=5)
    with pytest.raises(kw.KisBalanceUnavailable,match="PAGINATION_INCOMPLETE"):
        api.inquire_balance_all(max_pages=1)
