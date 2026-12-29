"""Exact KRX 2026 year-end / 2027 delayed-open practice order fence.

Only fake HTTP. Never use an authenticated account or native transport.
Official KRX notice: https://kind.krx.co.kr/external/2026/12/17/000119/20261216003059/99303.htm
"""
from datetime import datetime
from types import SimpleNamespace

import pytest

from trader import kis_wrapper as kw
from trader.kr import kis_shared_http_budget

URL = "https://openapivts.koreainvestment.com:29443/uapi/domestic-stock/v1/trading/order-cash"
QUOTE_URL = URL.replace("/trading/order-cash", "/quotations/inquire-price")


class FakeTransportReached(BaseException):
    """Stop exactly when fake session.request would be invoked."""


def fake_api(monkeypatch, clock, *, advance_at_limiter=None, env="practice"):
    monkeypatch.setenv("STRATEGY_MODE", "LIVE")
    monkeypatch.setenv("KIS_HTTP_ENABLED", "1")
    monkeypatch.setenv("DIAG_KIS_CALLS_ENABLED", "1")
    monkeypatch.setenv("FORCE_HTTP", "1")
    monkeypatch.setenv("KR_PB1_KIS_OBSERVER_BUDGET_ENABLED", "0")
    monkeypatch.setenv("KR_PB1_OBSERVER_ONLY", "0")
    monkeypatch.setenv("KR_KIS_NATIVE_HTTP_AUDIT", "0")
    monkeypatch.delenv("KR_TICK_ORIGIN_MONOTONIC", raising=False)
    monkeypatch.setattr(kw, "now_kst", lambda: clock[0])
    monkeypatch.setattr(kis_shared_http_budget, "enabled", lambda env: False)
    monkeypatch.setattr(kw, "_breaker_check", lambda *a, **k: (False, None))
    failures, admissions, requests_seen = [], [], []
    monkeypatch.setattr(kw, "_breaker_record_temp_failure", lambda *a, **k: failures.append(1))
    monkeypatch.setattr(kw, "_breaker_record_success", lambda *a, **k: None)

    class Gate:
        def acquire(self, **kwargs):
            admissions.append(kwargs)
            if advance_at_limiter is not None:
                clock[0] = advance_at_limiter
            return 0.0

    monkeypatch.setattr(kw, "get_kis_gate", lambda: Gate())

    def request(*a, **k):
        requests_seen.append((a, k))
        raise FakeTransportReached()

    api = SimpleNamespace(
        env=env, CANO="DUMMY", ACNT_PRDT_CD="00",
        _safe_attempts=3, _safe_max_seconds=5,
        _wait_for_http_gap=lambda *a, **k: None,
        _wait_before_data_request=lambda *a, **k: None,
        _rate_limit_safe_enabled=lambda: False,
        session=SimpleNamespace(request=request),
    )
    return api, failures, admissions, requests_seen


@pytest.mark.parametrize("stamp", [
    "2026-12-31T09:05:00+09:00", "2026-12-31T14:00:00+09:00",
    "2027-01-01T10:05:00+09:00", "2027-01-04T09:59:59+09:00",
    "2027-01-04T00:59:59+00:00",
])
def test_known_nonregular_times_never_admit_or_send(monkeypatch, stamp):
    api, fail, admitted, seen = fake_api(monkeypatch, [datetime.fromisoformat(stamp)])
    for body in (b'{"PDNO":"000001"}', b'{"PDNO":"122630","SLL_TYPE":"01"}'):
        with pytest.raises(kw.OrderBlockedError):
            kw.KisAPI._safe_request(api, "POST", URL, headers={}, data=body, timeout=(.01,.01))
    assert not fail and not admitted and not seen


@pytest.mark.parametrize("stamp", ["2026-12-30T09:05:00+09:00", "2027-01-04T10:00:00+09:00",
                                   "2027-01-04T01:00:00+00:00", "2027-01-04T14:00:00+09:00"])
def test_normal_or_delayed_open_removes_only_extra_fence(monkeypatch, stamp):
    api, fail, admitted, seen = fake_api(monkeypatch, [datetime.fromisoformat(stamp)])
    for body in (b'{"PDNO":"000001"}', b'{"PDNO":"122630","SLL_TYPE":"01"}'):
        with pytest.raises(FakeTransportReached):
            kw.KisAPI._safe_request(api, "POST", URL, headers={}, data=body, timeout=(.01,.01))
    assert not fail and len(admitted) == 2 and len(seen) == 2


def test_final_boundary_rechecks_after_limiter(monkeypatch):
    api, fail, admitted, seen = fake_api(monkeypatch,
        [datetime.fromisoformat("2026-12-30T15:19:00+09:00")],
        advance_at_limiter=datetime.fromisoformat("2026-12-31T00:00:00+09:00"))
    with pytest.raises(kw.OrderBlockedError):
        kw.KisAPI._safe_request(api, "POST", URL, headers={}, data=b"{}", timeout=(.01,.01))
    assert not fail and len(admitted) == 1 and not seen


def test_data_read_not_changed(monkeypatch):
    clock = [datetime.fromisoformat("2026-12-31T09:05:00+09:00")]
    api, fail, admitted, seen = fake_api(monkeypatch, clock)
    with pytest.raises(FakeTransportReached):
        kw.KisAPI._safe_request(api, "GET", QUOTE_URL, headers={}, timeout=(.01,.01))
    assert len(seen) == 1 and not fail


def test_other_account_extra_guard_not_applied():
    # Do not execute any live account path, even with fake transport.
    clock=datetime.fromisoformat("2026-12-31T09:05:00+09:00")
    assert kw._practice_krx_year_end_order_block(clock, "real") is None


def test_public_market_and_limit_entries_block_before_hash_or_balance(monkeypatch):
    from trader import config
    clock = datetime.fromisoformat("2027-01-04T09:05:00+09:00")
    monkeypatch.setattr(kw, "now_kst", lambda: clock)
    monkeypatch.setenv("STRATEGY_MODE", "LIVE")
    monkeypatch.setenv("EFFECTIVE_STRATEGY_MODE", "LIVE")
    monkeypatch.setenv("LIVE_TRADING_ENABLED", "1")
    monkeypatch.setenv("NO_TRADE", "0")
    monkeypatch.setenv("PB1_BLOCK_ORDERS", "0")
    monkeypatch.setenv("PB1_DIAG_REHEARSAL", "0")
    monkeypatch.setenv("KR_FILL_EVIDENCE_READER_ONLY", "0")
    monkeypatch.setattr(config, "get_live_gate_status_fresh", lambda **k:
        SimpleNamespace(force_block_live=False,allow_live_gate=True,reason="fixture",
                        window="morning",now_kst=clock))
    monkeypatch.setattr(kw, "_pick_tr", lambda *a: ["FAKE"])
    monkeypatch.setattr(kw, "_normalize_kr_order_price", lambda *a,**k: (10000,10))
    monkeypatch.setattr(kw, "normalize_kr_etf_order_price", lambda *a,**k: (10000,5))
    def forbidden(*args, **kwargs):
        raise FakeTransportReached()
    api = SimpleNamespace(env="practice",CANO="DUMMY",ACNT_PRDT_CD="00",
        _domestic_cash_order_hashkey=forbidden,get_positions=forbidden)
    for is_sell in (False, True):
        result=kw.KisAPI._order_cash(api,{"PDNO":"000001","ORD_QTY":"1"},is_sell=is_sell)
        assert result["msg1"] == "KRX_FIRST_SESSION_DELAYED_OPEN" and result["output"] == {}
    for code in ("000001", "122630"):
        for submit in (kw.KisAPI.buy_stock_limit, kw.KisAPI.sell_stock_limit):
            result=submit(api,code,1,10000)
            assert result["msg1"] == "KRX_FIRST_SESSION_DELAYED_OPEN" and result["output"] == {}
