# -*- coding: utf-8 -*-
"""US KIS practice fills contract tests."""

import pytest


def _use_actual_scoped_token_fixture(monkeypatch, tmp_path, client):
    import requests
    from hashlib import sha256
    from trader.us.execution import kis_us_client as mod
    monkeypatch.setattr(mod, "_TOKEN_CACHE", {})
    monkeypatch.setattr(mod, "_token_cache_paths", lambda _env: (tmp_path / "legacy.json", tmp_path / "token.lock"))
    client._app_key=sha256(b"stock-fills-key").hexdigest()
    client._app_secret=sha256(b"stock-fills-secret").hexdigest()
    client._base_url="https://broker.invalid"
    token=sha256(b"stock-fills-token").hexdigest()
    posts=[]
    class TokenResponse:
        def raise_for_status(self):pass
        def json(self):return {"access_token":token}
    def fake_token_post(url,*,json,timeout):
        assert url==client._base_url+mod.TOKEN_PATH
        matched=(json.get("appkey"),json.get("appsecret"))==(client._app_key,client._app_secret)
        assert matched and json.get("grant_type")=="client_credentials"
        posts.append(True);return TokenResponse()
    monkeypatch.setattr(requests,"post",fake_token_post)
    def verify_headers(headers):
        matched=(headers.get("appkey"),headers.get("appsecret"),headers.get("authorization"))==(client._app_key,client._app_secret,"Bearer "+token)
        assert matched
    return posts,verify_headers


def test_get_us_fills_today_uses_official_practice_scope(monkeypatch, tmp_path):
    from trader.us.execution.kis_us_client import KisUSClient

    captured = []

    class FakeResp:
        headers = {}
        def raise_for_status(self):
            return None
        def json(self):
            return {"rt_cd": "0", "output": [{"fill": "data"}]}

    def fake_get(url, headers=None, params=None, timeout=None, **kwargs):
        verify_headers(headers)
        captured.append(dict(params or {}))
        return FakeResp()

    monkeypatch.setattr("requests.get", fake_get)
    client = KisUSClient(env="practice")
    token_posts,verify_headers=_use_actual_scoped_token_fixture(monkeypatch,tmp_path,client)
    result = client.get_us_fills_today("2026-05-05")
    assert token_posts==[True]

    assert result == [{"fill": "data"}]
    assert len(captured) == 1
    params = captured[0]
    assert params["PDNO"] == ""
    assert params["OVRS_EXCG_CD"] == ""
    assert params["ORD_DT"] == ""
    assert params["ORD_STRT_DT"] == "20260505"
    assert params["ORD_END_DT"] == "20260506"  # KST order date can be next day in NY session
    assert params["CCLD_NCCS_DVSN"] == "00"
    assert params["ORD_GNO_BRNO"] == ""
    assert params["ODNO"] == ""


def test_get_us_fills_today_contract_error_is_not_retried_with_invented_schema(monkeypatch, tmp_path):
    from trader.us.execution.kis_us_client import KisUSClient, KisUSClientError

    calls = []

    class FakeResp:
        headers = {}
        def raise_for_status(self):
            return None
        def json(self):
            return {"rt_cd": "1", "msg1": "INPUT_FIELD_NAME", "output": []}

    def fake_get(url, headers=None, params=None, timeout=None, **kwargs):
        verify_headers(headers)
        calls.append(dict(params or {}))
        return FakeResp()

    monkeypatch.setattr("requests.get", fake_get)
    client = KisUSClient(env="practice")
    token_posts,verify_headers=_use_actual_scoped_token_fixture(monkeypatch,tmp_path,client)
    with pytest.raises(KisUSClientError, match="KIS fills contract error"):
        client.get_us_fills_today("2026-05-05")
    assert token_posts==[True]
    assert len(calls) == 1


def test_get_us_fills_today_paginates_with_context(monkeypatch):
    from trader.us.execution.kis_us_client import KisUSClient

    client = KisUSClient(env="practice", offline=False)
    monkeypatch.setattr(client, "_assert_not_offline", lambda *_: None)
    monkeypatch.setattr(client, "_build_headers", lambda *_: {"tr_id": "VTTS3035R"})
    calls = []

    def fake_get(path, headers, params, suppress_final_log=False):
        calls.append((dict(headers), dict(params)))
        if len(calls) == 1:
            return {
                "output": [{"odno": "1"}],
                "ctx_area_nk200": "NK",
                "ctx_area_fk200": "FK",
                "_response_meta": {"tr_cont": "M"},
            }
        return {"output": [{"odno": "2"}], "_response_meta": {"tr_cont": ""}}

    monkeypatch.setattr(client, "_get", fake_get)
    result = client.get_us_fills_today("2026-05-05")
    assert [row["odno"] for row in result] == ["1", "2"]
    assert calls[1][0]["tr_cont"] == "N"
    assert calls[1][1]["CTX_AREA_NK200"] == "NK"
    assert calls[1][1]["CTX_AREA_FK200"] == "FK"


def test_save_fills_sets_fill_idempotency_key_in_memory(monkeypatch):
    import trader.us.db.repos as repos

    monkeypatch.setattr(repos, "_get_engine_or_none", lambda: None)
    repos._MEM_FILLS.clear()
    fills = [{
        "symbol": "AMZN",
        "exchange": "NASDAQ",
        "side": "BUY",
        "qty": 7,
        "price_usd": 261.7450,
        "order_no": "34770",
        "client_order_key": "",
    }]
    inserted = repos.save_fills(fills, trade_date="2026-05-20")
    assert inserted == 1
    assert repos._MEM_FILLS[0]["fill_idempotency_key"] == "2026-05-20|AMZN|BUY|34770||7|261.745"
