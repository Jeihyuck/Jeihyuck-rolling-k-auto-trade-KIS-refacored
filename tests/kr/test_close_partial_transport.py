from types import SimpleNamespace
import time

import pytest
import trader.kis_wrapper as kw
from trader.kr import kis_shared_http_budget as budget


@pytest.mark.parametrize("case", ["ok", "no-budget", "denied", "no-token", "unauthorized"])
def test_optional_close_exact_ccld_does_not_bypass_budget_or_refresh(monkeypatch, case):
    monkeypatch.setattr(kw, "kis_http_enabled", lambda: True)
    monkeypatch.setattr(kw, "_pick_tr", lambda *args: ["fixture", "fallback"])
    monkeypatch.setattr(budget, "enabled", lambda env: case != "no-budget")
    attempts = []
    grants = []

    def acquire(**kwargs):
        grants.append(kwargs)
        return case != "denied", "STATE_OR_CONFIG_UNAVAILABLE", None

    def request(method, url, **kwargs):
        attempts.append(kwargs)
        return SimpleNamespace(status_code=401 if case == "unauthorized" else 200,
                               headers={}, json=lambda: {"rt_cd": "0", "output1": []})

    def forbid(*a, **k):
        pytest.fail("optional proof must not allocate auth or reset the session")

    monkeypatch.setattr(budget, "acquire", acquire)
    kis = object.__new__(kw.KisAPI)
    kis.env = "practice"
    kis.CANO = "synthetic"
    kis.ACNT_PRDT_CD = "00"
    kis.session = SimpleNamespace(request=request)
    kis._token_cache = {"token": None if case == "no-token" else "fixture",
                        "expires_at": time.time() + 600}
    kis.get_valid_token = kis.refresh_token = kis._reset_session = forbid
    data = kis.inquire_daily_ccld(start_date="20261022", end_date="20261022",
                                 exact_symbol="005930", exact_order_no="0000000042",
                                 require_shared_budget=True)
    assert (data["rt_cd"] == "0") is (case == "ok")
    assert len(attempts) == int(case in {"ok", "unauthorized"})
    assert all(g["observer"] and not g["priority"] and g["max_wait_sec"] <= .5 for g in grants)
    if attempts:
        assert attempts[0]["timeout"] == (1.0, 2.0)
        assert attempts[0]["params"]["ODNO"] == "0000000042"
