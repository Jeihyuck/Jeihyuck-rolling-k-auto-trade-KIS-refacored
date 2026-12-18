"""KR PB1: do not reevaluate a proven rate-limit reject using a last-only quote."""
import time
import pytest
from tests.kr.test_kr_us_profit_active_router_20261111 import FakeBalance, FakeKis, setup_contract, router

@pytest.mark.parametrize(("retired_code", "receipt_delta", "price_shape", "blocked"), [
    ("EGW00201", 0, "last", True),
    ("EGW00201", -9, "native", True),
    ("EGW00201", 0, "wrong_symbol", True),
    ("EGW00201", 0, "below", True),
    ("EGW00201", 0, "native", False),
    ("40570000", 0, "last", False),
    ("older_EGW00201", 0, "last", False),
])
def test_rate_limit_requires_executable_quote(monkeypatch, retired_code, receipt_delta, price_shape, blocked):
    pos = setup_contract(monkeypatch)
    latest = "reject-new"
    attempts = [{"client_order_key": "old", "msg_cd": "EGW00201"},
                {"client_order_key": latest, "msg_cd": retired_code.removeprefix("older_") if not retired_code.startswith("older_") else "40570000"}]
    monkeypatch.setattr(router, "load_frozen_stage_states", lambda **kw: {
        "TP1": {"status": "FILLED", "broker_fill_proven": True},
        "TP2": {"status": "FILLED", "broker_fill_proven": True},
        "TP3": {"status": "NOT_TRIGGERED", "broker_rejection_proven": True,
                "rejected_client_order_key": latest, "explicit_rejected_attempts": attempts},
    })
    q = {"last": 109.0}
    if price_shape != "last":
        q.update(source="KIS_WEBSOCKET", source_identity="KIS_WS_PARSED_SYMBOL", market="KR",
                 symbol="005930" if price_shape != "wrong_symbol" else "000660",
                 received_at=time.time()+receipt_delta, bid=107.0 if price_shape=="below" else 109.0, ask=110.0)
    out = router.evaluate_active_kr_tp(
        position=pos, engine=object(), kis=FakeKis(quote=q), env="practice",
        code="005930", balance_snapshot=FakeBalance(),
    )
    expected = "HOLD" if price_shape == "below" else "BLOCK" if blocked else "ACTIVE_TP"
    assert out["action"] == expected, out
    if expected == "BLOCK":
        assert out["reason"] == "KR_TP_RETRY_EXECUTABLE_BID_UNVERIFIED"
    if expected == "ACTIVE_TP":
        assert out["stage"] == "TP3" and out["qty"] == 20
