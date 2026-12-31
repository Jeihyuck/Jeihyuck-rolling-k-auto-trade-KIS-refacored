from datetime import datetime
from zoneinfo import ZoneInfo

from trader.pb1_engine import normalize_kr_order_price
from trader import kis_wrapper
import trader.config as trader_config


KST = ZoneInfo("Asia/Seoul")
# Ordinary, known regular-session fixture; never derive from the CI host's
# wall clock. The actual year-end guard must remain active.
REGULAR_ORDER_TIME = datetime(2026, 7, 7, 10, 0, tzinfo=KST)
YEAR_END_HOLIDAY = datetime(2026, 12, 31, 10, 0, tzinfo=KST)


def test_buy_price_181905_rounds_up_to_182000():
    normalized, tick = normalize_kr_order_price(181_905, side="BUY")
    assert tick == 500
    assert normalized == 182_000
    assert normalized % tick == 0


def test_sell_price_181905_rounds_down_to_181500():
    normalized, tick = normalize_kr_order_price(181_905, side="SELL")
    assert tick == 500
    assert normalized == 181_500
    assert normalized % tick == 0


def test_buy_stock_limit_payload_never_sends_181905(monkeypatch):
    # CI globally sets NO_TRADE=1. This test's _safe_request is a pure
    # in-process stub, not a network/broker call; explicitly exercise the
    # final mocked payload serialization rather than the NO_TRADE sentinel.
    monkeypatch.setenv("NO_TRADE", "0")
    monkeypatch.setattr(kis_wrapper, "now_kst", lambda: REGULAR_ORDER_TIME)
    sent = {}
    http_calls = []

    class Gate:
        allow_live_gate = True
        force_block_live = False
        reason = "ok"
        window = "day"
        now_kst = REGULAR_ORDER_TIME

    class Resp:
        status_code = 200
        text = '{"rt_cd":"0"}'
        def json(self):
            return {"rt_cd": "0", "msg_cd": "0", "msg1": "OK", "output": {"ODNO": "1"}}

    client = object.__new__(kis_wrapper.KisAPI)
    client.CANO = "12345678"
    client.ACNT_PRDT_CD = "01"
    client.env = "practice"
    client._recent_sells_lock = None

    monkeypatch.setattr(trader_config, "get_live_gate_status_fresh", lambda reason: Gate())
    monkeypatch.setattr(kis_wrapper, "_assert_orders_allowed", lambda source: None)
    monkeypatch.setattr(kis_wrapper, "_order_block_reason", lambda now: None)
    monkeypatch.setattr(client, "_create_hashkey", lambda body: "hash")
    monkeypatch.setattr(client, "_headers", lambda tr_id, hk: {})
    monkeypatch.setattr(client, "_wait_before_order_submit", lambda: None)
    monkeypatch.setattr(kis_wrapper, "_pick_tr", lambda env, kind: ["TTTC0802U"])
    monkeypatch.setattr(kis_wrapper, "append_fill", lambda **kwargs: None)

    def fake_safe_request(method, url, **kwargs):
        assert method == "POST"
        http_calls.append(method)
        body = kis_wrapper.json.loads(kwargs["data"].decode("utf-8"))
        sent.update(body)
        return Resp()

    monkeypatch.setattr(client, "_safe_request", fake_safe_request)

    resp = client.buy_stock_limit("033780", 1, 181_905)

    assert resp["rt_cd"] == "0"
    assert int(sent["ORD_UNPR"]) == 182_000
    assert int(sent["ORD_UNPR"]) != 181_905
    assert isinstance(int(sent["ORD_UNPR"]), int)
    assert int(sent["ORD_UNPR"]) % 500 == 0

    # Keep the real year-end practice guard (not mocked): no native request
    # is permitted, even with the same permissive fake live gate.
    monkeypatch.setattr(kis_wrapper, "now_kst", lambda: YEAR_END_HOLIDAY)
    before = sent.copy()
    blocked = client.buy_stock_limit("033780", 1, 181_905)
    assert blocked["rt_cd"] == "1"
    assert blocked["msg_cd"] == "ORDER_BLOCK"
    assert blocked["msg1"] == "KRX_YEAR_END_NO_REGULAR_SESSION"
    assert sent == before
    assert http_calls == ["POST"]


def test_kis_tick_size_error_is_permanent_not_temporary():
    body = {"rt_cd": "1", "msg_cd": "40030000", "msg1": "호가단위 오류"}
    assert kis_wrapper._is_kis_tick_size_error_body(body)


def test_engine_and_kis_wrapper_share_same_kr_price_rules():
    import trader.core_utils as core_utils
    from trader import kis_wrapper

    cases = [
        999,
        1000,
        1001,
        4999,
        5000,
        9999,
        10000,
        10001,
        49999,
        50000,
        50001,
        99999,
        100000,
        181905,
        499999,
        500000,
        500001,
    ]

    for price in cases:
        assert core_utils._krx_tick(price) == kis_wrapper._krx_tick_for_order(price)
        assert core_utils._round_to_tick(price, mode="up") == kis_wrapper._normalize_kr_order_price(price, side="BUY")[0]
        assert core_utils._round_to_tick(price, mode="down") == kis_wrapper._normalize_kr_order_price(price, side="SELL")[0]


def test_shared_kr_price_utils_181905_buy_sell():
    from trader.kr_price_utils import krx_tick, normalize_kr_order_price, round_to_tick

    assert krx_tick(181905) == 500

    buy_px, buy_tick = normalize_kr_order_price(181905, side="BUY")
    assert buy_tick == 500
    assert buy_px == 182000
    assert buy_px % buy_tick == 0

    sell_px, sell_tick = normalize_kr_order_price(181905, side="SELL")
    assert sell_tick == 500
    assert sell_px == 181500
    assert sell_px % sell_tick == 0

    assert round_to_tick(181905, mode="up") == 182000
    assert round_to_tick(181905, mode="down") == 181500


def test_kodex_infinite_etf_native_limit_reaches_final_kis_http_payload(monkeypatch):
    """Only 122630 uses ETF tick: KIS ORD_UNPR is 55215, never stock 55300."""
    import json
    from types import SimpleNamespace

    class Response:
        status_code = 200
        def json(self):
            return {"rt_cd": "0", "msg_cd": "0", "msg1": "OK",
                    "output": {"ODNO": "0000010702"}}

    client = object.__new__(kis_wrapper.KisAPI)
    client.CANO = "SYNTHETIC"
    client.ACNT_PRDT_CD = "01"
    client.env = "practice"
    monkeypatch.setenv("NO_TRADE", "0")
    monkeypatch.setattr(kis_wrapper, "now_kst", lambda: REGULAR_ORDER_TIME)
    monkeypatch.setattr(
        trader_config, "get_live_gate_status_fresh",
        lambda **kwargs: SimpleNamespace(
            allow_live_gate=True, force_block_live=False, reason="OK",
        ),
    )
    monkeypatch.setattr(kis_wrapper, "_assert_orders_allowed", lambda *_: None)
    monkeypatch.setattr(kis_wrapper, "_order_block_reason", lambda *_: None)
    monkeypatch.setattr(kis_wrapper, "_pick_tr", lambda *_: ["TTTC0802U"])
    monkeypatch.setattr(client, "_create_hashkey", lambda *_: "SYNTHETIC")
    monkeypatch.setattr(client, "_headers", lambda *_: {})
    monkeypatch.setattr(client, "_wait_before_order_submit", lambda: None)
    monkeypatch.setattr(kis_wrapper, "append_fill", lambda **kwargs: None)
    sent = []

    def mock_http(method, url, **kwargs):
        assert method == "POST"
        body = json.loads(kwargs["data"].decode("utf-8"))
        sent.append((body["PDNO"], body["ORD_QTY"], body["ORD_UNPR"]))
        return Response()

    monkeypatch.setattr(client, "_safe_request", mock_http)

    assert client.buy_stock_limit("122630", 13, 55_215)["rt_cd"] == "0"
    assert client.buy_stock_limit("033780", 13, 55_215)["rt_cd"] == "0"
    assert client.buy_stock_limit("122630", 13, 55_216)["rt_cd"] == "0"
    assert sent == [
        ("122630", "13", "55215"),  # Native KRX ETF price stays intact
        ("033780", "13", "55300"),  # Equity tick unchanged
        ("122630", "13", "55220"),  # Next ETF tick, never skip to 55300
    ]

    # The ETF native tick rule cannot bypass a closed practice session.
    monkeypatch.setattr(kis_wrapper, "now_kst", lambda: YEAR_END_HOLIDAY)
    before = list(sent)
    for code in ("122630", "033780"):
        blocked = client.buy_stock_limit(code, 13, 55_215)
        assert blocked["rt_cd"] == "1"
        assert blocked["msg_cd"] == "ORDER_BLOCK"
        assert blocked["msg1"] == "KRX_YEAR_END_NO_REGULAR_SESSION"
    assert sent == before
