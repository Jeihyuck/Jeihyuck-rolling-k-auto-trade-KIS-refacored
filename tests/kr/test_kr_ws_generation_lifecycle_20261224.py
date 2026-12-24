"""Native fake broker lifecycle; no KIS, network or DB."""
import asyncio
import json
import logging
import pytest

from trader.marketdata import kis_ws_price as price
from trader.marketdata import kr_ws_shared


def _trade(symbol="005930"):
    fields = [symbol, "090001", "70100", "2", "100", "0.14", "70000", "69900", "70200", "69800", "70200", "70100"]
    fields.extend(["0"] * (46 - len(fields)))
    fields[13] = "1234"
    fields[33] = "20261224"
    return "0|H0STCNT0|1|" + "^".join(fields)


def _ack(symbol="005930", body=None):
    return json.dumps({"header": {"tr_id": "H0STCNT0", "tr_key": symbol},
                       "body": {"rt_cd": "0"} if body is None else body})


def _service(monkeypatch):
    service = price.KisWebSocketPriceService()
    monkeypatch.setattr(service, "network_allowed", lambda m: True)
    monkeypatch.setattr(service, "_ensure_started", lambda: None)
    monkeypatch.setattr(service, "_acquire_owner_lock", lambda: object())
    monkeypatch.setattr(service, "_release_owner_lock", lambda _: None)
    monkeypatch.setattr(service, "_approval_key", lambda: "FAKE")
    monkeypatch.setattr(kr_ws_shared, "enabled", lambda: False)
    monkeypatch.setenv("KIS_WS_SUBSCRIBE_INTERVAL_SEC", "0")
    service.subscribe_kr("005930")
    return service


class _FakeSocket:
    def __init__(self, service, *, cancel=False):
        self.service = service
        self.cancel = cancel
        self.msgs = [_ack(), _trade()]
        self.quotes = []
        self.requests = []
    async def __aenter__(self):
        return self
    async def __aexit__(self, *args):
        return False
    async def send(self, value):
        self.requests.append(json.loads(value)["body"]["input"]["tr_key"])
    async def recv(self):
        if self.msgs:
            return self.msgs.pop(0)
        self.quotes.append(self.service.get_fresh_quote("KR", "005930", max_age_sec=5))
        self.service._stop.set()
        if self.cancel:
            raise asyncio.CancelledError()
        raise asyncio.TimeoutError()


@pytest.mark.parametrize("cancel", [False, True])
def test_generation_cleanup_on_graceful_stop_and_cancel(monkeypatch, cancel):
    import websockets
    svc = _service(monkeypatch)
    sock = _FakeSocket(svc, cancel=cancel)
    monkeypatch.setattr(websockets, "connect", lambda *a, **kw: sock)
    if cancel:
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(svc._run_forever())
    else:
        asyncio.run(svc._run_forever())
    assert sock.quotes[0]["last"] == 70100
    assert svc.get_fresh_quote("KR", "005930", max_age_sec=5) is None
    assert not svc.stats()["connected"]
    assert svc.stats()["quotes"] == svc.stats()["broker_subscription_acks"] == 0


def test_kr_generation_request_ack_first_trade_and_read_are_correlated(monkeypatch, caplog):
    import websockets
    svc = _service(monkeypatch)
    sock = _FakeSocket(svc)
    monkeypatch.setattr(websockets, "connect", lambda *a, **kw: sock)
    with caplog.at_level(logging.INFO):
        asyncio.run(svc._run_forever())
    q = sock.quotes[0]
    gen = q["ws_collector_generation"]
    assert gen
    events = [r.getMessage() for r in caplog.records]
    for stage in ("REQUEST", "ACK", "FIRST_TRADE", "LOOKUP"):
        assert any(f"[KR_WS_LIFECYCLE][{stage}]" in e and f"generation={gen}" in e
                   and "symbol=005930" in e for e in events), events


def test_missing_ack_status_is_not_broker_confirmation(monkeypatch):
    svc = _service(monkeypatch)
    asyncio.run(svc._handle_message(None, _ack(body={})))
    assert svc.stats()["broker_subscription_acks"] == 0


def test_reconnect_does_not_serve_old_generation_and_labels_new_trade(monkeypatch):
    import websockets
    svc = _service(monkeypatch)
    connections = []

    class TwoGenerations(_FakeSocket):
        async def __aenter__(self):
            # Native connection setup, before a new trade is received.
            assert self.service.get_fresh_quote("KR", "005930", max_age_sec=5) is None
            return self
        async def recv(self):
            if self.msgs:
                return self.msgs.pop(0)
            self.quotes.append(self.service.get_fresh_quote("KR", "005930", max_age_sec=5))
            if len(connections) == 1:
                raise RuntimeError("fake disconnect")
            self.service._stop.set()
            raise asyncio.TimeoutError()

    def connect(*a, **kw):
        sock = TwoGenerations(svc)
        connections.append(sock)
        return sock

    monkeypatch.setattr(websockets, "connect", connect)
    asyncio.run(svc._run_forever())
    assert len(connections) == 2
    first, second = [s.quotes[0]["ws_collector_generation"] for s in connections]
    assert first != second
    assert svc.get_fresh_quote("KR", "005930", max_age_sec=5) is None
    assert svc.stats()["reconnects"] == 1


def test_us_missing_ack_status_retains_legacy_behavior(monkeypatch):
    svc = _service(monkeypatch)
    payload = json.dumps({"header": {"tr_id": svc.US_TR_ID, "tr_key": "DNASAAPL"}, "body": {}})
    asyncio.run(svc._handle_message(None, payload))
    assert (svc.US_TR_ID, "DNASAAPL") in svc._broker_subscriptions_acked


@pytest.mark.parametrize("cancel", [False, True])
def test_us_native_price_and_ack_intact_while_connected_and_invalidated_on_exit(monkeypatch, cancel):
    import websockets
    svc = _service(monkeypatch)
    svc._desired.clear()
    svc.subscribe_us("AAPL", "NASDAQ")
    sock = _FakeSocket(svc, cancel=cancel)
    fields = [
        "DNASAAPL", "4", "20261224", "20261224", "101500", "20261224", "231500",
        "200.0", "205.0", "198.0", "203.5", "2", "1.0", "0.5", "203.4", "203.6",
    ]
    # US retains the previous missing-status ACK convention.
    sock.msgs = [
        json.dumps({"header": {"tr_id": svc.US_TR_ID, "tr_key": "DNASAAPL"}, "body": {}}),
        "0|" + svc.US_TR_ID + "|1|" + "^".join(fields),
    ]
    original_recv = sock.recv
    async def recv():
        if sock.msgs:
            return await original_recv()
        quote = svc.get_fresh_quote("US", "AAPL", max_age_sec=5)
        assert quote["last"] == 203.5 and quote["bid"] == 203.4 and quote["ask"] == 203.6
        assert "ws_collector_generation" not in quote  # KR diagnostics only
        assert svc.stats()["broker_subscription_acks"] == 1
        svc._stop.set()
        if cancel:
            raise asyncio.CancelledError()
        raise asyncio.TimeoutError()
    sock.recv = recv
    monkeypatch.setattr(websockets, "connect", lambda *a, **kw: sock)
    if cancel:
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(svc._run_forever())
    else:
        asyncio.run(svc._run_forever())
    assert svc.get_fresh_quote("US", "AAPL", max_age_sec=5) is None
    assert svc.stats()["broker_subscription_acks"] == 0
