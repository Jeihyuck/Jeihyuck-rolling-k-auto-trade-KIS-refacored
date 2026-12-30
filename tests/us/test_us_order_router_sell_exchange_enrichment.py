from trader.us.execution.order_router import enrich_sell_exchange


def test_sell_exchange_empty_but_holding_exchange_exists():
    intent = {"symbol": "AAPL", "side": "SELL", "exchange": "", "current_holding": {"exchange": "NASDAQ"}}
    assert enrich_sell_exchange(intent) == "NASDAQ"
    assert intent["exchange"] == "NASDAQ"


def test_kis_raw_nys_normalizes_to_nyse():
    intent = {"symbol": "IBM", "side": "SELL", "exchange": "", "kis_balance_position": {"ovrs_excg_cd": "NYS"}}
    assert enrich_sell_exchange(intent) == "NYSE"
    assert intent["exchange"] == "NYSE"


def test_kis_raw_ams_normalizes_to_amex():
    intent = {"symbol": "ETF", "side": "SELL", "exchange": "", "kis_balance_position": {"ovrs_excg_cd": "AMS"}}
    assert enrich_sell_exchange(intent) == "AMEX"
    assert intent["exchange"] == "AMEX"


def test_kis_raw_nas_and_nasd_normalize_to_nasdaq():
    for raw in ("NAS", "NASD"):
        intent = {"symbol": "AAPL", "side": "SELL", "exchange": "", "kis_balance_position": {"ovrs_excg_cd": raw}}
        assert enrich_sell_exchange(intent) == "NASDAQ"
        assert intent["exchange"] == "NASDAQ"


def test_known_exchange_never_runs_unused_broker_or_registry_fallback(monkeypatch):
    from trader.us.execution import order_router
    from trader.us import symbols

    calls = []
    monkeypatch.setattr(order_router, "_get_broker_position",
                        lambda *a, **kw: calls.append("balance") or {"exchange": "NYSE"})
    monkeypatch.setattr(symbols, "resolve_order_exchange",
                        lambda *_: calls.append("registry") or "NYSE")
    assert enrich_sell_exchange({"symbol": "AAPL", "exchange": "NASD"}, kis_client=object()) == "NASDAQ"
    assert calls == []


def test_missing_exchange_falls_back_to_broker_then_registry_in_original_order(monkeypatch):
    from trader.us.execution import order_router
    from trader.us import symbols

    calls = []
    position = {"exchange": "NYS"}
    monkeypatch.setattr(order_router, "_get_broker_position",
                        lambda *a, **kw: calls.append("balance") or position)
    monkeypatch.setattr(symbols, "resolve_order_exchange",
                        lambda *_: calls.append("registry") or "AMEX")
    assert enrich_sell_exchange({"symbol": "ABC"}, kis_client=object()) == "NYSE"
    assert calls == ["balance"]
    calls.clear()
    position.clear()
    assert enrich_sell_exchange({"symbol": "ABC"}, kis_client=object()) == "AMEX"
    assert calls == ["balance", "registry"]
