"""Native HDFSCNT0 US clock and strict proof; never equate receipt with exchange time."""
from datetime import datetime,timezone
import time
import pytest
from trader.marketdata.us_native_trade_clock import native_us_trade_clock,proven_native_us_collector_quote
from trader.marketdata.kis_ws_price import KisWebSocketPriceService


def native_frame(*,legacy=False,day="20260105",local="093000",kday="20260105",kst="233000"):
    prefix=["DNAS","AAA"] if legacy else ["DNASAAA"]
    fields=prefix+["4",day,day,local,kday,kst,"100","102","98","101",
                  "2","1","0.5","100.9","101.1","10","10","1","100","100","50","50","1","0"]
    assert len(fields)==(26 if legacy else 25)
    return fields


@pytest.mark.parametrize("legacy",[False,True])
def test_actual_parser_preserves_complete_native_clock_not_receipt(legacy):
    fields=native_frame(legacy=legacy)
    parsed=KisWebSocketPriceService.parse_us_trade("^".join(fields))
    assert parsed["symbol"]=="AAA" and parsed["exchange"]=="NASDAQ"
    assert parsed["bid"]==100.9 and parsed["ask"]==101.1 and parsed["last"]==101
    native=parsed["us_native_clock"]
    assert native["native_exchange_epoch"]==datetime(2026,1,5,14,30,tzinfo=timezone.utc).timestamp()
    assert native["native_exchange_time_source"]=="KIS_US_TRADE_LOCAL_KST_CROSSCHECK"
    trailing=KisWebSocketPriceService.parse_us_trade("^".join(fields+[""]))
    assert trailing["us_native_clock"]==native
    truncated=KisWebSocketPriceService.parse_us_trade("^".join(fields[:17 if legacy else 16]))
    assert truncated is None or "us_native_clock" not in truncated
    bad=KisWebSocketPriceService.parse_us_trade("^".join(native_frame(legacy=legacy,kst="233100")))
    assert bad["last"]==101 and "us_native_clock" not in bad


def test_exchange_dst_crosscheck_never_guesses():
    def c(local_day,local_time,kst_day,kst_time):
        return native_us_trade_clock(exchange="NASDAQ",local_day=local_day,local_time=local_time,kst_day=kst_day,kst_time=kst_time)
    assert c("20260309","093000","20260309","223000")["native_exchange_epoch"]==datetime(2026,3,9,13,30,tzinfo=timezone.utc).timestamp()
    first=c("20261101","013000","20261101","143000")
    second=c("20261101","013000","20261101","153000")
    assert second["native_exchange_epoch"]-first["native_exchange_epoch"]==3600
    assert c("20260308","023000","20260308","163000") is None
    assert c("20260230","093000","20260302","233000") is None
    assert c("20260105","bad","20260105","233000") is None
    for exchange in (None,[],{},17):
        assert native_us_trade_clock(exchange=exchange,local_day="20260105",local_time="093000",kst_day="20260105",kst_time="233000") is None


def test_same_locked_generation_read_and_delayed_feed_are_distinct(monkeypatch):
    svc=KisWebSocketPriceService()
    monkeypatch.setattr(svc,"network_allowed",lambda market:True)
    svc._connected.set()
    svc._desired[("US","AAA")]=(svc.US_TR_ID,"DNASAAA")
    svc._connection_generation="connection-one"
    parsed=svc.parse_us_trade("^".join(native_frame()))
    native=parsed["us_native_clock"]["native_exchange_epoch"]
    monkeypatch.setattr("trader.marketdata.kis_ws_price.time.time",lambda:native+1)
    svc.put_quote(**parsed)
    quote,reason=svc.get_us_quote_with_status("AAA","NASDAQ",max_age_sec=5)
    assert reason=="OK" and quote["ws_connection_generation"]=="connection-one"
    assert quote["native_exchange_epoch"]==native and quote["received_at"]==native+1
    wire={**quote,"collector_generation":"collector-one","source":"KIS_WEBSOCKET_COLLECTOR"}
    def proven(q,now=native+1):
        return proven_native_us_collector_quote(q,symbol="AAA",exchange="NASDAQ",
            expected_collector_generation="collector-one",expected_connection_generation="connection-one",now_epoch=now)
    assert proven(wire)
    for changes in (
        {"native_exchange_epoch":native+1},
        {"native_exchange_time_source":"RECEIPT"},
        {"native_local_time":None},
        {"bid":0},{"bid":102},{"ask":None},
        {"collector_generation":"collector-two"},
        {"ws_connection_generation":"connection-two"},
        {"exchange":"NYSE"},{"symbol":"BBB"},{"source_identity":"REQUESTED_ONLY"},
        {"received_at":native+2},
    ):
        assert not proven(dict(wire,**changes))
    assert not proven(wire,native+6)
    # Transport-fresh delayed native event is NOT exchange-fresh.
    monkeypatch.setattr("trader.marketdata.kis_ws_price.time.time",lambda:native+900)
    svc.put_quote(**parsed)
    delayed,reason=svc.get_us_quote_with_status("AAA","NASDAQ",max_age_sec=5)
    assert reason=="OK" and delayed["age_sec"]==0
    assert not proven(dict(delayed,collector_generation="collector-one",source="KIS_WEBSOCKET_COLLECTOR"),native+900)
    svc._invalidate_connection()
    svc._connected.set()
    svc._connection_generation="connection-two"
    assert svc.get_us_quote_with_status("AAA","NASDAQ",max_age_sec=5)[0] is None
    svc.put_quote(**parsed)
    new,reason=svc.get_us_quote_with_status("AAA","NASDAQ",max_age_sec=5)
    assert reason=="OK" and new["ws_connection_generation"]=="connection-two"
    assert not proven(dict(new,collector_generation="collector-one",source="KIS_WEBSOCKET_COLLECTOR"),native+900)


def test_existing_provider_legacy_fallback_receipt_contract_unchanged(monkeypatch):
    from trader.us.data_provider import USDataProvider
    monkeypatch.setenv("US_WS_COLLECTOR_ENABLED","1")
    native=KisWebSocketPriceService.parse_us_trade("^".join(native_frame()))["us_native_clock"]
    recv=time.time()
    quote={**native,"symbol":"AAA","exchange":"NASDAQ","market":"US",
           "source_identity":"KIS_WS_PARSED_SYMBOL","source":"KIS_WEBSOCKET_COLLECTOR",
           "collector_generation":"collector-one","ws_connection_generation":"connection-one",
           "last":101,"bid":100.9,"ask":101.1,"received_at":recv,"age_sec":0,"quality":"fresh"}
    monkeypatch.setattr("trader.marketdata.us_ws_collector.get_quote",lambda *a,**k:quote)
    provider=USDataProvider(offline=False,env="practice")
    monkeypatch.setattr(provider,"_offline",False)  # exercise only mocked collector, never HTTP
    monkeypatch.setattr(provider,"_get_client",lambda:pytest.fail("collector HIT must not fetch REST"))
    data=provider.get_current_price("AAA","NASDAQ")
    assert data["asof_epoch"]==recv  # existing receipt-age contract unchanged
    assert data["native_exchange_epoch"]==native["native_exchange_epoch"]
    assert data["native_quote_symbol"]=="AAA" and data["native_quote_exchange"]=="NASDAQ"
    assert data["ws_connection_generation"]=="connection-one"
    assert not proven_native_us_collector_quote(quote,symbol="AAA",exchange="NASDAQ",
        expected_collector_generation="collector-one",expected_connection_generation="connection-one",now_epoch=recv)
