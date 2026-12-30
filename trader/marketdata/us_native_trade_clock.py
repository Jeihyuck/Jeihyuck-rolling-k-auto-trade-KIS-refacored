"""Strict native US HDFSCNT0 event clock without receipt-time inference."""
from __future__ import annotations
from datetime import datetime, timezone
import math
import time
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

_US_EXCHANGES={"NASDAQ","NYSE","AMEX"}


def native_us_trade_clock(*, exchange, local_day, local_time, kst_day, kst_time):
    """Cross-check the exchange-local and Korean fields from one native frame.

    Both layouts carry local day/time and Korean day/time. For US exchanges
    the local clock is America/New_York; the explicit KST clock chooses the
    correct fall-back fold and rejects nonexistent local times.
    """
    if not isinstance(exchange,str) or exchange not in _US_EXCHANGES:
        return None
    if not all(isinstance(s,str) and s.isascii() and s.isdecimal() and len(s)==n
               for s,n in ((local_day,8),(local_time,6),(kst_day,8),(kst_time,6))):
        return None
    try:
        local=datetime.strptime(local_day+local_time,"%Y%m%d%H%M%S")
        korean=datetime.strptime(kst_day+kst_time,"%Y%m%d%H%M%S").replace(tzinfo=ZoneInfo("Asia/Seoul"))
        utc=korean.astimezone(timezone.utc)
        ny=ZoneInfo("America/New_York")
        # A spring-forward nonexistent local time cannot survive this exact
        # round trip. For a fall-back duplicate, KST uniquely proves UTC.
        if utc.astimezone(ny).replace(tzinfo=None)!=local:
            return None
        if not any(local.replace(tzinfo=ny,fold=fold).astimezone(timezone.utc)==utc
                   for fold in (0,1)):
            return None
        return {"native_exchange_epoch":utc.timestamp(),
                "native_exchange_time_source":"KIS_US_TRADE_LOCAL_KST_CROSSCHECK",
                "native_local_date":local_day,"native_local_time":local_time,
                "native_kst_date":kst_day,"native_kst_time":kst_time}
    except (ValueError,TypeError,OverflowError,OSError,ZoneInfoNotFoundError):
        return None


def proven_native_us_collector_quote(quote, *, symbol, exchange,
        expected_collector_generation, expected_connection_generation,
        now_epoch=None, max_age_sec=5.0):
    """Proof only, no quote acquisition, REST fallback, or order authority."""
    def number(v):
        if isinstance(v,bool):
            return None
        try:
            x=float(v)
            return x if math.isfinite(x) and x>0 else None
        except (TypeError,ValueError,OverflowError):
            return None
    if (not isinstance(quote,dict)
            or not isinstance(symbol,str) or not symbol.strip()
            or not isinstance(exchange,str) or exchange not in _US_EXCHANGES
            or quote.get("market")!="US"
            or quote.get("symbol")!=symbol.strip().upper()
            or quote.get("exchange")!=exchange
            or quote.get("source")!="KIS_WEBSOCKET_COLLECTOR"
            or quote.get("source_identity")!="KIS_WS_PARSED_SYMBOL"
            or str(quote.get("quality") or "").upper() not in {"FRESH","FRESH_CACHE"}
            or quote.get("stale") or quote.get("suspect")):
        return False
    for expected,key in ((expected_collector_generation,"collector_generation"),
                         (expected_connection_generation,"ws_connection_generation")):
        if not isinstance(expected,str) or not expected.strip() or expected.upper()=="UNVERIFIED" or quote.get(key)!=expected:
            return False
    native=native_us_trade_clock(exchange=exchange,
        local_day=quote.get("native_local_date"),local_time=quote.get("native_local_time"),
        kst_day=quote.get("native_kst_date"),kst_time=quote.get("native_kst_time"))
    if (native is None
            or quote.get("native_exchange_time_source")!=native["native_exchange_time_source"]
            or number(quote.get("native_exchange_epoch"))!=native["native_exchange_epoch"]):
        return False
    last,bid,ask=map(number,(quote.get("last"),quote.get("bid"),quote.get("ask")))
    received=number(quote.get("received_at"))
    now=number(time.time() if now_epoch is None else now_epoch)
    max_age=number(max_age_sec)
    event=native["native_exchange_epoch"]
    if None in (last,bid,ask,received,now,max_age) or bid>ask:
        return False
    limit=min(max_age,5.0)
    return bool(event<=received<=now and 0<=now-event<=limit and 0<=now-received<=limit)
