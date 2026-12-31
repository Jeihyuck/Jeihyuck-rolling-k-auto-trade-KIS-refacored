"""S05 read-only adaptation of already-received native quote dictionaries.

KR shared quote has native market date/time; US collector has local receipt
only in its existing wire contract. Do not invent exchange time or book sides.
An externally verified active collector generation and local per-feed sequence
must be supplied. No subscription, network, KIS authorization or runtime wiring.
"""
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Mapping
from zoneinfo import ZoneInfo

from .decision_events import ClockSource, DecisionEvent, EventKind, Scope
from .shared_quotes import QuoteSnapshot


def _pos(value):
    try:
        if isinstance(value,bool) or value is None:return None
        number=Decimal(str(value))
        return number if number.is_finite() and number>0 else None
    except (InvalidOperation,ValueError,TypeError):return None


def adapt_native_quote(row:Mapping,*,scope:Scope,symbol:str,expected_generation:str,
                       local_sequence:int,expected_exchange:str|None=None) -> QuoteSnapshot|None:
    if (not isinstance(row,Mapping) or not isinstance(scope,Scope) or not isinstance(symbol,str) or not symbol
            or not isinstance(expected_generation,str) or not expected_generation or type(local_sequence) is not int or local_sequence<0):return None
    if (row.get("market")!=scope.market or row.get("symbol")!=symbol or row.get("requested_symbol")!=symbol
            or row.get("source_identity")!="KIS_WS_PARSED_SYMBOL" or row.get("stale") or row.get("suspect")):return None
    if scope.market=="KR":
        if row.get("source")!="KIS_WEBSOCKET" or row.get("shared_generation")!=expected_generation:return None
        source_id="KR_WS_SHARED"
    else:
        if (row.get("source")!="KIS_WEBSOCKET_COLLECTOR" or row.get("collector_generation")!=expected_generation
                or not expected_exchange or row.get("exchange")!=expected_exchange):return None
        source_id="US_WS_COLLECTOR"
    receipt=_pos(row.get("received_at"));last=_pos(row.get("last"));bid=_pos(row.get("bid"));ask=_pos(row.get("ask"))
    if receipt is None or last is None:return None
    try:
        observed=datetime.fromtimestamp(float(receipt),tz=timezone.utc)
        if scope.market=="KR":
            day=row.get("stck_bsop_date");hour=row.get("stck_cntg_hour")
            if not isinstance(day,str) or len(day)!=8 or not day.isascii() or not day.isdigit() or not isinstance(hour,str) or len(hour)!=6 or not hour.isascii() or not hour.isdigit():return None
            source=datetime.strptime(day+hour,"%Y%m%d%H%M%S").replace(tzinfo=ZoneInfo("Asia/Seoul"))
            provenance=ClockSource.NATIVE_EXCHANGE
        else:
            # The old compatibility route explicitly says receipt proxy.
            # Never pretend that receipt is an exchange timestamp. Only one
            # complete packet that cross-checks both raw clocks may upgrade.
            proof=row.get("us_native_clock")
            if proof is None:
                source=observed;provenance=ClockSource.LOCAL_RECEIPT_PROXY
            else:
                from .us_native_trade_clock import native_us_trade_clock
                if type(proof) is not dict:return None
                verified=native_us_trade_clock(exchange=expected_exchange,
                    local_day=proof.get("native_local_date"),local_time=proof.get("native_local_time"),
                    kst_day=proof.get("native_kst_date"),kst_time=proof.get("native_kst_time"))
                if verified is None or proof!=verified:return None
                source=datetime.fromtimestamp(verified["native_exchange_epoch"],tz=timezone.utc)
                provenance=ClockSource.NATIVE_EXCHANGE
        event=DecisionEvent(scope,symbol,EventKind.QUOTE,source_id,expected_generation,local_sequence,source,observed,provenance)
        if scope.market=="KR":
            volume=_pos(row.get("acml_vol"));average=_pos(row.get("wghn_avrg_stck_prc"))
            if volume is not None and volume!=volume.to_integral_value():volume=None
            return QuoteSnapshot(event,last,bid,ask,volume,average)
        return QuoteSnapshot(event,last,bid,ask)
    except (ValueError,TypeError,OverflowError,OSError):return None
