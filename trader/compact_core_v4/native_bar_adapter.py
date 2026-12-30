"""S05 map existing verified native completed-bar row formats into V4.

KR opening proof uses `timestamp` and KIS_FHKST03010200; US verified-bar
store uses `time_et` and KIS_OVERSEAS_1M. Outer source/account/symbol and
conflict resolution must already be verified by the native collector. No
REST/WS calls, no invented volume/turnover, no assumed session close time.
"""
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Mapping
from zoneinfo import ZoneInfo

from .completed_bars import CompletedBar
from .decision_events import ClockSource, DecisionEvent, EventKind, Scope


def _aware(value):
    return isinstance(value,datetime) and value.tzinfo is not None and value.utcoffset() is not None


def _number(value):
    try:
        if value is None or isinstance(value,bool):return None
        d=Decimal(str(value));return d if d.is_finite() else None
    except (ValueError,TypeError,InvalidOperation):return None


def adapt_verified_bar(row:Mapping,*,scope:Scope,symbol:str,source:str,generation:str,
                       local_sequence:int,observed_at:datetime,session_open:datetime,
                       session_close:datetime,verified_native_scope:bool) -> CompletedBar|None:
    """Map exactly one already-verified, completed minute, with explicit session.

    The canonical bar start is exchange time; source_at is its derived minute
    boundary, not actual execution timestamp. Caller supplies independently
    recorded observed_at rather than manufacturing a fresh receipt.
    """
    if (verified_native_scope is not True or not isinstance(row,Mapping) or not isinstance(scope,Scope)
            or any(not isinstance(v,str) or not v for v in (symbol,source,generation))
            or type(local_sequence) is not int or local_sequence<0 or not all(_aware(v) for v in (observed_at,session_open,session_close))
            or not session_open<session_close):return None
    if scope.market=="KR":
        if source!="KIS_FHKST03010200":return None
        field="timestamp";local=ZoneInfo("Asia/Seoul")
    else:
        if source!="KIS_OVERSEAS_1M":return None
        field="time_et";local=ZoneInfo("America/New_York")
    if any(at.astimezone(local).date()!=scope.trading_date for at in (session_open,session_close)):return None
    raw_time=row.get(field)
    if not isinstance(raw_time,str):return None
    try:
        start=datetime.fromisoformat(raw_time)
        if not _aware(start) or start.astimezone(local).date()!=scope.trading_date:return None
        if scope.market=="KR" and ("date" in row or "time" in row):
            # The native opening proof retains both KIS exchange fields and
            # the derived ISO timestamp; the legacy cleaner reads date/time.
            # Neither a partial pair nor a contradictory original clock may
            # be replaced by the derived field. Canonical cleaned rows which
            # carry only timestamp keep their already-verified scope path.
            from trader.kr.opening_bar_contract import _source_time
            if ("date" not in row or "time" not in row
                    or _source_time(row,scope.trading_date.isoformat())!=start):
                return None
        end=start+timedelta(minutes=1)
        if not session_open<=start<end<=session_close or end>observed_at:return None
        o,h,l,c,v=(_number(row.get(k)) for k in ("open","high","low","close","volume"))
        if any(x is None for x in (o,h,l,c,v)) or v<0 or (scope.market=="KR" and v==0) or v!=v.to_integral_value():return None
        turnover=_number(row.get("turnover")) if scope.market=="US" else None
        if row.get("turnover") is not None and scope.market=="US" and (turnover is None or turnover<0):return None
        event=DecisionEvent(scope,symbol,EventKind.MINUTE_COMPLETED,source,generation,local_sequence,end,observed_at,ClockSource.NATIVE_EXCHANGE)
        return CompletedBar(event,start,o,h,l,c,int(v),turnover)
    except (ValueError,TypeError,OverflowError):return None
