"""Selected synthetic US held-minute witness on original KIS read/normalizer/store.

No new production collector or held-symbol schedule. One read-only fake GET
when fixture source is available; original exchange timestamps retained, no
source authentication or authority inferred from local synthetic clock.
"""
from dataclasses import dataclass
from copy import deepcopy
from datetime import datetime,timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
import tempfile,json,os
from unittest.mock import patch
from contextlib import ExitStack,closing
from zoneinfo import ZoneInfo
import requests
from trader.us.execution.kis_us_client import KisUSClient
from trader.us.symbols import get_quote_exchange_code
from trader.us.entry_timing.opportunity import normalize_bars
from trader.us.entry_timing.opening_observer import open_store,persist_bars,load_bars
from trader.compact_core_v4.native_bar_adapter import adapt_verified_bar
from trader.compact_core_v4.decision_events import ClockSource
from us_tp1_native_cancel_fixture import Response,dump,dg

NY=ZoneInfo("America/New_York")
MIN=timedelta(minutes=1)
KIND="US_HELD_COMPLETE_MINUTE_FAKE_NATIVE_SOURCE_20270102"
GENERATION="fixture-held-minute-capture"
PATH="/uapi/overseas-price/v1/quotations/inquire-time-itemchartprice"

def require(ok,why):
    if not ok:raise ValueError("STR05_HELD_MINUTE:"+why)

def scope_values(scope):
    return [scope.market,sha256(scope.account.encode()).hexdigest(),scope.epoch,scope.trading_date.isoformat()]

def next_full_minute(at):
    # Strictly later than terminal local BUY observation; never convert
    # that local observation into an exchange execution timestamp.
    return at.astimezone(NY).replace(second=0,microsecond=0)+MIN

def row(scope,start,price):
    require(start.astimezone(NY).date()==scope.trading_date and start.second==start.microsecond==0
            and type(price) is Decimal and price.is_finite() and price>0,"exact synthetic minute input")
    at=start.astimezone(NY)
    return dict(xymd=at.strftime("%Y%m%d"),xhms=at.strftime("%H%M%S"),
                open=str(price),high=str(price+Decimal(".01")),low=str(price-Decimal(".01")),
                last=str(price),evol="100",eamt=str(price*100))

@dataclass(frozen=True)
class HeldMinuteCapture:
    body:str
    digest:str

def capture(scope,*,symbol,now,rows):
    """Run original actual KisUSClient read path with one fake requests.get.
    Raw response and request preimage retained before normalization."""
    require(scope.market=="US" and symbol!="TQQQ" and type(symbol) is str and bool(symbol)
            and now.tzinfo is not None and 0<len(rows)<=120,"selected held fixture scope")
    seen=[]
    with ExitStack() as stack:
        stack.enter_context(patch.dict(os.environ,dict(KIS_HTTP_BLOCK="0",OFFLINE_MODE="0",US_OFFLINE_MODE="0",
            US_SHARED_KIS_LIMITER_ENABLED="0",US_KIS_ORDER_ALLOWED="0")))
        client=KisUSClient(env="practice")
        stack.enter_context(patch.object(client,"get_access_token",return_value="fixture-token"))
        def fake(url,*,headers,params,timeout):
            expected=dict(AUTH="",EXCD=get_quote_exchange_code("NASDAQ"),SYMB=symbol,NMIN="1",PINC="0",NEXT="",
                          NREC="120",FILL="",KEYB="")
            require(not seen and url.endswith(PATH) and headers["tr_id"]=="HHDFS76950200"
                    and headers["authorization"]=="Bearer fixture-token" and params==expected
                    and 0<timeout<=10,"one exact original native read request")
            response=dict(rt_cd="0",output2=deepcopy(rows))
            # Explicit fixture capture clock is local observation only.
            # xymd/xhms from source rows provide exchange minute boundaries.
            seen.append(dict(kind=KIND,scope=scope_values(scope),symbol=symbol,venue="NASDAQ",source="KIS_OVERSEAS_1M",
                            generation=GENERATION,observed_at=now.isoformat(),request=deepcopy(params),response=deepcopy(response),
                            authenticated_external_source=False,fixture_only=True))
            return Response(response,"")
        stack.enter_context(patch.object(requests,"get",side_effect=fake))
        out=client.get_us_intraday_1m_bars(symbol,"NASDAQ",count=120)
    require(len(seen)==1 and out==seen[0]["response"]["output2"],"actual returned raw rows")
    return HeldMinuteCapture(dump(seen[0]),dg(seen[0]))

def verify_capture(cap,scope,*,symbol,session_open,session_close,terminal_observed_at,now,minimum):
    """Pure raw/native verification. Return exact adjacent complete post-BUY
    minute bars, never claim historical source completeness beyond fixture."""
    require(type(cap) is HeldMinuteCapture and isinstance(now,datetime) and now.tzinfo is not None
        and isinstance(terminal_observed_at,datetime) and terminal_observed_at.tzinfo is not None,"explicit actual BUY local observation")
    data=json.loads(cap.body);req=data["request"];resp=data["response"]
    observed=datetime.fromisoformat(data["observed_at"])
    expected_req=dict(AUTH="",EXCD=get_quote_exchange_code("NASDAQ"),SYMB=symbol,NMIN="1",PINC="0",NEXT="",
                      NREC="120",FILL="",KEYB="")
    require(dump(data)==cap.body and dg(data)==cap.digest and data["kind"]==KIND
            and data["scope"]==scope_values(scope) and data["symbol"]==symbol and symbol!="TQQQ"
            and data["venue"]=="NASDAQ" and data["source"]=="KIS_OVERSEAS_1M" and data["generation"]==GENERATION
            and data["fixture_only"] is True and data["authenticated_external_source"] is False and req==expected_req
            and set(resp)=={"rt_cd","output2"} and resp["rt_cd"]=="0" and type(resp["output2"]) is list
            and terminal_observed_at<observed<=now and now-observed<MIN,"exact retained raw captured minute proof")
    rows=resp["output2"];require(type(minimum) is int and minimum in (1,2) and minimum<=len(rows)<=120,"bounded actual post-BUY complete sequence")
    day=scope.trading_date.isoformat()
    normalized=normalize_bars(rows,trade_date=day,now_et=observed)
    # Every input row must independently normalize to exactly one unique
    # completed minute; no hidden conflicts/dedup/current bar omission.
    individual=[normalize_bars([r],trade_date=day,now_et=observed) for r in rows]
    require(all(len(x)==1 for x in individual) and len({x[0]["time_et"] for x in individual})==len(rows)==len(normalized),
            "no malformed/duplicate/conflicting/forming raw minute")
    start=next_full_minute(terminal_observed_at)
    bars=[]
    for i,r in enumerate(normalized):
        b=adapt_verified_bar(r,scope=scope,symbol=symbol,source="KIS_OVERSEAS_1M",generation=GENERATION,
            local_sequence=i+1,observed_at=observed,session_open=session_open,session_close=session_close,verified_native_scope=True)
        require(b is not None and b.event.clock_source is ClockSource.NATIVE_EXCHANGE and b.start==start+i*MIN,
                "exact first post-BUY full minute and contiguous native series")
        bars.append(b)
    require(bars[-1].event.source_at<=observed and now-bars[-1].event.source_at<MIN,"latest actual completed minute")
    return tuple(bars),normalized

def verified_store(cap,scope,*,symbol,session_open,session_close,terminal_observed_at,now,db_path,minimum):
    """Actual original SQLite persistence/load with raw preverification.
    A selected scratch store path only; no retiming stored observations."""
    bars,normalized=verify_capture(cap,scope,symbol=symbol,session_open=session_open,session_close=session_close,
        terminal_observed_at=terminal_observed_at,now=now,minimum=minimum)
    data=json.loads(cap.body);obs=datetime.fromisoformat(data["observed_at"])
    with closing(open_store(Path(db_path))) as db:
        persist_bars(db,trade_date=scope.trading_date.isoformat(),symbol=symbol,owner="US_STANDARD",
            native_rows=data["response"]["output2"],now_et=obs,observation_id=cap.digest,observed_epoch=obs.timestamp())
        loaded=load_bars(db,trade_date=scope.trading_date.isoformat(),symbol=symbol,owner="US_STANDARD",limit=120)
        require(loaded==normalized,"original durable minute store readback, no unresolved quarantine")
    return bars

def series(peak,current,scope,*,symbol,session_open,session_close,terminal_observed_at,now):
    """Two observations, never backstamp a peak from a later batch."""
    p=json.loads(peak.body);q=json.loads(current.body)
    peak_observed=datetime.fromisoformat(p["observed_at"])
    first,oldrows=verify_capture(peak,scope,symbol=symbol,session_open=session_open,session_close=session_close,
                    terminal_observed_at=terminal_observed_at,now=peak_observed,minimum=1)
    allbars,newrows=verify_capture(current,scope,symbol=symbol,session_open=session_open,session_close=session_close,
                    terminal_observed_at=terminal_observed_at,now=now,minimum=2)
    require(len(first)==1 and len(allbars)==2 and oldrows==newrows[:1]
            and first[0].event.source_at<peak_observed<allbars[1].event.source_at
            and peak_observed<datetime.fromisoformat(q["observed_at"]),"actual separate pre-crossing peak capture and immutable prior row")
    return first[0],allbars[1],peak_observed
