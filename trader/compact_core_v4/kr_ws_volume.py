"""Reuse one current native KR WS trade for original PB1 volume proof.

No subscribe, REST fallback, synthesis or broker permissions. A missing native
field cannot be joined with a different event. Caller must provide prior daily
bars and existing trigger/profile evidence; this does not authorize BUY.
"""
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
from .decision_events import Scope
from .ws_owner import ScopedWSOwner
from trader.kr.volume_proof import build_kr_volume_proof

KST=ZoneInfo("Asia/Seoul")


def read_existing_kr_trade(gate,scope,symbol,*,now,max_age,require_vwap=False):
    if (not isinstance(gate,ScopedWSOwner) or not isinstance(scope,Scope) or scope.market!="KR"
            or not isinstance(now,datetime) or now.tzinfo is None or now.utcoffset() is None
            or not isinstance(max_age,timedelta) or max_age<=timedelta(0)
            or type(require_vwap) is not bool):
        raise ValueError("explicit scoped native freshness required")
    quote=gate.read(scope,symbol,now=now,max_source_age=max_age,max_observed_age=max_age,
                    require_two_sided=False,require_exchange_clock=True)
    if (quote is None or quote.native_cumulative_volume is None
            or (require_vwap and quote.native_weighted_average is None)):
        return None
    return quote


def native_volume_proof(gate,scope,symbol,*,now,max_age,bars,entry_style,**existing_inputs):
    """Use the exact original native proof and return the same quote evidence."""
    q=read_existing_kr_trade(gate,scope,symbol,now=now,max_age=max_age)
    snap=None
    if q is not None:
        source=q.event.source_at.astimezone(KST)
        snap=dict(source="KIS_WEBSOCKET",source_identity="KIS_WS_PARSED_SYMBOL",
                  symbol=symbol,requested_symbol=symbol,last=q.last,
                  stck_bsop_date=source.strftime("%Y%m%d"),stck_cntg_hour=source.strftime("%H%M%S"),
                  received_at=q.event.observed_at,acml_vol=q.native_cumulative_volume)
        if q.native_weighted_average is not None:snap["wghn_avrg_stck_prc"]=q.native_weighted_average
    # Original proof alone accepts some thin diagnostic fixtures. We require
    # an independently verified current WS observation before using it.
    proof=build_kr_volume_proof(bars=bars,snapshot=snap,trade_date=scope.trading_date,
        observed_at=now,code=symbol,market="KR",entry_style=entry_style,**existing_inputs)
    return q,proof
