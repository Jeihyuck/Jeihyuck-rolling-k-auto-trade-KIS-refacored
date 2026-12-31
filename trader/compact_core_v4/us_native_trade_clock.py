"""Pure HDFSCNT0 local/KST event clock, ported from dual-agent PR #820.

No receipt-time inference. NY local time and Korean time from the exact same
complete trade packet must independently describe one UTC instant.
"""
from datetime import datetime,timezone
from zoneinfo import ZoneInfo,ZoneInfoNotFoundError

_US_EXCHANGES={"NASDAQ","NYSE","AMEX"}


def native_us_trade_clock(*,exchange,local_day,local_time,kst_day,kst_time):
    if not isinstance(exchange,str) or exchange not in _US_EXCHANGES:return None
    if not all(isinstance(s,str) and s.isascii() and s.isdecimal() and len(s)==n
               for s,n in ((local_day,8),(local_time,6),(kst_day,8),(kst_time,6))):return None
    try:
        local=datetime.strptime(local_day+local_time,"%Y%m%d%H%M%S")
        korean=datetime.strptime(kst_day+kst_time,"%Y%m%d%H%M%S").replace(tzinfo=ZoneInfo("Asia/Seoul"))
        utc=korean.astimezone(timezone.utc)
        ny=ZoneInfo("America/New_York")
        # Explicit KST chooses the actual fall-back fold. A spring-forward
        # nonexistent local instant cannot pass this exact round trip.
        if utc.astimezone(ny).replace(tzinfo=None)!=local:return None
        if not any(local.replace(tzinfo=ny,fold=fold).astimezone(timezone.utc)==utc for fold in (0,1)):return None
        return dict(native_exchange_epoch=utc.timestamp(),
            native_exchange_time_source="KIS_US_TRADE_LOCAL_KST_CROSSCHECK",
            native_local_date=local_day,native_local_time=local_time,native_kst_date=kst_day,native_kst_time=kst_time)
    except (ValueError,TypeError,OverflowError,OSError,ZoneInfoNotFoundError):return None
