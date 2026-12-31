"""Date-bound KRX opening reference; not market or order authorization.

The exchange's 2027 first trading-day notice shifts the actual regular open
to 10:00, while the closing time stays unchanged. Ordinary opening geometry
is unchanged. Callers must retain their calendar, freshness and owner gates.
"""
from datetime import date, datetime, time, timedelta
from functools import lru_cache

_KRX_2027_FIRST_DAY = date(2027, 1, 4)
# https://kind.krx.co.kr/external/2026/12/17/000119/20261216003059/99303.htm


@lru_cache(maxsize=128)
def opening_clock(day: date, offset_minutes: int = 0) -> time:
    start = time(10) if day == _KRX_2027_FIRST_DAY else time(9)
    return (datetime.combine(day, start) + timedelta(minutes=offset_minutes)).time()
