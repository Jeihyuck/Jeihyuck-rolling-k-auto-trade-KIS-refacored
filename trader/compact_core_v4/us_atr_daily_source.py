"""Isolated US PREP producer from completed native daily rows.

Call once per verified PREP source generation, never on a price tick.
The calendar/source attestation is an external input, not broker authentication.
No caller-supplied ATR is read; the common native formula is the sole producer.
"""
from dataclasses import dataclass
from datetime import date,timedelta
import hashlib
import math
from trader.us_daily_atr import compute_atr_pct
from trader.us.market_calendar import is_us_trading_day,us_calendar_load_error,us_calendar_supported_years
from .decision_events import Scope
from .decision_payload import _dump, _scope
from .us_atr_evidence import build_us_atr_pool, _symbol, _value


def required_completed_sessions(scope):
    """Exactly the 15 exchange sessions before this PREP trading date.

    Unsupported or failed configured exchange calendar never becomes weekday
    arithmetic. Early-close days count as completed sessions, full closes do not.
    """
    if not isinstance(scope,Scope) or scope.market!="US" or us_calendar_load_error():
        raise ValueError("US daily ATR exchange calendar unproven")
    years=us_calendar_supported_years()
    if scope.trading_date.year not in years or not is_us_trading_day(scope.trading_date):
        raise ValueError("US daily ATR trading date unsupported")
    result=[];day=scope.trading_date-timedelta(days=1)
    while len(result)<15:
        if day.year not in years:raise ValueError("US daily ATR prior calendar unsupported")
        if is_us_trading_day(day):result.append(day)
        day-=timedelta(days=1)
    return tuple(reversed(result))


@dataclass(frozen=True)
class DailyATRSource:
    scope: Scope
    generation: str
    completed_sessions: tuple[date, ...]
    native_source: str
    verified: bool
    max_bar_tr_pct: float
    max_atr_pct: float

    def __post_init__(self):
        dates = self.completed_sessions
        if (not isinstance(self.scope, Scope) or self.scope.market != "US"
                or not isinstance(self.generation, str) or not self.generation
                or not isinstance(self.native_source, str) or not self.native_source
                or self.verified is not True
                or not isinstance(dates, tuple) or len(dates) != 15
                or any(type(d) is not date or d >= self.scope.trading_date for d in dates)
                or tuple(sorted(set(dates))) != dates
                or any(type(v) not in (int, float) or not math.isfinite(v) or v <= 0
                       for v in (self.max_bar_tr_pct, self.max_atr_pct))):
            raise ValueError("unverified completed native daily source")
        if dates!=required_completed_sessions(self.scope):
            raise ValueError("US daily ATR completed exchange sessions mismatch")


def _date(value):
    if type(value) is date:
        return value
    if not isinstance(value, str):
        return None
    try:
        if len(value) == 8 and value.isdigit():
            return date(int(value[:4]), int(value[4:6]), int(value[6:]))
        if len(value) == 10 and value[4] == "-" and value[7] == "-":
            return date.fromisoformat(value)
    except ValueError:
        pass
    return None


def freeze_daily_source(source, ranked_symbols, daily_by_symbol):
    """Freeze native daily inputs and produce ATR rows with per-symbol isolation.

    Inputs are canonical US price_daily/provider rows for the attested 15
    completed exchange sessions, not arbitrary historical/partial candles.
    Invalid or incomplete per-symbol evidence yields no entry ATR; other
    symbols can proceed. Native minimum valid TR and sanity limits remain.
    """
    if (not isinstance(source, DailyATRSource)
            or not isinstance(ranked_symbols, (tuple, list))
            or any(not _symbol(s) for s in ranked_symbols)
            or len(set(ranked_symbols)) != len(ranked_symbols)
            or not isinstance(daily_by_symbol, dict)
            or not set(daily_by_symbol) <= set(ranked_symbols)):
        raise ValueError("invalid native daily source scope")
    rows, evidence = [], []
    expected = set(source.completed_sessions)
    for symbol in ranked_symbols:
        batch = daily_by_symbol.get(symbol, ())
        by_date = {}
        status = None
        if not isinstance(batch, (tuple, list)):
            status = "INVALID_DAILY_SOURCE"
            batch = ()
        for raw in batch:
            if not isinstance(raw, dict):
                status = "INVALID_DAILY_SOURCE"
                break
            day = _date(raw.get("date") or raw.get("xymd"))
            if (day not in expected or day in by_date
                    or ("date" in raw and "xymd" in raw and _date(raw["date"]) != _date(raw["xymd"]))
                    or raw.get("symbol", raw.get("code")) != symbol
                    or ("code" in raw and raw["code"] != symbol)
                    or raw.get("market", "US") != "US"
                    or raw.get("source") != source.native_source
                    # Exact prior exchange dates attest canonical legacy rows
                    # without a completion field. An explicitly supplied flag
                    # can contradict that attestation; never treat false,
                    # null or truthy non-boolean input as a completed bar.
                    or ("complete" in raw and raw["complete"] is not True)):
                status = "INVALID_DAILY_SOURCE"
                break
            # Same positive finite conversion as the native Decimal fix.
            # Canonical fields only; never fabricate missing OHLC from close.
            prices = {k: _value(raw.get(k)) for k in ("open", "high", "low", "close")}
            if "clos" in raw and _value(raw["clos"]) != prices["close"]:
                status = "INVALID_DAILY_SOURCE"
                break
            by_date[day] = dict(prices, date=day.isoformat())
        if status is None and set(by_date) != expected:
            status = "INCOMPLETE_COMPLETED_SESSIONS"
        ordered = [by_date[d] for d in sorted(by_date)]
        value = None
        if status is None:
            value, status = compute_atr_pct(ordered, symbol, return_status=True,
                max_bar_tr_pct=source.max_bar_tr_pct, max_atr_pct=source.max_atr_pct)
        rows.append(dict(symbol=symbol, atr_pct=value, atr_status=status))
        evidence.append((symbol, ordered, value, status))
    payload = _dump(["US_DAILY_ATR_SOURCE_V1", _scope(source.scope),
        source.generation, [d.isoformat() for d in source.completed_sessions],
        source.native_source, source.max_bar_tr_pct, source.max_atr_pct, evidence])
    digest = hashlib.sha256(payload.encode()).hexdigest()
    return build_us_atr_pool(source.scope, rows, source_digest=digest, verified_source=True), payload


def build_pool_from_daily(source, ranked_symbols, daily_by_symbol):
    return freeze_daily_source(source, ranked_symbols, daily_by_symbol)[0]
