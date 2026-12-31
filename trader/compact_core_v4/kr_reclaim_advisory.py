"""S11 native KR reclaim parity, explicit V2/V3 revision, no order authority.

The practice runtime's US_ALIGNED_V2 + adaptive V3 path has different
dependencies from legacy V1 (30 recent minutes, not 8). A bounded projection
may evaluate only when those dependencies are retained. Source archive proof,
executable quote validation, owner breakout, risk and order gates stay separate.
"""
from datetime import datetime, time
from decimal import Decimal
from math import isfinite
from zoneinfo import ZoneInfo

from trader.kr.entry_opportunity_v2 import evaluate_reclaim
from trader.kr.entry_opportunity_v3 import evaluate_entry
from trader.kr.regular_opening_clock import opening_clock
from trader.kr.opening_bar_contract import _result, _native_window_structure
from .decision_events import Lane
from .decision_inputs import BoundDecisionInput
from .shared_quotes import QuoteSnapshot

KST = ZoneInfo("Asia/Seoul")


def native_reclaim_rows(item, now, *, adaptive_v3):
    if (not isinstance(item, BoundDecisionInput) or item.lane is not Lane.ENTRY
            or item.event.scope.market != "KR"
            or item.event.source_id != "KIS_FHKST03010200"
            or item.window is None or item.bar is None or type(adaptive_v3) is not bool
            or not isinstance(now, datetime) or now.tzinfo is None
            or now.utcoffset() is None or now.astimezone(KST).date() != item.event.scope.trading_date):
        raise ValueError("native KR practice reclaim window required")
    local = now.astimezone(KST)
    day = local.date()
    window = item.window
    recent = 30 if adaptive_v3 else 15
    if len(window.recent_bars) < min(window.count, recent):
        raise ValueError("native reclaim recent dependency unavailable")
    if any(not opening_clock(day) <= b.start.astimezone(KST).time() < opening_clock(day,30)
           for b in window.opening_bars):
        raise ValueError("opening dependency outside native opening range")
    if any(a.start >= b.start for a,b in zip(window.recent_bars,window.recent_bars[1:])):
        raise ValueError("recent dependency not strictly ordered")
    rows = {}
    for bar in (*window.opening_bars, *window.recent_bars[-recent:]):
        stamp = bar.start.astimezone(KST)
        if (not opening_clock(day) <= stamp.time() < time(15, 30)
                or bar.event.observed_at > now or bar.volume <= 0
                or not all(isfinite(float(v)) for v in (bar.open,bar.high,bar.low,bar.close,bar.volume))):
            raise ValueError("native completed minute unproven")
        if bar.start in rows and rows[bar.start] != bar:
            raise ValueError("conflicting native minute")
        rows[bar.start] = bar
    return [dict(timestamp=bar.start.astimezone(KST).isoformat(),
                 open=float(bar.open), high=float(bar.high), low=float(bar.low),
                 close=float(bar.close), volume=float(bar.volume))
            for _,bar in sorted(rows.items())]


def evaluate_kr_reclaim_advisory(item, *, quote, now, env, family, adaptive_v3,
                                 source_conflicts, vwap, vwap_verified, setup_ok,
                                 trigger_ok, order_price, native_price_field):
    """Advisory only. Unknown lineage/conflicts never imply a valid reclaim.

    V2's owner-breakout reason is returned, never substituted with V1 here.
    An older conflict not retained in the projection needs full archive replay;
    it is deliberately UNKNOWN instead of assuming it is outside dependencies.
    """
    if env != "practice":
        raise ValueError("explicit practice policy required")
    bars = native_reclaim_rows(item, now, adaptive_v3=adaptive_v3)
    if (not isinstance(quote, QuoteSnapshot) or quote.event.scope != item.event.scope
            or quote.event.symbol != item.event.symbol or now < quote.event.observed_at
            or native_price_field not in ("ask","last")):
        raise ValueError("native quote context unproven")
    mark = getattr(quote, native_price_field)
    if mark is None or Decimal(str(order_price)) != mark:
        raise ValueError("native order mark mismatch")
    if family not in ("PULLBACK","MOMENTUM"):
        raise ValueError("owner breakout path is separate")
    if type(source_conflicts) is not tuple:
        raise ValueError("explicit source conflict evidence required")
    if not setup_ok:
        return _result("INVALID", "ORIGINAL_SETUP_FAILED")
    now = now.astimezone(KST)
    day = now.date()
    if not opening_clock(day,30) <= now.time() <= time(15,5):
        return _result("WAIT", "OUTSIDE_ENTRY_WINDOW")
    keys = {b["timestamp"] for b in bars}
    normalized = set()
    for raw in source_conflicts:
        try:
            stamp = datetime.fromisoformat(raw)
            if stamp.tzinfo is None or stamp.astimezone(KST).isoformat() not in keys:
                raise ValueError("conflict proof not retained")
            normalized.add(stamp.astimezone(KST).isoformat())
        except (TypeError, ValueError, OverflowError):
            return _result("UNKNOWN", "CONFLICTING_NATIVE_COMPLETED_BAR")
    opening = [b for b in bars if datetime.fromisoformat(b["timestamp"]).time()<opening_clock(day,30)]
    post = [b for b in bars if datetime.fromisoformat(b["timestamp"]).time()>=opening_clock(day,30)]
    opening_conflicts = normalized & {b["timestamp"] for b in opening}
    recent_conflicts = normalized & {b["timestamp"] for b in post[-15:]}
    opening_ready = (len(opening)>=25
                     and datetime.fromisoformat(opening[0]["timestamp"]).time()<=opening_clock(day,3)
                     and datetime.fromisoformat(opening[-1]["timestamp"]).time()>=opening_clock(day,26))
    full_ok = opening_ready and not (opening_conflicts or recent_conflicts)
    tail = post[-8:]
    stamps = [datetime.fromisoformat(b["timestamp"]) for b in tail]
    independent_ready = (len(stamps)==8
        and all((b-a).total_seconds()==60 for a,b in zip(stamps,stamps[1:]))
        and 0 <= (now-stamps[-1]).total_seconds() <= 180
        and not normalized & {b["timestamp"] for b in tail})
    if full_ok:
        independent = False
    elif independent_ready:
        independent = True
    else:
        if source_conflicts and (opening_conflicts or recent_conflicts):
            return _result("UNKNOWN","CONFLICTING_NATIVE_COMPLETED_BAR",
                           source_conflicts=list(source_conflicts))
        state,reason = _native_window_structure(post,now)
        return _result(state if state!="COVERED" else "UNKNOWN",reason,
                       opening_count=len(opening))
    args=dict(family=family,opening=opening,post=post,now=now,order_price=order_price,
              independent=independent,trigger_ok=trigger_ok)
    if adaptive_v3:
        return evaluate_entry(**args,payload={"vwap":vwap,"vwap_source":"KIS_NATIVE_WEIGHTED_AVG" if vwap_verified else None},
                              conflict_keys=normalized,setup_ok=setup_ok)
    return evaluate_reclaim(**args,vwap=vwap,vwap_verified=vwap_verified)
