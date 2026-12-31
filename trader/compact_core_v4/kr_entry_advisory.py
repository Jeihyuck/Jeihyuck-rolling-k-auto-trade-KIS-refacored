"""Native KR price-aware entry advisory using at most 30+8 completed bars.

The native pure evaluator only uses the opening range and last 8 valid
post-opening bars. Preserve exact native input semantics (positive volume,
original timestamps), including the incomplete-opening branch. Upstream
candidate eligibility and VWAP/trigger/quote proof are separate; no order.
"""
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo
from trader.kr.opening_bar_contract import evaluate_price_aware_entry
from .decision_events import Lane
from .decision_inputs import BoundDecisionInput
from .shared_quotes import QuoteSnapshot

KST = ZoneInfo("Asia/Seoul")


def native_rows(item: BoundDecisionInput) -> list[dict]:
    if (not isinstance(item, BoundDecisionInput) or item.lane is not Lane.ENTRY
            or item.event.scope.market != "KR" or item.window is None or item.bar is None
            or item.event.source_id != "KIS_FHKST03010200"):
        raise ValueError("native KR entry window required")
    w = item.window
    # If less than 8 source bars survived a too-small recent buffer, the
    # native last-eight dependency has not been proved. Do not invent it.
    if len(w.recent_bars) < min(w.count, 8):
        raise ValueError("native recent dependency unavailable")
    rows = {}
    for bar in (*w.opening_bars,*w.recent_bars[-8:]):
        if bar.volume <= 0:
            raise ValueError("native KR positive volume not proved")
        if bar.start in rows and rows[bar.start] != bar:
            raise ValueError("conflicting native minute")
        rows[bar.start] = bar
    out = []
    for bar in sorted(rows.values(), key=lambda b:b.start):
        t = bar.start.astimezone(KST)
        out.append(dict(date=t.date().isoformat(),time=t.strftime("%H%M%S"),
                        open=str(bar.open),high=str(bar.high),low=str(bar.low),
                        close=str(bar.close),volume=bar.volume))
    return out


def evaluate_kr_entry_advisory(item: BoundDecisionInput, *, quote: QuoteSnapshot,
                               now: datetime, style: str, vwap: float | None,
                               vwap_verified: bool, pivot: float | None,
                               trigger_ok: bool, setup_ok: bool, order_price: float,
                               native_price_field: str) -> dict:
    rows = native_rows(item)
    if (not isinstance(quote, QuoteSnapshot) or quote.event.scope != item.event.scope
            or quote.event.symbol != item.event.symbol or not isinstance(now,datetime)
            or now.tzinfo is None or now.utcoffset() is None
            or now.astimezone(KST).date() != item.event.scope.trading_date
            or now < max(item.event.observed_at,quote.event.observed_at)
            or native_price_field not in ("ask","last")):
        raise ValueError("native quote context unproven")
    mark = getattr(quote,native_price_field)
    if mark is None or Decimal(str(order_price)) != mark:
        raise ValueError("native order mark mismatch")
    # Quote freshness, exact strategy eligibility, final permission and
    # native VWAP provenance remain upstream/gateway responsibilities.
    return evaluate_price_aware_entry(style=style,rows=rows,now=now,vwap=vwap,
            vwap_verified=vwap_verified,pivot=pivot,trigger_ok=trigger_ok,
            setup_ok=setup_ok,order_price=order_price)
