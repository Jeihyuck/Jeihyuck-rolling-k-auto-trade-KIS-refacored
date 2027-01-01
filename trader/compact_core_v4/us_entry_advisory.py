"""Native US opportunity evaluation on opening 30 + rolling 15 only.

Source evaluator is copied byte-for-byte from the existing operating code.
This read-only adapter does not grant entry permission or change policy.
A native completed-bar window supplies the original full observed count
for diagnostics and evidence hash, without reprocessing old candles.
"""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from .decision_events import Lane, ClockSource
from .decision_inputs import BoundDecisionInput
from .shared_quotes import QuoteSnapshot
from trader.us.entry_timing.opportunity import evaluate_price_opportunity, _decision

NY = ZoneInfo("America/New_York")


def native_us_rows(item, now):
    if (not isinstance(item, BoundDecisionInput) or item.lane is not Lane.ENTRY
            or item.event.scope.market != "US" or item.event.source_id != "KIS_OVERSEAS_1M"
            or item.window is None or item.bar is None or not isinstance(now, datetime)
            or now.tzinfo is None or now.utcoffset() is None
            or now.astimezone(NY).date() != item.event.scope.trading_date):
        raise ValueError("native US entry window required")
    w = item.window
    if type(w.count) is not int or w.count < 1 or len(w.recent_bars) < min(w.count, 15):
        raise ValueError("native rolling 15 dependency unavailable")
    rows = {}
    for bar in w.opening_bars:
        at = bar.start.astimezone(NY)
        if not (at.replace(hour=9, minute=30, second=0) <= at < at.replace(hour=10, minute=0, second=0)):
            raise ValueError("foreign opening range")
    for bar in (*w.opening_bars, *w.recent_bars[-15:]):
        at = bar.start.astimezone(NY)
        if (bar.event.observed_at > now or at + timedelta(minutes=1) > now
                or not at.replace(hour=9, minute=30, second=0) <= at < at.replace(hour=16, minute=0, second=0)):
            raise ValueError("minute not available at decision time")
        if bar.start in rows and rows[bar.start] != bar:
            raise ValueError("conflicting native minute")
        rows[bar.start] = bar
    if len(rows) > w.count:
        raise ValueError("window count contradicts retained minutes")
    return [dict(time_et=b.start.astimezone(NY).isoformat(),open=float(b.open),high=float(b.high),
                 low=float(b.low),close=float(b.close),volume=float(b.volume),
                 turnover=None if b.turnover is None else float(b.turnover))
            for b in sorted(rows.values(),key=lambda b:b.start)]


def evaluate_us_entry_advisory(item, *, quote, now, style, prep, thresholds,
                               verified_quote_owner, max_quote_age):
    rows = native_us_rows(item, now)
    if (not isinstance(quote, QuoteSnapshot) or quote.event.scope != item.event.scope
            or quote.event.symbol != item.event.symbol or quote.event.source_id != "US_WS_COLLECTOR"
            or quote.event.clock_source not in (ClockSource.LOCAL_RECEIPT_PROXY,ClockSource.NATIVE_EXCHANGE)
            or quote.last is None or not quote.has_two_sided_quote or verified_quote_owner is not True
            or not isinstance(max_quote_age, timedelta) or max_quote_age <= timedelta(0)
            or not timedelta(0) <= now-quote.event.observed_at <= max_quote_age
            or (quote.event.clock_source is ClockSource.NATIVE_EXCHANGE and
                not timedelta(0)<=now-quote.event.source_at<=max_quote_age)
            or not isinstance(prep,dict) or not isinstance(thresholds,dict)
            or set(thresholds) != {"min_opening_bars","min_rr","max_stop_distance","max_spread","max_chase"}):
        raise ValueError("native US quote or policy evidence unproven")
    d=evaluate_price_opportunity(style=style,trade_date=item.event.scope.trading_date.isoformat(),
                                now_et=now,verified_bars=rows,
                                quote=dict(last=float(quote.last),bid=float(quote.bid),
                                           ask=quote.ask if str(style or "").upper()=="ENTRY_BREAKOUT" else float(quote.ask),
                                           source="KIS_WEBSOCKET_COLLECTOR",
                                           age_sec=(now-quote.event.observed_at).total_seconds()),
                                prep=prep,**thresholds)
    # The old function's only full-history dependency is diagnostic count.
    # All decision features use opening 30 and rolling 15. Restore the count
    # and rebuild the native evidence hash, not a new decision schema.
    facts=dict(d["facts"],bar_count=item.window.count)
    return _decision(d["state"],d["reason"],style=d["entry_family"],facts=facts,
                     price=d["decision_price"],max_entry_price=d["max_entry_price"],
                     stop_reference=d["structural_stop_reference"],target_reference=d["structural_target_reference"],
                     rr=d["risk_reward_reference"])
