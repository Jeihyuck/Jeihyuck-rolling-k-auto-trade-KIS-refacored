"""S11 isolated paired entry comparison, never an order permission.

Rebuild the retained projection and aggregate counters from supplied full
completed bars before comparing the existing native evaluator and V4. This
does not authenticate the archive or prove omitted historical prices: source
provenance is independent. No inferred bars, broker, DB or policy changes.
"""
from dataclasses import dataclass
from datetime import datetime
from time import perf_counter_ns
from zoneinfo import ZoneInfo

from .completed_bars import CompletedBar, IncrementalBarWindow
from .decision_events import Lane
from .decision_inputs import BoundDecisionInput
from .shared_quotes import QuoteSnapshot
from .kr_entry_advisory import evaluate_kr_entry_advisory
from .us_entry_advisory import evaluate_us_entry_advisory
from trader.kr.opening_bar_contract import evaluate_price_aware_entry
from trader.us.entry_timing.opportunity import evaluate_price_opportunity


@dataclass(frozen=True)
class EntryComparison:
    baseline_state: str
    candidate_state: str
    differences: tuple[str, ...]
    full_bar_count: int
    baseline_ns: int
    candidate_ns: int

    @property
    def identical(self):
        return not self.differences


def _prove_inputs(item, bars, session_open, now, quote):
    if (not isinstance(item, BoundDecisionInput) or item.lane is not Lane.ENTRY
            or not isinstance(bars, tuple) or not 1 <= len(bars) <= 390
            or not isinstance(session_open, datetime) or session_open.tzinfo is None
            or session_open.utcoffset() is None
            or not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None
            or not isinstance(quote, QuoteSnapshot) or quote.event.scope != item.event.scope
            or quote.event.symbol != item.event.symbol or now < quote.event.observed_at
            or not quote.has_two_sided_quote or quote.last is None
            or item.window is None or item.window.count != len(bars)):
        raise ValueError("paired original input incomplete")
    e=item.event
    window=IncrementalBarWindow(e.scope,e.symbol,e.source_id,e.generation,
                                session_open=session_open,recent_limit=len(item.window.recent_bars))
    for bar in bars:
        if (not isinstance(bar, CompletedBar) or bar.event.observed_at > now
                or window.add(bar)!="ADDED"):
            raise ValueError("paired original stream not exact")
    if bars[-1]!=item.bar or window.snapshot()!=item.window:
        raise ValueError("paired original stream and queued window differ")


def _compare(baseline, candidate, n):
    a=perf_counter_ns();old=baseline();b=perf_counter_ns()
    new=candidate();c=perf_counter_ns()
    # Compare the complete native response, including diagnostic evidence hash.
    # Return only differing field names so a report need not expose prices.
    diff=tuple(sorted(k for k in old.keys() | new.keys()
                      if k not in old or k not in new or old[k]!=new[k]))
    return EntryComparison(old["state"],new["state"],diff,n,b-a,c-b)


def compare_kr_entry(item, *, full_bars, session_open, quote, now, style, vwap,
                     vwap_verified, pivot, trigger_ok, setup_ok, order_price,
                     native_price_field):
    _prove_inputs(item,full_bars,session_open,now,quote)
    if item.event.scope.market!="KR" or item.event.source_id!="KIS_FHKST03010200":
        raise ValueError("KR native source required")
    def old():
        rows=[]
        for bar in full_bars:
            if bar.volume<=0:raise ValueError("native KR positive volume required")
            at=bar.start.astimezone(ZoneInfo("Asia/Seoul"))
            rows.append(dict(date=at.date().isoformat(),time=at.strftime("%H%M%S"),
                             open=str(bar.open),high=str(bar.high),low=str(bar.low),
                             close=str(bar.close),volume=bar.volume))
        return evaluate_price_aware_entry(rows=rows,**args)
    args=dict(now=now,style=style,vwap=vwap,vwap_verified=vwap_verified,pivot=pivot,
              trigger_ok=trigger_ok,setup_ok=setup_ok,order_price=order_price)
    return _compare(old,lambda:evaluate_kr_entry_advisory(item,quote=quote,
                    native_price_field=native_price_field,**args),len(full_bars))


def compare_us_entry(item, *, full_bars, session_open, quote, now, style, prep,
                     thresholds, verified_quote_owner, max_quote_age):
    _prove_inputs(item,full_bars,session_open,now,quote)
    if item.event.scope.market!="US" or item.event.source_id!="KIS_OVERSEAS_1M":
        raise ValueError("US native source required")
    def old():
        ny=ZoneInfo("America/New_York")
        rows=[dict(time_et=b.start.astimezone(ny).isoformat(),open=float(b.open),
                   high=float(b.high),low=float(b.low),close=float(b.close),
                   volume=float(b.volume),turnover=None if b.turnover is None else float(b.turnover))
              for b in full_bars]
        return evaluate_price_opportunity(style=style,
                    trade_date=item.event.scope.trading_date.isoformat(),now_et=now,
                    verified_bars=rows,quote=dict(last=float(quote.last),bid=float(quote.bid),
                    ask=float(quote.ask),source="KIS_WEBSOCKET_COLLECTOR",
                    age_sec=(now-quote.event.observed_at).total_seconds()),prep=prep,**thresholds)
    return _compare(old,lambda:evaluate_us_entry_advisory(item,quote=quote,now=now,
                    style=style,prep=prep,thresholds=thresholds,
                    verified_quote_owner=verified_quote_owner,max_quote_age=max_quote_age),
                    len(full_bars))
