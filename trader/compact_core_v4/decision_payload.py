"""Versioned immutable decision event journal encoding (no dispatch authority).

Canonical JSON with native decimal and timezone-aware timestamp strings;
the digest detects corruption, not authenticity or broker/ownership proof.
Never deserialize pickled code or substitute a current price on restart.
"""
import hashlib
import json
from datetime import date, datetime
from decimal import Decimal

from .completed_bars import CompletedBar, BarWindow
from .decision_events import Scope, DecisionEvent, EventKind, ClockSource, Lane
from .decision_inputs import BoundDecisionInput
from .shared_quotes import QuoteSnapshot


def _dump(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False)


def _scope(s):
    return [s.market,s.account,s.trading_date.isoformat(),s.epoch]


def _event(e):
    return [_scope(e.scope),e.symbol,e.kind.value,e.source_id,e.generation,e.sequence,
            e.source_at.isoformat(),e.observed_at.isoformat(),e.clock_source.value]


def _dec(d):
    return None if d is None else str(d)


def _bar(b):
    return [_event(b.event),b.start.isoformat(),*map(_dec,(b.open,b.high,b.low,b.close)),b.volume,_dec(b.turnover)]


def encode(item):
    if not isinstance(item,BoundDecisionInput):raise ValueError("bound decision input required")
    q=item.quote;w=item.window
    native=q is not None and (q.native_cumulative_volume is not None or q.native_weighted_average is not None)
    qrow=None if q is None else [_event(q.event),*map(_dec,(q.last,q.bid,q.ask))]
    if native:qrow.extend(map(_dec,(q.native_cumulative_volume,q.native_weighted_average)))
    data={"v":2 if native else 1,"lane":item.lane.value,"event":_event(item.event),
          "quote":qrow,
          "bar":None if item.bar is None else _bar(item.bar),
          "window":None if w is None else [[_bar(b) for b in w.opening_bars],[_bar(b) for b in w.recent_bars],
              w.count,w.volume,_dec(w.turnover),w.opening_complete,w.coverage_has_gap]}
    payload=_dump(data)
    if len(payload)>2_000_000:raise ValueError("journal payload too large")
    return payload,hashlib.sha256(payload.encode("utf-8")).hexdigest()


def event_identity(item):
    """Separate stable event identity from payload digest for conflict detection."""
    if not isinstance(item,BoundDecisionInput):raise ValueError("bound decision input required")
    e=item.event
    return hashlib.sha256(_dump([item.lane.value,_scope(e.scope),e.symbol,e.kind.value,e.source_id,e.generation,e.sequence]).encode()).hexdigest()


def _load_event(row):
    s,symbol,kind,source,generation,seq,src,obs,clock=row
    market,account,day,epoch=s
    return DecisionEvent(Scope(market,account,date.fromisoformat(day),epoch),symbol,EventKind(kind),
                         source,generation,seq,datetime.fromisoformat(src),datetime.fromisoformat(obs),ClockSource(clock))


def _d(value):
    if value is None:return None
    if not isinstance(value,str):raise ValueError("decimal string required")
    return Decimal(value)


def _load_bar(row):
    e,start,o,h,l,c,v,amount=row
    return CompletedBar(_load_event(e),datetime.fromisoformat(start),_d(o),_d(h),_d(l),_d(c),v,_d(amount))


def _unique_object(pairs):
    data={}
    for key,value in pairs:
        if key in data:raise ValueError("duplicate JSON key")
        data[key]=value
    return data


def decode(payload,digest):
    if (not isinstance(payload,str) or not isinstance(digest,str) or len(payload)>2_000_000
            or hashlib.sha256(payload.encode("utf-8")).hexdigest()!=digest):
        raise ValueError("journal digest mismatch")
    try:
        d=json.loads(payload,object_pairs_hook=_unique_object)
        if type(d["v"]) is not int or d["v"] not in (1,2):raise ValueError("unsupported journal version")
        event=_load_event(d["event"])
        q=d["quote"]
        if q is not None and (not isinstance(q,list) or len(q)!=(6 if d["v"]==2 else 4)):
            raise ValueError("invalid quote journal version")
        if d["v"]==2 and q is None:raise ValueError("native evidence missing")
        quote=None if q is None else QuoteSnapshot(_load_event(q[0]),*map(_d,q[1:]))
        bar=None if d["bar"] is None else _load_bar(d["bar"])
        w=d["window"]
        window=None
        if w is not None:
            opening,recent,count,volume,turnover,complete,gap=w
            if (not isinstance(opening,list) or not isinstance(recent,list) or len(opening)>30 or len(recent)>390
                    or type(count) is not int or count<0 or type(volume) is not int or volume<0
                    or type(complete) is not bool or type(gap) is not bool):
                raise ValueError("invalid journal window")
            window=BarWindow(tuple(map(_load_bar,opening)),tuple(map(_load_bar,recent)),count,volume,_d(turnover),complete,gap)
        item=BoundDecisionInput(Lane(d["lane"]),event,quote,bar,window)
        # Reject noncanonical, ambiguous, extra-field or transformed inputs.
        if encode(item)!=(payload,digest):raise ValueError("noncanonical journal input")
        return item
    except (KeyError, TypeError, IndexError, ArithmeticError, OverflowError) as exc:
        raise ValueError("invalid journal input") from exc
