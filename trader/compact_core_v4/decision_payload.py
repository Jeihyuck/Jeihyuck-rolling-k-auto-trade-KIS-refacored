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
    barrow=windowrow=None
    if w is not None:
        # The opening and rolling views overlap early in the session.
        # Only allocate a per-call memo in that case. Afternoon disjoint
        # views avoid a dictionary lookup for every candle.
        barrow=_bar(item.bar)
        if len(w.opening_bars)+len(w.recent_bars)>w.count:
            serialized={id(item.bar):barrow}
            def project(b):
                key=id(b)
                if key not in serialized:serialized[key]=_bar(b)
                return serialized[key]
            opening=[project(b) for b in w.opening_bars]
            recent=[project(b) for b in w.recent_bars]
        else:
            opening=[_bar(b) for b in w.opening_bars]
            recent=[_bar(b) for b in w.recent_bars[:-1]]
            b=w.recent_bars[-1]
            # Equal Decimal values can retain different source strings;
            # identity, not dataclass equality, is safe for reuse.
            recent.append(barrow if b is item.bar else _bar(b))
        windowrow=[opening,recent,w.count,w.volume,_dec(w.turnover),
                   w.opening_complete,w.coverage_has_gap]
    data={"v":2 if native else 1,"lane":item.lane.value,"event":_event(item.event),
          "quote":qrow,"bar":barrow,"window":windowrow}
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
            # The whole raw row must be identical, including exact strings;
            # bool/float may compare equal to native integer 1 in Python.
            def exact(row,prior):
                return (row==prior and isinstance(row,list) and len(row)==8
                        and type(row[6]) is int and type(row[0][5]) is int)
            if len(opening)+len(recent)>count:
                parsed={} if bar is None else {d["bar"][1]:(d["bar"],bar)}
                def parse(row):
                    if not isinstance(row,list) or len(row)!=8 or not isinstance(row[1],str):
                        return _load_bar(row)
                    key=row[1]
                    prior=parsed.get(key)
                    if prior is not None and exact(row,prior[0]):return prior[1]
                    value=_load_bar(row)
                    parsed[key]=(row,value)
                    return value
                opening_bars=tuple(map(parse,opening))
                recent_bars=tuple(map(parse,recent))
            else:
                opening_bars=tuple(map(_load_bar,opening))
                if recent:
                    last=bar if bar is not None and exact(recent[-1],d["bar"]) else _load_bar(recent[-1])
                    recent_bars=(*map(_load_bar,recent[:-1]),last)
                else:recent_bars=()
            window=BarWindow(opening_bars,recent_bars,count,volume,_d(turnover),complete,gap)
        item=BoundDecisionInput(Lane(d["lane"]),event,quote,bar,window)
        # Reject noncanonical, ambiguous, extra-field or transformed inputs.
        if encode(item)!=(payload,digest):raise ValueError("noncanonical journal input")
        return item
    except (KeyError, TypeError, IndexError, ArithmeticError, OverflowError) as exc:
        raise ValueError("invalid journal input") from exc
