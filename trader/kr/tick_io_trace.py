"""Private bounded stopwatch for actual synchronous KR runner I/O."""
from collections import Counter
from contextvars import ContextVar
from contextlib import contextmanager, nullcontext
from threading import get_ident
from time import monotonic

_active=ContextVar("kr_tick_io_trace", default=None)
_wait=ContextVar("kr_tick_io_wait_reason", default="BUDGETED_UNCLASSIFIED")
_ENDPOINTS=frozenset(("inquire-price","inquire-balance","inquire-psbl-order",
    "inquire-daily-price","inquire-daily-itemchartprice","inquire-time-itemchartprice",
    "inquire-daily-ccld","order-cash","order-rvsecncl","inquire-asking-price-exp-ccn",
    "tokenP","hashkey"))
_OPERATIONS=frozenset(("load_price_daily","upsert_price_daily","load_positions",
    "load_orders","load_fills","apply_fills","reconcile_orders"))
_WAIT_REASONS=frozenset(("HTTP_RETRY","ENDPOINT_THROTTLE","BUDGETED_UNCLASSIFIED"))

def _label(kind, value):
    allowed={"KIS_HTTP":_ENDPOINTS,"KIS_WAIT":_WAIT_REASONS,
             "DB_RETRY_WAIT":_OPERATIONS}.get(kind,())
    return value if isinstance(value,str) and value in allowed else "OTHER"

class _Noop:
    def http_status(self,status):
        pass

_NOOP=_Noop()

class _Sample:
    def __init__(self,owner,kind,label):
        self.owner=owner
        self.kind=kind
        self.label=label
        self.start=0
        self.status=None

    def __enter__(self):
        self.start=monotonic()
        return self

    def http_status(self,status):
        if type(status) is int and 100<=status<=599:
            self.status=status

    def __exit__(self,typ,exc,tb):
        end=monotonic()
        outcome="RETURNED" if typ is None else ("TIMEOUT" if typ.__name__ in
            ("TickTimeoutError","ReadTimeout","ConnectTimeout","TimeoutError") else "ERROR")
        self.owner.counts[self.kind+"_"+outcome]+=1
        if end>=self.start>=self.owner.origin:
            self.owner.samples.append([self.kind,self.label,
                round((self.start-self.owner.origin)*1000,3),
                round((end-self.start)*1000,3),outcome,self.status])
        else:
            self.owner.clock_errors+=1
        return False

class KRTickIOTrace:
    def __init__(self,origin,limit=1024):
        self.origin=origin
        self.limit=max(1,min(2048,int(limit)))
        self.samples=[]
        self.counts=Counter()
        self.started=0
        self.dropped=0
        self.clock_errors=0
        self.owner=None
        self.token=None

    def __enter__(self):
        self.owner=get_ident()
        self.token=_active.set(self)
        return self

    def __exit__(self,*args):
        if self.token is not None:
            _active.reset(self.token)
            self.token=None
        return False

    def snapshot(self):
        return {"scope":"owner_thread_safe_request_transport_and_actual_retry_sleep",
                "clock":"monotonic_tick_origin","stage_attributed":False,
                "samples":list(self.samples),"counts":dict(self.counts),
                "sample_schema":["kind","label","offset_ms","duration_ms","outcome","http_status"],
                "sample_limit":self.limit,"dropped_starts":self.dropped,
                "unfinished_sampled_starts":self.started-len(self.samples)-self.clock_errors,
                "clock_errors":self.clock_errors,
                "all_io_paths_covered":False}

def measure_kr_tick_io(kind,label=None):
    trace=_active.get()
    if trace is None or trace.owner!=get_ident() or kind not in (
            "KIS_HTTP","KIS_WAIT","DB_RETRY_WAIT"):
        return nullcontext(_NOOP)
    trace.counts[kind+"_start"]+=1
    if trace.started>=trace.limit:
        trace.dropped+=1
        return nullcontext(_NOOP)
    trace.started+=1
    return _Sample(trace,kind,_label(kind,label))

@contextmanager
def kr_tick_io_wait_reason(reason):
    token=_wait.set(_label("KIS_WAIT",reason))
    try:
        yield
    finally:
        _wait.reset(token)

def current_kr_tick_wait_reason():
    return _wait.get()
