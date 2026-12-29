"""Bounded KR SQLAlchemy stopwatch evidence; no SQL, binds or broker data.

One serial runner thread and one caller-owned Engine only. Pool hold spans
include nested cursor work; never add them together. Queue wait BEFORE the
checkout event and worker-thread operations cannot be measured by these hooks.
"""
from __future__ import annotations

from collections import Counter
from math import isfinite
import re
from threading import get_ident
from time import monotonic

from sqlalchemy import event
from sqlalchemy.engine import Engine
from trader.kr.tick_io_trace import KRTickIOTrace
from trader.db.transaction_guards import KR_PB1_LOCAL_GUCS_SQL

_SQL_TYPES = frozenset(("SELECT","INSERT","UPDATE","DELETE","WITH","SET","BEGIN",
    "COMMIT","ROLLBACK","CREATE","ALTER","DROP","TRUNCATE","SHOW","EXPLAIN",
    "PRAGMA","VALUES","MERGE","CALL"))
_MAX_SAMPLES = 2048


def _sql_type(statement):
    # Inspect only the first alphabetic token, never retain any SQL/params.
    if not isinstance(statement,str):
        return "OTHER"
    # One exact guard-only function call is a timeout SET equivalent, not a
    # business SELECT. Do not inspect or retain any other SQL text/binds.
    if statement == KR_PB1_LOCAL_GUCS_SQL:
        return "SET"
    m=re.match(r"\s*([A-Za-z]+)",statement)
    value=m[1].upper() if m else ""
    return value if value in _SQL_TYPES else "OTHER"


class KRTickSQLTrace:
    """Scoped event listeners for the exact canonical Engine.

    Public SQLAlchemy hooks only. A listener on the original pool is removed
    after dispose/recreate (SQLAlchemy copies listener registrations). An
    inactive flag prevents even a failed detach from recording future work.
    """
    def __init__(self, engine, *, origin, enabled=True, max_samples=1024):
        self.engine=engine
        self.origin=origin
        self.requested=bool(enabled)
        self.max_samples=max(1,min(int(max_samples),_MAX_SAMPLES))
        self.owner=None
        self.active=False
        self.attached=[]
        self.samples=[]
        self.pending={}
        self.counts=Counter()
        self.sql_types=Counter()
        self.recording_errors=0
        self.dropped=0
        self.non_owner_events_ignored=0
        self.unpaired_end=0
        self.setup_error_type=None
        self.detach_errors=0
        self.started_sample_count=0
        self.io_trace=None

    def _safe(self, fn):
        def listener(*args, **kwargs):
            if not self.active:
                return
            if self.owner != get_ident():
                self.non_owner_events_ignored += 1
                return
            try:
                fn(*args, **kwargs)
            except Exception as exc:
                # An asynchronous SIGALRM raised in this hook must never
                # become an ordinary observer failure.
                if type(exc).__name__ == "TickTimeoutError":
                    raise
                self.recording_errors += 1
        return listener

    def _begin(self, kind, key, detail="NONE"):
        self.counts[kind+"_start"]+=1
        if kind=="cursor":
            self.sql_types[detail]+=1
        if self.started_sample_count>=self.max_samples:
            self.dropped+=1
            return
        token=(kind,key)
        if token in self.pending:
            self.recording_errors+=1
            return
        self.started_sample_count+=1
        self.pending[token]=(monotonic(),detail)

    def _end(self, kind, key, outcome="OK"):
        self.counts[kind+"_end"]+=1
        if outcome!="OK":
            self.counts[kind+"_error"]+=1
        prior=self.pending.pop((kind,key),None)
        if prior is None:
            self.unpaired_end+=1
            return
        start, detail=prior
        end=monotonic()
        if start<self.origin or end<start:
            self.recording_errors+=1
            return
        self.samples.append([kind, round((start-self.origin)*1000,3),
            round((end-start)*1000,3), outcome,detail])

    def _before_cursor(self, conn, cursor, statement, parameters, context, executemany):
        self._begin("cursor",id(context),_sql_type(statement))

    def _after_cursor(self, conn, cursor, statement, parameters, context, executemany):
        self._end("cursor",id(context))

    def _handle_error(self, exception_context):
        # Context may be missing for physical connect failure. It remains
        # unpaired connect evidence, never invent a successful checkout.
        context=getattr(exception_context,"execution_context",None)
        if context is not None:
            self._end("cursor",id(context),"ERROR")
        else:
            self.counts["non_cursor_error"]+=1

    def _do_connect(self, dialect, connection_record, cargs, cparams):
        # Observe without substituting the DBAPI constructor or inspecting
        # its connection arguments. Return None to preserve original driver.
        self._begin("do_connect_to_pool_connect",id(connection_record))

    def _pool_connect(self, dbapi_connection, connection_record):
        self._end("do_connect_to_pool_connect",id(connection_record))

    def _checkout(self, dbapi_connection, connection_record, connection_proxy):
        self._begin("checkout_hold",id(connection_record))

    def _checkin(self, dbapi_connection, connection_record):
        self._end("checkout_hold",id(connection_record))

    def __enter__(self):
        if (not self.requested or not isinstance(self.engine,Engine)
                or not isinstance(self.origin,(int,float)) or not isfinite(self.origin)):
            return self
        self.owner=get_ident()
        original_pool=self.engine.pool
        specs=(
            (self.engine,"before_cursor_execute",self._before_cursor),
            (self.engine,"after_cursor_execute",self._after_cursor),
            (self.engine,"handle_error",self._handle_error),
            (self.engine,"do_connect",self._do_connect),
            (original_pool,"connect",self._pool_connect),
            (original_pool,"checkout",self._checkout),
            (original_pool,"checkin",self._checkin),
        )
        try:
            for target,name,fn in specs:
                callback=self._safe(fn)
                event.listen(target,name,callback)
                self.attached.append((target,name,callback))
            self.active=True
            self.io_trace=KRTickIOTrace(self.origin, self.max_samples)
            self.io_trace.__enter__()
        except Exception as exc:
            if type(exc).__name__=="TickTimeoutError":
                self._detach()
                raise
            self.setup_error_type=type(exc).__name__
            self._detach()
        return self

    def _detach(self):
        self.active=False
        for target,name,callback in reversed(self.attached):
            try:
                event.remove(target,name,callback)
            except Exception as exc:
                if type(exc).__name__=="TickTimeoutError":
                    raise
                self.detach_errors+=1
        self.attached.clear()

    def __exit__(self, exc_type, exc, tb):
        try:
            if self.io_trace is not None:
                self.io_trace.__exit__(exc_type, exc, tb)
        finally:
            self._detach()
        return False

    def snapshot(self):
        # Counts and offsets are private diagnostics under the root trace's
        # run_id/SHA. None of the samples are stage-attributed: SQL and
        # connection lifetimes overlap one another and existing stage spans.
        return {
            "scope":"canonical_engine_serial_run_once_owner_thread",
            "enabled":self.requested and self.owner is not None and self.setup_error_type is None,
            "clock":"monotonic_tick_origin",
            "sample_schema":["kind","offset_ms","duration_ms","outcome","sql_type"],
            "samples":list(self.samples),
            "stage_attributed":False,
            "counts":dict(self.counts),"cursor_sql_type_counts":dict(self.sql_types),
            "sample_limit":self.max_samples,"dropped_starts":self.dropped,
            "unfinished_sampled_starts":len(self.pending),
            "unpaired_ends":self.unpaired_end,"non_owner_events_ignored":self.non_owner_events_ignored,
            "recording_errors":self.recording_errors,"setup_error_type":self.setup_error_type,
            "detach_errors":self.detach_errors,
            "checkout_wait_before_event_proven":False,
            "cursor_duration_excludes_fetch":True,
            "io_timing":self.io_trace.snapshot() if self.io_trace else {"enabled":False},
        }
