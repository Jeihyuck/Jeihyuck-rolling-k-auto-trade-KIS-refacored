"""Validation-only actual route phase profiling; no source or operational changes."""
from __future__ import annotations
from collections import Counter,defaultdict
from contextlib import ExitStack
import functools
import json
import os
import threading
import time
from unittest.mock import patch
import sqlalchemy as sa
from sqlalchemy import text

def ms():return time.perf_counter_ns()/1_000_000

def kind(sql):
    s=sql.lower();verb=s.lstrip().split(maxsplit=1)[0].upper()
    if "pg_catalog.pg_class" in s and ("pg_catalog.pg_namespace" in s or "pg_table_is_visible" in s):return "SCHEMA_HAS_TABLE_PROBE"
    if "pg_advisory_xact_lock" in s:return "ACCOUNT_ADVISORY_LOCK" if "us_account_reserve:" in s else "OTHER_ADVISORY_LOCK"
    if "us_stage4_reconcile_health" in s:return "STAGE4_CURRENT"
    if "trading_epochs" in s:return "CURRENT_EPOCH"
    if "us_execution_account_reservations" in s:return "ACCOUNT_RESERVATION"
    if "us_profit_capture_lifecycle" in s:return "TP_STAGE"
    if "us_execution_attempts" in s:return "EXECUTION_ATTEMPT"
    if "us_execution_claims" in s:return "EXECUTION_CLAIM"
    if "us_order_events" in s:return "ORDER_JOURNAL"
    if "us_order_intents" in s:return "ORDER_INTENT"
    if "us_orders" in s:return "ORDER_ROW"
    if "us_fills" in s:return "FILL"
    return verb+"_:OTHER"

class ForwardProfiler:
    def __init__(self,engine):
        assert engine.url.host in {"127.0.0.1","localhost"} and engine.url.database=="us_ci_amgn_original_buy_proof"
        self.e=engine;self.phase="BEFORE_ROUTE";self.active=False
        self.marks={};self.sql=defaultdict(lambda:defaultdict(list));self.commits=defaultdict(list);self.checkouts=defaultdict(list)
        self.methods=defaultdict(lambda:defaultdict(list));self.spans=[];self.profile_events=[];self.stack=ExitStack()
        self.pids=set();self.obs=[];self.errors=[];self.lock=threading.Lock();self.stop=threading.Event()
    def observe(self):
        observer=sa.create_engine(self.e.url,isolation_level="AUTOCOMMIT",pool_size=1,max_overflow=0)
        try:
            with observer.connect() as c:
                while not self.stop.wait(.003):
                    with self.lock:ids=list(self.pids)
                    if not ids or not self.active:continue
                    start=ms()
                    for row in c.execute(text("""SELECT pid,state,wait_event_type,wait_event,cardinality(pg_blocking_pids(pid)) AS blockers
                         FROM pg_stat_activity WHERE pid=ANY(CAST(:ids AS integer[]))"""),{"ids":ids}).mappings():
                        self.obs.append((start,ms(),self.phase,str(row["state"]),str(row["wait_event_type"]),
                            str(row["wait_event"]),int(row["blockers"] or 0)))
        except BaseException as exc:self.errors.append(type(exc).__name__)
        finally:observer.dispose()
    def before_sql(self,conn,cur,stmt,params,ctx,many):
        if not self.active:return
        k=kind(stmt);phase=self.phase
        # Instrument actual local DB wait separately; 0ms default, no synthetic
        # driver timings interpreted as production. Optional equal imposed
        # round-trip delay for sensitivity, applied only in tracked callback.
        imposed=int(os.getenv("FORWARD_PROFILE_DELAY_MS","0")) if phase in {"pre_http_callback_started","claim_submitted"} else 0
        p0=ms()
        if imposed:time.sleep(imposed/1000.)
        with self.lock:self.pids.add(conn.connection.driver_connection.get_backend_pid())
        ctx._forward_probe=(p0,ms(),k,phase,imposed)
    def after_sql(self,conn,cur,stmt,params,ctx,many):
        item=getattr(ctx,"_forward_probe",None)
        if item:
            a,b,k,phase,imposed=item;end=ms()
            self.sql[phase][k].append({"actual_sql_ms":end-b,"fixture_delay_ms":b-a if imposed else 0.})
            self.spans.append((b,end,phase,"SQL:"+k))
    def wrap(self,obj,name,*,prefix=None):
        original=getattr(obj,name,None)
        if not callable(original):return
        label=(prefix or getattr(obj,"__name__",type(obj).__name__))+"."+name
        @functools.wraps(original)
        def measured(*args,**kw):
            if not self.active:return original(*args,**kw)
            start=ms();phase=self.phase;ok=False
            try:
                ret=original(*args,**kw);ok=True;return ret
            finally:
                end=ms()
                self.methods[phase][label].append({"ms":end-start,"completed":ok})
                self.spans.append((start,end,phase,"METHOD:"+label))
        self.stack.enter_context(patch.object(obj,name,measured))
    def __enter__(self):
        from trader.us.execution import order_router,authoritative_reconcile_worker as worker,order_journal,account_authority
        from trader.us.execution.submit_latency_trace import OrderRouteLatency
        from trader.us.db import repos
        def phase_mark(orig):
            @functools.wraps(orig)
            def mark(obj,phase):
                stamp=orig(obj,phase)
                if phase=="route_started":
                    self.active=True
                if self.active:
                    self.phase=phase;self.marks[phase]=ms()
                if phase=="ack_journal_saved":self.active=False
                return stamp
            return mark
        self.stack.enter_context(patch.object(OrderRouteLatency,"mark",phase_mark(OrderRouteLatency.mark)))
        for obj,names,prefix in (
          (worker,("read_worker_health","_read_current_practice_worker_health"),"Stage4"),
          (account_authority.AccountExecutionAuthority,("assert_reserved_submit_authority","assert_submitted_http_authority","_assert_submit_authority","acquire_lease","reserve","release_lease"),"Account"),
          (repos,("verify_us_tp_claim_stage_at_http_boundary","record_execution_action_observation","reserve_us_profit_capture_stage_after_claim","claim_execution_action","_us_execution_claim_scope","_active_us_epoch","append_us_order_event"),"Repo"),
          (order_journal,("append_order_event",),"Journal"),
          (order_router,("_verify_tp_quote_before_submit_with_one_refresh","_verify_current_tp_submit_authority","_read_tp_created_refresh_quote","_refresh_expired_submitted_tp_quote_once","_tp_decision_fresh_for_native_http","_tp_live_quote_threshold_proven"),"Router"),
        ):
            for name in names:self.wrap(obj,name,prefix=prefix)
        def dbwrap(fn,target,label):
            @functools.wraps(fn)
            def call(*a,**kw):
                if not self.active:return fn(*a,**kw)
                start=ms();phase=self.phase
                try:return fn(*a,**kw)
                finally:
                    end=ms();target[phase].append(end-start);self.spans.append((start,end,phase,label))
            return call
        self.stack.enter_context(patch.object(self.e.dialect,"do_commit",dbwrap(self.e.dialect.do_commit,self.commits,"DBAPI_COMMIT")))
        self.stack.enter_context(patch.object(self.e.pool,"connect",dbwrap(self.e.pool.connect,self.checkouts,"POOL_CHECKOUT")))
        sa.event.listen(self.e,"before_cursor_execute",self.before_sql)
        sa.event.listen(self.e,"after_cursor_execute",self.after_sql)
        self.thread=threading.Thread(target=self.observe,daemon=True);self.thread.start()
        return self
    def __exit__(self,*args):
        self.active=False;self.stop.set();self.thread.join(3)
        sa.event.remove(self.e,"before_cursor_execute",self.before_sql)
        sa.event.remove(self.e,"after_cursor_execute",self.after_sql)
        self.stack.close()
        assert not self.thread.is_alive() and not self.errors,self.errors
    def result(self):
        marks=self.marks
        def diff(a,b):return marks[b]-marks[a] if a in marks and b in marks else None
        def observations(phase):
            records=[r for r in self.obs if r[2]==phase]
            return dict(count=len(records),waits=dict(Counter(str((x[3],x[4],x[5],x[6])) for x in records)),
                blocked=sum(x[6]>0 or x[4]=="Lock" for x in records))
        phases=("pre_http_callback_started","claim_submitted")
        return dict(route_to_boundary_ms=diff("route_started","broker_boundary"),
            callback_to_submitted_ms=diff("pre_http_callback_started","claim_submitted"),
            submitted_to_boundary_ms=diff("claim_submitted","broker_boundary"),
            phase_sql={phase:{k:dict(count=len(v),wall_ms=sum(x["actual_sql_ms"] for x in v),
                    fixture_ms=sum(x["fixture_delay_ms"] for x in v)) for k,v in self.sql.get(phase,{}).items()} for phase in phases},
            phase_commits={phase:dict(count=len(self.commits.get(phase,[])),wall_ms=sum(self.commits.get(phase,[]))) for phase in phases},
            phase_checkouts={phase:dict(count=len(self.checkouts.get(phase,[])),wall_ms=sum(self.checkouts.get(phase,[]))) for phase in phases},
            methods={phase:{k:dict(count=len(v),inclusive_wall_ms=sum(x["ms"] for x in v),all_completed=all(x["completed"] for x in v))
                   for k,v in self.methods.get(phase,{}).items()} for phase in phases},
            phase_waits={phase:observations(phase) for phase in phases},
            no_ms_double_sum="method spans are inclusive/nested; SQL/commit/checkout separate")
