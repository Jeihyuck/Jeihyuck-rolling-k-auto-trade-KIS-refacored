"""Validation-only exact ACK interval profiler on actual isolated native fixture.

No query parameters or actual broker auth. Main-thread wall/CPU and cursor
intervals plus a read-only local PG wait witness only for calls >30ms. The
instrumented interval is not a replacement for prior raw performance.
"""
from hashlib import sha256
import re
import sys
import gc
from threading import Thread,Event,get_ident
from unittest.mock import patch
import trader.compact_core_v4.original_ack_identity as ack_identity
from time import perf_counter_ns,thread_time_ns
from collections import Counter
import sqlalchemy as sa
import psycopg2


def profile_ack_interval(engine,call):
    if engine.dialect.name!="postgresql":raise AssertionError("local isolated PG only")
    state={"start":None,"stop":None,"backend":(0,None),"txn":0};events=[];queries=[];pending={};witness=[];errors=[]
    main_ident=get_ident();gc_starts={};gc_events=[];alias_events=[]
    original_gc_enabled=gc.isenabled();original_gc_threshold=gc.get_threshold();original_gc_callbacks=tuple(gc.callbacks)
    native_alias=ack_identity.original_ack_filter
    def gc_observed(phase,info):
        if state["start"] is None or state["stop"] is not None:return
        thread=get_ident();generation=info["generation"];key=(thread,generation)
        now=perf_counter_ns();cpu=thread_time_ns()
        if phase=="start":
            gc_starts[key]=(now,cpu)
        elif phase=="stop":
            started=gc_starts.pop(key,None)
            if started is not None:
                t0,c0=started
                gc_events.append(dict(generation=generation,main_thread=thread==main_ident,
                    start_ms=(t0-state["start"])/1e6,end_ms=(now-state["start"])/1e6,
                    wall_ms=(now-t0)/1e6,thread_cpu_ms=(cpu-c0)/1e6,
                    collected=info.get("collected"),uncollectable=info.get("uncollectable")))
    def alias_timed(table,key):
        t0=perf_counter_ns();c0=thread_time_ns()
        try:return native_alias(table,key)
        finally:
            t1=perf_counter_ns();c1=thread_time_ns()
            alias_events.append(dict(start_ms=(t0-state["start"])/1e6,end_ms=(t1-state["start"])/1e6,
                wall_ms=(t1-t0)/1e6,thread_cpu_ms=(c1-c0)/1e6))
    ready=Event();begun=Event();done=Event()
    # Probe opened outside timed call, read-only autocommit fresh snapshots.
    monitor=psycopg2.connect(host="127.0.0.1",port=5432,user="postgres",password="postgres",dbname="cc_v4_isolated")
    monitor.set_session(readonly=True,autocommit=True)
    with monitor.cursor() as cur:
        cur.execute("SELECT current_database(),current_user,current_setting('transaction_read_only')")
        assert cur.fetchone()==("cc_v4_isolated","postgres","on")
    def relative(ns):return (ns-state["start"])/1e6
    def watch():
        ready.set();begun.wait()
        if done.wait(.030):return
        try:
            with monitor.cursor() as cur:
                while not done.is_set() and len(witness)<128:
                    txn,pid=state["backend"];before=perf_counter_ns()
                    if pid is None:
                        witness.append(dict(at_ms=relative(before),backend_seen=False,checkout_ordinal=txn))
                    else:
                        cur.execute("SELECT state,wait_event_type,wait_event FROM pg_stat_activity WHERE pid=%s",(pid,))
                        row=cur.fetchone();after=perf_counter_ns()
                        witness.append(dict(at_ms=relative(before),sampling_ms=(after-before)/1e6,backend_seen=True,checkout_ordinal=txn,still_current=state["backend"]==(txn,pid),
                            active=row[0] if row else None,wait_type=row[1] if row else None,wait_event=row[2] if row else None))
                    done.wait(.005)
        except Exception as exc:errors.append(type(exc).__name__)
    def stamp(kind):
        if state["start"] is not None:events.append(dict(kind=kind,checkout_ordinal=state["txn"],at_ms=relative(perf_counter_ns())))
    def checkout(dbapi_connection,connection_record,proxy):
        state["txn"]+=1;state["backend"]=(state["txn"],dbapi_connection.get_backend_pid());stamp("checkout")
    def checkin(dbapi_connection,connection_record):stamp("checkin");state["backend"]=(state["txn"],None)
    def begin(conn):stamp("begin")
    def commit(conn):stamp("commit_event_before_dbapi_commit")
    def rollback(conn):stamp("rollback")
    def before(conn,cursor,statement,params,context,executemany):
        if executemany:raise AssertionError("unexpected ACK executemany")
        wanted={"_bind_ack","_locked_scope","_reservation","record_observation","_locked","_linked",
            "_record","_update","_recompute"};f=sys._getframe();names=[]
        while f:
            if f.f_code.co_name in wanted:names.append(f.f_code.co_name)
            f=f.f_back
        path=">".join(reversed(names)) or "other"
        shape=re.sub(r"\s+"," ",statement).strip()
        kind=shape.split(" ",1)[0].upper()
        if kind not in ("SELECT","INSERT","UPDATE"):raise AssertionError("unexpected isolated ACK query kind")
        pending[id(context)]=(perf_counter_ns(),thread_time_ns(),kind,sha256(shape.encode()).hexdigest()[:12],path,state["txn"])
    def after(conn,cursor,statement,params,context,executemany):
        end=perf_counter_ns();cpu=thread_time_ns();started,cpustart,kind,shape,path,txn=pending.pop(id(context))
        queries.append(dict(kind=kind,shape=shape,path=path,checkout_ordinal=txn,start_ms=relative(started),end_ms=relative(end),
            cursor_wall_ms=(end-started)/1e6,cursor_thread_cpu_ms=(cpu-cpustart)/1e6,
            reported_rowcount=cursor.rowcount if type(cursor.rowcount) is int and cursor.rowcount>=0 else None))
    hooks=[(engine.pool,"checkout",checkout),(engine.pool,"checkin",checkin),(engine,"begin",begin),
        (engine,"commit",commit),(engine,"rollback",rollback),(engine,"before_cursor_execute",before),(engine,"after_cursor_execute",after)]
    for obj,event,fn in hooks:sa.event.listen(obj,event,fn)
    worker=Thread(target=watch,name="isolated-ack-pg-wait-diagnostic",daemon=True)
    worker.start();ready.wait()
    gc.callbacks.append(gc_observed)
    alias_patch=patch.object(ack_identity,"original_ack_filter",new=alias_timed)
    alias_patch.start()
    state["start"]=perf_counter_ns();cpu=thread_time_ns();begun.set()
    try:
        result=call()
        end=perf_counter_ns();thread_cpu=thread_time_ns()-cpu;state["stop"]=end
    finally:
        alias_patch.stop()
        gc.callbacks.remove(gc_observed)
        done.set();worker.join(timeout=3)
        if worker.is_alive():
            monitor.cancel();worker.join(timeout=3)
        monitor.close()
        for obj,event,fn in reversed(hooks):sa.event.remove(obj,event,fn)
    wall=relative(end)
    kinds=Counter(e["kind"] for e in events)
    if pending or not queries or kinds!=Counter({"checkout":2,"begin":2,"rollback":1,"commit_event_before_dbapi_commit":1,"checkin":2}):
        print("US_ACK_DIAGNOSTIC_TRACE_INVALID",dict(events=dict(kinds),sql_count=len(queries),pending=len(pending)),flush=True)
        raise AssertionError("unexpected exact ACK transaction trace")
    if gc.isenabled()!=original_gc_enabled or gc.get_threshold()!=original_gc_threshold or tuple(gc.callbacks)!=original_gc_callbacks or len(alias_events)!=1:
        raise AssertionError("diagnostic changed GC state or exact one native alias builder")
    total_cursor=sum(x["cursor_wall_ms"] for x in queries)
    return result,dict(wall_ms=wall,main_thread_cpu_ms=thread_cpu/1e6,
        gc_events=gc_events,gc_unfinished_observation_count=len(gc_starts),
        gc_mode_enabled=original_gc_enabled,gc_threshold=list(original_gc_threshold),gc_state_unchanged=True,
        alias_builder=alias_events[0],
        wall_minus_thread_cpu_ms=wall-thread_cpu/1e6,cursor_wall_total_ms=total_cursor,
        noncursor_wall_residual_ms=wall-total_cursor,sql_count=len(queries),sql=queries,events=events,
        witness=witness,witness_errors=errors,threshold_ms=30,diagnostic_only=True,
        no_server_only_timing_claim=True,no_unobserved_scheduler_or_lock_cause=True)
