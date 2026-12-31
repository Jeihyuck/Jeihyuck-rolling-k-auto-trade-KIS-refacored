"""Validation-only exact PG15 attribution of KR canonical HOLD lock refusals.

No source, policy or timeout changes. An original concurrent fixture assertion
may fail and is retained as diagnostic outcome, never a passing trading gate.
"""
from collections import Counter
from threading import Event,Lock,Thread,current_thread
from time import monotonic
from unittest.mock import patch
import sys,os,json,psycopg2
import sqlalchemy as sa
import hold_lane_blocker_fixture as fixture


def stack():
    out=[];f=sys._getframe(1)
    while f:
        path=f.f_code.co_filename
        if "/trader/compact_core_v4/" in path:
            out.append(path.rsplit("/",1)[-1]+":"+f.f_code.co_name)
        f=f.f_back
    return out[:9]


class Trace:
    def __init__(self,engine):
        self.engine=engine;u=engine.url
        if (u.host not in ("127.0.0.1","localhost") or u.database!="cc_v4_isolated"
            or os.getenv("V4_DISPOSABLE_CI_SCHEMA")!="1" or os.getenv("GITHUB_ACTIONS")!="true"):
            raise ValueError("isolated disposable PG only")
        self.guard=Lock();self.stop=Event();self.waiting={};self.held={};self.samples=[];self.errors=[];self.completed=[]
        self.conn=psycopg2.connect(host=u.host,port=u.port or 5432,dbname=u.database,user=u.username,password=u.password)
        self.conn.autocommit=True
        self.thread=Thread(target=self.sample,daemon=True)
        self.callbacks=[("before_cursor_execute",self.before),("after_cursor_execute",self.after),
            ("handle_error",self.error),("commit",self.end),("rollback",self.end)]
        for name,fn in self.callbacks:sa.event.listen(engine,name,fn)
        self.thread.start()
    @staticmethod
    def pid(conn):
        return conn.connection.driver_connection.get_backend_pid()
    def before(self,conn,cursor,sql,parameters,context,many):
        if "cc_v4_iso_decision_lane" not in sql or "FOR UPDATE" not in sql.upper():return
        pid=self.pid(conn);record=dict(pid=pid,thread=current_thread().name,stack=stack(),start=monotonic())
        with self.guard:self.waiting[pid]=record
    def after(self,conn,cursor,sql,parameters,context,many):
        if "cc_v4_iso_decision_lane" not in sql or "FOR UPDATE" not in sql.upper():return
        pid=self.pid(conn);now=monotonic()
        with self.guard:
            rec=self.waiting.pop(pid,None)
            if rec is not None:
                rec=dict(rec,acquired=now,wait_ms=(now-rec["start"])*1000)
                self.held[pid]=rec
    def end(self,conn):
        pid=self.pid(conn);now=monotonic()
        with self.guard:
            rec=self.held.pop(pid,None)
            if rec is not None:self.completed.append(dict(rec,held_ms=(now-rec["acquired"])*1000))
            self.waiting.pop(pid,None)
    def error(self,ctx):
        state=getattr(ctx.original_exception,"pgcode",None) or getattr(ctx.original_exception,"sqlstate",None)
        if state!="55P03" or ctx.connection is None:return
        pid=self.pid(ctx.connection);now=monotonic()
        with self.guard:
            rec=self.waiting.pop(pid,None)
            if rec is not None:
                matches=[x for x in self.samples if x["waiter"]==pid and x["sample_at"]>=rec["start"] and x["sample_at"]<=now]
                self.errors.append(dict(rec,sqlstate=state,wait_ms=(now-rec["start"])*1000,blocker_samples=matches[-8:]))
    def sample(self):
        with self.conn.cursor() as cur:
            while not self.stop.is_set():
                with self.guard:waiters=dict(self.waiting);owners=dict(self.held)
                if waiters:
                    try:
                        cur.execute("""SELECT pid,pg_blocking_pids(pid),wait_event_type,wait_event,state
                            FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()""")
                        status={row[0]:row[1:] for row in cur.fetchall()}
                        samples=[]
                        for pid,w in waiters.items():
                            blockers=status.get(pid,([],None,None,None))[0]
                            if not blockers:continue
                            roots=set();pending=list(blockers);visited=set()
                            while pending:
                                p=pending.pop()
                                if p in visited:continue
                                visited.add(p);nextp=status.get(p,([],None,None,None))[0]
                                if nextp:pending.extend(nextp)
                                else:roots.add(p)
                            at=monotonic()
                            for root in roots:
                                owner=owners.get(root,{})
                                samples.append(dict(waiter=pid,blockers=list(blockers),root=root,sample_at=at,
                                    actual_wait=status.get(pid,([],None,None,None))[1:3],
                                    owner_thread=owner.get("thread"),owner_stack=owner.get("stack"),
                                    owner_held_ms=(at-owner["acquired"])*1000 if owner.get("acquired") is not None else None))
                        with self.guard:self.samples.extend(samples)
                    except psycopg2.Error:pass
                self.stop.wait(.0015)
    def finish(self):
        self.stop.set();self.thread.join(3);self.conn.close()
        for name,fn in self.callbacks:sa.event.remove(self.engine,name,fn)
    def report(self,failed,missing,err):
        with self.guard:
            owners=Counter(tuple(x.get("owner_stack") or ()) for e in self.errors for x in e["blocker_samples"])
            waiters=Counter(tuple(e["stack"]) for e in self.errors)
            held=sorted(((x["held_ms"],x["thread"],x["stack"]) for x in self.completed),reverse=True,key=lambda x:x[0])
            records=[dict(thread=e["thread"],stack=e["stack"],sqlstate=e["sqlstate"],wait_ms=e["wait_ms"],
                blocker_samples=[{k:v for k,v in m.items() if k!="sample_at"} for m in e["blocker_samples"]]) for e in self.errors]
        print("KR_HOLD_LANE_ATTRIBUTION",json.dumps(dict(original_gate_failed=failed,missing=missing,error_type=err,
            lock_refusals=len(records),sample_count=len(self.samples),waiters=[(list(k),v) for k,v in waiters.items()],
            blockers=[(list(k),v) for k,v in owners.items()],max_completed_holds=held[:12],errors=records[:30])),flush=True)


class HoldLaneDiagnostic(fixture.OwnedCloseFixture):
    def probe(self):
        from test_owned_kr_session_driver import OwnedKRDriver
        original=OwnedKRDriver.prepare;traces=[];handles=[]
        def attach(h,*args,**kwargs):
            result=original(h,*args,**kwargs);handles.append(h);traces.append(Trace(h.engine));return result
        failed=False;missing=[];error=None
        try:
            with patch.object(OwnedKRDriver,"prepare",attach):
                try:v=self.setup_kr(False)
                except AssertionError as exc:
                    failed=True;error=type(exc).__name__
                    h=handles[-1]
                    if hasattr(h,"driver"):
                        health=h.driver.health()
                        missing=[(s,v) for s,v in health["protection_status"].items() if "UNVERIFIED" in v]
                    # The unchanged original assertion failed; never call
                    # this a passing concurrent gate. Capture attribution.
                else:self.assertEqual("STOPPED",v["driver"].stop(timeout=10).status)
        finally:
            if handles and hasattr(handles[-1],"driver"):
                handles[-1].driver.stop(timeout=10)
            for trace in traces:
                trace.finish();trace.report(failed,missing,error)
        self.assertEqual(1,len(traces))
    def test_probe_1(self):self.probe()
    def test_probe_2(self):self.probe()
    def test_probe_3(self):self.probe()
    def test_probe_4(self):self.probe()
