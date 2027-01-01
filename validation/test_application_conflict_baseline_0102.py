"""Current application INSERT conflict diagnostic only.
Actual approved native KR/US receipt paths, original prepared US BUY/SELL,
and original 40-current-receipt isolated replay. No source edits or KIS auth.
"""
import os,json,unittest
from time import perf_counter_ns,thread_time_ns
from collections import Counter
from threading import Thread,Event
from time import monotonic,sleep
from contextlib import contextmanager
from unittest.mock import patch
import sqlalchemy as sa
from trader.settlement.schema import applications,evidence
from test_native_final_send_profile import ActualProfile
from test_us_current_receipt_oversize import Oversize
from test_us_prepared_lifecycle import PreparedLifecycle

class AppTrace:
    def __init__(self,engine):
        self.engine=engine;self.active={};self.pending={};self.rows=[]
    def before(self,conn,cur,stmt,params,ctx,many):
        u=stmt.lstrip().upper();op=u.split(None,1)[0]
        app=applications.name.upper() in u;ev=evidence.name.upper() in u
        k=id(conn)
        if op=="INSERT" and app and "ON CONFLICT DO NOTHING" in u:
            assert k not in self.active and conn.in_transaction()
            self.active[k]=dict(start=perf_counter_ns(),cpu=thread_time_ns(),tx=id(conn.get_transaction()),sql=[])
        row=self.active.get(k)
        if row is None:return
        assert id(conn.get_transaction())==row["tx"]
        if app and op=="INSERT":label="app_insert"
        elif app and op=="SELECT" and "FOR UPDATE" in u:label="app_locked"
        elif app and op=="UPDATE":label="app_update"
        elif ev and op=="SELECT":label="evidence_read"
        elif ev and op=="INSERT":label="evidence_insert"
        else:label="other"
        self.pending[id(ctx)]=(row,label,op,"FOR UPDATE" in u,perf_counter_ns())
    def after(self,conn,cur,stmt,params,ctx,many):
        data=self.pending.pop(id(ctx),None)
        if data is None:return
        row,label,op,lock,t=data
        row["sql"].append(dict(label=label,op=op,lock=lock,ms=(perf_counter_ns()-t)/1e6,rowcount=cur.rowcount))
    def finish(self,conn,success):
        row=self.active.pop(id(conn),None)
        if row is None:return
        row["commit_event"]=success;row["ms"]=(perf_counter_ns()-row.pop("start"))/1e6
        row["cpu_ms"]=(thread_time_ns()-row.pop("cpu"))/1e6
        row.pop("tx")
        self.rows.append(row)
        for k in tuple(self.pending):
            if self.pending[k][0] is row:self.pending.pop(k)
    def commit(self,conn):self.finish(conn,True)
    def rollback(self,conn):self.finish(conn,False)
    @contextmanager
    def installed(self):
        hooks=(("before_cursor_execute",self.before),("after_cursor_execute",self.after),("commit",self.commit),("rollback",self.rollback))
        for event,fn in hooks:sa.event.listen(self.engine,event,fn)
        try:yield
        finally:
            for event,fn in hooks:sa.event.remove(self.engine,event,fn)
    def summarize(self,count,applications_count,aborted=0):
        assert not self.active
        rows=[r for r in self.rows if r["commit_event"]]
        assert len(rows)==count,(len(rows),count)
        assert len(self.rows)-len(rows)==aborted
        ins=[]
        for row in rows:
            app=[x for x in row["sql"] if x["label"]=="app_insert"]
            assert len(app)==1 and app[0]["rowcount"] in (0,1)
            assert sum(x["label"]=="app_locked" for x in row["sql"])==1
            assert next(x for x in row["sql"] if x["label"]=="app_locked")["rowcount"]==1
            assert sum(x["label"]=="app_update" for x in row["sql"])==1
            assert sum(x["label"]=="evidence_read" for x in row["sql"])==1
            assert sum(x["label"]=="evidence_insert" for x in row["sql"])==1
            assert next(x for x in row["sql"] if x["label"]=="evidence_insert")["rowcount"]==1
            ins.append(app[0]["rowcount"])
        assert sum(ins)==applications_count
        compact=[]
        for row in self.rows:
            total=row["sql"]
            compact.append(dict(commit_event=row["commit_event"],ms=row["ms"],cpu_ms=row["cpu_ms"],
                total_sql=len(total),lock_sql=sum(x["lock"] for x in total),
                dml=sum(x["op"] in ("INSERT","UPDATE","DELETE") for x in total),
                other_sql_ms=sum(x["ms"] for x in total if x["label"]=="other"),
                sql=[x for x in total if x["label"]!="other"]))
        return dict(commits=count,aborted=aborted,new=sum(ins),conflict=len(ins)-sum(ins),attempts=compact)

class NativeApplicationProfile(ActualProfile):
    def exercise_profile(self,n):
        mode=os.environ["CC_V4_APPLICATION_MODE"];slot=int(os.getenv("CC_V4_APPLICATION_SLOT","0"))
        assert mode in ("plain","profile","crash","lock")
        trace=AppTrace(self.engine);t=perf_counter_ns();self._crash=mode=="crash";self._faulted=False;self._lock_case=mode=="lock";self._lock_record=None
        if mode=="plain":super().exercise_profile(n);end=perf_counter_ns();detail=None
        else:
            with trace.installed():super().exercise_profile(n)
            end=perf_counter_ns();detail=trace.summarize(2*n,n,int(self._crash))
            if self._lock_case:assert self._lock_record is not None and self._lock_record["edge"]
            if self._crash:
                assert self._faulted
                bad=next(x for x in detail["attempts"] if not x["commit_event"])
                assert [r["rowcount"] for r in bad["sql"] if r["label"]=="app_insert"]==[1]
        print("APPLICATION_NATIVE_BASELINE "+json.dumps(dict(market=self.scope.market,n=n,mode=mode,slot=slot,
            lifecycle_wall=(end-t)/1e6,orders=n,receipts=2*n,duplicate=0,
            controlled_lock=self._lock_record,trace=detail,synthetic_source=True,auth=False)),flush=True)
    def settle(self,link,i):
        if self._lock_case and self._lock_record is None:return self.locked_settle(link,i)
        if not self._crash or self._faulted:return super().settle(link,i)
        attr="drain_sell" if self.scope.market=="KR" else "drain"
        original=getattr(self.rt.receipts,attr)
        def snapshot():
            with self.engine.connect() as db:
                tables=(self.g.reservations,self.g.actions,self.g.attempts,self.g.custody,
                    self.g.ack_bindings,self.g.receipts,self.g.dispatch_journal,self.buy.cash,applications,evidence)
                return {t.name:sorted((dict(r) for r in db.execute(sa.select(t)).mappings().all()),key=repr) for t in tables}
        def crashing(d,*a,**kw):
            if self._faulted:return original(d,*a,**kw)
            before=snapshot();assert any(x["digest"]==d and x["state"]=="PENDING" for x in before[self.g.receipts.name])
            fired=[]
            def fault(conn,cur,stmt,params,ctx,many):
                if stmt.lstrip().upper().startswith("UPDATE "+applications.name.upper()):
                    fired.append(True);raise RuntimeError("isolated application watermark fault after UPDATE")
            sa.event.listen(self.engine,"after_cursor_execute",fault)
            try:
                with self.assertRaisesRegex(RuntimeError,"isolated application watermark fault"):
                    original(d,*a,**kw)
            finally:sa.event.remove(self.engine,"after_cursor_execute",fault)
            assert fired==[True] and snapshot()==before
            self._faulted=True
            return original(d,*a,**kw)
        with patch.object(self.rt.receipts,attr,crashing):return super().settle(link,i)

    def locked_settle(self,link,i):
        attr="drain_sell" if self.scope.market=="KR" else "drain"
        original=getattr(self.rt.receipts,attr);seen=[]
        def controlled(d,*a,**kw):
            if d in seen or self._lock_record is not None:return original(d,*a,**kw)
            seen.append(d)
            if len(seen)==1:return original(d,*a,**kw)
            # Existing positive partial application already committed. Hold
            # that actual row; observe where full receipt's own backend waits.
            client=link[2];holder=self.engine.connect();tx=holder.begin()
            hp=holder.connection.driver_connection.get_backend_pid()
            row=holder.execute(sa.select(applications).where(applications.c.client_order_key==client).with_for_update()).mappings().one()
            assert row["applied_qty"]==4
            entered=Event();worker_pid=[];statements=[];out=[];errors=[];thread=None
            def observe(conn,cur,stmt,params,ctx,many):
                if conn.connection.driver_connection.get_backend_pid()==hp:return
                u=stmt.lstrip().upper()
                if applications.name.upper() in u and (u.startswith("INSERT") or ("SELECT" in u and "FOR UPDATE" in u)):
                    if not worker_pid:worker_pid.append(conn.connection.driver_connection.get_backend_pid());entered.set()
                    if conn.connection.driver_connection.get_backend_pid()==worker_pid[0]:
                        statements.append("APP_INSERT" if u.startswith("INSERT") else "APP_SELECT_FOR_UPDATE")
            def work():
                try:out.append(original(d,*a,**kw))
                except BaseException as e:errors.append(e)
            try:
                sa.event.listen(self.engine,"before_cursor_execute",observe)
                thread=Thread(target=work,daemon=True);thread.start();assert entered.wait(3)
                stop=monotonic()+2;edge=False;started=perf_counter_ns()
                with self.engine.connect() as monitor:
                    while monotonic()<stop:
                        edge=hp in monitor.execute(sa.text("SELECT pg_blocking_pids(:p)"),dict(p=worker_pid[0])).scalar_one()
                        if edge:break
                        sleep(.01)
                    assert edge
                    # Ordinary read sees committed partial, no premature delta.
                    assert monitor.execute(sa.select(applications.c.applied_qty).where(applications.c.client_order_key==client)).scalar_one()==4
                before_release=perf_counter_ns();blocked=statements[-1]
                tx.commit();thread.join(5);assert not thread.is_alive() and not errors and out==["APPLIED"],errors
                self._lock_record=dict(edge=True,blocked_statement=blocked,hold_after_worker_ms=(before_release-started)/1e6,old_qty=4,
                    exact_full=True)
                return out[0]
            finally:
                if tx.is_active:tx.rollback()
                if thread is not None:thread.join(5)
                sa.event.remove(self.engine,"before_cursor_execute",observe);holder.close()
        with patch.object(self.rt.receipts,attr,controlled):return super().settle(link,i)

class PreparedApplicationProfile(PreparedLifecycle):
    def test_prepared_application_path(self):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]);mode=os.environ["CC_V4_APPLICATION_MODE"]
        trace=AppTrace(self.engine);t=perf_counter_ns()
        if mode=="plain":self.exercise(n);end=perf_counter_ns();detail=None
        else:
            with trace.installed():self.exercise(n)
            end=perf_counter_ns();detail=trace.summarize(4,2)
        print("APPLICATION_PREPARED_BASELINE "+json.dumps(dict(n=n,mode=mode,slot=int(os.getenv("CC_V4_APPLICATION_SLOT","0")),
            lifecycle_wall=(end-t)/1e6,orders=2,receipts=4,duplicate=0,trace=detail,synthetic_source=True,auth=False)),flush=True)

class OversizeApplicationProfile(Oversize):
    def test_oversize_application_path(self):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]);mode=os.environ["CC_V4_APPLICATION_MODE"];recovery=os.environ["CC_V4_APPLICATION_RECOVERY"]
        assert mode in ("plain","profile") and recovery in ("default","configured")
        self.setup_us(n);trace=AppTrace(self.engine);t=perf_counter_ns()
        try:
            if mode=="plain":self.burst40(n,recovery);end=perf_counter_ns();detail=None
            else:
                with trace.installed():self.burst40(n,recovery)
                end=perf_counter_ns();detail=trace.summarize(40+2*(n-1),n)
            print("APPLICATION_OVERSIZE_BASELINE "+json.dumps(dict(n=n,mode=mode,recovery=recovery,
                lifecycle_wall=(end-t)/1e6,orders=n,receipts=40+2*(n-1),duplicate=0,
                trace=detail,synthetic_source=True,auth=False)),flush=True)
        finally:self.wire_end();self.cleanup_case()
