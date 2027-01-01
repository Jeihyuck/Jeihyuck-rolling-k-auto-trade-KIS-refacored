"""Actual first-time PENDING native US receipt drain phase baseline.
No product edits or reusing any source/result/connection for authority.
"""
import os,json,time,io,contextlib,statistics,math,re
from collections import Counter
from unittest.mock import patch
import sqlalchemy as sa
from trader.compact_core_v4.us_receipt_runtime import IsolatedUSReceiptRuntime
from trader.compact_core_v4 import settlement_inbox as sellmod,buy_settlement_inbox as buymod
from test_us_sell_cash_full_account_0102 import SellCashBaseline
from trader.settlement.schema import applications,evidence
from hashlib import sha256

def ns():return time.perf_counter_ns()
def ms(t):return (ns()-t)/1e6
def stats(x):
    x=sorted(x)
    return dict(mean=statistics.mean(x),p95=x[math.ceil(.95*len(x))-1],max=max(x))
def canon(x):return json.dumps(x,default=str,sort_keys=True,separators=(",",":"))
class DrainTrace:
    def __init__(self,engine,g):
        self.engine=engine;self.g=g;self.active=None;self.rows=[];self.visited=Counter()
    def phase(self):return self.active["phase"][-1]
    def checkout(self,*a):
        if self.active is not None:self.active["checkout"][self.phase()]+=1
    def before(self,conn,cursor,stmt,params,ctx,many):
        if self.active is not None:ctx._drain_trace_start=ns()
    def after(self,conn,cursor,stmt,params,ctx,many):
        if self.active is None:return
        s=" ".join(stmt.lower().split());end=ns()
        kind=self.phase()
        self.active["sql"][kind].append(dict(ms=(end-ctx._drain_trace_start)/1e6,op=s.split()[0],rows=cursor.rowcount))
        if s.startswith("select") and re.search(r"\bfrom "+re.escape(self.g.writer.name)+r"\b",s) and "for update" in s:
            self.active["writer_starts"].setdefault((conn,conn.get_transaction()),end)
    def finish(self,conn,kind):
        if self.active is None:return
        start=self.active["writer_starts"].pop((conn,conn.get_transaction()),None)
        if start is not None:self.active["writer"].append(dict(outcome=kind,ms=ms(start)))
    def commit(self,c):self.finish(c,"commit")
    def rollback(self,c):self.finish(c,"rollback")
    def outer(self,old):
        def wrapped(runtime,digest,*args,**kw):
            if runtime.engine is not self.engine:return old(runtime,digest,*args,**kw)
            assert self.active is None
            num=self.visited[digest];self.visited[digest]+=1
            self.active=r=dict(kind="first" if num==0 else "replay",digest=digest,phase=["wrapper"],
                checkout=Counter(),sql={k:[] for k in ("wrapper","link","lower","atomic")},phase_ms=Counter(),
                phase_cpu_ms=Counter(),writer_starts={},writer=[],side=None)
            start=ns();cpu=time.thread_time_ns()
            try:
                result=old(runtime,digest,*args,**kw);r["result"]=result;return result
            finally:
                elapsed=ms(start);r["total_ms"]=elapsed;r["cpu_ms"]=(time.thread_time_ns()-cpu)/1e6
                r["phase_ms"]["wrapper"]=elapsed-sum(r["phase_ms"][k] for k in ("link","lower"))
                r["phase_cpu_ms"]["wrapper"]=r["cpu_ms"]-sum(r["phase_cpu_ms"][k] for k in ("link","lower"))
                assert r["phase"]==["wrapper"] and not r["writer_starts"]
                self.active=None;self.rows.append(r)
        return wrapped
    def child(self,old,kind,side=None):
        def wrapped(*a,**kw):
            if self.active is None:return old(*a,**kw)
            r=self.active
            if side is not None:r["side"]=side
            r["phase"].append(kind);start=ns();cpu=time.thread_time_ns()
            try:return old(*a,**kw)
            finally:
                r["phase_ms"][kind]+=ms(start);r["phase_cpu_ms"][kind]+=(time.thread_time_ns()-cpu)/1e6
                assert r["phase"].pop()==kind
        return wrapped
    def attach(self):
        for name,fn in (("before_cursor_execute",self.before),("after_cursor_execute",self.after),("commit",self.commit),("rollback",self.rollback),("checkout",self.checkout)):
            sa.event.listen(self.engine,name,fn)
    def detach(self):
        for name,fn in (("before_cursor_execute",self.before),("after_cursor_execute",self.after),("commit",self.commit),("rollback",self.rollback),("checkout",self.checkout)):
            sa.event.remove(self.engine,name,fn)
        assert self.active is None
    def report(self):
        grouped={}
        assert self.rows and all(r["result"]=="APPLIED" and r["side"] in ("BUY","SELL") for r in self.rows)
        for r in self.rows:grouped.setdefault((r["kind"],r["side"]),[]).append(r)
        result={}
        for (kind,side),rows in grouped.items():
            phases={}
            for p in ("wrapper","link","lower","atomic"):
                wall=[r["phase_ms"][p]-(r["phase_ms"]["atomic"] if p=="lower" else 0) for r in rows]
                cpu=[r["phase_cpu_ms"][p]-(r["phase_cpu_ms"]["atomic"] if p=="lower" else 0) for r in rows]
                steps=[q for r in rows for q in r["sql"][p]]
                phases[p]=dict(wall_total_ms=sum(wall),wall=stats(wall),cpu_total_ms=sum(cpu),sql=len(steps),
                    sql_total_ms=sum(q["ms"] for q in steps),checkout=sum(r["checkout"][p] for r in rows),
                    dml=sum(q["op"] in ("update","insert","delete") for q in steps))
            wr=[x for r in rows for x in r["writer"]]
            result[kind+":"+side]=dict(calls=len(rows),total_ms=sum(r["total_ms"] for r in rows),wall=stats([r["total_ms"] for r in rows]),
                writer_to_commit_or_rollback_event_ms=sum(x["ms"] for x in wr),writer_events=dict(Counter(x["outcome"] for x in wr)),phases=phases)
        return result

def econ(fixture):
    g=fixture.g
    with fixture.engine.connect() as c:
        q=[tuple(r) for r in c.execute(sa.select(applications.c.client_order_key,applications.c.applied_qty,applications.c.applied_notional,
            applications.c.settlement_status).order_by(applications.c.client_order_key))]
        st=[tuple(r) for r in c.execute(sa.select(g.custody.c.symbol,g.custody.c.holding,g.custody.c.orderable,g.custody.c.uncertain,
            g.custody.c.revision).order_by(g.custody.c.symbol))]
        ev=[tuple(r) for r in c.execute(sa.select(evidence.c.client_order_key,evidence.c.confirmed_cumulative_qty,
            evidence.c.execution_price).order_by(evidence.c.client_order_key,evidence.c.confirmed_cumulative_qty))]
    return sha256(canon((q,st,ev)).encode()).hexdigest()

class NativeDrainProfile(SellCashBaseline):
    def test_current_drain(self):
        n=int(os.environ["ENTRY_LOAD"]);mode=os.environ["DRAIN_PROFILE"];assert os.environ["CASH_DEPTH"]=="deep"
        trace=DrainTrace(self.engine,self.g);cap=io.StringIO();start=ns()
        if mode=="profile":
            trace.attach()
            try:
                with patch.object(IsolatedUSReceiptRuntime,"drain",trace.outer(IsolatedUSReceiptRuntime.drain)),patch.object(IsolatedUSReceiptRuntime,"_linked",trace.child(IsolatedUSReceiptRuntime._linked,"link")),patch.object(sellmod.IsolatedSettlementInbox,"drain",trace.child(sellmod.IsolatedSettlementInbox.drain,"lower","SELL")),patch.object(buymod.IsolatedBuySettlementInbox,"drain",trace.child(buymod.IsolatedBuySettlementInbox.drain,"lower","BUY")),patch.object(sellmod,"settle_atomic",trace.child(sellmod.settle_atomic,"atomic")),patch.object(buymod,"settle_atomic",trace.child(buymod.settle_atomic,"atomic")),contextlib.redirect_stdout(cap):
                    super().test_full_cash()
            finally:trace.detach()
        else:
            with contextlib.redirect_stdout(cap):super().test_full_cash()
        whole=ms(start);marker="US_SELL_CASH_COMPARISON "
        rows=[json.loads(l.split(marker,1)[1]) for l in cap.getvalue().splitlines() if marker+"{" in l]
        assert len(rows)==1 and rows[0]["native_sell"]==n-1 and rows[0]["native_buy"]==1
        report=trace.report() if mode=="profile" else {}
        if report:
            assert report["first:SELL"]["calls"]==2*(n-1) and report["first:BUY"]["calls"]==2
            assert report["replay:SELL"]["calls"]>=2*(n-1) and report["replay:BUY"]["calls"]>=2
            for k in ("first:SELL","first:BUY"):
                r=report[k];p=r["phases"];assert p["wrapper"]["sql"]==p["link"]["sql"]==p["lower"]["sql"]==r["calls"],(k,r)
                assert p["atomic"]["sql"]>0 and p["atomic"]["dml"]>0 and r["writer_events"]=={"commit":r["calls"]},(k,r)
        print("US_ACTIVE_PENDING_DRAIN_PROFILE "+json.dumps(dict(n=n,mode=mode,whole_ms=whole,sibling_ms=rows[0]["sibling_ms"],
            native_sell=n-1,native_buy=1,economics_sha=econ(self),order_authority=False,drains=report)),flush=True)
