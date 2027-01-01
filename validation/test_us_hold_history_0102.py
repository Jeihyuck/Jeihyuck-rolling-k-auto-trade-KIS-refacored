"""Retained actual native HOLD history scaling on approved d232 (#832).
No product/schema/index edit, no historical reconstruction, no live authority.
"""
import os,json,time,statistics,re
from collections import Counter
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.us_prepared_protection import IsolatedPreparedUSProtectionGate,_CoverageCurrent
from trader.settlement.schema import applications,evidence
from test_us_fresh_entry_head_wait_0102 import FreshEntryWait

def ns():return time.perf_counter_ns()
def ms(a):return (ns()-a)/1e6
def stat(rows):
    rows=sorted(rows)
    return dict(mean=statistics.mean(rows),p95=rows[__import__('math').ceil(.95*len(rows))-1],max=max(rows))

class Trace:
    def __init__(self,engine,writer):
        self.engine=engine;self.writer=writer;self.writers={};self.observed=[];self.finished=[]
        self.stmts={};self.phase="probe";self.active={}
    def before(self,conn,cursor,stmt,params,ctx,many):
        ctx._coverage_begin=ns()
    def after(self,conn,cursor,stmt,params,ctx,many):
        t=ns();s=" ".join(stmt.lower().split());key=(conn,conn.get_transaction())
        if s.startswith("select") and re.search(r"\bfrom "+re.escape(self.writer)+r"\b",s) and "for update" in s:
            self.writers.setdefault(key,dict(start=t,coverage_ms=0.,calls=0,phase=self.phase))
        if "coverage_latest" in s and s.startswith("select"):kind="latest_full"
        elif s.startswith("select") and "cc_v4_iso_decision_event" in s and "us_protection_started" in s and "limit" in s:kind="final_live"
        else:return
        if conn not in self.active:return
        self.stmts.setdefault(kind,(stmt,dict(params)))
        self.active[conn]["sql"].append(dict(kind=kind,elapsed_ms=(t-ctx._coverage_begin)/1e6,rowcount=cursor.rowcount))
    def finish(self,c,kind):
        r=self.writers.pop((c,c.get_transaction()),None)
        if r is not None and r["calls"]:
            self.finished.append(dict(phase=r["phase"],outcome=kind,coverage_ms=r["coverage_ms"],calls=r["calls"],writer_to_event_ms=ms(r["start"])))
    def commit(self,c):self.finish(c,"commit")
    def rollback(self,c):self.finish(c,"rollback")
    def wrap(self,original,kind):
        def current(obj,db,*args,**kw):
            assert db not in self.active
            w=self.writers.get((db,db.get_transaction()))
            assert w is not None
            r=dict(phase=self.phase,kind=kind,sql=[]);self.active[db]=r;start=ns()
            try:
                result=original(obj,db,*args,**kw);r["proved"]=bool(result);return result
            finally:
                r["elapsed_ms"]=ms(start);w["coverage_ms"]+=r["elapsed_ms"];w["calls"]+=1
                self.active.pop(db);self.observed.append(r)
        return current
    def livewrap(self,original):
        def live(witness,runtime,db=None):
            if db is None:return original(witness,runtime,db)
            w=self.writers.get((db,db.get_transaction()));assert w is not None
            assert db not in self.active
            r=dict(phase=self.phase,kind="live",sql=[]);self.active[db]=r;start=ns()
            try:
                result=original(witness,runtime,db);r["proved"]=bool(result);return result
            finally:
                r["elapsed_ms"]=ms(start);w["coverage_ms"]+=r["elapsed_ms"];w["calls"]+=1
                self.active.pop(db);self.observed.append(r)
        return live
    def attach(self):
        for name,fn in (("before_cursor_execute",self.before),("after_cursor_execute",self.after),("commit",self.commit),("rollback",self.rollback)):
            sa.event.listen(self.engine,name,fn)
    def detach(self):
        for name,fn in (("before_cursor_execute",self.before),("after_cursor_execute",self.after),("commit",self.commit),("rollback",self.rollback)):
            sa.event.remove(self.engine,name,fn)
        assert not self.active
    def report(self,phase):
        rows=[x for x in self.observed if x["phase"]==phase];w=[x for x in self.finished if x["phase"]==phase]
        assert rows and sum(r["calls"] for r in w)==len(rows)
        q=[p for r in rows for p in r["sql"]]
        return dict(calls=dict(Counter(r["kind"] for r in rows)),proved=dict(Counter(str(r["proved"]) for r in rows)),
            coverage_total_ms=sum(r["elapsed_ms"] for r in rows),coverage_call_ms=stat([r["elapsed_ms"] for r in rows]),
            sql_counts=dict(Counter(p["kind"] for p in q)),sql_ms={k:stat([p["elapsed_ms"] for p in q if p["kind"]==k]) for k in set(p["kind"] for p in q)},
            writer_transactions=len(w),writer_to_commit_or_rollback_event_ms=sum(r["writer_to_event_ms"] for r in w),
            writer_event_ms=stat([r["writer_to_event_ms"] for r in w]))

def plan_summary(raw):
    data=raw if isinstance(raw,list) else json.loads(raw)
    root=data[0];nodes=[]
    def walk(x):
        nodes.append({k:x[k] for k in ("Node Type","Relation Name","Alias","Index Name","Actual Rows","Actual Loops","Rows Removed by Filter","Rows Removed by Index Recheck","Shared Hit Blocks","Shared Read Blocks","Sort Method","Index Cond","Filter") if k in x})
        for child in x.get("Plans",[]):walk(child)
    walk(root["Plan"])
    return dict(planning_ms=root["Planning Time"],execution_ms=root["Execution Time"],nodes=nodes)

class HistoryCoverage(FreshEntryWait):
    def prepare(self,n):
        super().prepare(n)
        self.final_now=self.now
        self.depth=int(os.environ["COVERAGE_DEPTH"])
        assert self.depth in (1,32,120)
        self.now-=timedelta(seconds=10*(self.depth-1))
        self.history_built=False
    def prove_current_protection(self,**kw):
        if self.history_built:return super().prove_current_protection(**kw)
        assert not kw
        self.history_built=True;self.round_ms=[];self.refresh_ms=[];self.no_refresh_ms=[]
        start=ns()
        for i in range(self.depth):
            r=ns();refresh=i%2==0 or i==self.depth-1
            super().prove_current_protection(refresh=refresh)
            elapsed=ms(r);self.round_ms.append(elapsed)
            (self.refresh_ms if refresh else self.no_refresh_ms).append(elapsed)
            if i+1<self.depth:self.now+=timedelta(seconds=10)
        self.history_ms=ms(start);self.assertEqual(self.final_now,self.now)
    def rows(self):
        t=self.runtime._inbox.events;k=self.runtime._inbox.key(self.us,Lane.PB1_PROTECTION)
        with self.engine.connect() as c:return [dict(r) for r in c.execute(sa.select(t).where(t.c.lane_key==k).order_by(t.c.id)).mappings()]
    def probe(self,*,expected=True):
        with self.engine.begin() as db:
            assert self.g._locked(db,self.g.writer,dict(market="US",account=self.account),"term") is not None
            proof=self.runtime._prepared_protection.current(db,self.holdings(),1)
            self.assertEqual(expected,proof is not None)
            if proof is not None:self.assertTrue(proof.live(self.runtime,db))
            return proof
    def plans(self,trace,analyzed=False):
        if analyzed:
            # Disposable statistics only, never operating schema or data.
            with self.engine.begin() as db:db.exec_driver_sql("ANALYZE cc_v4_iso_decision_event")
        out={}
        with self.engine.begin() as db:
            db.exec_driver_sql("SET TRANSACTION READ ONLY")
            for k,(q,p) in trace.stmts.items():
                out[k]=plan_summary(db.exec_driver_sql("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+q,p).scalar_one())
        return out
    def test_history_scaling(self):
        n=int(os.environ["ENTRY_LOAD"]);start=ns()
        self.setup_source(n,"ready")
        initial=self.rows();self.assertEqual(n*self.depth,len(initial))
        self.assertEqual({"NO_ORDER"},set(r["state"] for r in initial))
        self.assertTrue(all(r["coverage_digest"] and r["coverage_proof"] for r in initial))
        self.assertEqual({s:self.depth for s in self.held},dict(Counter(r["symbol"] for r in initial)))
        self.assertEqual(0,self.count(self.g.actions));self.assertEqual(0,self.count(applications))
        sources=self.proof_source_calls
        trace=Trace(self.engine,self.g.writer.name);trace.attach()
        try:
            with patch.object(IsolatedPreparedUSProtectionGate,"current",trace.wrap(IsolatedPreparedUSProtectionGate.current,"current")),patch.object(_CoverageCurrent,"live",trace.livewrap(_CoverageCurrent.live)):
                for _ in range(6):self.probe()
        finally:trace.detach()
        self.assertEqual({"latest_full","final_live"},set(trace.stmts))
        before_stats=self.plans(trace);after_stats=self.plans(trace,True)
        # Retained exact old history must not mask a newer unqualified
        # completion or a newly published complete source generation.
        self.prove_current_protection(symbols=(self.held[0],),refresh=False,malformed=True)
        self.probe(expected=False)
        self.prove_current_protection(symbols=(self.held[0],),refresh=False)
        self.probe()
        self.restart(self.holdings(),self.expected)
        from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
        self.bridge=IsolatedNativeQuoteRuntimeBridge(self.s,self.runtime,capacity_per_symbol=4)
        self.probe()
        # Refresh exact complete generation then restore every real current HOLD.
        from trader.compact_core_v4.recovery_sources import CustodyRow
        from test_balance_poll import witness
        self.assertEqual("BALANCE_SOURCE_VERIFIED",self.runtime.poll_balance_source(read_balance=lambda scope:witness(scope,self.account,self.now,tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in self.holdings().proven))).status)
        self.probe(expected=False)
        self.prove_current_protection();self.probe()
        self.assertEqual(initial,self.rows()[:len(initial)])
        # Actual original native candidate BUY2 and independent protective
        # sibling SELL10, each ACK + partial/full + duplicate + custody.
        trace.phase="lifecycle";trace.attach();start_lifecycle=ns()
        try:
            with patch.object(IsolatedPreparedUSProtectionGate,"current",trace.wrap(IsolatedPreparedUSProtectionGate.current,"current")),patch.object(_CoverageCurrent,"live",trace.livewrap(_CoverageCurrent.live)):
                claim=self.claim_head(self.symbol);self.buy_lifecycle(claim);self.sibling(True)
        finally:trace.detach()
        lifecycle_ms=ms(start_lifecycle)
        self.assertEqual(2,self.count(applications));self.assertEqual(4,self.count(evidence))
        with self.engine.connect() as c:
            self.assertEqual({"buy-"+self.bought:(2,self.cost),"sell":(10,Decimal(930))},{r["client_order_key"]:(r["applied_qty"],r["applied_notional"]) for r in c.execute(sa.select(applications)).mappings()})
            self.assertTrue(c.execute(sa.select(self.buy.cash.c.uncertain).where(self.buy.cash.c.market=="US")).scalar_one())
        self.assertEqual(initial,self.rows()[:len(initial)])
        print("US_HOLD_HISTORY_BASELINE "+json.dumps(dict(n=n,depth=self.depth,retained_holds=len(initial),history_source_calls=sources,
            history_ms=self.history_ms,history_round_ms=stat(self.round_ms),refresh_round_ms=stat(self.refresh_ms),no_refresh_round_ms=stat(self.no_refresh_ms) if self.no_refresh_ms else None,
            total_diagnostic_ms=ms(start),actual_native_lifecycle_ms=lifecycle_ms,sibling_ms=self.sibling_ms,probe=trace.report("probe"),
            lifecycle=trace.report("lifecycle"),plan_before_stats=before_stats,plan_after_stats=after_stats,
            native_buy=1,native_sell=1,applications=2,evidence=4,preserved_history=True,order_authority=False)),flush=True)
