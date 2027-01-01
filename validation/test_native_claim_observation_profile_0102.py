"""Approved d232 actual native claim observation residency baseline, no product edits."""
import os,json,time,io,contextlib,re
from collections import Counter,defaultdict
from hashlib import sha256
from unittest.mock import patch
import sqlalchemy as sa
from trader.execution_claims import DurableExecutionClaimRepo
from trader.settlement.schema import applications
from test_us_sell_cash_full_account_0102 import SellCashBaseline
from test_cc_v4_tqqq_native_lineage_scaling_0102 import NativeLineage

def canonical(x):return json.dumps(x,sort_keys=True,separators=(",",":"),default=str,allow_nan=False)
class ClaimTrace:
    def __init__(self,engine,g):
        self.engine=engine;self.g=g;self.active={};self.writers={};self.calls=[];self.finished=[]
    @staticmethod
    def tx(conn):
        return (conn,conn.get_transaction())
    def before(self,conn,cursor,stmt,params,ctx,many):
        ctx._claim_trace_begin=time.perf_counter_ns()
    def after(self,conn,cursor,stmt,params,ctx,many):
        end=time.perf_counter_ns();s=" ".join(stmt.lower().strip().split());key=self.tx(conn)
        if s.startswith("select") and re.search(r"\bfrom "+re.escape(self.g.writer.name)+r"\b",s) and "for update" in s:
            self.writers.setdefault(key,dict(start=end,claim_ms=0.,claim_calls=0))
        rec=self.active.get(conn)
        if rec is None:return
        action=self.g.actions.name;attempt=self.g.attempts.name
        if s.startswith("select"):
            if "for update" in s and "from "+action in s:kind="lock_action"
            elif "for update" in s and "from "+attempt in s:kind="lock_attempt"
            elif "order by" in s and "attempt_no" in s:kind="latest_attempt"
            elif "cumulative_filled_qty" in s and "from "+attempt in s:kind="prior_cumulative"
            elif "from "+action in s:kind="final_action_snapshot"
            else:kind="other_select"
        elif s.startswith("update "+action):kind="update_action"
        elif s.startswith("update "+attempt):kind="update_attempt"
        else:kind="other"
        rec["sql"].append(dict(kind=kind,rowcount=cursor.rowcount,ms=(end-ctx._claim_trace_begin)/1e6))
    def finish(self,conn,kind):
        row=self.writers.pop(self.tx(conn),None)
        if row is not None:
            self.finished.append(dict(kind=kind,writer_to_event_ms=(time.perf_counter_ns()-row["start"])/1e6,
                claim_ms=row["claim_ms"],claim_calls=row["claim_calls"]))
    def commit(self,conn):self.finish(conn,"commit")
    def rollback(self,conn):self.finish(conn,"rollback")
    def wrapper(self,original):
        def run(repo,identity,**kw):
            conn=kw.get("_conn")
            if conn is None:return original(repo,identity,**kw)
            if repo.engine is not self.engine:return original(repo,identity,**kw)
            assert conn not in self.active
            tx=self.tx(conn);row=self.writers.get(tx);rec=dict(state=kw["state"],attempt=kw["attempt_id"],
                input_qty=kw["cumulative_filled_qty"],input_authoritative=kw["authoritative"],
                writer_held=row is not None,sql=[])
            self.active[conn]=rec;start=time.perf_counter_ns()
            try:
                result=original(repo,identity,**kw)
                rec["result_state"]=result.action_state;rec["result_qty"]=result.cumulative_filled_qty
                rec["result_active"]=result.active_attempt_id
                return result
            finally:
                elapsed=(time.perf_counter_ns()-start)/1e6;rec["wall_ms"]=elapsed
                self.active.pop(conn);self.calls.append(rec)
                if row is not None:row["claim_ms"]+=elapsed;row["claim_calls"]+=1
        return run
    def attach(self):
        sa.event.listen(self.engine,"before_cursor_execute",self.before);sa.event.listen(self.engine,"after_cursor_execute",self.after)
        sa.event.listen(self.engine,"commit",self.commit);sa.event.listen(self.engine,"rollback",self.rollback)
    def detach(self):
        sa.event.remove(self.engine,"before_cursor_execute",self.before);sa.event.remove(self.engine,"after_cursor_execute",self.after)
        sa.event.remove(self.engine,"commit",self.commit);sa.event.remove(self.engine,"rollback",self.rollback)
        assert not self.active
    def report(self):
        states=Counter(x["state"] for x in self.calls);counts=Counter(q["kind"] for x in self.calls for q in x["sql"])
        by_state=defaultdict(list)
        for x in self.calls:
            by_state[x["state"]].append(x)
        assert self.calls and all(x["writer_held"] for x in self.calls)
        writer=[x for x in self.finished if x["claim_calls"]]
        assert sum(x["claim_calls"] for x in writer)==len(self.calls)
        detail={}
        for state,rows in by_state.items():
            detail[state]=dict(calls=len(rows),sql=sum(len(x["sql"]) for x in rows),
                ms=sum(x["wall_ms"] for x in rows),
                state_counts=dict(Counter(x.get("result_state","EXCEPTION") for x in rows)),
                max_prior_rows=max([q["rowcount"] for x in rows for q in x["sql"] if q["kind"]=="prior_cumulative"] or [0]))
        return dict(observations=len(self.calls),sql=sum(counts.values()),query_counts=dict(counts),by_state=detail,
            claim_ms=sum(x["wall_ms"] for x in self.calls),writer_transactions=len(writer),
            claim_writer_to_commit_or_rollback_event_ms=sum(x["writer_to_event_ms"] for x in writer),
            all_writer_to_commit_or_rollback_event_ms=sum(x["writer_to_event_ms"] for x in self.finished),
            writer_outcomes=dict(Counter(x["kind"] for x in writer)),
            max_prior_rows=max([q["rowcount"] for x in self.calls for q in x["sql"] if q["kind"]=="prior_cumulative"] or [0]))

def economics(fixture):
    g=fixture.g;keys={}
    with fixture.engine.connect() as c:
        for t in (g.actions,g.attempts):
            rows=[{k:v for k,v in dict(r).items() if k not in ("created_at","updated_at")} for r in c.execute(sa.select(t).order_by(*t.primary_key.columns)).mappings()]
            keys[t.name]=rows
        keys["applications"]=[tuple(r) for r in c.execute(sa.select(applications.c.client_order_key,applications.c.applied_qty,
            applications.c.applied_notional,applications.c.settlement_status).order_by(applications.c.client_order_key))]
        keys["custody"]=[tuple(r) for r in c.execute(sa.select(g.custody.c.market,g.custody.c.symbol,g.custody.c.holding,
            g.custody.c.orderable,g.custody.c.uncertain,g.custody.c.revision).order_by(g.custody.c.market,g.custody.c.symbol))]
    return sha256(canonical(keys).encode()).hexdigest()

class NativeClaimProfile(SellCashBaseline):
    def test_claim_profile(self):
        n=int(os.environ["ENTRY_LOAD"]);mode=os.environ["CLAIM_PROFILE"];assert os.environ["CASH_DEPTH"]=="deep"
        trace=ClaimTrace(self.engine,self.g);orig=DurableExecutionClaimRepo.record_observation
        start=time.perf_counter_ns();capture=io.StringIO()
        if mode=="profile":
            trace.attach()
            try:
                with patch.object(DurableExecutionClaimRepo,"record_observation",trace.wrapper(orig)),contextlib.redirect_stdout(capture):
                    super().test_full_cash()
            finally:trace.detach()
        else:
            with contextlib.redirect_stdout(capture):super().test_full_cash()
        whole=(time.perf_counter_ns()-start)/1e6
        marker="US_SELL_CASH_COMPARISON "
        rows=[json.loads(l.split(marker,1)[1]) for l in capture.getvalue().splitlines() if marker+"{" in l]
        assert len(rows)==1 and rows[0]["native_sell"]==n-1 and rows[0]["native_buy"]==1
        print(marker+json.dumps(rows[0]),flush=True)
        report=trace.report() if mode=="profile" else {}
        if mode=="profile":
            # All native orders travel original arm, ACK and partial/full;
            # terminal duplicate drain does not create a second claim write.
            assert report["observations"]==4*n
            assert report["query_counts"]["lock_action"]==report["query_counts"]["lock_attempt"]==4*n
            assert report["max_prior_rows"]==0
        print("US_NATIVE_CLAIM_PROFILE "+json.dumps(dict(n=n,mode=mode,depth=rows[0]["depth"],
            whole_ms=whole,sibling_ms=rows[0]["sibling_ms"],native_sell=rows[0]["native_sell"],native_buy=1,
            economics_sha=economics(self),order_authority=False,**report)),flush=True)

class NativeRetryClaimProfile(NativeLineage):
    def test_retry_claim_profile(self):
        # Original existing genuine positive-cancellation ancestry fixture;
        # this is new lower-state-machine instrumentation only, no old
        # lineage optimization or speed-gate rerun.
        n=int(os.environ["TQQQ_LOAD"]);depth=int(os.environ["TQQQ_DEPTH"])
        trace=ClaimTrace(self.engine,self.g);orig=DurableExecutionClaimRepo.record_observation
        trace.attach()
        try:
            with patch.object(DurableExecutionClaimRepo,"record_observation",trace.wrapper(orig)):
                self.exercise_lineage(n,depth,False)
        finally:trace.detach()
        report=trace.report()
        assert report["max_prior_rows"]>=depth and "CANCELLED" in report["by_state"]
        print("US_NATIVE_CLAIM_RETRY_PROFILE "+json.dumps(dict(n=n,depth=depth,order_authority=False,
            economics_sha=economics(self),**report)),flush=True)
