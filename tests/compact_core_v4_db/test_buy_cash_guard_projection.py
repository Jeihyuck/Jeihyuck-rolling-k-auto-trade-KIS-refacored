"""Exact terminal BUY cash proof reads. Isolated PG; no broker or live DB."""
import ast
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from decimal import Decimal
from pathlib import Path
from statistics import mean, median
from time import perf_counter
from threading import Event
from unittest.mock import patch
import math
import os
import unittest

import sqlalchemy as sa
import trader.compact_core_v4.buy_cash_refresh as product
import test_buy_cash_refresh as cash
import test_buy_cancel_cash as cancel
import test_us_prepared_lifecycle as lifecycle


class CashGuardParity(cash.BuyCashRefreshTest):
    def test_all_guard_priorities_and_exact_scope(self):
        self.full("US")
        self.receive(self.obs(3,evidence_digest="new"))
        sj,bj=self.buy.sell_cash_refreshes,self.buy.cash_refreshes
        with self.engine.begin() as c:
            for m,a,suffix in (("US",self.account,"same"),("KR",self.account,"market"),("US","other","account")):
                c.execute(sj.insert().values(market=m,account=a,snapshot_id="reuse",previous_snapshot_id="old-"+suffix,
                    proof_digest="sell-"+suffix,source_digest="source-"+suffix))
                c.execute(bj.insert().values(market=m,account=a,attempt_id="earlier-"+suffix,
                    snapshot_id="used-"+suffix,previous_snapshot_id="reuse",proof_digest="buy-"+suffix))
            c.execute(self.g.custody.update().where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="B").values(
                uncertain=True,uncertain_reason="ACK_IDENTITY_CONFLICT"))
        p=self.proof(snapshot_id="reuse")
        self.assertEqual("CASH_REFRESH_WRITER_STALE",self.refresh(self.proof(snapshot_id="reuse",writer_term=2)))
        self.assertEqual("CASH_REFRESH_SNAPSHOT_REUSED",self.refresh(p))
        with self.engine.begin() as c:c.execute(sj.delete().where(sj.c.market=="US",sj.c.account==self.account))
        self.assertEqual("CASH_REFRESH_SNAPSHOT_REUSED",self.refresh(p))
        with self.engine.begin() as c:c.execute(bj.delete().where(bj.c.attempt_id=="earlier-same"))
        self.assertEqual("CASH_REFRESH_PENDING_ACCOUNT_RECEIPT",self.refresh(p))
        self.assertEqual(2,self.state()[1]["revision"])
        self.assertFalse(self.state()[2]["terminal"])
        # Restore only the known legitimate same-economics receipt.
        self.inbox.drain(self.receive(self.obs(3,evidence_digest="new")))
        self.assertEqual("CASH_REFRESH_UNRESOLVED_CUSTODY",self.refresh(p))
        with self.engine.begin() as c:c.execute(self.g.custody.update().where(
            self.g.custody.c.market=="US",self.g.custody.c.symbol=="B").values(uncertain=False,uncertain_reason=None))
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.refresh(p))
        self.assertEqual("CASH_REFRESH_ALREADY_APPLIED",self.refresh(p))
        self.assertEqual((42_000_000,3,True),(self.state()[1]["spendable_micros"],self.state()[1]["revision"],self.state()[2]["terminal"]))

    def test_writer_and_receipt_change_before_lock_is_observed(self):
        self.full("US")
        if self.engine.dialect.name!="postgresql":self.skipTest("actual concurrent PG row locks required")
        self._race("writer","CASH_REFRESH_WRITER_STALE")
        # A later valid term uses its own proof; leave the original writer term
        # alone for the independent pending native witness test.
        with self.engine.begin() as c:c.execute(self.g.writer.update().where(
            self.g.writer.c.market=="US",self.g.writer.c.account==self.account).values(term=1))
        self._race("receipt","CASH_REFRESH_PENDING_ACCOUNT_RECEIPT")
        self.assertFalse(self.state()[2]["terminal"])

    def _race(self,kind,expected):
        reached=Event()
        w,rr=self.g.writer,self.g.receipts
        def observe(c,cursor,statement,params,context,many):
            if statement.lstrip().upper().startswith("SELECT") and "FROM "+w.name in statement and "FOR UPDATE" in statement:
                reached.set()
        with ThreadPoolExecutor(max_workers=1) as pool:
            try:
                with self.engine.begin() as holder:
                    holder.execute(sa.select(w).where(w.c.market=="US",w.c.account==self.account).with_for_update()).one()
                    if kind=="writer":
                        holder.execute(w.update().where(w.c.market=="US",w.c.account==self.account).values(term=2))
                    else:
                        # Exact retained receipt simulates legacy interrupted
                        # acknowledgement, never a newly fabricated fill.
                        holder.execute(rr.update().where(rr.c.market=="US",rr.c.account==self.account).values(state="PENDING"))
                    sa.event.listen(self.engine,"before_cursor_execute",observe)
                    future=pool.submit(self.refresh)
                    self.assertTrue(reached.wait(4))
                    with self.assertRaises(TimeoutError):future.result(timeout=.05)
                self.assertEqual(expected,future.result(timeout=4))
            finally:sa.event.remove(self.engine,"before_cursor_execute",observe)


def stats(values):
    return [round(v,4) for v in (mean(values),median(values),sorted(values)[math.ceil(.95*len(values))-1],max(values))]


def exact_baseline():
    path=Path(os.environ["CC_V4_CASH_BASELINE_SOURCE"])
    tree=ast.parse(path.read_text())
    klass=next(n for n in tree.body if isinstance(n,ast.ClassDef) and n.name=="IsolatedBuyCashRefresh")
    fn=next(n for n in klass.body if isinstance(n,ast.FunctionDef) and n.name=="refresh")
    namespace=dict(vars(product))
    exec(compile(ast.Module(body=[fn],type_ignores=[]),str(path),"exec"),namespace)
    return namespace["refresh"]


def trace_phase(fn,fixture,samples):
    def wrapped(self,**kwargs):
        statements=[]
        def capture(c,cur,s,p,ctx,m):
            if s.lstrip().upper().startswith("SELECT"):statements.append(s.lower())
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        start=perf_counter()
        try:result=fn(self,**kwargs)
        finally:
            elapsed=(perf_counter()-start)*1000
            sa.event.remove(self.engine,"before_cursor_execute",capture)
        w=self.g.writer.name
        sell,buy,rr,custody=(self.buy.sell_cash_refreshes.name,self.buy.cash_refreshes.name,
            self.g.receipts.name,self.g.custody.name)
        # A guard query can now project multiple EXISTS in one round trip.
        def is_guard(s):
            return (("from "+sell in s and "previous_snapshot_id" in s) or
                ("from "+buy in s and "snapshot_id" in s.partition("where")[2]) or
                ("from "+rr in s and "state in" in s) or
                ("from "+custody in s and "uncertain_reason" in s.partition("where")[2]))
        samples.append(dict(ms=elapsed,selects=len(statements),writer=sum("from "+w in s for s in statements),
            guards=sum(is_guard(s) for s in statements),result=result))
        return result
    return wrapped


class CashGuardBenchmark(unittest.TestCase):
    @unittest.skipUnless(os.getenv("CC_V4_CASH_BASELINE_SOURCE"),"dedicated exact comparison")
    def test_actual_same_input_cash_and_full_native_lifecycle(self):
        previous=exact_baseline()
        current=product.IsolatedBuyCashRefresh.refresh
        reproduction=os.getenv("CC_V4_CASH_REPRODUCTION_ONLY")=="1"
        arms=[previous] if reproduction else [previous,current]
        phase={};whole={};all_fail=[]
        def exercise(fn,load,mode):
            fixture=(cash.BuyCashRefreshTest("test_full_kr_release_and_new_cash_limit_exact") if mode in ("KR","US")
                     else lifecycle.PreparedLifecycle("test_full_lifecycle_5"))
            fixture.setUp();sample=[]
            try:
                if mode in ("KR","US"):fixture.full(mode)
                # Complete native active entry, receipt, protection, sell and
                # close on same 38-minute input for the US lifecycle arm.
                with patch.object(product.IsolatedBuyCashRefresh,"refresh",trace_phase(fn,fixture,sample)):
                    started=perf_counter()
                    if mode=="NATIVE_US":
                        fixture.exercise(load)
                    else:
                        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",fixture.refresh())
                    elapsed=(perf_counter()-started)*1000
                self.assertEqual(1,len(sample));self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",sample[0]["result"])
                if mode in ("KR","US"):
                    h,c,r=fixture.state()
                    self.assertEqual((3,42_000_000,3,True),(h["holding"],c["spendable_micros"],c["revision"],r["terminal"]))
                return sample[0],elapsed
            finally:fixture.tearDown()
        for mode,load in [("KR",0),("US",0),("NATIVE_US",5),("NATIVE_US",10),("NATIVE_US",15)]:
            key=(mode,load);phase[key]=[[] for _ in arms];whole[key]=[[] for _ in arms]
            reps=20 if mode in ("KR","US") else 10
            for rep in range(reps):
                for arm in (range(len(arms)) if rep%2==0 else reversed(range(len(arms)))):
                    r,t=exercise(arms[arm],load,mode)
                    phase[key][arm].append(r);whole[key][arm].append(t)
            before=phase[key][0]
            self.assertTrue(all(r["writer"]==2 and r["guards"]==4 for r in before),before)
            pstats=[stats([r["ms"] for r in sample]) for sample in phase[key]]
            wstats=[stats(v) for v in whole[key]]
            sql=[[ (r["selects"],r["writer"],r["guards"]) for r in sample] for sample in phase[key]]
            print("CASH_GUARD_NATIVE_SAME_INPUT",key,"reps",reps,"phase_ms",pstats,"whole_ms",wstats,"select_writer_guard",sql,flush=True)
            if not reproduction:
                after=phase[key][1]
                if not all(r["writer"]==1 and r["guards"]==1 and r["selects"]==before[i]["selects"]-4 for i,r in enumerate(after)):
                    all_fail.append((key,"expected exact reader collapse"))
                if mode in ("KR","US") and not (pstats[1][0]<pstats[0][0]*.90 and pstats[1][2]<pstats[0][2]):
                    all_fail.append((key,"cash phase mean improvement >=10% and p95"))
                if mode=="NATIVE_US" and not (wstats[1][0]<wstats[0][0] and wstats[1][2]<=wstats[0][2]):
                    all_fail.append((key,"whole native lifecycle mean and p95"))
        if not reproduction:
            # Material total benefit, not simply SQL/phase savings. Keep all
            # individual whole mean/p95 requirements above and >=1% aggregate.
            full=[whole[k] for k in whole if k[0]=="NATIVE_US"]
            if not sum(mean(x[1]) for x in full)<sum(mean(x[0]) for x in full)*.99:
                all_fail.append(("aggregate_native","whole mean improvement >=1%"))
        self.assertFalse(all_fail,all_fail)
