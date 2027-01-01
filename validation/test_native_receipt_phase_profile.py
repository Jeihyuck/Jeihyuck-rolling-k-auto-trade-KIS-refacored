"""Actual native SELL receipt subphase profile, exact same d232 source.

Split first pending economic application from historical APPLIED duplicate,
not a current terminal cert. No product edits; original full lifecycle fixture.
"""
from collections import defaultdict,Counter
from contextlib import ExitStack
from time import perf_counter_ns,thread_time_ns
from unittest.mock import patch
import os
import sqlalchemy as sa
from test_native_final_send_profile import ActualProfile
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox

class ReceiptProfile(ActualProfile):
    def settle(self,link,i):
        if not hasattr(self,"receipt_samples"):
            self.receipt_samples=defaultdict(list);self.locked_scope=defaultdict(list);self.pending_scope_pairs=[]
        phase=[None];counts=Counter();sql_ms=[];seen=set()
        def before(conn,cur,stmt,params,ctx,many):
            if phase[0] is not None:
                counts["sql"]+=1;ctx._receipt_profile_ns=perf_counter_ns()
                if "FOR UPDATE" in stmt.upper():counts["lock_sql"]+=1
                if stmt.lstrip().upper().startswith(("INSERT","UPDATE","DELETE")):counts["dml"]+=1
        def after(conn,cur,stmt,params,ctx,many):
            if phase[0] is not None:sql_ms.append((perf_counter_ns()-ctx._receipt_profile_ns)/1e6)
        def checkout(*args):
            if phase[0] is not None:counts["checkout"]+=1
        def wrapper(name,fn):
            def run(owner,*a,**kw):
                p=name
                if name=="drain":
                    digest=a[0] if a else kw["digest"]
                    p="applied_duplicate" if digest in seen else "pending_apply"
                    seen.add(digest)
                assert phase[0] is None
                phase[0]=p;counts.clear();sql_ms.clear();scope_index=len(self.locked_scope[p])
                wall=perf_counter_ns();cpu=thread_time_ns()
                try:return fn(owner,*a,**kw)
                finally:
                    self.receipt_samples[p].append(dict(wall=(perf_counter_ns()-wall)/1e6,
                        cpu=(thread_time_ns()-cpu)/1e6,counts=dict(counts),sql_ms=sum(sql_ms)))
                    if p=="pending_apply":
                        rows=self.locked_scope[p][scope_index:]
                        self.pending_scope_pairs.append(dict(calls=len(rows),same_conn=len({x["connection"] for x in rows})==1,
                            same_tx=len({x["transaction"] for x in rows})==1 and all(x["active_tx"] for x in rows),
                            sql=sum(x["sql"] for x in rows),lock_sql=sum(x["lock_sql"] for x in rows),kinds=[x["kind"] for x in rows]))
                    phase[0]=None
            return run
        def scope_wrap(fn,kind):
            def run(owner,conn,physical,epoch):
                p=phase[0]
                wall=perf_counter_ns();cpu=thread_time_ns();q=counts["sql"];lq=counts["lock_sql"];txn=conn.get_transaction()
                try:return fn(owner,conn,physical,epoch)
                finally:
                    if p is not None:self.locked_scope[p].append(dict(wall=(perf_counter_ns()-wall)/1e6,
                        cpu=(thread_time_ns()-cpu)/1e6,sql=counts["sql"]-q,lock_sql=counts["lock_sql"]-lq,connection=id(conn),
                        transaction=id(txn),active_tx=txn is not None and txn.is_active and conn.in_transaction(),kind=kind))
            return run
        cls=type(self.rt.receipts);kr=self.scope.market=="KR"
        names=(("bind_sell_ack" if kr else "bind_ack","ack"),("receive_sell" if kr else "receive","receive"),
               ("drain_sell" if kr else "drain","drain"))
        sa.event.listen(self.engine,"before_cursor_execute",before);sa.event.listen(self.engine,"after_cursor_execute",after)
        sa.event.listen(self.engine,"checkout",checkout)
        try:
            with ExitStack() as st:
                for attr,name in names:st.enter_context(patch.object(cls,attr,wrapper(name,getattr(cls,attr))))
                st.enter_context(patch.object(IsolatedSettlementInbox,"_locked_scope",scope_wrap(IsolatedSettlementInbox._locked_scope,"ordinary_lock")))
                if hasattr(IsolatedSettlementInbox,"_recheck_final_locked_scope"):
                    st.enter_context(patch.object(IsolatedSettlementInbox,"_recheck_final_locked_scope",scope_wrap(IsolatedSettlementInbox._recheck_final_locked_scope,"joined_reread")))
                super().settle(link,i)
        finally:
            sa.event.remove(self.engine,"before_cursor_execute",before);sa.event.remove(self.engine,"after_cursor_execute",after)
            sa.event.remove(self.engine,"checkout",checkout)
    def exercise_profile(self,n):
        super().exercise_profile(n)
        self.assertEqual(n,len(self.receipt_samples["ack"]))
        for p in ("receive","pending_apply","applied_duplicate"):self.assertEqual(2*n,len(self.receipt_samples[p]))
        # No APPLIED duplicate may write or acquire economic row locks.
        self.assertTrue(all(x["counts"].get("dml",0)==x["counts"].get("lock_sql",0)==0 for x in self.receipt_samples["applied_duplicate"]))
        self.assertEqual(2*n,len(self.pending_scope_pairs))
        joined=os.environ.get("CC_V4_RECEIPT_JOIN_EXPECT")=="1"
        expect=dict(calls=2,same_conn=True,same_tx=True,sql=3 if joined else 4,lock_sql=3 if joined else 4,
            kinds=["ordinary_lock","joined_reread" if joined else "ordinary_lock"])
        self.assertTrue(all(x==expect for x in self.pending_scope_pairs),self.pending_scope_pairs)
        print("NATIVE_RECEIPT_PHASE_PROFILE",dict(market=self.scope.market,n=n,pending_scope_pairs=self.pending_scope_pairs,
            phases=dict(self.receipt_samples),locked_scope={p:[{k:v for k,v in x.items() if k not in ("connection","transaction")} for x in vals] for p,vals in self.locked_scope.items()}),flush=True)
    def test_kr_receipt_profile(self):self.run_profile("KR")
    def test_us_receipt_profile(self):self.run_profile("US")
