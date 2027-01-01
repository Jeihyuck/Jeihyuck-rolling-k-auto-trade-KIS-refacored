"""Actual current native quote->protective HOLD/SELL evaluator profiling.
Same approved d232 prepared native WS, complete 5/10/15 holdings and eight
original candidate policy inputs, actual BUY/SELL fake and exact receipts.
No source policy edits or cross-call reuse.
"""
import os,json,unittest
from time import perf_counter_ns,thread_time_ns
from collections import Counter,defaultdict
from threading import local
from contextlib import ExitStack
from unittest.mock import patch
import sqlalchemy as sa
import test_buy_risk_native_profile_0102 as original
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4 import us_hard_stop_protection as hard
from trader.compact_core_v4 import us_soft_stop_protection as soft
from trader.compact_core_v4 import us_runner_protection as runner
from trader.us import entry_exit_contract as contracts

class NativeProtectivePolicyProfile(original.BuyRiskNativeProfile):
    def start(self,n=5):
        c=super().start(n);wave=c.prove_current_protection
        def complete_wave(*a,**kw):
            t=perf_counter_ns();cpu=thread_time_ns()
            try:return wave(*a,**kw)
            finally:self.wave.append(dict(wall=(perf_counter_ns()-t)/1e6,cpu=(thread_time_ns()-cpu)/1e6))
        c.prove_current_protection=complete_wave
        if self.profile:
            def before(conn,cur,stmt,params,ctx,many):
                rec=getattr(self.tls,"record",None)
                if rec is None:return
                ctx._policy_start=perf_counter_ns()
                u=stmt.lstrip().upper();rec["count"]["sql"]+=1
                rec["count"]["lock"]+=int("FOR UPDATE" in u)
                rec["count"]["dml"]+=int(u.startswith(("INSERT ","UPDATE ","DELETE ")))
            def after(conn,cur,stmt,params,ctx,many):
                rec=getattr(self.tls,"record",None)
                if rec is not None and hasattr(ctx,"_policy_start"):
                    rec["sql_ms"].append((perf_counter_ns()-ctx._policy_start)/1e6)
            sa.event.listen(c.engine,"before_cursor_execute",before);sa.event.listen(c.engine,"after_cursor_execute",after)
            self.addCleanup(sa.event.remove,c.engine,"before_cursor_execute",before)
            self.addCleanup(sa.event.remove,c.engine,"after_cursor_execute",after)
        return c
    def visit(self,name,fn):
        def wrapped(*args,**kw):
            rec=getattr(self.tls,"record",None)
            if rec is None:return fn(*args,**kw)
            t=perf_counter_ns();cpu=thread_time_ns();status="EXCEPTION"
            try:
                result=fn(*args,**kw);status="RETURN";return result
            finally:
                rec["calls"][name].append(dict(wall=(perf_counter_ns()-t)/1e6,cpu=(thread_time_ns()-cpu)/1e6,status=status))
        return wrapped
    def primary(self,name,fn):
        def wrapped(*args,**kw):
            assert getattr(self.tls,"record",None) is None
            rec=dict(kind=name,count=Counter(),calls=defaultdict(list),sql_ms=[])
            if name!="candidates":rec["symbol"]=args[1].item.event.symbol if len(args)>1 else kw["claim"].item.event.symbol
            self.tls.record=rec;t=perf_counter_ns();cpu=thread_time_ns();status="EXCEPTION"
            try:
                out=fn(*args,**kw)
                if name=="hold":status=out
                elif name=="reserve":status=out.status
                else:status=len(out)
                return out
            finally:
                rec.update(wall=(perf_counter_ns()-t)/1e6,cpu=(thread_time_ns()-cpu)/1e6,status=status)
                rec["count"]=dict(rec["count"]);rec["calls"]=dict(rec["calls"]);rec["sql_total_ms"]=sum(rec.pop("sql_ms"))
                self.records.append(rec);self.tls.record=None
        return wrapped
    def test_native_risk_path(self):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]);mode=os.environ["CC_V4_BUY_RISK_MODE"]
        assert mode in ("empty","peer")
        slot=int(os.environ["CC_V4_BUY_RISK_SLOT"]);self.profile=os.environ["CC_V4_POLICY_PROFILE"]=="1"
        self.wave=[];self.records=[];self.tls=local();t=perf_counter_ns()
        if not self.profile:super().test_native_risk_path();end=perf_counter_ns()
        else:
            with ExitStack() as st:
                for module,attr,name in (
                    (hard,"evaluate_us_hard_stop","hard.direct"),
                    (soft,"evaluate_us_hard_stop","hard.from_soft"),
                    (soft,"evaluate_us_soft_stop","soft"),
                    (runner,"evaluate_us_runner_protection","runner"),
                    (hard,"verify_us_entry_exit_contract","contract.hard"),
                    (runner,"verify_us_entry_exit_contract","contract.runner"),
                    (contracts,"verify_us_entry_exit_contract","contract.integrity"),
                    (contracts,"_sha","contract.hash"),
                    (hard,"us_entry_exit_contract_integrity_state","contract.integrity_state"),
                    (runner,"deepcopy","runner.deepcopy"),
                    (original,"evaluate_us_entry_advisory","candidate.timing"),
                    (original,"evaluate_us_frozen_entry_policy","candidate.policy"),
                ):
                    st.enter_context(patch.object(module,attr,self.visit(name,getattr(module,attr))))
                for module,attr,name in (
                    (IsolatedUSSessionRuntime,"complete_pb1_hold","hold"),
                    (IsolatedUSSessionRuntime,"reserve_hard_stop","reserve"),
                    (original,"native_candidates","candidates"),
                ):
                    st.enter_context(patch.object(module,attr,self.primary(name,getattr(module,attr))))
                super().test_native_risk_path();end=perf_counter_ns()
            valid=[r for r in self.records if r["kind"]=="hold" and r["status"]=="US_NATIVE_PROTECTION_HOLD_RECORDED"]
            signal=[r for r in self.records if r["kind"]=="hold" and r["status"]=="US_HARD_STOP_REQUIRES_ORDER"]
            reserve=[r for r in self.records if r["kind"]=="reserve"]
            candidate=[r for r in self.records if r["kind"]=="candidates"]
            assert len(valid)==n and len(signal)==len(reserve)==len(candidate)==1
            for row in valid:
                q=row["calls"]
                for name,num in (("hard.direct",1),("hard.from_soft",1),("soft",1),("runner",1),
                    ("contract.hard",2),("contract.runner",1),("contract.integrity",2),("contract.integrity_state",2)):
                    assert len(q[name])==num,(name,num,q)
                assert len(q["contract.hash"])>=5
            assert len(signal[0]["calls"]["hard.direct"])==1 and "soft" not in signal[0]["calls"]
            assert reserve[0]["status"]=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED" and len(reserve[0]["calls"]["hard.direct"])==1
            assert candidate[0]["status"]==8 and len(candidate[0]["calls"]["candidate.timing"])==len(candidate[0]["calls"]["candidate.policy"])==8
        assert len(self.wave)==1
        print("PROTECTIVE_POLICY_BASELINE "+json.dumps(dict(n=n,mode=mode,slot=slot,profile=self.profile,actual_hold_count=n,
            outer_lifecycle_ms=(end-t)/1e6,wave=self.wave[0],records=self.records,
            synthetic_source=True,auth=False)),flush=True)
