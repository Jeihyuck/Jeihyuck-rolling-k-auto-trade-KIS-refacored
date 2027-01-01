"""Exact d232 native full SELL claim history profile and genuine rare controls.

Normal workload is actual native-shaped WS and receipt full lifecycle. Rare
rearm and existing late prior claim tests are separately labeled (no broker).
No repository source changes or authority.
"""
from contextlib import contextmanager
from collections import Counter
from threading import local
from time import perf_counter_ns,thread_time_ns
from unittest.mock import patch
from decimal import Decimal
from datetime import date
import os,unittest
import sqlalchemy as sa
from trader.execution_claims import DurableExecutionClaimRepo
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.settlement.schema import applications,evidence
from test_native_final_send_profile import ActualProfile
from validation_kr_balance_rearm_current_receipt import KRBalanceNativeCurrent
from test_balance_denial_rearm import USBalanceDenialRearm
from test_reservation_gateway import ReservationGatewayContract
import test_us_session_runtime as us
import test_us_20261021_claim_late_fill as late

@contextmanager
def profile_history():
    active=local();rows=[];fn=DurableExecutionClaimRepo.record_observation
    def before(conn,cur,stmt,params,ctx,many):
        state=getattr(active,"current",None)
        if state is None:return
        ctx._history_ns=perf_counter_ns()
        u=stmt.upper();norm=" ".join(u.split())
        if norm.startswith("SELECT"):
            if "FOR UPDATE" in norm:
                kind="action_lock" if state["action_table"].upper() in norm else "attempt_lock"
            elif "ORDER BY" in norm and "ATTEMPT_NO" in norm:kind="latest"
            elif state["attempt_table"].upper() in norm and "CUMULATIVE_FILLED_QTY" in norm and ("!=" in norm or "<>" in norm):kind="other_qty"
            elif state["action_table"].upper() in norm:kind="action_snapshot"
            else:kind="other_read"
        elif norm.startswith("UPDATE"):kind="update"
        else:kind="other"
        ctx._history_kind=kind;state["counts"][kind]+=1;state["sql"]+=1
    def after(conn,cur,stmt,params,ctx,many):
        state=getattr(active,"current",None)
        if state is not None:
            elapsed=(perf_counter_ns()-ctx._history_ns)/1e6
            k=ctx._history_kind
            state["sql_ms"][k]=state["sql_ms"].get(k,0.)+elapsed
    def wrapped(owner,identity,*args,**kw):
        # Calls that open their own txn recurse with _conn; record actual
        # primitive, not the inclusive duplicate outer call.
        conn=kw.get("_conn")
        if conn is None:return fn(owner,identity,*args,**kw)
        assert getattr(active,"current",None) is None and conn.in_transaction()
        state=dict(state=kw["state"],qty=kw["cumulative_filled_qty"],authoritative=kw["authoritative"],
            counts=Counter(),sql=0,sql_ms={},action_table=owner.actions.name,attempt_table=owner.attempts.name)
        active.current=state;wall=perf_counter_ns();cpu=thread_time_ns();result="EXCEPTION"
        try:
            answer=fn(owner,identity,*args,**kw);result=answer.action_state;return answer
        finally:
            state.update(wall=(perf_counter_ns()-wall)/1e6,cpu=(thread_time_ns()-cpu)/1e6,result=result)
            state["counts"]=dict(state["counts"]);rows.append(state);active.current=None
    sa.event.listen(sa.engine.Engine,"before_cursor_execute",before);sa.event.listen(sa.engine.Engine,"after_cursor_execute",after)
    try:
        with patch.object(DurableExecutionClaimRepo,"record_observation",wrapped):yield rows
    finally:sa.event.remove(sa.engine.Engine,"before_cursor_execute",before);sa.event.remove(sa.engine.Engine,"after_cursor_execute",after)

class NormalHistory(ActualProfile):
    def exercise_profile(self,n):
        wall=perf_counter_ns()
        with profile_history() as rows:super().exercise_profile(n)
        elapsed=(perf_counter_ns()-wall)/1e6
        states=Counter(r["state"] for r in rows)
        self.assertEqual(Counter(dict(UNRESOLVED=n,ACKED=n,PARTIALLY_FILLED=n,FILLED=n)),states)
        self.assertTrue(all(r["counts"].get("action_lock")==r["counts"].get("attempt_lock")==r["counts"].get("latest")==r["counts"].get("other_qty")==1 for r in rows))
        print("NATIVE_CLAIM_HISTORY_NORMAL",dict(market=self.scope.market,n=n,elapsed=elapsed,rows=rows,orders=n,duplicate=0),flush=True)
    def test_kr_history(self):self.run_profile("KR")
    def test_us_history(self):self.run_profile("US")

class RareKR(KRBalanceNativeCurrent):
    def test_actual_rearm_history(self):
        start=perf_counter_ns()
        with profile_history() as rows:
            self.start();p=self.receive();self.assertEqual("APPLIED",self.rt.receipts.drain_sell(p))
            f=self.receive(True);self.assertEqual("APPLIED",self.rt.receipts.drain_sell(f));self.restart()
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(f))
        with self.engine.connect() as c:
            a=c.execute(sa.select(applications)).mappings().one()
            hs=c.execute(sa.select(self.g.attempts.c.attempt_no,self.g.attempts.c.cumulative_filled_qty).order_by(self.g.attempts.c.attempt_no)).all()
        self.assertEqual([(1,None),(2,10)],hs);self.assertEqual((10,Decimal(940)),(a["applied_qty"],a["applied_notional"]))
        self.assertEqual(["new"],self.fake.requests)
        print("NATIVE_CLAIM_HISTORY_REARM",dict(market="KR",elapsed=(perf_counter_ns()-start)/1e6,rows=rows,attempts=2,orders=1,duplicate=0),flush=True)

class RareUS(USBalanceDenialRearm):
    def test_actual_rearm_history(self):
        start=perf_counter_ns()
        with profile_history() as rows:
            self.retire()
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.rearm().status)
            ident=self.r["identity"]
            permit=self.runtime.arm_sell(identity=ident,symbol="A",attempt_id="retry",writer_term=1,
                custody_snapshot_id=self.fresh,verified_fresh_quote=True)
            self.assertIsNotNone(permit);fake=FakeTransport()
            self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
            self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,ident,"A","retry","retry-key","201","SELL"))
            for qty in (4,10):
                d=self.runtime.receipts.receive(identity=ident,symbol="A",attempt_id="retry",
                    observation=us.receipt(ident,"retry-key","201","SELL",10,qty,"93"),authoritative_fill=True)
                self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
                self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        with self.engine.connect() as c:
            a=c.execute(sa.select(applications)).mappings().one()
            hs=c.execute(sa.select(self.g.attempts.c.attempt_no,self.g.attempts.c.cumulative_filled_qty).order_by(self.g.attempts.c.attempt_no)).all()
        self.assertEqual([(1,None),(2,10)],hs);self.assertEqual((10,Decimal(930)),(a["applied_qty"],a["applied_notional"]))
        self.assertEqual(["retry"],fake.requests)
        print("NATIVE_CLAIM_HISTORY_REARM",dict(market="US",elapsed=(perf_counter_ns()-start)/1e6,rows=rows,attempts=2,orders=1,duplicate=0),flush=True)

class LateClaimCore(unittest.TestCase):
    setUp=ReservationGatewayContract.setUp
    tearDown=ReservationGatewayContract.tearDown
    def run_existing(self,fn):
        # Original DA claim contract functions, unchanged assertions, run
        # against actual isolated V4 PG claim tables. This is a semantic
        # ledger control, not a fabricated native SELL or external order.
        ident=SemanticActionIdentity("practice",self.account,"US",self.scope.epoch,
            "US_STANDARD","late-core-cycle","SELL:HARD_STOP_FULL_EXIT",self.scope.trading_date)
        with profile_history() as rows:fn(self.g.claims,ident)
        print("NATIVE_CLAIM_HISTORY_LATE_CORE",dict(case=fn.__name__,rows=rows,actual_pg=True,transport=0),flush=True)
    def test_late_keeps_current_fence(self):self.run_existing(late.test_late_old_partial_fill_keeps_new_live_claim_fenced)
    def test_late_overfill(self):self.run_existing(late.test_broker_overfill_is_visible_and_fences_new_submission)
    def test_late_reaggregate(self):self.run_existing(late.test_new_attempt_finish_reaggregates_old_fill_exactly_once)
