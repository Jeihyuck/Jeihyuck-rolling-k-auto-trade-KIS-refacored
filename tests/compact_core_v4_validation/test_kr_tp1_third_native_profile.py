"""Isolated measurement only of the exact previously green third fixture.
Disjoint boundary wall/driver SQL and inclusive nested callback time.
No speed claim, no production or real order. Cold source loss separate.
"""
from collections import Counter,defaultdict
from contextlib import ExitStack
from pathlib import Path
from time import perf_counter_ns
from unittest.mock import patch
from datetime import timedelta
import json,os,sys,subprocess
import sqlalchemy as sa
from test_kr_tp1_third_final_fixture import KRActualThirdFinal
from kr_tp1_third_final_fixture import KRThirdFinalFixture,THIRD_SPEC
from kr_tp1_selected_retry_fixture import SPEC
from kr_tp1_selected_cancel_fixture import ATTEMPT,FillCapture,one
from trader.settlement.core import SettlementConflict
import kr_tp1_third_final_fixture as native_third

class BoundaryProfile:
    def __init__(self,engine):
        self.engine=engine;self.records=[];self.running=False

    def run(self,label,fn,m):
        assert not self.running
        self.running=True
        sql=Counter();dbns=0;begun={};tx=Counter();callbacks=defaultdict(lambda:[0,0])
        transport_before=len(m.fx.transport.requests)
        def before(conn,cursor,statement,parameters,context,executemany):
            token=statement.lstrip().split(None,1)[0].upper() if statement.strip() else "EMPTY"
            sql[token]+=1;begun[id(context)]=perf_counter_ns()
        def after(conn,cursor,statement,parameters,context,executemany):
            nonlocal dbns
            dbns+=perf_counter_ns()-begun.pop(id(context))
        def tx_counter(name):
            def add(*args):tx[name]+=1
            return add
        def wrap(obj,name,key,stack):
            original=getattr(obj,name)
            def exact(*a,**kw):
                start=perf_counter_ns();callbacks[key][0]+=1
                try:return original(*a,**kw)
                finally:callbacks[key][1]+=perf_counter_ns()-start
            stack.enter_context(patch.object(obj,name,new=exact))
        listeners=[(self.engine,"before_cursor_execute",before),(self.engine,"after_cursor_execute",after)]
        listeners.extend((self.engine,n,tx_counter(n)) for n in ("begin","commit","rollback"))
        listeners.extend((self.engine.pool,n,tx_counter(n)) for n in ("checkout","checkin"))
        with ExitStack() as stack:
            for base,n,cb in listeners:
                sa.event.listen(base,n,cb);stack.callback(sa.event.remove,base,n,cb)
            for obj,prefix,names in (
                (m,"third",("initial","chain","expected_proof","local_retry","link","current_inventory","terminal_evidence",
                           "retention_matches","complete_preio_roots","_own_economics_exact")),
                (m.second,"second",("remaining_evidence","chain","expected_proof","local_retry","second_leg","_own_economics_exact")),
                (m.second.prior,"first",("verify_cancelled","econ","prior_complete")),
                (native_third,"common",("audit_kr_native_second_cancelled_terminal_fixture","audit_kr_native_third_full_terminal_fixture"))):
                for name in names:wrap(obj,name,prefix+"."+name,stack)
            start=perf_counter_ns()
            try:result=fn()
            finally:
                wall=perf_counter_ns()-start
                self.running=False
        assert not begun
        self.records.append(dict(boundary=label,queries=sum(sql.values()),sql_verbs=dict(sql),wall_ms=wall/1e6,
            driver_ms=dbns/1e6,transactions_and_pool=dict(tx),
            inclusive_callbacks={n:dict(calls=v[0],ms=v[1]/1e6) for n,v in sorted(callbacks.items())},
            fake_posts=len(m.fx.transport.requests)-transport_before))
        return result

class KRThirdNativeProfile(KRActualThirdFinal):
    def positive(self,prof=None):
        original=KRThirdFinalFixture.capture_cutoff
        if prof is None:
            claim,hp,snapshot,cutoff,reader=self.fixture_third()
        else:
            def capture(m,*a,**kw):return prof.run("01_complete_current_cutoff",lambda:original(m,*a,**kw),m)
            with patch.object(KRThirdFinalFixture,"capture_cutoff",new=capture):
                claim,hp,snapshot,cutoff,reader=self.fixture_third()
        m=self.third;e=self.executor
        def run(name,fn):return fn() if prof is None else prof.run(name,fn,m)
        with m.installed():
            self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",
                run("02_reserve_same_writer",lambda:m.reserve(claim,hp,snapshot)).status)
            permit=run("03_native_arm",lambda:m.preio.arm_selected(THIRD_SPEC.attempt,snapshot))
            self.assertIsNotNone(permit)
            self.assertEqual("FAKE_ACK_OBSERVED",run("04_fake_dispatch",lambda:m.preio.dispatch_selected(permit,self.transport)))
            ack,book=run("05_fixture_book_assembly",lambda:self.third_sources(m,2,26))
            m.acks[THIRD_SPEC.stage]=ack;m.books[THIRD_SPEC.stage]=book
            bound=dict(identity=e.identity,symbol=self.symbol,attempt_id=THIRD_SPEC.attempt,client_key=THIRD_SPEC.client)
            self.assertEqual("ACK_BOUND_NO_DISPATCH",run("06_original_ack_bind",lambda:m.receipts.bind_sell_ack(**bound,receipt=ack)))
            self.now+=timedelta(seconds=2)
            rr=run("07_original_receipt_pending",lambda:m.receipts.receive_sell(**bound,broker_order_no=THIRD_SPEC.odno,book=book))
            self.assertEqual("APPLIED",run("08_native_economic_apply",lambda:m.receipts.drain_sell(rr)))
            def capture_terminal():
                h=self.custody();self.assertEqual((0,True),(h["holding"],h["uncertain"]))
                return FillCapture(rr,book,ack,self.now,h["snapshot_id"],h["revision"])
            m.closed[THIRD_SPEC.stage]=run("09_virtual_terminal_capture",capture_terminal)
            m.balance=run("10_original_fresh_zero_custody",lambda:self.fresh(0))
            audit=run("11_locked_terminal_audit",m.read_terminal)
            self.assertEqual(("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",5,0,0,False,False),
                (audit.status,audit.confirmed_stage_fill,audit.remaining_target,audit.diagnostic_qty,audit.order_authorized,audit.stage_completed))
            self.assertEqual("APPLIED",run("12_exact_applied_replay",lambda:m.receipts.drain_sell(rr)))
        self.assertEqual(["a","stop",ATTEMPT,SPEC.attempt,THIRD_SPEC.attempt],self.transport.requests)
        self.assertEqual((3,5,1),(self.count(self.g.actions),self.count(self.g.attempts),reader.call_count))
        return rr

    def test_exact_third_profile_sample(self):
        prof=BoundaryProfile(self.engine)
        self.positive(prof)
        self.assertEqual(12,len(prof.records));self.assertEqual(1,sum(x["fake_posts"] for x in prof.records))
        self.assertTrue(all(x["queries"]==sum(x["sql_verbs"].values()) and x["driver_ms"]>=0 and x["wall_ms"]>=0 for x in prof.records))
        # The total is the measured disjoint third boundaries only. Prior
        # two-leg fixture setup, external KIS latency, virtual wait and
        # framework/test runtime are deliberately not part of it.
        print("KR_TP1_THIRD_BOUNDARY_PROFILE",json.dumps(dict(engine=self.engine.dialect.name,
            sample=getattr(self,"sample","independent"),mode="ACTUAL_EXACT_SYNTHETIC_THIRD_NATIVE_BOUNDARIES",
            first_two_setup_excluded=True,callback_times_inclusive_non_additive=True,real_orders=0,source_gets=1,
            candidate_fake_posts=1,total_wall_ms=sum(x["wall_ms"] for x in prof.records),
            total_queries=sum(x["queries"] for x in prof.records),boundaries=prof.records),sort_keys=True))

    def test_actual_cold_source_loss_no_digest_rehydrate(self):
        rr=self.positive();m=self.third
        before=self.exact_third_snapshot();self.assertIsNotNone(m.admission)
        # True independent child with only known dedicated scratch DB path
        # (or fixed CI PG selector); no raw source, cap, proof or quote passed.
        self.engine.dispose()
        script=Path(__file__).resolve().with_name("kr_tp1_third_cold_inspect.py")
        arg="--pg" if self.engine.dialect.name=="postgresql" else str(Path(self.tmp.name)/"gateway.sqlite")
        env={k:os.environ[k] for k in ("PATH","HOME","PYTHONPATH","CC_V4_ISOLATED_PG","US_KIS_GLOBAL_RATE_GOVERNOR","PYTHON_DOTENV_DISABLED")}
        child=subprocess.run([sys.executable,str(script),arg],env=env,capture_output=True,text=True,timeout=60,check=True)
        result=json.loads(child.stdout.strip().splitlines()[-1])
        self.assertNotEqual(os.getpid(),result["pid"]);self.assertEqual(os.getpid(),result["ppid"])
        self.assertEqual("COLD_TYPED_TERMINAL_SOURCE_HOLD",result["status"])
        self.assertTrue(result["dedicated_read_only"])
        self.assertFalse(result["reconstructed_from_digest"] or result["order_authorized"] or result["stage_authorized"])
        self.assertEqual(before,self.exact_third_snapshot())
        # Actual selected fixture loses both its own and the prior source
        # references. Do not rebuild from DB hashes or restamp local clocks.
        m.admission=None;m.io_admission.set(None);m.cutoff=None;m.balance=None;m.cap=None;m.cancel=None
        m.closed.clear();m.acks.clear();m.books.clear()
        m.second.cutoff=None;m.second.balance=None;m.second.cancel2=None;m.second.partial_cap=None
        m.second.cap=None;m.second.cancel=None;m.second.closed.clear();m.second.acks.clear();m.second.books.clear()
        self.assertEqual("FIXTURE_THIRD_TERMINAL_UNPROVEN",m.read_terminal().status)
        with self.assertRaises(SettlementConflict):m.receipts.drain_sell(rr)
        self.assertEqual(before,self.exact_third_snapshot())
        self.assertEqual(["a","stop",ATTEMPT,SPEC.attempt,THIRD_SPEC.attempt],self.transport.requests)
        result.pop("pid");result.pop("ppid")
        print("KR_TP1_THIRD_COLD_SOURCE",json.dumps(result|dict(typed_after_source_loss="FIXTURE_THIRD_TERMINAL_UNPROVEN",
            selected_applied_replay_held=True,exact_durable_snapshot_unchanged=True,true_independent_process=True,
            third_sidecar_retained_admission_digest_only=True,admission_memory_loss=True),sort_keys=True))
