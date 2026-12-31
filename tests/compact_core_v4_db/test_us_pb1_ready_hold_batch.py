"""Exact native ready-HOLD batch vs independent completion, disposable PG."""
import ast
from contextlib import nullcontext
from datetime import timedelta
from decimal import Decimal
from hashlib import sha1
from pathlib import Path
from time import perf_counter,process_time,sleep
from concurrent.futures import ThreadPoolExecutor
from threading import Event,Lock
from unittest.mock import patch
import math,os,statistics,unittest,sys,gc,json
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.us_pb1_ready_hold_batch import RETRY,RECORDED
import trader.compact_core_v4.us_pb1_ready_hold_batch as batchmod
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
import trader.compact_core_v4.us_session_runtime as rtmod
from trader.execution_state import SemanticActionIdentity
import test_us_prepared_lifecycle as life
from test_balance_poll import witness

BASE_BLOB="c24857f22415ee11fbaafdec79bb002fabdb6dd5"


def make_fixture(use_batch):
    class ReadyFixture(life.PreparedLifecycle):
        def _phase(self,name,fn,*a,**kw):
            started=perf_counter()
            try:return fn(*a,**kw)
            finally:
                elapsed=(perf_counter()-started)*1000
                with self.phase_lock:
                    self.phase_ms[name]=self.phase_ms.get(name,0.)+elapsed
                    self.phase_max_ms[name]=max(self.phase_max_ms.get(name,0.),elapsed)

        def _instrument_runtime(self):
            # Diagnostics only, identically installed in both paired arms.
            # Inclusive per-call durations can overlap concurrent roster
            # workers or nest under native proof; never sum them as wall.
            rt=self.runtime
            names=("offer_bars","reserve_verified_entry","arm_buy","dispatch_buy_fake",
                   "refresh_buy_cash","refresh_custody","activate_settled_pb1_holding",
                   "reserve_hard_stop","arm_sell","dispatch_sell_fake","refresh_sell_cash","review_close")
            for obj,methods,prefix in ((rt,names,""),(rt.receipts,("receive","drain"),"receipt.")):
                for name in methods:
                    original=getattr(obj,name)
                    def measured(*a,_original=original,_name=prefix+name,**kw):
                        return self._phase(_name,_original,*a,**kw)
                    setattr(obj,name,measured)

        def prepare(self,*a,**kw):
            self.phase_lock=Lock();self.phase_ms={};self.phase_max_ms={}
            result=self._phase("prepare",super().prepare,*a,**kw)
            self._instrument_runtime()
            return result

        def restart(self,*a,**kw):
            result=self._phase("restart",super().restart,*a,**kw)
            self._instrument_runtime()
            return result

        def native_ready(self,hp,symbols,mark=100):
            args={}
            for p in hp.proven:
                if p.owner!="US_STANDARD" or p.symbol not in symbols:continue
                q,native=life.hard_fixture(self.us,mark,symbol=p.symbol,cycle=p.cycle_id,qty=p.quantity,orderable=p.orderable)
                quote=self.native_quote(p.symbol,mark)
                native.pop("now");native["holdings"]=hp
                if p.symbol==self.symbol:
                    native["position"]["entry_price"]=float(self.inputs["limit_price"])
                    native["evidence"]["verified_entry_price"]=float(self.inputs["limit_price"])
                risk=dict(scope=self.us,symbol=p.symbol,contract_sha=native["evidence"]["contract_sha"],
                    verified_native_risk_row=True,pilot_enabled=False)
                runner=native["evidence"]|dict(verified_high=max(100.,native["position"]["entry_price"]),high_verified=True,
                    trend_state="HEALTHY",trend_verified=True,partial_stage_status="NOT_TRIGGERED",
                    final_stage_status="NOT_TRIGGERED",atr_evidence={"valid":True,"atr14":1.,"two_completed_below_stop":False,"stop":90.})
                self.assertEqual(("QUEUED",),self.runtime.offer_quote(quote))
                args[p.symbol]=native|dict(risk_witness=risk,runner_evidence=runner,
                    custody_snapshot_id=self.protection_snaps[p.symbol])
            out=[]
            for _ in range(len(args)):
                claim=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
                self.assertIsNotNone(claim)
                self.assertIn(claim.item.event.symbol,args)
                out.append((claim,args.pop(claim.item.event.symbol)))
            self.assertFalse(args)
            return tuple(out)

        def ready_source(self,hp):
            def source(scope):
                self.source_calls=getattr(self,"source_calls",0)+1
                return witness(scope,self.account,self.now,tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in hp.proven))
            if hp.pb1_symbols:
                result=self.runtime.refresh_pb1_balance_source(read_balance=source)
                self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
                self.protection_snaps=dict(result.snapshots)
            else:
                self.assertEqual("BALANCE_SOURCE_VERIFIED",self.runtime.poll_balance_source(read_balance=source).status)
                self.protection_snaps={}

        def prove_current_protection(self,**kw):
            return self._phase("protection_total",self._prove_current_protection,**kw)

        def _prove_current_protection(self,*,symbols=None,refresh=True,holdings=None,**unused):
            hp=holdings or self.holdings()
            if refresh:self._phase("protection_source",self.ready_source,hp)
            if self.symbol not in hp.pb1_symbols:
                self.inputs["quote"]=self.native_quote(self.symbol,self.quote.last,bid=self.quote.bid,ask=self.quote.ask)
            members=sorted(p.symbol for p in hp.proven if p.owner=="US_STANDARD" and (symbols is None or p.symbol in symbols))
            for i in range(0,len(members),4):
                batch=members[i:i+4]
                ready=self._phase("protection_admission",self.native_ready,hp,batch)
                start=perf_counter()
                if use_batch and len(ready)>1:
                    self.batch_calls=getattr(self,"batch_calls",0)+1
                    sites=[]
                    original_require=batchmod._require
                    def traced(ok):
                        if not ok:sites.append(sys._getframe(1).f_lineno)
                        return original_require(ok)
                    with patch.object(batchmod,"_require",traced):
                        statuses=self.runtime.complete_pb1_ready_holds(ready)
                    if statuses==(RETRY,)*len(ready):
                        # This synthetic healthy scenario has no urgent
                        # signal. Count ALL retry/fallback work, verify no
                        # batch mutation, then explicitly use original
                        # independent safe completion. The product method
                        # does not auto-fallback or ignore urgent work.
                        self.batch_retries=getattr(self,"batch_retries",0)+1
                        self.retry_sites=getattr(self,"retry_sites",[])+[sites or ["db_or_other_refusal"]]
                        e=self.runtime._inbox.events
                        with self.engine.connect() as db:
                            self.assertEqual(len(ready),db.execute(sa.select(sa.func.count()).select_from(e).where(
                                e.c.identity.in_([c.identity for c,a in ready]),e.c.state=="CLAIMED")).scalar_one())
                            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(e).where(
                                e.c.urgent_hard.is_(True),e.c.state.in_(("PENDING","CLAIMED")))).scalar_one())
                        statuses=tuple(self.runtime.complete_pb1_hold(c,**a) for c,a in ready)
                    # Any explicit non-HOLD classification is unexpected in
                    # this all-HOLD workload and remains a hard failure.
                else:
                    statuses=tuple(self.runtime.complete_pb1_hold(c,**a) for c,a in ready)
                self.batch_elapsed_ms=getattr(self,"batch_elapsed_ms",0)+(perf_counter()-start)*1000
                self.assertEqual((RECORDED,)*len(ready),statuses)
                self.hold_members=getattr(self,"hold_members",0)+len(ready)
    return ReadyFixture("test_full_lifecycle_5")


def original_hold():
    path=os.environ["CC_V4_READY_HOLD_BASE_RUNTIME"]
    data=Path(path).read_bytes()
    assert sha1(b"blob "+str(len(data)).encode()+bytes(1)+data).hexdigest()==BASE_BLOB
    tree=ast.parse(data)
    klass=next(n for n in tree.body if isinstance(n,ast.ClassDef) and n.name=="IsolatedUSSessionRuntime")
    method=next(n for n in klass.body if isinstance(n,ast.FunctionDef) and n.name=="complete_pb1_hold")
    env=vars(rtmod).copy()
    exec(compile(ast.Module(body=[method],type_ignores=[]),path,"exec"),env)
    return env["complete_pb1_hold"]


@unittest.skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1","PG batch is opt-in; SQLite retains independent path")
class ReadyHoldBatchTests(unittest.TestCase):
    def setUp(self):
        self.t=make_fixture(True);self.t.setUp()
    def tearDown(self):self.t.tearDown()
    def ready(self,n=5,members=4):
        t=self.t;t.prepare(n);hp=t.holdings();t.ready_source(hp)
        return t.native_ready(hp,t.held[:members])

    def state(self,ready):
        t=self.t;e=t.inbox.events
        with t.engine.connect() as db:
            return db.execute(sa.select(e.c.state,e.c.no_order_reason,e.c.coverage_proof,e.c.coverage_digest).where(
                e.c.identity.in_([c.identity for c,a in ready])).order_by(e.c.symbol)).all()

    def test_native_full_batch_and_exact_replay_no_economics(self):
        t=self.t;ready=self.ready()
        self.assertEqual((RECORDED,)*4,t.runtime.complete_pb1_ready_holds(ready))
        rows=self.state(ready);self.assertEqual(4,len(rows))
        self.assertTrue(all(r.state=="NO_ORDER" and r.coverage_proof and r.coverage_digest for r in rows))
        self.assertEqual((RETRY,)*4,t.runtime.complete_pb1_ready_holds(ready))
        self.assertEqual(rows,self.state(ready))
        self.assertEqual(0,t.count(t.g.reservations));self.assertEqual(0,t.count(t.buy.reserved))
        self.assertEqual(0,t.count(t.g.dispatch_journal))

    def test_wrong_snapshot_corrupt_or_history_fail_atomically(self):
        t=self.t;ready=self.ready()
        c,a=ready[-1]
        corrupt=tuple(ready[:-1])+((c,a|{"custody_snapshot_id":"account-balance-wrong"}),)
        self.assertEqual((RETRY,)*4,t.runtime.complete_pb1_ready_holds(corrupt))
        self.assertTrue(all(r.state=="CLAIMED" for r in self.state(ready)))
        # Corrupt source token must remain a block, not a cached prior proof.
        with t.engine.begin() as db:
            saved=db.execute(sa.select(t.g.custody.c.account_source_proof).where(t.g.custody.c.symbol==c.item.event.symbol)).scalar_one()
            db.execute(t.g.custody.update().where(t.g.custody.c.symbol==c.item.event.symbol).values(account_source_proof=saved|{"source_token":"0"*32}))
        self.assertEqual((RETRY,)*4,t.runtime.complete_pb1_ready_holds(ready))
        self.assertTrue(all(r.state=="CLAIMED" for r in self.state(ready)))
        with t.engine.begin() as db:
            db.execute(t.g.custody.update().where(t.g.custody.c.symbol==c.item.event.symbol).values(account_source_proof=saved))
            # Even an old terminal-looking runner action without linked
            # original evidence is not a fast-path NOT_TRIGGERED stage.
            db.execute(t.g.actions.insert().values(action_key="f"*64,env="practice",market="US",
                account_id=t.account,trading_epoch_id="old-epoch",strategy_owner="US_STANDARD",
                lifecycle_id="cycle-"+c.item.event.symbol,action="SELL:PROFIT_DEFENSE_PARTIAL",
                action_instance="e"*64,target_qty=1,cumulative_filled_qty=1,remaining_target_qty=0,
                action_state="SATISFIED",trade_date=t.us.trading_date-timedelta(days=1)))
        self.assertEqual((RETRY,)*4,t.runtime.complete_pb1_ready_holds(ready))
        self.assertTrue(all(r.state=="CLAIMED" for r in self.state(ready)))
        with t.engine.begin() as db:db.execute(t.g.actions.delete().where(t.g.actions.c.action_key=="f"*64))
        self.assertEqual((RECORDED,)*4,t.runtime.complete_pb1_ready_holds(ready))

    def _scope_diagnostic(self,ready,label):
        """Report exact refusal boundary without relaxing any product budget."""
        t=self.t;sites=[];times=[];native_denials=[];statements=[];sql_errors=[]
        require=batchmod._require;clock=batchmod.monotonic;native=batchmod._ready_current
        def check(ok):
            if not ok:
                f=sys._getframe(1);sites.append(dict(fn=f.f_code.co_name,line=f.f_lineno))
            return require(ok)
        def sample():
            value=clock();times.append(value);return value
        def native_check(runtime,claim,args):
            actual=native(runtime,claim,args)
            if not actual:
                e=claim.item.event
                native_denials.append(dict(symbol=e.symbol,source=e.source_at.isoformat(),observed=e.observed_at.isoformat(),
                    clock=runtime._protection_gate.clock().isoformat(),claimed_term=claim.term))
            return actual
        def before(conn,cursor,stmt,params,ctx,many):
            ctx._scope_replay_diag=perf_counter()
        def after(conn,cursor,stmt,params,ctx,many):
            began=getattr(ctx,"_scope_replay_diag",None)
            if began is None:return
            tables=[name for name in ("cc_v4_iso_writer","cc_v4_iso_custody","cc_v4_iso_decision_event","cc_v4_iso_decision_lane")
                if name in stmt]
            statements.append(dict(operation=stmt.split(None,1)[0],tables=tables,
                elapsed_ms=(perf_counter()-began)*1000))
        def error(ctx):
            orig=ctx.original_exception
            code=getattr(orig,"sqlstate",None) or getattr(orig,"pgcode",None)
            started=getattr(ctx.execution_context,"_scope_replay_diag",None)
            sql_errors.append(dict(sqlstate=code,elapsed_ms=None if started is None else (perf_counter()-started)*1000))
        sa.event.listen(t.engine,"before_cursor_execute",before)
        sa.event.listen(t.engine,"after_cursor_execute",after)
        sa.event.listen(t.engine,"handle_error",error)
        started=perf_counter()
        try:
            with patch.object(batchmod,"_require",check),patch.object(batchmod,"monotonic",sample),patch.object(batchmod,"_ready_current",native_check):
                result=t.runtime.complete_pb1_ready_holds(ready)
        finally:
            sa.event.remove(t.engine,"before_cursor_execute",before)
            sa.event.remove(t.engine,"after_cursor_execute",after)
            sa.event.remove(t.engine,"handle_error",error)
        elapsed=(perf_counter()-started)*1000
        trace=dict(label=label,statuses=result,require_sites=sites,native_denials=native_denials,
            writer_clock_samples_ms=[(v-times[0])*1000 for v in times] if times else [],
            sql_statements=statements,sql_errors=sql_errors,total_ms=elapsed,
            durable_states=[r.state for r in self.state(ready)],
            critical_budget_ms=batchmod.CRITICAL_BUDGET*1000)
        print("US_READY_HOLD_SCOPE_REPLAY_DIAGNOSTIC="+json.dumps(trace,sort_keys=True),flush=True)
        return result,trace

    def test_nonstring_exact_stage_scope_matches_independent_rejection(self):
        t=self.t;ready=self.ready()
        c,a=ready[-1]
        for field,value in (("portfolio_epoch_id",123),("position_lifecycle_id",123),("position_cycle_id",123)):
            with self.subTest(field=field):
                changed=a|{"position":a["position"]|{field:value},"evidence":a["evidence"]|{field:value},
                    "runner_evidence":a["runner_evidence"]|{field:value}}
                bad=tuple(ready[:-1])+((c,changed),)
                result=t.runtime.complete_pb1_ready_holds(bad)
                self.assertEqual((RETRY,)*3,result[:3])
                self.assertNotEqual(RECORDED,result[3])
                self.assertNotEqual(RECORDED,t.runtime.complete_pb1_hold(c,**changed))
                self.assertTrue(all(r.state=="CLAIMED" for r in self.state(ready)))
        changed=a|{"runner_evidence":a["runner_evidence"]|{"contract_sha":"bad"}}
        result=t.runtime.complete_pb1_ready_holds(tuple(ready[:-1])+((c,changed),))
        self.assertEqual((RETRY,)*3,result[:3])
        self.assertNotEqual(RECORDED,result[3])
        self.assertNotEqual(RECORDED,t.runtime.complete_pb1_hold(c,**changed))
        result,trace=self._scope_diagnostic(ready,"after_malformed_scope_valid_exact")
        if result==(RETRY,)*4:
            # Even on any budget/SQL refusal, prove no partial mutation before
            # retaining the original strict valid-group acceptance assertion.
            self.assertEqual(["CLAIMED"]*4,trace["durable_states"])
        self.assertEqual((RECORDED,)*4,result)

    def test_actual_statement_timeout_retains_valid_group_then_exact_replay(self):
        t=self.t;ready=self.ready();injected=[]
        def delay(conn,cursor,statement,params,ctx,many):
            if not injected and "FROM cc_v4_iso_writer" in statement and "NOWAIT" in statement:
                injected.append(1)
                # Same transaction has the existing 50ms statement timeout.
                # Real PostgreSQL 57014, not mocked product status/clock.
                conn.exec_driver_sql("SELECT pg_sleep(0.08)")
        sa.event.listen(t.engine,"after_cursor_execute",delay)
        try:
            result,trace=self._scope_diagnostic(ready,"forced_real_pg_statement_timeout")
            self.assertEqual((RETRY,)*4,result)
        finally:sa.event.remove(t.engine,"after_cursor_execute",delay)
        self.assertEqual([1],injected)
        self.assertTrue(any(x["sqlstate"]=="57014" for x in trace["sql_errors"]))
        self.assertEqual(["CLAIMED"]*4,trace["durable_states"])
        # Explicit exact valid group after rollback, never automatic retry.
        result,trace=self._scope_diagnostic(ready,"after_real_pg_statement_timeout_valid_exact")
        self.assertEqual((RECORDED,)*4,result)
        self.assertTrue(all(r.state=="NO_ORDER" for r in self.state(ready)))
        self.assertEqual(0,t.count(t.g.reservations));self.assertEqual(0,t.count(t.buy.reserved))
        self.assertEqual(0,t.count(t.g.dispatch_journal))

    def test_writer_contention_no_wait_and_claim_preserved(self):
        t=self.t;ready=self.ready()
        with t.engine.begin() as locked:
            locked.execute(sa.select(t.g.writer).where(t.g.writer.c.market=="US",t.g.writer.c.account==t.account).with_for_update())
            with ThreadPoolExecutor(max_workers=1) as pool:
                future=pool.submit(t.runtime.complete_pb1_ready_holds,ready)
                self.assertEqual((RETRY,)*4,future.result(timeout=2))
        self.assertTrue(all(r.state=="CLAIMED" for r in self.state(ready)))

    def test_urgent_existing_batch_yields_and_real_sell_once(self):
        t=self.t;ready=self.ready(n=5,members=4);sym=t.held[-1]
        q=t.native_quote(sym,93)
        item,args=life.hard_fixture(t.us,93,symbol=sym,cycle="cycle-"+sym)
        args.pop("now");args["holdings"]=t.holdings()
        urgent=t.runtime.claim_urgent_hard_stop(q,term=1,**args)
        self.assertEqual("CLAIMED_URGENT_HARD_STOP",urgent.status)
        self.assertEqual((RETRY,)*4,t.runtime.complete_pb1_ready_holds(ready))
        self.assertTrue(all(r.state=="CLAIMED" for r in self.state(ready)))
        ident=SemanticActionIdentity("practice",t.account,"US",t.us.epoch,"US_STANDARD",
            "cycle-"+sym,"SELL:HARD_STOP_FULL_EXIT",t.us.trading_date)
        snap=t.protection_snaps[sym]
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",t.runtime.reserve_hard_stop(urgent.claim,**args,
            identity=ident,attempt_id="urgent",client_order_key="urgent",writer_term=1,
            custody_snapshot_id=snap,verified_fresh_custody=True).status)
        permit=t.runtime.arm_sell(identity=ident,symbol=sym,attempt_id="urgent",writer_term=1,
            custody_snapshot_id=snap,verified_fresh_quote=True)
        self.assertIsNotNone(permit)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",t.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",t.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual(["urgent"],fake.requests)

    def test_urgent_arrives_during_writer_guard_no_lane_wait_and_batch_yields(self):
        t=self.t;ready=self.ready(n=5,members=4);sym=t.held[0]
        q=t.native_quote(sym,93)
        _,args=life.hard_fixture(t.us,93,symbol=sym,cycle="cycle-"+sym)
        args.pop("now");args["holdings"]=t.holdings()
        urgent=[]
        elapsed=[]
        fired=False
        with ThreadPoolExecutor(max_workers=1) as pool:
            def during_guard(conn,cursor,statement,params,ctx,many):
                nonlocal fired
                if not fired and "FROM cc_v4_iso_writer" in statement and "NOWAIT" in statement:
                    fired=True
                    start=perf_counter()
                    f=pool.submit(t.runtime.claim_urgent_hard_stop,q,term=1,**args)
                    # Actual urgent producer must not wait behind the ordinary
                    # batch's lane lock or term guard. If it does, this fails.
                    urgent.append(f.result(timeout=.5))
                    elapsed.append((perf_counter()-start)*1000)
            sa.event.listen(t.engine,"after_cursor_execute",during_guard)
            try:self.assertEqual((RETRY,)*4,t.runtime.complete_pb1_ready_holds(ready))
            finally:sa.event.remove(t.engine,"after_cursor_execute",during_guard)
        self.assertTrue(fired);self.assertEqual("CLAIMED_URGENT_HARD_STOP",urgent[0].status)
        # Actual same-symbol urgent preempts the old ordinary advisory
        # before the batch obtains late exact row locks.
        self.assertEqual(["PENDING","CLAIMED","CLAIMED","CLAIMED"],[r.state for r in self.state(ready)])
        ident=SemanticActionIdentity("practice",t.account,"US",t.us.epoch,"US_STANDARD",
            "cycle-"+sym,"SELL:HARD_STOP_FULL_EXIT",t.us.trading_date)
        snap=t.protection_snaps[sym]
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",t.runtime.reserve_hard_stop(urgent[0].claim,**args,
            identity=ident,attempt_id="urgent",client_order_key="urgent",writer_term=1,
            custody_snapshot_id=snap,verified_fresh_custody=True).status)
        permit=t.runtime.arm_sell(identity=ident,symbol=sym,attempt_id="urgent",writer_term=1,
            custody_snapshot_id=snap,verified_fresh_quote=True)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",t.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual(["urgent"],fake.requests)
        print("US_READY_HOLD_URGENT_INJECTION_MS",elapsed,flush=True)

    def test_clock_native_generation_change_after_update_rolls_back_all(self):
        t=self.t;ready=self.ready()
        now=t.now
        def change(conn,cursor,statement,params,ctx,many):
            if "UPDATE cc_v4_iso_decision_event SET" in statement and "coverage_proof" in statement:
                t.now+=timedelta(minutes=2)
        sa.event.listen(t.engine,"after_cursor_execute",change)
        try:self.assertEqual((RETRY,)*4,t.runtime.complete_pb1_ready_holds(ready))
        finally:
            sa.event.remove(t.engine,"after_cursor_execute",change);t.now=now
        self.assertTrue(all(r.state=="CLAIMED" and r.coverage_proof is None for r in self.state(ready)))

    def test_final_native_read_crosses_critical_budget_rolls_back(self):
        t=self.t;ready=self.ready();slow=False;slept=False
        native=t.runtime._native_quote_fence.current
        def after(conn,cursor,statement,params,ctx,many):
            nonlocal slow
            if "UPDATE cc_v4_iso_decision_event SET" in statement and "coverage_proof" in statement:slow=True
        def check(event):
            nonlocal slept
            if slow and not slept:
                slept=True;sleep(.125)
            return native(event)
        sa.event.listen(t.engine,"after_cursor_execute",after)
        try:
            with patch.object(t.runtime._native_quote_fence,"current",side_effect=check):
                result,trace=self._scope_diagnostic(ready,"forced_post_update_native_clock_delay")
                self.assertEqual((RETRY,)*4,result)
        finally:sa.event.remove(t.engine,"after_cursor_execute",after)
        self.assertTrue(slept)
        self.assertTrue(trace["writer_clock_samples_ms"] and max(trace["writer_clock_samples_ms"])>=100)
        self.assertTrue(all(r.state=="CLAIMED" for r in self.state(ready)))

    def test_budget_exceeded_no_extra_work_or_mutation(self):
        t=self.t;ready=self.ready()
        def slow(conn,cursor,statement,params,ctx,many):
            if "FROM cc_v4_iso_writer" in statement and "NOWAIT" in statement:
                sleep(.125)
        sa.event.listen(t.engine,"after_cursor_execute",slow)
        try:
            result,trace=self._scope_diagnostic(ready,"forced_writer_critical_delay")
            self.assertEqual((RETRY,)*4,result)
        finally:sa.event.remove(t.engine,"after_cursor_execute",slow)
        self.assertTrue(trace["writer_clock_samples_ms"] and max(trace["writer_clock_samples_ms"])>=100)
        self.assertTrue(all(r.state=="CLAIMED" for r in self.state(ready)))


@unittest.skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1" and os.getenv("CC_V4_READY_HOLD_REPLAY")=="1",
    "dedicated exact paired PG benchmark")
class ReadyHoldPerformance(unittest.TestCase):
    def test_exact_original_native_lifecycle_same_ready_input(self):
        old=original_hold()
        def stats(rows):
            x=sorted(rows)
            return [round(x,3) for x in (statistics.mean(x),statistics.median(x),x[math.ceil(.95*len(x))-1],x[-1])]
        failures=[]
        for n in (5,10,15):
            whole=[[],[]];phase=[[],[]];sql=[[],[]];members=[[],[]];batches=[];retries=[];retry_sites=[];sample_rows=[]
            for rep in range(10):
                for arm in ((0,1) if rep%2==0 else (1,0)):
                    t=make_fixture(bool(arm));t.setUp()
                    count=[0];sql_sum=[0.];sql_max=[0.];gc_sum=[0.];gc_count=[0];gc_started=[]
                    measure_lock=Lock()
                    def statement(conn,cursor,stmt,params,ctx,many):
                        ctx._ready_holding_diag_started=perf_counter()
                        with measure_lock:count[0]+=1
                    def after(conn,cursor,stmt,params,ctx,many):
                        began=getattr(ctx,"_ready_holding_diag_started",None)
                        if began is None:return
                        wall=(perf_counter()-began)*1000
                        with measure_lock:
                            sql_sum[0]+=wall;sql_max[0]=max(sql_max[0],wall)
                    def collection(phase,info):
                        if phase=="start":gc_started.append(perf_counter())
                        elif phase=="stop" and gc_started:
                            gc_sum[0]+=(perf_counter()-gc_started.pop())*1000;gc_count[0]+=1
                    sa.event.listen(t.engine,"before_cursor_execute",statement)
                    sa.event.listen(t.engine,"after_cursor_execute",after)
                    gc.callbacks.append(collection)
                    try:
                        with patch.object(IsolatedUSSessionRuntime,"complete_pb1_hold",old) if arm==0 else nullcontext():
                            cpu=process_time();start=perf_counter();t.exercise(n);elapsed=(perf_counter()-start)*1000
                            cpu_ms=(process_time()-cpu)*1000
                        self.assertEqual(n+n+1,t.hold_members)
                        # Existing composed fixture asserts native BUY, actual
                        # receipts, exact settled SELL, close and duplicate=0.
                        whole[arm].append(elapsed);phase[arm].append(t.batch_elapsed_ms)
                        sql[arm].append(count[0]);members[arm].append(t.hold_members)
                        if arm:
                            batches.append(t.batch_calls)
                            retries.append(getattr(t,"batch_retries",0))
                            retry_sites.extend(getattr(t,"retry_sites",[]))
                        sample=dict(load=n,rep=rep,arm=arm,whole_ms=elapsed,
                            completion_ms=t.batch_elapsed_ms,sql_count=count[0],sql_inclusive_ms=sql_sum[0],
                            sql_max_ms=sql_max[0],cpu_ms=cpu_ms,gc_ms=gc_sum[0],gc_collections=gc_count[0],
                            phase_inclusive_ms=t.phase_ms,phase_max_call_ms=t.phase_max_ms,
                            batch_retries=getattr(t,"batch_retries",0))
                        sample_rows.append(sample)
                        print("US_READY_HOLD_PHASE_SAMPLE="+json.dumps(sample,sort_keys=True),flush=True)
                    finally:
                        gc.callbacks.remove(collection)
                        sa.event.remove(t.engine,"before_cursor_execute",statement)
                        sa.event.remove(t.engine,"after_cursor_execute",after)
                        t.tearDown()
            print("US_READY_HOLD_EXACT_SAFETY",n,"pairs",len(whole[0]),"old_whole_ms",stats(whole[0]),
                "new_whole_ms",stats(whole[1]),"old_completion_ms",stats(phase[0]),"new_completion_ms",stats(phase[1]),
                "SQL",sql,"members",members,"batch_calls",batches,"batch_retries",retries,
                "retry_sites",retry_sites,flush=True)
            # Retain all samples; no speed success is inferred from SQL.
            checks=dict(completion_mean=statistics.mean(phase[1])<statistics.mean(phase[0]),
                whole_mean=statistics.mean(whole[1])<statistics.mean(whole[0]),
                whole_p95=stats(whole[1])[2]<=stats(whole[0])[2],
                retry_rate=sum(retries)<=sum(batches)*.1,
                same_members=members[0]==members[1])
            if not all(checks.values()):failures.append((n,checks))
            for worst in (max((r for r in sample_rows if r["arm"]==0),key=lambda r:r["whole_ms"]),
                          max((r for r in sample_rows if r["arm"]==1),key=lambda r:r["whole_ms"])):
                paired=next(r for r in sample_rows if r["rep"]==worst["rep"] and r["arm"]!=worst["arm"])
                print("US_READY_HOLD_TAIL_PAIR="+json.dumps(dict(worst=worst,matched=paired),sort_keys=True),flush=True)
        # Preserve every load even when an earlier whole p95 fails; policy
        # gates unchanged. Phase/SQL call sums are inclusive, not wall sum.
        self.assertFalse(failures,failures)
