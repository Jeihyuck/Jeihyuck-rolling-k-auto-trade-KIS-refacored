"""Read-only timing instrumentation + controlled native sibling overlap.
Exact prior BUY fixture/runtime. No product changes, no external transport.
Plain and instrumented samples are separate; overlap artificially synchronizes
at the actual writer-held proof, not an operating latency measurement.
"""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
from hashlib import sha256
import os,time,threading
from unittest.mock import patch
import sqlalchemy as sa
from decimal import Decimal
import test_tqqq705_v4_candidate as f
import test_us_pb1_hold_runtime as pb1
from test_balance_poll import witness
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4 import tqqq_hold_completion as hold
from trader.compact_core_v4 import tqqq_risk_off_history as hist

def ms(start,end):return (end-start)/1e6
def now():return time.perf_counter_ns()
def cpu():return time.process_time_ns()
def pid(conn):return conn.connection.driver_connection.get_backend_pid()

class Profile(f.SettledNativeRiskOff):
    def reopen(self,*a,**kw):
        if getattr(self,"controlled",False) and self.us.trading_date==f.date(2026,12,24):
            self.work=replace(self.work,pb1_holdings=self.work.pb1_holdings|{"SA"})
            with self.engine.begin() as db:
                self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.account==self.account,self.g.custody.c.symbol=="SA")).scalar_one())
                db.execute(self.g.custody.insert().values(market="US",account=self.account,symbol="SA",snapshot_id="sa-snap",holding=10,orderable=10,uncertain=False))
                db.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,owner="US_STANDARD",lifecycle="cycle-SA",symbol="SA"))
        return f.SettledNativeRiskOff.reopen(self,*a,**kw)
    def wire_start(self,rt,subs,*,term=1,cap=4):
        overlap=self.controlled and term==2
        if overlap:subs=[*subs,f.NativeSubscription("SA","NASDAQ")]
        f.source.BridgeFixture.wire_start(self,rt,subs,term=term,cap=cap)
        if overlap:
            with self.engine.connect() as db:
                rows=db.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.holding,self.g.custody.c.orderable).where(
                    self.g.custody.c.market=="US",self.g.custody.c.account==self.account,self.g.custody.c.holding>0)).all()
            self.assertEqual({"A","SA","TQQQ"},set(x[0] for x in rows));original=tuple(CustodyRow(*x) for x in rows)
            calls=[]
            def get(scope):
                calls.append(scope);return witness(scope,self.account,self.now,original)
            out=self.runtime.refresh_pb1_balance_source(read_balance=get)
            self.assertEqual("BALANCE_SOURCE_VERIFIED",out.source_status);self.assertEqual(1,len(calls))
            self.snap=dict(out.snapshots)["SA"]
            self.hp=f.verify_holdings(scope=self.us,broker_rows=(f.BrokerHolding(self.us,"SA",10,10),),
                ledger_rows=(f.OwnershipWitness(self.us,"SA","US_STANDARD","cycle-SA",10),),broker_snapshot_complete=True,ledger_scope_verified=True)
    def sibling_inputs(self,price):
        _,args=pb1.fixture(self.us,mark=price,symbol="SA",cycle="cycle-SA")
        args["holdings"]=self.hp;args.pop("now")
        risk=dict(scope=self.us,symbol="SA",contract_sha=args["evidence"]["contract_sha"],verified_native_risk_row=True,pilot_enabled=False)
        runner=args["evidence"]|dict(verified_high=100.,high_verified=True,trend_state="HEALTHY",trend_verified=True,
            partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",atr_evidence={"valid":True,"atr14":1.0,"two_completed_below_stop":False,"stop":90.0})
        return args,risk,runner
    def sibling_hold(self):
        s=now();self.sibling_tid=threading.get_ident()
        c=self.quote("100",symbol="SA");claim_ms=ms(s,now())
        args,risk,runner=self.sibling_inputs(100)
        status=self.runtime.complete_pb1_hold(c,**args,risk_witness=risk,runner_evidence=runner,custody_snapshot_id=self.snap)
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",status);self.assertEqual("NO_ORDER",self.event(c)["state"])
        return dict(claim_ms=claim_ms,hold_wall_ms=ms(s,now()),status=status)
    def post_overlap_sell(self):
        self.now+=f.timedelta(seconds=1);c=self.quote("93",symbol="SA");args,_,_=self.sibling_inputs(93)
        ident=f.SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","cycle-SA","SELL:HARD_STOP_FULL_EXIT",self.us.trading_date)
        out=self.runtime.reserve_hard_stop(c,**args,identity=ident,attempt_id="sa-hard",client_order_key="sa-hard",writer_term=1,custody_snapshot_id=self.snap,verified_fresh_custody=True)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        with self.engine.connect() as db:self.assertEqual(10,db.execute(sa.select(self.g.reservations.c.requested).where(self.g.reservations.c.attempt_id=="sa-hard")).scalar_one())
        perm=self.runtime.arm_sell(identity=ident,symbol="SA",attempt_id="sa-hard",writer_term=1,custody_snapshot_id=self.snap,verified_fresh_quote=True)
        self.assertIsNotNone(perm);fake=f.FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(perm,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(perm,fake,verified_fresh_quote=True));self.assertEqual(["sa-hard"],fake.requests)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",f.us.ack(self.runtime,ident,"SA","sa-hard","sa-hard","000777","SELL"))
        ds=[]
        for qty in (4,10,10):
            obs=f.us.receipt(ident,"sa-hard","000777","SELL",10,qty,"93")
            d=self.runtime.receipts.receive(identity=ident,symbol="SA",attempt_id="sa-hard",observation=obs,authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(d));ds.append(d)
        self.assertEqual(ds[1],ds[2]);self.assertNotEqual(ds[0],ds[1])
        with self.engine.connect() as db:
            self.assertEqual((10,Decimal(930),10),tuple(db.execute(sa.select(f.applications.c.applied_qty,f.applications.c.applied_notional,f.applications.c.priced_qty).where(f.applications.c.client_order_key=="sa-hard")).one()))
            self.assertEqual([4,10],list(db.execute(sa.select(f.evidence.c.confirmed_cumulative_qty).where(f.evidence.c.client_order_key=="sa-hard").order_by(f.evidence.c.confirmed_cumulative_qty)).scalars()))
            self.assertEqual((0,0),tuple(db.execute(sa.select(self.g.custody.c.holding,self.g.custody.c.orderable).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="SA")).one()))
        return dict(fake=1,duplicate=0,qty=10,gross="930",custody=0,receipts=2)

def run(mode,pair):
    test=Profile();test.controlled=mode=="overlap";test.sibling_tid=None
    test.setUp()
    main=threading.get_ident();phase=[];observed=[];sql=[];writer={};sibling={};query_start={};blocked=threading.Event();future=None;pool=None
    active=False;monitoring=False;outer_count=0
    def writer_sql(stmt):
        return "cc_v4_iso_writer" in stmt.lower() and "FOR UPDATE" in stmt.upper()
    def before(conn,cursor,stmt,params,context,executemany):
        tid=threading.get_ident()
        if tid==main and active and not monitoring:
            key=id(context);query_start[key]=(now(),phase[-1] if phase else "hold",stmt,conn)
            if writer_sql(stmt):
                assert "before" not in writer
                writer.update(before=now(),pid=pid(conn),connection=id(conn),transaction=id(conn.get_transaction()))
        elif tid==test.sibling_tid and writer_sql(stmt):
            sibling["pid"]=pid(conn);sibling["before"]=now();blocked.set()
    def after(conn,cursor,stmt,params,context,executemany):
        tid=threading.get_ident()
        if tid==main and active and not monitoring:
            key=id(context);item=query_start.pop(key,None)
            if item:
                begin,label,statement,_=item
                sql.append(dict(phase=label,sql_ms=ms(begin,now()),shape=sha256(statement.encode()).hexdigest(),
                    op=statement.strip().split(None,1)[0].upper()))
                if writer_sql(stmt):
                    assert id(conn)==writer["connection"] and id(conn.get_transaction())==writer["transaction"]
                    writer["acquired"]=now()
        elif tid==test.sibling_tid and writer_sql(stmt):sibling["acquired"]=now()
    def commit(conn):
        if not active:return
        if threading.get_ident()==main and id(conn)==writer.get("connection"):
            assert id(conn.get_transaction())==writer["transaction"]
            writer["commit_event"]=now()
    def measure(label,fn):
        def wrapped(*a,**kw):
            nonlocal future,pool,monitoring
            if not active:return fn(*a,**kw)
            phase.append(label);s=now();c=cpu();sql_start=len(sql)
            try:
                if label=="history" and mode=="overlap":
                    assert "acquired" in writer and future is None
                    db=a[0];assert id(db)==writer["connection"] and id(db.get_transaction())==writer["transaction"]
                    pool=ThreadPoolExecutor(max_workers=1);future=pool.submit(test.sibling_hold)
                    assert blocked.wait(3),"sibling did not reach actual writer"
                    assert sibling["pid"]!=writer["pid"]
                    # Diagnostic query on separate connection; not attributed
                    # to ordinary proof timings. Wait for actual PG lock edge.
                    deadline=time.monotonic()+3;edge=False
                    monitoring=True
                    try:
                        with test.engine.connect() as monitor:
                            while time.monotonic()<deadline:
                                blockers=monitor.execute(sa.text("SELECT pg_blocking_pids(:p)"),{"p":sibling["pid"]}).scalar_one()
                                if writer["pid"] in blockers:edge=True;break
                                time.sleep(.005)
                    finally:monitoring=False
                    assert edge,"actual same writer lock edge missing"
                    sibling["edge"]=True;sibling["edge_at"]=now()
                return fn(*a,**kw)
            finally:
                observed.append(dict(phase=label,wall_ms=ms(s,now()),cpu_ms=ms(c,cpu()),inclusive_sql=len(sql)-sql_start))
                assert phase.pop()==label
        return wrapped
    original=hold.complete_protection_only_hold
    def entry(*a,**kw):
        nonlocal outer_count,active
        d=kw["decision"]
        if d.native_reason!="defense_risk_off_wait":return original(*a,**kw)
        outer_count+=1;assert not active
        active=True;s=now();c=cpu()
        try:return original(*a,**kw)
        finally:
            finished=now()
            observed.append(dict(phase="hold",wall_ms=ms(s,finished),cpu_ms=ms(c,cpu()),inclusive_sql=len(sql)))
            if "acquired" in writer:writer["hold_return"]=finished
            active=False
    try:
        with ExitStack() as stack:
            if mode!="plain":
                stack.enter_context(patch.object(hold,"complete_protection_only_hold",side_effect=entry))
                arm=os.environ["TQQQ_BATCH_ARM"];assert arm in ("reference","candidate")
                original_name="_original_proof" if arm=="reference" else "_original_proof_data"
                event_name="_bound_event" if arm=="reference" else "_bound_event_row"
                hooks=[(hold,"unresolved_build","_risk_off_unresolved_query"),(hist,"history","risk_off_history_proven"),
                    (hist,"original_proof",original_name),(hist,"bound_event",event_name)]
                if arm=="candidate":hooks.append((hist,"batched_links","_batched_original_links"))
                for module,label,name in hooks:
                    stack.enter_context(patch.object(module,name,side_effect=measure(label,getattr(module,name))))
                sa.event.listen(test.engine,"before_cursor_execute",before);stack.callback(sa.event.remove,test.engine,"before_cursor_execute",before)
                sa.event.listen(test.engine,"after_cursor_execute",after);stack.callback(sa.event.remove,test.engine,"after_cursor_execute",after)
                sa.event.listen(test.engine,"commit",commit);stack.callback(sa.event.remove,test.engine,"commit",commit)
            test.test_real_previous_native_buy_full_cash_and_balance_history_not_blocked()
            if mode!="plain":
                assert outer_count==1 and phase==[] and not query_start
                assert "acquired" in writer and "commit_event" in writer and writer["commit_event"]>=writer["acquired"]>=writer["before"]
                result=dict(pair=pair,mode=mode,arm=os.environ["TQQQ_BATCH_ARM"],writer_acquire_sql_ms=ms(writer["before"],writer["acquired"]),
                    writer_held_to_commit_event_ms=ms(writer["acquired"],writer["commit_event"]),
                    writer_held_to_hold_return_upper_ms=ms(writer["acquired"],writer["hold_return"]),
                    phases=observed,sql=sql,sql_count=len(sql),sql_ms=sum(x["sql_ms"] for x in sql),
                    current_writer_pid=writer["pid"],scope="isolated prior BUY4 two receipts")
                if mode=="overlap":
                    assert future is not None and sibling.get("edge") is True
                    s=future.result(timeout=5)
                    assert sibling["acquired"]>=writer["commit_event"]
                    result["overlap"]=s|dict(actual_pg_blocker=True,sibling_writer_acquire_sql_ms=ms(sibling["before"],sibling["acquired"]),
                        held_proof_controlled=True,diagnostic_not_operating_latency=True)
                    result["subsequent_native_sell"]=test.post_overlap_sell()
                print("TQQQ705_PROFILE "+f.canonical(result),flush=True)
    finally:
        if pool:pool.shutdown(wait=True)
        try:test.tearDown()
        finally:test.doCleanups()
if __name__=="__main__":
    mode=os.environ["TQQQ_PROFILE_MODE"];pair=int(os.environ["TQQQ_PAIR"])
    assert mode=="overlap" and os.environ["TQQQ705_HISTORY_LOAD"]=="1" and os.environ["TQQQ_ARM"]=="candidate"
    run(mode,pair)
