"""Actual accepted native WS fixture → bridge → ready completion boundary."""
from datetime import timedelta
from dataclasses import replace
from time import perf_counter,process_time
from threading import Lock
from unittest.mock import patch
import math,os,statistics,sys,unittest,gc,json
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge,BridgeClaim
from trader.compact_core_v4.us_pb1_ready_hold_batch import RETRY,RECORDED
import trader.compact_core_v4.us_pb1_ready_hold_batch as batchmod
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.execution_state import SemanticActionIdentity
import test_us_prepared_lifecycle as life
from test_balance_poll import witness
import test_native_quote_runtime_bridge as wire


def fixture(mode):
    class BridgeReadyFixture(wire.BridgeFixture,life.PreparedLifecycle):
        def _phase(self,name,fn,*a,**kw):
            started=perf_counter()
            try:return fn(*a,**kw)
            finally:
                wall=(perf_counter()-started)*1000
                with self.phase_lock:
                    self.phase_ms[name]=self.phase_ms.get(name,0.)+wall
                    self.phase_max[name]=max(self.phase_max.get(name,0.),wall)

        def _instrument_runtime(self):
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

        def prepare(self,*args,**kwargs):
            self.phase_lock=Lock();self.phase_ms={};self.phase_max={}
            self._phase("prepare",super().prepare,*args,**kwargs)
            subs=tuple(NativeSubscription(s,"NASDAQ") for s in sorted(
                set(self.held)|set(self.runtime._workset.entry_candidates)|{self.symbol}))
            self._phase("native_wire_start",self.wire_start,self.runtime,subs,cap=4)
            self._instrument_runtime()
            # Preserve the actual same source on the existing lifecycle's
            # restart. No second native publisher or fabricated quote token.
            self.proof_gate=self.gate;self.proof_owner=self.s.owner

        def native_quote(self,symbol,mark=100,*,bid=None,ask=None,source_age=0,malformed=False):
            # The pre-existing full-lifecycle's non-HOLD callsites still
            # use the actual supervisor/parser; only HOLD travels through
            # the completion bridge adapter under test.
            self.socket.incoming.append(self.native_packet(symbol,self.now-timedelta(seconds=source_age),
                mark,bid,ask,malformed=malformed))
            self.t+=.1
            accepted=self.s.receive_step(received_at=self.now,now_mono=self.t)
            self.assertEqual("TRADE",accepted.status)
            self.assertEqual(1,len(accepted.quotes))
            return accepted.quotes[0]

        def restart(self,*args,**kwargs):
            self._phase("restart",super().restart,*args,**kwargs)
            self.bridge=IsolatedNativeQuoteRuntimeBridge(self.s,self.runtime,capacity_per_symbol=4)
            self._instrument_runtime()

        def tearDown(self):
            self.wire_end()
            super().tearDown()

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

        def ready_native(self,hp,symbols,marks=None):
            marks=marks or {};args_by={}
            for p in hp.proven:
                if p.owner!="US_STANDARD" or p.symbol not in symbols:continue
                mark=marks.get(p.symbol,100)
                _,args=life.hard_fixture(self.us,mark,symbol=p.symbol,cycle=p.cycle_id,qty=p.quantity,orderable=p.orderable)
                args.pop("now");args["holdings"]=hp
                if p.symbol==self.symbol:
                    args["position"]["entry_price"]=float(self.inputs["limit_price"])
                    args["evidence"]["verified_entry_price"]=float(self.inputs["limit_price"])
                risk=dict(scope=self.us,symbol=p.symbol,contract_sha=args["evidence"]["contract_sha"],
                    verified_native_risk_row=True,pilot_enabled=False)
                runner=args["evidence"]|dict(verified_high=max(100.,args["position"]["entry_price"]),high_verified=True,
                    trend_state="HEALTHY",trend_verified=True,partial_stage_status="NOT_TRIGGERED",
                    final_stage_status="NOT_TRIGGERED",atr_evidence={"valid":True,"atr14":1.,"two_completed_below_stop":False,"stop":90.})
                # Actual native frame -> live fixture socket supervisor ->
                # bridge receiver -> per-symbol queue -> durable inbox.
                frame=self.native_packet(p.symbol,self.now,mark)
                self.assertEqual(1,self.receive(frame).queued)
                self.assertEqual("QUEUED",self.bridge.dispatch_one(p.symbol))
                args_by[p.symbol]=args|dict(risk_witness=risk,runner_evidence=runner,
                    custody_snapshot_id=self.protection_snaps[p.symbol])
            ready=[]
            for _ in range(len(args_by)):
                claimed=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
                self.assertEqual("CLAIMED",claimed.status)
                self.assertIn(claimed.claim.item.event.symbol,args_by)
                ready.append((claimed,args_by.pop(claimed.claim.item.event.symbol)))
            self.assertFalse(args_by)
            return tuple(ready)

        def rows(self,ready):
            e=self.runtime._inbox.events
            with self.engine.connect() as db:
                return db.execute(sa.select(e.c.state,e.c.coverage_proof,e.c.no_order_reason).where(
                    e.c.identity.in_([c.claim.identity for c,a in ready])).order_by(e.c.symbol)).all()

        def prove_current_protection(self,**kw):
            return self._phase("protection_total",self._prove_current_protection,**kw)

        def _prove_current_protection(self,*,symbols=None,refresh=True,holdings=None,**unused):
            hp=holdings or self.holdings()
            if refresh:self._phase("protection_source",self.ready_source,hp)
            if self.symbol not in hp.pb1_symbols:
                self.inputs["quote"]=self.native_quote(self.symbol,self.quote.last,bid=self.quote.bid,ask=self.quote.ask)
            members=sorted(p.symbol for p in hp.proven if p.owner=="US_STANDARD" and (symbols is None or p.symbol in symbols))
            for i in range(0,len(members),4):
                ready=self._phase("bridge_native_admission",self.ready_native,hp,members[i:i+4])
                start=perf_counter()
                if mode=="batch":
                    results=self.bridge.complete_us_ready_protection(ready,enable_ready_hold_batch=True)
                    statuses=tuple(x.status for x in results)
                    if len(ready)>1:
                        self.batch_calls=getattr(self,"batch_calls",0)+1
                    if statuses==(RETRY,)*len(ready):
                        # Explicit no-urgent fallback is part of the isolated
                        # benchmark cost, not hidden product retries.
                        self.batch_retries=getattr(self,"batch_retries",0)+1
                        self.assertTrue(all(x.state=="CLAIMED" for x in self.rows(ready)))
                        e=self.runtime._inbox.events
                        with self.engine.connect() as db:
                            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(e).where(
                                e.c.urgent_hard.is_(True),e.c.state.in_(("PENDING","CLAIMED")))).scalar_one())
                        statuses=tuple(self.runtime.complete_pb1_hold(c.claim,**a) for c,a in ready)
                    else:
                        self.assertTrue(all(x.claim is None for x in results))
                elif mode=="safe-single":
                    # Same durable urgent-state fence as candidate, one
                    # already-ready item at a time. No batching benefit.
                    results=tuple(self.bridge.complete_us_ready_protection((pair,))[0] for pair in ready)
                    statuses=tuple(x.status for x in results)
                    self.assertTrue(all(x.claim is None for x in results))
                else:
                    # Exact existing #840 raw individual native route from
                    # the same accepted bridge claim/full source. Healthy
                    # reference only (requeued urgent boundary was missing).
                    statuses=tuple(self.runtime.complete_pb1_hold(c.claim,**a) for c,a in ready)
                self.completion_ms=getattr(self,"completion_ms",0)+(perf_counter()-start)*1000
                self.assertEqual((RECORDED,)*len(ready),statuses)
                self.hold_members=getattr(self,"hold_members",0)+len(ready)
    return BridgeReadyFixture("test_full_lifecycle_5")


class BridgeReadyBoundary(unittest.TestCase):
    def setUp(self):
        self.t=fixture(False);self.t.setUp()
    def tearDown(self):self.t.tearDown()
    def ready(self,marks=None,n=5,members=4):
        t=self.t;t.prepare(n);hp=t.holdings();t.ready_source(hp)
        return t.ready_native(hp,t.held[:members],marks)

    def test_single_is_immediate_and_multi_opt_in_required_no_claim_or_receive(self):
        t=self.t;ready=self.ready(members=2)
        with patch.object(t.bridge,"claim_protection",side_effect=AssertionError("no new claim")),\
             patch.object(t.bridge,"receive_step",side_effect=AssertionError("no receive wait")),\
             patch.object(t.runtime,"complete_pb1_ready_holds",side_effect=AssertionError("no opt-in batch")):
            disabled=t.bridge.complete_us_ready_protection(ready)
            self.assertEqual(("US_READY_PROTECTION_INDIVIDUAL_REQUIRED",)*2,tuple(x.status for x in disabled))
            self.assertEqual(tuple(c.claim for c,a in ready),tuple(x.claim for x in disabled))
            if t.engine.dialect.name=="sqlite":
                self.assertEqual(("US_READY_PROTECTION_INDIVIDUAL_REQUIRED",)*2,tuple(x.status for x in
                    t.bridge.complete_us_ready_protection(ready,enable_ready_hold_batch=True)))
            bad=BridgeClaim("CLAIMED",replace(ready[0][0].claim,lane=Lane.INFINITE_PROTECTION))
            self.assertEqual(("US_READY_PROTECTION_CLAIM_FENCED",),tuple(x.status for x in
                t.bridge.complete_us_ready_protection(((bad,ready[0][1]),),enable_ready_hold_batch=True)))
            self.assertEqual(("US_READY_PROTECTION_CLAIM_FENCED",)*2,tuple(x.status for x in
                t.bridge.complete_us_ready_protection((ready[0],ready[0]),enable_ready_hold_batch=True)))
            self.assertTrue(all(x.state=="CLAIMED" for x in t.rows(ready)))
            for pair in ready:
                done=t.bridge.complete_us_ready_protection((pair,),enable_ready_hold_batch=True)
                self.assertEqual((BridgeClaim(RECORDED),),done)
        self.assertTrue(all(x.state=="NO_ORDER" and x.coverage_proof for x in t.rows(ready)))
        self.assertEqual(0,t.count(t.g.reservations))

    def test_generation_loss_after_claim_preserves_advisory_no_hold(self):
        t=self.t;ready=self.ready(members=2)
        t.s.gate.quarantine(t.s.owner)
        denied=t.bridge.complete_us_ready_protection(ready,enable_ready_hold_batch=True)
        self.assertEqual(("GENERATION_FENCED",)*2,tuple(x.status for x in denied))
        self.assertEqual(tuple(c.claim for c,a in ready),tuple(x.claim for x in denied))
        self.assertTrue(all(x.state=="CLAIMED" and x.coverage_proof is None for x in t.rows(ready)))

    @unittest.skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1","PG native ready batch")
    def test_actual_native_bridge_batch_without_new_claim_or_receive(self):
        t=self.t;ready=self.ready()
        with patch.object(t.bridge,"claim_protection",side_effect=AssertionError("no new claim")),\
             patch.object(t.bridge,"receive_step",side_effect=AssertionError("no receive wait")):
            results=t.bridge.complete_us_ready_protection(ready,enable_ready_hold_batch=True)
        self.assertEqual((BridgeClaim(RECORDED),)*4,results)
        self.assertTrue(all(x.state=="NO_ORDER" and x.coverage_proof for x in t.rows(ready)))
        self.assertEqual(0,t.count(t.g.reservations));self.assertEqual(0,t.count(t.buy.reserved))
        again=t.bridge.complete_us_ready_protection(ready,enable_ready_hold_batch=True)
        self.assertTrue(all(x.status!=RECORDED for x in again))

    @unittest.skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1","PG native ready batch")
    def test_mixed_ordinary_native_sell_returned_for_existing_order_route_once(self):
        t=self.t;t.prepare(5);hp=t.holdings();t.ready_source(hp);sym=t.held[0]
        ready=t.ready_native(hp,t.held[:4],{sym:93})
        results=t.bridge.complete_us_ready_protection(ready,enable_ready_hold_batch=True)
        need=next(x for x in results if x.claim.item.event.symbol==sym)
        self.assertEqual("US_HARD_STOP_REQUIRES_ORDER",need.status)
        self.assertTrue(all(x.status==RETRY for x in results if x is not need))
        self.assertTrue(all(x.state=="CLAIMED" and x.coverage_proof is None for x in t.rows(ready)))
        evidence=next(a for c,a in ready if c.claim==need.claim)
        self.sell_once(sym,need.claim,evidence)

    def sell_once(self,symbol,claim,evidence):
        t=self.t
        args={k:v for k,v in evidence.items() if k not in ("risk_witness","runner_evidence","custody_snapshot_id")}
        ident=SemanticActionIdentity("practice",t.account,"US",t.us.epoch,"US_STANDARD",
            "cycle-"+symbol,"SELL:HARD_STOP_FULL_EXIT",t.us.trading_date)
        snap=t.protection_snaps[symbol]
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",t.runtime.reserve_hard_stop(claim,**args,
            identity=ident,attempt_id="sell",client_order_key="sell",writer_term=1,
            custody_snapshot_id=snap,verified_fresh_custody=True).status)
        permit=t.runtime.arm_sell(identity=ident,symbol=symbol,attempt_id="sell",writer_term=1,
            custody_snapshot_id=snap,verified_fresh_quote=True)
        self.assertIsNotNone(permit)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",t.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",t.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual(["sell"],fake.requests)

    def test_actual_requeued_and_taken_over_native_urgent_generic_claim_never_ordinary_expires(self):
        t=self.t;t.prepare(5);hp=t.holdings();t.ready_source(hp);sym=t.held[0]
        self.assertEqual(1,t.receive(t.native_packet(sym,t.now,93)).queued)
        _,args=life.hard_fixture(t.us,93,symbol=sym,cycle="cycle-"+sym)
        args.pop("now");args["holdings"]=hp
        urgent=t.bridge.claim_urgent_native_hard_stop(sym,term=1,**args)
        self.assertEqual("CLAIMED_URGENT_HARD_STOP",urgent.status)
        risk=dict(scope=t.us,symbol=sym,contract_sha=args["evidence"]["contract_sha"],
            verified_native_risk_row=True,pilot_enabled=False)
        runner=args["evidence"]|dict(verified_high=100.,high_verified=True,trend_state="HEALTHY",trend_verified=True,
            partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
            atr_evidence={"valid":True,"atr14":1.,"two_completed_below_stop":False,"stop":90.})
        native=args|dict(risk_witness=risk,runner_evidence=runner,custody_snapshot_id=t.protection_snaps[sym])
        self.assertTrue(t.runtime._inbox.finish(urgent.claim,retry=True))
        generic=t.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("CLAIMED",generic.status)
        self.assertEqual(urgent.claim.identity,generic.claim.identity)
        self.assertNotEqual(urgent.claim.token,generic.claim.token)
        # Current native urgent requeued as generic still routes as urgent.
        self.assertEqual((BridgeClaim("US_READY_PROTECTION_URGENT_INDIVIDUAL_REQUIRED",generic.claim),),
            t.bridge.complete_us_ready_protection(((generic,native),)))
        self.assertTrue(t.runtime.takeover_lane(Lane.PB1_PROTECTION,prior_term=1,new_term=2,isolated_owner_stopped=True))
        takeover=t.bridge.claim_protection(Lane.PB1_PROTECTION,term=2)
        self.assertEqual("CLAIMED",takeover.status)
        self.assertEqual(generic.claim.identity,takeover.claim.identity)
        self.assertNotEqual(generic.claim.token,takeover.claim.token)
        # Expired original quote cannot be retired by this new ordinary
        # adapter; existing independent urgent recovery owns it.
        t.now+=timedelta(seconds=6)
        self.assertEqual((BridgeClaim("US_READY_PROTECTION_URGENT_INDIVIDUAL_REQUIRED",takeover.claim),),
            t.bridge.complete_us_ready_protection(((takeover,native),),enable_ready_hold_batch=True))
        e=t.runtime._inbox.events
        with t.engine.connect() as db:
            row=db.execute(sa.select(e.c.state,e.c.urgent_hard,e.c.token).where(e.c.identity==takeover.claim.identity)).one()
        self.assertEqual(("CLAIMED",True,takeover.claim.token),tuple(row))
        # Reproduce the branch's original raw single route on the same
        # disposable claim AFTER preservation was proven; old ordinary
        # expiry behavior elsewhere is intentionally unchanged.
        self.assertEqual("US_PB1_QUOTE_EXPIRED_NOT_EVALUATED",t.runtime.complete_pb1_hold(takeover.claim,**native))
        with t.engine.connect() as db:
            row=db.execute(sa.select(e.c.state,e.c.urgent_hard).where(e.c.identity==takeover.claim.identity)).one()
        self.assertEqual(("QUOTE_EXPIRED",True),tuple(row))
        self.assertEqual(0,t.count(t.g.reservations));self.assertEqual(0,t.count(t.g.dispatch_journal))

    def test_explicit_urgent_native_claim_cannot_be_consumed_as_hold(self):
        t=self.t;ready=self.ready(members=2);sym=t.held[-1]
        # Real bridge urgent path reads latest native frame; ordinary
        # receiver/worker queue does not have to drain.
        self.assertEqual(1,t.receive(t.native_packet(sym,t.now,93)).queued)
        _,args=life.hard_fixture(t.us,93,symbol=sym,cycle="cycle-"+sym)
        args.pop("now");args["holdings"]=t.holdings()
        urgent=t.bridge.claim_urgent_native_hard_stop(sym,term=1,**args)
        self.assertEqual("CLAIMED_URGENT_HARD_STOP",urgent.status)
        out=t.bridge.complete_us_ready_protection(tuple(ready)+((urgent,args),),enable_ready_hold_batch=True)
        self.assertEqual((RETRY,RETRY,"US_READY_PROTECTION_URGENT_INDIVIDUAL_REQUIRED"),tuple(x.status for x in out))
        self.assertEqual(urgent.claim,out[-1].claim)
        self.assertTrue(all(x.state=="CLAIMED" for x in t.rows(ready)))
        self.sell_once(sym,urgent.claim,args)


@unittest.skipUnless(os.getenv("CC_V4_ISOLATED_PG")=="1" and os.getenv("CC_V4_BRIDGE_READY_REPLAY")=="1",
    "dedicated same safety native bridge performance")
class BridgeReadyPerformance(unittest.TestCase):
    def test_same_actual_bridge_ingress_and_full_lifecycle(self):
        def stats(xs):
            a=sorted(xs)
            return tuple(round(x,3) for x in (statistics.mean(a),statistics.median(a),a[math.ceil(.95*len(a))-1],a[-1]))
        failures=[]
        for n in (5,10,15):
            whole=[[],[],[]];completion=[[],[],[]];sql=[[],[],[]];retry=[];calls=[];sample_rows=[]
            modes=("legacy-direct","safe-single","batch")
            for rep in range(10):
                order=((0,1,2),(2,0,1),(1,2,0))[rep%3]
                for arm in order:
                    t=fixture(modes[arm]);t.setUp();count=[0]
                    sql_sum=[0.];sql_max=[0.];gc_sum=[0.];gc_count=[0];gc_started=[];measure_lock=Lock()
                    def statement(conn,cursor,stmt,params,ctx,many):
                        ctx._v4_bridge_ready_diag_started=perf_counter()
                        with measure_lock:count[0]+=1
                    def after(conn,cursor,stmt,params,ctx,many):
                        began=getattr(ctx,"_v4_bridge_ready_diag_started",None)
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
                        cpu=process_time();start=perf_counter();t.exercise(n);elapsed=(perf_counter()-start)*1000
                        cpu_ms=(process_time()-cpu)*1000
                        # Same real native lifecycle asserts BUY/SELL cumulative
                        # receipts, cash/custody and Close, duplicate sends 0.
                        self.assertEqual(2*n+1,t.hold_members)
                        whole[arm].append(elapsed);completion[arm].append(t.completion_ms);sql[arm].append(count[0])
                        if arm==2:retry.append(getattr(t,"batch_retries",0));calls.append(t.batch_calls)
                        sample=dict(load=n,rep=rep,arm=modes[arm],whole_ms=elapsed,completion_ms=t.completion_ms,
                            cpu_ms=cpu_ms,sql_count=count[0],sql_inclusive_ms=sql_sum[0],sql_max_ms=sql_max[0],
                            gc_ms=gc_sum[0],gc_collections=gc_count[0],phase_inclusive_ms=t.phase_ms,
                            phase_max_call_ms=t.phase_max,batch_retries=getattr(t,"batch_retries",0))
                        sample_rows.append(sample);print("US_READY_BRIDGE_SAMPLE="+json.dumps(sample,sort_keys=True),flush=True)
                    finally:
                        gc.callbacks.remove(collection);sa.event.remove(t.engine,"before_cursor_execute",statement)
                        sa.event.remove(t.engine,"after_cursor_execute",after);t.tearDown()
            print("US_READY_BRIDGE_SAME_SAFE",n,"pairs",10,"arms",modes,"whole_ms",*[stats(x) for x in whole],
                "completion_ms",*[stats(x) for x in completion],"SQL",sql,
                "batch_calls",calls,"batch_retries",retry,flush=True)
            # Primary strict same-safety comparison includes identical urgent
            # durable admission for single and batch; keep healthy old raw
            # path as a second comparison, never claim old unsafe acceptance.
            checks=dict(safe_whole_mean=statistics.mean(whole[2])<statistics.mean(whole[1]),
                safe_whole_p95=stats(whole[2])[2]<=stats(whole[1])[2],
                safe_completion_mean=statistics.mean(completion[2])<statistics.mean(completion[1]),
                healthy_legacy_whole_mean=statistics.mean(whole[2])<statistics.mean(whole[0]),
                healthy_legacy_whole_p95=stats(whole[2])[2]<=stats(whole[0])[2],
                retry_rate=sum(retry)<=sum(calls)*.1)
            if not all(checks.values()):failures.append((n,checks))
            for mode in modes:
                worst=max((r for r in sample_rows if r["arm"]==mode),key=lambda r:r["whole_ms"])
                matched=[r for r in sample_rows if r["rep"]==worst["rep"] and r["arm"]!=mode]
                print("US_READY_BRIDGE_TAIL_PAIR="+json.dumps(dict(worst=worst,matched=matched),sort_keys=True),flush=True)
        # Do not discard later loads when an earlier strict speed gate fails.
        self.assertFalse(failures,failures)
