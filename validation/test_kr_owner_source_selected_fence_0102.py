"""Selected source-owner sampled guard: original fixture controls and exact
new adversaries. This is not a durable mixed-version or order authority fix."""
from datetime import datetime,timedelta,timezone
from threading import Event,Lock,local
from time import monotonic
from unittest.mock import patch
import os,math
import sqlalchemy as sa
from trader.compact_core_v4.native_source_owner_fence_diagnostic import _SourceOwnerFenceFixture
from test_kr_owner_source_mixed_version_baseline_0102 import ActualOwnerSourceBaseline,MODE,NAMES,TARGET,canonical

EDGE=os.getenv("KR_OWNER_SOURCE_EDGE","none")
class SelectedOwnerSourceFence(ActualOwnerSourceBaseline):
    def setUp(self):
        super().setUp();self.probes=[];self.probe_lock=Lock();self.probe_tls=local();self.edge_started=Event();self.edge_release=Event()
        self.addCleanup(self.edge_release.set);self.edge_once=False;self.fixture=None
        if MODE=="stale_protection_claim":return
        self.fixture=_SourceOwnerFenceFixture(self.driver);self.driver._enable_source_owner_fixture(self.fixture)
        original_current=self.fixture.current;original_read=self.fixture._read
        def read():
            sample=self.probe_tls.sample;sample["read_attempts"]+=1
            if EDGE=="db_unavailable" and sample["boundary"]=="minute_before_read":
                raise sa.exc.OperationalError("isolated read",{},RuntimeError("injected source registry read unavailable"))
            sample["actual_db_reads"]+=1;return original_read()
        def current(driver,boundary,*,starting=False):
            sample=dict(boundary=boundary,actual_db_reads=0,read_attempts=0);start=monotonic();self.probe_tls.sample=sample
            target=({"offer":"minute_before_offer","after_sample":"minute_before_offer","claim":"minute_before_claim",
                "callback":"minute_before_evaluate"}).get(EDGE)
            try:
                if boundary==target and not self.edge_once:
                    self.edge_once=True
                    if EDGE=="after_sample":
                        value=original_current(driver,boundary,starting=starting)
                        self.assertTrue(value);self.edge_started.set();self.assertTrue(self.edge_release.wait(15))
                    else:
                        self.edge_started.set();self.assertTrue(self.edge_release.wait(15))
                        value=original_current(driver,boundary,starting=starting)
                else:value=original_current(driver,boundary,starting=starting)
                sample["allowed"]=value;return value
            finally:
                sample["ms"]=(monotonic()-start)*1000
                with self.probe_lock:self.probes.append(sample)
                self.probe_tls.sample=None
        for name,fn in (("_read",read),("current",current)):
            p=patch.object(self.fixture,name,side_effect=fn);p.start();self.addCleanup(p.stop)
    def new_healthy_sell(self,s):
        ms=super().new_healthy_sell(s);self.new_route_ms=ms;return ms
    def metrics(self,start,rows,healthy_ms):
        h=self.h;self.assertEqual([],self.errors)
        with self.lock:self.assertEqual(len(self.http),len({x["id"] for x in self.http}))
        with self.probe_lock:probes=list(self.probes)
        print("KR_OWNER_SOURCE_SELECTED "+canonical(dict(case=MODE,edge=EDGE,holds=self.load,candidates=len(NAMES),
            source_armed=self.fixture is not None,probes=probes,probe_db_reads=sum(p["actual_db_reads"] for p in probes),
            old_callbacks=self.callbacks,old_source_batches=self.batches,actual_source_gets=self.http,
            old_balance_reads=self.balance_reads,old_stop=self.driver._state,old_entry_states=[r["state"] for r in rows],
            healthy_new_sell_fake=1,healthy_new_sell_gross=940,healthy_new_reserve_to_fake_ms=healthy_ms,
            test_elapsed_ms=(monotonic()-start)*1000,source_auth=False,actual_orders=0,production=False)))
    def finish_new(self,sibling,start,rows):
        h=self.h;self.assertEqual((0,)*9,self.roots());self.assertFalse(self.durable(self.old))
        self.assertFalse(self.old_gate.is_current(self.old.owner))
        if self.newer is None:
            self.new_rt=self.independent_runtime();self.newer=self.independent_owner(self.new_rt,expected="RECONNECTED")
        self.assertTrue(self.durable(self.newer.s))
        self.set_now(h.t.now+timedelta(seconds=1))
        ms=self.new_healthy_sell(sibling);self.assertEqual(rows,self.entry_rows())
        self.assertTrue(self.newer.s.stop());self.assertFalse(self.durable(self.newer.s))
        self.assertEqual([],h.fake.requests)
        self.metrics(start,rows,ms)
    def prove_no_old_source_offer(self):
        self.h.until(lambda:all(not r["active"] and r["status"].startswith("MINUTE_DURABLE_OWNER_FENCED")
            for r in self.source.health().values()),seconds=15)
        self.assertEqual([],self.entry_rows());self.assertEqual([],self.callbacks)
        self.assertTrue(all(r["completed_count"]==0 and r["offered"]==0 and r["pending"]==0 for r in self.source.health().values()))
    def test_actual_selected_sampled_source_boundaries(self):
        start=monotonic();h=self.h
        if EDGE!="none":
            return self.edge_case(start)
        if MODE in ("normal","stop_pending","stale_protection_claim"):
            # Same exact original whole control including new protection.
            super().test_actual_old_owner_source_boundaries()
            self.metrics(start,self.entry_rows(),self.new_route_ms);return
        self.assertEqual((0,)*9,self.roots())
        if MODE=="startup":
            self.close_and_retire_old()
            self.assertFalse(self.driver.start());self.assertEqual("NEW",self.driver._state)
            self.assertEqual([],self.http);self.assertEqual([],self.callbacks);self.assertEqual([],self.entry_rows())
            self.assertFalse(self.old.stop());self.assertTrue(self.durable(self.newer.s))
            self.assertEqual([("startup",False)],[(p["boundary"],p["allowed"]) for p in self.probes])
            return self.finish_new(h.symbols[0],start,[])
        self.assertTrue(self.driver.start());self.assertTrue(self.paused.wait(15))
        self.healthy_holds();self.close_and_retire_old()
        self.release.set();self.peer_release.set()
        if MODE=="minute_inflight":
            self.prove_no_old_source_offer()
            self.assertTrue(1<=len(self.batches)<=2)
            self.assertTrue(all(b["after"]==[True,False] or b["after"]==(True,False) for b in self.batches))
            self.assertTrue(any(p["boundary"]=="minute_after_read" and not p["allowed"] for p in self.probes))
        else:
            self.assertEqual("balance_inflight",MODE)
            h.until(lambda:self.cadence.health()["status"]=="BALANCE_OWNER_FENCED_AFTER_RETURN",seconds=15)
            self.assertEqual(1,len(self.balance_reads));p=self.poll()
            self.assertEqual((None,None,1,None),(p["verified_token"],p["verified_source_digest"],p["failures"],p["active_token"]))
            self.assertEqual((True,False),self.balance_reads[0]["after"]);self.assertEqual(self.old_custody,self.custody())
            self.assertEqual((),self.cadence.health()["snapshot_hint_symbols"])
            self.assertTrue(all(self.cadence.snapshot_hint(s) is None for s in h.symbols))
            self.assertTrue(any(x["boundary"]=="balance_after_read" and not x["allowed"] for x in self.probes))
            self.assertEqual([],self.entry_rows())
        self.assertEqual("STOP_UNPROVEN",self.driver.stop(timeout=10).status)
        if MODE=="balance_inflight":
            # Existing old attempted source failure invalidates KR proof and
            # imposes actual durable backoff. Current independent source
            # cannot skip it. New source observed only AFTER exact recorded horizon.
            before=self.poll();self.assertGreater(before["next_ms"],int(h.t.now.timestamp()*1000))
            calls=[]
            bad=self.new_rt.refresh_pb1_balance_source(read_balance=lambda scope:calls.append(scope))
            self.assertEqual("BALANCE_RETRY_DEFERRED",bad.source_status);self.assertEqual([],calls)
            self.assertEqual(before,self.poll())
            retry_at=datetime.fromtimestamp(math.ceil(before["next_ms"]/1000),timezone.utc)
            self.set_now(retry_at);self.assertGreaterEqual(int(h.t.now.timestamp()*1000),before["next_ms"])
            print("KR_OWNER_BALANCE_BACKOFF "+canonical(dict(holds=self.load,existing_retry_ms=before["next_ms"],
                immediate_native_gets=0,immediate_status=bad.source_status,new_market_clock=h.t.now.isoformat(),
                old_owner_source_unverified=True,no_continuous_protection_claim=True,production=False)))
        self.finish_new(h.symbols[0],start,[])
    def edge_case(self,start):
        h=self.h;self.assertEqual("minute_inflight",MODE)
        self.assertEqual((0,)*9,self.roots())
        self.assertTrue(self.driver.start())
        if EDGE=="db_unavailable":
            self.prove_no_old_source_offer()
            self.assertTrue(self.durable(self.old));self.assertEqual([],self.http)
            self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
            return self.finish_new(h.symbols[0],start,[])
        self.assertIn(EDGE,("offer","after_sample","claim","callback"))
        self.assertTrue(self.paused.wait(15));self.healthy_holds();self.release.set();self.assertTrue(self.edge_started.wait(15))
        before=self.entry_rows()
        if EDGE in ("offer","after_sample"):self.assertEqual([],before)
        else:self.assertEqual(["PENDING" if EDGE=="claim" else "CLAIMED"],[r["state"] for r in before])
        self.close_and_retire_old();self.peer_release.set();self.edge_release.set()
        self.h.until(lambda:not any(r["active"] for r in self.source.health().values()),seconds=15)
        if EDGE in ("after_sample","claim"):
            self.h.until(lambda:self.driver.health()["lanes"]["entry"]["last_status"] in ("ENTRY_DURABLE_SOURCE_OWNER_FENCED","ENTRY_PENDING_SOURCE_UNPROVEN"),seconds=15)
        if EDGE=="callback":
            self.h.until(lambda:any(p["boundary"]=="minute_before_evaluate" and not p["allowed"] for p in self.probes),seconds=15)
        expected=[] if EDGE=="offer" else ["CLAIMED" if EDGE=="callback" else "PENDING"]
        rows=self.entry_rows();self.assertEqual(expected,[r["state"] for r in rows])
        self.assertEqual([],self.callbacks);self.assertEqual((0,)*9,self.roots())
        if EDGE=="after_sample":
            self.assertTrue(any(p["boundary"]=="minute_before_offer" and p["allowed"] for p in self.probes))
            self.assertTrue(any(p["boundary"]=="minute_before_claim" and not p["allowed"] for p in self.probes))
        else:
            boundary={"offer":"minute_before_offer","claim":"minute_before_claim","callback":"minute_before_evaluate"}[EDGE]
            self.assertTrue(any(p["boundary"]==boundary and not p["allowed"] for p in self.probes))
        self.assertEqual("STOP_UNPROVEN",self.driver.stop(timeout=10).status)
        self.finish_new(h.symbols[0],start,rows)
