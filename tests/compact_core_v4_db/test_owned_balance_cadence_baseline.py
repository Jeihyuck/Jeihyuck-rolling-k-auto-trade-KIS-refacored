"""Exact old owned session: 31s custody expiry and physical GET overlap."""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Event
from time import sleep
import os
import unittest

import sqlalchemy as sa
import test_owned_kr_session_driver as kr
import test_owned_us_session_driver as us
import test_balance_poll as balance
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery
from trader.compact_core_v4.recovery_cadence import IsolatedRecoveryCadence
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.isolated_kr_session_driver import IsolatedKRSessionDriver
from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver


class NativeBalanceCadenceBaseline(unittest.TestCase):
    def setUp(self):
        if os.getenv("CC_V4_ISOLATED_PG")!="1" or os.getenv("CC_V4_BALANCE_CADENCE_BASELINE")!="1":self.skipTest("exact predecessor only")
        self.n=int(os.getenv("CC_V4_BALANCE_CADENCE_LOAD","5"))

    def worker(self,rt,clock,rows,account):
        entered=Event();release=Event();self.addCleanup(release.set);reads=[]
        def read_bal(**kw):
            reads.append("boundary_balance")
            return balance.witness(rt._scope,account,clock(),rows)
        def originals(**kw):
            entered.set()
            self.assertTrue(release.wait(30))
            return None
        w=IsolatedBoundaryRecovery(rt._gateway,read_balance=read_bal,read_original=originals,now=clock)
        cad=IsolatedRecoveryCadence(receipt_runtime=rt.receipts,boundary_worker=w,owner_generation="owned-balance-baseline",
            phase="AM_START",current_interval=.05,audit_interval=.20,boundary_interval=60)
        return cad,entered,release,reads

    def test_kr_actual_owned_native_stale_without_periodic_source(self):
        h=kr.OwnedKRDriver("test_owned_kr_native_protection_parallel_buy_and_blocked_recovery")
        h.setUp();self.addCleanup(h.doCleanups);h.prepare(self.n)
        h.wave=0
        old=[h.evaluate(h.manual_native(s,94)) for s in h.symbols[:2]]
        h.ack(old[0].identity,h.symbols[0],old[0].attempt_id,"0000000401")
        rows=tuple(CustodyRow(s,10,10) for s in h.symbols)
        cadence,entered,release,reads=self.worker(h.rt,lambda:h.t.now,rows,h.account)
        def urgent(symbol):
            p=h.witnesses.get(symbol)
            if p is None:return None
            return dict(holdings=p["holdings"],position=p["position"],native_tick_id=f"baseline-{h.wave}",
                native_price_field="bid",max_quote_age=p["max_quote_age"],verified_quote_owner=True,
                verified_native_policy=True,order_type="MARKET")
        d=IsolatedKRSessionDriver(coordinator=h.w.coordinator,bridge=h.w.bridge,recovery=cadence,
            evaluate=h.evaluate,urgent_inputs=urgent,term=1,interval=.05,protection_workers=2)
        h.driver=h.w.driver=d;self.addCleanup(lambda:d.stop(timeout=10));self.addCleanup(release.set)
        h.wave=1;self.assertTrue(d.start());self.assertTrue(entered.wait(5))
        healthy=h.symbols[2:]
        for s in healthy:h.push(s,100)
        h.until(lambda:all(d.health()["protection"].get(s,{}).get("last_status")=="CANONICAL_KR_PB1_THRESHOLD_HOLD_RECORDED" for s in healthy))
        h.t.now+=timedelta(seconds=31);h.wave=2
        h.push(healthy[0],100);h.push(healthy[1],94)
        h.until(lambda:{s for k,s,c,o in h.results if k==2} >= set(healthy[:2]))
        h.until(lambda:d.health()["symbol_faults"].get(healthy[0])=="KR_NO_ORDER_HEALTH_UNVERIFIED:KR_NATIVE_PROTECTION_NOT_TRIGGERED")
        self.assertEqual(2,len(h.fake.requests));self.assertEqual(["boundary_balance"],reads)
        self.assertTrue(d.health()["lanes"]["boundary"]["active"])
        release.set();self.assertEqual("STOPPED",d.stop(timeout=10).status)
        print("NATIVE_BALANCE_CADENCE_BASELINE",dict(market="KR",load=self.n,virtual_age=31,
            old_unresolved=2,additional_fake_orders=0,boundary_GETs=len(reads),periodic_GETs=0,stale_hold_unverified=True),flush=True)

    def test_us_actual_owned_native_stale_without_periodic_source(self):
        h=us.OwnedDriverTest("test_owned_native_workers_with_blocked_stage4")
        self.addCleanup(h.doCleanups);h.prepare(self.n);c=h.c
        h.seed_old(h.symbols[0],"old-a","101",bind=True)
        h.seed_old(h.symbols[1],"old-b","102",bind=False);h.refresh()
        rows=tuple(CustodyRow(s,10,10) for s in h.symbols)
        cadence,entered,release,reads=self.worker(c.runtime,lambda:c.now,rows,c.account)
        d=IsolatedUSSessionDriver(coordinator=h.coordinator,bridge=h.bridge,recovery=cadence,evaluate=h.evaluate,
            urgent_inputs=h.urgent_inputs,term=1,interval=.05,protection_workers=2)
        h.driver=d;self.addCleanup(lambda:d.stop(timeout=10));self.addCleanup(release.set)
        self.assertTrue(d.start());self.assertTrue(entered.wait(5))
        healthy=h.symbols[2:]
        for s in healthy:h.push(s,100)
        h.until(lambda:all(d.health()["protection"].get(s,{}).get("count")==1 for s in healthy))
        c.now=h.now=c.now+timedelta(seconds=31)
        h.push(healthy[0],100);h.push(healthy[1],93)
        h.until(lambda:any(s==healthy[0] and status=="US_PROTECTION_HOLD_UNPROVEN" for s,status in h.results)
            and any(s==healthy[1] and status=="SELL_ATTEMPT" for s,status in h.results))
        self.assertEqual(2,len(h.fake.requests));self.assertEqual(["boundary_balance"],reads)
        self.assertTrue(d.health()["lanes"]["boundary"]["active"])
        release.set();self.assertEqual("STOPPED",d.stop(timeout=10).status)
        print("NATIVE_BALANCE_CADENCE_BASELINE",dict(market="US",load=self.n,virtual_age=31,
            old_unresolved=2,additional_fake_orders=0,boundary_GETs=len(reads),periodic_GETs=0,stale_hold_unverified=True),flush=True)

    def test_existing_poll_lease_expiry_allows_second_actual_callback(self):
        h=balance.KRBalancePoll("test_expired_read_cannot_overtake_newer_success")
        h.setUp();self.addCleanup(h.tearDown)
        entered=Event();release=Event();self.addCleanup(release.set);calls=[]
        def delayed(scope):
            calls.append("old");entered.set()
            self.assertTrue(release.wait(15));return balance.witness(scope,h.account,h.now,())
        def current(scope):
            calls.append("new");return balance.witness(scope,h.account,h.now,())
        with ThreadPoolExecutor(max_workers=2) as pool:
            future=pool.submit(h.rt.poll_balance_source,read_balance=delayed)
            try:
                self.assertTrue(entered.wait(5));h.now+=timedelta(seconds=31)
                next_result=h.connect().poll_balance_source(read_balance=current)
                self.assertEqual("BALANCE_SOURCE_VERIFIED",next_result.status)
                self.assertFalse(future.done());self.assertEqual(["old","new"],calls)
            finally:release.set()
            self.assertEqual("BALANCE_READ_SUPERSEDED",future.result(timeout=5).status)
        print("NATIVE_BALANCE_PHYSICAL_OVERLAP_BASELINE",dict(virtual_age=31,callbacks=len(calls),old_still_running_at_new=True,
            stale_result_fenced=True),flush=True)
