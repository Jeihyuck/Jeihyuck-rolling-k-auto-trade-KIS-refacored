"""Actual composed owned legacy observer candidate: original account source reused.
Synthetic native NYSE history/books, source evidence, no external KIS/DB/order.
"""
from dataclasses import replace
from datetime import timedelta
from threading import Event,current_thread
from unittest.mock import patch
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from time import monotonic,sleep
import os
import sqlalchemy as sa
from test_legacy_owned_observer_baseline import LegacyOwnedBaseline
from test_balance_poll import witness
from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
from trader.compact_core_v4.owned_legacy_v2_observer import IsolatedOwnedLegacyV2Observer,LegacyOriginalHistoryBooks
from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.settlement.schema import applications

class LegacyOwnedCandidate(LegacyOwnedBaseline):
    def start_candidate(self,reader,*,n_override=None,setup_runtime=None,setup_observer=None,packet_source_age=None):
        n=int(os.environ.get("CC_V4_DRIVER_LOAD","5")) if n_override is None else n_override
        self.prepare_legacy(n);c=self.c;rt=c.runtime
        self.account_reads=[];self.history_reads=[]
        if setup_runtime is not None:setup_runtime(rt)
        def source(scope):
            self.assertEqual(c.us,scope);self.account_reads.append(current_thread().name)
            # Keep the complete native physical account, including unbound
            # legacy quantities; no reconstructed balance from local position.
            rows=tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in self.physical_rows)
            return witness(c.us,c.account,c.now,rows)
        self.cadence=IsolatedOwnedNativeBalanceCadence(runtime=rt,read_balance=source,interval=15.,initial_delay=0.)
        def evidence(scope,symbol):
            self.assertEqual(c.us,scope)
            self.history_reads.append((symbol,current_thread().name))
            return reader(symbol)
        self.observer=IsolatedOwnedLegacyV2Observer(runtime=rt,balance_cadence=self.cadence,
            read_history_books=evidence,interval=5.)
        if setup_observer is not None:setup_observer(self.observer)
        if packet_source_age is not None:
            prior=self.packet
            def packet(symbol,mark):
                if symbol!="DHR":return prior(symbol,mark)
                return c.native_packet(symbol,c.now-timedelta(seconds=packet_source_age),mark).replace("DNAS"+symbol,"DNYS"+symbol,1)
            p=patch.object(self,"packet",side_effect=packet);p.start();self.addCleanup(p.stop)
        def evaluate(claim):
            sym=claim.item.event.symbol
            hint=self.cadence.snapshot_hint(sym)
            if hint is not None:self.snaps[sym]=hint
            return self.evaluate(claim)
        def urgent(symbol):
            hint=self.cadence.snapshot_hint(symbol)
            if hint is not None:self.snaps[symbol]=hint
            return self.urgent_inputs(symbol)
        self.driver=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,
            recovery=self.make_recovery(blocked=False),evaluate=evaluate,urgent_inputs=urgent,
            term=1,interval=.05,protection_workers=1,balance_cadence=self.cadence,legacy_observer=self.observer)
        self.addCleanup(lambda:self.driver.stop(timeout=10));self.addCleanup(self.boundary_release.set)
        self.assertEqual("LEGACY_OWNER_FENCED",self.observer.step(self.driver))
        self.assertEqual([],self.history_reads)
        self.assertTrue(self.driver.start())
        self.until(lambda:self.cadence.health()["status"]=="BALANCE_SOURCE_VERIFIED" and all(self.cadence.snapshot_hint(s) is not None for s in c.held),seconds=15)
        self.assertEqual("LEGACY_OWNER_FENCED",self.observer.step(self.driver))
        for s,m in (("DHR",93),("TMO",101)):self.push(s,m)
        for s in c.held:self.push(s,100)
        self.until(lambda:all(any(x==s for x,_ in self.results) for s in c.held),seconds=20)
        self.assertTrue(all(s not in rt._workset.pb1_holdings for s in ("DHR","TMO")))
        return n

    def original(self,symbol):
        return LegacyOriginalHistoryBooks(self.histories[symbol],self.books)

    def legacy_count(self):
        c=self.c;t=c.runtime._inbox.events
        with c.engine.connect() as db:
            return db.execute(sa.select(sa.func.count()).select_from(t)
                .where(t.c.symbol.in_(("DHR","TMO")))).scalar_one()

    def records(self):
        return self.observer.health()["observations"]

    def assert_no_legacy_order(self):
        c=self.c
        self.assertEqual(0,self.legacy_count());self.assertEqual(0,c.count(c.buy.reserved))
        h=self.observer.health()
        self.assertFalse(h["full_protection_assessed"] or h["order_authorized"])
        self.assertNotIn("DHR",self.driver.health()["protection"])
        self.assertNotIn("TMO",self.driver.health()["protection"])

    def test_native_legacy_observation_owned_shared_account_and_canonical_sell(self):
        start=monotonic()
        n=self.start_candidate(self.original);c=self.c
        self.until(lambda:all(self.records().get(s,{}).get("status")=="HARD_STOP_OBSERVED" for s in ("DHR","TMO")),seconds=20)
        h=self.records()
        self.assertEqual((True,False),(h["DHR"]["hard_stop_touched"],h["TMO"]["hard_stop_touched"]))
        self.assertEqual(["cc-v4-native_balance"],self.account_reads)
        self.assertCountEqual(self.history_reads,[("DHR","cc-v4-legacy_v2_observer"),("TMO","cc-v4-legacy_v2_observer")])
        self.assert_no_legacy_order()
        self.assertEqual(0,c.count(c.g.reservations))
        self.push(c.held[0],93)
        self.until(lambda:len(self.digests)==2,seconds=20)
        self.until(lambda:c.count(applications)==1,seconds=20)
        self.assertEqual(1,len(self.fake.requests));self.assertEqual(1,c.count(c.g.dispatch_journal))
        self.assert_no_legacy_order()
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.assertEqual("LEGACY_OWNER_FENCED",self.observer.step(self.driver))
        print("OWNED_LEGACY_OBSERVER_CANDIDATE",dict(load=n,automatic_observed=2,touched=1,
            shared_native_gets=1,extra_observer_gets=0,canonical_sells=1,duplicate0=True,legacy_events=0,
            full_coverage=0,buy=0,elapsed_ms=(monotonic()-start)*1000),flush=True)

    def test_blocked_legacy_history_does_not_delay_canonical_sell_and_revoke(self):
        blocked=Event();release=Event()
        self.addCleanup(release.set)
        def read(symbol):
            if symbol=="DHR":
                blocked.set();self.assertTrue(release.wait(25))
            return self.original(symbol)
        n=self.start_candidate(read);c=self.c
        self.assertTrue(blocked.wait(15))
        self.assertEqual("DHR",self.observer.health()["active_symbol"])
        self.push(c.held[0],93)
        self.until(lambda:len(self.digests)==2,seconds=20)
        self.until(lambda:c.count(applications)==1,seconds=20)
        self.assertEqual(1,len(self.fake.requests));self.assertEqual(1,c.count(c.g.dispatch_journal))
        self.assert_no_legacy_order()
        stop=self.driver.stop(timeout=.05)
        self.assertEqual("STOP_PENDING",stop.status);self.assertIn("legacy_v2_observer",stop.pending)
        release.set()
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.assertEqual("LEGACY_SOURCE_SUPERSEDED",self.records()["DHR"]["status"])
        self.assertIsNone(self.records()["DHR"]["hard_stop_touched"])
        self.assert_no_legacy_order()
        self.assertEqual("LEGACY_OWNER_FENCED",self.observer.step(self.driver))
        print("OWNED_LEGACY_OBSERVER_BLOCKED",dict(load=n,canonical_sells=1,duplicate0=True,
            blocked_history=True,stop_pending=True,discarded=True,legacy_events=0),flush=True)

    def test_malformed_original_and_current_native_sibling(self):
        def read(symbol):
            h=self.histories[symbol]
            if symbol=="DHR":h=replace(h,digest="a"*64)
            return LegacyOriginalHistoryBooks(h,self.books)
        n=self.start_candidate(read)
        self.until(lambda:self.records().get("DHR",{}).get("status")=="UNKNOWN_INPUT"
            and self.records().get("TMO",{}).get("status")=="HARD_STOP_OBSERVED",seconds=20)
        self.assertEqual(False,self.records()["TMO"]["hard_stop_touched"])
        self.assertIsNone(self.records()["DHR"]["hard_stop_touched"])
        self.assertEqual(["cc-v4-native_balance"],self.account_reads)
        self.assertEqual(0,self.c.count(self.c.g.reservations));self.assert_no_legacy_order()
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_LEGACY_OBSERVER_INVALID",dict(load=n,bad_unknown=True,sibling_observed=True,
            account_gets=1,legacy_events=0),flush=True)

    def test_same_native_clocks_different_event_discards_historical_result(self):
        changed=Event()
        def setup(rt):
            original=rt.observe_legacy_pb1_hard_stop
            def observed(**kwargs):
                result=original(**kwargs)
                if kwargs["symbol"]=="DHR" and result.status=="HARD_STOP_OBSERVED" and not changed.is_set():
                    c=self.c
                    def latest():return self.s.gate.read(c.us,"DHR",now=c.now,
                        max_source_age=timedelta(seconds=5),max_observed_age=timedelta(seconds=5),require_two_sided=False)
                    old=latest();self.push("DHR",101)
                    self.until(lambda:latest() is not None and latest().event.sequence!=old.event.sequence)
                    new=latest()
                    self.assertEqual((old.event.source_at,old.event.observed_at),(new.event.source_at,new.event.observed_at))
                    self.assertNotEqual(old.bid,new.bid);changed.set()
                return result
            p=patch.object(rt,"observe_legacy_pb1_hard_stop",side_effect=observed);p.start();self.addCleanup(p.stop)
        n=self.start_candidate(self.original,setup_runtime=setup)
        self.assertTrue(changed.wait(15))
        self.until(lambda:self.records().get("DHR",{}).get("status")=="LEGACY_NATIVE_QUOTE_SUPERSEDED")
        self.assertIsNone(self.records()["DHR"]["hard_stop_touched"]);self.assert_no_legacy_order()
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_LEGACY_SAME_CLOCK_NEW_EVENT",dict(load=n,same_clocks=True,changed_mark=True,discarded=True,orders=0),flush=True)

    def test_stale_missing_only_runtime_with_current_durable_binding_denied(self):
        inserted=Event()
        def read(symbol):
            if symbol=="DHR":
                c=self.c
                with c.engine.begin() as db:
                    db.execute(c.g.binding.insert().values(market="US",account=c.account,epoch=c.us.epoch,
                        owner="US_STANDARD",lifecycle="new-current-cycle",symbol="DHR"))
                inserted.set()
            return self.original(symbol)
        n=self.start_candidate(read);self.assertTrue(inserted.wait(15))
        self.until(lambda:self.records().get("DHR",{}).get("status")=="LEGACY_SOURCE_SUPERSEDED"
            and self.records().get("TMO",{}).get("status")=="HARD_STOP_OBSERVED",seconds=20)
        self.assertIsNone(self.records()["DHR"]["hard_stop_touched"]);self.assert_no_legacy_order()
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_LEGACY_CURRENT_BINDING",dict(load=n,stale_runtime=True,current_binding_denied=True,sibling=True,orders=0),flush=True)

    def test_zero_canonical_shared_poll_and_new_physical_owner_restart(self):
        self.start_candidate(self.original,n_override=0);c=self.c
        self.until(lambda:all(self.records().get(s,{}).get("status")=="HARD_STOP_OBSERVED" for s in ("DHR","TMO")),seconds=20)
        self.assertEqual(["cc-v4-native_balance"],self.account_reads)
        self.assertEqual(0,c.count(c.g.reservations));self.assert_no_legacy_order()
        old_driver=self.driver;old_observer=self.observer;old_cadence=self.cadence
        self.assertEqual("STOPPED",old_driver.stop(timeout=10).status)
        self.assertEqual("LEGACY_OWNER_FENCED",old_observer.step(old_driver))
        c.now=self.now=c.now+timedelta(seconds=2)
        c.restart(self.hp,c.expected)
        self.wire_start(c.runtime,[NativeSubscription("DHR","NYSE"),NativeSubscription("TMO","NYSE")],term=2)
        callbacks=[]
        def source(scope):
            callbacks.append("balance")
            return witness(c.us,c.account,c.now,tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in self.physical_rows))
        cadence=IsolatedOwnedNativeBalanceCadence(runtime=c.runtime,read_balance=source,interval=15.,initial_delay=0.)
        def history(scope,symbol):
            callbacks.append(symbol);return self.original(symbol)
        observer=IsolatedOwnedLegacyV2Observer(runtime=c.runtime,balance_cadence=cadence,read_history_books=history)
        second=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,recovery=self.make_recovery(blocked=False),
            evaluate=lambda claim:self.fail("zero executable holding"),urgent_inputs=lambda symbol:None,term=1,interval=.05,
            balance_cadence=cadence,legacy_observer=observer)
        self.addCleanup(lambda:second.stop(timeout=10));self.addCleanup(self.boundary_release.set)
        self.assertEqual("LEGACY_OWNER_FENCED",old_observer.step(second))
        self.assertEqual([],callbacks);self.assertTrue(second.start())
        self.until(lambda:cadence.health()["status"]=="BALANCE_SOURCE_VERIFIED")
        self.assertEqual(["balance"],callbacks)
        self.push("DHR",93);self.push("TMO",101)
        self.until(lambda:all(observer.health()["observations"].get(s,{}).get("status")=="HARD_STOP_OBSERVED" for s in ("DHR","TMO")),seconds=20)
        self.assertCountEqual(["balance","DHR","TMO"],callbacks)
        self.assertEqual("STOPPED",second.stop(timeout=10).status)
        self.assertEqual(0,c.count(c.g.reservations));self.assertEqual(0,c.count(c.g.dispatch_journal))
        print("OWNED_LEGACY_ONLY_RESTART",dict(canonical=0,legacy=2,physical_gets_each=1,old_fenced=True,new_generation=2,orders=0),flush=True)

    def test_native_replacement_after_final_read_before_publication(self):
        injected=Event()
        def setup(observer):
            original=observer._publish_historical
            def publish(owner,symbol,shared,q,result,now,*rest):
                if symbol=="DHR" and not injected.is_set():
                    c=self.c
                    self.push("DHR",101)
                    def latest():return self.s.gate.read(c.us,"DHR",now=c.now,
                        max_source_age=timedelta(seconds=5),max_observed_age=timedelta(seconds=5),require_two_sided=False)
                    self.until(lambda:latest() is not None and latest().event.sequence!=q.event.sequence)
                    changed=latest()
                    self.assertEqual((q.event.source_at,q.event.observed_at),(changed.event.source_at,changed.event.observed_at))
                    self.assertNotEqual(q.bid,changed.bid);injected.set()
                return original(owner,symbol,shared,q,result,now,*rest)
            p=patch.object(observer,"_publish_historical",side_effect=publish);p.start();self.addCleanup(p.stop)
        n=self.start_candidate(self.original,setup_observer=setup)
        self.assertTrue(injected.wait(15))
        old=os.environ.get("CC_V4_LEGACY_OLD_PUBLISH")=="1"
        expected="HARD_STOP_OBSERVED" if old else "LEGACY_NATIVE_QUOTE_SUPERSEDED"
        self.until(lambda:self.records().get("DHR",{}).get("status")==expected)
        self.assertEqual(True if old else None,self.records()["DHR"]["hard_stop_touched"])
        self.assert_no_legacy_order()
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_LEGACY_FINAL_REPLACEMENT",dict(load=n,old=old,same_clocks=True,
            changed_latest=True,discarded=not old,orders=0),flush=True)

    def test_native_age_crosses_budget_after_final_read_before_publication(self):
        injected=Event()
        def setup(observer):
            original=observer._publish_historical
            def publish(owner,symbol,shared,q,result,now,*rest):
                if symbol=="DHR" and not injected.is_set():
                    self.assertGreaterEqual((now-q.event.source_at).total_seconds(),4.)
                    sleep(1.2);injected.set()
                return original(owner,symbol,shared,q,result,now,*rest)
            p=patch.object(observer,"_publish_historical",side_effect=publish);p.start();self.addCleanup(p.stop)
        n=self.start_candidate(self.original,setup_observer=setup,packet_source_age=4)
        self.assertTrue(injected.wait(15))
        old=os.environ.get("CC_V4_LEGACY_OLD_PUBLISH")=="1"
        expected="HARD_STOP_OBSERVED" if old else "LEGACY_SOURCE_SUPERSEDED"
        self.until(lambda:self.records().get("DHR",{}).get("status")==expected)
        self.assertEqual(True if old else None,self.records()["DHR"]["hard_stop_touched"])
        self.assert_no_legacy_order()
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_LEGACY_FINAL_AGE",dict(load=n,old=old,actual_delay_s=1.2,discarded=not old,orders=0),flush=True)
