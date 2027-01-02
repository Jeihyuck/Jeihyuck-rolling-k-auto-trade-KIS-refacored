"""Actual concurrent balance and minute source stop under original held
driver vs cooperating three-guard union, validation-only."""
from datetime import datetime,timedelta,timezone
from threading import Event,Lock
from time import monotonic
from hashlib import sha256
from unittest.mock import patch
from decimal import Decimal
import math,os
import sqlalchemy as sa
import test_owned_kr_session_driver as k
from test_kr_owner_source_mixed_version_baseline_0102 import ActualOwnerSourceBaseline,MODE,NAMES,TARGET,canonical
from trader.compact_core_v4.isolated_kr_session_driver import IsolatedKRSessionDriver
from trader.compact_core_v4.owned_native_minute_entry import IsolatedOwnedNativeMinuteEntry
from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence

ARM=os.environ["KR_OWNER_UNION_ARM"]
class ActualConcurrentOwnerSources(ActualOwnerSourceBaseline):
    def setUp(self):
        super().setUp();self.assertEqual("stop_pending",MODE);self.assertIn(ARM,("old","union"))
        self.bal_enter=Event();self.bal_release=Event();self.addCleanup(self.bal_release.set)
        self.new_source_calls=[];self.guard_fixture=None
        # The inherited fixture's original driver was NEW and never launched;
        # create fresh sources and the actual same graph before any worker starts.
        previous=self.driver;self.assertEqual("NEW",previous._state);self.assertEqual({},previous._threads)
        self.source=IsolatedOwnedNativeMinuteEntry(runtime=self.rt,read_minutes=self.read_minutes,evaluate_entry=self.evaluate_entry,
            workers=2,interval=5,clock=lambda:self.source_start_mono)
        self.cadence=IsolatedOwnedNativeBalanceCadence(runtime=self.rt,read_balance=self.actual_balance,
            interval=5,initial_delay=0,clock=lambda:self.source_start_mono)
        self.driver=IsolatedKRSessionDriver(coordinator=self.old_coordinator,bridge=self.old_bridge,recovery=previous._recovery,
            evaluate=self.h.evaluate,urgent_inputs=previous._urgent_inputs,term=1,interval=.05,
            minute_entry=self.source,balance_cadence=self.cadence)
        self.addCleanup(lambda:self.driver.stop(timeout=10));self.h.driver=self.driver;self.h.w.driver=self.driver
        if ARM=="union":
            from trader.compact_core_v4.native_source_owner_fence_diagnostic import _SourceOwnerFenceFixture
            from trader.compact_core_v4.native_advisory_owner_guard_diagnostic import _NativeAdvisoryOwnerFixture
            from trader.compact_core_v4.native_driver_lease_diagnostic import _NativeDriverLeaseFixture
            self.driver._enable_source_owner_fixture(_SourceOwnerFenceFixture(self.driver))
            self.old_bridge._enable_native_advisory_owner_fixture(_NativeAdvisoryOwnerFixture(self.old_bridge))
            self.guard_fixture=_NativeDriverLeaseFixture(self.driver);self.guard_fixture.install()
            self.driver._enable_driver_lease_fixture(self.guard_fixture)
        self.guard_counts={};self.sql_lock=Lock()
        def trace(conn,cursor,statement,params,ctx,many):
            st=statement.upper();label=None
            if "CC_V4_ISO_WS_OWNER" in st and "JOIN CC_V4_ISO_WS_CREDENTIAL" in st:label="source_join"
            elif "FOR SHARE NOWAIT" in st and "CC_V4_ISO_WS_CREDENTIAL" in st:label="claim_credential_share"
            elif "FOR SHARE NOWAIT" in st and "CC_V4_ISO_WS_OWNER" in st:label="claim_owner_share"
            elif "CC_V4_ISO_DRIVER_LEASE_DIAG" in st:label="marker"
            if label:
                with self.sql_lock:self.guard_counts[label]=self.guard_counts.get(label,0)+1
        sa.event.listen(self.h.engine,"before_cursor_execute",trace);self.addCleanup(lambda:sa.event.remove(self.h.engine,"before_cursor_execute",trace))
    def actual_balance(self,scope):
        self.assertEqual(self.scope,scope)
        before=(self.old_gate.is_current(self.old.owner),self.durable(self.old))
        self.bal_enter.set();self.assertTrue(self.bal_release.wait(15))
        rows=tuple(k.CustodyRow(s,10,10) for s in self.h.symbols)
        value=k.balance_fixture.witness(scope,self.h.account,self.h.t.now,rows)
        self.balance_reads.append(dict(before=before,after=(self.old_gate.is_current(self.old.owner),self.durable(self.old)),
            observed=value.observed_at.isoformat(),rows_sha=value.rows_sha256,rows=len(rows)))
        return value
    def marker(self,state):
        if self.guard_fixture is None:return
        m=self.guard_fixture.markers
        with self.h.engine.connect() as db:
            row=db.execute(sa.select(m.c.state,m.c.retired_reason).where(m.c.nonce==self.guard_fixture.nonce)).one()
        self.assertEqual((state,None if state=="ACTIVE" else "JOINED_PHYSICAL_CLOSED"),tuple(row))
    def new_source_observer(self):
        original=self.new_rt.refresh_pb1_balance_source
        def observe(*,read_balance):
            def actual(scope):
                value=read_balance(scope)
                self.new_source_calls.append(dict(observed=value.observed_at.isoformat(),rows_sha=value.rows_sha256,
                    local=self.newer.gate.is_current(self.newer.s.owner),durable=self.durable(self.newer.s)))
                return value
            return original(read_balance=actual)
        return patch.object(self.new_rt,"refresh_pb1_balance_source",side_effect=observe)
    def test_actual_concurrent_stop(self):
        h=self.h;started=monotonic();self.assertEqual((0,)*9,self.roots())
        self.assertTrue(self.driver.start());self.assertTrue(self.paused.wait(15));self.assertTrue(self.bal_enter.wait(15))
        self.marker("ACTIVE");self.assertTrue(self.durable(self.old));p0=self.poll()
        self.assertIsNotNone(p0["active_token"]);self.assertEqual(self.old_token,p0["verified_token"])
        self.healthy_holds()
        with h.lock:
            hold_ms=max((h.ended[(1,s)]-h.starts[s])*1000 for s in h.symbols)
            hold_claims=[c for wave,s,c,out in h.results if wave==1]
        self.assertEqual(self.load,len(hold_claims))
        # An active ordinary KR account poll deliberately cannot prove current
        # canonical custody coverage. A threshold NO_ORDER is not healthy
        # coverage: preserve the exact original negative health distinction.
        held_rows=[h.event_row(c) for c in hold_claims]
        self.assertTrue(all(r["state"]=="NO_ORDER" and r["coverage_proof"] is None and r["coverage_digest"] is None for r in held_rows))
        self.assertTrue(all(r["no_order_reason"]=="KR_NATIVE_PROTECTION_NOT_TRIGGERED" for r in held_rows))
        self.assertFalse(self.release.is_set());self.assertFalse(self.bal_release.is_set())
        self.assertTrue(self.source.health()[TARGET]["active"]);self.assertTrue(self.driver._threads["native_balance"].is_alive())
        self.assertEqual([],self.callbacks);self.assertEqual([],self.entry_rows())
        stop_at=monotonic();pending=self.driver.stop(timeout=.05);self.assertEqual("STOP_PENDING",pending.status)
        self.assertIn("native_balance",pending.pending);self.assertTrue(any(x.startswith("minute:") for x in pending.pending))
        self.marker("ACTIVE");self.assertTrue(self.durable(self.old))
        self.assertTrue(self.old.transport.close());self.assertTrue(self.old.transport.closed)
        if ARM=="union":
            try:self.registry.retire(self.old.owner,verified_disconnect=True,credential_fingerprint=self.old.credential_fingerprint)
            except sa.exc.IntegrityError as exc:self.assertEqual("23514",exc.orig.pgcode)
            else:self.fail("selected driver release while both source workers active")
            self.marker("ACTIVE");self.assertTrue(self.durable(self.old))
            self.assertIsNone(self.independent_owner(self.independent_runtime(),expected="OWNER_ACTIVE"))
        else:
            self.assertTrue(self.registry.retire(self.old.owner,verified_disconnect=True,credential_fingerprint=self.old.credential_fingerprint))
            self.assertFalse(self.durable(self.old))
            self.new_rt=self.independent_runtime();self.newer=self.independent_owner(self.new_rt,expected="RECONNECTED")
            calls=[];active=self.new_rt.refresh_pb1_balance_source(read_balance=lambda scope:calls.append(scope))
            self.assertEqual("BALANCE_READ_ACTIVE",active.source_status);self.assertEqual([],calls)
            self.assertEqual(p0,self.poll())
        self.assertTrue(self.old_gate.is_current(self.old.owner))
        # Release actual minute GET first, keep independent balance callback
        # physically paused, and retain exact old active poll until it returns.
        minute_release=monotonic();self.release.set();self.peer_release.set()
        h.until(lambda:not any(x["active"] for x in self.source.health().values()),seconds=15)
        minute_return_ms=(monotonic()-minute_release)*1000
        self.assertEqual([],self.entry_rows());self.assertEqual([],self.callbacks);self.assertEqual([],self.errors)
        self.assertFalse(self.bal_release.is_set());self.assertTrue(self.driver._threads["native_balance"].is_alive())
        self.assertEqual(p0,self.poll());p=self.driver.stop(timeout=.05)
        self.assertEqual("STOP_PENDING",p.status);self.assertIn("native_balance",p.pending)
        self.marker("ACTIVE")
        if ARM=="union":
            self.assertTrue(self.durable(self.old));self.assertIsNone(self.independent_owner(self.independent_runtime(),expected="OWNER_ACTIVE"))
        else:self.assertTrue(self.durable(self.newer.s))
        balance_release=monotonic();self.bal_release.set()
        h.until(lambda:self.cadence.health()["status"]=="BALANCE_OWNER_FENCED_AFTER_RETURN",seconds=15)
        balance_return_ms=(monotonic()-balance_release)*1000
        self.assertEqual(1,len(self.balance_reads));failed=self.poll()
        self.assertEqual((None,None,1,None),(failed["verified_token"],failed["verified_source_digest"],failed["failures"],failed["active_token"]))
        self.assertEqual(self.old_custody,self.custody());self.assertEqual((),self.cadence.health()["snapshot_hint_symbols"])
        self.assertTrue(all(self.cadence.snapshot_hint(s) is None for s in h.symbols))
        self.assertEqual([],self.entry_rows());self.assertEqual([],self.callbacks)
        self.assertEqual("STOPPED" if ARM=="union" else "STOP_UNPROVEN",self.driver.stop(timeout=10).status)
        stop_total_ms=(monotonic()-stop_at)*1000
        self.assertTrue(all(not t.is_alive() for t in self.driver._threads.values()));self.assertTrue(self.old.transport.closed)
        self.assertFalse(self.old_gate.is_current(self.old.owner));self.assertFalse(self.durable(self.old));self.marker("RETIRED")
        if ARM=="union":
            self.new_rt=self.independent_runtime();self.newer=self.independent_owner(self.new_rt,expected="RECONNECTED")
        self.assertTrue(self.durable(self.newer.s));self.assertEqual(2,self.newer.s.owner.term)
        calls=[];bad=self.new_rt.refresh_pb1_balance_source(read_balance=lambda scope:calls.append(scope))
        self.assertEqual("BALANCE_RETRY_DEFERRED",bad.source_status);self.assertEqual([],calls);self.assertEqual(failed,self.poll())
        self.assertGreater(failed["next_ms"],int(h.t.now.timestamp()*1000))
        retry_ms=failed["next_ms"]-int(h.t.now.timestamp()*1000);self.assertEqual(5000,retry_ms)
        self.set_now(datetime.fromtimestamp(math.ceil(failed["next_ms"]/1000),timezone.utc))
        self.assertEqual((0,)*9,self.roots())
        with self.new_source_observer():new_ms=self.new_healthy_sell(h.symbols[0])
        self.assertEqual(1,len(self.new_source_calls));self.assertTrue(all(x["local"] and x["durable"] for x in self.new_source_calls))
        self.assertNotEqual(self.old_token,self.poll()["verified_token"]);self.assertEqual(0,self.poll()["failures"])
        self.assertTrue(self.newer.s.stop());self.assertFalse(self.durable(self.newer.s))
        self.assertEqual([],self.entry_rows());self.assertEqual([],self.callbacks);self.assertEqual([],h.fake.requests)
        self.assertEqual(4,len(self.http));self.assertEqual(4,len({x["id"] for x in self.http}))
        self.assertEqual((True,True),self.balance_reads[0]["before"])
        self.assertEqual((True,ARM=="union"),self.balance_reads[0]["after"])
        with self.sql_lock:guards=dict(self.guard_counts)
        if ARM=="union":self.assertGreater(guards.get("source_join",0),0);self.assertGreaterEqual(guards.get("claim_credential_share",0),self.load)
        else:self.assertEqual({},guards)
        compare=dict(raw=sorted((x["symbol"],x["raw_sha"],x["market_observed"]) for x in self.http),
            old_balance_rows=self.balance_reads[0]["rows_sha"],new_balance_rows=self.new_source_calls[0]["rows_sha"],
            old_balance_at=self.balance_reads[0]["observed"],new_balance_at=self.new_source_calls[0]["observed"],
            old_entries=0,old_callbacks=0,old_fakes=0,old_hints=0,old_threshold_no_order_without_coverage=self.load,retry_ms=retry_ms,new_fake=1,new_gross=940)
        print("KR_OWNER_CONCURRENT_SOURCES "+canonical(dict(arm=ARM,holds=self.load,candidates=len(NAMES),comparable=compare,
            comparable_sha=sha256(canonical(compare).encode()).hexdigest(),
            external_retire_before_join=ARM=="old",early_new_owner=ARM=="old",early_new_balance_calls=0,
            old_stop=self.driver._state,minute_gets=len(self.http),old_balance_callbacks=1,new_balance_callbacks=1,
            guard_sql=guards,hold_max_ms=hold_ms,minute_release_to_inactive_ms=minute_return_ms,
            balance_release_to_fenced_ms=balance_return_ms,stop_including_controlled_pause_ms=stop_total_ms,
            new_reserve_to_postfake_ms=new_ms,whole_ms=(monotonic()-started)*1000,
            source_auth=False,actual_orders=0,production=False)))
