"""Validation-only ordinary KR native advisory claim owner-row atomic fence.
Actual original isolated lane and registry, no actual order/auth/mixed binary.
"""
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from decimal import Decimal
from threading import Event,Lock,current_thread
from time import monotonic,sleep
from types import SimpleNamespace
from unittest.mock import patch
import os
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSPhase
from trader.compact_core_v4.ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
from trader.compact_core_v4.native_advisory_owner_guard_diagnostic import _NativeAdvisoryOwnerFixture
from trader.settlement.schema import applications,evidence
import test_owned_kr_session_driver as k
import test_owned_us_session_driver as wire
from test_kr_owner_source_mixed_version_baseline_0102 import ActualOwnerSourceBaseline,MODE,NAMES,canonical

CASE=os.environ["KR_NATIVE_ADVISORY_ATOMIC_CASE"]
class AtomicNativeAdvisoryOwner(ActualOwnerSourceBaseline):
    def setUp(self):
        super().setUp();self.assertEqual("stale_protection_claim",MODE)
        self.assertIn(CASE,("empty","stale","credential_busy","owner_busy","lane_wait_rotation","finish_lost","retire_wait","legacy_bypass","non_native_finish_lost"))
        self.trace=[];self.trace_lock=Lock();self.guard_calls=[];self.guard_lock=Lock();self.old_guard=None
        h=self.h;reg=self.registry
        def sql(c,cursor,stmt,params,ctx,many):
            if ("FOR SHARE" in stmt.upper() and (reg.credentials.name in stmt or reg.owners.name in stmt)):
                with self.trace_lock:self.trace.append(dict(thread=current_thread().name,
                    table="credential" if reg.credentials.name in stmt else "owner",nowait="NOWAIT" in stmt.upper()))
        sa.event.listen(h.engine,"before_cursor_execute",sql)
        self.addCleanup(lambda:sa.event.remove(h.engine,"before_cursor_execute",sql))
        if CASE!="legacy_bypass":self.old_guard=self.attach(self.old_bridge)
    def attach(self,bridge):
        guard=_NativeAdvisoryOwnerFixture(bridge);bridge._enable_native_advisory_owner_fixture(guard)
        orig=guard.lock_current
        def trace(c,inbox,scope,lane,term,*,boundary):
            start=monotonic();ok=False
            try:res=orig(c,inbox,scope,lane,term,boundary=boundary);ok=True;return res
            finally:
                with self.guard_lock:self.guard_calls.append(dict(boundary=boundary,owner_term=guard.owner.term,
                    ok=ok,ms=(monotonic()-start)*1000))
        p=patch.object(guard,"lock_current",side_effect=trace);p.start();self.addCleanup(p.stop)
        return guard
    def event_snapshot(self,symbol=None,identity=None):
        e=self.rt._inbox.events;q=sa.select(e).where(e.c.lane_key==self.rt._inbox.key(self.scope,Lane.PB1_PROTECTION))
        if symbol is not None:q=q.where(e.c.symbol==symbol)
        if identity is not None:q=q.where(e.c.identity==identity)
        with self.h.engine.connect() as c:return [dict(r) for r in c.execute(q.order_by(e.c.id)).mappings()]
    def lane_snapshot(self):
        e=self.rt._inbox.lanes
        with self.h.engine.connect() as c:return dict(c.execute(sa.select(e).where(e.c.key==self.rt._inbox.key(self.scope,Lane.PB1_PROTECTION))).mappings().one())
    def old_quote(self,s):
        h=self.h;h.push(s,94);h.w.t+=.1
        self.assertEqual(1,self.old_bridge.receive_step(received_at=h.t.now,now_mono=h.w.t).queued)
        self.assertEqual("QUEUED",self.old_bridge.dispatch_one(s));rows=self.event_snapshot(symbol=s)
        self.assertEqual(1,len(rows));self.assertEqual("PENDING",rows[0]["state"]);return rows[0]
    def assert_exact_unchanged(self,row,lane):
        self.assertEqual([row],self.event_snapshot(identity=row["identity"]))
        self.assertEqual(lane,self.lane_snapshot());self.assertEqual((0,)*9,self.roots())
    def worker_pid(self,needle,thread_prefix):
        ready=Event();pid=[]
        def listen(c,cursor,stmt,params,ctx,many):
            if current_thread().name.startswith(thread_prefix) and needle in stmt and "FOR UPDATE" in stmt.upper():
                pid.append(cursor.connection.get_backend_pid());ready.set()
        sa.event.listen(self.h.engine,"before_cursor_execute",listen)
        self.addCleanup(lambda:sa.event.remove(self.h.engine,"before_cursor_execute",listen))
        return ready,pid
    def blocked(self,holder,worker):
        end=monotonic()+5
        while monotonic()<end:
            with self.h.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as c:
                if c.execute(sa.text("SELECT :h=ANY(pg_blocking_pids(:w))"),dict(h=holder,w=worker)).scalar_one():return True
            sleep(.01)
        self.fail("actual PG wait edge not observed")
    def new_owner_after_two(self,term):
        # Same exact original scope, independently acquired third durable
        # owner only after proven external fixture closure+exact retirement.
        h=self.h;rt=self.independent_runtime();reg=IsolatedWSLeaseRegistry(h.engine,fixture_clock=lambda:1_800_000_000.)
        gate=ScopedWSOwner();sock=FixtureNativeSocket();subs=tuple(NativeSubscription(s) for s in h.symbols+NAMES)
        co=IsolatedWSReconnectCoordinator(registry=reg,gate=gate,runtime=rt,subscriptions=subs,transport_factory=lambda:sock,
            owner_id="independent-third-fixture-owner",credential_fingerprint=self.old.credential_fingerprint,max_subscriptions=len(subs),capacity_per_symbol=4)
        self.assertEqual("RECONNECTED",co.step(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True,now_mono=0.))
        self.assertEqual(term,co.supervisor.owner.term);self.assertTrue(self.durable(co.supervisor))
        for i,sub in enumerate(subs):
            key=co.supervisor.send_step(now_mono=float(i));self.assertEqual(sub.key("KR"),key)
            sock.incoming.append(wire.wire.ack(key))
            self.assertEqual("ACK",co.bridge.receive_step(received_at=h.t.now,now_mono=i+.1).ingress_status)
        self.addCleanup(co.supervisor.stop)
        self.new_rt=rt;self.newer=SimpleNamespace(co=co,bridge=co.bridge,s=co.supervisor,gate=gate,socket=sock,t=len(subs)+1)
        self.attach(self.newer.bridge)
    def close_old_cleanup(self):
        # External registry replacement may already own exact newer token.
        self.assertFalse(self.old.stop());self.assertFalse(self.old_gate.is_current(self.old.owner))
        self.assertTrue(self.durable(self.newer.s))
    def healthy_existing(self,s,*,row,old_current=False):
        # Same exact already-pending advisory retained by guard. Original
        # new_healthy_sell performs a fresh independent balance, reserve,
        # arm, fake, ACK/partial/full and duplicate receipt materialization.
        h=self.h
        if old_current:
            self.new_rt=self.rt;self.newer=SimpleNamespace(bridge=self.old_bridge,s=self.old,gate=self.old_gate,
                socket=self.old.transport,t=h.w.t)
        self.set_now(h.t.now+timedelta(seconds=1))
        def existing(symbol,*,manual_claim=True):
            self.assertTrue(manual_claim);self.assertEqual(s,symbol)
            got=self.newer.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
            self.assertIsNotNone(got.claim,got.status);self.assertEqual(row["identity"],got.claim.identity)
            self.assertEqual(row["digest"],self.event_snapshot(identity=got.claim.identity)[0]["digest"])
            return got.claim
        with patch.object(self,"new_quote_claim",side_effect=existing):ms=self.new_healthy_sell(s)
        return ms
    def healthy_new(self,s):
        self.set_now(self.h.t.now+timedelta(seconds=1))
        return self.new_healthy_sell(s)
    def current_stop(self):
        self.assertTrue(self.newer.s.stop());self.assertFalse(self.durable(self.newer.s))
    def test_selected_atomic_native_advisory(self):
        start=monotonic();h=self.h;s=h.symbols[0];edge={};healthy_ms=None;guarded=CASE!="legacy_bypass"
        self.assertEqual((0,)*9,self.roots())
        if CASE=="legacy_bypass":
            # Same original exact direct-old stale bypass under candidate
            # default-off source, no claim that mixed binaries are fenced.
            super().test_actual_old_owner_source_boundaries();edge["legacy_stale_retirement"]=True
            self.assertEqual([],self.guard_calls)
            print("KR_ATOMIC_NATIVE_ADVISORY "+canonical(dict(case=CASE,holds=self.load,
                legacy_default_bypass=True,production=False,actual_orders=0)));return
        if CASE=="stale":
            self.close_and_retire_old();self.attach(self.newer.bridge)
            self.new_quote_claim(s,manual_claim=False);row=self.event_snapshot(symbol=s)[0]
            lane=self.lane_snapshot();self.assertEqual("PENDING",row["state"])
            got=self.old_bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
            self.assertEqual(("NATIVE_DURABLE_OWNER_CLAIM_FENCED",None),(got.status,got.claim));self.assert_exact_unchanged(row,lane)
            self.close_old_cleanup();healthy_ms=self.healthy_existing(s,row=row);self.current_stop()
            edge["retired_old_cannot_claim"]=True;edge["new_exact_pending_consumed"]=True
        elif CASE in ("empty","credential_busy","owner_busy"):
            if CASE=="empty":
                before=len(self.trace);owner_before=self.lane_snapshot()
                got=self.old_bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
                self.assertEqual(("EMPTY_OR_BUSY",None),(got.status,got.claim))
                self.assertEqual(before,len(self.trace));self.assertEqual([],self.guard_calls)
                self.assertEqual(owner_before,self.lane_snapshot());edge["empty_registry_sql"]=0
            row=self.old_quote(s);lane=self.lane_snapshot()
            if CASE!="empty":
                table=self.registry.credentials if CASE=="credential_busy" else self.registry.owners
                where=(table.c.fingerprint==self.old.credential_fingerprint if CASE=="credential_busy" else
                    table.c.key==self.registry.key(self.old.owner.scope))
                with ThreadPoolExecutor(max_workers=1,thread_name_prefix="atomic-busy-claim") as pool:
                    with h.engine.begin() as holder:
                        holder.execute(sa.select(table).where(where).with_for_update()).one()
                        then=monotonic();future=pool.submit(self.old_bridge.claim_protection,Lane.PB1_PROTECTION,term=1)
                        got=future.result(timeout=5);edge["busy_result_ms"]=(monotonic()-then)*1000
                        self.assertEqual(("NATIVE_DURABLE_OWNER_CLAIM_BUSY",None),(got.status,got.claim))
                        self.assert_exact_unchanged(row,lane)
                        if CASE=="owner_busy":
                            # Credential SHARE from aborted second-lock
                            # transaction must already have been released.
                            with h.engine.begin() as c:
                                cred=self.registry.credentials
                                c.execute(sa.select(cred).where(cred.c.fingerprint==self.old.credential_fingerprint).with_for_update(nowait=True)).one()
                            edge["credential_share_rollback_verified"]=True
            healthy_ms=self.healthy_existing(s,row=row,old_current=True);self.current_stop()
            edge["current_exact_pending_consumed"]=True
        elif CASE=="lane_wait_rotation":
            oldrow=self.old_quote(s);lane=self.lane_snapshot();ready,pids=self.worker_pid(self.rt._inbox.lanes.name,"atomic-lane-claim")
            with ThreadPoolExecutor(max_workers=1,thread_name_prefix="atomic-lane-claim") as pool:
                with h.engine.begin() as holder:
                    holder_pid=holder.exec_driver_sql("SELECT pg_backend_pid()").scalar_one()
                    lanes=self.rt._inbox.lanes
                    holder.execute(sa.select(lanes).where(lanes.c.key==lane["key"]).with_for_update()).one()
                    fut=pool.submit(self.old_bridge.claim_protection,Lane.PB1_PROTECTION,term=1)
                    self.assertTrue(ready.wait(5));self.assertEqual(1,len(pids));self.assertTrue(self.blocked(holder_pid,pids[0]))
                    # Registry replacement completes while original lane
                    # is independently blocked; old claim must sample AFTER.
                    self.close_and_retire_old();self.attach(self.newer.bridge)
                    edge["actual_lane_wait_then_registry_rotation"]=True
                got=fut.result(timeout=5)
            self.assertEqual(("NATIVE_DURABLE_OWNER_CLAIM_FENCED",None),(got.status,got.claim));self.assert_exact_unchanged(oldrow,lane)
            self.close_old_cleanup()
            stale=self.newer.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
            self.assertEqual(("STALE_NATIVE_CLAIM_RETIRED",None),(stale.status,stale.claim))
            self.assertEqual("DONE",self.event_snapshot(identity=oldrow["identity"])[0]["state"]);self.assertEqual((0,)*9,self.roots())
            edge["confirmed_current_owner_original_stale_retirement"]=True
            healthy_ms=self.healthy_new(s);self.current_stop()
        elif CASE=="finish_lost":
            oldrow=self.old_quote(s);self.close_and_retire_old();second=self.newer;second_rt=self.new_rt
            self.attach(second.bridge);self.close_old_cleanup()
            entered=Event();release=Event();self.addCleanup(release.set)
            original=second_rt._inbox._finish
            def paused(claim,**kw):
                self.assertEqual(oldrow["identity"],claim.identity);self.assertEqual(False,kw["retry"])
                entered.set();self.assertTrue(release.wait(15));return original(claim,**kw)
            with patch.object(second_rt._inbox,"_finish",side_effect=paused),ThreadPoolExecutor(max_workers=1,thread_name_prefix="atomic-finish-lost") as pool:
                fut=pool.submit(second.bridge.claim_protection,Lane.PB1_PROTECTION,term=1)
                try:
                    self.assertTrue(entered.wait(15));claimed=self.event_snapshot(identity=oldrow["identity"])[0]
                    self.assertEqual("CLAIMED",claimed["state"]);self.assertTrue(claimed["token"])
                    lane=self.lane_snapshot();self.assertEqual((0,)*9,self.roots())
                    self.assertTrue(second.socket.close());self.assertTrue(second.socket.closed)
                    self.assertTrue(self.registry.retire(second.s.owner,verified_disconnect=True,credential_fingerprint=second.s.credential_fingerprint))
                    self.assertFalse(self.durable(second.s));self.assertTrue(second.gate.is_current(second.s.owner))
                    self.new_owner_after_two(3)
                finally:release.set()
                got=fut.result(timeout=10)
            self.assertEqual(("NATIVE_DURABLE_OWNER_FINISH_FENCED",None),(got.status,got.claim));self.assert_exact_unchanged(claimed,lane)
            self.assertFalse(second.s.stop());self.assertTrue(self.durable(self.newer.s))
            # Same-symbol CLAIMED unresolved retained; independent other
            # native holding can progress using original per-symbol lane.
            edge["owner_loss_before_stale_finish_claim_retained"]=True
            healthy_ms=self.healthy_new(h.symbols[1]);self.assertEqual([claimed],self.event_snapshot(identity=oldrow["identity"]))
            self.current_stop()
        elif CASE=="non_native_finish_lost":
            # Exact original generic non-native advisory. Never a price or
            # source authorization, existing bridge normally returns retry.
            from trader.compact_core_v4.decision_events import DecisionEvent,EventKind,ClockSource
            from trader.compact_core_v4.shared_quotes import QuoteSnapshot
            item=DecisionEvent(self.scope,s,EventKind.QUOTE,"fixture-generic-observer","fixture-generic-generation",1,
                h.t.now,h.t.now,ClockSource.LOCAL_RECEIPT_PROXY)
            quote=QuoteSnapshot(item,Decimal(94),Decimal(94),Decimal(95))
            self.assertEqual(("QUEUED",),self.rt.offer_quote(quote))
            oldrow=self.event_snapshot(symbol=s)[0];self.assertEqual("PENDING",oldrow["state"])
            entered=Event();release=Event();self.addCleanup(release.set);original=self.rt._inbox._finish
            def paused(claim,**kw):
                self.assertEqual(oldrow["identity"],claim.identity);self.assertTrue(kw["retry"])
                entered.set();self.assertTrue(release.wait(15));return original(claim,**kw)
            with patch.object(self.rt._inbox,"_finish",side_effect=paused),ThreadPoolExecutor(max_workers=1,thread_name_prefix="atomic-nonnative-finish") as pool:
                fut=pool.submit(self.old_bridge.claim_protection,Lane.PB1_PROTECTION,term=1)
                try:
                    self.assertTrue(entered.wait(15));claimed=self.event_snapshot(identity=oldrow["identity"])[0]
                    self.assertEqual("CLAIMED",claimed["state"]);lane=self.lane_snapshot()
                    self.close_and_retire_old();self.attach(self.newer.bridge)
                finally:release.set()
                got=fut.result(timeout=10)
            self.assertEqual(("NATIVE_DURABLE_OWNER_FINISH_FENCED",None),(got.status,got.claim))
            self.assert_exact_unchanged(claimed,lane);self.close_old_cleanup()
            edge["owner_loss_before_original_nonnative_return_claim_retained"]=True
            healthy_ms=self.healthy_new(h.symbols[1]);self.assertEqual([claimed],self.event_snapshot(identity=oldrow["identity"]))
            self.current_stop()
        elif CASE=="retire_wait":
            oldrow=self.old_quote(s);guard=self.old_guard;entered=Event();release=Event();self.addCleanup(release.set)
            claimant_pid=[];orig=guard.lock_current
            def hold(c,*a,**kw):
                result=orig(c,*a,**kw)
                if kw["boundary"]=="claim":
                    claimant_pid.append(c.exec_driver_sql("SELECT pg_backend_pid()").scalar_one())
                    entered.set();self.assertTrue(release.wait(15))
                return result
            ready,retire_pid=self.worker_pid(self.registry.credentials.name,"atomic-registry-retire")
            with patch.object(guard,"lock_current",side_effect=hold),ThreadPoolExecutor(max_workers=1,thread_name_prefix="atomic-claim-hold") as claims,ThreadPoolExecutor(max_workers=1,thread_name_prefix="atomic-registry-retire") as retires:
                f=claims.submit(self.old_bridge.claim_protection,Lane.PB1_PROTECTION,term=1)
                try:
                    self.assertTrue(entered.wait(15));self.assertEqual(1,len(claimant_pid))
                    g=retires.submit(self.old_coordinator.step,phase=WSPhase.PREP_SCAN,subscriber_enabled=False,
                        native_network_allowed=False,verified_owner=False,now_mono=h.w.t+1)
                    self.assertTrue(ready.wait(5));self.assertEqual(1,len(retire_pid));self.assertTrue(self.blocked(claimant_pid[0],retire_pid[0]))
                    self.assertFalse(self.old_gate.is_current(self.old.owner));self.assertTrue(self.old.transport.closed)
                    edge["actual_registry_retire_blocked_by_claim_share"]=True
                finally:release.set()
                got=f.result(timeout=10);retired=g.result(timeout=10)
            self.assertEqual("SUSPENDED",retired);self.assertFalse(self.durable(self.old))
            self.assertEqual(("NATIVE_DURABLE_OWNER_FINISH_FENCED",None),(got.status,got.claim))
            retained=self.event_snapshot(identity=oldrow["identity"])[0];self.assertEqual("CLAIMED",retained["state"])
            self.assertEqual((0,)*9,self.roots())
            self.new_rt=self.independent_runtime();self.newer=self.independent_owner(self.new_rt,expected="RECONNECTED")
            self.attach(self.newer.bridge);healthy_ms=self.healthy_new(h.symbols[1]);self.assertEqual([retained],self.event_snapshot(identity=oldrow["identity"]))
            self.current_stop();edge["old_claim_committed_before_durable_retire_but_no_finish"]=True
        else:self.fail(CASE)
        self.assertTrue(all(t["nowait"] for t in self.trace))
        self.assertEqual(1,h.count(applications));self.assertEqual(2,h.count(evidence))
        self.assertEqual([],h.fake.requests)
        print("KR_ATOMIC_NATIVE_ADVISORY "+canonical(dict(case=CASE,holds=self.load,candidates=len(NAMES),
            selected_guard=guarded,edge=edge,actual_registry_share_selects=self.trace,guard_calls=self.guard_calls,
            healthy_current_owner_fake_sell=1,healthy_gross=940,healthy_reserve_to_fake_ms=healthy_ms,whole_ms=(monotonic()-start)*1000,
            no_adverse_order=True,source_auth=False,actual_orders=0,production=False)))
