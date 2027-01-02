"""Validation-only selected durable driver-active marker lifecycle.
Actual original driver/source threads and FixtureNativeSocket; no new event,
order, production or broker-auth authority."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import timedelta
from threading import Event,Thread,current_thread
from time import monotonic,sleep
from types import SimpleNamespace
from unittest.mock import patch
import os
import sqlalchemy as sa
from trader.compact_core_v4.native_driver_lease_diagnostic import _NativeDriverLeaseFixture
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSPhase
from trader.compact_core_v4.ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
import test_owned_kr_session_driver as k
import test_owned_us_session_driver as wire
from test_kr_owner_source_mixed_version_baseline_0102 import ActualOwnerSourceBaseline,MODE,NAMES,TARGET,canonical

CASE=os.environ["KR_DRIVER_LEASE_CASE"]
class SelectedDriverLeaseLifecycle(ActualOwnerSourceBaseline):
    def setUp(self):
        super().setUp()
        self.assertIn(CASE,("normal","external_retire_active","stop_pending","receiver_self_stop","close_unknown","close_exception",
            "contention","start_pending","activation_rollback","activation_after_commit_unknown","launch_unknown",
            "terminal_marker_rollback","terminal_owner_rollback","terminal_after_commit_unknown","simultaneous_stop","legacy_unmarked","rr_stale"))
        self.assertEqual("normal" if CASE=="normal" else "minute_inflight" if CASE=="legacy_unmarked" else "stop_pending",MODE)
        self.wall=[1_800_000_000.]
        self.old.registry._fixture_clock=lambda:self.wall[0]
        self.registry._fixture_clock=lambda:self.wall[0]
        self.lease=_NativeDriverLeaseFixture(self.driver);self.lease.install()
        if CASE!="legacy_unmarked":self.driver._enable_driver_lease_fixture(self.lease)
        self.edges={}
    def state_rows(self):
        reg=self.registry;m=self.lease.markers
        with self.h.engine.connect() as c:
            owner=c.execute(sa.select(reg.owners).where(reg.owners.c.key==self.lease.owner_key)).mappings().one()
            cred=c.execute(sa.select(reg.credentials).where(reg.credentials.c.fingerprint==self.lease.fingerprint)).mappings().one()
            marker=c.execute(sa.select(m).where(m.c.nonce==self.lease.nonce)).mappings().one_or_none()
        return dict(owner=dict(owner),credential=dict(cred),marker=None if marker is None else dict(marker))
    def active(self):
        rows=self.state_rows();self.assertIsNotNone(rows["marker"]);self.assertEqual("ACTIVE",rows["marker"]["state"])
        self.assertIsNone(rows["marker"]["retired_reason"])
        self.assertEqual((True,self.old.owner.term,self.lease.owner_token,self.lease.fingerprint),
            tuple(rows["owner"][x] for x in ("active","term","token","credential_fingerprint")))
        self.assertEqual(self.lease.owner_token,rows["credential"]["token"]);self.assertTrue(self.durable(self.old));return rows
    def terminal(self):
        rows=self.state_rows();self.assertIsNotNone(rows["marker"])
        self.assertEqual(("RETIRED","JOINED_PHYSICAL_CLOSED"),(rows["marker"]["state"],rows["marker"]["retired_reason"]))
        self.assertEqual((False,self.old.owner.term,self.lease.owner_token,self.lease.fingerprint),
            tuple(rows["owner"][x] for x in ("active","term","token","credential_fingerprint")))
        self.assertIsNone(rows["credential"]["token"]);self.assertFalse(self.durable(self.old))
        self.assertTrue(self.old.transport.closed)
        self.assertTrue(all(not t.is_alive() for t in self.driver._threads.values()));return rows
    def independent_owner(self,rt,*,expected):
        # Same original coordinator/transport/ACK contract with an explicit
        # shared synthetic durable cooldown clock, not market receipt time.
        h=self.h;reg=IsolatedWSLeaseRegistry(h.engine,fixture_clock=lambda:self.wall[0]);gate=ScopedWSOwner()
        sock=FixtureNativeSocket();fingerprint=self.old.credential_fingerprint
        subs=tuple(NativeSubscription(s) for s in h.symbols+NAMES)
        co=IsolatedWSReconnectCoordinator(registry=reg,gate=gate,runtime=rt,subscriptions=subs,transport_factory=lambda:sock,
            owner_id="independent-selected-driver-next",credential_fingerprint=fingerprint,max_subscriptions=len(subs),capacity_per_symbol=4)
        got=co.step(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True,now_mono=0.)
        self.assertEqual(expected,got)
        if expected in ("OWNER_ACTIVE","CREDENTIAL_COOLDOWN"):
            self.assertEqual((False,0),(sock.opened,sock.open_calls));return None
        self.assertEqual(2,co.supervisor.owner.term);self.assertEqual((True,1),(sock.opened,sock.open_calls))
        self.assertTrue(self.durable(co.supervisor))
        for i,sub in enumerate(subs):
            key=co.supervisor.send_step(now_mono=float(i));self.assertEqual(sub.key("KR"),key)
            sock.incoming.append(wire.wire.ack(key))
            self.assertEqual("ACK",co.bridge.receive_step(received_at=h.t.now,now_mono=i+.1).ingress_status)
        self.addCleanup(co.supervisor.stop)
        return SimpleNamespace(co=co,bridge=co.bridge,s=co.supervisor,gate=gate,socket=sock,t=len(subs)+1)
    def denied_new(self,expected="OWNER_ACTIVE"):
        self.assertIsNone(self.independent_owner(self.independent_runtime(),expected=expected))
    def assert_generic_retire_denied(self):
        before=self.active()
        # Actual external physical fixture close, not an invented verified
        # disconnect. Old original management API lacks joined driver proof.
        self.assertTrue(self.old.transport.close());self.assertTrue(self.old.transport.closed)
        try:self.registry.retire(self.old.owner,verified_disconnect=True,credential_fingerprint=self.old.credential_fingerprint)
        except sa.exc.IntegrityError as exc:self.assertEqual("23514",exc.orig.pgcode)
        else:self.fail("legacy exact retire bypassed active selected driver")
        self.assertEqual(before,self.state_rows())
        self.edges["old_exact_retire_23514"]=True
    def direct_release_denials(self):
        o=self.registry.owners;c=self.registry.credentials;m=self.lease.markers
        before=self.active();ok=[]
        attempts=(("owner-release",o.update().where(o.c.key==self.lease.owner_key).values(active=False)),
            ("owner-identity",o.update().where(o.c.key==self.lease.owner_key).values(term=self.old.owner.term+1)),
            ("owner-delete",o.delete().where(o.c.key==self.lease.owner_key)),
            ("credential-release",c.update().where(c.c.fingerprint==self.lease.fingerprint).values(token=None)),
            ("credential-delete",c.delete().where(c.c.fingerprint==self.lease.fingerprint)),
            ("marker-identity",m.update().where(m.c.nonce==self.lease.nonce).values(owner_term=self.old.owner.term+1)),
            ("marker-delete",m.delete().where(m.c.nonce==self.lease.nonce)))
        with self.h.engine.begin() as db:
            for label,stmt in attempts:
                try:
                    with db.begin_nested():db.execute(stmt)
                except sa.exc.IntegrityError as exc:self.assertEqual("23514",exc.orig.pgcode);ok.append(label)
                else:self.fail("unexpected raw active release: "+label)
            # Deliberate raw coherent terminal row can satisfy consistency
            # without a driver join: rollback explicitly, not DB auth or
            # actual release. Old binary generic retire never writes marker.
            sp=db.begin_nested()
            try:
                self.assertEqual(1,db.execute(m.update().where(m.c.nonce==self.lease.nonce).values(
                    state="RETIRED",retired_reason="JOINED_PHYSICAL_CLOSED")).rowcount)
                self.assertEqual("RETIRED",db.execute(sa.select(m.c.state).where(m.c.nonce==self.lease.nonce)).scalar_one())
                self.edges["raw_coherent_terminal_consistency_not_auth"]=True
            finally:sp.rollback()
        self.assertEqual(before,self.state_rows());self.edges["direct_release_denials"]=ok
    def start_and_pause(self):
        self.assertTrue(self.driver.start());self.assertTrue(self.paused.wait(15));self.active()
        self.assertTrue(self.driver._threads)
        with self.lease._guard:
            self.assertTrue(self.lease._launch_complete);self.assertFalse(self.lease._launch_unproven)
            self.assertEqual({id(t) for t in self.driver._threads.values()},set(self.lease._started))
        self.healthy_holds()
    def pending_stop(self):
        p=self.driver.stop(timeout=.05);self.assertEqual("STOP_PENDING",p.status)
        self.assertTrue(any(n.startswith("minute:") for n in p.pending));self.active();self.denied_new()
        self.edges["actual_source_join_pending"]=True
    def release_source(self):self.release.set();self.peer_release.set()
    def known_stop(self):
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status);self.terminal()
        self.assertIsNone(self.old_coordinator._driver_token);self.assertIsNone(self.old_coordinator.bridge)
        self.edges["actual_all_threads_joined_physical_closed"]=True
    def new_healthy_sell(self,s):
        ms=super().new_healthy_sell(s);self.new_route_ms=ms;return ms
    def final_new(self):
        before=self.entry_rows();self.assertEqual((0,)*9,self.roots())
        self.new_rt=self.independent_runtime();self.newer=self.independent_owner(self.new_rt,expected="RECONNECTED")
        self.assertEqual(2,self.newer.s.owner.term);self.set_now(self.h.t.now+timedelta(seconds=1))
        ms=self.new_healthy_sell(self.h.symbols[0])
        self.assertEqual(before,self.entry_rows());self.assertTrue(self.newer.s.stop());self.assertFalse(self.durable(self.newer.s))
        self.assertEqual([],self.h.fake.requests);return ms
    def unavailable_activation(self,*,after):
        def lose(*a):raise RuntimeError("fixture activation commit response unavailable")
        if after:self.lease._fixture_after_activation_commit=lose
        else:self.lease._fixture_before_activation_commit=lose
        self.assertFalse(self.driver.start());self.assertEqual("START_UNPROVEN",self.driver._state)
        self.assertEqual({},self.driver._threads);self.assertEqual([],self.http);self.assertEqual([],self.callbacks)
        self.assertEqual("STOP_UNPROVEN",self.driver.stop(timeout=1).status)
        rows=self.state_rows()
        if after:
            self.active();self.assert_generic_retire_denied()
        else:self.assertIsNone(rows["marker"]);self.assertTrue(self.durable(self.old))
        self.denied_new();self.edges["no_threads_on_activation_unproven"]=True;self.edges["marker_durable_active"]=after
    def unknown_terminal(self,*,boundary):
        self.start_and_pause();self.pending_stop();self.release_source()
        before=self.active()
        def lose(*a):raise RuntimeError("fixture terminal transaction response unavailable")
        if boundary=="marker":self.lease._fixture_after_marker_terminal=lose
        elif boundary=="owner":self.lease._fixture_before_terminal_commit=lose
        else:self.lease._fixture_after_terminal_commit=lose
        self.assertEqual("STOP_UNPROVEN",self.driver.stop(timeout=10).status)
        self.assertTrue(all(not t.is_alive() for t in self.driver._threads.values()));self.assertTrue(self.old.transport.closed)
        self.assertEqual("RETIRE_UNPROVEN",self.lease._state)
        self.assertEqual("STOP_UNPROVEN",self.driver.stop(timeout=1).status)
        if boundary=="after":
            self.terminal();self.assertIsNotNone(self.old_coordinator._driver_token)
            self.edges["terminal_commit_durable_local_ack_unknown"]=True
            return self.final_new()
        self.assertEqual(before,self.state_rows());self.active();self.denied_new()
        self.edges["terminal_fault_all_rows_rolled_back"]=boundary
        return None
    def rr_stale_snapshots(self):
        # Independent legitimate old registry and raw release operations at
        # REPEATABLE READ, snapshots established before actual activation.
        h=self.h;rr=sa.create_engine(h.engine.url,isolation_level="REPEATABLE READ")
        self.addCleanup(rr.dispose);reg=IsolatedWSLeaseRegistry(rr,fixture_clock=lambda:self.wall[0])
        m=self.lease.markers;connections=[]
        for _ in range(5):
            c=rr.connect();tx=c.begin();connections.append((c,tx))
            self.assertEqual("repeatable read",c.exec_driver_sql("SHOW transaction_isolation").scalar_one())
            self.assertTrue(c.execute(sa.select(reg.owners.c.active).where(reg.owners.c.key==self.lease.owner_key)).scalar_one())
            self.assertEqual(self.lease.owner_token,c.execute(sa.select(reg.credentials.c.token).where(
                reg.credentials.c.fingerprint==self.lease.fingerprint)).scalar_one())
            self.assertEqual(0,c.execute(sa.select(sa.func.count()).select_from(m)).scalar_one())
        def versions():
            with h.engine.connect() as db:
                o=self.registry.owners;cred=self.registry.credentials
                return (db.execute(sa.select(sa.literal_column("xmin::text")).select_from(cred).where(cred.c.fingerprint==self.lease.fingerprint)).scalar_one(),
                    db.execute(sa.select(sa.literal_column("xmin::text")).select_from(o).where(o.c.key==self.lease.owner_key)).scalar_one())
        old_versions=versions();old_rows=self.state_rows()
        self.start_and_pause();before=self.active();new_versions=versions()
        self.assertEqual((True,True),tuple(a!=b for a,b in zip(old_versions,new_versions)))
        self.assertEqual((old_rows["owner"],old_rows["credential"]),(before["owner"],before["credential"]))
        self.edges["both_registry_tuple_versions_advanced_identity_unchanged"]=True
        self.assertTrue(self.old.transport.close());self.assertTrue(self.old.transport.closed)
        denied=[]
        try:
            first,t=connections[0]
            @contextmanager
            def already_open():
                try:yield first;t.commit()
                except BaseException:
                    if t.is_active:t.rollback()
                    raise
            try:
                with patch.object(rr,"begin",side_effect=already_open):
                    reg.retire(self.old.owner,verified_disconnect=True,credential_fingerprint=self.old.credential_fingerprint)
            except sa.exc.DBAPIError as exc:self.assertEqual("40001",exc.orig.pgcode);denied.append("original-retire")
            else:self.fail("stale RR original retire bypassed active selected marker")
            o=reg.owners;cred=reg.credentials
            ops=(("owner-update",o.update().where(o.c.key==self.lease.owner_key).values(active=False)),
                ("owner-delete",o.delete().where(o.c.key==self.lease.owner_key)),
                ("credential-update",cred.update().where(cred.c.fingerprint==self.lease.fingerprint).values(token=None)),
                ("credential-delete",cred.delete().where(cred.c.fingerprint==self.lease.fingerprint)))
            for ((c,t),(label,stmt)) in zip(connections[1:],ops):
                try:c.execute(stmt);t.commit()
                except sa.exc.DBAPIError as exc:
                    if t.is_active:t.rollback()
                    self.assertEqual("40001",exc.orig.pgcode);denied.append(label)
                else:self.fail("stale RR direct release accepted: "+label)
        finally:
            for c,t in connections:
                if t.is_active:t.rollback()
                c.close()
        self.assertEqual(before,self.state_rows());self.edges["actual_rr_serialization_denials"]=denied
        self.assert_generic_retire_denied();self.denied_new()
        self.pending_stop();self.release_source();self.known_stop()
        self.assertEqual([],self.entry_rows());return self.final_new()
    def wait_blocker(self,holder,worker):
        end=monotonic()+5
        while monotonic()<end:
            with self.h.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as c:
                todo=[worker];seen=set()
                while todo:
                    pid=todo.pop()
                    if pid in seen:continue
                    seen.add(pid)
                    blockers=c.execute(sa.text("SELECT pg_blocking_pids(:pid)"),dict(pid=pid)).scalar_one()
                    if holder in blockers:return
                    todo.extend(blockers)
            sleep(.01)
        self.fail("actual registry wait edge absent")
    def start_pending_waiters(self):
        h=self.h;entered=Event();release=Event();self.addCleanup(release.set);holder=[]
        def hold(c,*a):
            holder.append(c.exec_driver_sql("SELECT pg_backend_pid()").scalar_one());entered.set();self.assertTrue(release.wait(15))
        self.lease._fixture_before_activation_commit=hold
        ready={name:Event() for name in ("retire","owner","credential")};pids={}
        def listen(c,cursor,stmt,p,ctx,many):
            name=current_thread().name
            for key in ready:
                if name.startswith("old-rc-"+key) and ((key=="retire" and self.registry.credentials.name in stmt and "FOR UPDATE" in stmt.upper())
                        or (key=="owner" and self.registry.owners.name in stmt and stmt.lstrip().upper().startswith("UPDATE"))
                        or (key=="credential" and self.registry.credentials.name in stmt and stmt.lstrip().upper().startswith("UPDATE"))):
                    pids[key]=cursor.connection.get_backend_pid();ready[key].set()
        sa.event.listen(h.engine,"before_cursor_execute",listen);self.addCleanup(lambda:sa.event.remove(h.engine,"before_cursor_execute",listen))
        def raw(which):
            tab=self.registry.owners if which=="owner" else self.registry.credentials
            stmt=(tab.update().where(tab.c.key==self.lease.owner_key).values(active=False) if which=="owner" else
                tab.update().where(tab.c.fingerprint==self.lease.fingerprint).values(token=None))
            with h.engine.begin() as c:return c.execute(stmt).rowcount
        def old_retire():return self.registry.retire(self.old.owner,verified_disconnect=True,credential_fingerprint=self.old.credential_fingerprint)
        with ThreadPoolExecutor(max_workers=1,thread_name_prefix="selected-driver-start") as start_pool,ThreadPoolExecutor(max_workers=1,thread_name_prefix="old-rc-retire") as retire_pool,ThreadPoolExecutor(max_workers=1,thread_name_prefix="old-rc-owner") as owner_pool,ThreadPoolExecutor(max_workers=1,thread_name_prefix="old-rc-credential") as cred_pool:
            start=start_pool.submit(self.driver.start)
            try:
                self.assertTrue(entered.wait(10));self.assertEqual("STARTING",self.driver._state);self.assertEqual({},self.driver._threads)
                self.assertTrue(self.old.transport.close());self.assertTrue(self.old.transport.closed)
                futures={"retire":retire_pool.submit(old_retire),"owner":owner_pool.submit(raw,"owner"),
                    "credential":cred_pool.submit(raw,"credential")}
                for name in ready:
                    self.assertTrue(ready[name].wait(5));self.wait_blocker(holder[0],pids[name])
                p=self.driver.stop(timeout=.05);self.assertEqual(("STOP_PENDING",("driver-lease-start",)),(p.status,p.pending))
                self.denied_new();self.edges["actual_stop_during_marker_commit"]=True
            finally:release.set()
            self.assertFalse(start.result(timeout=10))
            for name,future in futures.items():
                try:future.result(timeout=10)
                except sa.exc.IntegrityError as exc:self.assertEqual("23514",exc.orig.pgcode)
                else:self.fail("old RC release succeeded after marker activation: "+name)
        self.active();self.assertEqual({},self.driver._threads);self.assertEqual([],self.http)
        self.edges["actual_rc_registry_waiters_denied_after_commit"]=list(ready)
        self.known_stop();return self.final_new()
    def test_selected_actual_driver_active_lifecycle(self):
        start=monotonic();h=self.h
        self.assertEqual((0,)*9,self.roots());self.assertIsNone(self.state_rows()["marker"])
        new_ms=None
        if CASE=="legacy_unmarked":
            super().test_actual_old_owner_source_boundaries()
            self.assertIsNone(self.state_rows()["marker"]);self.edges["legacy_unmarked_stale_source_bypass_remains"]=True;new_ms=self.new_route_ms
        elif CASE in ("activation_rollback","activation_after_commit_unknown"):
            self.unavailable_activation(after=CASE=="activation_after_commit_unknown")
        elif CASE=="launch_unknown":
            orig=Thread.start;attempted=[]
            def fail(t):
                if t.name=="cc-v4-minute:0":
                    attempted.append(t);raise RuntimeError("fixture unknown original thread launch outcome")
                return orig(t)
            with patch.object(Thread,"start",new=fail):self.assertFalse(self.driver.start())
            self.assertEqual(1,len(attempted));self.active();self.assertTrue(self.lease._launch_unproven)
            self.assertEqual("STOP_UNPROVEN",self.driver.stop(timeout=10).status)
            self.assertTrue(all(not t.is_alive() for t in self.driver._threads.values()))
            self.assert_generic_retire_denied();self.denied_new();self.edges["unknown_launch_retains_marker"]=True
        elif CASE=="rr_stale":
            new_ms=self.rr_stale_snapshots()
        elif CASE=="start_pending":
            new_ms=self.start_pending_waiters()
        elif CASE.startswith("terminal_"):
            new_ms=self.unknown_terminal(boundary={"terminal_marker_rollback":"marker","terminal_owner_rollback":"owner",
                "terminal_after_commit_unknown":"after"}[CASE])
        else:
            self.start_and_pause()
            if CASE=="normal":
                self.release.set();self.assertTrue(self.target_seen.wait(15))
                h.until(lambda:all(r["offered"]==1 and not r["active"] for r in self.source.health().values()),seconds=20)
                self.assertEqual(1,len(self.callbacks));self.assertEqual(8,len(self.entry_rows()))
                self.known_stop();new_ms=self.final_new()
            elif CASE=="external_retire_active":
                self.assert_generic_retire_denied();self.direct_release_denials()
                self.assertTrue(self.old_gate.is_current(self.old.owner));self.denied_new()
                self.pending_stop();self.release_source();self.known_stop()
                self.assertEqual([],self.entry_rows());self.assertEqual([],self.callbacks);new_ms=self.final_new()
            elif CASE=="receiver_self_stop":
                original=self.old.transport.receive;observed=Event()
                def disconnected():
                    observed.set();raise OSError("fixture original physical receive disconnected")
                with patch.object(self.old.transport,"receive",side_effect=disconnected):
                    self.assertTrue(observed.wait(10))
                    h.until(lambda:self.old.transport.closed and self.old._terminated and not self.old._running,seconds=10)
                self.assertFalse(self.old_gate.is_current(self.old.owner));self.active()
                self.assertTrue(self.old._claimed);self.denied_new();self.edges["receiver_closed_before_driver_join"]=True
                self.pending_stop();self.release_source();self.known_stop();new_ms=self.final_new()
            elif CASE=="contention":
                fault=Event();original=self.old.registry.mark_appkey_contention
                def unavailable(*a,**kw):fault.set();raise RuntimeError("fixture contention persistence unavailable")
                with patch.object(self.old.registry,"mark_appkey_contention",side_effect=unavailable):
                    self.old.transport.incoming.append(wire.wire.ack(("(null)",""),"1","APPKEY ALREADY IN USE"))
                    self.assertTrue(fault.wait(10));h.until(lambda:self.old._pending_contention and not self.old._running,seconds=10)
                    self.assertFalse(self.old.transport.closed);self.active();self.denied_new()
                    self.pending_stop();self.release_source()
                    self.assertEqual("STOP_UNPROVEN",self.driver.stop(timeout=10).status)
                    self.assertTrue(self.old._pending_contention);self.assertFalse(self.old.transport.closed);self.active()
                    self.edges["contention_persist_failure_keeps_owner"]=True
                self.known_stop();terminal=self.terminal();cred=terminal["credential"]
                self.assertEqual(1,cred["busy_events"]);self.assertGreater(cred["busy_until_us"],int(self.wall[0]*1_000_000))
                self.denied_new(expected="CREDENTIAL_COOLDOWN")
                self.wall[0]=cred["busy_until_us"]/1_000_000
                self.edges["original_credential_cooldown_preserved"]=True
                new_ms=self.final_new()
            elif CASE in ("close_unknown","close_exception"):
                self.pending_stop();self.release_source()
                if CASE=="close_unknown":
                    self.old.transport.close_proven=False
                    self.assertEqual("STOP_UNPROVEN",self.driver.stop(timeout=10).status)
                    self.assertFalse(self.old.transport.closed);self.old.transport.close_proven=True
                else:
                    with patch.object(self.old.transport,"close",side_effect=OSError("fixture unproven physical close")):
                        self.assertEqual("STOP_UNPROVEN",self.driver.stop(timeout=10).status)
                    self.assertFalse(self.old.transport.closed)
                self.active();self.denied_new();self.edges["unproven_close_keeps_owner"]=True
                self.known_stop();new_ms=self.final_new()
            elif CASE=="simultaneous_stop":
                with ThreadPoolExecutor(max_workers=1,thread_name_prefix="selected-driver-stop") as pool:
                    fut=pool.submit(self.driver.stop,timeout=10)
                    try:
                        h.until(lambda:self.driver._stop.is_set() and self.driver._stop_guard.locked(),seconds=5)
                        self.assertEqual("STOP_IN_PROGRESS",self.driver.stop(timeout=.05).status)
                        self.active();self.denied_new();self.edges["actual_concurrent_stop_fenced"]=True
                    finally:self.release_source()
                    self.assertEqual("STOPPED",fut.result(timeout=15).status)
                self.terminal();new_ms=self.final_new()
            else:
                self.assertEqual("stop_pending",CASE)
                self.pending_stop();self.release_source();self.known_stop();new_ms=self.final_new()
        rows=self.state_rows()
        if CASE not in ("normal","legacy_unmarked"):self.assertEqual([],self.callbacks)
        if new_ms is None:self.assertEqual((0,)*9,self.roots())
        self.assertEqual([],h.fake.requests)
        print("KR_DRIVER_ACTIVE_LEASE "+canonical(dict(case=CASE,holds=self.load,candidates=len(NAMES),edges=self.edges,
            marker_state=None if rows["marker"] is None else rows["marker"]["state"],
            final_registry_term=rows["owner"]["term"],final_registry_active=rows["owner"]["active"],final_credential_token_matches_old=rows["credential"]["token"]==self.lease.owner_token,
            old_stop=self.driver._state,old_physical_closed=self.old.transport.closed,old_threads_alive=sum(t.is_alive() for t in self.driver._threads.values()),
            old_callbacks=len(self.callbacks),source_gets=len(self.http),new_healthy_fake=1 if new_ms is not None else None,
            new_healthy_gross=940 if new_ms is not None else None,new_healthy_reserve_to_fake_ms=new_ms,
            elapsed_ms=(monotonic()-start)*1000,actual_orders=0,source_auth=False,production=False)))
