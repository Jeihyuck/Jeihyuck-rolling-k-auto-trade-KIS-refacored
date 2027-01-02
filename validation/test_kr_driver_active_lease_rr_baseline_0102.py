"""Actual PostgreSQL REPEATABLE READ old registry transaction started before
selected driver marker activation. Initial marker source intentionally lacks
registry row-version update. Isolated diagnostic, no live orders/auth."""
from contextlib import contextmanager
from unittest.mock import patch
import sqlalchemy as sa
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSPhase
from trader.compact_core_v4.ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
from trader.compact_core_v4.native_driver_lease_diagnostic import _NativeDriverLeaseFixture
from test_kr_owner_source_mixed_version_baseline_0102 import ActualOwnerSourceBaseline,NAMES,canonical

class InitialMarkerRRBaseline(ActualOwnerSourceBaseline):
    def setUp(self):
        super().setUp()
        self.lease=_NativeDriverLeaseFixture(self.driver);self.lease.install();self.driver._enable_driver_lease_fixture(self.lease)
    def marker(self):
        m=self.lease.markers
        with self.h.engine.connect() as c:return c.execute(sa.select(m.c.state).where(m.c.nonce==self.lease.nonce)).scalar_one_or_none()
    def test_actual_old_repeatable_read_snapshot_bypasses_initial_marker(self):
        h=self.h;self.assertEqual((0,)*9,self.roots())
        rr=sa.create_engine(h.engine.url,isolation_level="REPEATABLE READ");self.addCleanup(rr.dispose)
        old_api=IsolatedWSLeaseRegistry(rr,fixture_clock=lambda:1_800_000_000.)
        with rr.connect() as c:
            t=c.begin()
            # Real independent RR snapshot established BEFORE active marker INSERT.
            self.assertEqual("repeatable read",c.exec_driver_sql("SHOW transaction_isolation").scalar_one())
            self.assertTrue(c.execute(sa.select(old_api.owners.c.active).where(old_api.owners.c.key==self.lease.owner_key)).scalar_one())
            self.assertEqual(self.lease.owner_token,c.execute(sa.select(old_api.credentials.c.token).where(
                old_api.credentials.c.fingerprint==self.lease.fingerprint)).scalar_one())
            self.assertEqual(0,c.execute(sa.select(sa.func.count()).select_from(self.lease.markers)).scalar_one())
            self.assertTrue(self.driver.start());self.assertTrue(self.paused.wait(15));self.assertEqual("ACTIVE",self.marker())
            self.assertTrue(self.durable(self.old));self.healthy_holds()
            self.assertTrue(self.old.transport.close());self.assertTrue(self.old.transport.closed)
            # Actual original registry.retire executes in already-open real
            # independent RR txn (same context manager semantics), only
            # after actual physical fixture closure. No forged return.
            @contextmanager
            def prior_snapshot_begin():
                self.assertTrue(c.in_transaction())
                try:
                    yield c
                    t.commit()
                except BaseException:
                    if t.is_active:t.rollback()
                    raise
            with patch.object(rr,"begin",side_effect=prior_snapshot_begin):
                old_result=old_api.retire(self.old.owner,verified_disconnect=True,credential_fingerprint=self.old.credential_fingerprint)
            self.assertTrue(old_result)
        self.assertEqual("ACTIVE",self.marker());self.assertFalse(self.durable(self.old))
        self.assertTrue(self.old_gate.is_current(self.old.owner))
        # Fresh original coordinator sees available registry identity but
        # ACTIVE marker still exists: actual RC update trigger denies new
        # registry acquisition before any physical open. No transfer claim.
        rt=self.independent_runtime();reg=IsolatedWSLeaseRegistry(h.engine,fixture_clock=lambda:1_800_000_000.)
        self.assertEqual(("RECONNECT_ELIGIBLE",1),reg.reconnect_admission(self.scope,credential_fingerprint=self.lease.fingerprint))
        sock=FixtureNativeSocket();co=IsolatedWSReconnectCoordinator(registry=reg,gate=ScopedWSOwner(),runtime=rt,
            subscriptions=tuple(NativeSubscription(s) for s in h.symbols+NAMES),transport_factory=lambda:sock,owner_id="new-after-stale-rr",
            credential_fingerprint=self.lease.fingerprint,max_subscriptions=len(h.symbols)+len(NAMES),capacity_per_symbol=4)
        self.assertEqual("OWNER_ACQUIRE_OR_SOCKET_UNPROVEN",co.step(phase=WSPhase.TRADE_AM,subscriber_enabled=True,
            native_network_allowed=True,verified_owner=True,now_mono=0.))
        self.assertEqual(0,sock.open_calls);self.assertFalse(sock.opened)
        old=self.driver.stop(timeout=.05);self.assertEqual("STOP_PENDING",old.status)
        self.release.set();self.peer_release.set()
        self.assertEqual("STOP_UNPROVEN",self.driver.stop(timeout=10).status)
        self.assertEqual("ACTIVE",self.marker());self.assertEqual([],self.entry_rows());self.assertEqual((0,)*9,self.roots())
        print("KR_DRIVER_LEASE_RR_BASELINE "+canonical(dict(initial_source_marker_without_registry_write=True,holds=self.load,
            exact_real_rr_snapshot_before_activation=True,old_api_retire_succeeded=True,active_marker_retained=True,
            registry_old_released=True,local_old_current_before_stop=True,fresh_new_open_calls=0,
            original_driver_stop="STOP_UNPROVEN",actual_orders=0,source_auth=False,production=False)))
