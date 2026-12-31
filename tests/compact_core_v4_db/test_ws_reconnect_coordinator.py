"""Integrated fixture WS fail/reconnect across actual runtime generation fence."""
from datetime import date,timedelta
from hashlib import sha256
from unittest.mock import patch
import unittest
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSPhase
from trader.compact_core_v4.ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
import test_us_session_runtime as us
import test_isolated_ws_supervisor as wire


class WSReconnect(unittest.TestCase):
    setUp=us.MandatoryProtectionRuntime.setUp
    start=us.MandatoryProtectionRuntime.start
    reopen=us.MandatoryProtectionRuntime.reopen
    def setup_feed(self,close_proven=True):
        self.start(day=date(2026,12,23));self.now=us.at(10,15,1,day=self.us.trading_date)
        self.wall=1_800_000_000.;self.registry=IsolatedWSLeaseRegistry(self.engine,fixture_clock=lambda:self.wall)
        self.registry.metadata.create_all(self.engine);self.gate=ScopedWSOwner();self.transports=[]
        def factory():
            s=FixtureNativeSocket(close_proven=close_proven if not self.transports else True)
            self.transports.append(s);return s
        self.args=dict(registry=self.registry,gate=self.gate,runtime=self.runtime,
            subscriptions=(NativeSubscription("TQQQ","NASDAQ"),NativeSubscription("A","NYSE")),
            transport_factory=factory,owner_id="isolated",credential_fingerprint=sha256(b"fixture-reconnect").hexdigest(),
            max_subscriptions=29,capacity_per_symbol=4)
        self.control=IsolatedWSReconnectCoordinator(**self.args)
    def tearDown(self):
        if hasattr(self,"control") and self.control.supervisor is not None:
            self.control.supervisor.transport.close_proven=True
            self.control.supervisor.stop()
        if hasattr(self,"registry"):self.registry.metadata.drop_all(self.engine)
        us.MandatoryProtectionRuntime.tearDown(self)
    def step(self,t,**changes):
        return self.control.step(**(dict(phase=WSPhase.TRADE_AM,subscriber_enabled=True,
            native_network_allowed=True,verified_owner=True,now_mono=t)|changes))
    def ack_trade(self,t):
        s=self.control.supervisor;b=self.control.bridge
        key=s.send_step(now_mono=t);self.assertIsNotNone(key)
        s.transport.incoming.append(wire.ack(key));self.assertEqual("ACK",b.receive_step(received_at=self.now,now_mono=t+.1).ingress_status)
        s.transport.incoming.append(wire.trade(key));return b.receive_step(received_at=self.now,now_mono=t+.2)
    def test_disconnect_reconnect_fences_old_quote_and_reuses_am_pm_owner(self):
        self.setup_feed()
        self.assertEqual("SUSPENDED",self.step(0,phase=WSPhase.PREP_SCAN))
        self.assertEqual([],self.transports)
        self.assertEqual("STARTED",self.step(1))
        first=self.control.supervisor;old=self.control.bridge
        # Both roster requests are made first; whichever symbol is picked,
        # a native quote becomes a queued advisory, not an order.
        got=self.ack_trade(1.1);self.assertEqual(1,got.queued)
        symbol=next(iter(old.health()))
        with patch.object(first.transport,"receive",side_effect=OSError("fixture disconnect")):
            self.assertEqual("SOCKET_DISCONNECTED",old.receive_step(received_at=self.now,now_mono=1.5).ingress_status)
        self.assertEqual("GENERATION_OR_SUBSCRIPTION_FENCED",old.dispatch_one(symbol))
        self.assertEqual("RECONNECT_BACKOFF",self.step(2))
        self.assertEqual("BACKOFF",self.step(2.5));self.assertEqual(1,len(self.transports))
        self.assertEqual("RECONNECTED",self.step(3))
        new=self.control.supervisor
        self.assertEqual(first.owner.term+1,new.owner.term);self.assertNotEqual(first.owner.generation,new.owner.generation)
        self.now+=timedelta(seconds=1)
        self.assertEqual(1,self.ack_trade(3.1).queued)
        self.assertEqual("ACTIVE_REUSED",self.step(4,phase=WSPhase.TRADE_PM))
        self.assertIs(new,self.control.supervisor);self.assertEqual(2,len(self.transports))
    def test_unknown_close_and_credential_contention_never_double_open(self):
        self.setup_feed(close_proven=False)
        self.assertEqual("STARTED",self.step(0))
        first=self.control.supervisor
        with patch.object(first.transport,"receive",side_effect=OSError("unverified physical close")):
            self.control.bridge.receive_step(received_at=self.now,now_mono=.1)
        self.assertEqual("RECONNECT_BACKOFF",self.step(1))
        self.assertEqual("DISCONNECT_UNPROVEN",self.step(2))
        self.assertEqual(1,len(self.transports))
        first.transport.close_proven=True
        self.assertEqual("BACKOFF",self.step(3))
        self.assertEqual("RECONNECTED",self.step(4))
        second=self.control.supervisor
        second.transport.incoming.append(wire.ack(("(null)",""),"1","APPKEY ALREADY IN USE"))
        self.assertEqual("FEED_QUARANTINED",self.control.bridge.receive_step(received_at=self.now,now_mono=4.1).ingress_status)
        self.assertEqual("RECONNECT_BACKOFF",self.step(5))
        self.assertEqual("CREDENTIAL_COOLDOWN",self.step(20));self.assertEqual(2,len(self.transports))
        self.wall+=61
        self.assertEqual("RECONNECTED",self.step(35));self.assertEqual(3,len(self.transports))
        self.assertGreater(self.control.supervisor.owner.term,second.owner.term)

    def test_restart_uses_durable_term_and_concurrent_step_opens_once(self):
        from concurrent.futures import ThreadPoolExecutor
        self.setup_feed()
        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertCountEqual(["STARTED","ACTIVE"],[f.result() for f in (pool.submit(self.step,0),pool.submit(self.step,0))])
        self.assertEqual(1,len(self.transports))
        old=self.control.supervisor.owner
        self.assertTrue(self.control.supervisor.stop())
        self.control=IsolatedWSReconnectCoordinator(**self.args)
        self.assertEqual("RECONNECTED",self.step(1))
        self.assertGreater(self.control.supervisor.owner.term,old.term)
        self.assertEqual(2,len(self.transports))


import test_kr_session_runtime as kr
from test_native_quote_runtime_bridge import kr_trade


class KRWSReconnect(unittest.TestCase):
    connect=kr.KRRuntimeProtection.connect
    count=kr.KRRuntimeProtection.count
    setUp=kr.KRRuntimeProtection.setUp
    def tearDown(self):
        if hasattr(self,"control") and self.control.supervisor is not None:
            self.control.supervisor.stop()
        if hasattr(self,"registry"):self.registry.metadata.drop_all(self.engine)
        kr.KRRuntimeProtection.tearDown(self)

    def test_native_kr_reconnect_rejects_old_durable_event_then_protects(self):
        self.now=kr.at(10,0,1)
        self.registry=IsolatedWSLeaseRegistry(self.engine,fixture_clock=lambda:1_800_000_000.)
        self.registry.metadata.create_all(self.engine)
        self.control=IsolatedWSReconnectCoordinator(registry=self.registry,gate=ScopedWSOwner(),runtime=self.rt,
            subscriptions=(NativeSubscription("005930"),),transport_factory=FixtureNativeSocket,owner_id="kr-isolated",
            credential_fingerprint=sha256(b"kr-fixture-reconnect").hexdigest(),max_subscriptions=29,capacity_per_symbol=4)
        flags=dict(phase=WSPhase.OPENING_OBSERVER,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
        self.assertEqual("STARTED",self.control.step(now_mono=0,**flags))
        def receive(t):
            s=self.control.supervisor;b=self.control.bridge;key=s.send_step(now_mono=t)
            s.transport.incoming.append(wire.ack(key));self.assertEqual("ACK",b.receive_step(received_at=self.now,now_mono=t+.1).ingress_status)
            s.transport.incoming.append(kr_trade("005930"))
            self.assertEqual(1,b.receive_step(received_at=self.now,now_mono=t+.2).queued)
            self.assertEqual("QUEUED",b.dispatch_one("005930"))
        receive(.1);old=self.control.supervisor;old_bridge=self.control.bridge
        with patch.object(old.transport,"receive",side_effect=OSError("fixture disconnect")):
            self.assertEqual("SOCKET_DISCONNECTED",old_bridge.receive_step(received_at=self.now,now_mono=.5).ingress_status)
        self.assertEqual("RECONNECT_BACKOFF",self.control.step(now_mono=1,**flags))
        flags["phase"]=WSPhase.TRADE_AM
        self.assertEqual("RECONNECTED",self.control.step(now_mono=2,**flags))
        self.now+=timedelta(seconds=1);receive(2.1)
        # An old durable event is either retired by the runtime or explicitly
        # fenced; it never grants a protective order from the stale generation.
        b=self.control.bridge
        first=b.claim_protection(Lane.PB1_PROTECTION,term=1)
        if first.claim is None:
            self.assertIn(first.status,("STALE_NATIVE_CLAIM_RETIRED","NATIVE_QUOTE_GENERATION_FENCED"))
            first=b.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("CLAIMED",first.status)
        self.assertEqual(self.control.supervisor.owner.generation,first.claim.item.event.generation)
