"""Real loopback socket, native KIS JSON subscription/PONG, no external endpoint."""
from datetime import date,datetime,timedelta,timezone
from hashlib import sha256
from queue import Queue
from threading import Thread,Event
import json
import socket
import unittest
from websockets.sync.server import serve,ServerConnection
from websockets.frames import Frame,Opcode
import test_isolated_ws_supervisor as fixture
from trader.compact_core_v4.loopback_ws_transport import LoopbackKISQuoteTransport
from trader.compact_core_v4.isolated_ws_supervisor import IsolatedNativeSocketSupervisor
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.ws_owner import WSOwner,WSPhase,ScopedWSOwner
from trader.compact_core_v4.decision_events import Scope


class LoopbackWire(unittest.TestCase):
    setUp=fixture.SupervisorTest.setUp
    tearDown=fixture.SupervisorTest.tearDown

    def test_native_subscription_and_pong_actual_wire_then_disconnect(self):
        received=Queue();pong=Event();finish=Event()
        heartbeat=json.dumps({"header":{"tr_id":"PINGPONG"}})
        key=("HDFSCNT0","DNASAAPL")
        class ObservePong(ServerConnection):
            def process_event(self,event):
                if isinstance(event,Frame) and event.opcode is Opcode.PONG and event.data==heartbeat.encode():
                    pong.set()
                return super().process_event(event)
        def handler(conn):
            received.put(json.loads(conn.recv(timeout=2)))
            conn.send(fixture.ack(key));conn.send(fixture.trade(key));conn.send(heartbeat)
            finish.wait(3);conn.close()
        with serve(handler,"127.0.0.1",19453,ping_interval=None,create_connection=ObservePong) as server:
            th=Thread(target=server.serve_forever,daemon=True);th.start()
            s=None
            try:
                port=server.socket.getsockname()[1]
                sub=[NativeSubscription("AAPL","NASDAQ")]
                t=LoopbackKISQuoteTransport(port=port,market="US",subscriptions=sub,approval="V4-FIXTURE-"+"1"*32)
                s=IsolatedNativeSocketSupervisor(self.registry,self.gate,self.owner,t,sub,max_subscriptions=1,
                    credential_fingerprint=self.fingerprint)
                self.assertTrue(s.start(**self.flags))
                self.assertFalse(t.send_subscription(("ORDER","AAPL")))
                self.assertEqual(key,s.send_step(now_mono=0))
                actual=received.get(timeout=2)
                self.assertEqual({"header":{"approval_key":"V4-FIXTURE-"+"1"*32,"custtype":"P","tr_type":"1","content-type":"utf-8"},
                    "body":{"input":{"tr_id":"HDFSCNT0","tr_key":"DNASAAPL"}}},actual)
                results=[]
                for i in range(1,65):
                    r=s.receive_step(received_at=self.now,now_mono=i/100)
                    if r.status!="NO_FRAME":results.append(r.status)
                    if r.status=="HEARTBEAT":break
                self.assertEqual(["ACK","TRADE","HEARTBEAT"],results)
                self.assertTrue(pong.wait(2))
                self.assertIsNotNone(self.gate.read(self.scope,"AAPL",**self.fresh))
                finish.set()
                for i in range(65,130):
                    r=s.receive_step(received_at=self.now,now_mono=i/100)
                    if r.status=="SOCKET_DISCONNECTED":break
                self.assertEqual("SOCKET_DISCONNECTED",r.status)
                self.assertIsNone(self.gate.read(self.scope,"AAPL",**self.fresh))
                self.assertFalse(self.registry.is_current(self.owner,credential_fingerprint=self.fingerprint))
            finally:
                finish.set()
                if s is not None:s.stop()
                server.shutdown();th.join(3)

    def test_test_runner_denies_unapproved_loopback_ports(self):
        sock=socket.socket()
        try:
            with self.assertRaisesRegex(RuntimeError,'Only exact dedicated loopback WS fixture permitted'):
                sock.connect(('127.0.0.1',19454))
        finally:sock.close()

    def test_no_non_fixture_approval_or_mismatched_roster(self):
        sub=[NativeSubscription("AAPL","NASDAQ")]
        with self.assertRaises(ValueError):
            LoopbackKISQuoteTransport(port=12345,market="US",subscriptions=sub,approval="raw-key")
        t=LoopbackKISQuoteTransport(port=12345,market="US",subscriptions=sub,approval="V4-FIXTURE-"+"a"*32)
        with self.assertRaises(ValueError):
            IsolatedNativeSocketSupervisor(self.registry,self.gate,self.owner,t,[NativeSubscription("IBM","NYSE")],
                max_subscriptions=1,credential_fingerprint=self.fingerprint)


class LoopbackRuntimeBridge(unittest.TestCase):
    def test_actual_native_wire_reaches_existing_us_protection_inbox_and_fake_order(self):
        import test_us_session_runtime as us
        from trader.compact_core_v4.decision_events import Lane
        from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
        from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
        rt=us.MandatoryProtectionRuntime("test_two_protective_native_decisions_during_held_entry_and_restart")
        rt.setUp()
        registry=None;s=None
        finish=Event()
        try:
            rt.start(day=date(2026,12,24));rt.now=us.at(10,15,1,day=rt.us.trading_date)
            registry=IsolatedWSLeaseRegistry(rt.engine,fixture_clock=lambda:1_800_000_000.)
            registry.metadata.create_all(rt.engine)
            key=("HDFSCNT0","DNASA")
            def handler(conn):
                conn.recv(timeout=2);conn.send(fixture.ack(key))
                conn.send(fixture.trade(key).replace("20261223","20261224").replace("203.5","93.5").replace("203.4","93.4").replace("203.6","93.6"))
                finish.wait(3);conn.close()
            with serve(handler,"127.0.0.1",19453,ping_interval=None) as server:
                th=Thread(target=server.serve_forever,daemon=True);th.start()
                try:
                    sub=[NativeSubscription("A","NASDAQ")]
                    t=LoopbackKISQuoteTransport(port=19453,market="US",subscriptions=sub,approval="V4-FIXTURE-"+"2"*32)
                    s=IsolatedNativeSocketSupervisor(registry,ScopedWSOwner(),WSOwner(rt.us,"wire-bridge","g1",1),t,sub,
                        max_subscriptions=1,credential_fingerprint=sha256(b"wire-bridge").hexdigest())
                    self.assertTrue(s.start(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True))
                    bridge=IsolatedNativeQuoteRuntimeBridge(s,rt.runtime,capacity_per_symbol=4)
                    self.assertEqual(key,s.send_step(now_mono=0))
                    for i in range(1,65):
                        result=bridge.receive_step(received_at=rt.now,now_mono=i/100)
                        if result.queued:break
                    self.assertEqual(1,result.queued)
                    self.assertEqual("QUEUED",bridge.dispatch_one("A"))
                    claim=bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
                    self.assertEqual(("CLAIMED","A","US_WS_COLLECTOR"),(claim.status,claim.claim.item.event.symbol,claim.claim.item.event.source_id))
                    from trader.execution_state import SemanticActionIdentity
                    from trader.compact_core_v4.preio_fence import FakeTransport
                    _,args=us.hard_fixture(rt.us,93,symbol="A");args.pop("now")
                    identity=SemanticActionIdentity("practice",rt.account,"US",rt.us.epoch,"US_STANDARD","cycle","SELL:HARD_STOP_FULL_EXIT",rt.us.trading_date)
                    out=rt.runtime.reserve_hard_stop(claim.claim,**args,identity=identity,attempt_id="wire-hard",client_order_key="wire-hard-key",writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True)
                    self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
                    permit=rt.runtime.arm_sell(identity=identity,symbol="A",attempt_id="wire-hard",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
                    self.assertIsNotNone(permit)
                    fake=FakeTransport()
                    self.assertEqual("FAKE_ACK_OBSERVED",rt.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                    self.assertEqual(["wire-hard"],fake.requests)
                finally:
                    finish.set()
                    if s:s.stop()
                    server.shutdown();th.join(3)
        finally:
            if registry:registry.metadata.drop_all(rt.engine)
            rt.tearDown()

    def test_physical_loopback_automatic_reconnect_fences_old_quote_and_resumes_protection(self):
        import test_us_session_runtime as us
        from trader.compact_core_v4.decision_events import Lane
        from trader.compact_core_v4.ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
        from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
        from trader.execution_state import SemanticActionIdentity
        from trader.compact_core_v4.preio_fence import FakeTransport
        rt=us.MandatoryProtectionRuntime("test_two_protective_native_decisions_during_held_entry_and_restart")
        rt.setUp();registry=None;control=None;finish=Event();connections=Queue()
        try:
            rt.start(day=date(2026,12,24));rt.now=us.at(10,15,1,day=rt.us.trading_date)
            registry=IsolatedWSLeaseRegistry(rt.engine,fixture_clock=lambda:1_800_000_000.)
            registry.metadata.create_all(rt.engine)
            sub=[NativeSubscription("A","NASDAQ")];key=("HDFSCNT0","DNASA");seen=[]
            def handler(conn):
                request=json.loads(conn.recv(timeout=2))
                seen.append(request);connections.put(len(seen))
                conn.send(fixture.ack(key))
                conn.send(fixture.trade(key).replace("20261223","20261224").replace("203.5","93.5").replace("203.4","93.4").replace("203.6","93.6"))
                if len(seen)>1:finish.wait(3)
                conn.close()
            with serve(handler,"127.0.0.1",19453,ping_interval=None) as server:
                th=Thread(target=server.serve_forever,daemon=True);th.start()
                try:
                    control=IsolatedWSReconnectCoordinator(registry=registry,gate=ScopedWSOwner(),runtime=rt.runtime,
                        subscriptions=sub,transport_factory=lambda:LoopbackKISQuoteTransport(port=19453,market="US",
                            subscriptions=sub,approval="V4-FIXTURE-"+"3"*32),owner_id="wire-recovery",
                        credential_fingerprint=sha256(b"wire-recovery").hexdigest(),max_subscriptions=1,capacity_per_symbol=4)
                    flags=dict(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
                    self.assertEqual("STARTED",control.step(now_mono=0,**flags))
                    old=control.supervisor;old_bridge=control.bridge
                    self.assertEqual(key,old.send_step(now_mono=0));self.assertEqual(1,connections.get(timeout=2))
                    for i in range(1,65):
                        r=old_bridge.receive_step(received_at=rt.now,now_mono=i/100)
                        if r.queued:break
                    self.assertEqual(1,r.queued)
                    self.assertEqual("QUEUED",old_bridge.dispatch_one("A"))
                    for i in range(65,130):
                        r=old_bridge.receive_step(received_at=rt.now,now_mono=i/100)
                        if r.ingress_status=="SOCKET_DISCONNECTED":break
                    self.assertEqual("SOCKET_DISCONNECTED",r.ingress_status)
                    self.assertEqual("RECONNECT_BACKOFF",control.step(now_mono=2,**flags))
                    self.assertEqual("BACKOFF",control.step(now_mono=2.5,**flags))
                    self.assertEqual("RECONNECTED",control.step(now_mono=3,**flags))
                    new=control.supervisor;self.assertGreater(new.owner.term,old.owner.term)
                    self.assertEqual(key,new.send_step(now_mono=3));self.assertEqual(2,connections.get(timeout=2))
                    bridge=control.bridge;rt.now+=timedelta(seconds=1)
                    for i in range(1,65):
                        r=bridge.receive_step(received_at=rt.now,now_mono=3+i/100)
                        if r.queued:break
                    self.assertEqual(1,r.queued);self.assertEqual("QUEUED",bridge.dispatch_one("A"))
                    claim=bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
                    if claim.claim is None:claim=bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
                    self.assertEqual(("CLAIMED",new.owner.generation),(claim.status,claim.claim.item.event.generation))
                    _,args=us.hard_fixture(rt.us,93,symbol="A");args.pop("now")
                    identity=SemanticActionIdentity("practice",rt.account,"US",rt.us.epoch,"US_STANDARD","cycle","SELL:HARD_STOP_FULL_EXIT",rt.us.trading_date)
                    out=rt.runtime.reserve_hard_stop(claim.claim,**args,identity=identity,attempt_id="reconnected-hard",
                        client_order_key="reconnected-hard-key",writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True)
                    self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
                    permit=rt.runtime.arm_sell(identity=identity,symbol="A",attempt_id="reconnected-hard",writer_term=1,
                        custody_snapshot_id="snap",verified_fresh_quote=True)
                    fake=FakeTransport()
                    self.assertEqual("FAKE_ACK_OBSERVED",rt.runtime.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
                    self.assertEqual(["reconnected-hard"],fake.requests)
                    self.assertEqual(2,len(seen))
                finally:
                    finish.set()
                    if control and control.supervisor:control.supervisor.stop()
                    server.shutdown();th.join(3)
        finally:
            if registry:registry.metadata.drop_all(rt.engine)
            rt.tearDown()
