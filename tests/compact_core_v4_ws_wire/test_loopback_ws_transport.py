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
