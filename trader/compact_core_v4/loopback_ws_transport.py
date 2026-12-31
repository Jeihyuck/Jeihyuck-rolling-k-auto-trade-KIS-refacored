"""Physical loopback WebSocket using the repository's native quote wire format.

Deliberately limited to 127.0.0.1 and fixture-only approval tokens. The
preconnected socket cannot be redirected to an external broker. This is NOT
a KIS authenticated transport and has no order or HTTP API path.
"""
import json
import re
import socket
from threading import RLock

from .native_ws_ingress import NativeSubscription


class LoopbackKISQuoteTransport:
    def __init__(self, *, port, market, subscriptions, approval):
        if type(port) is not int or not 1<=port<=65535 or market not in ("KR","US"):
            raise ValueError("explicit loopback port and market required")
        if not isinstance(approval,str) or not re.fullmatch(r"V4-FIXTURE-[a-f0-9]{32}",approval):
            raise ValueError("fixture approval only")
        keys=[]
        for sub in subscriptions:
            if not isinstance(sub,NativeSubscription):raise ValueError("native quote subscription required")
            keys.append(sub.key(market))
        if not keys or len(keys)!=len(set(keys)):raise ValueError("explicit unique fixture roster")
        self.port=port
        self.market=market
        self._keys=frozenset(keys)
        self._approval=approval
        self._socket=None
        self._conn=None
        self._closed=False
        self._lock=RLock()

    def open(self):
        from websockets.sync.client import connect
        with self._lock:
            if self._closed or self._socket is not None:return False
            try:
                self._socket=socket.create_connection(("127.0.0.1",self.port),timeout=2)
                self._conn=connect(f"ws://127.0.0.1:{self.port}",sock=self._socket,proxy=None,
                                   open_timeout=2,close_timeout=2,ping_interval=None,max_size=2**20)
                return True
            except Exception:
                if not self.close():raise RuntimeError("unverified loopback socket close")
                return False

    def send_subscription(self,key):
        with self._lock:
            if key not in self._keys or self._closed or self._conn is None:return False
            payload={"header":{"approval_key":self._approval,"custtype":"P","tr_type":"1","content-type":"utf-8"},
                     "body":{"input":{"tr_id":key[0],"tr_key":key[1]}}}
            try:self._conn.send(json.dumps(payload,ensure_ascii=False));return True
            except Exception:return False

    def receive(self):
        with self._lock:
            if self._conn is None or self._closed:return None
            # Timeout merely means no frame; transport closure is a distinct fault.
            try:return self._conn.recv(timeout=.05)
            except TimeoutError:return None

    def echo(self,frame):
        with self._lock:
            if self._conn is None or self._closed:return False
            try:
                # Native KIS heartbeat is answered with the WS PONG control frame.
                self._conn.pong(frame.encode("utf-8") if isinstance(frame,str) else frame)
                return True
            except Exception:return False

    def close(self):
        with self._lock:
            if self._closed:return True
            if self._conn is not None:
                try:self._conn.close()
                except Exception:pass
            if self._socket is not None:
                try:self._socket.close()
                except OSError:return False
                if self._socket.fileno()!=-1:return False
            self._closed=True
            return True
