"""Offline production PREP probe through the native quote client and owner handler."""
import ast
import asyncio
import importlib.util
import json
import os
from pathlib import Path
import sys
import time
import unittest
from datetime import datetime, time as dtime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
ROOT = Path(__file__).resolve().parents[2]

def fixture():
    spec = importlib.util.spec_from_file_location("kr_ws_shared_fixture",
        ROOT / "trader/marketdata/kr_ws_shared.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

def book(module):
    now = time.time()
    kst = datetime.fromtimestamp(now, module._KST)
    return dict(source="KIS_WEBSOCKET", source_identity="KIS_WS_PARSED_SYMBOL", market="KR",
        symbol="123456", requested_symbol="123456", last=103, bid=102, ask=104, received_at=now,
        stck_bsop_date=kst.strftime("%Y%m%d"), stck_cntg_hour=kst.strftime("%H%M%S"))


def load_quote_module():
    spec = importlib.util.spec_from_file_location("verified_quotes", ROOT / "trader/kr/executable_quote.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

def launch_probe(*, missing=False, bad_scope=False):
    client, server = fixture(), fixture()
    def always_true(*args): return True
    service = SimpleNamespace(network_allowed=always_true, _connected=SimpleNamespace(is_set=always_true),
        subscribe_kr=Mock(), get_fresh_quote=Mock(side_effect=lambda *a, **k: None if missing else book(server)))
    nodes = ast.parse((ROOT / "scripts/kr_opening_observer.py").read_text()).body
    probe = next(n for n in nodes if isinstance(n, ast.FunctionDef) and n.name == "locked_preopen_transport_health")
    ns = dict(datetime=datetime, dtime=dtime, KST=client._KST, time=time,
        get_account_key=lambda **k: "practice:1:2", now_kst=lambda: datetime.now(client._KST))
    exec(compile(ast.Module(body=[probe], type_ignores=[]), "kr_opening_observer.py", "exec"), ns)
    capture = {}
    async def start(handler, **kwargs):
        capture["handler"] = handler
        return Mock()
    fake_path = Mock()
    fake_path.lstat.return_value = SimpleNamespace(st_mode=client.stat.S_IFSOCK | 0o600, st_uid=os.getuid())
    with patch.object(server, "socket_path", return_value=fake_path), patch.object(server, "_scope", return_value="scope"), patch.object(server.asyncio, "start_unix_server", new=start), patch.object(server.os,"chmod"):
        asyncio.run(server.start_owner_server(service))
    wire = []
    connection = Mock()
    session = Mock(__enter__=Mock(return_value=connection), __exit__=Mock(return_value=False))
    modules = {
        "trader.kis_wrapper": SimpleNamespace(kis_http_enabled=always_true),
        "trader.marketdata.kis_ws_price": SimpleNamespace(get_kis_ws_price_service=lambda: service),
        "trader.marketdata.kr_ws_shared": client,
        "trader.kr.executable_quote": load_quote_module(),
    }
    kr = SimpleNamespace(env="practice", _inquire_balance_page=Mock(return_value=dict(rt_cd="0",output1=[],output2=[{}])))
    with patch.dict(sys.modules, modules), patch.object(client, "socket_path", return_value=fake_path), patch.object(client, "_scope", return_value="scope"), patch.object(client.socket, "socket", return_value=session), patch.object(client, "enabled", return_value=True):
        # Construct the loop without a real KIS connection; initialize asyncio's
        # loop before the fake client socket is installed.
        socket_factory = client.socket.socket
        client.socket.socket = socket_original
        loop = asyncio.new_event_loop()
        client.socket.socket = socket_factory
        def run_handler(data):
            wire.append(json.loads(data)["cmd"])
            output = Mock(drain=AsyncMock())
            loop.run_until_complete(capture["handler"](Mock(readline=AsyncMock(return_value=data)), output))
            connection.recv.return_value = output.write.call_args.args[0] if output.write.called else b""
        connection.sendall.side_effect = run_handler
        try:
            state = ns[probe.name](kis=kr, priority={"state":"PREP_COLLECTION_ACTIVE","hot":["123456"]},
                account_scope="practice:1:9" if bad_scope else "practice:1:2",
                observed_at=datetime(2026,12,18,8,55,tzinfo=client._KST))
        finally:
            loop.close()
    return state, service.subscribe_kr.call_count, wire, kr._inquire_balance_page.call_count

import socket
socket_original = socket.socket
class ObserverEntry(unittest.TestCase):
    def test_flow(self):
        for missing, bad_scope, ws, subscriptions, wire, rest in [
            (False,False,"ALL_LOCKED_FRESH_BOOKS",0,["PEEK"],1),
            (True,False,"OWNER_REACHABLE_BOOK_WAIT",0,["PEEK"],1),
            (False,True,"UNVERIFIED",0,[],0),
        ]:
            with self.subTest(missing=missing,bad_scope=bad_scope):
                state, actual_subscriptions, actual_wire, actual_rest = launch_probe(missing=missing,bad_scope=bad_scope)
                self.assertEqual((state["ws"],actual_subscriptions,actual_wire,actual_rest),(ws,subscriptions,wire,rest))
                self.assertIs(state["order_authorization"],False)
                self.assertEqual(state["state"],"TRANSPORT_READY" if ws=="ALL_LOCKED_FRESH_BOOKS" else "DATA_WAIT")

if __name__ == "__main__":
    unittest.main()
