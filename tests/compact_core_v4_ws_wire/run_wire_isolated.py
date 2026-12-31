"""Only the exact isolated WebSocket fixture port, no broker or production I/O."""
from pathlib import Path
import sys
import unittest


def guard(event,args):
    if event in {"subprocess.Popen","os.system","socket.sendto"}:
        raise RuntimeError("External process/transport prohibited")
    if event in {"socket.connect","socket.connect_ex","socket.bind"}:
        address=args[1]
        if not (isinstance(address,tuple) and address[:2]==("127.0.0.1",19453)):
            raise RuntimeError("Only exact dedicated loopback WS fixture permitted")
    if event=="socket.getaddrinfo" and args[0]!="127.0.0.1":
        raise RuntimeError("No external DNS")


sys.addaudithook(guard)
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"compact_core_v4_db"))
suite=unittest.defaultTestLoader.discover("tests/compact_core_v4_ws_wire",pattern="test_*.py")
result=unittest.TextTestRunner(verbosity=2).run(suite)
raise SystemExit(0 if result.wasSuccessful() else 1)
