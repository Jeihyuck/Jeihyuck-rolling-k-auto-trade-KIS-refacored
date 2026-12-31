"""Dedicated real-child replay. No external subprocess or network transport."""
import os
import sys
import unittest


def guard(event,args):
    if event in {"subprocess.Popen","os.system","socket.sendto"}:
        raise RuntimeError("External process/transport prohibited")
    if event in {"socket.connect","socket.connect_ex"}:
        address=args[1]
        if not (os.getenv("CC_V4_ISOLATED_PG")=="1" and isinstance(address,tuple) and address[:2]==("127.0.0.1",5432)):
            raise RuntimeError("Only dedicated local PG permitted")
    if event=="socket.getaddrinfo" and not (os.getenv("CC_V4_ISOLATED_PG")=="1" and args[0] in {"127.0.0.1","localhost"}):
        raise RuntimeError("No external DNS")


sys.addaudithook(guard)
# Spawn re-imports the parent script as __mp_main__. Install the transport
# guard in both processes but do not recursively invoke unittest.
if __name__=="__main__":
    if os.getenv("CC_V4_RECOVERY_PROCESS_REPLAY")!="1":
        raise RuntimeError("explicit dedicated child replay required")
    suite=unittest.defaultTestLoader.discover("tests/compact_core_v4_db",pattern="test_recovery_process_supervisor.py")
    result=unittest.TextTestRunner(verbosity=2).run(suite)
    raise SystemExit(0 if result.wasSuccessful() else 1)
