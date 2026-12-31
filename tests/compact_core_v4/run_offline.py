"""Run all Compact-Core contract tests with actual external I/O denied."""
import sys
import unittest


def deny_transport(event, args):
    if event in {"socket.connect", "socket.connect_ex", "socket.getaddrinfo", "socket.sendto", "subprocess.Popen", "os.system"}:
        raise RuntimeError("External transport/process prohibited in Compact-Core offline tests")


sys.addaudithook(deny_transport)
suite = unittest.defaultTestLoader.discover("tests/compact_core_v4")
result = unittest.TextTestRunner(verbosity=2).run(suite)
raise SystemExit(0 if result.wasSuccessful() else 1)
