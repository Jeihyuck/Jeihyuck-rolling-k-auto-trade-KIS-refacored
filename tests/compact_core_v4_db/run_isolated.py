"""Only dedicated loopback PG test service permitted; no external transport."""
import os
import sys
import unittest


def guard(event, args):
    if event in {"subprocess.Popen", "os.system", "socket.sendto"}:
        raise RuntimeError("External process/transport prohibited")
    if event in {"socket.connect", "socket.connect_ex"}:
        address = args[1]
        if not (os.getenv("CC_V4_ISOLATED_PG") == "1" and isinstance(address, tuple) and address[:2] == ("127.0.0.1",5432)):
            raise RuntimeError("Only dedicated local PG permitted")
    if event == "socket.getaddrinfo" and not (os.getenv("CC_V4_ISOLATED_PG") == "1" and args[0] in {"127.0.0.1","localhost"}):
        raise RuntimeError("No external DNS")


sys.addaudithook(guard)
# The dedicated benchmark reuses this exact network/process guard; normal
# SQLite/PostgreSQL CI always discovers the entire suite.
benchmarks=[pattern for flag,pattern in (
    ("CC_V4_SELL_GUARD_REPLAY","test_native_sell_guard_projection.py"),
    ("CC_V4_KR_RECEIPT_REPLAY","test_kr_receipt_projection.py"),
    ("CC_V4_US_RECEIVE_REPLAY","test_us_exact_receive_projection.py"),
    ("CC_V4_US_HOLD_REPLAY","test_us_pb1_hold_balance_proof.py"),
    ("CC_V4_US_COVERAGE_REPLAY","test_us_prepared_protection_gate.py"),
    ("CC_V4_US_BUY_QUOTE_REPLAY","test_us_prepared_buy_quote.py"),
    ("CC_V4_US_BUY_RETIRE_REPLAY","test_us_prepared_buy_retirement.py"),
    ("CC_V4_READY_HOLD_REPLAY","test_us_pb1_ready_hold_batch.py"),
    ("CC_V4_US_STALE_ENTRY_REPLAY","test_us_stale_entry_retirement.py")) if os.getenv(flag)=="1"]
if len(benchmarks)>1:raise ValueError("single isolated benchmark required")
pattern=benchmarks[0] if benchmarks else "test*.py"
suite=unittest.defaultTestLoader.discover("tests/compact_core_v4_db",pattern=pattern)
result=unittest.TextTestRunner(verbosity=2).run(suite)
raise SystemExit(0 if result.wasSuccessful() else 1)
