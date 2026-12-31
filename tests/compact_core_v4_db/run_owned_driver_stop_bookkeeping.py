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
    if not (os.getenv("CC_V4_OWNED_STOP_REPLAY")=="1" and os.getenv("CC_V4_ISOLATED_PG")=="1" and os.getenv("GITHUB_ACTIONS")=="true"
            and os.getenv("V4_DISPOSABLE_CI_SCHEMA")=="1" and os.getenv("DRY_RUN")=="1"
            and os.getenv("KIS_ENV")=="practice" and os.getenv("LIVE_TRADING_ENABLED")=="0"
            and os.getenv("ALLOW_REAL_ORDER")=="0"):
        raise RuntimeError("explicit disposable isolated child replay required")
    prefix="test_owned_driver_stop_bookkeeping.OwnedDriverStopBookkeeping."
    if os.getenv("CC_V4_STOP_SHARED_PREDECESSOR")=="1":
        names=[prefix+"test_distinct_new_coordinator_cannot_reuse_old_started_cadence"]
    else:
        names=[prefix+"test_real_child_stop_bookkeeping_pending",
            prefix+"test_returned_sync_nonbudget_sql_failure_retains_exact_completion"]
        if os.getenv("CC_V4_OWNED_STOP_BASELINE")!="1":
            names.extend([prefix+"test_returned_sync_deferred_bookkeeping_stop_never_reopens_source",
                prefix+"test_distinct_new_coordinator_cannot_reuse_old_started_cadence"])
    suite=unittest.defaultTestLoader.loadTestsFromNames(names)
    result=unittest.TextTestRunner(verbosity=2).run(suite)
    raise SystemExit(0 if result.testsRun==len(names) and not result.skipped and result.wasSuccessful() else 1)
