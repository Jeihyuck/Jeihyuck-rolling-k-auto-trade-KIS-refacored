"""Isolated TERM regression: pure production execution seams + fake transport.

No database credentials or real KIS network. Extract production functions for
minimal local reproducibility; full-import fake HTTP test is separate.
"""
import ast
from datetime import datetime, timedelta, timezone
import logging
import os
from pathlib import Path
import signal
from types import SimpleNamespace
from typing import Any
import unittest

from trader.kr.session_stop import (
    PB1SessionStopBeforeBuy, PB1SessionStopBeforeRead, PB1SessionStopOrderOutcomeUnknown, STOP_REASON,
    call_pb1_buy, check_native_http_stop, scan_stop_scope, stop_aware_sleep,
)
ROOT = Path(__file__).resolve().parents[2]
ORDER_PATH = "/uapi/domestic-stock/v1/trading/order-cash"
READ_PATH = "/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice"


def production_fn(path, function, **namespace):
    tree = ast.parse((ROOT / path).read_text())
    node = next(n for n in ast.walk(tree)
                if isinstance(n, ast.FunctionDef) and n.name == function)
    env = {"Any": Any, "logger": logging.getLogger("fixture"), **namespace}
    source = ast.Module(body=[ast.ImportFrom(module="__future__", names=[ast.alias(name="annotations")], level=0), node], type_ignores=[])
    exec(compile(ast.fix_missing_locations(source), str(ROOT / path), "exec"), env)
    return env[function]


class Clock:
    def __init__(self, fire=2):
        self.t = 0.0
        self.flag = False
        self.fire = fire
        self.now = datetime(2026, 12, 29, 4, 0, tzinfo=timezone.utc)

    def monotonic(self):
        return self.t

    def current(self):
        return self.now + timedelta(seconds=self.t)

    def sleep(self, sec):
        self.t += sec
        if self.t >= self.fire:
            self.flag = True

    def stopped(self):
        return self.flag


class KRCooperativeSessionStop(unittest.TestCase):
    def test_active_compute_checkpoint_stops_before_more_quotes(self):
        method = production_fn("trader/pb1_engine.py", "_kr_pre_submit_checkpoint")
        fake = SimpleNamespace(
            _kr_session_stop_pending=lambda: True,
            _kr_protection_checkpoint=lambda: self.fail("new quote after TERM"),
        )
        self.assertEqual((STOP_REASON, {}), method(fake))

    def test_submit_batch_stops_only_unstarted_and_preserves_partial(self):
        submit_batch = production_fn("trader/pb1_engine.py", "_submit_finalized_order_candidates")
        clock = Clock()
        calls = []
        def submit(c):
            calls.append(c.code)
            clock.flag = True
            # Existing actual order's result survives TERM (accepted, partial).
            return {"submit_attempted": 1, "api_submitted": 1, "accepted": 1,
                    "filled": 1, "terminal_event": "API_RESULT"}
        result = submit_batch([SimpleNamespace(code=x) for x in ("A", "B", "C")],
                              submitter=submit, stop_requested=clock.stopped)
        self.assertEqual(["A"], calls)
        self.assertEqual((1, 1, 1, 2), (result["api_submitted"], result["accepted"],
                                        result["filled"], result["skipped"]))
        self.assertEqual([STOP_REASON, STOP_REASON],
                         [r["skipped_reason"] for r in result["results"][1:]])
        # Normal scope without an owner stop callback retains original behavior.
        self.assertEqual(3, submit_batch([SimpleNamespace(code=x) for x in ("A", "B", "C")],
                                        submitter=lambda c: {"api_submitted": 1})["api_submitted"])

    def test_term_during_adapter_admission_exact_prepost_and_no_send(self):
        clock = Clock()
        posts = []
        def fake_buy():
            # Fake adapter admitted upstream, then TERM during local limiter.
            clock.flag = True
            check_native_http_stop(environment="practice", method="POST", path=ORDER_PATH)
            posts.append("buy")
        with self.assertRaises(PB1SessionStopBeforeBuy):
            call_pb1_buy(clock.stopped, fake_buy)
        self.assertEqual([], posts)
        # scope reset: a protective SELL or independent sleeve is not blocked.
        check_native_http_stop(environment="practice", method="POST", path=ORDER_PATH)

    def test_term_after_post_keeps_ambiguous_outcome_not_no_send(self):
        clock = Clock()
        posts = []
        class FakeAckLost(RuntimeError): pass
        def fake_buy():
            check_native_http_stop(environment="practice", method="POST", path=ORDER_PATH)
            check_native_http_stop(environment="practice", method="POST", path=ORDER_PATH, native_boundary=True)
            posts.append("accepted-possibly")
            clock.flag = True
            raise FakeAckLost("broker ACK unavailable")
        with self.assertRaises(FakeAckLost):
            call_pb1_buy(clock.stopped, fake_buy)
        with self.assertRaises(PB1SessionStopBeforeBuy):
            call_pb1_buy(clock.stopped, fake_buy)
        self.assertEqual(["accepted-possibly"], posts)

    def test_stop_after_possible_native_attempt_cannot_be_called_no_send(self):
        clock = Clock()
        posts = []
        def adapter_attempt():
            check_native_http_stop(environment="practice", method="POST", path=ORDER_PATH,
                                   native_boundary=True)
            posts.append("possible")
            clock.flag = True
            # Even if an adapter were to try a second call, fail closed as
            # ambiguous, never return a pretransport/no-send certificate.
            check_native_http_stop(environment="practice", method="POST", path=ORDER_PATH)
        with self.assertRaises(PB1SessionStopOrderOutcomeUnknown):
            call_pb1_buy(clock.stopped, adapter_attempt)
        self.assertEqual(["possible"], posts)

    def test_scope_isolated_scan_read_and_recovery_no_reclassification(self):
        clock = Clock()
        with scan_stop_scope(clock.stopped):
            check_native_http_stop(environment="practice", method="GET", path=READ_PATH)
            clock.flag = True
            with self.assertRaises(PB1SessionStopBeforeRead):
                check_native_http_stop(environment="practice", method="GET", path=READ_PATH)
            # real environment stays untouched
            check_native_http_stop(environment="real", method="GET", path=READ_PATH)
        # After entry lane exit, existing reconciliation/receipt GET allowed.
        check_native_http_stop(environment="practice", method="GET", path=READ_PATH)

    def test_term_during_normal_idle_or_balance_circuit_wait(self):
        clock = Clock()
        stop_aware_sleep(60, stop_requested=clock.stopped,
                         monotonic=clock.monotonic, sleep=clock.sleep)
        self.assertEqual(2.0, clock.t)
        wait = production_fn("trader/pb1_runner.py", "_wait_kr_balance_retry")
        clock = Clock()
        status = wait(delay_sec=30, session_end_dt=clock.now + timedelta(seconds=100),
                      stop_requested=clock.stopped, now=clock.current, monotonic=clock.monotonic,
                      sleep=clock.sleep, circuit_remaining=lambda: 56-clock.t)
        self.assertEqual(("sigterm", 2.0), (status, clock.t))
        clock = Clock(fire=100)
        stop_aware_sleep(15, stop_requested=None,
                         monotonic=clock.monotonic, sleep=clock.sleep)
        self.assertEqual(15, clock.t)

    def test_quote_idle_does_not_consume_more_wakes_after_term(self):
        clock = Clock()
        probes = []
        def fill():
            probes.append(clock.t)
            return None
        wait = production_fn("trader/kr/quote_wake.py", "wait_for_quote_wake",
                             probe_wait_target=None, probe_protective_targets=None)
        self.assertIsNone(wait(targets=[], state=SimpleNamespace(select_targets=lambda *a, **k: []),
                               seconds=60, session_end=clock.now + timedelta(seconds=100),
                               now=clock.current, monotonic=clock.monotonic,
                               sleep=clock.sleep, fill_probe=fill, stop_requested=clock.stopped))
        self.assertEqual([0.0, 1.0], probes)
        self.assertEqual(2.0, clock.t)

    def test_deliver_real_term_to_local_fake_idle_process(self):
        # Real signal, no OS subprocess/WSL/broker. The receiving handler
        # only flips a local flag; normal control unwinds safely.
        previous = signal.getsignal(signal.SIGTERM)
        flag = {"stop": False}
        clock = Clock()
        try:
            signal.signal(signal.SIGTERM, lambda *_: flag.update(stop=True))
            def sleep(sec):
                clock.t += sec
                os.kill(os.getpid(), signal.SIGTERM)
            stop_aware_sleep(60, stop_requested=lambda: flag["stop"],
                             monotonic=clock.monotonic, sleep=sleep)
            self.assertEqual(1.0, clock.t)
        finally:
            signal.signal(signal.SIGTERM, previous)

    def test_native_and_entry_integration_wiring(self):
        runner = (ROOT / "trader/pb1_runner.py").read_text()
        engine = (ROOT / "trader/pb1_engine.py").read_text()
        wrapper = (ROOT / "trader/kis_wrapper.py").read_text()
        self.assertIn("kr_session_stop_requested=_kr_stop_callback", runner)
        self.assertIn("engine_runner._kr_session_stop_requested = kr_session_stop_requested", runner)
        self.assertIn("stop_requested=getattr(self, \"_kr_session_stop_requested\", None)", engine)
        # Check native guard after limiter wait and before genuine attempt audit.
        req = wrapper[wrapper.index("    def _safe_request("):wrapper.index("    @classmethod\n    def _resolve_cache_path")]
        pos = req.rindex("check_native_http_stop(")
        self.assertLess(req.index("kis_shared_http_budget.acquire("), pos)
        self.assertLess(pos, req.index("native_request_id = uuid.uuid4().hex"))
        self.assertLess(pos, req.index("self.session.request("))
        # Safety and budget boundaries remain existing and separate.
        self.assertIn("is_kr_order_submit_outcome_ambiguous(submit_exc)", engine)
        self.assertIn('release_execution_claim_before_submit_for_order(', engine)
        self.assertIn("set_kr_tick_deadline(tick_deadline_monotonic)", runner)


if __name__ == "__main__":
    unittest.main()
