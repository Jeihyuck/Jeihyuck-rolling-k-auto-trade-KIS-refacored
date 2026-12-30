"""Offline acceptance for the observed TERM→new balance request regression."""
import ast
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
import unittest

from trader.kr.session_stop import (
    PB1SessionStopBeforeRead, call_pb1_buy, check_native_http_stop,
    session_drain_scope, session_drain_deadline, session_drain_sleep,
)

ROOT = Path(__file__).resolve().parents[2]
BALANCE = "/uapi/domestic-stock/v1/trading/inquire-balance"
CCLD = "/uapi/domestic-stock/v1/trading/inquire-daily-ccld"

class Clock:
    def __init__(self):
        self.t = 0.0
        self.signal = None
    def now(self): return self.t
    def stop(self): return self.signal is not None
    def receive(self): self.signal = self.t
    def sleep(self, seconds):
        self.t += seconds

def production_fn(path, function, **namespace):
    node = next(n for n in ast.walk(ast.parse((ROOT / path).read_text()))
                if isinstance(n, ast.FunctionDef) and n.name == function)
    code = ast.Module(body=[ast.ImportFrom(module="__future__", names=[ast.alias(name="annotations")], level=0), node], type_ignores=[])
    exec(compile(ast.fix_missing_locations(code), str(ROOT / path), "exec"), namespace)
    return namespace[function]

class DrainDeadlineTests(unittest.TestCase):
    def test_real_log_shape_balance_blocked_ccld_protected(self):
        clock = Clock()
        with session_drain_scope(clock.stop, lambda: clock.signal):
            check_native_http_stop(environment="practice", method="GET", path=BALANCE)
            clock.t = 100
            clock.receive()
            with self.assertRaises(PB1SessionStopBeforeRead):
                check_native_http_stop(environment="practice", method="GET", path=BALANCE)
            self.assertEqual(125, session_drain_deadline())
            check_native_http_stop(environment="practice", method="GET", path=CCLD, monotonic=clock.now)
            clock.t = 125
            with self.assertRaises(PB1SessionStopBeforeRead):
                check_native_http_stop(environment="practice", method="GET", path=CCLD, monotonic=clock.now)
            check_native_http_stop(environment="real", method="GET", path=BALANCE)
            # The separate KR_INFINITE owner retains its own strategy scope.
            with session_drain_scope(None, None):
                self.assertIsNone(session_drain_deadline())
                check_native_http_stop(environment="practice", method="GET", path=BALANCE)
        self.assertIsNone(session_drain_deadline())
        check_native_http_stop(environment="practice", method="GET", path=BALANCE)

    def test_drain_budget_composes_with_existing_tick_and_stage(self):
        clock = Clock()
        state = SimpleNamespace(deadline=600)
        remaining = production_fn("trader/kis_wrapper.py", "kr_tick_remaining_sec",
                                  _KR_TICK_DEADLINE_STATE=state, time=SimpleNamespace(monotonic=clock.now))
        with session_drain_scope(clock.stop, lambda: clock.signal):
            self.assertEqual(600, remaining())
            clock.receive()
            self.assertEqual(25, remaining())
            self.assertEqual(8, remaining(8))
            clock.t = 24
            self.assertEqual(1, remaining())
            clock.t = 25
            self.assertEqual(0, remaining())
            state.deadline = 20
            self.assertEqual(0, remaining())
        clock.t = 0
        self.assertEqual(20, remaining())

    def test_optional_wait_stops_within_one_second_and_scope_resets(self):
        clock = Clock()
        seen = []
        def sleep(seconds):
            seen.append(seconds)
            clock.sleep(seconds)
            if clock.t >= 2:
                clock.receive()
        with session_drain_scope(clock.stop, lambda: clock.signal):
            self.assertFalse(session_drain_sleep(65, monotonic=clock.now, sleep=sleep))
            self.assertEqual(2.0, clock.t)
            self.assertEqual([1.0, 1.0], seen)
            self.assertFalse(session_drain_sleep(5, monotonic=clock.now, sleep=sleep))
        self.assertTrue(session_drain_sleep(65, monotonic=clock.now, sleep=sleep))
        self.assertEqual(67, clock.t)

    def test_unscoped_original_sleep_needs_no_monotonic_clock(self):
        from contextlib import nullcontext
        import logging
        seen = []
        sleep = production_fn(
            "trader/kis_wrapper.py", "_kr_sleep_with_budget",
            time=SimpleNamespace(sleep=lambda seconds: seen.append(seconds)),
            kr_tick_remaining_sec=lambda _deadline: 10.0,
            logger=logging.getLogger("fixture"),
            measure_kr_tick_io=lambda *_args: nullcontext(),
            current_kr_tick_wait_reason=lambda: "HTTP_RETRY",
        )
        self.assertTrue(sleep(1.0))
        self.assertEqual([1.0], seen)

    def test_existing_native_ack_is_not_aborted_by_drain(self):
        clock = Clock()
        with session_drain_scope(clock.stop, lambda: clock.signal):
            def submit():
                check_native_http_stop(environment="practice", method="POST",
                    path="/uapi/domestic-stock/v1/trading/order-cash", native_boundary=True)
                clock.receive()
                return {"accepted": 1, "filled_qty": 2, "qty": 5, "remaining_qty": 3}
            self.assertEqual({"accepted": 1, "filled_qty": 2, "qty": 5, "remaining_qty": 3},
                             call_pb1_buy(clock.stop, submit))

    def test_wire_scope_and_no_new_native_attempt_after_guard(self):
        runner = (ROOT / "trader/pb1_runner.py").read_text()
        wrapper = (ROOT / "trader/kis_wrapper.py").read_text()
        self.assertIn("with _kr_sql_timing, session_drain_scope(", runner)
        self.assertIn("lambda: stop_requested.get(\"mono\")", runner)
        self.assertIn("session_drain_sleep", wrapper)
        self.assertIn("drain_deadline = session_drain_deadline()", wrapper)
        self.assertIn("native_request_id = uuid.uuid4().hex", wrapper)

if __name__ == "__main__":
    unittest.main()
