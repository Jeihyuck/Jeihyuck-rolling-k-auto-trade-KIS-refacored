"""Exact candidate wrapper through the isolated process watchdog."""
import ast
from hashlib import sha256
from multiprocessing import get_context
import os
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch
from trader.us.execution import late_span_buffer as buffer
from trader.us.runner import tick_process

def probe(*, tick_cancellation_event):
    path = Path(buffer.__file__).with_name("order_router.py")
    fn, = (n for n in ast.parse(path.read_text()).body
           if isinstance(n, ast.FunctionDef) and n.name == "_observe_late_tp_step")
    ns = {"os": os}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), str(path), "exec"), ns)
    observe = ns[fn.name]
    order = {"submit_attempt_id": "fixture-only"}
    def denied():
        raise ValueError("fixture stale")
    assert observe(order, "INITIAL_QUOTE_GET", lambda: "old") == "old"
    try:
        observe(order, "CREATED_AUTHORITY", denied)
    except ValueError as error:
        assert str(error) == "fixture stale"
    else:
        raise AssertionError("authority rejection swallowed")
    assert observe(order, "CREATED_REFRESH_GET", lambda: "new") == "new"
    assert observe(order, "CREATED_AUTHORITY", lambda: True) is True
    return {"status": "FIXTURE"}

class IntegratedEarly(TestCase):
    def run_child(self, env, switch):
        with patch.dict(os.environ, {"KIS_ENV":env, "US_TP_LATE_SPANS":switch}, clear=True):
            return tick_process.run_tick_in_process(
                probe, kwargs={}, timeout_sec=4, terminate_grace_sec=.25,
                mp_context=get_context("fork")).result

    def test_early_stages_and_same_ref_reach_parent_in_order(self):
        ref = sha256(b"us-tp-expiry:fixture-only").hexdigest()[:24]
        with self.assertLogs(tick_process.logger, "INFO") as logs:
            self.assertEqual(self.run_child("practice","1"), {"status":"FIXTURE"})
        rows = [line for line in logs.output if "[US_TP_LATE_SPAN]" in line]
        self.assertEqual([line.split("phase=")[1].split(" elapsed_ns=")[0] for line in rows],
            ["INITIAL_QUOTE_GET outcome=RETURN", "CREATED_AUTHORITY outcome=ERROR",
             "CREATED_REFRESH_GET outcome=RETURN", "CREATED_AUTHORITY outcome=RETURN"])
        self.assertTrue(all(ref in line and "fixture-only" not in line for line in rows))

    def test_disabled_and_nonpractice_leave_result_without_samples(self):
        for env, switch in (("practice","0"), ("prod","1"), ("","1")):
            with self.subTest(env=env,switch=switch):
                with self.assertNoLogs(tick_process.logger,"INFO"):
                    self.assertEqual(self.run_child(env,switch), {"status":"FIXTURE"})
