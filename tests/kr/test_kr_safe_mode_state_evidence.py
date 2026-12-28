"""Offline diagnostics for persisted KIS Safe Mode; policy and TTL unchanged."""
import ast
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch


def methods_from_source(source, *, now, logger):
    """Compile the actual production methods, no KIS client or DB init."""
    module = ast.parse(source)
    candidates = [
        node for node in ast.walk(module)
        if isinstance(node, ast.FunctionDef) and node.name in {
            "_load_safe_mode_state", "_set_safe_mode"
        }
    ]
    assert len(candidates) == 2
    namespace = {
        "datetime": datetime, "os": os, "json": json, "logger": logger,
        "now_kst": lambda: now,
        "pytz": SimpleNamespace(timezone=lambda _: timezone(timedelta(hours=9))),
    }
    exec(compile(ast.Module(body=candidates, type_ignores=[]), "<safe_mode_methods>", "exec"), namespace)
    return namespace


class SafeModeStateEvidence(TestCase):
    def setUp(self):
        self.now = datetime(2026, 1, 1, 13, 0, tzinfo=timezone(timedelta(hours=9)))
        self.marker = None
        self.path = SimpleNamespace(
            exists=lambda: self.marker is not None,
            read_text=lambda **kw: self.marker,
            write_text=lambda payload, **kw: setattr(self, "marker", payload),
        )
        self.api = SimpleNamespace(safe_mode=False, _safe_mode_path=lambda: self.path)
        self.logger = logging.getLogger("test.kis.safe_mode.log")
        source = (Path(__file__).resolve().parents[2] / "trader" / "kis_wrapper.py").read_text()
        self.methods = methods_from_source(source, now=self.now, logger=self.logger)
        self.env = patch.dict(os.environ, {"KIS_SAFE_MODE_TTL_SEC": "300"})
        self.env.start()
        self.addCleanup(self.env.stop)

    def load_marker(self, age):
        self.marker = json.dumps({
            "ts": (self.now - timedelta(seconds=age)).isoformat(),
            "reason": "psbl_order_temp_error", "err": "private_payload_must_not_log",
        })
        self.api.safe_mode = False
        with self.assertLogs(self.logger, level="INFO") as capture:
            self.methods["_load_safe_mode_state"](self.api)
        result = "\n".join(capture.output)
        self.assertNotIn("private_payload_must_not_log", result)
        self.assertIn("marker_reason=PSBL_ORDER_TEMP_ERROR", result)
        self.assertIn("broker_readiness=UNVERIFIED", result)
        return result

    def test_restore_expire_and_future_marker_keep_existing_policy(self):
        for age in (0, 300, -5):
            self.assertIn("active=1 outcome=MARKER_RESTORED", self.load_marker(age))
            self.assertTrue(self.api.safe_mode)
        self.assertIn("active=0 outcome=MARKER_EXPIRED", self.load_marker(301))
        self.assertFalse(self.api.safe_mode)
        # Report marker expiry without claiming the broker circuit or position
        # is clear. Existing markers are not deleted or altered by load.
        self.assertEqual(json.loads(self.marker)["reason"], "psbl_order_temp_error")

    def test_entry_and_renewal_do_not_log_raw_error_payload(self):
        with self.assertLogs(self.logger, level="INFO") as capture:
            for _ in range(2):
                self.methods["_set_safe_mode"](
                    self.api, reason="psbl_order_temp_error",
                    err=RuntimeError("private_payload_must_not_log"),
                )
        result = "\n".join(capture.output)
        self.assertIn("active=1 outcome=ENTERED", result)
        self.assertIn("active=1 outcome=RENEWED", result)
        self.assertNotIn("private_payload_must_not_log", result)
        self.assertTrue(self.api.safe_mode)
        self.assertEqual(json.loads(self.marker)["reason"], "psbl_order_temp_error")

    def test_absent_or_incomplete_marker_has_explicit_non_readiness(self):
        for marker, reason in ((None, "NO_MARKER"), ("{}", "TIMESTAMP_MISSING"), ("not-json", "LOAD_FAILED")):
            self.marker = marker
            with self.assertLogs(self.logger, level="INFO") as capture:
                self.methods["_load_safe_mode_state"](self.api)
            self.assertIn("active=0 outcome=" + reason, "\n".join(capture.output))
            self.assertFalse(self.api.safe_mode)
            self.assertIn("broker_readiness=UNVERIFIED", "\n".join(capture.output))
            self.assertEqual(self.marker, marker)
