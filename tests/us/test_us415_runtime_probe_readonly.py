"""P0: WSL acceptance must fail closed before importing broker or DB readers."""
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PROBE = ROOT / "scripts/us415_wsl_readonly_acceptance.py"


def _check(sha):
    proc = subprocess.run(
        [sys.executable, str(PROBE), "--trade-date", "2026-12-01",
         "--expected-sha", sha], cwd=ROOT, text=True, capture_output=True,
        timeout=10)
    return proc.returncode, json.loads(proc.stdout)


def test_invalid_sha_rejected_without_any_broker_or_db_call():
    code, result = _check("invalid")
    assert code == 2
    assert result["status"] == "BLOCKED_RUNTIME_PROBE_ERROR"
    assert result["broker_order_submitted_by_probe"] is False


def test_valid_format_but_unpinned_revision_rejected_without_network():
    code, result = _check("0" * 40)
    assert code == 2
    assert result["status"] == "BLOCKED_SHA_MISMATCH"
    assert result["actual_kis_order_ack_certified"] is False
    assert result["actual_kis_fill_certified"] is False
