"""Run the PREP wrapper post-check without running a PREP or touching its DB."""
import json
import os
import shlex
from pathlib import Path
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "scripts/wsl/run-us-prep.sh"


@pytest.mark.parametrize(
    "prep_rc,post_rc,status,reason",
    [
        (0, 20, "FAILED", "PREP_CONTRACT_NOT_EFFECTIVE"),
        (0, 21, "FAILED", "PREP_MARKER_CLEANUP_FAILED"),
        (0, 22, "OK_WITH_WARNINGS", "PREP_VERIFIED_ENTRY_BLOCKED"),
        (0, 1, "FAILED", "PREP_POST_CHECK_UNAVAILABLE"),
        (0, 0, "OK", "SESSION_END"),
        (7, 0, "FAILED", "EXIT_CODE_7"),
        (124, 0, "TIMEOUT", "SESSION_TIMEOUT"),
    ],
)
def test_prep_wrapper_post_check(tmp_path, prep_rc, post_rc, status, reason):
    assert _run_manifest(tmp_path, prep_rc, post_rc) == (prep_rc, prep_rc, status, reason)


def test_missing_prep_artifact_is_not_reported_as_success(tmp_path):
    # Run the actual post-check against an empty temporary artifact root.
    assert _run_manifest(tmp_path, 0, None) == (0, 0, "FAILED", "PREP_CONTRACT_NOT_EFFECTIVE")
    assert "'reason': 'artifact_contract_invalid'" in (tmp_path / "prep.log").read_text()


def _run_manifest(tmp_path, prep_rc, post_rc):
    if post_rc is None:
        # Its default project root is computed from the module path, not cwd.
        artifact_root = tmp_path / "artifacts"
        artifact_root.mkdir()
        bootstrap = (
            "import sys; from pathlib import Path; "
            "from trader.us import runtime_paths; "
            "runtime_paths._PROJECT_ROOT = Path(sys.argv.pop(1)); "
            "sys.argv[0] = '-'; "
            "exec(compile(sys.stdin.read(), '<prep-post-check>', 'exec'))"
        )
        launcher = tmp_path / "native-python"
        launcher.write_text(
            "#!/bin/bash\nexec "
            + shlex.join([sys.executable, "-c", bootstrap, str(artifact_root)])
            + ' "${@:2}"\n'
        )
        launcher.chmod(0o700)
        python_bin = str(launcher)
    else:
        standin = tmp_path / "fixture-python"
        standin.write_text('#!/bin/bash\ncat >/dev/null\nexit "$TEST_RETURN"\n')
        standin.chmod(0o700)
        python_bin = str(standin)
    manifest = tmp_path / "run.json"
    manifest.write_text(json.dumps({"sessions": {"prep": {"attempts": [{"run_id": "fixture"}]}}}))
    log_file = tmp_path / "prep.log"
    env = {
        "PATH": os.environ["PATH"],
        "HOME": str(tmp_path),
        "TZ": "UTC",
        "PYTHONPATH": os.pathsep.join(filter(None, (str(ROOT), os.environ.get("PYTHONPATH")))),
        "US_OFFLINE": "1",
        "TEST_RETURN": str(post_rc),
        "NULLIM_SESSION_MANIFEST": str(manifest),
        "NULLIM_RUN_ID": "fixture",
        "NULLIM_TRADE_DATE": "2026-12-17",
        "PYTHON_BIN": python_bin,
        "LOG_FILE": str(log_file),
    }
    src = SOURCE.read_text()
    body = src[src.index("# A preflight may have"):src.index("# No order-capable code")]
    out = subprocess.run(
        [
            "bash", "-c",
            'source "$1"\nprep_rc=$2\n' + body + '\nnullim_finish_session_log "$prep_rc"\nexit "$prep_rc"',
            "fixture", str(ROOT / "scripts/wsl/init-session-log.sh"), str(prep_rc),
        ],
        cwd=tmp_path, env=env, check=False, capture_output=True, timeout=10,
    )
    session = json.loads(manifest.read_text())["sessions"]["prep"]
    attempt = session["attempts"][0]
    assert session["effective_status"] == attempt["status"]
    return out.returncode, attempt["exit_code"], attempt["status"], attempt["reason"]
