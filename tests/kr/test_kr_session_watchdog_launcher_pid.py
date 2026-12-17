"""The practice shell launcher gives the watchdog its actual wrapper pid."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


@pytest.mark.parametrize("session", ("am", "afternoon"))
def test_practice_watchdog_gets_live_launcher_pid(tmp_path, session):
    bash = shutil.which("bash")
    if not bash or not shutil.which("timeout"):
        pytest.skip("requires the WSL launcher utilities")
    repo = Path(__file__).resolve().parents[2]
    bindir = tmp_path / "bin"
    bindir.mkdir()
    logs = tmp_path / "logs"
    (logs / session).mkdir(parents=True)
    shim = bindir / "python"
    shim.write_text('#!/bin/bash\nexec "$TEST_PYTHON" "$TEST_FIXTURE" "$@"\n')
    shim.chmod(0o700)
    fixture = tmp_path / "fixture.py"
    fixture.write_text(
        """
import os
import sys
from scripts import kr_session_watchdog

assert sys.argv[1:3] == ["-m", "scripts.kr_session_watchdog"]
assert os.environ["NO_TRADE"] == os.environ["DISABLE_REAL_TRADING"] == "1"
for name, fd in (("NULLIM_SESSION_LOCK_FD", 8), ("NULLIM_SNAPSHOT_FD", 9)):
    assert name not in os.environ
    try:
        os.fstat(fd)
    except OSError:
        pass
    else:
        raise AssertionError(f"inherited wrapper lock fd {fd}")
args = sys.argv[3:]
expected = os.environ["EXPECTED_WRAPPER_PID"]

def inspect(**kwargs):
    assert args[args.index("--parent-pid") + 1] == expected
    assert kwargs["parent_alive"] is True
    assert kwargs["observer_required"] is False
    return {"state": "TERMINAL", "alerts": []}

kr_session_watchdog.inspect = inspect
kr_session_watchdog.main(args)
"""
    )
    launch = subprocess.run(
        [
            bash, "-c",
            'source scripts/wsl/kr-entry-timing-activation.sh; '
            'exec 8>/dev/null 9>/dev/null; export NULLIM_SESSION_LOCK_FD=8 NULLIM_SNAPSHOT_FD=9; '
            'export EXPECTED_WRAPPER_PID=$$; '
            'kr_pb1_opening_observer_start "$WATCHDOG_LOG_ROOT" 2026-12-17; wait',
        ],
        cwd=repo, text=True, capture_output=True, timeout=15, check=True,
        env={
            "PATH": f"{bindir}:{os.environ['PATH']}",
            "STRATEGY_ENV": "practice", "KIS_ENV": "practice",
            "KR_PB1_SESSION_WATCHDOG_ENABLED": "1",
            "KR_PB1_OPENING_OBSERVER_ENABLED": "0",
            "NULLIM_SESSION_PURPOSE": session, "NULLIM_RUN_ID": "fixture",
            "WATCHDOG_LOG_ROOT": str(logs), "TEST_PYTHON": sys.executable,
            "TEST_FIXTURE": str(fixture), "PYTHONPATH": str(repo),
            "PYTHONDONTWRITEBYTECODE": "1",
        },
    )
    assert "[KR][SESSION_WATCHDOG][LAUNCH]" in launch.stdout
    log = (logs / session / "fixture.watchdog.log").read_text()
    tag = "[KR][SESSION_WATCHDOG] "
    assert log.startswith(tag), log
    event = json.loads(log[len(tag):])
    assert (event["state"], event["session"], event["run_id"]) == ("TERMINAL", session, "fixture")
