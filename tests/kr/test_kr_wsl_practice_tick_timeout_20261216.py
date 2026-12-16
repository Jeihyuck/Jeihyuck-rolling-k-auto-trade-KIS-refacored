"""Exercise actual WSL wrappers in a fake repo with no Python or network child."""
import os
from pathlib import Path
import shutil
import subprocess
import textwrap

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("session,whole", [("am", "15000"), ("afternoon", "9000")])
@pytest.mark.parametrize("strategy, kis, override, expected", [
    ("practice", "practice", "", "600"),
    ("practice", "practice", "360", "360"),
    ("real", "practice", "", "360"),
    ("practice", "real", "", "360"),
])
def test_practice_wsl_budget_inherited_by_session_child(
    tmp_path, session, whole, strategy, kis, override, expected,
):
    repo=tmp_path / "repo"
    scripts=repo / "scripts" / "wsl"
    scripts.mkdir(parents=True)
    binary=tmp_path/"bin"
    binary.mkdir()
    script=f"run-kr-{session}.sh"
    source=ROOT/"scripts"/"wsl"/script
    shutil.copyfile(source,scripts/script)
    def write(path, contents):
        path.write_text(textwrap.dedent(contents).lstrip())
        path.chmod(0o755)
    write(scripts/"init-session-log.sh", """
        nullim_init_session_log() {
          export NULLIM_TRADE_DATE=2026-12-16 NULLIM_SESSION_LOG="$FIXTURE_ROOT/fake-session.log"
          : > "$NULLIM_SESSION_LOG"
        }
        nullim_require_trading_day() { return 0; }
    """)
    write(scripts/"nullim-repo-root.sh", """
        nullim_resolve_repo_root() { NULLIM_RESOLVED_REPO_ROOT="$FIXTURE_ROOT"; }
        nullim_reassert_repo_root() { nullim_resolve_repo_root; }
    """)
    write(scripts/"deploy-preflight.sh","deploy_preflight() { return 0; }")
    write(scripts/"kr-session-lock.sh",":")
    write(scripts/"kr-entry-timing-activation.sh", """
        kr_pb1_entry_timing_defaults() { return 0; }
        kr_pb1_opening_observer_start() { return 0; }
    """)
    write(binary/"python","#!/bin/bash\nexit 96\n")
    write(binary/"timeout", """
        #!/bin/bash
        set -eu
        [[ "$#" == 10 && "$1" == --verbose && "$2" == --kill-after=30s ]]
        [[ "$4" == python && "$5" == -m && "$6" == trader.kr.runner.trade_session_runner ]]
        [[ "$7" == --session && "$9" == --env ]]
        printf '%s %s %s %s %s %s\n' \
          "$PB1_TICK_HARD_TIMEOUT_SEC" "$PB1_SESSION_EXIT_GRACE_SEC" "$PB1_MIN_TICK_BUDGET_SEC" "$3" "$8" "${10}" \
          > "$FIXTURE_ROOT/child-proof"
    """)
    if override:
        (repo/".env").write_text(f"PB1_TICK_HARD_TIMEOUT_SEC={override}\n")
    proc=subprocess.run(
        ["/bin/bash",str(scripts/script)],cwd=repo,capture_output=True,text=True,
        env={"PATH":str(binary)+":/usr/bin:/bin","HOME":str(tmp_path),"FIXTURE_ROOT":str(repo),
             "LOCK_DELEGATED":"1","KR_CONTRACT_AUDIT_AM_SUMMARY":"0",
             "KIS_ENV":kis,"STRATEGY_ENV":strategy},timeout=5,
    )
    assert proc.returncode==0,(proc.stdout,proc.stderr,(repo/"fake-session.log").read_text())
    assert (repo/"child-proof").read_text().split()==[expected,"15","380",whole,session,strategy]
