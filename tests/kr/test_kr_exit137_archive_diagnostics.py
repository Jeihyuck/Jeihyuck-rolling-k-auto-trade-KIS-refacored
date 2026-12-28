"""Exit-137 diagnostics are evidence only; no orders or OS-side changes."""
from pathlib import Path
import os
import subprocess

from scripts.kr_session_watchdog import sample_process_tree

ROOT = Path(__file__).resolve().parents[2]


def _fake_proc(root, pid, ppid, children="", rss=123, hwm=456):
    p=root/str(pid)
    (p/"task"/str(pid)).mkdir(parents=True)
    (p/"status").write_text(
        f"Name:\tfixture\nPPid:\t{ppid}\nState:\tS\nVmRSS:\t{rss} kB\n"
        f"VmHWM:\t{hwm} kB\nSigPnd:\t00000000\nShdPnd:\t00000000\n")
    (p/"task"/str(pid)/"children").write_text(children)
    (p/"cmdline").write_text("secret-argument")


def test_resource_snapshot_only_current_descendants_and_peak(tmp_path):
    _fake_proc(tmp_path, 2, 1, "3 4 5")
    _fake_proc(tmp_path, 3, 2, "6", rss=100, hwm=999)
    _fake_proc(tmp_path, 4, 99)  # Reparented child must not be attributed.
    _fake_proc(tmp_path, 6, 3)
    result=sample_process_tree(2, proc_root=tmp_path)
    assert {p["pid"] for p in result["processes"]} == {2,3,6}
    assert next(p for p in result["processes"] if p["pid"]==3)["peak_rss_kb"] == 999
    assert result["sample_complete"] is False
    assert result["kill_cause"] == "UNVERIFIED"
    assert "secret-argument" not in str(result)
    bounded=sample_process_tree(2, proc_root=tmp_path,max_processes=1)
    assert len(bounded["processes"]) == 1 and not bounded["sample_complete"]


def test_collector_keeps_partial_evidence_when_windows_times_out(tmp_path):
    # Intercept every diagnostic subprocess; CI never queries the host
    # kernel or scheduler and never runs PowerShell.
    bin_path=tmp_path/"bin"
    bin_path.mkdir()
    timeout=bin_path/"timeout"
    timeout.write_text("""#!/bin/bash
shift 2
case "$1" in
  powershell.exe) echo "fixture history timeout" >&2; exit 124;;
  journalctl) echo "fixture kernel oom-kill line"; exit 0;;
  dmesg) echo "fixture permission denied" >&2; exit 1;;
  *) echo "fixture diagnostic $1"; exit 0;;
esac
""")
    timeout.chmod(0o755)
    for name in ("journalctl","dmesg","powershell.exe"):
        f=bin_path/name
        f.write_text("#!/bin/bash\nexit 99\n"); f.chmod(0o755)
    result=subprocess.run(["bash",str(ROOT/"scripts/wsl/collect-kr-exit137-evidence.sh"),str(tmp_path/"out")],
        env={**os.environ,"PATH":str(bin_path)+":"+os.environ["PATH"]},
        capture_output=True,text=True,timeout=12)
    assert result.returncode == 1, result.stdout+result.stderr
    evidence=(tmp_path/"out/evidence.txt").read_text()
    assert "fixture kernel oom-kill line" in evidence
    assert "fixture permission denied" in evidence
    assert "Windows task history unavailable or timed out" in evidence
    assert "Do not declare any one cause" in evidence
    assert "partial=1" in result.stdout


def test_kr_exit137_returned_child_keeps_pending_sell_claim_across_restart(tmp_path):
    """The liveness finalizer must not turn a possibly sent SELL into retry authority."""
    from datetime import date, datetime, timezone, timedelta
    import sqlalchemy as sa
    from trader.db.schema import schema_for_engine
    from trader.execution_claims import DurableExecutionClaimRepo
    from trader.execution_state import SemanticActionIdentity
    from scripts.kr_20261109_am_child_run_finalizer import close_returned_child_runs

    db_url = "sqlite:///" + str(tmp_path/"restart.sqlite")
    db = sa.create_engine(db_url)
    schema = schema_for_engine(db)
    schema.metadata.create_all(db)
    started = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    with db.begin() as conn:
        conn.execute(schema.runs.insert().values(run_id="fixture-run",env="practice",
            strategy="pb1_pullback_close",run_window="morning",phase="entry",
            status="STARTED",started_at=started+timedelta(seconds=1),finished_at=None))
    identity = SemanticActionIdentity(env="practice",account_id="fixture-account",
        market="KR",trading_epoch_id="fixture-epoch",strategy_owner="PB1",
        lifecycle_id="fixture-cycle",action="SELL:TP1:KR_US_TP1",trade_date=date(2026,12,1))
    claims = DurableExecutionClaimRepo(db,schema.execution_claims)
    assert claims.acquire(identity,attempt_id="before-killed",requested_qty=3).acquired
    # Model a boundary crash after submitting, before an ACK or fill is known.
    sends=["before-killed"]
    claims.record_observation(identity, attempt_id="before-killed",state="UNRESOLVED",
        cumulative_filled_qty=None,authoritative=False)
    report = close_returned_child_runs(db,env="practice",
        start_epoch=int(started.timestamp()),end_epoch=int(started.timestamp())+200,
        child_rc=137,exclusive_wrapper_lock=True,child_returned=True)
    assert report["updated_count"]==1 and report["broker_orders_touched"]==0
    db.dispose()

    # New connection is independent of the dead worker; unresolved claims
    # survive liveness terminalization and demand original broker proof.
    db=sa.create_engine(db_url)
    schema=schema_for_engine(db)
    claims=DurableExecutionClaimRepo(db,schema.execution_claims)
    same=claims.acquire(identity,attempt_id="repeat",requested_qty=3,fresh_validation=True)
    if same.acquired: sends.append("repeat")
    overlap=SemanticActionIdentity(env=identity.env,account_id=identity.account_id,
        market=identity.market,trading_epoch_id=identity.trading_epoch_id,
        strategy_owner=identity.strategy_owner,lifecycle_id=identity.lifecycle_id,
        action="SELL:HARD_STOP:FULL_EXIT",trade_date=identity.trade_date)
    emergency=claims.acquire(overlap,attempt_id="overlap",requested_qty=3,fresh_validation=True)
    if emergency.acquired: sends.append("overlap")
    assert not same.acquired and not emergency.acquired
    assert sends==["before-killed"]
    assert claims.health(market="KR")["unresolved_execution_actions"]==1
    db.dispose()
