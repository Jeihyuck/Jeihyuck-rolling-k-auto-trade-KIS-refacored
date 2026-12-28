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
