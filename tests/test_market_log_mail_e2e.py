import json
import os
import shutil
import subprocess
import tarfile
from pathlib import Path

ROOT = Path(__file__).parents[1]
DATE = "2099-01-02"


def fixture_repo(tmp_path: Path, market: str, *, smtp_mode: str = "dry", trade_date: str = DATE) -> Path:
    root = tmp_path / "repo"
    (root / "scripts/wsl").mkdir(parents=True)
    (root / "scripts/notify").mkdir(parents=True)
    for name in ("send-market-log-mail.sh", f"send-{market}-log-mail.sh", "kr_mail_execution_evidence.py"):
        shutil.copy2(ROOT / "scripts/wsl" / name, root / "scripts/wsl" / name)
    shutil.copy2(ROOT / "scripts/notify/send_mail_attachment.py", root / "scripts/notify/send_mail_attachment.py")
    shutil.copy2(ROOT / "scripts/wsl/check-nullim-trading-day.py", root / "scripts/wsl/check-nullim-trading-day.py")
    shutil.copy2(ROOT / "scripts/wsl/resolve-nullim-python.sh", root / "scripts/wsl/resolve-nullim-python.sh")
    shutil.copy2(ROOT / "scripts/wsl/redact-log-archive.py", root / "scripts/wsl/redact-log-archive.py")
    (root / "trader").mkdir()
    shutil.copy2(ROOT / "trader/__init__.py", root / "trader/__init__.py")
    shutil.copy2(ROOT / "trader/time_utils.py", root / "trader/time_utils.py")
    (root / "config").mkdir()
    shutil.copy2(ROOT / "config/krx_holidays.json", root / "config/krx_holidays.json")
    purposes = ("prep", "am", "afternoon", "close") if market == "kr" else (
        "prep", "prep-recovery", "am-preflight", "am", "afternoon", "close"
    )
    log_root = root / "runtime/logs" / market / trade_date
    for purpose in purposes:
        p = log_root / purpose
        p.mkdir(parents=True)
        (p / "attempt-1.log").write_text(f"purpose={purpose} APP_SECRET=do-not-leak\n")
        (p / "attempt-2.log").write_text(f"purpose={purpose} retry=yes\n")
    (log_root / "session-manifest.json").write_text(json.dumps({"market": market.upper(), "sessions": {}}))
    if market == "kr":
        paths = (f"reports/kr_prep/{trade_date}", f"runtime/kr/watchlist/{trade_date}", f"runtime/kr/session/{trade_date}", f"bot_state/trader_ledger/final30/practice/{trade_date}")
    else:
        paths = (f"reports/us_daily/{trade_date}", f"reports/us_prep/{trade_date}", f"runtime/us/session_state/{trade_date}", f"runtime/us/watchlist/{trade_date}")
        health = root / f"reports/us_schedule_health/{trade_date}.json"; health.parent.mkdir(parents=True); health.write_text("{}")
    for item in paths:
        p=root/item; p.mkdir(parents=True); (p/"evidence.json").write_text('{"ok":true}')
    if market == "kr":
        (root/f"bot_state/trader_ledger/final30/practice/{trade_date}/final30_scored.json").write_text('{"rows": []}')
        (root/f"runtime/kr/watchlist/{trade_date}/prep_contract.json").write_text(
            json.dumps({"trade_date": trade_date, "contract_ok": True,
                        "trade_can_proceed": 1, "final30_rows": 30})
        )
        (root/f"reports/kr_prep/{trade_date}/kr_prep_summary.json").write_text(
            json.dumps({"status": "OK", "reason": "KR_PREP_DONE", "final30_rows": 30})
        )
    counter=root/"smtp-count"
    if smtp_mode != "dry":
        wrapper=root/"scripts/wsl/with-venv.sh"
        wrapper.write_text(f'''#!/usr/bin/env bash
count=0; [[ -f "{counter}" ]] && count=$(cat "{counter}"); count=$((count+1)); echo "$count" > "{counter}"
if [[ "{smtp_mode}" == retry && "$count" -lt 3 ]]; then echo transient >&2; exit 1; fi
echo '[MAIL][MESSAGE_ID] fixture-message'; exit 0
''')
        wrapper.chmod(0o755)
    return root


def run_mail(root: Path, market: str, *, dry=True, trade_date: str = DATE):
    archive=root/f"nullim-test-{market}-logs.tar.gz"
    env={**os.environ,"NULLIM_KST_RUN_DATE":trade_date,"US_TRADE_DATE":trade_date,"NULLIM_LOG_MAIL_OUT":str(archive),"NULLIM_KEEP_MAIL_ARCHIVE":"1","MAIL_TO":"ops@example.test","NULLIM_TRADING_DAY_OVERRIDE":"open","NULLIM_PYTHON_BIN":os.sys.executable,"NULLIM_SMTP_RETRY_SLEEP_1":"0","NULLIM_SMTP_RETRY_SLEEP_2":"0"}
    if dry: env["NULLIM_MAIL_DRY_RUN"]="1"
    result=subprocess.run(["bash",str(root/f"scripts/wsl/send-{market}-log-mail.sh")],cwd=root,env=env,text=True,capture_output=True)
    return result,archive


def members(archive):
    with tarfile.open(archive,"r:gz") as tf: return tf.getnames(), tf.extractfile("./NULLIM_LOG_ARCHIVE_MANIFEST.json").read(), tf



def test_kr_mail_execution_classifier_unavailable_does_not_suppress_delivery(tmp_path):
    root = fixture_repo(tmp_path, "kr", smtp_mode="success")
    (root / "scripts/wsl/kr_mail_execution_evidence.py").unlink()
    result, archive = run_mail(root, "kr", dry=False)
    assert result.returncode == 0, result.stdout + result.stderr
    marker = json.loads((root / f"runtime/health/kr-mail-{DATE}.json").read_text())
    assert marker["mail_sent"] is True
    assert marker["daily_execution_status"] == "UNKNOWN"
    with tarfile.open(archive, "r:gz") as tf:
        evidence = json.load(tf.extractfile("./mail_evidence_report.json"))
        assert evidence["daily_execution_status"] == "UNKNOWN"
        assert evidence["execution_summary"] == "KR_EXECUTION_CLASSIFIER_UNAVAILABLE"


def test_kr_end_to_end_uses_canonical_paths_and_dry_run_isolated(tmp_path):
    root=fixture_repo(tmp_path,"kr")
    result,archive=run_mail(root,"kr")
    assert result.returncode == 0, result.stderr+result.stdout
    assert "kr-logs" in archive.name and "all-logs" not in archive.name
    with tarfile.open(archive,"r:gz") as tf:
        names=tf.getnames(); manifest=json.load(tf.extractfile("./NULLIM_LOG_ARCHIVE_MANIFEST.json"))
        assert manifest["required_missing_count"] == 0
        assert sum(name.endswith(".log") for name in names) == 8
        assert any("reports/kr_prep" in name for name in names)
        assert any(f"bot_state/trader_ledger/final30/practice/{DATE}" in name for name in names)
        assert not any("bot_state/trader_ledger/final30/practice/2098-12-31" in name for name in names)
        assert not any("reports/kr/" in name or "runtime/trader_ledger" in name for name in names)
        assert b"do-not-leak" not in b"".join(tf.extractfile(n).read() for n in names if n.endswith(".log"))
    assert not (root/f"runtime/health/kr-mail-{DATE}.json").exists()
    dry=json.loads((root/f"runtime/health/kr-mail-dry-run-{DATE}.json").read_text())
    assert dry["status"] == "DRY_RUN" and dry["mail_sent"] is False


def test_kr_mail_accepts_previous_business_day_final30(tmp_path):
    root=fixture_repo(tmp_path,"kr")
    shutil.rmtree(root/f"bot_state/trader_ledger/final30/practice/{DATE}")
    previous=root/"bot_state/trader_ledger/final30/practice/2099-01-01"
    previous.mkdir(parents=True)
    (previous/"final30_scored.json").write_text('{"as_of":"2099-01-01","rows":[]}')
    result,archive=run_mail(root,"kr")
    assert result.returncode == 0, result.stderr+result.stdout
    assert "[LOG_MAIL][DRY_RUN]" in result.stdout
    with tarfile.open(archive,"r:gz") as tf:
        assert any("final30/practice/2099-01-01/final30_scored.json" in name for name in tf.getnames())


def test_kr_mail_accepts_runtime_watchlist_final30_without_ledger(tmp_path):
    root=fixture_repo(tmp_path,"kr")
    shutil.rmtree(root/f"bot_state/trader_ledger/final30/practice/{DATE}")
    (root/f"runtime/kr/watchlist/{DATE}/final30_scored.json").write_text('{"as_of":"2099-01-01","rows":[]}')
    result,_=run_mail(root,"kr")
    assert result.returncode == 0, result.stderr+result.stdout
    assert "[LOG_MAIL][DRY_RUN]" in result.stdout


def test_standalone_redactor_masks_krx_credentials(tmp_path):
    """Real archive redactor must not leak KRX data-source login details."""
    stage = tmp_path / "stage"
    stage.mkdir()
    (stage / "krx.log").write_text(
        "KRX_ID=id-sensitive-123 KRX_PW=pw-sensitive-456 "
        "KRX_API_KEY=key-sensitive-789\\n", encoding="utf-8")
    (stage / "evidence.json").write_text(json.dumps({
        "KRX_ID": "id-sensitive-123", "KRX_PW": "pw-sensitive-456",
        "KRX_API_KEY": "key-sensitive-789"}), encoding="utf-8")
    result = subprocess.run(
        [os.sys.executable, str(ROOT / "scripts/wsl/redact-log-archive.py"), str(stage)],
        text=True, capture_output=True,
    )
    assert result.returncode == 0, result.stderr
    assert "id-sensitive-123" not in (stage / "krx.log").read_text()
    assert "pw-sensitive-456" not in (stage / "krx.log").read_text()
    assert "key-sensitive-789" not in (stage / "krx.log").read_text()
    payload = json.loads((stage / "evidence.json").read_text())
    assert payload == {
        "KRX_ID": "[REDACTED]", "KRX_PW": "[REDACTED]",
        "KRX_API_KEY": "[REDACTED]",
    }


def test_kr_mail_embedded_redactor_masks_krx_credentials(tmp_path):
    """Packaged email fallback redactor must apply the same secret controls."""
    root = fixture_repo(tmp_path, "kr")
    evidence = root / f"runtime/logs/kr/{DATE}/prep/attempt-1.log"
    evidence.write_text(
        "KRX_ID=credential-id-one KRX_PW=credential-pass-two "
        "KRX_API_KEY=credential-key-three\\n", encoding="utf-8")
    result, archive = run_mail(root, "kr")
    assert result.returncode == 0, result.stdout + result.stderr
    with tarfile.open(archive, "r:gz") as tf:
        logs = b"".join(
            tf.extractfile(name).read()
            for name in tf.getnames()
            if name.endswith(".log")
        )
        assert b"credential-id-one" not in logs
        assert b"credential-pass-two" not in logs
        assert b"credential-key-three" not in logs
        assert b"KRX_ID=[REDACTED]" in logs


def test_kr_mail_complete_prep_integer_gate_is_not_degraded(tmp_path):
    """Real PREP producer writes trade_can_proceed=1, not the bool True."""
    root = fixture_repo(tmp_path, "kr", smtp_mode="success")
    contract_path = root / f"runtime/kr/watchlist/{DATE}/prep_contract.json"
    contract = json.loads(contract_path.read_text(encoding="utf-8"))
    assert contract["trade_can_proceed"] == 1
    result, _archive = run_mail(root, "kr", dry=False)
    assert result.returncode == 0, result.stdout + result.stderr
    marker = json.loads((root / f"runtime/health/kr-mail-{DATE}.json").read_text())
    assert marker["status"] == "OK"
    assert marker["mail_complete"] is True
    assert not any(str(item.get("code", "")).startswith("KR_PREP_")
                   for item in marker.get("missing_evidence", []))
    assert (root / "smtp-count").read_text().strip() == "1"


def test_kr_mail_missing_final30_sends_degraded_with_exact_missing_path(tmp_path):
    root = fixture_repo(tmp_path, "kr", smtp_mode="success")
    shutil.rmtree(root / f"bot_state/trader_ledger/final30/practice/{DATE}")
    result, archive = run_mail(root, "kr", dry=False)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "[LOG_MAIL][OK]" in result.stdout
    expected = f"bot_state/trader_ledger/final30/practice/{DATE}/final30_scored.json"
    marker = json.loads((root / f"runtime/health/kr-mail-{DATE}.json").read_text())
    assert marker["status"] == "DEGRADED"
    assert marker["mail_sent"] is True
    assert marker["mail_complete"] is False
    assert {"code": "REQUIRED_EVIDENCE_MISSING", "path": expected} in marker["missing_evidence"]
    assert (root / "smtp-count").read_text().strip() == "1"
    with tarfile.open(archive, "r:gz") as tar:
        evidence = json.load(tar.extractfile("./mail_evidence_report.json"))
        assert evidence["status"] == "DEGRADED"
        assert expected in json.dumps(evidence)



def test_kr_mail_failed_prep_is_degraded_even_with_final30_present(tmp_path):
    """A stale Final30 file cannot make an unsuccessful current PREP look healthy."""
    root = fixture_repo(tmp_path, "kr", smtp_mode="success")
    contract = root / f"runtime/kr/watchlist/{DATE}/prep_contract.json"
    contract.write_text(json.dumps({
        "trade_date": DATE, "contract_ok": False,
        "trade_can_proceed": False, "final30_rows": 30,
        "reason": "provider_empty:emergency_seed_missing",
    }))
    summary = root / f"reports/kr_prep/{DATE}/kr_prep_summary.json"
    summary.write_text(json.dumps({
        "status": "FAIL", "reason": "PREP_RUNNER_FAILED", "final30_rows": 0,
    }))
    result, archive = run_mail(root, "kr", dry=False)
    assert result.returncode == 0, result.stdout + result.stderr
    marker = json.loads((root / f"runtime/health/kr-mail-{DATE}.json").read_text())
    assert marker["status"] == "DEGRADED" and marker["mail_sent"] is True
    assert marker["mail_complete"] is False
    missing_codes = {row["code"] for row in marker["missing_evidence"]}
    assert "KR_PREP_CONTRACT_NOT_READY" in missing_codes
    assert "KR_PREP_SUMMARY_NOT_OK" in missing_codes
    with tarfile.open(archive, "r:gz") as tar:
        manifest = json.load(tar.extractfile("./mail_evidence_report.json"))
        assert manifest["status"] == "DEGRADED"
        assert manifest["required_missing_count"] >= 2
    assert (root / "smtp-count").read_text().strip() == "1"


def test_kr_mail_missing_prep_contract_still_sends_degraded(tmp_path):
    root = fixture_repo(tmp_path, "kr", smtp_mode="success")
    (root / f"runtime/kr/watchlist/{DATE}/prep_contract.json").unlink()
    result, _ = run_mail(root, "kr", dry=False)
    assert result.returncode == 0, result.stdout + result.stderr
    marker = json.loads((root / f"runtime/health/kr-mail-{DATE}.json").read_text())
    assert marker["status"] == "DEGRADED"
    assert "KR_PREP_CONTRACT_MISSING" in {r["code"] for r in marker["missing_evidence"]}
    assert (root / "smtp-count").read_text().strip() == "1"


def test_kr_mail_previous_final30_skips_krx_holiday(tmp_path):
    trade_date, holiday, previous_session = "2026-05-26", "2026-05-25", "2026-05-22"
    root=fixture_repo(tmp_path,"kr",trade_date=trade_date)
    shutil.rmtree(root/f"bot_state/trader_ledger/final30/practice/{trade_date}")
    previous=root/f"bot_state/trader_ledger/final30/practice/{previous_session}"
    previous.mkdir(parents=True)
    (previous/"final30_scored.json").write_text('{"as_of":"2026-05-22","rows":[]}',encoding="utf-8")
    time_utils=root/"trader/time_utils.py"
    time_utils.write_text(
        time_utils.read_text(encoding="utf-8")
        + "\n\ndef is_krx_trading_day(*args, **kwargs):\n"
          "    raise RuntimeError('pykrx-dependent trading-day resolver must not be called')\n"
          "\n\ndef resolve_prev_krx_trading_day(*args, **kwargs):\n"
          "    raise RuntimeError('pykrx-dependent previous-session resolver must not be called')\n",
        encoding="utf-8",
    )

    result,archive=run_mail(root,"kr",trade_date=trade_date)
    assert result.returncode == 0, result.stderr+result.stdout
    with tarfile.open(archive,"r:gz") as tf:
        names=tf.getnames()
    assert any(f"final30/practice/{previous_session}/final30_scored.json" in name for name in names)
    assert not any(f"final30/practice/{holiday}/final30_scored.json" in name for name in names)


def test_kr_mail_rejects_source_path_outside_repo(tmp_path):
    root=fixture_repo(tmp_path,"kr")
    shutil.rmtree(root/f"bot_state/trader_ledger/final30/practice/{DATE}")
    outside=tmp_path/"final30_scored.json"
    outside.write_text('{"rows":[]}',encoding="utf-8")
    contract=root/f"runtime/kr/watchlist/{DATE}/prep_contract.json"
    contract.write_text(json.dumps({"source_paths":{"final30":str(outside)}}),encoding="utf-8")

    result,archive=run_mail(root,"kr")
    assert result.returncode == 0, result.stderr + result.stdout
    assert "REQUIRED_EVIDENCE_MISSING" in result.stderr
    assert archive.exists()
    with tarfile.open(archive, "r:gz") as tf:
        assert not any(str(outside) in name for name in tf.getnames())


def test_kr_mail_missing_final30_still_reports_missing_evidence(tmp_path):
    root = fixture_repo(tmp_path, "kr")
    shutil.rmtree(root / f"bot_state/trader_ledger/final30/practice/{DATE}")
    result, archive = run_mail(root, "kr")
    assert result.returncode == 0, result.stderr + result.stdout
    marker = json.loads((root / f"runtime/health/kr-mail-dry-run-{DATE}.json").read_text())
    assert marker["status"] == "DRY_RUN"
    assert marker["evidence_status"] == "DEGRADED"
    assert marker["required_missing_count"] >= 1
    expected = f"bot_state/trader_ledger/final30/practice/{DATE}/final30_scored.json"
    assert any(item["path"] == expected for item in marker["missing_evidence"])
    assert "REQUIRED_EVIDENCE_MISSING" in result.stderr
    with tarfile.open(archive, "r:gz") as tf:
        assert "DEGRADED" in tf.extractfile("./mail_evidence_report.json").read().decode()



def test_us_cross_midnight_partition_collects_every_purpose(tmp_path):
    root=fixture_repo(tmp_path,"us")
    result,archive=run_mail(root,"us")
    assert result.returncode == 0, result.stderr+result.stdout
    with tarfile.open(archive,"r:gz") as tf:
        names=tf.getnames()
    for purpose in ("prep","prep-recovery","am-preflight","am","afternoon","close"):
        assert any(f"runtime/logs/us/{DATE}/{purpose}/" in n for n in names)
    assert any(f"runtime/us/session_state/{DATE}" in n for n in names)
    assert not any(f"runtime/us/session/{DATE}" in n for n in names)


def test_stable_source_digest_skips_second_smtp_send(tmp_path):
    trade_date = "2026-05-26"
    root=fixture_repo(tmp_path,"kr",smtp_mode="success",trade_date=trade_date)
    first,_=run_mail(root,"kr",dry=False,trade_date=trade_date); second,_=run_mail(root,"kr",dry=False,trade_date=trade_date)
    assert first.returncode == 0 and "attempt_count=1" in first.stdout
    assert second.returncode == 0 and "IDEMPOTENT_SKIP" in second.stdout
    assert (root/"smtp-count").read_text().strip() == "1"
    marker=json.loads((root/f"runtime/health/kr-mail-{trade_date}.json").read_text())
    assert marker["source_evidence_sha256"] and marker["archive_sha256"]


def test_smtp_retries_twice_then_succeeds(tmp_path):
    trade_date = "2026-05-26"
    root=fixture_repo(tmp_path,"kr",smtp_mode="retry",trade_date=trade_date)
    result,_=run_mail(root,"kr",dry=False,trade_date=trade_date)
    assert result.returncode == 0, result.stderr+result.stdout
    assert (root/"smtp-count").read_text().strip() == "3"
    marker=json.loads((root/f"runtime/health/kr-mail-{trade_date}.json").read_text())
    assert marker["attempt_count"] == 3 and marker["status"] == "OK"


def test_session_manifest_preserves_attempts_and_effective_status(tmp_path):
    root=tmp_path/"session-repo"; scripts=root/"scripts/wsl"; scripts.mkdir(parents=True)
    shutil.copy2(ROOT/"scripts/wsl/init-session-log.sh",scripts/"init-session-log.sh")
    runner=scripts/"attempt.sh"
    runner.write_text('''#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/init-session-log.sh"
nullim_init_session_log KR am am "${BASH_SOURCE[0]}"
export NULLIM_SESSION_FINAL_STATUS="${FINAL_STATUS}"
export NULLIM_SESSION_FINAL_REASON="${FINAL_REASON}"
exit "${FINAL_RC}"
'''); runner.chmod(0o755)
    common={**os.environ,"NULLIM_KST_RUN_DATE":DATE}
    failed=subprocess.run(["bash",str(runner)],env={**common,"FINAL_STATUS":"FAILED","FINAL_REASON":"FIXTURE_FAILURE","FINAL_RC":"9"})
    ok=subprocess.run(["bash",str(runner)],env={**common,"FINAL_STATUS":"OK","FINAL_REASON":"SESSION_END","FINAL_RC":"0"})
    assert failed.returncode == 9 and ok.returncode == 0
    data=json.loads((root/f"runtime/logs/kr/{DATE}/session-manifest.json").read_text())
    attempts=data["sessions"]["am"]["attempts"]
    assert [a["status"] for a in attempts] == ["FAILED","OK"]
    assert data["sessions"]["am"]["effective_status"] == "OK"
    assert len(list((root/f"runtime/logs/kr/{DATE}/am").glob("*.log"))) == 2
    concurrent=[]
    for reason in ("CONCURRENT_ONE", "CONCURRENT_TWO"):
        concurrent.append(subprocess.Popen(["bash",str(runner)],env={**common,"FINAL_STATUS":"OK","FINAL_REASON":reason,"FINAL_RC":"0"}))
    assert all(proc.wait() == 0 for proc in concurrent)
    data=json.loads((root/f"runtime/logs/kr/{DATE}/session-manifest.json").read_text())
    attempts=data["sessions"]["am"]["attempts"]
    assert len(attempts) == 4
    assert {a["reason"] for a in attempts[-2:]} == {"CONCURRENT_ONE","CONCURRENT_TWO"}


def test_final_health_requires_real_mail_and_returns_matching_exit_code(tmp_path):
    root=tmp_path/"health-repo"; scripts=root/"scripts/wsl"; scripts.mkdir(parents=True)
    shutil.copy2(ROOT/"scripts/wsl/check-nullim-day-health.sh",scripts/"check-nullim-day-health.sh")
    shutil.copy2(ROOT/"scripts/wsl/kr_mail_execution_evidence.py",scripts/"kr_mail_execution_evidence.py")
    shutil.copy2(ROOT/"scripts/wsl/check-nullim-trading-day.py",scripts/"check-nullim-trading-day.py")
    shutil.copy2(ROOT/"scripts/wsl/resolve-nullim-python.sh",scripts/"resolve-nullim-python.sh")
    verify=scripts/"verify-no-nullim-auto-scheduler.sh"; verify.write_text("#!/usr/bin/env bash\necho '[SCHEDULER_POLICY][WSL][OK] forbidden_sources=0'\n"); verify.chmod(0o755)
    log=root/f"runtime/logs/kr/{DATE}/am/run.log"; log.parent.mkdir(parents=True); log.write_text("[TICK]\n[TICK]\nsession_end\n")
    subprocess.run(["git","init","-q"],cwd=root,check=True); subprocess.run(["git","config","user.email","fixture@example.test"],cwd=root,check=True); subprocess.run(["git","config","user.name","Fixture"],cwd=root,check=True)
    (root/"tracked").write_text("x"); subprocess.run(["git","add","tracked"],cwd=root,check=True); subprocess.run(["git","commit","-qm","fixture"],cwd=root,check=True)
    sha=subprocess.check_output(["git","rev-parse","HEAD"],cwd=root,text=True).strip(); health=root/"runtime/health"; health.mkdir(parents=True)
    (health/"windows-scheduler-install.json").write_text(json.dumps({"status":"OK","scheduler_owner":"WINDOWS_TASK_SCHEDULER","installed_commit_sha":sha}))
    health_env={**os.environ,"NULLIM_TRADING_DAY_OVERRIDE":"open","NULLIM_PYTHON_BIN":os.sys.executable}
    missing=subprocess.run(["bash",str(scripts/"check-nullim-day-health.sh"),"kr",DATE],cwd=root,env=health_env)
    assert missing.returncode == 1
    (health/f"kr-mail-{DATE}.json").write_text(json.dumps({"status":"DRY_RUN","mail_sent":False,"market":"kr","trade_date":DATE,"required_missing_count":0,"archive_sha256":"x"}))
    dry=subprocess.run(["bash",str(scripts/"check-nullim-day-health.sh"),"kr",DATE],cwd=root,env=health_env)
    assert dry.returncode == 1
    (health/f"kr-mail-{DATE}.json").write_text(json.dumps({"status":"OK","mail_sent":True,"market":"kr","trade_date":DATE,"required_missing_count":0,"archive_sha256":"x"}))
    success=subprocess.run(["bash",str(scripts/"check-nullim-day-health.sh"),"kr",DATE],cwd=root,env=health_env)
    # SMTP success alone must not mask absent trading sessions.
    assert success.returncode == 1
    report=json.loads((health/f"kr-{DATE}.json").read_text())
    assert report["failure_reason"] == "KR_DAILY_EXECUTION_INCOMPLETE"
    assert report["mail_smtp_accepted"] is True
    assert report["mail_recipient_delivery_confirmed"] is False
    # A truly healthy day has all four same-day terminal sessions and
    # completed economic settlement as well as a complete SMTP archive.
    manifest={"sessions":{name:{"effective_run_id":name+"-1",
        "attempts":[{"run_id":name+"-1","status":"OK","reason":"SESSION_END"}]}
        for name in ("prep","am","afternoon","close")}}
    (log.parent.parent/"session-manifest.json").write_text(json.dumps(manifest))
    close=root/f"runtime/kr/session/{DATE}/close/pb1_result.json"
    close.parent.mkdir(parents=True)
    close.write_text(json.dumps({"economic_settlement_state":"COMPLETE","native_priced_sell_gap_count":0}))
    healthy=subprocess.run(["bash",str(scripts/"check-nullim-day-health.sh"),"kr",DATE],cwd=root,env=health_env)
    assert healthy.returncode == 0
    assert json.loads((health/f"kr-{DATE}.json").read_text())["kr_execution_status"] == "COMPLETED"


def test_stage4_referenced_worker_log_archived_and_redacted(tmp_path):
    """Use the exact child path, even when the run token omits 'afternoon'."""
    root = fixture_repo(tmp_path, "us")
    worker_rel = f"runtime/logs/us-stage4-worker-{DATE}-randomtoken.log"
    session = root / f"runtime/logs/us/{DATE}/afternoon/attempt-1.log"
    session.write_text(f"[US_STAGE4][CHILD_LOG] path={worker_rel}\n")
    worker = root / worker_rel
    worker.parent.mkdir(parents=True, exist_ok=True)
    worker.write_text(
        "US_STAGE4_WORKER_ERROR KIS_APP_SECRET=no-secret-mail\n"
        "DB_URL_TRACE postgresql://user:db-password-123@db.internal:5432/trades\n"
    )
    result, archive = run_mail(root, "us")
    assert result.returncode == 0, result.stdout + result.stderr
    with tarfile.open(archive, "r:gz") as tf:
        names = tf.getnames()
        assert "./" + worker_rel in names
        data = tf.extractfile("./" + worker_rel).read()
        assert b"US_STAGE4_WORKER_ERROR" in data
        assert b"no-secret-mail" not in data
        assert b"db-password-123" not in data
        manifest = json.load(tf.extractfile("./NULLIM_LOG_ARCHIVE_MANIFEST.json"))
        assert worker_rel in manifest["included_required_files"]


def test_stage4_missing_referenced_log_degrades_but_does_not_cancel_mail(tmp_path):
    root = fixture_repo(tmp_path, "us")
    worker_rel = f"runtime/logs/us-stage4-worker-{DATE}-missingtoken.log"
    session = root / f"runtime/logs/us/{DATE}/am/attempt-1.log"
    session.write_text(f"[US_STAGE4][CHILD_LOG] path={worker_rel}\n")
    result, archive = run_mail(root, "us")
    assert result.returncode == 0, result.stdout + result.stderr
    with tarfile.open(archive, "r:gz") as tf:
        manifest = json.load(tf.extractfile("./NULLIM_LOG_ARCHIVE_MANIFEST.json"))
        assert manifest["required_missing_count"] >= 1
        assert manifest["evidence_status"] == "DEGRADED"
        assert {"code": "REQUIRED_STAGE4_WORKER_LOG_MISSING_am", "path": worker_rel} in manifest["missing_evidence"]


def test_kr_opening_observer_sidecar_log_is_archived_when_am_launches(tmp_path):
    """Nov16 AM launched the collector, but the archive omitted its root log.

    The mail must include native-minute diagnostics and redact secrets.
    """
    root = fixture_repo(tmp_path, "kr")
    observer_rel = f"runtime/logs/kr/{DATE}/kr-opening-observer.log"
    (root / f"runtime/logs/kr/{DATE}/am/attempt-1.log").write_text(
        f"[KR][ENTRY_TIMING][OBSERVER_LAUNCH] pid=123 "
        f"mode=READ_ONLY log={observer_rel}\\n"
    )
    observer = root / observer_rel
    observer.write_text(
        "[KR][OPENING_OBSERVER][COVERAGE_GAP] code=093320 "
        "opening_valid=['09:00'] opening_unobserved=['09:01'] "
        "KIS_APP_SECRET=private-test-secret\\n"
    )
    result, archive = run_mail(root, "kr")
    assert result.returncode == 0, result.stdout + result.stderr
    with tarfile.open(archive, "r:gz") as tf:
        name = "./" + observer_rel
        assert name in tf.getnames()
        log = tf.extractfile(name).read()
        assert b"093320" in log
        assert b"private-test-secret" not in log
        manifest = json.load(tf.extractfile("./NULLIM_LOG_ARCHIVE_MANIFEST.json"))
        assert observer_rel in manifest["included_required_files"]


def test_kr_launched_but_missing_observer_sidecar_degrades_mail_not_suppresses(tmp_path):
    root = fixture_repo(tmp_path, "kr")
    observer_rel = f"runtime/logs/kr/{DATE}/kr-opening-observer.log"
    (root / f"runtime/logs/kr/{DATE}/am/attempt-1.log").write_text(
        f"[KR][ENTRY_TIMING][OBSERVER_LAUNCH] pid=123 log={observer_rel}\\n"
    )
    result, archive = run_mail(root, "kr")
    assert result.returncode == 0, result.stdout + result.stderr
    with tarfile.open(archive, "r:gz") as tf:
        manifest = json.load(tf.extractfile("./NULLIM_LOG_ARCHIVE_MANIFEST.json"))
        assert manifest["evidence_status"] == "DEGRADED"
        assert {
            "code": "REQUIRED_KR_OPENING_OBSERVER_LOG_MISSING",
            "path": observer_rel,
        } in manifest["missing_evidence"]


import pytest

def _seed_us_earlyclose_fixture(tmp_path,trade,case):
    root=fixture_repo(tmp_path,"us",smtp_mode="success",trade_date=trade)
    us=root/"trader/us";us.mkdir()
    for fn in ("__init__.py","market_calendar.py","kis_http_governor.py"):
        shutil.copy2(ROOT/"trader/us"/fn,us/fn)
    shutil.copy2(ROOT/"config/us_market_holidays.yaml",root/"config/us_market_holidays.yaml")
    if case=="missing_calendar":(root/"config/us_market_holidays.yaml").unlink()
    daily=root/"reports/us_daily"/trade
    for purpose,data in [("am",{"final_status":"FAILED_TICK" if case=="am_fail" else "OK"}),("close",{"status":"OK"})]:
        if purpose=="close" and case=="close_missing":continue
        p=daily/purpose/"us_daily_report.json";p.parent.mkdir(exist_ok=True);p.write_text(json.dumps(data))
    if case in ("report_fail","report_invalid"):
        p=daily/"afternoon/us_daily_report.json";p.parent.mkdir();p.write_text('bad json' if case=="report_invalid" else '{"final_status":"FAILED_TICK"}')
    rid="afternoon-fixture"
    rel=f"runtime/logs/us/{trade}/afternoon/{rid}.log"
    attempted_day="2026-12-23" if case=="wrong_date" else trade
    start=trade+("T17:59:59+00:00" if case=="early_start" else "T18:00:01" if case=="naive_time" else "T18:00:01+00:00")
    log=[f"[NULLIM_RUN][START] market=US session=afternoon purpose=afternoon run_id={rid} scheduler_task=fixture trade_date_et={attempted_day} pid=1",
         "[US_RESTART_GUARD][CUTOFF] session=afternoon no_broker_submit=1",
         f"[NULLIM_RUN][END] run_id={rid} status=SKIP_SESSION_CUTOFF reason=US_ORIGINAL_SESSION_WINDOW_ENDED exit_code=0 ended_at=fixture"]
    # Exact 12/24 archived producer bug: argparse emitted literal
    # backslash-n, then the shell appended the canonical cutoff marker.
    if case in ("literal_pair","literal_duplicate","literal_wrong","literal_prefix"):
        log[1]="[US_RESTART_GUARD][CUTOVER] remaining_minutes=0 no_broker_submit=1"+chr(92)+"n"+log[1]
        if case=="literal_duplicate":log.insert(2,"[US_RESTART_GUARD][CUTOFF] session=afternoon no_broker_submit=1")
        if case=="literal_wrong":log[1]=log[1].replace("remaining_minutes=0","remaining_minutes=1")
        if case=="literal_prefix":log[1]="unexpected "+log[1]
    if case=="missing_cut":log.pop(1)
    if case=="wrong_order":log[0],log[1]=log[1],log[0]
    if case=="duplicate_cut":log.insert(2,log[1])
    if case!="absent":(root/rel).write_text("\n".join(log)+"\n")
    attempt=dict(run_id=rid,trade_date_et=attempted_day,session="afternoon",status="SKIP_SESSION_CUTOFF",reason="US_ORIGINAL_SESSION_WINDOW_ENDED",exit_code=False if case=="false_exit" else 1 if case=="failed" else 0,log_file=rel,started_at=start)
    chain=[attempt]
    if case=="prior_failed":chain.insert(0,dict(run_id="older",status="FAILED"))
    manifest=dict(market="US",trade_date_et=trade,sessions=dict(afternoon=dict(effective_run_id=rid,effective_status="SKIP_SESSION_CUTOFF",attempts=chain)))
    (root/f"runtime/logs/us/{trade}/session-manifest.json").write_text(json.dumps(manifest))
    if case=="close_missing":
        for p in (root/f"runtime/logs/us/{trade}/close").glob("*.log"):p.unlink()
    # Remove actual mail sender script; only explicit fixture transport is
    # available. Even if wrapper unexpectedly attempts sender path, no SMTP client.
    (root/"scripts/notify/send_mail_attachment.py").unlink()
    return root

@pytest.mark.parametrize("day,case,want,combined,close",[
    ("2026-12-24","valid","SKIP_SESSION_CUTOFF","COMPLETED","OK"),
    ("2026-12-24","literal_pair","SKIP_SESSION_CUTOFF","COMPLETED","OK"),
    ("2026-12-24","literal_duplicate","UNKNOWN","UNKNOWN","OK"),
    ("2026-12-24","literal_wrong","UNKNOWN","UNKNOWN","OK"),
    ("2026-12-24","literal_prefix","UNKNOWN","UNKNOWN","OK"),
    ("2026-11-27","valid","SKIP_SESSION_CUTOFF","COMPLETED","OK"),
    ("2026-12-23","valid","UNKNOWN","UNKNOWN","OK"),
    ("2026-12-24","wrong_date","UNKNOWN","UNKNOWN","OK"),
    ("2026-12-24","failed","UNKNOWN","UNKNOWN","OK"),
    ("2026-12-24","false_exit","UNKNOWN","UNKNOWN","OK"),
    ("2026-12-24","naive_time","UNKNOWN","UNKNOWN","OK"),
    ("2026-12-24","early_start","UNKNOWN","UNKNOWN","OK"),
    ("2026-12-24","absent","UNKNOWN","UNKNOWN","OK"),
    ("2026-12-24","prior_failed","UNKNOWN","UNKNOWN","OK"),
    ("2026-12-24","missing_cut","UNKNOWN","UNKNOWN","OK"),
    ("2026-12-24","duplicate_cut","UNKNOWN","UNKNOWN","OK"),
    ("2026-12-24","wrong_order","UNKNOWN","UNKNOWN","OK"),
    ("2026-12-24","missing_calendar","UNKNOWN","UNKNOWN","OK"),
    ("2026-12-24","report_fail","FAILED_TICK","FAILED","OK"),
    ("2026-12-24","report_invalid","UNKNOWN","UNKNOWN","OK"),
    ("2026-12-24","am_fail","SKIP_SESSION_CUTOFF","FAILED","OK"),
    ("2026-12-24","close_missing","SKIP_SESSION_CUTOFF","COMPLETED","UNKNOWN"),
])
def test_us_early_close_actual_archive(tmp_path,day,case,want,combined,close):
    root=_seed_us_earlyclose_fixture(tmp_path,day,case)
    # fake SMTP wrapper provided by existing fixture only; no real sender file
    result,archive=run_mail(root,"us",dry=False,trade_date=day)
    if case=="report_invalid":
        assert result.returncode!=0 and "REDACTION_FAILED" in result.stdout+result.stderr
        assert not (root/"smtp-count").exists()
        return
    assert result.returncode==0,result.stdout+result.stderr
    assert (root/"smtp-count").read_text().strip()=="1"
    marker=json.loads((root/f"runtime/health/us-mail-{day}.json").read_text())
    with tarfile.open(archive,"r:gz") as tf:
        evidence=json.load(tf.extractfile("./mail_evidence_report.json"))
    assert evidence["execution_sessions"]["afternoon"]["final_status"]==want
    assert evidence["daily_execution_status"]==combined
    assert evidence["close_report_status"]==close
    assert marker["daily_execution_status"]==combined
    if case=="close_missing":
        assert evidence["status"]=="DEGRADED" and evidence["close_missing_reason"]=="CLOSE_SESSION_LOG_MISSING"


def test_kr_exit137_exact_diagnostic_archive_and_redaction(tmp_path):
    root = fixture_repo(tmp_path, "kr")
    path = f"runtime/diagnostics/kr-exit137-{DATE}-am-100-20/evidence.txt"
    evidence = root / path
    evidence.parent.mkdir(parents=True)
    evidence.write_text("memory.events oom_kill=2 APP_SECRET=fixture-secret\n")
    other = root / f"runtime/diagnostics/kr-exit137-{DATE}-am-101-21/evidence.txt"
    other.parent.mkdir()
    other.write_text("unreferenced\n")
    with (root/f"runtime/logs/kr/{DATE}/am/attempt-1.log").open("a") as log:
        log.write(f"[KR_AM][KILL_EVIDENCE][CAPTURED] path={evidence.parent.relative_to(root)} child_rc=137\n")
        log.write(f"[KR_AM][KILL_EVIDENCE][CAPTURED] path=runtime/diagnostics/kr-exit137-2099-01-01-am-100-20 child_rc=137\n")
        log.write(f"[KR_AM][KILL_EVIDENCE][CAPTURED] path=runtime/diagnostics/kr-exit137-{DATE}-afternoon-100-20 child_rc=137\n")
    result, archive = run_mail(root,"kr")
    assert result.returncode == 0, result.stdout + result.stderr
    with tarfile.open(archive, "r:gz") as tf:
        names = tf.getnames()
        manifest = json.load(tf.extractfile("./NULLIM_LOG_ARCHIVE_MANIFEST.json"))
        assert "./"+path in names
        assert "./"+str(other.relative_to(root)) not in names
        assert manifest["required_missing_count"] == 0
        body = tf.extractfile("./"+path).read()
        assert b"oom_kill=2" in body and b"fixture-secret" not in body


def test_kr_exit137_partial_evidence_is_archived_and_degraded(tmp_path):
    root = fixture_repo(tmp_path, "kr")
    path = f"runtime/diagnostics/kr-exit137-{DATE}-am-100-20/evidence.txt"
    evidence = root / path
    evidence.parent.mkdir(parents=True)
    evidence.write_text("kernel log unavailable\n")
    missing = f"runtime/diagnostics/kr-exit137-{DATE}-afternoon-200-30"
    with (root/f"runtime/logs/kr/{DATE}/am/attempt-1.log").open("a") as log:
        log.write(f"[KR_AM][KILL_EVIDENCE][INCOMPLETE] path={evidence.parent.relative_to(root)} child_rc=137\n")
    with (root/f"runtime/logs/kr/{DATE}/afternoon/attempt-1.log").open("a") as log:
        log.write(f"[KR_AFTERNOON][KILL_EVIDENCE][CAPTURED] path={missing} child_rc=137\n")
    result, archive = run_mail(root,"kr")
    assert result.returncode == 0, result.stdout + result.stderr
    with tarfile.open(archive, "r:gz") as tf:
        manifest = json.load(tf.extractfile("./NULLIM_LOG_ARCHIVE_MANIFEST.json"))
        assert "./"+path in tf.getnames()
        assert {e["code"] for e in manifest["missing_evidence"]} >= {
            "KR_EXIT137_CAPTURE_INCOMPLETE_am","KR_EXIT137_EVIDENCE_MISSING_afternoon"}
        assert manifest["evidence_status"] == "DEGRADED"


def test_kr_exit137_referenced_symlink_not_archived(tmp_path):
    root = fixture_repo(tmp_path, "kr")
    path = f"runtime/diagnostics/kr-exit137-{DATE}-close-100-20/evidence.txt"
    evidence = root / path
    evidence.parent.mkdir(parents=True)
    outside = tmp_path / "not-approved.txt"
    outside.write_text("private fixture")
    evidence.symlink_to(outside)
    with (root/f"runtime/logs/kr/{DATE}/close/attempt-1.log").open("a") as log:
        log.write(f"[KR_CLOSE][KILL_EVIDENCE][CAPTURED] path={evidence.parent.relative_to(root)} child_rc=137\n")
    result, archive = run_mail(root,"kr")
    assert result.returncode == 0, result.stdout + result.stderr
    with tarfile.open(archive,"r:gz") as tf:
        manifest = json.load(tf.extractfile("./NULLIM_LOG_ARCHIVE_MANIFEST.json"))
        assert "./"+path not in tf.getnames()
        assert "KR_EXIT137_EVIDENCE_MISSING_close" in {e["code"] for e in manifest["missing_evidence"]}
