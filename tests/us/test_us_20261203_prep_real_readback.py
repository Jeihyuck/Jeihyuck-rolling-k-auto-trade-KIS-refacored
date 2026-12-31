"""US P0 V5 PREP: real builder -> canonical writer -> frozen lock -> BUY reader.

No mocks for PREP builder, serialization, disk reader, HOT/WARM lock
publisher, or canonical entry reader. Only external broker/DB effects are
replaced in this deterministic pre-market integration test.
"""
from __future__ import annotations

from datetime import datetime
import json
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from tests.us.test_us_prep_contract import _make_valid_inputs
from trader.us import prep_contract as pc, path_contract, runtime_paths
from trader.us.entry_timing import opening_observer as obs


DAY = "2026-12-01"
NY = ZoneInfo("America/New_York")


def _actual_pipeline(tmp_path, monkeypatch):
    canonical_path = tmp_path / DAY / "prep_contract.json"
    scored_path = tmp_path / DAY / "final30_scored.json"
    signal_dir = tmp_path / "signals"
    latest_path = signal_dir / "latest_prep_contract.json"
    monkeypatch.setattr(pc, "us_prep_contract_path", lambda _day: canonical_path)
    monkeypatch.setattr(pc, "us_signals_prep_contract_path",
                        lambda: signal_dir / "prep_contract.json")
    monkeypatch.setattr(pc, "us_signals_latest_prep_contract_path",
                        lambda: latest_path)
    monkeypatch.setattr(path_contract, "us_prep_contract_path",
                        lambda _day: canonical_path)
    monkeypatch.setattr(runtime_paths, "us_prep_contract_path",
                        lambda _day: canonical_path)
    monkeypatch.setattr(path_contract, "us_final30_scored_path",
                        lambda _day: scored_path)
    monkeypatch.setattr(path_contract, "us_signals_latest_prep_contract_path",
                        lambda: latest_path)
    monkeypatch.setattr(pc, "_current_git_commit_sha", lambda: "a" * 40)
    monkeypatch.setattr("trader.us.run_manifest.pin_run_revision",
                        lambda *_a, **_kw: None)
    monkeypatch.setattr("trader.us.db.repos.get_today_broker_progress_order_count",
                        lambda **_kw: 0)
    monkeypatch.setattr("trader.us.db.repos.load_us_prep_entry_admission_snapshot",
                        lambda **_kw: {"held": set(), "pending": set()})
    monkeypatch.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "1")
    du, cp, wl, validation, paths = _make_valid_inputs(30)
    for row in wl["final30_scored"]:
        row["entry_style_selected"] = "ENTRY_PULLBACK"
        row["strategy_owner"] = "US_STANDARD"
    # A runtime metadata object with a Path is accepted by the PREP JSON
    # writer; the pre-fix in-memory SHA path raised TypeError at lock publish.
    validation["source_path"] = Path("runtime/private/verified.json")
    contract = pc.build_us_prep_contract(
        trade_date=DAY, env="practice", status="OK",
        dynamic_universe_result=du, candidate_pool_result=cp,
        watchlist_result=wl, validation=validation, paths=paths,
    )
    contract["run_id"] = "real-prep-builder-run"
    scored_path.parent.mkdir(parents=True, exist_ok=True)
    scored_path.write_text(json.dumps({
        "trade_date": DAY, "env": "practice",
        "final30_scored": wl["final30_scored"],
    }), encoding="utf-8")
    return contract, wl["final30_scored"], canonical_path


def test_actual_builder_writer_observer_and_entry_reader_share_disk_hash(
        tmp_path, monkeypatch):
    contract, rows, canonical_path = _actual_pipeline(tmp_path, monkeypatch)
    saved = pc.save_us_prep_contract(contract)
    assert saved["ok"], saved["errors"]
    actual = json.loads(canonical_path.read_text(encoding="utf-8"))
    assert contract == actual
    assert contract["validation"]["source_path"] == "runtime/private/verified.json"
    assert pc._canonical_prep_payload(contract) == contract
    clock = datetime(2026, 12, 1, 8, 30, tzinfo=NY).timestamp()
    stats = obs.publish_prep_collection_priority(
        env="practice", scope="scope:epoch", trade_date=DAY,
        rows=rows, contract=contract, base=tmp_path, now_epoch=clock,
    )
    assert stats["hot"] == 4 and stats["warm"] == 4
    locked = obs.locked_prep_entry_pairs(
        env="practice", scope="scope:epoch", trade_date=DAY,
        base=tmp_path, now_epoch=clock + 1,
    )
    assert len(locked) == 8
    manifest = obs.priority_manifest_path(
        env="practice", scope="scope:epoch", trade_date=DAY,
        base=tmp_path).with_suffix(".prep.json")
    assert json.loads(manifest.read_text(encoding="utf-8"))[
        "prep_contract_hash"] == obs._prep_collection_contract_hash(actual)
    assert contract == json.loads(canonical_path.read_text(encoding="utf-8"))


def test_atomic_json_replace_failure_keeps_previous_contract(tmp_path, monkeypatch):
    target = tmp_path / "prep_contract.json"
    pc._write_json(target, {"status": "first"})
    original = target.read_bytes()

    def fail_before_replace(*_args, **_kwargs):
        raise OSError("injected pre-replace failure")

    monkeypatch.setattr(pc.os, "replace", fail_before_replace)
    with pytest.raises(OSError, match="injected pre-replace failure"):
        pc._write_json(target, {"status": "second"})
    assert target.read_bytes() == original
    assert list(tmp_path.glob("prep_contract.json.*.tmp")) == []


def test_prep_rejects_nan_before_authoritative_write():
    with pytest.raises(ValueError):
        pc._canonical_prep_payload({
            "trade_date": DAY, "score": float("nan"),
        })


def test_first_verified_lock_is_reused_without_new_selection(tmp_path, monkeypatch):
    from trader.us.runner import prep_runner
    contract, rows, canonical_path = _actual_pipeline(tmp_path, monkeypatch)
    assert pc.save_us_prep_contract(contract)["ok"]
    clock = datetime(2026, 12, 1, 8, 30, tzinfo=NY).timestamp()
    kw = dict(env="practice", scope="scope:epoch", trade_date=DAY,
              rows=rows, contract=contract, base=tmp_path, now_epoch=clock)
    published = obs.publish_prep_collection_priority(**kw)
    assert published["hot"] == 4 and published["warm"] == 4
    monkeypatch.setattr(obs, "resolve_locked_scope", lambda **_kw: "scope:epoch")
    # Only external DB completion/provenance is stubbed; PREP builder,
    # disk hashes, frozen tiers and actual BUY reader stay real.
    from trader.us import prep_effective
    db_evidence = {"ok": True, "run_id": contract["run_id"],
                   "entry_authorized": True, "locked_count": 30,
                   "provenance_ok": True}
    monkeypatch.setattr(prep_effective, "check_effective_prep_sources",
                        lambda _day: dict(db_evidence))
    initial = canonical_path.read_bytes()
    stats = prep_runner._reuse_verified_same_day_prep(
        trade_date=DAY, env="practice", now_epoch=clock + 2,
        base=str(tmp_path),
    )
    assert stats["prep_lock_reused"] is True
    assert stats["run_id"] == contract["run_id"]
    assert stats["prep_lock_symbol_count"] == 8
    assert canonical_path.read_bytes() == initial

    class FixedClock:
        @staticmethod
        def now(*, tz):
            return datetime(2026, 12, 1, 8, 31, tzinfo=tz)

    monkeypatch.setattr(prep_runner, "datetime", FixedClock)
    monkeypatch.setattr("trader.us.run_manifest.precheck_prep_revision",
                        lambda *_args, **_kwargs: {
                            "ok": True, "reason": "same_revision"})
    original_reuse = prep_runner._reuse_verified_same_day_prep
    monkeypatch.setattr(prep_runner, "_reuse_verified_same_day_prep",
                        lambda **kwargs: original_reuse(
                            **kwargs, base=str(tmp_path)))
    # Fatal if the canonical PREP enters DB run creation / reselection.
    monkeypatch.setattr(prep_runner, "save_us_prep_run",
                        lambda **_kw: pytest.fail(
                            "verified PREP must never create a replacement run"))
    reused = prep_runner.run_prep(env="practice")
    assert reused["prep_lock_reused"] is True
    assert reused["status"] == contract["status"]
    assert canonical_path.read_bytes() == initial


def test_reuse_never_recovers_modified_unverified_lock(tmp_path, monkeypatch):
    from trader.us.runner import prep_runner
    contract, rows, canonical_path = _actual_pipeline(tmp_path, monkeypatch)
    assert pc.save_us_prep_contract(contract)["ok"]
    clock = datetime(2026, 12, 1, 8, 30, tzinfo=NY).timestamp()
    obs.publish_prep_collection_priority(
        env="practice", scope="scope:epoch", trade_date=DAY,
        rows=rows, contract=contract, base=tmp_path, now_epoch=clock)
    manifest = obs.priority_manifest_path(
        env="practice", scope="scope:epoch", trade_date=DAY,
        base=tmp_path).with_suffix(".prep.json")
    payload = json.loads(manifest.read_text(encoding="utf-8"))
    payload["hot"][0]["symbol"] = "UNAUTHORIZED"
    manifest.write_text(json.dumps(payload), encoding="utf-8")
    original = canonical_path.read_bytes()
    monkeypatch.setattr(obs, "resolve_locked_scope", lambda **_kw: "scope:epoch")
    with pytest.raises(ValueError):
        prep_runner._reuse_verified_same_day_prep(
            trade_date=DAY, env="practice", now_epoch=clock + 1,
            base=str(tmp_path))
    assert canonical_path.read_bytes() == original


def test_strict_live_prep_cannot_race_existing_account_epoch_run(
        tmp_path, monkeypatch):
    import fcntl
    import os
    from trader.us.runner import prep_runner
    lock_path = tmp_path / "account-epoch-prep-run.lock"
    monkeypatch.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "1")
    monkeypatch.setattr(prep_runner, "_prep_process_lock_path",
                        lambda **_kw: lock_path)
    monkeypatch.setattr(prep_runner, "save_us_prep_run",
                        lambda **_kw: pytest.fail(
                            "contending PREP must never reselect or overwrite"))
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = prep_runner.run_prep(env="practice", offline=False)
        assert result["status"] == "ERROR"
        assert result["reason"] == "already_running"
        assert result["entry_can_proceed"] == 0
    finally:
        os.close(fd)


def test_real_prep_runner_final30_writer_is_atomic_under_replace_failure(
        tmp_path, monkeypatch):
    from trader.us.runner import prep_runner
    import os
    path = tmp_path / "final30_scored.json"
    old = {"trade_date": DAY, "env": "practice", "final30_scored": []}
    prep_runner._save_json_file(path, old)
    original = path.read_bytes()

    def fail_before_atomic_replace(*args, **kwargs):
        raise OSError("simulated Final30 pre-replace crash")

    monkeypatch.setattr(prep_runner.os, "replace", fail_before_atomic_replace)
    with pytest.raises(OSError, match="simulated Final30 pre-replace crash"):
        prep_runner._save_json_file(path, {
            "trade_date": DAY, "env": "practice", "final30_scored": [
                {"symbol": "REPLACEMENT", "exchange": "NYSE"}],
        })
    assert path.read_bytes() == original
    assert list(tmp_path.glob("final30_scored.json.*.tmp")) == []


def test_incomplete_db_run_cannot_reuse_a_valid_file_lock(
        tmp_path, monkeypatch):
    from trader.us.runner import prep_runner
    from trader.us import prep_effective
    contract, rows, canonical_path = _actual_pipeline(tmp_path, monkeypatch)
    assert pc.save_us_prep_contract(contract)["ok"]
    clock = datetime(2026, 12, 1, 8, 30, tzinfo=NY).timestamp()
    assert obs.publish_prep_collection_priority(
        env="practice", scope="scope:epoch", trade_date=DAY,
        rows=rows, contract=contract, base=tmp_path, now_epoch=clock
    )["hot"] == 4
    monkeypatch.setattr(obs, "resolve_locked_scope", lambda **_kw: "scope:epoch")
    initial = canonical_path.read_bytes()
    for evidence in (
        {"ok": False, "reason": "run_not_finished"},
        {"ok": True, "run_id": "foreign-run", "entry_authorized": True},
        {"ok": True, "run_id": contract["run_id"], "entry_authorized": False},
    ):
        monkeypatch.setattr(prep_effective, "check_effective_prep_sources",
                            lambda _day, proof=evidence: proof)
        with pytest.raises(ValueError, match="PREP_LOCK_REUSE_"):
            prep_runner._reuse_verified_same_day_prep(
                trade_date=DAY, env="practice", now_epoch=clock + 1,
                base=str(tmp_path))
        assert canonical_path.read_bytes() == initial


def test_forced_clock_cannot_override_real_practice_frozen_prep(
        monkeypatch):
    """US_FORCE_NOW is an offline replay tool, never a live tier replacement."""
    from trader.us.runner import prep_runner
    monkeypatch.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "1")
    monkeypatch.setattr(prep_runner, "save_us_prep_run",
                        lambda **_kwargs: pytest.fail(
                            "forced live clock must never create a PREP run"))
    actual = prep_runner.run_prep(
        env="practice", offline=False,
        force_now="2026-12-01T08:30:00-05:00",
    )
    assert actual["status"] == "ERROR"
    assert actual["reason"] == "forced_live_clock_not_allowed"
    assert actual["entry_can_proceed"] == 0
    assert actual["exit_can_proceed"] == 1
