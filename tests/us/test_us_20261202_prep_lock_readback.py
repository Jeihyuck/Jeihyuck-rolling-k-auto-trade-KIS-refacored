"""US P0 locked PREP source/readback acceptance, without KIS or Supabase.

The PREP write and actual canonical BUY reader must agree across working
directories, observer-disabled startup, account/epoch, and tampered metadata.
"""
from __future__ import annotations

from datetime import datetime
import json
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from trader.us.entry_timing import opening_observer as observer
from trader.us.prep_contract import _compute_final30_hash


DAY = "2026-12-01"
NY = ZoneInfo("America/New_York")


def _fixture(tmp_path, monkeypatch):
    from trader.us.db import repos
    from trader.us import path_contract
    rows = [
        {"symbol": f"X{i:02d}", "exchange": "NYSE",
         "score_final": float(90 - i), "rank_final30": i + 1,
         "strategy_owner": "US_STANDARD",
         "entry_style_selected": "ENTRY_PULLBACK"}
        for i in range(12)
    ]
    contract = {
        "market": "US", "env": "practice", "trade_date": DAY,
        "contract_ok": True, "entry_can_proceed": 1,
        "run_revision": "a" * 40,
        "final30_hash": _compute_final30_hash({"final30_scored": rows}),
    }
    contract_path = tmp_path / "prep_contract.json"
    final_path = tmp_path / "final30_scored.json"
    contract_path.write_text(json.dumps(contract), encoding="utf-8")
    final_path.write_text(json.dumps({
        "env": "practice", "trade_date": DAY, "final30_scored": rows,
    }), encoding="utf-8")
    monkeypatch.setattr(path_contract, "us_prep_contract_path", lambda _date: contract_path)
    monkeypatch.setattr(path_contract, "us_final30_scored_path", lambda _date: final_path)
    monkeypatch.setattr(repos, "load_us_prep_entry_admission_snapshot",
                        lambda **kw: {"held": set(), "pending": set()})
    monkeypatch.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "1")
    clock = datetime(2026, 12, 1, 8, 30, tzinfo=NY).timestamp()
    kwargs = dict(env="practice", scope="scope:epoch",
                  trade_date=DAY, rows=rows, contract=contract,
                  base=tmp_path, now_epoch=clock)
    return kwargs, clock


def test_default_us_private_path_is_absolute_and_cwd_independent(monkeypatch, tmp_path):
    first = observer.store_path(
        env="practice", account_scope="scope:epoch", trade_date=DAY)
    monkeypatch.chdir(tmp_path)
    second = observer.store_path(
        env="practice", account_scope="scope:epoch", trade_date=DAY)
    manifest = observer.priority_manifest_path(
        env="practice", scope="scope:epoch", trade_date=DAY)
    assert first.is_absolute() and first == second
    assert first.parent == Path(observer.__file__).resolve().parents[3] / "runtime/private"
    assert manifest.parent == first.parent


def test_scope_resolution_does_not_require_observer_env(monkeypatch):
    from trader.db import trading_epoch
    from trader.us.utils import session_guard
    monkeypatch.delenv("US_ENTRY_WINDOW_SCOPE", raising=False)
    monkeypatch.setattr(trading_epoch, "active_trading_epoch_id",
                        lambda **kw: "test-epoch")
    monkeypatch.setattr(session_guard, "_child_fence_scope",
                        lambda env: {"env": env, "account_digest": "abc"})
    correct = str({"env": "practice", "account_digest": "abc"}) + ":test-epoch"
    assert observer.resolve_locked_scope(env="practice") == correct
    assert observer.resolve_locked_scope(env="practice", supplied_scope=correct) == correct
    with pytest.raises(ValueError, match="PREP_LOCK_ACCOUNT_OR_EPOCH_MISMATCH"):
        observer.resolve_locked_scope(env="practice", supplied_scope="other:epoch")
    with pytest.raises(ValueError, match="PREP_LOCK_PRACTICE_ONLY"):
        observer.resolve_locked_scope(env="live")


def test_prep_writes_and_canonical_buy_reader_roundtrips_exact_eight(tmp_path, monkeypatch):
    kw, clock = _fixture(tmp_path, monkeypatch)
    stats = observer.publish_prep_collection_priority(**kw)
    frozen = observer.locked_prep_entry_pairs(
        env="practice", scope=kw["scope"], trade_date=DAY,
        base=tmp_path, now_epoch=clock + 1,
    )
    assert len(frozen) == stats["hot"] + stats["warm"] == 8
    assert frozen == {(f"X{i:02d}", "NYSE") for i in range(8)}
    # Observer availability never affects admission to immutable lock.
    monkeypatch.setenv("US_OPENING_OBSERVER_ENABLED", "0")
    assert observer.locked_prep_entry_pairs(
        env="practice", scope=kw["scope"], trade_date=DAY,
        base=tmp_path, now_epoch=clock + 2,
    ) == frozen
    with pytest.raises(ValueError):
        observer.locked_prep_entry_pairs(
            env="practice", scope="different-account:epoch",
            trade_date=DAY, base=tmp_path, now_epoch=clock + 2,
        )


def test_corrupt_prep_members_and_stale_day_never_grant_buy(tmp_path, monkeypatch):
    kw, clock = _fixture(tmp_path, monkeypatch)
    observer.publish_prep_collection_priority(**kw)
    path = observer.priority_manifest_path(
        env="practice", scope=kw["scope"], trade_date=DAY,
        base=tmp_path).with_suffix(".prep.json")
    original = json.loads(path.read_text(encoding="utf-8"))
    corrupted = json.loads(json.dumps(original))
    corrupted["members"][0]["score"] = 999.0
    path.write_text(json.dumps(corrupted), encoding="utf-8")
    with pytest.raises(ValueError, match="US_LOCKED_PREP_NOT_VERIFIED"):
        observer.locked_prep_entry_pairs(
            env="practice", scope=kw["scope"],
            trade_date=DAY, base=tmp_path, now_epoch=clock + 1)
    path.write_text(json.dumps(original), encoding="utf-8")
    with pytest.raises(ValueError, match="US_LOCKED_PREP_NOT_VERIFIED"):
        observer.locked_prep_entry_pairs(
            env="practice", scope=kw["scope"], trade_date=DAY,
            base=tmp_path,
            now_epoch=datetime(2026, 12, 2, 8, 30, tzinfo=NY).timestamp(),
        )


def test_writer_cannot_report_success_when_canonical_tier_readback_fails(
        tmp_path, monkeypatch):
    kw, _ = _fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(
        observer, "load_preminute_priority",
        lambda **_kwargs: ({"HOT": [], "WARM": [], "COLD": []}, "INVALID"),
    )
    with pytest.raises(ValueError, match="PREP_LOCK_READBACK_FAILED"):
        observer.publish_prep_collection_priority(**kw)



@pytest.mark.parametrize(("field", "bad_value", "expected"), [
    ("schema", "BAD_SCHEMA", "PREP_LOCK_SCHEMA_INVALID"),
    ("trade_date", "2026-11-30", "PREP_LOCK_DATE_MISMATCH"),
    ("trading_epoch_id", "other-epoch", "PREP_LOCK_EPOCH_MISMATCH"),
    ("scope_sha256", "bad-account", "PREP_LOCK_ACCOUNT_MISMATCH"),
    ("final30_digest", "bad-final30", "PREP_LOCK_FINAL30_HASH_MISMATCH"),
    ("prep_contract_hash", "bad-contract", "PREP_LOCK_CONTRACT_HASH_MISMATCH"),
    ("member_digest", "bad-members", "PREP_LOCK_MEMBER_HASH_MISMATCH"),
    ("expires_epoch", 1.0, "PREP_LOCK_EXPIRED"),
])
def test_locked_prep_failure_is_typed_and_never_falls_back_to_cold(
        tmp_path, monkeypatch, field, bad_value, expected):
    kw, clock = _fixture(tmp_path, monkeypatch)
    observer.publish_prep_collection_priority(**kw)
    path = observer.priority_manifest_path(
        env="practice", scope=kw["scope"], trade_date=DAY,
        base=tmp_path,
    ).with_suffix(".prep.json")
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload[field] = bad_value
    path.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValueError, match=expected):
        observer.locked_prep_entry_pairs(
            env="practice", scope=kw["scope"], trade_date=DAY,
            base=tmp_path, now_epoch=clock + 1,
        )


def test_missing_prep_lock_is_typed_and_never_grants_buy(tmp_path, monkeypatch):
    kw, clock = _fixture(tmp_path, monkeypatch)
    observer.publish_prep_collection_priority(**kw)
    path = observer.priority_manifest_path(
        env="practice", scope=kw["scope"], trade_date=DAY,
        base=tmp_path,
    ).with_suffix(".prep.json")
    path.unlink()
    with pytest.raises(ValueError, match="PREP_LOCK_FILE_MISSING"):
        observer.locked_prep_entry_pairs(
            env="practice", scope=kw["scope"], trade_date=DAY,
            base=tmp_path, now_epoch=clock + 1,
        )



@pytest.mark.parametrize(("change", "expected"), [
    ("remove", "PREP_LOCK_FILE_MISSING"),
    ("date", "PREP_LOCK_DATE_MISMATCH"),
    ("final30_hash", "PREP_LOCK_FINAL30_HASH_MISMATCH"),
    ("schema", "PREP_LOCK_SCHEMA_INVALID"),
])
def test_prep_source_failures_are_classified_before_any_buy(
        tmp_path, monkeypatch, change, expected):
    kw, clock = _fixture(tmp_path, monkeypatch)
    observer.publish_prep_collection_priority(**kw)
    path = tmp_path / "final30_scored.json"
    if change == "remove":
        path.unlink()
    elif change == "schema":
        path.write_text("not valid JSON", encoding="utf-8")
    else:
        original = json.loads(path.read_text(encoding="utf-8"))
        if change == "date":
            original["trade_date"] = "2026-11-30"
        else:
            original["final30_scored"][0]["symbol"] = "ALTERED"
        path.write_text(json.dumps(original), encoding="utf-8")
    with pytest.raises(ValueError, match=expected):
        observer.locked_prep_entry_pairs(
            env="practice", scope=kw["scope"], trade_date=DAY,
            base=tmp_path, now_epoch=clock + 1,
        )



def test_prep_observer_child_inputs_share_repo_root_after_cwd_switch(
        tmp_path, monkeypatch):
    from types import SimpleNamespace
    import subprocess
    root = tmp_path / "repository"
    root.mkdir()
    nested = tmp_path / "unrelated-cwd"
    nested.mkdir()
    monkeypatch.setattr(observer, "_US_PROJECT_ROOT", root)
    monkeypatch.chdir(nested)
    spawned = []

    def fake_popen(args, **kwargs):
        import os
        # Popen receives an open stream whose .name is an integer FD on WSL.
        # Inspect the target *before* start_prep_observer closes the stream.
        log_path = os.readlink(f"/proc/self/fd/{kwargs['stdout'].fileno()}")
        spawned.append((args, kwargs, log_path))
        return SimpleNamespace(pid=999)

    monkeypatch.setattr(subprocess, "Popen", fake_popen)
    rows = [{"symbol": "X00", "exchange": "NYSE"}]
    launched = observer.start_prep_observer(
        env="practice", scope="scope:epoch", trade_date=DAY,
        rows=rows, now_et=datetime(2026, 12, 1, 8, 30, tzinfo=NY),
    )
    assert launched.pid == 999 and len(spawned) == 1
    args, kwargs, log_path = spawned[0]
    watchlist_path = Path(args[args.index("--watchlist-file")+1])
    assert watchlist_path.is_absolute()
    assert watchlist_path.parent == root / "runtime/private"
    assert json.loads(watchlist_path.read_text(encoding="utf-8")) == rows
    assert Path(log_path).parent == root / "runtime/logs"
    assert kwargs["env"]["US_KIS_ORDER_ALLOWED"] == "0"
