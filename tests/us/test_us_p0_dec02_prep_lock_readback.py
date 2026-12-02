"""US P0 PREP: read-after-write is a release gate, not log-only success."""
from __future__ import annotations

from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from trader.us.entry_timing import opening_observer as observer
from trader.us.prep_contract import _compute_final30_hash


DAY = "2026-12-01"


def _case(tmp_path):
    rows = [
        {"symbol": f"Z{i:02d}", "exchange": "NASDAQ",
         "rank_final30": i + 1, "score_final": 99 - i,
         "entry_style_selected": "ENTRY_PULLBACK",
         "strategy_owner": "US_STANDARD"}
        for i in range(8)
    ]
    contract = {
        "market": "US", "env": "practice", "trade_date": DAY,
        "contract_ok": True, "entry_can_proceed": 1,
        "run_revision": "a" * 40,
        "final30_hash": _compute_final30_hash({"final30_scored": rows}),
    }
    return dict(env="practice", scope="account:epoch",
                trade_date=DAY, rows=rows, contract=contract,
                base=tmp_path, now_epoch=datetime(2026, 12, 1, 8, 30,
                    tzinfo=ZoneInfo("America/New_York")).timestamp())


def test_relative_lock_path_is_independent_of_process_working_directory(
        tmp_path, monkeypatch):
    repo = tmp_path / "isolated-project"
    repo.mkdir()
    monkeypatch.setattr(observer, "__file__", str(
        repo / "trader" / "us" / "entry_timing" / "opening_observer.py"
    ))
    args = dict(env="practice", account_scope="account:epoch",
                trade_date=DAY, base="runtime/private")
    monkeypatch.chdir(tmp_path)
    prep = observer.store_path(**args)
    elsewhere = tmp_path / "another-working-directory"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
    reader = observer.store_path(**args)
    assert prep == reader
    assert prep.parent == repo / "runtime" / "private"


def test_prep_verifies_immutable_eight_with_strict_engine_reader(
        tmp_path, monkeypatch):
    monkeypatch.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "0")
    kw = _case(tmp_path)
    stats = observer.publish_prep_collection_priority(**kw)
    assert (stats["hot"], stats["warm"]) == (4, 4)
    lanes, state = observer.load_preminute_priority(
        env=kw["env"], scope=kw["scope"], trade_date=DAY,
        base=tmp_path, now_epoch=kw["now_epoch"],
        pairs=observer.standard_entry_pairs(kw["rows"]), prep_only=True,
        verified_prep_contract=kw["contract"])
    assert state == "PREP_VALID"
    assert len(lanes["HOT"]) == len(lanes["WARM"]) == 4


def test_written_but_unreadable_prep_is_never_reported_as_success(
        tmp_path, monkeypatch):
    monkeypatch.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "0")
    kw = _case(tmp_path)
    monkeypatch.setattr(observer, "load_preminute_priority",
                        lambda **_kw: ({"HOT": [], "WARM": [], "COLD": []},
                                       "INVALID"))
    with pytest.raises(ValueError, match="PREP_LOCK_READBACK_FAILED"):
        observer.publish_prep_collection_priority(**kw)


def test_actual_entry_engine_reader_reopens_persisted_final30_and_lock(
        tmp_path, monkeypatch):
    import json
    from trader.us import runtime_paths as us_paths
    monkeypatch.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "0")
    monkeypatch.setattr(us_paths, "_PROJECT_ROOT", tmp_path)
    kw = _case(tmp_path)
    final30_path = us_paths.us_final30_scored_path(DAY)
    contract_path = us_paths.us_prep_contract_path(DAY)
    final30_path.parent.mkdir(parents=True)
    final30_path.write_text(json.dumps({
        "trade_date": DAY, "env": "practice",
        "final30_scored": kw["rows"],
    }), encoding="utf-8")
    contract_path.write_text(json.dumps(kw["contract"]), encoding="utf-8")
    observer.publish_prep_collection_priority(**kw)
    verified = observer.locked_prep_entry_pairs(
        env="practice", scope=kw["scope"], trade_date=DAY,
        base=tmp_path, now_epoch=kw["now_epoch"],
    )
    assert verified == {(row["symbol"], row["exchange"])
                        for row in kw["rows"]}
    tampered = json.loads(final30_path.read_text(encoding="utf-8"))
    tampered["final30_scored"][0]["symbol"] = "CHANGED"
    final30_path.write_text(json.dumps(tampered), encoding="utf-8")
    with pytest.raises(ValueError, match="US_LOCKED_PREP_SOURCE_INVALID"):
        observer.locked_prep_entry_pairs(
            env="practice", scope=kw["scope"], trade_date=DAY,
            base=tmp_path, now_epoch=kw["now_epoch"],
        )
