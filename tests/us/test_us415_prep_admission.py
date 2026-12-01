"""US415 PREP admission uses epoch-scoped DB evidence, not guessed holdings."""
import json
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from trader.us.entry_timing import opening_observer as observer
from trader.us.prep_contract import _compute_final30_hash


DAY = "2026-12-01"
NY = ZoneInfo("America/New_York")


def _case(tmp_path):
    rows = [{"symbol": f"S{i:02d}", "exchange": "NYSE", "score_final": 100 - i,
             "rank_final30": i + 1, "strategy_owner": "US_STANDARD",
             "entry_style_selected": "ENTRY_PULLBACK"} for i in range(12)]
    contract = {"market": "US", "env": "practice", "trade_date": DAY,
                "contract_ok": True, "entry_can_proceed": 1,
                "run_revision": "c" * 40,
                "final30_hash": _compute_final30_hash({"final30_scored": rows})}
    kwargs = dict(env="practice", scope="account:epoch", trade_date=DAY, rows=rows,
                  contract=contract, base=tmp_path,
                  now_epoch=datetime(2026, 12, 1, 8, 30, tzinfo=NY).timestamp())
    return kwargs


def _prep_path(kw):
    return observer.priority_manifest_path(
        env=kw["env"], scope=kw["scope"], trade_date=kw["trade_date"],
        base=kw["base"]).with_suffix(".prep.json")


def test_prep_rejects_pending_and_keeps_locked_members_immutable(tmp_path, monkeypatch):
    from trader.us.db import repos
    monkeypatch.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "1")
    requested = []
    snapshot = {"held": {"S03"}, "pending": {"S01", "S02"}}
    def read_snapshot(**kw):
        requested.append(kw)
        return snapshot
    monkeypatch.setattr(repos, "load_us_prep_entry_admission_snapshot", read_snapshot)
    kw = _case(tmp_path)
    result = observer.publish_prep_collection_priority(**kw)
    manifest = json.loads(_prep_path(kw).read_text(encoding="utf-8"))
    selected = [row["symbol"] for row in manifest["hot"] + manifest["warm"]]
    assert (result["hot"], result["warm"]) == (4, 4)
    assert requested == [{"symbols": [f"S{i:02d}" for i in range(12)], "trade_date": DAY}]
    assert "S01" not in selected and "S02" not in selected
    assert "S03" not in manifest["hot"]  # held ADD cannot displace fresh NEW
    assert manifest["position_and_quantity_state"] == "DB_EPOCH_PENDING_POSITION_SCREENED"
    assert len(manifest["members"]) == 8
    assert all(m["tier"] in {"HOT", "WARM"} and m["strategy_owner"] == "US_STANDARD"
               and m["eligibility_reason"] == "DB_EPOCH_PENDING_POSITION_SCREENED"
               and isinstance(m["score"], (int, float)) for m in manifest["members"])
    assert manifest["trading_epoch_id"] == "epoch"
    assert manifest["universe_version"] == "US_PREP_COLLECTION_PRIORITY_V2"
    snapshot["pending"] = {"S04"}
    with pytest.raises(ValueError, match="US_PREP_LOCK_CONFLICT"):
        observer.publish_prep_collection_priority(
            **dict(kw, now_epoch=kw["now_epoch"] + 10))
    assert json.loads(_prep_path(kw).read_text(encoding="utf-8")) == manifest


def test_prep_db_or_epoch_failure_fails_closed(tmp_path, monkeypatch):
    from trader.us.db import repos
    monkeypatch.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "1")
    def failed(**kw):
        raise RuntimeError("no_verified_epoch")
    monkeypatch.setattr(repos, "load_us_prep_entry_admission_snapshot", failed)
    kw = _case(tmp_path)
    with pytest.raises(RuntimeError, match="no_verified_epoch"):
        observer.publish_prep_collection_priority(**kw)
    assert not _prep_path(kw).exists()


def test_prep_entry_block_creates_no_normal_entry_candidates(tmp_path, monkeypatch):
    from trader.us.db import repos
    monkeypatch.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "1")
    monkeypatch.setattr(repos, "load_us_prep_entry_admission_snapshot",
                        lambda **kw: (_ for _ in ()).throw(AssertionError("no DB needed")))
    kw = _case(tmp_path)
    kw["contract"]["entry_can_proceed"] = 0
    stats = observer.publish_prep_collection_priority(**kw)
    assert (stats["hot"], stats["warm"]) == (0, 0)
    manifest = json.loads(_prep_path(kw).read_text(encoding="utf-8"))
    assert manifest["hot"] == [] and manifest["warm"] == []


def test_tampered_locked_tier_metadata_fails_verification(tmp_path, monkeypatch):
    from trader.us.db import repos
    monkeypatch.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "1")
    monkeypatch.setattr(repos, "load_us_prep_entry_admission_snapshot",
                        lambda **kw: {"held": set(), "pending": set()})
    kw = _case(tmp_path)
    observer.publish_prep_collection_priority(**kw)
    path = _prep_path(kw)
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest["members"][4]["tier"] = "HOT"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    pairs = observer.standard_entry_pairs(kw["rows"])
    lanes, state = observer.load_preminute_priority(
        env="practice", scope=kw["scope"], trade_date=DAY,
        base=tmp_path, now_epoch=kw["now_epoch"] + 10,
        pairs=pairs, prep_only=True, verified_prep_contract=kw["contract"])
    assert state == "INVALID" and not any(lanes.values())


def test_prep_skips_untradable_new_style_without_changing_rank_policy(
        tmp_path, monkeypatch):
    """Generic/corrupt new BUY cannot use one of the immutable eight slots."""
    from trader.us.db import repos
    monkeypatch.setenv("US_LOCKED_PREP_UNIVERSE_ENABLED", "1")
    monkeypatch.setattr(repos, "load_us_prep_entry_admission_snapshot",
                        lambda **kw: {"held": set(), "pending": set()})
    kw = _case(tmp_path)
    kw["rows"][0]["entry_style_selected"] = "SKIP"
    kw["rows"][1]["entry_style_selected"] = "ENTRY_VCP"
    from trader.us.prep_contract import _compute_final30_hash
    kw["contract"]["final30_hash"] = _compute_final30_hash(
        {"final30_scored": kw["rows"]})
    stats = observer.publish_prep_collection_priority(**kw)
    manifest = json.loads(_prep_path(kw).read_text(encoding="utf-8"))
    selected = [m["symbol"] for m in manifest["members"]]
    assert stats["hot"] == 4 and stats["warm"] == 4
    assert "S00" not in selected
    assert "S01" in selected  # VCP remains an existing supported family
    assert all(m["entry_style"] != "SKIP" for m in manifest["members"])
