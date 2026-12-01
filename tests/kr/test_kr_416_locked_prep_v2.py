"""KR P0 V2: daily immutable PREP universe and canonical BUY admission regression."""
from __future__ import annotations

from datetime import datetime, timedelta
import json
from types import SimpleNamespace

import pytest

from trader.kr import entry_priority_queue as pq
from trader.kr.opening_bar_contract import KST

DAY = "2026-12-01"
SCOPE = "practice:12345678:01"


@pytest.fixture
def prepared(tmp_path, monkeypatch):
    monkeypatch.setattr(pq, "repo_root", lambda: tmp_path)
    monkeypatch.setattr(pq, "_current_sha", lambda: "a" * 40)
    monkeypatch.setenv("KR_LOCKED_PREP_UNIVERSE_ENABLED", "1")
    monkeypatch.setenv("KR_PREP_COLLECTION_PRIORITY_ENABLED", "1")
    target = pq.final30_path(DAY)
    target.parent.mkdir(parents=True)
    rows = [
        {
            "code": f"{i:06d}", "name": f"STOCK_{i:02d}",
            "rank_final30": i,
            "entry_style_selected": "ENTRY_PULLBACK",
            "pullback_score": 100 - i,
        } for i in range(1, 31)
    ]
    target.write_text(json.dumps({
        "trade_date": DAY, "market": "KR", "env": "practice",
        "as_of": "2026-11-30", "rows": rows,
    }), encoding="utf-8")
    target.with_name("prep_contract.json").write_text(json.dumps({
        "trade_date": DAY, "market": "KR", "env": "practice",
        "contract_ok": True, "trade_can_proceed": True, "final30_rows": 30,
        "actual_as_of": "2026-11-30", "expected_as_of": "2026-11-30",
        "contract_hash": "same-day-final30", "prep_run_id": "prep-001",
    }), encoding="utf-8")
    morning = datetime(2026, 12, 1, 8, 10, tzinfo=KST)
    published = pq.publish_prep_collection(date=DAY, account_scope=SCOPE, now=morning)
    assert published["state"] == "PREP_COLLECTION_PUBLISHED"
    return target, published


def at(h, m):
    return datetime(2026, 12, 1, h, m, tzinfo=KST)


def test_lock_contains_exact_prep_members_metadata_and_universe_hash(prepared):
    _, published = prepared
    assert len(published["hot"]) == 5
    assert len(published["warm"]) == 5
    assert not set(published["hot"]) & set(published["warm"])
    locked = pq.load_prep_collection(date=DAY, account_scope=SCOPE, now=at(9, 30))
    assert locked["state"] == "PREP_COLLECTION_ACTIVE"
    assert locked["universe_hash"] == published["universe_hash"]
    assert [r["tier"] for r in locked["selected_records"]] == ["HOT"] * 5 + ["WARM"] * 5
    assert locked["selected_records"][0]["name"] == "STOCK_01"
    assert locked["selected_records"][0]["entry_style_selected"] == "ENTRY_PULLBACK"
    raw = json.loads(pq.prep_collection_path(DAY, SCOPE).read_text())
    assert raw["immutable"] and raw["market"] == "KR"
    assert raw["epoch"] == "01" and raw["prep_run_id"] == "prep-001"
    assert raw["is_order_authorization"] is False


def test_restart_afternoon_and_pb1_attempt_cannot_override_fixed_tiers(prepared):
    _, published = prepared
    original = pq.prep_collection_path(DAY, SCOPE).read_bytes()
    before = at(9, 0)
    assert pq.collection_priorities(date=DAY, account_scope=SCOPE, now=before)["hot"] == published["hot"]
    later = at(14, 20)
    attempt = pq.publish_pb1_priority(
        date=DAY, account_scope=SCOPE,
        eligible_codes=["000030", "000029"], now=later,
    )
    assert attempt["state"] == "PUBLISHED"
    assert attempt["source"] == "IMMUTABLE_PREP"
    for resolver in (pq.collection_priorities, pq.observer_collection_priorities):
        observed = resolver(date=DAY, account_scope=SCOPE, now=later)
        assert observed["hot"] == published["hot"]
        assert observed["warm"] == published["warm"]
        assert observed["universe_hash"] == published["universe_hash"]
    again = pq.publish_prep_collection(date=DAY, account_scope=SCOPE, now=later)
    assert again["state"] == "PREP_COLLECTION_ALREADY_LOCKED"
    assert pq.prep_collection_path(DAY, SCOPE).read_bytes() == original


def test_lock_is_not_lost_after_180_seconds_and_cold_never_admitted(prepared):
    _, published = prepared
    assert pq.locked_new_entry_reason(date=DAY, account_scope=SCOPE,
                                      code=published["warm"][0], now=at(12, 30)) is None
    assert pq.locked_new_entry_reason(date=DAY, account_scope=SCOPE,
                                      code="000030", now=at(12, 30)) == "KR_PREP_LOCK_OUTSIDE_HOT_WARM"
    assert len(pq.locked_prep_entry_codes(date=DAY, account_scope=SCOPE, now=at(15, 0))) == 10


def test_fail_closed_on_tamper_without_reselection_or_replacement(prepared):
    path, published = prepared
    source = pq.prep_collection_path(DAY, SCOPE)
    raw = json.loads(source.read_text())
    raw["warm"] = ["000030"]  # invalid without signed hash/selected membership
    source.write_text(json.dumps(raw))
    assert pq.observer_collection_priorities(date=DAY, account_scope=SCOPE,
                                             now=at(10, 0))["hot"] == []
    assert pq.locked_new_entry_reason(date=DAY, account_scope=SCOPE,
                                      code=published["hot"][0],
                                      now=at(10, 0)) == "KR_PREP_LOCK_MISSING_OR_INVALID"
    assert pq.publish_prep_collection(date=DAY, account_scope=SCOPE,
                                      now=at(11, 0))["state"] == "PREP_COLLECTION_LOCK_INVALID"
    assert json.loads(source.read_text())["warm"] == ["000030"]
    # Even a correctly checksummed PREP cannot survive a changed Final30 source.
    # Mutate the source after lock: it MUST NOT automatically generate new slots.
    path.write_text(path.read_text() + "\n")
    assert pq.locked_prep_entry_codes(date=DAY, account_scope=SCOPE, now=at(12, 0)) == frozenset()


def test_cross_account_clock_and_opening_window_are_rejected(prepared):
    _, published = prepared
    code = published["hot"][0]
    assert pq.locked_new_entry_reason(date=DAY, account_scope=SCOPE, code=code,
                                      now=at(9, 29)) == "KR_PREP_LOCK_OPENING_30MIN"
    assert pq.locked_new_entry_reason(date=DAY, account_scope=SCOPE, code=code,
                                      now=at(9, 30)) is None
    assert pq.locked_new_entry_reason(date=DAY, account_scope="practice:99999999:01",
                                      code=code, now=at(10, 0)) == "KR_PREP_LOCK_MISSING_OR_INVALID"
    assert pq.locked_new_entry_reason(date=DAY, account_scope=SCOPE, code=code,
                                      now=at(10, 0) + timedelta(days=1)) == "KR_PREP_LOCK_CLOCK_INVALID"


def test_final_canonical_pre_submit_rejects_outside_member(prepared, monkeypatch):
    from trader import account_state
    from trader.pb1_engine import PB1Engine

    monkeypatch.setattr(account_state, "get_account_key", lambda env: SCOPE)
    engine = PB1Engine.__new__(PB1Engine)
    engine.env = "practice"
    engine._today = DAY
    engine._now_kst = at(10, 0)
    engine.STRATEGY_NAME = "pb1_pullback_close"
    candidate = SimpleNamespace(code="000030", features={})
    decision = engine._resolve_entry_pre_submit(
        cf=candidate, stage="PB1-AM", order_price=10000, order_type="LIMIT"
    )
    assert not decision.ok
    assert decision.blocking_stage == "pre_submit_prep_lock"
    assert decision.reason_codes == ["KR_PREP_LOCK_OUTSIDE_HOT_WARM"]


def test_observer_has_no_intraday_cold_or_tier_mutation_in_locked_mode():
    from pathlib import Path
    source = Path("scripts/kr_opening_observer.py").read_text()
    assert "if not locked_mode() and os.getenv(\"KR_DYNAMIC_COLLECTION_PRIORITY_ENABLED\"" in source
    assert "if (not locked_mode() and not selected" in source
    assert "if not locked_mode():\n                    promotion.observe" in source

def test_locked_collects_until_full_regular_close_and_preserves_legacy_cutoff(prepared):
    from scripts import kr_opening_observer as observer
    from datetime import time as dtime

    assert observer.collection_session_close() == dtime(15, 30)
    assert pq.locked_new_entry_reason(date=DAY, account_scope=SCOPE,
                                      code="000006", now=at(15, 29)) is None


def test_locked_prep_practice_activation_is_real_shell_exports():
    from pathlib import Path
    source = Path("scripts/wsl/kr-entry-timing-activation.sh").read_text()
    assert 'export KR_LOCKED_PREP_UNIVERSE_ENABLED="${KR_LOCKED_PREP_UNIVERSE_ENABLED:-1}"' in source
    assert "export KR_DYNAMIC_COLLECTION_PRIORITY_ENABLED=0\n" in source
    assert "export KR_COLD_DISCOVERY_ENABLED=0\n" in source
    assert 'export KR_PB1_OPENING_OBSERVER_ENABLED="${KR_PB1_OPENING_OBSERVER_ENABLED:-1}"' in source
