"""KR P0-C: authenticated minute wake scopes computation, not order permission."""
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path

from trader.kr.event_scoped_entry_workset import event_scoped_new_buy_codes
from trader.kr.opening_bar_contract import KST


DAY = "2026-12-03"
NOW = datetime(2026, 12, 3, 10, 6, 5, tzinfo=KST)
ACCOUNT = "practice:test:01"
HASH = sha256(ACCOUNT.encode()).hexdigest()[:20]
CODES = ["000001", "000002", "000003"]
TIERS = {"000001": "HOT", "000002": "WARM", "000003": "WARM"}
PROOF = "a" * 64


def wake(codes=("000002",), **overrides):
    body = {
        "env": "practice", "owner": "PB1", "trade_date": DAY,
        "account_scope_hash": HASH, "is_order_authorization": False,
        "events": [
            {"code": code, "tier": TIERS.get(code, "WARM"),
             "bar_ts": (NOW - timedelta(seconds=65)).isoformat(),
             "proof_sha256": PROOF, "trading_epoch_id": "active-epoch",
             "is_order_authorization": False}
            for code in codes
        ],
    }
    body.update(overrides)
    return json.dumps(body)


def select(raw):
    return event_scoped_new_buy_codes(
        locked_codes=CODES, locked_tiers=TIERS, raw_wake=raw,
        date=DAY, now=NOW, scope_hash=HASH, current_epoch="active-epoch",
    )


def test_strict_verified_wake_only_filters_existing_locked_members():
    remaining, result = select(wake(("000003", "000001")))
    assert remaining == ["000001", "000003"]
    assert result["mode"] == "EVENT_SCOPED"
    assert result["is_order_authorization"] is False
    assert CODES == ["000001", "000002", "000003"]


def test_no_wake_keeps_original_full_prep_order():
    assert select(None)[0] == CODES
    assert select(None)[1]["mode"] == "FULL_FALLBACK"


def test_cross_account_and_foreign_owner_never_narrow_work():
    assert select(wake(account_scope_hash="different"))[0] == CODES
    assert select(wake(owner="KR_INFINITE"))[0] == CODES
    assert select(wake(env="real"))[0] == CODES


def test_missing_epoch_or_aged_and_future_bars_cannot_narrow_work():
    assert event_scoped_new_buy_codes(
        locked_codes=CODES, locked_tiers=TIERS, raw_wake=wake(),
        date=DAY, now=NOW, scope_hash=HASH, current_epoch=None,
    )[0] == CODES
    for age in (59, 181, -1):
        bad_event = json.loads(wake())
        bad_event["events"][0]["bar_ts"] = (
            NOW - timedelta(seconds=age)).isoformat()
        assert select(json.dumps(bad_event))[0] == CODES


def test_invalid_or_mixed_event_batch_falls_back_entirely():
    for code in ("122630", "999999"):
        assert select(wake(("000001", code)))[0] == CODES
    event = json.loads(wake())
    event["events"][0]["tier"] = "WARM"
    assert select(json.dumps(event)) == (["000002"], {
        "mode": "EVENT_SCOPED", "reason": "VERIFIED_NATIVE_MINUTE_HINT",
        "events": 1, "is_order_authorization": False,
    })
    event["events"][0]["proof_sha256"] = "broken"
    assert select(json.dumps(event))[0] == CODES


def test_tier_mismatch_and_untrusted_json_keeps_full_workset():
    bad = json.loads(wake(("000001",)))
    bad["events"][0]["tier"] = "WARM"
    assert select(json.dumps(bad))[0] == CODES
    assert select("{invalid")[0] == CODES
    assert select(wake(events=[]))[0] == CODES
    assert select(wake(is_order_authorization=True))[0] == CODES


def test_runner_and_engine_scope_are_non_authorizing_and_guarded():
    root = Path(__file__).resolve().parents[2]
    engine = (root / "trader" / "pb1_engine.py").read_text("utf-8")
    runner = (root / "trader" / "pb1_runner.py").read_text("utf-8")
    priority = (root / "trader" / "kr" / "entry_priority_queue.py").read_text("utf-8")
    start = engine.index('if _locked_scan["state"] == "PREP_LOCK_SCAN_ACTIVE"')
    end = engine.index('scan_source = "final30_locked_hot_warm"', start)
    body = engine[start:end]
    assert "event_scoped_new_buy_codes" in body
    assert "KR_P0_EVENT_SCOPED_ENTRY_ENABLED" in body
    assert "canonical_authority=PB1_SINGLE_WRITER" in body
    assert "_locked_scan.get(\"epoch\")" in body
    assert "account_scope_hash" in runner
    assert '"tiers": {code:' in priority


def test_default_enabled_but_explicit_zero_opt_out_keeps_canonical_full_competition():
    engine = (Path(__file__).resolve().parents[2] / "trader" / "pb1_engine.py").read_text("utf-8")
    first = engine.index("_kr_p0_wake_shadow_codes = None")
    entry_branch = engine.index('if self.phase in {"entry", "pm_entry"}:', first)
    assert first < entry_branch
    assert 'KR_P0_EVENT_SCOPED_ENTRY_ENABLED", "1"' in engine
    assert "action=FULL_CANONICAL_EVALUATION" in engine
    assert "_kr_p0_wake_shadow_codes = _wake_allowed" in engine
    assert 'if _kr_p0_wake_shadow_codes is not None:' in engine
    assert "risk_and_order_parity=NOT_PROVEN" in engine
    assert engine.index("if _kr_p0_event_enabled:") < engine.index(
        "scan_members = [m for m in scan_members", engine.index("if _kr_p0_event_enabled:")
    )


def test_native_wake_from_prior_or_unknown_epoch_never_narrows_current_prep():
    older = json.loads(wake())
    older["events"][0]["trading_epoch_id"] = "prior-epoch"
    assert select(json.dumps(older))[0] == CODES
    del older["events"][0]["trading_epoch_id"]
    assert select(json.dumps(older))[0] == CODES


def test_native_wake_epoch_is_preserved_end_to_end_not_inferred_from_current_lock():
    root = Path(__file__).resolve().parents[2]
    source = (root / "trader" / "kr" / "locked_minute_events.py").read_text("utf-8")
    runner = (root / "trader" / "pb1_runner.py").read_text("utf-8")
    consumer = (root / "trader" / "kr" / "event_scoped_entry_workset.py").read_text("utf-8")
    assert '"trading_epoch_id": lock["epoch"]' in source
    assert '"trading_epoch_id", "is_order_authorization"' in runner
    assert 'event.get("trading_epoch_id") != current_epoch' in consumer


def test_event_scope_always_retains_full_rank_and_slot_competition():
    from trader.kr.event_scoped_entry_workset import preserves_full_competitor_set as proven

    original = [f"{n:06d}" for n in range(1, 11)]
    # Every symbol may have a different current KIS quote; the unnotified
    # highest-scoring competitor must remain eligible for the same slots.
    assert proven(canonical_locked_codes=original,
                  scoped_codes=["000001"]) is False
    assert proven(canonical_locked_codes=original,
                  scoped_codes=["000001", "000009"]) is False
    assert proven(canonical_locked_codes=original,
                  scoped_codes=list(reversed(original))) is True
    assert proven(canonical_locked_codes=["000001"],
                  scoped_codes=["000001"]) is True
    assert proven(canonical_locked_codes=original,
                  scoped_codes=original + [original[0]]) is False
    assert proven(canonical_locked_codes=original,
                  scoped_codes=original[:-1] + ["999999"]) is False


def test_enabled_event_scope_still_fails_closed_on_unnotified_competitor():
    engine = (Path(__file__).resolve().parents[2] / "trader/pb1_engine.py").read_text("utf-8")
    start = engine.index('if _kr_p0_event_enabled:')
    end = engine.index('logger.info(\n                        "[KR_P0][ENTRY_EVENT_SCOPE]', start)
    block = engine[start:end]
    assert "preserves_full_competitor_set(" in block
    assert "if _competition_identical:" in block
    assert "action=FULL_CANONICAL_EVALUATION" in block
    assert "_kr_p0_wake_shadow_codes = _wake_allowed" in block
