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
    monkeypatch.setattr(pq, "_verified_active_epoch", lambda **kw: "epoch-practice-001")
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
    published = pq.publish_prep_collection(date=DAY, account_scope=SCOPE, now=morning, prep_run_id="prep-001", eligibility_proof={"verified": True, "reason": "test_verified_broker_ledger", "excluded_codes": [], "is_order_authorization": False})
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
    assert raw["account_product_code"] == "01"
    assert raw["epoch"] == "epoch-practice-001" and raw["prep_run_id"] == "prep-001"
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
    again = pq.publish_prep_collection(date=DAY, account_scope=SCOPE, now=later, prep_run_id="prep-001", eligibility_proof={"verified": True, "reason": "test_verified_broker_ledger", "excluded_codes": [], "is_order_authorization": False})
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
                                      now=at(11, 0), prep_run_id="prep-001", eligibility_proof={"verified": True, "reason": "test_verified_broker_ledger", "excluded_codes": [], "is_order_authorization": False})["state"] == "PREP_COLLECTION_LOCK_INVALID"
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

def _native_proof(code, stamp, *, conflicts=None):
    return {
        "code": code, "env": "practice", "trade_date": DAY,
        "source": "KIS_FHKST03010200", "sha256": "native-attested-proof",
        "bars": [{"date": DAY, "time": stamp.strftime("%H%M%S"),
                  "timestamp": stamp.isoformat(), "open": 100, "high": 101,
                  "low": 99, "close": 100, "volume": 10}],
        "source_conflicts": conflicts or [],
    }


def test_warm_completed_minute_is_published_without_hot_promotion(prepared, monkeypatch):
    from trader.kr import locked_minute_events as events
    _, locked = prepared
    warm = locked["warm"][0]
    stamp = at(9, 30)
    observed = at(9, 31) + timedelta(seconds=8)
    proof = _native_proof(warm, stamp)
    monkeypatch.setattr(events, "load_opening_proof", lambda **kw: proof)
    before = pq.prep_collection_path(DAY, SCOPE).read_bytes()
    result = events.publish_completed_minute(
        date=DAY, account_scope=SCOPE, code=warm,
        observed_at=observed, proof=proof)
    assert result["state"] == "PUBLISHED" and result["tier"] == "WARM"
    assert result["is_order_authorization"] is False
    seen = {}
    events_read = events.read_new_verified_events(
        date=DAY, account_scope=SCOPE, now=observed, seen=seen)
    assert len(events_read) == 1
    assert events_read[0]["code"] == warm
    assert events_read[0]["tier"] == "WARM"
    seen[warm] = events_read[0]["bar_ts"]
    assert events.read_new_verified_events(
        date=DAY, account_scope=SCOPE, now=observed, seen=seen) == []
    assert events.publish_completed_minute(
        date=DAY, account_scope=SCOPE, code=warm,
        observed_at=observed, proof=proof)["state"] == "UNCHANGED"
    assert pq.prep_collection_path(DAY, SCOPE).read_bytes() == before


def test_event_never_admits_cold_unfinished_or_conflicting_bar(prepared):
    from trader.kr import locked_minute_events as events
    _, locked = prepared
    now = at(9, 31)
    stamp = at(9, 30)
    warm = locked["warm"][0]
    assert events.publish_completed_minute(
        date=DAY, account_scope=SCOPE, code="000030",
        observed_at=now, proof=_native_proof("000030", stamp))["state"] == "OUTSIDE_LOCK"
    assert events.publish_completed_minute(
        date=DAY, account_scope=SCOPE, code=warm,
        observed_at=now, proof=_native_proof(warm, at(9, 31)))["state"] == "DATA_WAIT"
    assert events.publish_completed_minute(
        date=DAY, account_scope=SCOPE, code=warm,
        observed_at=now, proof=_native_proof(warm, stamp, conflicts=[stamp.isoformat()]))["state"] == "UNVERIFIED_PROOF"
    assert events.publish_completed_minute(
        date=DAY, account_scope=SCOPE, code=warm,
        observed_at=at(9, 29), proof=_native_proof(warm, at(9, 28)))["state"] == "OUT_OF_SCOPE"


def test_minute_event_scope_and_integrity_cannot_trigger_new_buy(prepared, monkeypatch):
    from trader.kr import locked_minute_events as events
    _, locked = prepared
    code = locked["hot"][0]
    now = at(9, 31) + timedelta(seconds=5)
    proof = _native_proof(code, at(9, 30))
    monkeypatch.setattr(events, "load_opening_proof", lambda **kw: proof)
    assert events.publish_completed_minute(
        date=DAY, account_scope=SCOPE, code=code, observed_at=now, proof=proof)["state"] == "PUBLISHED"
    assert events.read_new_verified_events(
        date=DAY, account_scope="practice:87654321:01", now=now, seen={}) == []
    path = events.event_path(date=DAY, account_scope=SCOPE)
    raw = json.loads(path.read_text(encoding="utf-8"))
    raw["events"][code]["bar_ts"] = at(9, 28).isoformat()
    path.write_text(json.dumps(raw))
    assert events.read_new_verified_events(
        date=DAY, account_scope=SCOPE, now=now, seen={}) == []
    assert events.publish_completed_minute(
        date=DAY, account_scope=SCOPE, code=code,
        observed_at=now + timedelta(minutes=1), proof=_native_proof(code, at(9, 31))
    )["state"] == "EVENT_STORE_UNTRUSTED"


def test_native_proof_readback_must_match_event_and_be_fresh(prepared, monkeypatch):
    from trader.kr import locked_minute_events as events
    _, locked = prepared
    code = locked["hot"][0]
    now = at(9, 31) + timedelta(seconds=8)
    proof = _native_proof(code, at(9, 30))
    assert events.publish_completed_minute(
        date=DAY, account_scope=SCOPE, code=code, observed_at=now,
        proof=proof)["state"] == "PUBLISHED"
    monkeypatch.setattr(events, "load_opening_proof", lambda **kw: None)
    assert events.read_new_verified_events(
        date=DAY, account_scope=SCOPE, now=now, seen={}) == []
    monkeypatch.setattr(events, "load_opening_proof",
                        lambda **kw: {**proof, "sha256": "changed-after-save"})
    assert events.read_new_verified_events(
        date=DAY, account_scope=SCOPE, now=now, seen={}) == []
    monkeypatch.setattr(events, "load_opening_proof", lambda **kw: proof)
    assert events.read_new_verified_events(
        date=DAY, account_scope=SCOPE, now=at(9, 34), seen={}) == []


def test_minute_wake_shortens_idle_but_never_authorizes_order():
    from trader.kr.quote_wake import QuoteWakeState, wait_for_quote_wake
    current = at(9, 31) + timedelta(seconds=5)
    calls = []
    elapsed = [0.0]
    def probe():
        calls.append("minute")
        return {"code": "000006", "kind": "LOCKED_COMPLETED_MINUTE",
                "latest_bar_ts": at(9, 30).isoformat(),
                "is_order_authorization": False}
    wake = wait_for_quote_wake(
        targets=[], state=QuoteWakeState(), seconds=10,
        session_end=at(10, 0),
        now=lambda: current + timedelta(seconds=elapsed[0]),
        monotonic=lambda: elapsed[0],
        sleep=lambda t: elapsed.__setitem__(0, elapsed[0] + t),
        minute_probe=probe,
    )
    assert wake and wake["kind"] == "LOCKED_COMPLETED_MINUTE"
    assert wake["is_order_authorization"] is False
    assert calls == ["minute"] and elapsed[0] == 0


def test_minute_event_does_not_preempt_protective_sell_wake():
    from trader.kr.quote_wake import QuoteWakeState, wait_for_quote_wake
    now = at(9, 31)
    protective = {"code": "000001", "kind": "PROTECTIVE_HARD_STOP_HINT",
                  "is_order_authorization": False}
    order = []
    result = wait_for_quote_wake(
        targets=[], state=QuoteWakeState(), seconds=3,
        session_end=at(10, 0), now=lambda: now,
        monotonic=lambda: 0.0, sleep=lambda t: None,
        protective_targets=[protective],
        protective_probe=lambda *_: (order.append("protect"), protective)[1],
        minute_probe=lambda: order.append("minute"),
    )
    assert result == protective
    assert order == ["protect"]


def test_minute_bus_has_no_order_api_and_pb1_runner_uses_serial_writer():
    from pathlib import Path
    bus = Path("trader/kr/locked_minute_events.py").read_text()
    observer = Path("scripts/kr_opening_observer.py").read_text()
    runner = Path("trader/pb1_runner.py").read_text()
    assert "get_intraday_candles_today" not in bus
    assert "submit_order" not in bus
    assert "place_order" not in bus
    assert "publish_completed_minute(" in observer
    assert "minute_probe=_kr416_minute_probe" in runner
    assert "try_acquire_lock(lock_conn" in runner
    assert "run_once(" in runner

def test_prep_missing_broker_eligibility_rejects_initial_lock(tmp_path, monkeypatch):
    path, _ = None, None
    # Reuse verified fixture state without the original lock to exercise a
    # fresh PREP attempt that must be blocked on unknown account evidence.
    monkeypatch.setattr(pq, "repo_root", lambda: tmp_path)
    monkeypatch.setattr(pq, "_current_sha", lambda: "a" * 40)
    monkeypatch.setattr(pq, "_verified_active_epoch", lambda **kw: "epoch-test")
    monkeypatch.setenv("KR_LOCKED_PREP_UNIVERSE_ENABLED", "1")
    final = pq.final30_path(DAY)
    final.parent.mkdir(parents=True)
    rows = [{"code": f"{i:06d}", "rank_final30": i,
             "entry_style_selected": "ENTRY_PULLBACK", "pullback_score": 100 - i}
            for i in range(1, 31)]
    final.write_text(json.dumps({"trade_date": DAY, "market": "KR",
                                 "env": "practice", "as_of": "2026-11-30", "rows": rows}))
    final.with_name("prep_contract.json").write_text(json.dumps({
        "trade_date": DAY, "market": "KR", "env": "practice",
        "contract_ok": True, "trade_can_proceed": True,
        "final30_rows": 30, "expected_as_of": "2026-11-30",
        "actual_as_of": "2026-11-30", "contract_hash": "verified",
    }))
    rejected = pq.publish_prep_collection(
        date=DAY, account_scope=SCOPE, now=at(8, 0),
        prep_run_id="prep-001", eligibility_proof=None)
    assert rejected["state"] == "PREP_ELIGIBILITY_UNVERIFIED"
    assert not pq.prep_collection_path(DAY, SCOPE).exists()
    published = pq.publish_prep_collection(
        date=DAY, account_scope=SCOPE, now=at(8, 1), prep_run_id="prep-001",
        eligibility_proof={"verified": True, "reason": "mocked_broker_and_db",
                           "excluded_codes": ["000001", "000002", "000003",
                                              "000004", "000005", "000006",
                                              "000007", "000008", "000009",
                                              "000010", "000011", "000012",
                                              "000013", "000014", "000015",
                                              "000016", "000017", "000018",
                                              "000019", "000020", "000021",
                                              "000022", "000023", "000024",
                                              "000025", "000026"],
                           "is_order_authorization": False})
    assert published["state"] == "PREP_COLLECTION_PUBLISHED"
    assert published["hot"] == ["000027", "000028", "000029", "000030"]
    assert published["warm"] == []  # Never force-fill missing eligible members.


def test_broker_prep_eligibility_excludes_holdings_and_nonterminal_buys(monkeypatch):
    from trader.kr import prep_eligibility as e
    from trader.db import repos
    from trader import account_state
    class KIS:
        CANO = "12345678"
        ACNT_PRDT_CD = "01"
        def inquire_balance_all(self):
            return {"output1": [
                {"pdno": "000001", "hldg_qty": "2"},
                {"pdno": "000002", "hldg_qty": "0"}],
                "output2": [{"dnca_tot_amt": "1000000"}]}
    class Orders:
        def __init__(self, engine): pass
        def get_open_orders(self, *args, **kw):
            assert kw["side"] == "BUY" and kw["include_stale"] is True
            assert kw["fail_open"] is False
            return [{"code": "000003", "status": "UNRESOLVED_ACK"}]
    monkeypatch.setattr(repos, "OrdersRepo", Orders)
    monkeypatch.setattr(account_state, "get_account_key",
                        lambda **kw: SCOPE)
    # Function imported get_account_key at import time; patch the module too.
    monkeypatch.setattr(e, "get_account_key", lambda **kw: SCOPE)
    state = e.collect_prep_eligibility(
        env="practice", account_scope=SCOPE, engine=object(), kis=KIS())
    assert state["verified"] is True
    assert state["is_order_authorization"] is False
    assert set(state["excluded_codes"]) == {"000001", "000003", "122630"}
    monkeypatch.setattr(e, "get_account_key", lambda **kw: "practice:00000000:01")
    assert e.collect_prep_eligibility(
        env="practice", account_scope=SCOPE, engine=object(), kis=KIS()
    )["reason"] == "BROKER_ACCOUNT_SCOPE_MISMATCH"
    class Stub(KIS):
        def inquire_balance_all(self):
            return {"_stub": True, "output1": [], "output2": [{}]}
    monkeypatch.setattr(e, "get_account_key", lambda **kw: SCOPE)
    assert e.collect_prep_eligibility(
        env="practice", account_scope=SCOPE, engine=object(), kis=Stub()
    )["verified"] is False


def test_active_epoch_rotation_invalidates_new_buy_only(prepared, monkeypatch):
    _, published = prepared
    code = published["hot"][0]
    assert pq.locked_new_entry_reason(
        date=DAY, account_scope=SCOPE, code=code, now=at(10, 0)) is None
    monkeypatch.setattr(pq, "_verified_active_epoch", lambda **kw: "epoch-ROTATED")
    assert pq.locked_new_entry_reason(
        date=DAY, account_scope=SCOPE, code=code, now=at(10, 0)
    ) == "KR_PREP_LOCK_MISSING_OR_INVALID"
    assert pq.collection_priorities(
        date=DAY, account_scope=SCOPE, now=at(10, 0))["hot"] == published["hot"]


def test_repaired_native_proof_refreshes_unconsumed_minute_without_replay(prepared, monkeypatch):
    from trader.kr import locked_minute_events as events
    _, locked = prepared
    code = locked["warm"][0]
    now = at(9, 31) + timedelta(seconds=8)
    original = _native_proof(code, at(9, 30))
    repaired = {**original, "sha256": "repaired-durable-proof"}
    assert events.publish_completed_minute(
        date=DAY, account_scope=SCOPE, code=code, observed_at=now,
        proof=original)["state"] == "PUBLISHED"
    monkeypatch.setattr(events, "load_opening_proof", lambda **kw: repaired)
    assert events.read_new_verified_events(
        date=DAY, account_scope=SCOPE, now=now, seen={}) == []
    assert events.publish_completed_minute(
        date=DAY, account_scope=SCOPE, code=code, observed_at=now,
        proof=repaired)["state"] == "PUBLISHED"
    rows = events.read_new_verified_events(
        date=DAY, account_scope=SCOPE, now=now, seen={})
    assert len(rows) == 1
    assert rows[0]["proof_sha256"] == repaired["sha256"]
    assert rows[0]["is_order_authorization"] is False
    assert events.read_new_verified_events(
        date=DAY, account_scope=SCOPE, now=now,
        seen={code: rows[0]["bar_ts"]}) == []
    assert events.publish_completed_minute(
        date=DAY, account_scope=SCOPE, code=code, observed_at=now,
        proof=repaired)["state"] == "UNCHANGED"
    assert events.publish_completed_minute(
        date=DAY, account_scope=SCOPE, code=code, observed_at=now,
        proof=_native_proof(code, at(9, 29)))["state"] == "UNCHANGED"


def test_new_entry_scan_only_frozen_members_preserves_final30_order(prepared):
    _, published = prepared
    # Canonical order is independent of HOT/WARM collection lane ordering.
    canonical = [f"{i:06d}" for i in range(30, 0, -1)]
    result = pq.locked_new_entry_scan_codes(
        date=DAY, account_scope=SCOPE, now=at(10, 0), final30_codes=canonical)
    members = set(published["hot"] + published["warm"])
    assert result["state"] == "PREP_LOCK_SCAN_ACTIVE"
    assert result["codes"] == [code for code in canonical if code in members]
    assert len(result["codes"]) == 10
    assert result["is_order_authorization"] is False
    assert pq.locked_new_entry_scan_codes(
        date=DAY, account_scope=SCOPE, now=at(9, 29),
        final30_codes=canonical)["codes"] == []
    assert pq.locked_new_entry_scan_codes(
        date=DAY, account_scope=SCOPE, now=at(10, 0),
        final30_codes=canonical[:-1] + ["999999"])["state"] == "FINAL30_INPUT_MISMATCH"
    assert pq.locked_new_entry_scan_codes(
        date=DAY, account_scope="practice:99999999:01", now=at(10, 0),
        final30_codes=canonical)["codes"] == []


def test_new_entry_scan_fails_closed_after_epoch_rotation(prepared, monkeypatch):
    canonical = [f"{i:06d}" for i in range(1, 31)]
    monkeypatch.setattr(pq, "_verified_active_epoch", lambda **kw: "epoch-rotated")
    result = pq.locked_new_entry_scan_codes(
        date=DAY, account_scope=SCOPE, now=at(10, 0), final30_codes=canonical)
    assert result["state"] == "PREP_LOCK_MISSING_OR_INVALID"
    assert result["codes"] == []
    assert result["is_order_authorization"] is False


def test_new_entry_scan_is_before_canonical_candidate_computation():
    from pathlib import Path
    source = Path("trader/pb1_engine.py").read_text()
    begin = source.index("raise RuntimeError(\"FINAL30_INPUT_ROWS_MISMATCH\")")
    scan = source.index("locked_new_entry_scan_codes(", begin)
    compute = source.index("self._compute_candidates_from_codes(scan_input_codes)", scan)
    assert begin < scan < compute
    assert "and not allow_add_to_existing" in source[begin:scan]
    assert "scan_members = [member for member in scan_members" in source[scan:compute]


def test_deferred_scanner_uses_locked_subset_without_replacing_full_final30():
    from pathlib import Path
    source = Path("trader/pb1_runner.py").read_text()
    start = source.index("def _kr_entry_scan_after_exit(")
    finish = source.index("engine_runner._kr_deferred_entry_scan =", start)
    scanner = source[start:finish]
    bound = scanner.index("locked_new_entry_scan_codes(")
    execute = scanner.index("entry_signals_result = scan_all_strategies(")
    assert bound < execute
    assert "and not PB1_ALLOW_ADD_TO_EXISTING" in scanner[:bound]
    assert 'scanner_final30_df = precomputed_final30_df' in scanner[:bound]
    assert 'scanner_final30_df = scanner_final30_df.loc[' in scanner[bound:execute]
    assert 'precomputed_final30_df=scanner_final30_df' in scanner[execute:]
    assert 'watchlist=watchlist_members' in scanner[execute:]


def test_missed_premarket_lock_cannot_select_intraday(prepared):
    _, published = prepared
    lock = pq.prep_collection_path(DAY, SCOPE)
    lock.unlink()
    proof = {"verified": True, "reason": "test_verified_broker_ledger",
             "excluded_codes": [], "is_order_authorization": False}
    for now in (at(9, 0), at(9, 30), at(14, 0)):
        result = pq.publish_prep_collection(
            date=DAY, account_scope=SCOPE, now=now,
            prep_run_id="prep-001", eligibility_proof=proof)
        assert result["state"] == "PREP_COLLECTION_AFTER_OPEN"
        assert result["hot"] == result["warm"] == []
        assert not lock.exists()
        assert pq.locked_new_entry_reason(
            date=DAY, account_scope=SCOPE, code=published["hot"][0], now=at(10, 0)
        ) == "KR_PREP_LOCK_MISSING_OR_INVALID"


def test_late_lock_rejected_even_if_integrity_digest_is_valid(prepared):
    from hashlib import sha256
    path = pq.prep_collection_path(DAY, SCOPE)
    raw = json.loads(path.read_text())
    raw["created_at_kst"] = at(9, 0).isoformat()
    raw.pop("sha256")
    raw["sha256"] = sha256(pq._canonical(raw)).hexdigest()
    path.write_text(json.dumps(raw))
    assert pq.load_prep_collection(date=DAY, account_scope=SCOPE, now=at(10, 0)) is None


def test_prep_rejects_incomplete_balance_pagination_before_order_lookup(monkeypatch):
    from trader.kr import prep_eligibility as e
    from trader.db import repos
    monkeypatch.setattr(e, "get_account_key", lambda **kw: SCOPE)
    class Orders:
        def __init__(self, engine): raise AssertionError("must stop before ledger")
    monkeypatch.setattr(repos, "OrdersRepo", Orders)
    class KIS:
        def __init__(self, **patch): self.patch = patch
        def inquire_balance_all(self):
            return {"output1": [], "output2": [{"dnca_tot_amt": "1000000"}], **self.patch}
    for patch in ({"ctx_area_fk100": "NEXT"}, {"ctx_area_nk100": "NEXT"}, {"rt_cd": "1"}):
        result = e.collect_prep_eligibility(env="practice", account_scope=SCOPE,
                                             engine=object(), kis=KIS(**patch))
        assert result["verified"] is False
        assert result["reason"] == "BROKER_BALANCE_PAGINATION_OR_STATUS_UNVERIFIED"
