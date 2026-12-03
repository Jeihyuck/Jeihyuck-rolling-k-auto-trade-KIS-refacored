"""KR P0-C: replay and out-of-order native bar hints never trigger extra rechecks."""
from datetime import datetime

from trader.kr.minute_event_monitor import LockedMinuteMonitor
from trader.kr.opening_bar_contract import KST


def at(h, m, s=0):
    return datetime(2026, 12, 1, h, m, s, tzinfo=KST)


def event(code, candle, *, tier="HOT"):
    return {
        "code": code, "tier": tier, "bar_ts": candle.isoformat(),
        "is_order_authorization": False, "proof_sha256": "test-native-evidence",
    }


def test_bar_replay_older_then_duplicate_never_regresses_symbol_cursor():
    seq = [
        [event("000001", at(9, 31))],
        [event("000001", at(9, 30))],
        [event("000001", at(9, 31))],
        [event("000001", at(9, 32))],
    ]
    mon = LockedMinuteMonitor(date="2026-12-01", account_scope="practice:account:01",
                              reader=lambda **_: seq.pop(0))
    assert mon.observe_once(at(9, 32, 5)) == 1
    assert mon.observe_once(at(9, 32, 6)) == 0
    assert mon.observe_once(at(9, 32, 7)) == 0
    assert mon.observe_once(at(9, 33, 5)) == 1
    metrics = mon.snapshot()
    assert metrics["verified"] == 2
    assert metrics["out_of_order_notifications"] == 1
    assert metrics["duplicate_notifications"] == 1
    delivered = mon.take_fresh(at(9, 33, 10))
    assert [e["bar_ts"] for e in delivered] == [
        at(9, 31).isoformat(), at(9, 32).isoformat()
    ]
    assert mon.snapshot()["delivered"] == 2


def test_equal_native_bar_with_different_timezone_offset_is_duplicate():
    bar = at(9, 31)
    equivalent_utc = bar.astimezone(__import__("datetime").timezone.utc)
    seq = [[event("000001", bar)], [event("000001", equivalent_utc)]]
    mon = LockedMinuteMonitor(date="2026-12-01", account_scope="practice:account:01",
                              reader=lambda **_: seq.pop(0))
    assert mon.observe_once(at(9, 32, 5)) == 1
    assert mon.observe_once(at(9, 32, 6)) == 0
    assert mon.snapshot()["duplicate_notifications"] == 1


def test_reject_non_hot_warm_and_infinite_and_authorization_hints():
    seq = [[event("122630", at(9, 31)),
            event("000001", at(9, 31), tier="COLD"),
            {**event("000002", at(9, 31)), "is_order_authorization": True}]]
    mon = LockedMinuteMonitor(date="2026-12-01", account_scope="practice:account:01",
                              reader=lambda **_: seq.pop(0))
    assert mon.observe_once(at(9, 32, 5)) == 0
    assert mon.snapshot()["verified"] == 0
    assert mon.take_fresh(at(9, 32, 10)) == []


def test_new_proof_digest_on_same_completed_bar_is_revision_not_duplicate():
    bar = at(9, 31)
    old = {**event("000001", bar), "proof_sha256": "a" * 64}
    new = {**event("000001", bar), "proof_sha256": "b" * 64}
    seq = [[old], [new], [new]]
    mon = LockedMinuteMonitor(date="2026-12-01", account_scope="practice:account:01",
                              reader=lambda **_: seq.pop(0))
    assert mon.observe_once(at(9, 32, 5)) == 1
    assert mon.observe_once(at(9, 32, 6)) == 1
    assert mon.observe_once(at(9, 32, 7)) == 0
    stats = mon.snapshot()
    assert stats["revised_native_proofs"] == 1
    assert stats["duplicate_notifications"] == 1
    from trader.kr.minute_event_monitor import coalesce_fresh_notifications
    events = mon.take_fresh(at(9, 32, 9))
    deduped = coalesce_fresh_notifications(
        events, now=at(9, 32, 9), date="2026-12-01",
    )
    assert len(deduped) == 1
    assert deduped[0]["proof_sha256"] == "b" * 64


def test_verified_reader_does_not_consume_revision_based_only_on_old_digest(monkeypatch):
    from trader.kr import locked_minute_events as native
    from hashlib import sha256

    bar = at(9, 31)
    proof = {"sha256": "b" * 64, "bars": [{"timestamp": bar.isoformat()}],
             "source_conflicts": []}
    stored = {"events": {
        "000001": {"code": "000001", "tier": "HOT",
                   "bar_ts": bar.isoformat(), "proof_sha256": "b" * 64,
                   "trading_epoch_id": "verified-epoch",
                   "is_order_authorization": False},
    }}
    monkeypatch.setattr(native, "_collection_scope_ok", lambda *_: True)
    monkeypatch.setattr(native, "load_prep_collection",
                        lambda **_: {"hot": ["000001"], "warm": [],
                                    "universe_hash": "test",
                                    "epoch": "verified-epoch"})
    monkeypatch.setattr(native, "_load_events", lambda **_: stored)
    monkeypatch.setattr(native, "load_opening_proof", lambda **_: proof)
    monkeypatch.setattr(native, "clean_completed_bars",
                        lambda bars, now: bars)
    kwargs = {"date": "2026-12-01", "account_scope": "practice:account:01",
              "now": at(9, 32, 10)}
    revision = native.read_new_verified_events(
        seen={"000001": bar.isoformat() + "|" + "a" * 64}, **kwargs
    )
    assert len(revision) == 1
    assert revision[0]["proof_sha256"] == "b" * 64
    assert native.read_new_verified_events(
        seen={"000001": bar.isoformat() + "|" + "b" * 64}, **kwargs
    ) == []
    assert native.read_new_verified_events(
        seen={"000001": bar.isoformat()}, **kwargs
    ) == []


def test_native_reader_rejects_prior_epoch_even_if_bar_digest_is_valid(monkeypatch):
    from trader.kr import locked_minute_events as native

    bar = at(9, 31)
    row = {
        "code": "000001", "tier": "HOT", "bar_ts": bar.isoformat(),
        "trading_epoch_id": "old-epoch", "proof_sha256": "b" * 64,
        "is_order_authorization": False,
    }
    monkeypatch.setattr(native, "_collection_scope_ok", lambda *_: True)
    monkeypatch.setattr(native, "load_prep_collection", lambda **_: {
        "hot": ["000001"], "warm": [], "universe_hash": "universe",
        "epoch": "current-epoch",
    })
    monkeypatch.setattr(native, "_load_events", lambda **_: {"events": {"000001": row}})
    # The reader must not even ask for a matching proof for the foreign epoch.
    monkeypatch.setattr(native, "load_opening_proof", lambda **_: (_ for _ in ()).throw(
        AssertionError("FOREIGN_EPOCH_PROOF_READ")))
    assert native.read_new_verified_events(
        date="2026-12-01", account_scope="practice:account:01",
        now=at(9, 32, 10), seen={},
    ) == []


def test_native_event_store_epoch_is_checked_in_digest_envelope(monkeypatch, tmp_path):
    from hashlib import sha256
    from trader.kr import locked_minute_events as native

    account = "practice:account:01"
    monkeypatch.setattr(native, "_scope_digest", lambda *_: "scoped")
    monkeypatch.setattr(native, "event_path", lambda **_: tmp_path / "native.json")
    envelope = {
        "version": native.VERSION, "trade_date": "2026-12-01",
        "market": "KR", "env": "practice", "owner": "PB1",
        "account_scope_hash": "scoped", "universe_hash": "universe",
        "trading_epoch_id": "old-epoch", "order_authorization": False,
        "events": {},
    }
    envelope["sha256"] = sha256(native._canonical(envelope)).hexdigest()
    (tmp_path / "native.json").write_text(__import__("json").dumps(envelope), encoding="utf-8")
    assert native._load_events(
        date="2026-12-01", account_scope=account,
        universe_hash="universe", trading_epoch_id="current-epoch",
    ) is None
    assert native._load_events(
        date="2026-12-01", account_scope=account,
        universe_hash="universe", trading_epoch_id="old-epoch",
    ) is not None
