"""Only exact terminal physical KIS order replays avoid an identical UPDATE."""
from copy import deepcopy
from datetime import datetime, timezone, timedelta
import json
from pathlib import Path

from trader.kr.reconcile_order_noop import same_proven_filled_order


def row():
    return {
        "order_id": "order-id", "env": "practice", "strategy": "pb1_pullback_close",
        "sid": 1, "mode": 1, "code": "000001", "side": "BUY",
        "market": "KOSPI", "qty": 15, "limit_price": 47000.0,
        "ord_type": "01", "stage": "PB1-CLOSE", "client_order_key": "unique",
        "kis_odno": "1234567890", "broker_order_id": "1234567890",
        "trading_epoch_id": "epoch", "portfolio_epoch_id": "portfolio",
        "position_cycle_id": "cycle", "status": "FILLED",
        "submitted_at": datetime(2026, 12, 3, 0, 30, tzinfo=timezone.utc),
        "acked_at": datetime(2026, 12, 3, 0, 30, tzinfo=timezone.utc),
        "request_json": {"enforce_entry_contract": True},
        "response_json": {
            "confirmed_fill_qty": 15,
            "confirmed_fill_notional": 705000,
            "applied_broker_fill_ids": ["native-cumulative-id"],
        },
    }


def test_same_proven_fill_replay_is_read_only_terminal_noop():
    old = row()
    assert same_proven_filled_order(persisted=old, incoming=deepcopy(old))
    text_row = deepcopy(old)
    text_row["request_json"] = json.dumps(old["request_json"])
    text_row["response_json"] = json.dumps(old["response_json"])
    assert same_proven_filled_order(persisted=text_row, incoming=old)


def test_changed_economics_status_owner_epoch_and_time_never_noop():
    old = row()
    for key, value in [
        ("qty", 16), ("status", "PARTIAL_FILLED"), ("broker_order_id", "different"),
        ("position_cycle_id", "new-cycle"), ("trading_epoch_id", "new-epoch"),
        ("strategy", "other"), ("side", "SELL"), ("code", "000002"),
        ("submitted_at", None),
    ]:
        changed = deepcopy(old)
        changed[key] = value
        assert not same_proven_filled_order(persisted=old, incoming=changed), key
    changed = deepcopy(old)
    changed["response_json"]["confirmed_fill_notional"] = 705001
    assert not same_proven_filled_order(persisted=old, incoming=changed)
    changed = deepcopy(old)
    changed["response_json"]["applied_broker_fill_ids"] = []
    assert not same_proven_filled_order(persisted=old, incoming=changed)


def test_unknown_ack_or_unpriced_fills_never_noop():
    old = row()
    for invalid in [
        {"status": "RECONCILED"},
        {"status": "UNRESOLVED_ACK"},
        {"response_json": {"confirmed_fill_qty": 15, "confirmed_fill_notional": 705000}},
        {"response_json": {"confirmed_fill_qty": 0, "confirmed_fill_notional": 0,
                           "applied_broker_fill_ids": []}},
    ]:
        new = deepcopy(old)
        new.update(invalid)
        assert not same_proven_filled_order(persisted=old, incoming=new)


def test_same_timezone_instant_and_repository_guard():
    old = row()
    new = deepcopy(old)
    new["acked_at"] = new["acked_at"].astimezone(timezone(timedelta(hours=9)))
    assert same_proven_filled_order(persisted=old, incoming=new)
    s = (Path(__file__).resolve().parents[2] / "trader/db/repos.py").read_text("utf-8")
    first = s.index("    def upsert_reconciled_order(")
    block = s[first:s.index("    def ", first+8)]
    assert "same_proven_filled_order(" in block
    assert "KR_RECONCILE_ORDER_TRADING_EPOCH_MISMATCH" in block
    assert 'claim_skip=0 settlement_skip=0 correction_skip=0' in block
