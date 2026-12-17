"""Production ACK result shape preserves a physical account hash."""
import hashlib
import json
from types import SimpleNamespace

import pytest

from trader.us.db import repos
from trader.us.execution.reconcile import reconcile_ack_orders_with_balance
from trader.us.runner.trade_tick_runner import _mark_soft_stop_stages_from_records


@pytest.mark.parametrize(
    "case,should_project",
    [
        ("scoped_db_hash", True),
        ("raw_account", True),
        ("wrong_row_hash", False),
        ("conflicting_meta_hash", False),
        ("malformed_hash", False),
        ("missing_hash_assertion", False),
        ("conflicting_meta_raw_account", False),
        ("conflicting_raw_account_key", False),
        ("wrong_epoch", False),
        ("wrong_env", False),
        ("old_lifecycle", False),
        ("conflicting_cycle", False),
        ("legacy_raw_in_window", True),
        ("legacy_raw_old_time", False),
        ("legacy_hash_in_window", False),
    ],
)
def test_project_stop_after_native_ack_producer(monkeypatch, case, should_project):
    account = "practice:11112222:01"
    account_hash = hashlib.sha256(account.encode()).hexdigest()
    foreign = hashlib.sha256(b"practice:11113333:01").hexdigest()
    trade_date = "2026-12-16"
    inserted = {}

    def execute(sql, params):
        if str(sql).lstrip().startswith("INSERT"):
            inserted.update(params)
        return SimpleNamespace(fetchone=lambda: None)

    # Use the real storage path to produce the SQL values for this exact
    # scoped original order (no real DB and no broker network).
    repos._upsert_order(SimpleNamespace(execute=execute), trade_date, {
        "trade_date": trade_date, "order_no": "0000001251", "client_order_key": "test-stop-001",
        "symbol": "FIXTURE", "side": "SELL", "status": "ACK", "qty_requested": 3,
        "env": "practice", "trading_epoch_id": "epoch-current", "account_id": account,
        "meta": {
            "broker_account_hash": account_hash, "portfolio_epoch_id": "portfolio",
            "position_cycle_id": "current", "exit_type": "SOFT_STOP",
            "strategy_owner": "US_STANDARD", "order_timestamp_utc": "2026-12-16T16:15:00Z",
        },
    })
    assert inserted["account_id"] == account_hash
    order = {**inserted, "trade_date": trade_date, "client_order_key": inserted["cok"],
             "meta": json.loads(inserted["meta"])}
    assert order["meta"]["broker_account_hash"] == account_hash
    assert order["meta"]["position_lifecycle_id"] == "current"
    if case in ("raw_account", "legacy_raw_in_window", "legacy_raw_old_time"):
        order["account_id"] = account
    if case == "wrong_row_hash":
        order["account_id"] = foreign
    if case == "conflicting_meta_hash":
        order["meta"]["broker_account_hash"] = foreign
    if case == "malformed_hash":
        order["account_id"] = order["meta"]["broker_account_hash"] = "SHA256?!"
    if case == "missing_hash_assertion":
        order["meta"].pop("broker_account_hash")
    if case == "conflicting_meta_raw_account":
        order["meta"]["account_id"] = "practice:11113333:01"
    if case == "conflicting_raw_account_key":
        order["account_key"] = "practice:11113333:01"
    if case == "wrong_epoch":
        order["trading_epoch_id"] = order["meta"]["trading_epoch_id"] = "epoch-old"
    if case == "wrong_env":
        order["env"] = "other"
    if case == "old_lifecycle":
        order["meta"]["position_lifecycle_id"] = order["meta"]["position_cycle_id"] = order["position_cycle_id"] = "old"
    if case == "conflicting_cycle":
        order["position_cycle_id"] = "old"
    if case.startswith("legacy_"):
        order["meta"].pop("position_lifecycle_id")
        order["meta"].pop("position_cycle_id")
        order.pop("position_cycle_id")
    if case == "legacy_raw_old_time":
        order["meta"]["order_timestamp_utc"] = "2026-12-16T14:59:00Z"

    monkeypatch.setattr(repos, "_get_engine_or_none", lambda: None)
    monkeypatch.setattr(repos, "load_pending_ack_orders", lambda **_: [order])
    monkeypatch.setattr(repos, "apply_broker_order_observation", lambda **_: {"status": "OK"})
    provider = SimpleNamespace(
        get_balance=lambda **_: {"positions": []},
        get_fills_by_order_no=lambda **_: {"filled_qty": 3, "avg_price": 20.5},
    )
    ack = reconcile_ack_orders_with_balance(provider=provider, trade_date=trade_date, env="practice")
    assert ack["confirmed_count"] == 1 and len(ack["confirmed_orders"]) == 1
    runtime = {
        "lifecycle_id": "current", "is_open": True, "strategy_owner": "US_STANDARD",
        "account_id": account, "env": "practice", "trading_epoch_id": "epoch-current",
        "opened_at": "2026-12-16T15:00:00Z",
    }
    writes = []
    monkeypatch.setattr(repos, "load_us_position_risk_state", lambda *_: {"state": {"lifecycle": runtime}})
    monkeypatch.setattr(repos, "save_us_soft_stop_execution", lambda *_a, **kw: writes.append(kw) or True)
    _mark_soft_stop_stages_from_records(ack, trade_date=trade_date, status="FILLED")
    assert bool(writes) == should_project
    if writes:
        assert writes[0]["lifecycle"]["account_id"] == account
        assert writes[0]["execution"]["position_lifecycle_id"] == "current"
        assert writes[0]["execution"]["first_soft_stop_filled_qty"] == 3
