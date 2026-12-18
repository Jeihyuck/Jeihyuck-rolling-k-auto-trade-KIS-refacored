"""Disposable PostgreSQL KR TP claims: no duplicate submit after restart."""
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
from uuid import uuid4

import pytest
import sqlalchemy as sa

from trader.db.schema import schema_for_engine
from trader.kr.us_profit_stage_journal import (
    load_frozen_stage_states, reserve_tp_stage, observe_broker_stage,
)
from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract


@pytest.fixture
def stage_db(monkeypatch):
    url = os.getenv("PBCORE_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("Disposable PostgreSQL URL unavailable")
    monkeypatch.setenv("KR_SWING_US_PROFIT_MODE", "SHADOW")
    engine = sa.create_engine(url, future=True)
    schema_for_engine(engine).metadata.create_all(engine)
    account = "practice:krstage:" + uuid4().hex
    epoch = "epoch-" + uuid4().hex
    cycle = "cycle-" + uuid4().hex
    contract = build_new_swing_parity_contract(
        strategy_owner="PB1", exit_policy_family="SWING_STAGED_EXIT",
        trade_horizon="SWING", position_action="NEW_POSITION_BUY",
        account_id=account, trading_epoch_id=epoch,
        position_cycle_id=cycle, runner_version="US_V3", code="005930",
    )
    args = dict(
        engine=engine, contract=contract, account_id=account,
        trading_epoch_id=epoch, position_cycle_id=cycle, code="005930",
    )
    yield args
    engine.dispose()


DAY = date(2026, 11, 6)


def reserve(args, stage, qty, key):
    return reserve_tp_stage(
        **args, stage=stage, target_qty=qty,
        client_order_key=key, trade_date=DAY,
    )


def observe(args, stage, key, odno, filled, *, date_=DAY, source="KIS_DAILY_CCLD_VERIFIED"):
    return observe_broker_stage(
        **args, stage=stage, client_order_key=key,
        broker_odno=odno, cumulative_filled_qty=filled,
        broker_order_accepted=True, broker_fill_source=source,
        source_trade_date=date_,
    )


@pytest.mark.parametrize("evidence", ["explicit", "ack_unknown", "native_order_id", "quantity_mismatch", "top_level_odno", "diagnostic"])
def test_egw00201_tp3_racing_recovery(stage_db, evidence):
    """Recreate the verified rejection shape without broker credentials or calls."""
    # The large KR contracts workflow creates an intentionally minimal
    # legacy "orders" table for other tests. Our full execution-contract test
    # must not mutate that shared table or mistake it for the production
    # schema. Run this test in its own disposable PostgreSQL search_path.
    root_engine = stage_db["engine"]
    isolated_schema = "kr_rejected_tp_" + uuid4().hex
    with root_engine.begin() as conn:
        conn.exec_driver_sql(f'CREATE SCHEMA "{isolated_schema}"')
    isolated_engine = sa.create_engine(
        root_engine.url, future=True,
        connect_args={"options": f"-c search_path={isolated_schema}"},
    )
    try:
        schema_for_engine(isolated_engine).metadata.create_all(isolated_engine)
        args = dict(stage_db, engine=isolated_engine)
        _run_race(args, evidence)
    finally:
        isolated_engine.dispose()
        with root_engine.begin() as conn:
            conn.exec_driver_sql(f'DROP SCHEMA IF EXISTS "{isolated_schema}" CASCADE')


def _run_race(args, evidence):
    from trader.kr.us_profit_stage_journal import (
        release_explicitly_rejected_tp_stage,
    )
    from trader.kr.us_standard_profit_parity import _canonical_sha
    from datetime import datetime, timezone

    contract = dict(args["contract"])
    contract["activation_mode"] = "ACTIVE_PRACTICE"
    contract["sha256"] = _canonical_sha({
        key: value for key, value in contract.items() if key != "sha256"
    })
    args["contract"] = contract
    for prior in ("TP1", "TP2"):
        key = "proved-" + prior
        assert reserve(args, prior, 5, key).accepted
        assert observe(args, prior, key, "KIS-" + prior, 5).status == "FILLED"
    original = "redacted-tp3-rejected"
    trade_day = date(2026, 12, 18)
    assert reserve_tp_stage(
        **args, stage="TP3", target_qty=5,
        client_order_key=original, trade_date=trade_day,
    ).accepted

    schema = schema_for_engine(args["engine"])
    order = {
        "env": "practice", "strategy": "pb1_pullback_close",
        "sid": 1, "mode": 1, "code": "005930", "market": "KR",
        "side": "SELL", "ord_type": "MARKET", "qty": 5,
        "stage": "KR_US_TP3", "client_order_key": original,
        "trading_epoch_id": args["trading_epoch_id"],
        "position_cycle_id": args["position_cycle_id"],
        "status": "ERROR", "kis_odno": None, "acked_at": None,
        "submitted_at": datetime.now(timezone.utc),
        "broker_order_id": original,
        "request_json": {
            "kr_us_tp_contract": contract, "kr_us_tp_stage": "TP3",
        },
        "response_json": {
            "rt_cd": "1", "msg_cd": "EGW00201",
            "_order_execution": {
                "side": "SELL", "code": "005930", "requested_qty": 5,
                "submitted_qty": 5, "accepted": False,
                "broker_order_id": None,
            },
        },
    }
    execution = order["response_json"]["_order_execution"]
    if evidence == "ack_unknown":
        execution["accepted"] = None
    elif evidence == "native_order_id":
        order["kis_odno"] = "SYNTHETIC-NATIVE-ACK"
    elif evidence == "top_level_odno":
        order["response_json"]["ODNO"] = "SYNTHETIC-NATIVE-ACK"
    elif evidence == "diagnostic":
        order["response_json"]["_diag_stub"] = True
    elif evidence == "quantity_mismatch":
        execution["submitted_qty"] = 4
    with args["engine"].begin() as conn:
        conn.execute(sa.insert(schema.orders).values(**order))
    release = release_explicitly_rejected_tp_stage(
        **args, stage="TP3", client_order_key=original,
        trade_date=trade_day,
    )
    if evidence != "explicit":
        assert not release.accepted and not release.order_authorized
        assert load_frozen_stage_states(**args)["TP3"]["status"] == "PENDING"
        assert not reserve_tp_stage(**args, stage="TP3", target_qty=5,
                                    client_order_key="new", trade_date=trade_day).accepted
        return
    assert release.accepted, release.reason
    assert not release.order_authorized
    assert not release_explicitly_rejected_tp_stage(
        **args, stage="TP3", client_order_key=original, trade_date=trade_day,
    ).accepted
    snapshot = load_frozen_stage_states(**args)["TP3"]
    assert snapshot["status"] == "NOT_TRIGGERED"
    assert snapshot["rejected_client_order_key"] == original
    assert not reserve_tp_stage(
        **args, stage="TP3", target_qty=5,
        client_order_key=original, trade_date=trade_day,
    ).accepted
    from threading import Barrier
    barrier = Barrier(2)
    def try_new(client_key):
        barrier.wait(timeout=10)
        return reserve_tp_stage(**args, stage="TP3", target_qty=5,
                                client_order_key=client_key, trade_date=trade_day)
    keys = ("fresh-a", "fresh-b")
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(try_new, keys))
    winners = [key for key, state in zip(keys, results) if state.accepted]
    assert len(winners) == 1, results
    state = load_frozen_stage_states(**args)["TP3"]
    assert state["client_order_key"] == winners[0] and state["owner_claimed_once"]
    for key in keys:
        assert not reserve_tp_stage(**args, stage="TP3", target_qty=5,
                                    client_order_key=key, trade_date=trade_day).accepted
