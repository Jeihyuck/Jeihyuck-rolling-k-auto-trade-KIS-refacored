"""Use the native PB1 SELL entry point, a disposable DB and injected KIS only."""
import os
import time
from uuid import uuid4

import pytest
import sqlalchemy as sa

from tests.kr.execution_claim_fixtures import create_schema_with_active_test_epoch
from tests.kr.test_kr257_paper_stop36_e2e import _setup, _tick
from trader.account_state import get_account_key
from trader.db.schema import schema_for_engine
from trader.kis_wrapper import KisOrderOutcomeUnknown
from trader.kr.us_profit_stage_journal import load_frozen_stage_states, observe_broker_stage, reserve_tp_stage
from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract
from trader.db.trading_epoch import active_trading_epoch_id


class FakeBroker:
    env = "practice"

    def __init__(self, ambiguous):
        self.ambiguous = ambiguous
        self.calls = []
        self.quote_shape = "native"

    def get_price_snapshot(self, code, market="J"):
        if self.quote_shape == "last":
            return {"last": 109}
        return {"bid": 109, "ask": 110, "last": 109, "received_at": time.time(),
                "source": "KIS_WEBSOCKET", "source_identity": "KIS_WS_PARSED_SYMBOL",
                "market": "KR", "symbol": code}

    def sell_stock_market(self, code, qty):
        self.calls.append((code, qty))
        if len(self.calls) == 1:
            if self.ambiguous:
                raise KisOrderOutcomeUnknown("fake ambiguous broker acknowledgement")
            return {"rt_cd": "1", "msg_cd": "EGW00201", "output": {},
                    "_order_execution": {"side": "SELL", "code": code,
                    "requested_qty": qty, "submitted_qty": qty, "accepted": False,
                    "broker_order_id": None}}
        return {"rt_cd": "0", "msg_cd": "0", "output": {"ODNO": "12345678"}}


@pytest.fixture
def fresh_pg():
    url = os.getenv("PBCORE_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("Local disposable PostgreSQL fixture required")
    root = sa.create_engine(url)
    name = "cc_kr_rate_" + uuid4().hex
    with root.begin() as c:
        c.exec_driver_sql(f'CREATE SCHEMA "{name}"')
    db = sa.create_engine(root.url, connect_args={"options": f"-c search_path={name}"})
    try:
        create_schema_with_active_test_epoch(db)
        yield db
    finally:
        db.dispose()
        with root.begin() as c:
            c.exec_driver_sql(f'DROP SCHEMA "{name}" CASCADE')
        root.dispose()


@pytest.mark.parametrize("ambiguous", [False, True])
def test_native_engine_reevaluates_explicit_rejection_once(fresh_pg, monkeypatch, ambiguous):
    db = fresh_pg
    monkeypatch.setenv("KR_SWING_US_PROFIT_MODE", "ACTIVE_PRACTICE")
    monkeypatch.setenv("KIS_ENV", "practice")
    fake = FakeBroker(ambiguous)
    first, pos = _setup(monkeypatch, db, fake, mark=109)
    account = get_account_key(env="practice")
    epoch = active_trading_epoch_id(db, env="practice", account_id=account)
    cycle = str(pos["position_cycle_id"])
    code = pos["code"]
    contract = build_new_swing_parity_contract(
        strategy_owner="PB1", exit_policy_family="SWING_STAGED_EXIT",
        trade_horizon="SWING", position_action="NEW_POSITION_BUY",
        account_id=account, trading_epoch_id=epoch, position_cycle_id=cycle,
        runner_version="US_V3", code=code,
    )
    kw = dict(engine=db, contract=contract, account_id=account, trading_epoch_id=epoch,
              position_cycle_id=cycle, code=code)
    for n, stage in enumerate(("TP1", "TP2"), start=1):
        key = f"seed-proof-{n}"
        day = first._now_kst.date()
        assert reserve_tp_stage(**kw, stage=stage, target_qty=5, client_order_key=key,
                                trade_date=day).accepted
        assert observe_broker_stage(**kw, stage=stage, client_order_key=key, broker_odno=f"old-{n}",
                                    cumulative_filled_qty=5, broker_order_accepted=True,
                                    broker_fill_source="KIS_DAILY_CCLD_VERIFIED", source_trade_date=day).status == "FILLED"

    def tick(engine, row):
        engine.run_id = str(uuid4())
        with db.begin() as cn:
            cn.execute(schema_for_engine(db).runs.insert().values(
                run_id=engine.run_id, env="practice", strategy="pb1_pullback_close"))
        row["position_meta"]["kr_us_profit_contract"] = contract
        return _tick(engine, row, mark=109)

    def new_tick():
        next_engine, next_pos = _setup(monkeypatch, db, fake, mark=109)
        return tick(next_engine, next_pos)

    result = tick(first, pos)
    assert result["decision_reason"] == "KR_TAKE_PROFIT_TP3", result
    assert fake.calls == [(code, 4)], result
    state = load_frozen_stage_states(**kw)["TP3"]
    assert state["status"] == ("PENDING" if ambiguous else "NOT_TRIGGERED"), (state, result)
    fake.quote_shape = "last"
    assert new_tick().get("submitted", 0) == 0
    assert fake.calls == [(code, 4)]
    fake.quote_shape = "native"
    second = new_tick()
    assert second.get("submitted", 0) == (0 if ambiguous else 1), second
    assert new_tick().get("submitted", 0) == 0
    assert fake.calls == [(code, 4)] * (1 if ambiguous else 2)
