"""Actual repository + cross-day queue, disposable file DB, fake order client."""
from datetime import datetime
from zoneinfo import ZoneInfo
from uuid import uuid4

import pytest
import sqlalchemy as sa

from tests.kr.execution_claim_fixtures import create_schema_with_active_test_epoch
from trader import pb1_runner as runner
from trader.account_state import get_account_key
from trader.db.repos import OrdersRepo, PortfolioEpochsRepo
from trader.db.trading_epoch import active_trading_epoch_id
from trader.kis_wrapper import KisOrderPreSubmitBlocked, KisOrderOutcomeUnknown
from trader.kr.cross_day_sell_auto_reconcile import _load_pending_orders
from trader.kr.day_close_audit import evaluate_obligations
from trader.kr.day_trade_v2 import freeze_plan
from trader.kr import us_profit_execution_router as router
from scripts.kr_cross_day_sell_reconcile_close import merge_day_close_debt


class FakeBroker:
    def __init__(self, outcome):
        self.outcome = outcome
        self.calls = 0

    def sell_stock_market(self, code, qty):
        self.calls += 1
        if isinstance(self.outcome, Exception):
            raise self.outcome
        return self.outcome


@pytest.mark.parametrize("case", ["local_block", "lost_ack", "broker_reject"])
def test_actual_repository_restart_and_next_session_profit_fence(tmp_path, monkeypatch, case):
    monkeypatch.setenv("KIS_ENV","practice")
    eng_url = "sqlite:///" + str(tmp_path / "isolated-close.sqlite")
    engine = sa.create_engine(eng_url)
    schema = create_schema_with_active_test_epoch(engine)
    env, strategy = "practice", "pb1_pullback_close"
    acct = get_account_key(env=env)
    portfolio = PortfolioEpochsRepo(engine).get_or_create_active(
        env=env,account_id=acct,strategy=strategy,sid=1,mode=1,
    )
    with engine.connect() as conn:
        epoch = active_trading_epoch_id(conn,env=env,account_id=acct,required=True)
    submit = runner.submit_kr_close_policy_orders
    outcomes = {
        "local_block": (KisOrderPreSubmitBlocked("fixture"),"PRE_SUBMIT_BLOCKED","ERROR",False),
        "lost_ack": (KisOrderOutcomeUnknown("fixture"),"UNRESOLVED_ACK","UNRESOLVED_ACK",True),
        "broker_reject": ({"rt_cd":"1","msg_cd":"EGW00201"},"REJECTED","ERROR",False),
    }
    response, result, db_status, pending = outcomes[case]
    fake = FakeBroker(response)
    order = dict(code="251970",qty=31,market="KOSDAQ",reason="KR_CLOSE_DAY_FORCE_EOD",
                 position_cycle_id=str(uuid4()),portfolio_epoch_id=portfolio)
    row = submit(policy_orders=[order],kis_client=fake,orders_repo=OrdersRepo(engine))[0]
    assert row["result"] == result
    engine.dispose()
    second = sa.create_engine(eng_url)
    try:
        with second.connect() as conn:
            persisted = conn.execute(sa.select(schema.orders)).mappings().one()
            assert persisted["status"] == db_status and persisted["kis_odno"] is None
            assert conn.execute(sa.select(sa.func.count()).select_from(schema.fills)).scalar() == 0
        if case == "local_block":
            assert persisted["response_json"]["order_http_attempted"] is False
        loaded = _load_pending_orders(engine=second,env=env,strategy=strategy,epoch_id=str(epoch))
        assert bool(loaded) is pending
        position = {"code": order["code"],"position_cycle_id": persisted["position_cycle_id"],
                    "status":"OPEN","qty":31,
                    "entry_exit_plan_json":freeze_plan({"trade_horizon":"DAY_TRADE"})}
        audit = evaluate_obligations([position],[dict(persisted)],{order["code"]:31},
                                    now=datetime(2026,12,14,15,35,tzinfo=ZoneInfo("Asia/Seoul")))
        assert audit["day_close_state"] == "DAY_EXIT_PENDING"
        assert "BROKER_HOLDING_NONZERO:" + order["code"] in audit["day_close_reasons"]
        assert merge_day_close_debt({"state":"BATCH_COMPLETE"},audit)["state"] == "BATCH_WITH_PENDING"
        # The next session's staged-profit gate reads the same order row
        # directly. It is distinct from the ACK recovery queue tested above.
        def profit_sell_is_fenced(code, fn=router.has_unresolved_kr_sell_orders):
            return fn(engine=second,env=env,code=code,
                                                 trading_epoch_id=str(epoch))
        if case == "local_block":
            assert not any(persisted[k] for k in ("kis_odno","broker_order_id","acked_at","submitted_at"))
        assert profit_sell_is_fenced(order["code"]) is (case != "local_block")
        assert not profit_sell_is_fenced("000660")
        classify = router._unresolved_sell_row
        if case == "local_block":
            assert classify(persisted)  # same proof not recognized outside opted-in practice scope
            for changes in ({"stage":"FULL_EXIT"},{"kis_odno":"0123"},{"broker_order_id":"0123"},
                            {"submitted_at":"fixture"},{"acked_at":"fixture"},{"status":"UNRESOLVED_ACK"},
                            {"qty":30},{"position_cycle_id":"wrong"},
                            {"response_json":{**persisted["response_json"],"order_http_attempted":"false"}},
                            {"response_json":{**persisted["response_json"],"output":{"ODNO":"123"}}},
                            {"request_json":{**persisted["request_json"],"source":"unknown"}},
                            {"client_order_key":"different"}):
                assert classify(dict(persisted)|changes, allow_close_no_send=True), changes
        repeat = submit(policy_orders=[order],kis_client=fake,orders_repo=OrdersRepo(second))[0]
        assert repeat["result"] in {"BLOCKED_IDEMPOTENT_INTENT","BLOCKED_OPEN_SELL"}
        assert fake.calls == 1
    finally:
        second.dispose()
