"""Practice final stop must not reuse the filled partial's order key."""
from dataclasses import replace
from trader.execution_state import BrokerPosition
import pytest
import sqlalchemy as sa
from trader.account_state import get_account_key
from trader.db.repos import OrdersRepo
from tests.kr.test_kr257_paper_stop36_e2e import _setup, _tick
from tests.kr.test_pr144_pb1_ambiguous_order_paths import _new_db, RetryableSellKis


@pytest.mark.parametrize("total,filled,remainder",[(17,8,9),(40,20,20),(16,8,8)])
def test_hard_stop_after_confirmed_partial_sends_remainder_once(monkeypatch,total,filled,remainder):
    db = _new_db()
    kis = RetryableSellKis()
    orders = OrdersRepo(db)
    engine, pos = _setup(monkeypatch, db, kis, mark=94)
    # Replace the fake holdings with the actual residual. Reuse the same
    # authoritative facade used by the repository's PR257 product tests.
    balance = engine._authoritative_balance
    assert balance is not None
    engine._authoritative_balance = replace(balance, holdings_by_code={"123450": BrokerPosition(remainder,remainder,100.0)})
    pos.update(qty=remainder, kis_qty=remainder, orderable_qty=remainder)
    table=orders._schema.orders
    key=engine._client_order_key("123450",1,"SELL","day","exit")
    saved,_=orders.create_intent_idempotent("practice",engine.run_id,"pb1_pullback_close",
        1,1,"123450","J","SELL","MARKET",filled,97,"KR_PAPER_SOFT_STOP_PARTIAL_1",key,
        {"exit_stage":"KR_PAPER_SOFT_STOP_PARTIAL_1","exit_reason":"KR_PB1_SOFT_STOP_3PCT",
         "pre_order_holding_qty":total,"submitted_qty":filled,"strategy_owner":"PB1"},
        account_id=get_account_key(env="practice",kis=kis),
        position_cycle_id=str(pos["position_cycle_id"]),
        portfolio_epoch_id=str(pos["portfolio_epoch_id"]))
    with db.begin() as conn:
        conn.execute(sa.update(table).where(table.c.order_id==saved)
                     .values(status="FILLED",kis_odno="fake-partial-confirmed"))
    result = _tick(engine,pos,mark=94)
    assert kis.sell_quantities==[remainder], result
    assert result["client_order_key"]!=key
    restarted, resuming = _setup(monkeypatch, db, kis, mark=94)
    restarted._authoritative_balance = engine._authoritative_balance
    resuming.update(qty=remainder, kis_qty=remainder, orderable_qty=remainder)
    second = _tick(restarted,resuming,mark=94)
    assert kis.sell_quantities==[remainder], second
    assert len(orders.list_today_orders("practice",side="SELL",code="123450",status_exclude=()))==2
    db.dispose()
