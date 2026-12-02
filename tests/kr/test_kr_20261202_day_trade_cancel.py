from datetime import date
from decimal import Decimal

import pytest

from trader.kr.day_trade_cancel import applied_economics_match, exact_cancel_proof, is_day_v2_sell
from trader.kr.day_trade_v2 import freeze_plan

DAY = date(2026, 12, 2)
ORDER = {"order_id":"id", "client_order_key":"key", "position_cycle_id":"cycle",
         "portfolio_epoch_id":"portfolio", "trading_epoch_id":"epoch",
         "env":"practice", "strategy":"pb1_pullback_close", "side":"SELL",
         "code":"108490", "kis_odno":"0000000042", "qty":7}
ROW = {"pdno":"108490", "sll_buy_dvsn_cd":"01", "ord_dt":"20261202", "odno":"0000000042",
       "cncl_yn":"N", "ord_qty":"7", "tot_ccld_qty":"2", "cncl_cfrm_qty":"5",
       "rjct_qty":"0", "rmn_qty":"0", "tot_ccld_amt":"609000", "avg_prvs":"304500"}
REQUEST = {"strategy_owner":"KR_STANDARD", "entry_exit_plan":freeze_plan({"trade_horizon":"DAY_TRADE"})}


def test_exact_native_cancel_and_owner():
    assert is_day_v2_sell(ORDER, REQUEST)
    assert not is_day_v2_sell({**ORDER,"code":"122630"}, REQUEST)
    assert not is_day_v2_sell(ORDER, {**REQUEST,"entry_exit_plan":{"trade_horizon":"SWING"}})
    proof = exact_cancel_proof(ROW, order=ORDER, trade_date=DAY)
    assert proof["filled_qty"] == 2 and proof["cancelled_qty"] == 5


@pytest.mark.parametrize("change", [
    {"pdno":"108491"}, {"odno":"43"}, {"ord_dt":"20261201"},
    {"sll_buy_dvsn_cd":"02"}, {"rmn_qty":"1"}, {"cncl_cfrm_qty":"4"},
    {"rjct_qty":"1"}, {"tot_ccld_amt":"1"}, {"avg_prvs":"0"},
])
def test_incomplete_or_wrong_native_cancellation_is_not_proof(change):
    assert exact_cancel_proof({**ROW,**change}, order=ORDER, trade_date=DAY) is None


def test_cancel_cannot_release_unapplied_or_foreign_economics():
    proof = exact_cancel_proof(ROW, order=ORDER, trade_date=DAY)
    resp = {"confirmed_fill_qty":2, "confirmed_fill_notional":609000}
    fill = {**{k:ORDER[k] for k in ("order_id","env","code","side","kis_odno",
             "position_cycle_id","portfolio_epoch_id","trading_epoch_id")},
            "qty":2, "price":Decimal("304500"), "broker_fill_id":"fill1",
            "fill_meta_json":{"fill_source":"daily_ccld_order_cumulative"}}
    assert applied_economics_match(ORDER, resp, [fill], ROW, proof)
    assert not applied_economics_match(ORDER, resp, [], ROW, proof)
    assert not applied_economics_match(ORDER, resp, [{**fill,"position_cycle_id":"other"}], ROW, proof)
    assert not applied_economics_match(ORDER, resp, [{**fill,"price":1}], ROW, proof)
    assert not applied_economics_match(ORDER, resp, [fill,fill], ROW, proof)
    assert not applied_economics_match(ORDER, {**resp,"confirmed_fill_qty":1}, [fill], ROW, proof)


def test_zero_fill_cancellation_needs_exact_terminal_broker_quantities():
    row = {**ROW,"tot_ccld_qty":"0","cncl_cfrm_qty":"7","tot_ccld_amt":"0","avg_prvs":"0"}
    proof = exact_cancel_proof(row, order=ORDER, trade_date=DAY)
    assert proof and applied_economics_match(ORDER, {}, [], row, proof)
    assert not applied_economics_match(ORDER, {"confirmed_fill_qty":1}, [], row, proof)


def test_cancel_readback_digest_and_original_day():
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from trader.kr.day_trade_cancel import persisted_cancel_proof
    order = {**ORDER, "created_at":datetime(2026,12,2,10,tzinfo=ZoneInfo("Asia/Seoul"))}
    proof = exact_cancel_proof(ROW, order=order, trade_date=DAY)
    resp = {**ROW, "confirmed_fill_qty":2, "day_v2_terminal_cancellation_proof":proof,
            "day_v2_cancellation_row":dict(ROW)}
    assert persisted_cancel_proof(order, resp) == proof
    assert persisted_cancel_proof(order, {**resp,"day_v2_cancellation_row":{**ROW,"avg_prvs":"304499"}}) is None
    assert persisted_cancel_proof({**order,"created_at":datetime(2026,12,1,10)}, resp) is None
    assert persisted_cancel_proof(order, {**resp,"confirmed_fill_qty":1}) is None
