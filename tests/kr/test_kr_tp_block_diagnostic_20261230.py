"""KR PB1 final-skip reason preserves real parity policy BLOCK, not a no-signal.

Actual PB1 _plan_exit_event + actual parity router, with SQLite position
audit and bounded fake broker/read evidence. No live KIS/DB.
"""
from contextlib import nullcontext
from types import SimpleNamespace

import pytest

from tests.kr.test_kr257_paper_stop36_e2e import _setup, _stored, _tick
from tests.kr.test_pr144_pb1_ambiguous_order_paths import RetryableSellKis, _new_db
from tests.kr.test_kr_us_profit_active_router_20261111 import FakeBalance
from trader.db.repos import OrdersRepo
from trader.kr import us_profit_execution_router as router
from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract


def _actual_case(monkeypatch, db, *, mark, unresolved=False, price_unavailable=False):
    kis = RetryableSellKis()
    kis.env = "practice"
    kis.get_price_snapshot = lambda *a, **kw: {} if price_unavailable else {"bid": mark}
    engine, pos = _setup(monkeypatch, db, kis, mark=mark)
    monkeypatch.setenv("KIS_ENV", "practice")
    monkeypatch.setenv("KR_SWING_US_PROFIT_MODE", "ACTIVE_PRACTICE")
    c = build_new_swing_parity_contract(
        strategy_owner="PB1", exit_policy_family="SWING_STAGED_EXIT",
        trade_horizon="SWING", position_action="NEW_POSITION_BUY",
        account_id="practice:offline-parity-fixture",
        trading_epoch_id="epoch-fixture",
        position_cycle_id=str(pos["position_cycle_id"]),
        runner_version="US_V3", code="123450",
    )
    pos.update(owner_strategy="pb1", status="OPEN")
    pos["position_meta"]["kr_us_profit_contract"] = c
    engine._authoritative_balance = FakeBalance(broker_qty=20, broker_orderable=20)
    monkeypatch.setattr(router, "get_account_key", lambda **kw: "practice:offline-parity-fixture")
    monkeypatch.setattr(router, "active_trading_epoch_id", lambda *a, **kw: "epoch-fixture")
    monkeypatch.setattr(router, "load_frozen_stage_states", lambda **kw: {
        "TP1":{"status":"NOT_TRIGGERED"}, "TP2":{"status":"NOT_TRIGGERED"},
        "TP3":{"status":"NOT_TRIGGERED"},
    })
    def unresolved_read(**kw):
        if unresolved:
            kw["diagnostic"].update({"fixture_only":"unresolved_sell"})
        return unresolved
    monkeypatch.setattr(router, "has_unresolved_kr_sell_orders", unresolved_read)
    return engine, pos, kis


def _assert_no_order(db, kis, result):
    assert result["exit_ok"] is False
    assert result["signal_hit"] is False
    assert result["decision"] == "SKIP"
    assert result["submit_attempted"] == result["submitted"] == 0
    assert result["terminal_event"] == "FINAL_SKIP"
    assert kis.sell_calls == 0
    assert OrdersRepo(db).list_today_orders(
        "practice", side="SELL", code="123450", status_exclude=(),
    ) == []


@pytest.mark.parametrize("mark", [109.0, 101.0])
def test_actual_unresolved_parity_final_db_reason_not_no_signal(monkeypatch, mark):
    db = _new_db()
    try:
        engine,pos,kis = _actual_case(monkeypatch,db,mark=mark,unresolved=True)
        result = _tick(engine,pos,mark=mark)
        _assert_no_order(db,kis,result)
        # The real policy blocks before testing TP threshold; high and low
        # price both retain BLOCK without claiming a proven executable signal.
        reason="KR_PROFIT_PARITY_UNRESOLVED_SELL_OR_ACK"
        assert result["router_reason"] == reason
        assert result["eval_reason"] == reason
        assert result["decision_reason"] == reason
        assert result["reasons"][0] == reason
        assert result["tp_trigger_assessment"] == "NOT_PROVEN_EXECUTABLE"
        assert result["order_result"] == "ORDER_SKIPPED_TP_EVALUATION_BLOCKED"
        assert result["order_skip_reasons"] == [reason]
        assert result["unresolved_sell_diagnostic"]["fixture_only"] == "unresolved_sell"
        engine._flush_exit_audit_updates()
        saved=_stored(db,pos)["last_exit_eval_json"]
        for field in ("eval_reason","decision_reason","router_reason","order_result",
                      "tp_trigger_assessment","signal_hit","exit_ok","submitted","submit_attempted"):
            assert saved[field] == result[field]
    finally:
        db.dispose()


def test_actual_parity_true_threshold_hold_remains_no_exit_signal(monkeypatch):
    db = _new_db()
    try:
        engine,pos,kis = _actual_case(monkeypatch,db,mark=101.0)
        result = _tick(engine,pos,mark=101.0)
        _assert_no_order(db,kis,result)
        assert result["router_reason"] == "KR_PROFIT_PARITY_TP_THRESHOLD_NOT_MET"
        assert result["eval_reason"] == result["decision_reason"] == "NO_EXIT_SIGNAL"
        assert result["order_result"] == "ORDER_SKIPPED_NO_SIGNAL"
        assert "tp_evaluation_status" not in result
    finally:
        db.dispose()


def test_actual_parity_missing_native_quote_is_block_not_no_signal(monkeypatch):
    db = _new_db()
    try:
        engine,pos,kis = _actual_case(monkeypatch,db,mark=109.0,price_unavailable=True)
        result = _tick(engine,pos,mark=109.0)
        _assert_no_order(db,kis,result)
        reason="KR_PROFIT_PARITY_KR_TP_PRICE_OR_BASIS_UNVERIFIED"
        assert result["eval_reason"] == result["router_reason"] == reason
        assert result["order_result"] == "ORDER_SKIPPED_TP_EVALUATION_BLOCKED"
    finally:
        db.dispose()


def test_exit_funnel_distinguishes_tp_evaluation_block_from_true_hold(monkeypatch,caplog):
    db=_new_db()
    try:
        engine,pos,kis=_actual_case(monkeypatch,db,mark=101.0)
        outcomes=iter([
            {"code":"123450","exit_ok":False,"signal_hit":False,
             "eval_reason":"KR_PROFIT_PARITY_UNRESOLVED_SELL_OR_ACK",
             "order_result":"ORDER_SKIPPED_TP_EVALUATION_BLOCKED"},
            {"code":"123451","exit_ok":False,"signal_hit":False,
             "eval_reason":"NO_EXIT_SIGNAL","order_result":"ORDER_SKIPPED_NO_SIGNAL"},
        ])
        monkeypatch.setattr(engine,"_plan_exit_event",lambda *a,**kw:next(outcomes))
        monkeypatch.setattr("trader.kr.exit_ack_probe_batch.exit_ack_probe_batch",
                            lambda *a,**kw:nullcontext())
        monkeypatch.setenv("KR_EXIT_ORDERED_OHLCV_READAHEAD","0")
        holdings=[SimpleNamespace(code=code,holding_qty=20,
            to_position_dict=lambda code=code:{**pos,"code":code,"holding_days":0})
            for code in ("123450","123451")]
        caplog.set_level("INFO",logger="trader.pb1_engine")
        engine._run_exit_always(holdings_for_exit=holdings,marks_fallback={})
        summary=engine._exit_summary_payload
        assert summary["checked"]==2 and summary["signal_hit_count"]==0
        assert summary["blocked_count"]==summary["tp_evaluation_blocked_count"]==1
        assert summary["no_exit_count"]==1
        assert summary["submitted"]==summary["submit_attempt_count"]==0
        assert "stage=tp_evaluation count=1" in caplog.text
        assert kis.sell_calls==0
    finally:
        db.dispose()
