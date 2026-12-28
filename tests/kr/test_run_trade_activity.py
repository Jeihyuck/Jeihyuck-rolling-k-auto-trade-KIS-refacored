import ast
from pathlib import Path
from trader.kr.run_trade_activity import classify_run_trade_activity

BUY_ZERO = dict(buy_orders_requested=0, buy_orders_ack=0, buy_fills_confirmed=0)
SELL_ZERO = dict(sell_orders_requested=0, sell_orders_ack=0, sell_fills_confirmed=0)
SELL_3 = dict(sell_orders_requested=3, sell_orders_ack=3, sell_fills_confirmed=3)


def test_sell_only_tick_is_not_no_trade():
    status, activity, counts = classify_run_trade_activity(
        "OK_NO_TRADE", BUY_ZERO, SELL_3, eligible=True)
    assert status == "OK"
    assert activity == "CONFIRMED_ORDER_ACTIVITY"
    assert counts["sell_fills_confirmed"] == 3
    assert counts["buy_fills_confirmed"] == 0


def test_ack_without_fill_is_not_fill():
    status, activity, counts = classify_run_trade_activity(
        "NO_TRADE", BUY_ZERO, dict(sell_orders_requested=1, sell_orders_ack=1,
                                   sell_fills_confirmed=0), eligible=True)
    assert status == "OK"
    assert activity == "CONFIRMED_ORDER_ACTIVITY"
    assert counts["sell_fills_confirmed"] == 0


def test_attempt_only_and_unknown_not_promoted():
    for sell, expected in [({}, "UNKNOWN"),
                          (dict(sell_orders_requested=1, sell_orders_ack=0,
                                sell_fills_confirmed=0), "ATTEMPT_ONLY"),
                          (SELL_ZERO, "NO_ORDER_ACTIVITY")]:
        assert classify_run_trade_activity(
            "OK_NO_TRADE", BUY_ZERO, sell, eligible=True)[:2] == ("OK_NO_TRADE", expected)


def test_fault_and_nontrading_status_unchanged():
    for status in ("FATAL_RUNTIME", "OK_WITH_WARNINGS", "OK_DEGRADED", "SKIP_PHASE_WINDOW",
                   "RECOVERABLE_DB_TIMEOUT", "OK_MANUAL_REPLAY"):
        assert classify_run_trade_activity(status, BUY_ZERO, SELL_3, eligible=True)[0] == status
    assert classify_run_trade_activity(
        "OK_NO_TRADE", BUY_ZERO, SELL_3, eligible=False)[:2] == ("OK_NO_TRADE", "NOT_ELIGIBLE")


def test_buy_only_and_malformed_counters():
    assert classify_run_trade_activity(
        "OK_NO_CANDIDATES", dict(buy_orders_requested=1, buy_orders_ack=1,
                                 buy_fills_confirmed=1), SELL_ZERO, eligible=True)[0] == "OK"
    assert classify_run_trade_activity(
        "OK_NO_TRADE", BUY_ZERO, dict(sell_orders_requested=0, sell_orders_ack=True,
                                      sell_fills_confirmed=-1), eligible=True)[:2] == ("OK_NO_TRADE", "UNKNOWN")


def test_actual_runner_classifies_before_ledger_finish():
    path = Path(__file__).resolve().parents[2] / "trader/pb1_runner.py"
    tree = ast.parse(path.read_text())
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call)]
    classify = [n for n in calls if isinstance(n.func, ast.Name)
                and n.func.id == "classify_run_trade_activity"]
    finish = [n for n in calls if isinstance(n.func, ast.Attribute)
              and n.func.attr == "finish_run"
              and any(k.arg == "status" and isinstance(k.value, ast.Attribute)
                      and k.value.attr == "status" and isinstance(k.value.value, ast.Name)
                      and k.value.value.id == "result" for k in n.keywords)]
    assert len(classify) == 1
    assert any(n.lineno > classify[0].lineno for n in finish)
