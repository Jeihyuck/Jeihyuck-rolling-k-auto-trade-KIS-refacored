"""P08: Stage4 background writer must never run historical TP debt repair per cycle."""
import ast
import inspect

from trader.us.execution import authoritative_reconcile_worker as worker
from trader.us.runner import trade_session_runner as session
from trader.us.runner import trade_close_runner as close_runner


def _calls(function):
    tree = ast.parse(inspect.getsource(function))
    return {
        node.func.id if isinstance(node.func, ast.Name)
        else node.func.attr if isinstance(node.func, ast.Attribute)
        else ""
        for node in ast.walk(tree) if isinstance(node, ast.Call)
    }


def test_writer_loop_does_current_day_reconciliation_not_historical_recovery():
    calls = _calls(worker.main)
    assert "run_reconcile_once" in calls
    assert "publish_health" in calls
    assert "run_deferred_recovery_once" not in calls
    assert "report_stop_recovery_at_boundary" not in calls


def test_historical_recovery_stays_at_start_and_close_boundaries():
    # Prove both existing scheduled boundaries retain their read-only
    # diagnostics; no broker submission is added by this patch.
    assert "report_stop_recovery_at_boundary" in _calls(session.run_trade_session)
    assert "report_stop_recovery_at_boundary" in _calls(close_runner.run_trade_close)
