"""No broker/DB access: execute exact runner helper and exact loop branch."""
import ast
import os
from pathlib import Path
from unittest.mock import patch

SOURCE=Path(__file__).resolve().parents[2]/"trader/pb1_runner.py"
TREE=ast.parse(SOURCE.read_text())
HELPER=next(n for n in TREE.body if isinstance(n,ast.FunctionDef) and n.name=="_kr_balance_retry_delay")
NS={"os":os}
exec(compile(ast.Module(body=[HELPER],type_ignores=[]),str(SOURCE),"exec"),NS)
delay=NS["_kr_balance_retry_delay"]


def call(count=0,status="DEGRADED_BALANCE_UNKNOWN",env="practice",session="am",remaining=600):
    return delay(env=env,session_kind=session,result_status=status,consecutive=count,remaining_s=remaining)


def test_observed_burst_paced_and_fresh_recovery_resets():
    # 19 reported failed ticks in approximately 124 s. Retain 2 s processing
    # and model eager wake after failures; do not claim native HTTP measurements.
    t=0
    streak=0
    waits=[]
    while t < 124:
        t+=2
        streak,wait=call(streak)
        waits.append(wait)
        t+=wait
    assert waits==[5,10,20,30,30,30]
    assert len(waits)<19
    assert call(streak,status="OK")== (0,None)
    assert call(0)==(1,5)


def test_no_change_other_status_or_scope():
    for status in ("OK_NO_TRADE","BLOCKED_RECONCILE","DEGRADED_DB_TIMEOUT","OK"):
        assert call(3,status=status)==(0,None)
    assert call(3,env="real")== (0,None)
    assert call(3,session="close")== (0,None)
    with patch.dict(os.environ,{"KR_BALANCE_UNKNOWN_RETRY_PACING":"0"}):
        assert call(3)== (0,None)


def test_session_end_and_non_overlapping_order_state():
    assert call(3,remaining=4)==(4,4)
    assert call(3,remaining=0)==(4,0)
    assert call(100)==(4,30)


def test_actual_loop_pacing_precedes_success_wake_and_does_not_consume_events():
    branch=next(n for n in ast.walk(TREE) if isinstance(n,ast.If)
        and ast.unparse(n.test)=="balance_retry_delay is not None")
    assert isinstance(branch.body[-1],ast.Continue)
    calls=[ast.unparse(n.func) for n in ast.walk(branch) if isinstance(n,ast.Call)]
    assert "time_mod.sleep" in calls
    assert not any("wake" in n or "probe" in n or "run_once" in n for n in calls)
    success=[n.lineno for n in ast.walk(TREE) if isinstance(n,ast.If)
        and ast.unparse(n.test)=='result_status == "NONTRADING_SMOKE_DONE"']
    # ast.unparse may prefer single quotes; find by value instead.
    if not success:
        success=[n.lineno for n in ast.walk(TREE) if isinstance(n,ast.If)
            and isinstance(n.test,ast.Compare) and isinstance(n.test.left,ast.Name)
            and n.test.left.id=="result_status" and isinstance(n.test.comparators[0],ast.Constant)
            and n.test.comparators[0].value=="NONTRADING_SMOKE_DONE"]
    assert success and branch.lineno < max(success)
