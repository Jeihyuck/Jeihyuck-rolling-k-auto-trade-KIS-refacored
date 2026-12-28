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
    assert "_wait_kr_balance_retry" in calls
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


def test_exact_endpoint_open_duration_read_without_api_or_counter_increment():
    from threading import Lock
    import math
    import types
    wrapper=Path(__file__).resolve().parents[2]/"trader/kis_wrapper.py"
    tree=ast.parse(wrapper.read_text())
    helper=next(n for n in tree.body if isinstance(n,ast.FunctionDef)
                and n.name=="kr_balance_circuit_remaining_seconds")
    state={"endpoints":{
        "GET /uapi/domestic-stock/v1/trading/inquire-balance":{"open_until":156.0},
        "GET /uapi/domestic-stock/v1/trading/inquire-psbl-order":{"open_until":999.0},
    }}
    clock=types.SimpleNamespace(time=lambda:100.0)
    ns={"os":os,"math":math,"time":clock,"_KIS_BREAKER_LOCK":Lock(),
        "_load_breaker_state":lambda:state}
    exec(compile(ast.Module(body=[helper],type_ignores=[]),str(wrapper),"exec"),ns)
    remaining=ns[helper.name]
    assert remaining(env="practice")==56.0
    assert remaining(env="real")==0.0
    clock.time=lambda:156.0
    assert remaining(env="practice")==0.0 # other endpoint still open
    clock.time=lambda:100.0
    with patch.dict(os.environ,{"KR_BALANCE_CIRCUIT_FAST_FAIL":"0"}):
        assert remaining(env="practice")==0.0
    with patch.dict(os.environ,{"KR_KIS_DATA_BREAKER_ENABLED":"0"}):
        assert remaining(env="practice")==0.0
    assert state["endpoints"]["GET /uapi/domestic-stock/v1/trading/inquire-balance"]["open_until"]==156.0


def retry_wait():
    helper=next(n for n in TREE.body if isinstance(n,ast.FunctionDef)
                and n.name=="_wait_kr_balance_retry")
    ns={"datetime":__import__("datetime").datetime}
    exec(compile(ast.Module(body=[helper],type_ignores=[]),str(SOURCE),"exec"),ns)
    return ns[helper.name]


def test_56_second_circuit_events_no_early_full_tick_then_single_probe():
    from datetime import datetime,timedelta,timezone
    start=datetime(2026,12,28,0,0,tzinfo=timezone.utc)
    t=0.0;opened_until=56.0; events=[]; reads=[]
    def sleep(s):
        nonlocal t
        t+=s
        # Independent observer/producer keeps receiving data. No consumer
        # callback may route these to a whole tick inside the circuit wait.
        events.append(("bar",t));events.append(("fill",t))
    wait=retry_wait()
    def run(streak):
        _,pace=call(streak)
        return wait(delay_sec=pace,session_end_dt=start+timedelta(seconds=240),
            stop_requested=lambda:False,now=lambda:start+timedelta(seconds=t),
            monotonic=lambda:t,sleep=sleep,circuit_remaining=lambda:max(0.0,opened_until-t))
    assert run(0)=="ready"
    assert t==56.0 and len(events)>100
    reads.append(t)
    # First canonical retry fails, opens again; another event storm cannot
    # advance the next check. Order safety remains the existing canonical
    # gate, not this timing fixture.
    opened_until=112.0
    assert run(1)=="ready"
    reads.append(t)
    assert reads==[56.0,112.0]


def test_retry_wait_cancel_and_session_end():
    from datetime import datetime,timedelta,timezone
    start=datetime(2026,12,28,0,0,tzinfo=timezone.utc)
    wait=retry_wait()
    for stop_at,end,expected in [(3,100,"sigterm"),(100,4,"session_end")]:
        t=0.0
        def sleep(s):
            nonlocal t
            t+=s
        got=wait(delay_sec=5,session_end_dt=start+timedelta(seconds=end),
            stop_requested=lambda:t>=stop_at,now=lambda:start+timedelta(seconds=t),
            monotonic=lambda:t,sleep=sleep,circuit_remaining=lambda:56.0)
        assert got==expected and t==min(stop_at,end)


def test_circuit_extension_during_wait_and_no_wake_or_order_callbacks():
    from datetime import datetime,timedelta,timezone
    start=datetime(2026,12,28,0,0,tzinfo=timezone.utc)
    now=0.0; until=56.0
    def sleep(seconds):
        nonlocal now,until
        now+=seconds
        if now==30.0:until=70.0
    result=retry_wait()(delay_sec=5,session_end_dt=start+timedelta(seconds=100),
        stop_requested=lambda:False,now=lambda:start+timedelta(seconds=now),
        monotonic=lambda:now,sleep=sleep,circuit_remaining=lambda:max(0.0,until-now))
    assert now==70.0 and result=="ready"
    helper=next(n for n in TREE.body if isinstance(n,ast.FunctionDef)
                and n.name=="_wait_kr_balance_retry")
    calls={ast.unparse(n.func) for n in ast.walk(helper) if isinstance(n,ast.Call)}
    assert not any("order" in x or "probe" in x or "run_once" in x or "wake" in x for x in calls)
    assert calls <= {"monotonic","max","float","stop_requested","now","(session_end_dt - now()).total_seconds",
                     "circuit_remaining","sleep","min","receipt_step"}
