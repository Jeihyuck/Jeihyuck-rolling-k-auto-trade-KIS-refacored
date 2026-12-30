"""Dual-clock AM supervisor: real process/lock handoff, fake clocks and BUY seam.

No KIS, production DB, actual order or trading-session runner is executed.
"""
import os
import sys
import time
from pathlib import Path

import pytest

from scripts.kr_am_wall_supervisor import SessionClockGuard, main, supervise
from trader.kr import session_stop
from tests.kr.test_kr_session_child_handoff import make_lock, run_child


def test_exact_archive_shaped_divergence_continuation_bounded():
    # Wall launch to planned close = 14,370s; outer timer at 15,000s
    # monotonic but elapsed wall only 13,850s. Original GNU timeout stops.
    g=SessionClockGuard(1000,100,15370,15000)
    assert g.observe(14850,15100)==(None,True)
    assert g.continuation
    assert g.observe(15000,15300)==(None,False)
    assert g.observe(15300,15700)==("MONOTONIC_HARD_CAP",False)
    assert g.evidence(14850,15100)["elapsed_clock_difference_sec"]==1150


def test_wall_forward_close_backward_jump_and_unknown_fail_closed():
    for wall,mono,reason in [
        (15370,1000,"WALL_SESSION_END"),
        (float("nan"),1000,"CLOCK_EVIDENCE_INVALID_OR_ROLLBACK"),
        (1100,99,"CLOCK_EVIDENCE_INVALID_OR_ROLLBACK"),
    ]:
        assert SessionClockGuard(1000,100,15370,15000).observe(wall,mono)==(reason,False)
    g=SessionClockGuard(1000,100,15370,15000)
    assert g.observe(1100,200)==(None,False)
    assert g.observe(1090,201)==("CLOCK_EVIDENCE_INVALID_OR_ROLLBACK",False)
    # No extension granted for a long remaining wall interval, a normal
    # clock, or loss of continuation evidence on a later observation.
    assert SessionClockGuard(1000,100,15370,15000).observe(14000,15100)==(
        "MONOTONIC_BASE_CAP_NO_CONTINUATION",False)
    g=SessionClockGuard(1000,100,17000,15000)
    assert g.observe(16000,15100)==("WALL_ELAPSED_CAP",False)
    g=SessionClockGuard(1000,100,15370,15000)
    assert g.observe(14850,15100)==(None,True)
    assert g.observe(14840,15101)==("CLOCK_EVIDENCE_INVALID_OR_ROLLBACK",False)


def test_missing_owner_no_native_child(monkeypatch):
    monkeypatch.setenv("PB1_AM_SESSION_END","12:55")
    monkeypatch.setattr("trader.kr.session_child_identity.verified_wrapper_owner",lambda *a,**k:None)
    monkeypatch.setattr("scripts.kr_am_wall_supervisor.subprocess.Popen",
                        lambda *a,**k:pytest.fail("unverified owner may not launch"))
    assert main(["--timeout-sec","15000"])==125


def test_old_python_fails_closed_without_starting_detached_child(monkeypatch):
    monkeypatch.setattr("scripts.kr_am_wall_supervisor.sys.version_info",(3,10,0))
    monkeypatch.setattr("scripts.kr_am_wall_supervisor.subprocess.Popen",
                        lambda *a,**k:pytest.fail("unsupported interpreter may not start"))
    assert main(["--timeout-sec","15000"])==125


def test_no_new_child_after_original_cap_or_wall_entry_cutoff(monkeypatch):
    monkeypatch.setattr("scripts.kr_am_wall_supervisor.subprocess.Popen",
                        lambda *a,**k:pytest.fail("late supervisor may not create new child"))
    assert supervise(["never"],guard=SessionClockGuard(1000,100,15370,15000),
        lock_fd=-1,entry_cutoff=15355,wall_clock=lambda:14850,
        monotonic=lambda:15100)==125
    assert supervise(["never"],guard=SessionClockGuard(1000,100,15370,15000),
        lock_fd=-1,entry_cutoff=15355,wall_clock=lambda:15356,
        monotonic=lambda:14000)==125


def test_real_supervisor_preserves_exact_inherited_owner_and_child_handoff(tmp_path):
    fd,env=make_lock(tmp_path,"am")
    child_code=(
        "import os,signal,time,json; "
        "from trader.kr.session_child_identity import verified_wrapper_owner,bind_child; "
        "o=verified_wrapper_owner('practice','am'); assert o is not None; "
        "m=bind_child(o); assert m['state']=='STARTED'; "
        "assert m['child_sid']==os.getsid(o.pid) and m['child_pgid']==m['child_pid']; "
        "assert os.environ['KR_AM_WALL_GUARD_ACTIVE']=='1'; "
        "assert float(os.environ['KR_AM_BUY_MONOTONIC_CUTOFF'])>0; "
        "print('EXACT_OWNER_AND_LOCK:'+str(m['child_pid']),flush=True); "
        "signal.signal(signal.SIGTERM,lambda *_: exit(0)); "
        "time.sleep(30)"
    )
    parent_code=(
        "import os,sys,time; "
        "from trader.kr.session_child_identity import verified_wrapper_owner; "
        "from scripts.kr_am_wall_supervisor import SessionClockGuard,supervise; "
        "assert verified_wrapper_owner('practice','am',direct_parent=True) is not None; "
        "w=time.time(); m=time.monotonic(); "
        f"r=supervise([sys.executable,'-c',{child_code!r}],guard=SessionClockGuard(w,m,w+120,2),"
        "lock_fd=int(os.environ['NULLIM_SESSION_LOCK_FD']),entry_cutoff=w+110); "
        "assert r==124; print('SUPERVISOR_RETURN_124',flush=True)"
    )
    try:
        first=run_child(env,fd,tmp_path,parent_code)
        assert first.stdout.count("EXACT_OWNER_AND_LOCK:")==1
        # With both real clocks progressing normally, either simultaneous
        # 2s cap can win the poll. Neither may grant continuation.
        assert any(f'"reason": "{reason}"' in first.stdout for reason in
                   ("MONOTONIC_BASE_CAP_NO_CONTINUATION", "WALL_ELAPSED_CAP"))
        assert "[BOUNDED_CONTINUATION]" not in first.stdout
        assert "SUPERVISOR_RETURN_124" in first.stdout
        # A later explicit owner-scoped launch sees the same lock inode but
        # the exact earlier child has exited. No automatic resubmit/restart.
        second=run_child(env,fd,tmp_path,parent_code)
        assert second.stdout.count("EXACT_OWNER_AND_LOCK:")==1
        assert first.stdout.split("EXACT_OWNER_AND_LOCK:",1)[1].splitlines()[0] != second.stdout.split("EXACT_OWNER_AND_LOCK:",1)[1].splitlines()[0]
    finally:
        os.close(fd)


def test_new_buy_fenced_even_during_bounded_continuation_and_uncertain_post_preserved(monkeypatch):
    monkeypatch.setenv("KR_AM_WALL_GUARD_ACTIVE","1")
    monkeypatch.setenv("KR_AM_WALL_ENTRY_CUTOFF_EPOCH",str(time.time()+60))
    monkeypatch.setenv("KR_AM_BUY_MONOTONIC_CUTOFF",str(time.monotonic()+60))
    assert not session_stop.supervised_am_entry_cutoff_reached(
        realtime=lambda:float(os.environ["KR_AM_WALL_ENTRY_CUTOFF_EPOCH"])-1,
        monotonic=lambda:float(os.environ["KR_AM_BUY_MONOTONIC_CUTOFF"])-1)
    assert session_stop.supervised_am_entry_cutoff_reached(
        realtime=lambda:float(os.environ["KR_AM_WALL_ENTRY_CUTOFF_EPOCH"])+1,
        monotonic=lambda:float(os.environ["KR_AM_BUY_MONOTONIC_CUTOFF"])-1)
    posts=[]
    def boundary():
        session_stop.check_native_http_stop(environment="practice",method="POST",
            path="/uapi/domestic-stock/v1/trading/order-cash",native_boundary=True)
        posts.append("fake_order")
    def before_http():
        monkeypatch.setenv("KR_AM_BUY_MONOTONIC_CUTOFF",str(time.monotonic()-1))
        boundary()
    with pytest.raises(session_stop.PB1SessionStopBeforeBuy):
        session_stop.call_pb1_buy(lambda:False,before_http)
    assert posts==[]
    monkeypatch.setenv("KR_AM_BUY_MONOTONIC_CUTOFF",str(time.monotonic()+60))
    def lost_response_then_retry():
        boundary()
        monkeypatch.setenv("KR_AM_BUY_MONOTONIC_CUTOFF",str(time.monotonic()-1))
        boundary()
    with pytest.raises(session_stop.PB1SessionStopOrderOutcomeUnknown):
        session_stop.call_pb1_buy(lambda:False,lost_response_then_retry)
    assert posts==["fake_order"]
    # Missing proof fails closed, and an unbound non-PB1 native strategy
    # does not inherit the owner-specific BUY scope.
    monkeypatch.delenv("KR_AM_BUY_MONOTONIC_CUTOFF")
    with pytest.raises(session_stop.PB1SessionStopBeforeBuy):
        session_stop.call_pb1_buy(lambda:False,boundary)
    session_stop.check_native_http_stop(environment="practice",method="POST",
        path="/uapi/domestic-stock/v1/trading/order-cash",native_boundary=True)
    assert posts==["fake_order"]
    monkeypatch.delenv("KR_AM_WALL_GUARD_ACTIVE")
    session_stop.call_pb1_buy(lambda:False,boundary)
    assert posts==["fake_order","fake_order"]


def test_only_locally_locked_practice_am_wrapper_changes():
    src=(Path(__file__).resolve().parents[2]/"scripts/wsl/run-kr-am.sh").read_text()
    assert 'if [[ "$_kr_child_evidence_enabled" == "1" ]]; then' in src
    assert 'python -m scripts.kr_am_wall_supervisor --timeout-sec "$KR_AM_SESSION_TIMEOUT_SEC"' in src
    assert 'timeout --verbose --kill-after=30s "${KR_AM_SESSION_TIMEOUT_SEC}" python -m trader.kr.runner.trade_session_runner' in src
    assert 'PB1_AM_SESSION_END="12:55"' in src
