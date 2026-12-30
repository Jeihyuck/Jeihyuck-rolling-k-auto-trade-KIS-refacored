"""Locally locked KR practice AM dual-clock supervisor.

Replaces the GNU timeout only for the exact wrapper-owned AM child. The wall
schedule is immutable 12:55 KST; the normal configured monotonic budget is
unchanged. Elapsed-clock discrepancies are reported, not used to increase
any budget. This is not a physical clock-source diagnosis.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date, datetime, time as tod
import json
import math
import os
import signal
import subprocess
import sys
import time
from zoneinfo import ZoneInfo

DIVERGENCE_MIN_SECONDS = 60.0
WALL_ROLLBACK_TOLERANCE = 0.5
POLL_SECONDS = 0.25
KILL_GRACE_SECONDS = 30.0


@dataclass
class SessionClockGuard:
    started_wall: float
    started_mono: float
    end_wall: float
    base_timeout: float
    previous_wall: float | None = None
    previous_mono: float | None = None

    def __post_init__(self):
        if not all(math.isfinite(x) for x in (
            self.started_wall, self.started_mono, self.end_wall, self.base_timeout
        )) or not 0 < self.started_wall < self.end_wall or self.started_mono < 0 or not 0 < self.base_timeout <= 86400:
            raise ValueError("KR_AM_CLOCK_OR_SCHEDULE_UNVERIFIED")
        self.previous_wall = self.started_wall
        self.previous_mono = self.started_mono

    def observe(self, wall, mono):
        """Return (stop reason or None, no extension)."""
        if (not math.isfinite(wall) or not math.isfinite(mono)
                or wall <= 0 or mono < self.previous_mono
                or wall < self.previous_wall - WALL_ROLLBACK_TOLERANCE
                or wall < self.started_wall - WALL_ROLLBACK_TOLERANCE):
            return "CLOCK_EVIDENCE_INVALID_OR_ROLLBACK", False
        self.previous_wall = max(self.previous_wall, wall)
        self.previous_mono = mono
        elapsed_wall = wall-self.started_wall
        elapsed_mono = mono-self.started_mono
        remain = self.end_wall-wall
        if remain <= 0:
            return "WALL_SESSION_END", False
        if elapsed_wall >= self.base_timeout:
            return "WALL_ELAPSED_CAP", False
        if elapsed_mono >= self.base_timeout:
            if elapsed_mono-elapsed_wall >= DIVERGENCE_MIN_SECONDS:
                return "MONOTONIC_CAP_BEFORE_WALL_END_CLOCK_DIVERGENCE", False
            return "MONOTONIC_CONFIGURED_CAP", False
        return None, False

    def evidence(self, wall, mono, boot=None, boot_start=None):
        def rounded(v):
            return round(v, 3) if math.isfinite(v) else None
        return {
            "elapsed_wall_sec": rounded(wall-self.started_wall),
            "elapsed_monotonic_sec": rounded(mono-self.started_mono),
            "elapsed_clock_difference_sec": rounded(
                (mono-self.started_mono)-(wall-self.started_wall)),
            "wall_remaining_sec": rounded(self.end_wall-wall),
            "base_monotonic_cap_sec": self.base_timeout,
            "absolute_monotonic_cap_sec": self.base_timeout,
            "elapsed_boottime_sec": rounded(boot-boot_start) if boot is not None and boot_start is not None else None,
            "boottime_minus_monotonic_sec": rounded((boot-boot_start)-(mono-self.started_mono)) if boot is not None and boot_start is not None else None,
            "observed_utc": datetime.fromtimestamp(wall,ZoneInfo("UTC")).isoformat() if math.isfinite(wall) and 0<wall<253402300799 else None,
            "planned_end_utc": datetime.fromtimestamp(self.end_wall,ZoneInfo("UTC")).isoformat(),
            "clock_run_key": _clock_run_key(),
            "physical_clock_cause": "UNVERIFIED",
        }


def _clock_run_key():
    key=os.getenv("KR_CHILD_CLOCK_RUN_KEY","")
    return key if len(key)==16 and key.isascii() and key.isalpha() else "UNVERIFIED"


def _boot_clock():
    try:
        return time.clock_gettime(time.CLOCK_BOOTTIME)
    except (AttributeError,OSError,ValueError):
        return None


def _log(event, **fields):
    fields.setdefault("clock_run_key",_clock_run_key())
    try:
        print("[KR_AM][WALL_SUPERVISOR]["+event+"] "+json.dumps(fields,sort_keys=True),flush=True)
        return True
    except OSError:
        # Diagnostics cannot orphan the child.
        return False


def _normalized_rc(rc):
    return 128-rc if rc < 0 else rc


def _stop_child(proc, reason, *, external_signal=None):
    # Classify the actual stop trigger in the wrapper's return contract.
    # Native child exits/races still preserve their independent return code.
    timeout_reasons={"WALL_ELAPSED_CAP","MONOTONIC_CONFIGURED_CAP",
                     "MONOTONIC_CAP_BEFORE_WALL_END_CLOCK_DIVERGENCE"}
    if reason=="EXTERNAL_SIGNAL_RECEIVED_SENDER_UNVERIFIED":
        stop_rc=128+external_signal if external_signal in {signal.SIGTERM,signal.SIGINT} else 125
    elif reason in timeout_reasons:
        stop_rc=124
    elif reason=="WALL_SESSION_END":
        stop_rc=None  # preserve real child's status, including clean return
    else:
        stop_rc=125
    # Exactly the separate group created for this one child in the same SID.
    rc=proc.poll()
    if rc is not None:
        _log("CHILD_RETURN",reason="NATIVE_CHILD_EXIT_BEFORE_SIGNAL",child_rc=_normalized_rc(rc))
        return _normalized_rc(rc)
    sent=False
    try:
        os.killpg(proc.pid,signal.SIGTERM)
        sent=True
    except ProcessLookupError:
        pass
    _log("TERM",reason=reason,signal_sender="OWN_SUPERVISOR" if sent else "UNVERIFIED_EXIT_RACE",
         signal_sent=sent,kill_grace_sec=KILL_GRACE_SECONDS)
    try:
        rc=proc.wait(timeout=KILL_GRACE_SECONDS)
        _log("CHILD_RETURN",reason=reason,child_rc=_normalized_rc(rc))
        native_rc=_normalized_rc(rc)
        if not sent or native_rc==137 or stop_rc is None:
            return native_rc
        return stop_rc
    except subprocess.TimeoutExpired:
        # Never release an economic claim or restart the child. The exact
        # inherited lock and child marker remain the handoff authority.
        if proc.poll() is None:
            try:
                os.killpg(proc.pid,signal.SIGKILL)
            except ProcessLookupError:
                pass
        try:
            proc.wait(timeout=1)
            state="RETURNED"
        except subprocess.TimeoutExpired:
            state="CHILD_EXIT_UNVERIFIED"
        _log("KILL",reason=reason,child_state=state,physical_kill_cause="UNVERIFIED")
        return 137


def supervise(command, *, guard, lock_fd, entry_cutoff, wall_clock=time.time,
              monotonic=time.monotonic, sleep=time.sleep, boottime=_boot_clock):
    # SIGTERM from outside is not permission to continue or start a new child.
    requested={"signal":None}
    def received(signum,_frame):
        requested["signal"]=signum
    old={s:signal.signal(s,received) for s in (signal.SIGTERM,signal.SIGINT)}
    proc=None
    try:
        wall,mono=wall_clock(),monotonic()
        boot_start=boottime()
        def evidence(wall,mono):
            return guard.evidence(wall,mono,boottime(),boot_start)
        last_sample=mono
        reason,_=guard.observe(wall,mono)
        if (reason
                or not math.isfinite(entry_cutoff)
                or not guard.started_wall < entry_cutoff <= guard.end_wall
                or wall>=entry_cutoff or requested["signal"] is not None):
            _log("NO_CHILD",reason=reason or "ENTRY_CUTOFF_OR_EXTERNAL_STOP",
                 **evidence(wall,mono))
            return 125
        # New BUY authority closes at the earlier original cap or monotonic projection
        # of the wall entry cutoff, plus the live wall cutoff itself.
        buy_mono_cutoff=min(guard.started_mono+guard.base_timeout,
                            guard.started_mono+(entry_cutoff-guard.started_wall))
        child_env={**os.environ,"KR_AM_WALL_GUARD_ACTIVE":"1",
                   "KR_AM_WALL_ENTRY_CUTOFF_EPOCH":str(entry_cutoff),
                   "KR_AM_BUY_MONOTONIC_CUTOFF":str(buy_mono_cutoff)}
        # Same wrapper->supervisor->child parent depth and original WSL SID
        # as GNU timeout. The child gets its own group for precise signals,
        # without creating a detached login/session, and retains the exact FD.
        proc=subprocess.Popen(command,env=child_env,pass_fds=(lock_fd,),
                              process_group=0)
        if not _log("START",**evidence(wall,mono)):
            return _stop_child(proc,"START_EVIDENCE_LOG_UNAVAILABLE")
        while True:
            rc=proc.poll()
            if rc is not None:
                try:
                    fields=evidence(wall_clock(),monotonic())
                except (ValueError,TypeError,OverflowError,OSError):
                    fields={"clock_evidence":"UNVERIFIED"}
                _log("CHILD_RETURN",reason="NATIVE_CHILD_EXIT",child_rc=_normalized_rc(rc),**fields)
                return _normalized_rc(rc)
            try:
                wall,mono=wall_clock(),monotonic()
                reason,_=guard.observe(wall,mono)
                if mono-last_sample>=60:
                    _log("CLOCK_SAMPLE",**evidence(wall,mono))
                    last_sample=mono
            except (ValueError,TypeError,OverflowError):
                reason="CLOCK_EVIDENCE_UNAVAILABLE"
            if requested["signal"] is not None:
                reason="EXTERNAL_SIGNAL_RECEIVED_SENDER_UNVERIFIED"
            if reason:
                try:
                    _log("STOP",reason=reason,**evidence(wall,mono))
                except (ValueError,TypeError,OverflowError):
                    _log("STOP",reason=reason,clock_evidence="UNVERIFIED")
                return _stop_child(proc,reason,external_signal=requested["signal"])
            sleep(POLL_SECONDS)
    except BaseException:
        # Unexpected supervisor failure must not orphan a live trading child.
        if proc is not None and proc.poll() is None:
            return _stop_child(proc,"SUPERVISOR_FAILURE")
        raise
    finally:
        for signum,handler in old.items():
            signal.signal(signum,handler)


def main(argv=None):
    parser=argparse.ArgumentParser()
    parser.add_argument("--timeout-sec",required=True,type=int)
    args=parser.parse_args(argv)
    # process_group is supported by CPython 3.11+ (the WSL operational
    # interpreter and CI baseline). Never silently detach SID or drop group
    # ownership on an older interpreter.
    if sys.version_info < (3,11):
        _log("NO_CHILD",reason="SUPERVISOR_PYTHON_VERSION_UNVERIFIED")
        return 125
    # No fallback to a less protected path if the locally-owned practice
    # wrapper cannot establish the exact inherited lock and session/date.
    from trader.kr.session_child_identity import verified_wrapper_owner
    owner=verified_wrapper_owner("practice","am",direct_parent=True)
    try:
        if owner is None or os.getenv("PB1_AM_SESSION_END")!="12:55":
            raise ValueError("KR_AM_OWNER_OR_SCHEDULE_UNVERIFIED")
        end=datetime.combine(date.fromisoformat(owner.day),tod(12,55),
                             tzinfo=ZoneInfo("Asia/Seoul")).timestamp()
        grace=int(os.getenv("PB1_SESSION_EXIT_GRACE_SEC","15"))
        if not 0<=grace<=30:
            raise ValueError("KR_AM_EXIT_GRACE_UNVERIFIED")
        guard=SessionClockGuard(time.time(),time.monotonic(),end,args.timeout_sec)
        fd=int(os.environ["NULLIM_SESSION_LOCK_FD"])
        return supervise([sys.executable,"-m","trader.kr.runner.trade_session_runner",
                          "--session","am","--env","practice"],
                         guard=guard,lock_fd=fd,entry_cutoff=end-grace)
    except (KeyError,ValueError,TypeError,OverflowError,OSError) as exc:
        _log("NO_CHILD",reason="OWNER_CLOCK_OR_LAUNCH_UNVERIFIED",error_type=type(exc).__name__)
        return 125


if __name__=="__main__":
    raise SystemExit(main())
