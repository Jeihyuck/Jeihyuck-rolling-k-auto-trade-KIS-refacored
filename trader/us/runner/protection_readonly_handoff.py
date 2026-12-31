"""AM→PM bounded *read-only* protection continuity, never an order writer.

The scheduled AM cleanup ends before the PM task starts. A same-day pinned
code, account-scoped singleton observer may survive that cleanup until the
PM strategy child independently proves fresh protection. Its hard-stop-only
evidence is never promoted to full coverage or an order permission.
"""
from __future__ import annotations

import argparse
from datetime import datetime, time as dt_time, timedelta
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid
from zoneinfo import ZoneInfo

_NY = ZoneInfo("America/New_York")
_SCOPE = "US_READONLY_AM_PM_HANDOFF"
_MAX_LIFETIME_SEC = 25*60
_READ_INTERVAL_SEC = 35.0
_READ_TIMEOUT_SEC = 15.0


def handoff_window(now, trade_date, *, regular_close):
    """Read-only period only; no early-close PM or out-of-day admission."""
    if now.tzinfo is None or now.astimezone(_NY).date().isoformat()!=str(trade_date):
        return None
    now=now.astimezone(_NY)
    if regular_close<=dt_time(13,0):
        return None
    start=datetime.combine(now.date(),dt_time(12,40),tzinfo=_NY)
    end=min(datetime.combine(now.date(),dt_time(13,5),tzinfo=_NY),
            datetime.combine(now.date(),regular_close,tzinfo=_NY))
    return (start,end) if start<=now<end else None


def _valid_scope(scope):
    account=scope.get("account_digest") if isinstance(scope,dict) else None
    return (isinstance(scope,dict) and scope.get("env")=="practice"
            and isinstance(account,str) and len(account)==64
            and all(c in "0123456789abcdef" for c in account))


def _valid_sha(value):
    return isinstance(value,str) and len(value)==40 and all(c in "0123456789abcdef" for c in value)


def _boot_id():
    try:
        return Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    except OSError:
        return ""


def _pid_start(pid):
    try:
        # /proc stat field 22 (after the executable name in parentheses).
        return Path(f"/proc/{int(pid)}/stat").read_text().rsplit(")",1)[1].split()[19]
    except (OSError,ValueError,IndexError,TypeError):
        return ""


def _pinned_head(sha):
    if not _valid_sha(sha):
        return False
    try:
        return subprocess.run(["git","rev-parse","HEAD"],capture_output=True,text=True,
                              check=True,timeout=2).stdout.strip()==sha
    except (OSError,subprocess.SubprocessError):
        return False


def _paths(directory,scope):
    if not _valid_scope(scope):
        raise ValueError("handoff practice account required")
    prefix=Path(directory)/f"{scope['account_digest']}.readonly-handoff"
    return prefix.with_suffix(".readonly-handoff.json"),prefix.with_suffix(".readonly-handoff.ack.json"),prefix.with_suffix(".readonly-handoff.lock")


def _read(path):
    try:
        data=json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data,dict) else {}
    except (OSError,ValueError,TypeError):
        return {}


def _atomic(path,data):
    tmp=path.with_name(path.name+"."+uuid.uuid4().hex+".tmp")
    with os.fdopen(os.open(tmp,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),"w",encoding="utf-8") as f:
        json.dump(data,f,sort_keys=True,allow_nan=False)
    os.replace(tmp,path)


def _readonly_env(base):
    return {**base,"US_KIS_ORDER_ALLOWED":"0","US_ORDER_ARMED":"0","US_STAGE4_WRITER_AUTHORIZED":"0",
            "US_LIVE_TRADING_ENABLED":"0","LIVE_TRADING_ENABLED":"0",
            "ALLOW_REAL_ORDER":"0","DISABLE_REAL_TRADING":"1","DRY_RUN":"1"}


def _read_only_armed():
    return (os.getenv("KIS_ENV","").lower()=="practice"
            and os.getenv("WSL_RUN_MARKET","").upper()=="US"
            and os.getenv("US_SHARED_KIS_LIMITER_ENABLED","0")=="1"
            and os.getenv("US_KIS_ORDER_ALLOWED")=="0"
            and os.getenv("US_ORDER_ARMED")=="0"
            and os.getenv("US_STAGE4_WRITER_AUTHORIZED")=="0"
            and os.getenv("US_LIVE_TRADING_ENABLED")=="0"
            and os.getenv("ALLOW_REAL_ORDER")=="0" and os.getenv("DRY_RUN")=="1")


def summarize_observation(result, now):
    """Only native completed hard-only observations, not a heartbeat or order."""
    pb1=result.get("pb1_protection") if isinstance(result,dict) else None
    pb1=pb1 if isinstance(pb1,dict) else {}
    rows=pb1.get("rows") if isinstance(pb1.get("rows"),list) else []
    latest=[]
    for row in rows:
        observed=row.get("evaluated_mono") if isinstance(row,dict) else None
        if (not isinstance(observed,(int,float)) or not math.isfinite(observed)
                or not 0<=now-observed<=60 or row.get("order_authorized") is not False
                or row.get("decision") not in {"HARD_STOP_SIGNAL","NO_HARD_STOP_SIGNAL"}
                or not isinstance(row.get("symbol"),str) or not row.get("symbol")):
            continue
        latest.append({"symbol":row["symbol"],"evaluated_mono":observed,"decision":row["decision"]})
    expected=pb1.get("roster_symbols")
    complete=bool(pb1.get("scope")=="PB1_HARD_STOP_ONLY"
        and pb1.get("full_protection")=="NOT_ASSESSED" and pb1.get("order_authorized") is False
        and pb1.get("status")=="HARD_STOP_ONLY_EVALUATED" and pb1.get("roster_authoritative") is True
        and pb1.get("unknown_symbols")==[] and isinstance(expected,list) and expected
        and len(latest)==len(rows)==len(expected)
        and set(row["symbol"] for row in latest)==set(expected)
        and len(set(expected))==len(expected))
    tqqq_at=result.get("evaluated_mono") if isinstance(result,dict) else None
    tqqq=bool(isinstance(tqqq_at,(int,float)) and math.isfinite(tqqq_at)
        and 0<=now-tqqq_at<=60 and result.get("status")=="VALID_EVALUATION"
        and result.get("strategy_owner")=="TQQQ_INFINITE" and result.get("order_authorized") is False
        and result.get("decision") in {"HOLD","SELL_SIGNAL"})
    proved_times=([x["evaluated_mono"] for x in latest] if complete else [])+([tqqq_at] if tqqq else [])
    native_complete=result.get("native_all_venues_complete") is True if isinstance(result,dict) else False
    native_empty=bool(native_complete and result.get("native_standard_empty_and_db_empty") is True
                      and result.get("native_standard_held_count")==0)
    tqqq_absent=bool(native_complete and result.get("native_tqqq_held") is False)
    complete_readonly=bool(native_complete and (complete or native_empty) and (tqqq or tqqq_absent))
    if complete_readonly and not proved_times:
        source_at=result.get("native_balance_observed_mono")
        received=result.get("native_balance_received_mono")
        if (isinstance(source_at,(int,float)) and isinstance(received,(int,float))
                and math.isfinite(source_at) and math.isfinite(received)
                and 0<=source_at<=received<=now and now-source_at<=60):
            proved_times=[source_at]  # explicitly verified empty broker+DB roster
        else:
            complete_readonly=False
    return {"pb1_hard_only_complete":complete,"pb1_rows":latest,
            "native_standard_empty":native_empty,"native_tqqq_absent":tqqq_absent,
            "all_readonly_lanes_observed":complete_readonly,
            "pb1_unknown_symbols":pb1.get("unknown_symbols") or [],
            "tqqq_readonly_valid":tqqq,"oldest_proved_mono":min(proved_times) if proved_times else None,
            "received_mono":now,"full_protection":"NOT_ASSESSED","order_authorized":False}


def _verified_state(state,scope,trade_date,sha,now,boot,*,pid_reader=_pid_start):
    try:
        if (not boot or state["boot_id"]!=boot or state["scope"]!=scope
                or state["trade_date"]!=str(trade_date) or state["code_sha"]!=sha
                or state["mode"]!=_SCOPE or state["order_authorized"] is not False
                or state["full_protection"]!="NOT_ASSESSED" or state["state"]!="OBSERVING"
                or not (0<=now-state["heartbeat_mono"]<=5 and now<state["deadline_mono"])
                or not state.get("token") or not state.get("pid_start")
                or pid_reader(state["pid"])!=state["pid_start"]):
            return False
        return True
    except (KeyError,TypeError,ValueError):
        return False


def inspect_handoff(directory,scope,trade_date,sha,*,now=None,boot=None,pid_reader=_pid_start):
    now=time.monotonic() if now is None else now
    boot=_boot_id() if boot is None else boot
    path,_,_=_paths(directory,scope)
    state=_read(path)
    if not _verified_state(state,scope,trade_date,sha,now,boot,pid_reader=pid_reader):
        return {"status":"READONLY_HANDOFF_UNVERIFIED","full_protection":"NOT_ASSESSED",
                "order_authorized":False}
    obs=state.get("observation") or {}
    at=obs.get("oldest_proved_mono")
    observed=isinstance(at,(int,float)) and math.isfinite(at) and 0<=now-at<=60
    return {"status":("READONLY_OBSERVED" if observed and obs.get("all_readonly_lanes_observed") is True
                      else "READONLY_PARTIAL" if observed else "READONLY_STARTED_UNVERIFIED"),
            "token":state["token"],"observation":obs if observed else None,
            "read_attempts":state.get("read_attempts",0),"pid":state["pid"],
            "full_protection":"NOT_ASSESSED","order_authorized":False}


def start_am_handoff(directory,scope,trade_date,sha,*,wait_sec=20):
    """Launch bounded detached reader only in same-day AM cleanup; no new writer."""
    from trader.us.market_calendar import now_ny, is_us_trading_day, regular_close_time_for_date
    now=now_ny()
    if (os.getenv("US_READONLY_HANDOFF_ENABLED","1")!="1" or not _valid_scope(scope)
            or os.getenv("WSL_RUN_MARKET","").upper()!="US"
            or os.getenv("KIS_ENV","").lower()!="practice"
            or os.getenv("US_SHARED_KIS_LIMITER_ENABLED","0")!="1"
            or not is_us_trading_day(now.date()) or not _pinned_head(sha)):
        return {"status":"READONLY_HANDOFF_NOT_ARMED","order_authorized":False,"full_protection":"NOT_ASSESSED"}
    window=handoff_window(now,trade_date,regular_close=regular_close_time_for_date(now.date()))
    if window is None or now.astimezone(_NY).time()>=dt_time(13,0):
        return {"status":"READONLY_HANDOFF_OUTSIDE_AM_CLEANUP","order_authorized":False,"full_protection":"NOT_ASSESSED"}
    previous=inspect_handoff(directory,scope,trade_date,sha)
    if previous["status"]=="READONLY_OBSERVED":
        return previous
    if previous["status"] not in {"READONLY_STARTED_UNVERIFIED","READONLY_PARTIAL"}:
        directory=Path(directory)
        directory.mkdir(parents=True,exist_ok=True)
        token=uuid.uuid4().hex
        path,_,_=_paths(directory,scope)
        # Preserve separate handoff diagnostics, not AM log file descriptors.
        logpath=path.with_suffix(".log")
        with open(logpath,"a",encoding="utf-8") as log:
            subprocess.Popen([sys.executable,"-m","trader.us.runner.protection_readonly_handoff",
                              "--directory",str(directory.resolve()),"--trade-date",str(trade_date),
                              "--account-digest",scope["account_digest"],"--code-sha",sha,
                              "--token",token],env=_readonly_env(os.environ),stdin=subprocess.DEVNULL,
                             stdout=log,stderr=subprocess.STDOUT,close_fds=True,start_new_session=True)
    deadline=time.monotonic()+min(20.,max(0.,float(wait_sec)))
    answer=inspect_handoff(directory,scope,trade_date,sha)
    while answer["status"]!="READONLY_OBSERVED" and time.monotonic()<deadline:
        time.sleep(min(0.25,max(0.,deadline-time.monotonic())))
        answer=inspect_handoff(directory,scope,trade_date,sha)
    return answer


def acknowledge_pm(directory,scope,trade_date,sha,*,native_current_proven,now=None):
    """PM acknowledgement never derives authority from handoff evidence."""
    if native_current_proven is not True:
        return {"status":"PM_CURRENT_PROOF_PENDING","order_authorized":False}
    now=time.monotonic() if now is None else now
    boot=_boot_id()
    state=inspect_handoff(directory,scope,trade_date,sha,now=now,boot=boot)
    if state["status"] not in {"READONLY_OBSERVED","READONLY_PARTIAL","READONLY_STARTED_UNVERIFIED"}:
        return state
    _,ack,_=_paths(directory,scope)
    _atomic(ack,{"scope":scope,"trade_date":str(trade_date),"code_sha":sha,"boot_id":boot,
                 "token":state["token"],"acknowledged_mono":now,
                 "native_pm_current_proven":True,"order_authorized":False})
    return {**state,"status":"PM_TAKEOVER_ACKNOWLEDGED"}


def _exact_ack(ack,*,scope,trade_date,sha,boot,token,started,now):
    try:
        return bool(ack["scope"]==scope and ack["trade_date"]==str(trade_date)
                    and ack["code_sha"]==sha and ack["boot_id"]==boot and ack["token"]==token
                    and ack["native_pm_current_proven"] is True and ack["order_authorized"] is False
                    and started<=ack["acknowledged_mono"]<=now)
    except (KeyError,TypeError,ValueError):
        return False


def worker(directory,scope,trade_date,sha,token):
    """Own only a read-only singleton lock; no session writer/claim ownership."""
    import fcntl
    from trader.us.market_calendar import now_ny,is_us_trading_day,regular_close_time_for_date
    from trader.us.utils.session_guard import _child_fence_scope
    from trader.us.infinite.protection_runtime import TqqqRecoveryWatch
    boot=_boot_id()
    started=time.monotonic()
    now=now_ny()
    if (not _read_only_armed() or not _valid_scope(scope) or not boot
            or not _pinned_head(sha) or _child_fence_scope("practice")!=scope
            or not is_us_trading_day(now.date())):
        return 2
    window=handoff_window(now,trade_date,regular_close=regular_close_time_for_date(now.date()))
    if window is None or now.astimezone(_NY).time()>=dt_time(13,0):
        return 2
    deadline_mono=started+min(_MAX_LIFETIME_SEC,(window[1]-now.astimezone(_NY)).total_seconds())
    path,ack,lock=_paths(directory,scope)
    with open(lock,"a+",encoding="utf-8") as fd:
        try:
            fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            return 0  # Existing exact account/day observer owns the slot.
        watch=TqqqRecoveryWatch(trade_date=trade_date,admitted_scope=scope,
                               interval=_READ_INTERVAL_SEC,timeout=_READ_TIMEOUT_SEC)
        state={"boot_id":boot,"scope":scope,"trade_date":str(trade_date),"code_sha":sha,
               "mode":_SCOPE,"token":token,"pid":os.getpid(),"pid_start":_pid_start(os.getpid()),
               "deadline_mono":deadline_mono,"state":"OBSERVING","order_authorized":False,
               "full_protection":"NOT_ASSESSED","observation":None}
        prev=None
        next_write=started
        stop_reason="WINDOW_EXPIRED"
        try:
            while time.monotonic()<deadline_mono and now_ny().astimezone(_NY)<window[1]:
                current=time.monotonic()
                # Preserve a real cleanup reserve before the hard cap; never
                # start a new bounded child when its timeout would overrun.
                if watch.child is None and deadline_mono-current<=_READ_TIMEOUT_SEC+2.0:
                    stop_reason="CAP_CLEANUP_RESERVE"
                    break
                if (_exact_ack(_read(ack),scope=scope,trade_date=trade_date,sha=sha,boot=boot,
                               token=token,started=started,now=current)):
                    stop_reason="PM_CURRENT_PROOF_ACKNOWLEDGED"
                    break
                # Same daily code pin; no mixed module load across deployment.
                if (not _read_only_armed() or _child_fence_scope("practice")!=scope
                        or (current>=watch.next_due and not _pinned_head(sha))):
                    stop_reason="SCOPE_OR_CODE_CHANGED"
                    break
                watch.poll(enabled=True)
                changed=watch.last_result is not prev
                if changed:
                    prev=watch.last_result
                    state["observation"]=summarize_observation(prev,time.monotonic())
                if changed or current>=next_write:
                    state["heartbeat_mono"]=time.monotonic()
                    state["read_attempts"]=watch.starts
                    _atomic(path,state)
                    next_write=current+1.0
                time.sleep(0.2)
        finally:
            # The subprocess must be reaped before releasing our readonly lock.
            report=watch.close()
            if watch.child is not None:
                # Failed read-only child reap stays explicitly uncertain.
                # Keep our singleton lock while boundedly retrying; never
                # report a normal handoff stop on an unverified child exit.
                stop_reason="READONLY_CHILD_REAP_UNVERIFIED"
                while watch.child is not None and time.monotonic()<deadline_mono:
                    watch.close()
                    time.sleep(0.2)
            state.update(state="STOPPED" if watch.child is None else "STOPPED_UNVERIFIED",stop_reason=stop_reason,heartbeat_mono=time.monotonic(),
                         read_attempts=watch.starts,
                         max_pb1_hard_only_gap_sec=report.get("pb1_hard_stop_recovery",{}).get("max_observed_gap_sec"),
                         max_tqqq_readonly_gap_sec=report.get("max_observed_gap_sec"))
            _atomic(path,state)
    return 0


if __name__=="__main__":
    parser=argparse.ArgumentParser(description="Bounded US practice read-only cleanup handoff")
    parser.add_argument("--directory",required=True)
    parser.add_argument("--trade-date",required=True)
    parser.add_argument("--account-digest",required=True)
    parser.add_argument("--code-sha",required=True)
    parser.add_argument("--token",required=True)
    args=parser.parse_args()
    raise SystemExit(worker(args.directory,{"env":"practice","account_digest":args.account_digest},
                            args.trade_date,args.code_sha,args.token))
