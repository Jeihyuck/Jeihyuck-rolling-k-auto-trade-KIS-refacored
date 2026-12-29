"""Bounded run-ledger ownership evidence for KR practice AM/PM only.

An inherited, exact wrapper lock and a recorded child PID/start tick are
required before a returned-child finalizer can touch liveness rows. No broker
or economic truth is inferred. Nothing here terminates a process.
"""
from __future__ import annotations
try:
    import fcntl
except ImportError:  # non-WSL imports retain existing behavior
    fcntl = None
import hashlib
import json
import os
import stat
import tempfile
import time
from dataclasses import dataclass
from datetime import date
from pathlib import Path

OWNER_FIELDS = ("kr_wrapper_owner_sha", "kr_wrapper_session", "kr_wrapper_trade_date")
_bound_owner = None
_handoff_fd = None

def normalized_session(session):
    return "afternoon" if session in {"pm", "afternoon"} else "am" if session=="am" else None

@dataclass(frozen=True)
class WrapperOwner:
    digest: str
    session: str
    day: str
    pid: int

    def fields(self):
        return dict(zip(OWNER_FIELDS, (self.digest, self.session, self.day)))

def clock_sample():
    # Separate realtime and monotonic evidence; never derive a kill cause.
    return time.time_ns(), time.monotonic_ns()

def process_identity(pid, *, proc_root=Path("/proc")):
    """Read only numeric process identity; no cmdline or environment."""
    if type(pid) is not int or pid<=0:
        return None
    try:
        raw=(proc_root/str(pid)/"stat").read_text()
        # comm may contain spaces/parentheses; subsequent fields start at 3.
        fields=raw[raw.rindex(")")+2:].split()
        return {"pid":pid, "state":fields[0], "ppid":int(fields[1]),
                "pgid":int(fields[2]), "sid":int(fields[3]), "start_ticks":int(fields[19])}
    except FileNotFoundError:
        return {"pid":pid,"state":"ABSENT"} if proc_root.is_dir() else None
    except (OSError, ValueError, IndexError):
        return None

def child_state(marker):
    try:
        pid, ticks=marker["child_pid"],marker["child_start_ticks"]
        if type(pid) is not int or type(ticks) is not int or ticks<=0:
            return "UNVERIFIED"
        got=process_identity(pid)
        if got is None:
            return "UNVERIFIED"
        if got["state"]=="ABSENT" or got.get("start_ticks")!=ticks:
            return "EXITED_OR_PID_REUSED"
        return "SAME_CHILD_PRESENT"
    except (KeyError,TypeError):
        return "UNVERIFIED"

def verified_wrapper_owner(env, session, *, direct_parent=False):
    """Prove the caller owns the *inherited* lock file description.

    Separate-open nonblocking flock must observe contention; inherited fd
    must then observe ownership. No lock creation, removal or release here.
    The owning wrapper retains its ordinary lifetime lock and cleanup.
    """
    session=normalized_session(session)
    if (fcntl is None or env!="practice" or session is None or os.getenv("WSL_RUN_MARKET")!="KR"
            or os.getenv("WSL_RUN_SESSION")!=session
            or os.getenv("KIS_ENV")!="practice" or os.getenv("STRATEGY_ENV")!="practice"
            or os.getenv("LOCK_DELEGATED","0")=="1"):
        return None
    expected=Path("runtime/locks")/("kr-"+session+".lock")
    fd2=None
    try:
        if os.getenv("NULLIM_SESSION_LOCK_FILE")!=str(expected):
            return None
        token=os.environ["NULLIM_SESSION_LOCK_TOKEN"]
        fd=int(os.environ["NULLIM_SESSION_LOCK_FD"])
        today=os.environ["NULLIM_TRADE_DATE"]
        if date.fromisoformat(today).isoformat()!=today or len(token)!=36 or fd<3:
            return None
        inherited=os.fstat(fd)
        if not stat.S_ISREG(inherited.st_mode) or any(p.is_symlink() for p in (expected,*expected.parents)):
            return None
        fd2=os.open(expected,os.O_RDONLY|os.O_NOFOLLOW|os.O_CLOEXEC)
        separate=os.fstat(fd2)
        if (inherited.st_dev,inherited.st_ino)!=(separate.st_dev,separate.st_ino):
            return None
        meta=json.loads(os.pread(fd,4096,0))
        owner_pid=meta.get("pid")
        if (meta.get("market")!="KR" or meta.get("session")!=session
                or meta.get("trade_date")!=today or meta.get("owner_token")!=token
                or type(owner_pid) is not int or owner_pid<=0):
            return None
        # A finalizer must be called by the actual still-locked wrapper
        # immediately after its synchronous child returns. A session child
        # has the timeout process in that parent chain.
        parent=os.getppid()
        parent_info=process_identity(parent) or {}
        if parent!=owner_pid and (direct_parent or parent_info.get("ppid")!=owner_pid):
            return None
        if not (process_identity(owner_pid) or {}).get("start_ticks"):
            return None
        try:
            fcntl.flock(fd2,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            pass
        else:
            # A separate open can acquire only if no exclusive owner exists.
            fcntl.flock(fd2,fcntl.LOCK_UN)
            return None
        # Verify inherited open-file-description identity; an fd opened by a
        # different process while the wrapper holds its lock cannot acquire.
        fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        return WrapperOwner(hashlib.sha256(token.encode()).hexdigest(),session,today,owner_pid)
    except (OSError,ValueError,KeyError,TypeError,json.JSONDecodeError):
        return None
    finally:
        if fd2 is not None:
            os.close(fd2)

def marker_path(session):
    if normalized_session(session)!=session:
        raise ValueError("KR_CHILD_SESSION_INVALID")
    return Path("runtime/state/kr")/f"session-child-owner-{session}.json"

def read_marker(session):
    path=marker_path(session)
    if any(p.is_symlink() for p in (path,*path.parents)):
        return None
    try:
        with path.open("rb") as f:
            raw=f.read(16385)
        if len(raw)>16384:
            return None
        marker=json.loads(raw)
        return marker if isinstance(marker,dict) else None
    except (OSError,ValueError):
        return None

def write_marker(session, marker):
    path=marker_path(session)
    if any(p.is_symlink() for p in (path,*path.parents)):
        raise RuntimeError("KR_CHILD_MARKER_SYMLINK")
    path.parent.mkdir(parents=True,exist_ok=True)
    fd,tmp=tempfile.mkstemp(dir=path.parent,prefix=".kr-child-")
    try:
        with os.fdopen(fd,"w",encoding="utf-8") as out:
            json.dump(marker,out,sort_keys=True);out.write("\n")
            out.flush();os.fsync(out.fileno())
        os.replace(tmp,path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)

def bind_child(owner):
    """Record current child before any run ledger; log only safe numeric data.

    Previous marker may lack proof if wrapper/child was killed. Never close or
    release economic state from this marker. Existing broker/advisory guard
    remains mandatory. A still-present matching old child is a hard conflict.
    """
    global _bound_owner
    _bound_owner=None
    if owner is None:
        return {"state":"WRAPPER_OWNERSHIP_UNVERIFIED"}
    global _handoff_fd
    # Keep a process-scoped exclusive AM/PM guard; unlike wrapper-local locks
    # this cannot overlap across the two different session kinds. Never unlink
    # the inode or kill the current owner. FD is CLOEXEC and closes on exit.
    if _handoff_fd is None:
        path=Path("runtime/locks/kr-practice-am-pm-child.lock")
        try:
            if any(p.is_symlink() for p in (path,*path.parents)):
                raise OSError("unsafe handoff lock path")
            fd=os.open(path,os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW|os.O_CLOEXEC,0o600)
            try:
                fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:
                os.close(fd)
                return {"state":"PREVIOUS_CHILD_STILL_PRESENT","previous_child":"CROSS_SESSION_LOCK_HELD"}
            except OSError:
                os.close(fd)
                raise
            _handoff_fd=fd
        except OSError:
            # No new liveness owner from an unavailable guard. Existing
            # advisory lock remains authoritative for legacy/manual startup.
            return {"state":"HANDOFF_LOCK_UNVERIFIED"}
    other=read_marker("am" if owner.session=="afternoon" else "afternoon")
    if other and child_state(other)=="SAME_CHILD_PRESENT":
        return {"state":"PREVIOUS_CHILD_STILL_PRESENT","previous_child":"CROSS_SESSION_MARKER_PRESENT"}
    previous=read_marker(owner.session)
    previous_state=child_state(previous) if previous else "NO_OR_INVALID_MARKER"
    if (previous and previous_state=="SAME_CHILD_PRESENT"
            and previous.get("owner_sha")!=owner.digest):
        return {"state":"PREVIOUS_CHILD_STILL_PRESENT","previous_child":previous_state}
    identity=process_identity(os.getpid())
    if not identity or not identity.get("start_ticks"):
        return {"state":"CHILD_IDENTITY_UNVERIFIED","previous_child":previous_state}
    wall,mono=clock_sample()
    marker={"owner_sha":owner.digest,"session":owner.session,"trade_date":owner.day,
            "wrapper_pid":owner.pid,"child_pid":identity["pid"],"child_start_ticks":identity["start_ticks"],
            "child_ppid":identity["ppid"],"child_pgid":identity["pgid"],"child_sid":identity["sid"],
            "start_realtime_ns":wall,"start_monotonic_ns":mono,"state":"STARTED"}
    try:
        write_marker(owner.session,marker)
    except (OSError,ValueError,RuntimeError):
        return {"state":"CHILD_MARKER_WRITE_FAILED","previous_child":previous_state}
    _bound_owner=owner
    return {**marker,"previous_child":previous_state,
            "previous_marker_state":previous.get("state","UNVERIFIED") if previous else "NONE",
            "previous_return_rc":previous.get("child_rc","UNVERIFIED") if previous else "UNVERIFIED"}

def wrapper_owner_fields(env, session):
    owner=_bound_owner
    return owner.fields() if owner is not None and env=="practice" and normalized_session(session)==owner.session else {}

def returned_marker(owner, *, start_ns, end_ns, child_rc):
    marker=read_marker(owner.session)
    if (not marker or marker.get("owner_sha")!=owner.digest or marker.get("session")!=owner.session
            or marker.get("trade_date")!=owner.day or marker.get("wrapper_pid")!=owner.pid):
        raise RuntimeError("KR_CHILD_MARKER_SCOPE_UNVERIFIED")
    observed=marker.get("start_realtime_ns")
    if (type(observed) is not int or not start_ns<=observed<=end_ns
            or marker.get("state") not in {"STARTED","RETURNED"}):
        raise RuntimeError("KR_CHILD_MARKER_TIME_UNVERIFIED")
    if marker.get("state")=="RETURNED" and (marker.get("child_rc")!=child_rc or marker.get("end_realtime_ns")!=end_ns):
        raise RuntimeError("KR_CHILD_MARKER_RETURN_CONFLICT")
    if child_state(marker)!="EXITED_OR_PID_REUSED":
        raise RuntimeError("KR_CHILD_RETURN_NOT_PROVEN")
    return marker
