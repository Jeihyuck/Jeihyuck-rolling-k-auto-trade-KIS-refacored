"""Process-bound bridge for the isolated Stage4 boundary-recovery lane.

The synchronous worker and advisory scheduler still own original-source and
economic proofs. This adapter owns *only* the child it starts on Linux and
the exact scheduling lease it obtains for that child. A timeout, numeric
exit code, missing result or PID lookup is never a stopped-owner certificate.
Actual parent wait AND closure of the child's original process group are
required. No live KIS transport, WSL task scheduler or order authority is
added: the read adapters are trusted synchronous, contained fixture adapters.
Unproved ownership/closure retains the lease; a restarted parent without
the original process handle cannot reconstruct stop proof from a PID.
"""
from dataclasses import dataclass
from hashlib import sha256
import multiprocessing as mp
import os
from pathlib import Path
import signal
import sys
from threading import Lock
import time
from uuid import uuid4

import sqlalchemy as sa

from .boundary_recovery import IsolatedBoundaryRecovery
from .decision_events import Scope
from .recovery_budget import BoundaryRecoveryBudget
from .recovery_scheduler import IsolatedRecoveryScheduler, RecoveryBatch
from .reservation_gateway import IsolatedReservationGateway


def _boot_id():
    return Path("/proc/sys/kernel/random/boot_id").read_text().strip()


def _process_identity(pid):
    # /proc/<pid>/stat field 22 is process start ticks since boot. The comm
    # field can contain spaces and parentheses; take the final closing one.
    raw = Path(f"/proc/{pid}/stat").read_text()
    start_ticks = int(raw.rsplit(")", 1)[1].split()[19])
    return pid, os.getpgid(pid), start_ticks, _boot_id()


def _generation(scope, identity, nonce):
    fields = (scope.market, sha256(scope.account.encode()).hexdigest(),
              scope.epoch, scope.trading_date.isoformat(), *map(str, identity), nonce)
    return sha256("".join(f"{len(x)}:{x}" for x in fields).encode()).hexdigest()


def _clocks():
    boot_clock = getattr(time, "CLOCK_BOOTTIME", None)
    return time.monotonic(), time.time(), (None if boot_clock is None else time.clock_gettime(boot_clock))


def _elapsed(start):
    end = _clocks()
    return tuple(None if a is None or b is None else b-a for a,b in zip(start,end))


def _group_empty(pgid):
    # A reused/unknown group or permission failure does not prove stopped.
    # Zero is only a presence probe; never signal any group.
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return True
    except OSError:
        return False
    return False


@dataclass(frozen=True)
class BoundaryProcessResult:
    selection: str
    finalization: str | None = None
    outcomes: tuple[str,...] = ()
    generation: str | None = None
    returncode: int | None = None
    classification: str = "NO_STOP_EVIDENCE"
    wait_observed: bool = False
    group_empty: bool = False
    elapsed_monotonic: float | None = None
    elapsed_wall: float | None = None
    elapsed_boottime: float | None = None
    oom_evidence: str = "UNPROVEN"


def _contain_child_process(event,args):
    # No descendant process may escape the exact worker's wait boundary via
    # ordinary Python process creation or exec. Installed in the spawned
    # child only; this is not an arbitrary-code sandbox. Trusted fixture
    # adapters still must not delegate work outside this process.
    if event in {"os.fork","os.forkpty","os.exec","os.posix_spawn",
                 "subprocess.Popen","os.system","os.startfile","os.killpg"}:
        raise RuntimeError("external process operation prohibited in recovery child")
    if event=="os.kill" and args[0]!=os.getpid():
        raise RuntimeError("external child signal prohibited")


def _child_main(pipe, url, scope, nonce, read_balance, read_original, now):
    """Controlled spawn entry point: only exact bounded isolated worker."""
    engine = None
    try:
        os.setsid()
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        sys.addaudithook(_contain_child_process)
        identity = _process_identity(os.getpid())
        pipe.send(("IDENTITY", identity))
        request = pipe.recv()
        if request is None:
            return
        batch, deadline = request
        if (type(batch) is not RecoveryBatch or batch.scope != scope
                or batch.owner_generation != _generation(scope, identity, nonce)):
            raise ValueError("exact process-bound recovery batch required")
        # A spawned worker never inherits the parent's pool, production
        # DATABASE_URL, or another account's engine.
        engine = sa.create_engine(url)
        gateway = IsolatedReservationGateway(engine)
        worker = IsolatedBoundaryRecovery(gateway,read_balance=read_balance,
            read_original=read_original,now=now)
        outcomes = worker.recover(scope=scope,targets=batch.targets,
                                  budget=BoundaryRecoveryBudget(deadline))
        pipe.send(("RESULT", outcomes))
    except EOFError:
        # Parent stopped before/while issuing the single bounded request.
        # No inference about any economic operation already applied.
        return
    except Exception:
        # Never log raw source payloads or DB connection credentials.
        try:pipe.send(("CHILD_ERROR",))
        except (OSError,EOFError):pass
        raise SystemExit(1) from None
    finally:
        if engine is not None:engine.dispose()
        pipe.close()


class IsolatedRecoveryProcessSupervisor:
    """One bounded boundary invocation backed by an owned spawn child.

    Keep this object while its process/lease is outstanding. The synchronous
    `run` belongs to the independent boundary lane, never the trade Tick.
    Its original AM/CLOSE recovery budget includes launch and selection;
    optional shorter budgets are permitted for isolation/fault testing.
    A termination grace and metadata-only bookkeeping budget do not extend
    the child's economic/source deadline. Existing 600/15000s session
    policies are outside this isolated boundary lane.
    """
    def __init__(self, scheduler, *, scope, phase, grace_seconds=.5, bookkeeping_seconds=2.0):
        if (type(scheduler) is not IsolatedRecoveryScheduler or type(scope) is not Scope
                or phase not in ("AM_START","CLOSE") or type(grace_seconds) not in (int,float)
                or type(bookkeeping_seconds) not in (int,float) or not .05<=grace_seconds<=2
                or not .25<bookkeeping_seconds<=10
                or scheduler.g.engine.url.database==":memory:"):
            raise ValueError("one process-shared isolated recovery scope required")
        self.scheduler=scheduler;self.scope=scope;self.phase=phase
        self.grace=float(grace_seconds);self.bookkeeping=float(bookkeeping_seconds)
        self._lock=Lock();self._active=None

    @property
    def pending(self):
        with self._lock:return self._active is not None

    def _bookkeeping(self):
        return BoundaryRecoveryBudget(time.monotonic()+self.bookkeeping)

    def run(self, *, read_balance, read_original, now, limit=4, seconds=None):
        if (not all(callable(x) for x in (read_balance, read_original, now))
                or type(limit) is not int or not 1<=limit<=4):
            raise ValueError("exact bounded synchronous read-only sources required")
        max_seconds=45.0 if self.phase=="CLOSE" else 10.0
        if seconds is not None and (type(seconds) not in (int,float) or not 0<seconds<=max_seconds):
            raise ValueError("source deadline cannot be extended")
        if not self._lock.acquire(blocking=False):
            return BoundaryProcessResult("PROCESS_LANE_BUSY")
        try:
            if self._active is not None:
                # No second batch while an owned child, group or bookkeeping
                # operation is outstanding. Caller may poll the same handle.
                return BoundaryProcessResult("PROCESS_LANE_BUSY")
            if not (hasattr(os,"pidfd_open") and hasattr(signal,"pidfd_send_signal")
                    and hasattr(os,"setsid")):
                return BoundaryProcessResult("PROCESS_IDENTITY_UNSUPPORTED")
            started=_clocks();budget=BoundaryRecoveryBudget(started[0]+(seconds if seconds is not None else max_seconds))
            ctx=mp.get_context("spawn");parent,child=ctx.Pipe()
            nonce=uuid4().hex
            proc=ctx.Process(target=_child_main,args=(child,self.scheduler.g.engine.url,
                self.scope,nonce,read_balance,read_original,now),daemon=True)
            active=dict(proc=proc,pipe=parent,pidfd=None,identity=None,generation=None,
                        batch=None,selection="PROCESS_IDENTITY_UNPROVEN",deadline=budget.deadline,
                        started=started,requested=None,result=None)
            try:
                proc.start()
            except Exception:
                parent.close();child.close()
                # No lease was ever selected. Do not infer a process exit.
                return BoundaryProcessResult("PROCESS_START_UNPROVEN")
            child.close();self._active=active
            try:
                # Direct owned handle opened before any DB selection. Never
                # fall back to sending signals to an unpinned numeric PID.
                active["pidfd"]=os.pidfd_open(proc.pid)
                if parent.poll(max(0,budget.deadline-time.monotonic())):
                    message=parent.recv()
                    if (type(message) is tuple and len(message)==2 and message[0]=="IDENTITY"
                            and message[1][0]==proc.pid and message[1][1]==proc.pid
                            and message[1]==_process_identity(proc.pid)):
                        active["identity"]=message[1]
                        active["generation"]=_generation(self.scope,message[1],nonce)
                        selected=self.scheduler.select(scope=self.scope,owner_generation=active["generation"],
                            budget=budget,limit=limit)
                        active["selection"]=selected.status;active["batch"]=selected.batch
                        parent.send(None if selected.batch is None else (selected.batch,budget.deadline))
                    else:parent.send(None)
            except Exception:
                # A selection may have committed before its response was
                # lost. Its unique generation can only be retired after
                # process closure and a fresh exact active-lease read.
                if active["generation"] is not None and active["batch"] is None:
                    active["selection"]="SELECTION_OUTCOME_UNPROVEN"
                try:parent.send(None)
                except (OSError,EOFError,BrokenPipeError):pass
            return self._await_owned(active)
        finally:self._lock.release()

    def _send(self, active, sig):
        fd=active["pidfd"]
        if fd is None:return False
        try:signal.pidfd_send_signal(fd,sig)
        except OSError:return False
        active["requested"]=sig
        return True

    def _await_owned(self,active):
        proc=active["proc"]
        proc.join(max(0,active["deadline"]-time.monotonic()))
        if proc.exitcode is None and self._send(active,signal.SIGTERM):
            proc.join(self.grace)
            if proc.exitcode is None and self._send(active,signal.SIGKILL):
                proc.join(self.grace)
        return self._finalize(active)

    def poll_stopped(self):
        """Retry only actual wait/closure and exact bookkeeping, never I/O."""
        if not self._lock.acquire(blocking=False):return BoundaryProcessResult("PROCESS_LANE_BUSY")
        try:
            if self._active is None:return BoundaryProcessResult("NO_OWNED_PROCESS")
            self._active["proc"].join(0)
            return self._finalize(self._active)
        finally:self._lock.release()

    def _finalize(self,active):
        proc=active["proc"];identity=active["identity"];batch=active["batch"];rc=proc.exitcode
        generation=active["generation"];requested=active["requested"]
        try:
            exact_group=(rc is not None and identity is not None and _boot_id()==identity[3]
                         and _group_empty(identity[1]))
        except OSError:
            exact_group=False
        # Do not read a possibly incomplete pipe message before the
        # original group stops; a contained descendant could hold its FD.
        if active["result"] is None and rc is not None and (exact_group or generation is None):
            try:active["result"]=active["pipe"].recv() if active["pipe"].poll() else ("NO_RESULT",)
            except (OSError,EOFError):active["result"]=("NO_RESULT",)
        payload=active["result"]
        outcomes=()
        if (batch is not None and type(payload) is tuple and len(payload)==2 and payload[0]=="RESULT"
                and type(payload[1]) is tuple and len(payload[1])==len(batch.targets)
                and all(type(x) is str for x in payload[1])):
            outcomes=payload[1]
        if rc is None:classification="STOP_UNPROVEN"
        elif requested==signal.SIGKILL:classification="BOUNDARY_DEADLINE_KILL_REQUESTED"
        elif requested==signal.SIGTERM:classification="BOUNDARY_DEADLINE_TERM_REQUESTED"
        elif rc==-signal.SIGTERM:classification="UNREQUESTED_TERM"
        elif rc==-signal.SIGKILL:classification="UNREQUESTED_KILL"
        elif rc<0:classification="UNREQUESTED_SIGNAL"
        elif rc!=0:classification="CHILD_EXIT_NONZERO"
        elif outcomes:classification="NORMAL_RETURN"
        elif batch is not None:classification="RESULT_UNPROVEN"
        else:classification="NO_BATCH_RETURN"
        final=None
        if rc is not None and (exact_group or generation is None):
            try:
                if batch is not None:
                    # Even a known dead recovery process does not establish
                    # nonexecution. Release scheduling metadata only.
                    if requested is None and rc==0 and outcomes:
                        final=self.scheduler.complete(batch=batch,outcomes=outcomes,budget=self._bookkeeping())
                    else:
                        final=self.scheduler.abandon_stopped(lease=batch.lease,verified_owner_stopped=True,
                            budget=self._bookkeeping())
                elif generation is not None and active["selection"]=="SELECTION_OUTCOME_UNPROVEN":
                    lease=self.scheduler.active_lease(scope=self.scope,budget=self._bookkeeping())
                    if lease is not None and lease.scope==self.scope and lease.owner_generation==generation:
                        final=self.scheduler.abandon_stopped(lease=lease,verified_owner_stopped=True,budget=self._bookkeeping())
            except Exception:
                final="BOOKKEEPING_UNPROVEN"
            if final not in ("DEFERRED_BUDGET","BOOKKEEPING_UNPROVEN"):
                active["pipe"].close()
                if active["pidfd"] is not None:os.close(active["pidfd"])
                proc.close();self._active=None
        elif batch is not None or generation is not None:
            final="RECOVERY_OWNER_STOP_UNPROVEN"
        mono,wall,boot=_elapsed(active["started"])
        return BoundaryProcessResult(active["selection"],final,outcomes,generation,rc,
            classification,rc is not None,exact_group,mono,wall,boot)
