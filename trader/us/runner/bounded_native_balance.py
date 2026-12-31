"""Practice-only pre-route full custody GET: bounded private IPC; never a writer."""
from __future__ import annotations
import ctypes,json,multiprocessing,os,select,signal,socket,struct,time,uuid
from .protection_balance_observation import refresh_readonly,native_quantities
_MAX=2_097_152

class NativeBalanceUnavailable(RuntimeError):
    def __init__(self,reason,reaped):
        super().__init__(reason);self.reaped=bool(reaped)

def _context():return multiprocessing.get_context("spawn")

def _scope(scope):
    from trader.us.db.repos import _us_execution_claim_scope
    from trader.us.utils.session_guard import _child_fence_scope
    exact=_us_execution_claim_scope()
    epoch=str(exact.get("trading_epoch_id") or "").strip()
    if (_child_fence_scope("practice")!=scope or exact.get("env")!="practice"
            or exact.get("market")!="US" or exact.get("account_id")!=scope["account_digest"]
            or not epoch or epoch.startswith("legacy-unscoped-")):
        raise ValueError("native active scope changed or unavailable")
    return epoch

def _identity(scope,context,nonce):
    d=dict(scope=scope,epoch=_scope(scope),trade_date=str(context.trade_date),
        session=str(context.session),session_run_id=str(context.session_run_id),
        session_generation=int(context.session_generation),tick_id=str(context.tick_id),source_generation=nonce)
    if not all((d["trade_date"],d["session"],d["session_run_id"],d["tick_id"],d["epoch"],nonce)):
        raise ValueError("native Tick identity missing")
    return d

def _bind_parent_death(expected):
    # Operating host is WSL/Linux. No native read if parent-death protection
    # is unavailable or the original Tick parent died during bootstrap.
    if os.getppid()!=expected:return False
    libc=ctypes.CDLL(None,use_errno=True)
    if libc.prctl(1,int(signal.SIGKILL),0,0,0)!=0:return False
    return os.getppid()==expected

def _reader(sock,peer,env,identity,deadline,expected_parent,source_reader):
    peer.close()
    try:
        if not _bind_parent_death(expected_parent):return
        scope=identity["scope"]
        if _scope(scope)!=identity["epoch"] or time.monotonic()>=deadline:return
        balance,started,received=source_reader(env=env,admitted_scope=scope,deadline=deadline)
        if _scope(scope)!=identity["epoch"] or native_quantities(balance) is None:return
        payload=json.dumps({"balance":balance,"started":started,"received":received,"identity":identity},allow_nan=False,separators=(",",":")).encode()
        if len(payload)>_MAX:return
        remaining=deadline-time.monotonic()
        if remaining<=0:return
        sock.settimeout(remaining)
        sock.sendall(struct.pack("!I",len(payload))+payload)
    except Exception:
        return
    finally:sock.close()

class NativeBalanceReceipt:
    def __init__(self,data,identity):
        self.data=data;self.identity=identity;self.used=False
    def consume(self,provider):
        context=provider._tick_context;data=self.data
        def current_time_ok():
            now=time.monotonic()
            return (provider._tick_context is context and context is not None and not context.is_cancelled()
                and context.remaining_sec()>0 and 0<=now-data["received"]<=5
                and 0<=now-data["started"]<=30)
        if self.used or not current_time_ok():
            raise NativeBalanceUnavailable("NATIVE_BALANCE_RECEIPT_STALE",True)
        try:current=_identity(self.identity["scope"],context,self.identity["source_generation"])
        except Exception:raise NativeBalanceUnavailable("NATIVE_BALANCE_RECEIPT_SCOPE_UNVERIFIED",True)
        if (current!=self.identity or data.get("identity")!=self.identity
                or native_quantities(data["balance"]) is None or not current_time_ok()):
            raise NativeBalanceUnavailable("NATIVE_BALANCE_RECEIPT_STALE",True)
        self.used=True;balance=data["balance"]
        # Preserve original book-backed WS holding priorities before exit eval.
        # Best-effort only, identical production helper; no extra KIS GET.
        try:provider._prewarm_verified_us_holdings(balance["raw_balance"],balance)
        except Exception:pass
        if not current_time_ok():
            raise NativeBalanceUnavailable("NATIVE_BALANCE_RECEIPT_STALE_AFTER_PREWARM",True)
        context.balance_snapshot=balance;context.balance_snapshot_at=data["received"]
        context.count("balance_logical_calls");context.count("balance_http_calls")
        context.metrics["bounded_native_balance_ms"]=(data["received"]-data["started"])*1000
        return balance

def _stop(proc):
    if proc is None:return True
    try:
        if proc.is_alive():
            proc.terminate();proc.join(.15)
            if proc.is_alive():proc.kill();proc.join(.2)
        return not proc.is_alive()
    except Exception:
        return False

def read_bounded(*,env,admitted_scope,context,timeout=15.,_source_reader=refresh_readonly):
    if (env!="practice" or not admitted_scope or context.is_cancelled()
            or os.getenv("US_SHARED_KIS_LIMITER_ENABLED")!="1"):
        raise NativeBalanceUnavailable("NATIVE_BALANCE_SCOPE_UNVERIFIED",True)
    parent=child=proc=None
    try:
        started=time.monotonic();deadline=started+min(float(timeout),max(0.,context.remaining_sec()-15.))
        if deadline<=started:raise NativeBalanceUnavailable("NATIVE_BALANCE_BUDGET_UNAVAILABLE",True)
        try:identity=_identity(admitted_scope,context,uuid.uuid4().hex)
        except Exception:raise NativeBalanceUnavailable("NATIVE_BALANCE_SCOPE_UNVERIFIED",True)
        if context.is_cancelled() or time.monotonic()>=deadline or context.remaining_sec()<=15:
            raise NativeBalanceUnavailable("NATIVE_BALANCE_SCOPE_DEADLINE",True)
        parent,child=socket.socketpair()
        proc=_context().Process(target=_reader,args=(child,parent,env,identity,deadline,os.getpid(),_source_reader),daemon=True)
        data=bytearray();expected=None
        proc.start();child.close();parent.setblocking(False)
        while time.monotonic()<deadline and not context.is_cancelled():
            remaining=deadline-time.monotonic()
            ready,_,_=select.select([parent],[],[],min(.05,max(0.,remaining)))
            if not ready:
                if not proc.is_alive():break
                continue
            part=parent.recv(65536)
            if not part:break
            data.extend(part)
            if len(data)>_MAX+4:break
            if expected is None and len(data)>=4:
                expected=struct.unpack("!I",data[:4])[0]
                if not 0<expected<=_MAX:break
            if expected is not None and len(data)>=expected+4:break
        if context.is_cancelled():
            raise NativeBalanceUnavailable("NATIVE_BALANCE_READ_CANCELLED",_stop(proc))
        # A complete frame is not proof of child exit. Poll in short bounded
        # intervals so cancellation never waits on the remaining read deadline.
        while proc.is_alive() and time.monotonic()<deadline and not context.is_cancelled():
            proc.join(min(.05,max(0.,deadline-time.monotonic())))
        if context.is_cancelled():
            raise NativeBalanceUnavailable("NATIVE_BALANCE_READ_CANCELLED",_stop(proc))
        if proc.is_alive():raise NativeBalanceUnavailable("NATIVE_BALANCE_READ_DEADLINE",_stop(proc))
        if (context.is_cancelled() or time.monotonic()>deadline or proc.exitcode!=0
                or expected is None or len(data)!=expected+4):
            raise NativeBalanceUnavailable("NATIVE_BALANCE_READ_UNVERIFIED",True)
        result=json.loads(data[4:])
        if (result.get("identity")!=identity or _identity(admitted_scope,context,identity["source_generation"])!=identity
                or not started<=result["started"]<=result["received"]<=deadline
                or native_quantities(result["balance"]) is None):
            raise NativeBalanceUnavailable("NATIVE_BALANCE_SOURCE_UNVERIFIED",True)
        after_scope=time.monotonic()
        if (context.is_cancelled() or context.remaining_sec()<=15 or after_scope>=deadline
                or not 0<=after_scope-result["received"]<=5):
            raise NativeBalanceUnavailable("NATIVE_BALANCE_FINAL_SCOPE_DEADLINE",True)
        return NativeBalanceReceipt(result,identity)
    except NativeBalanceUnavailable:raise
    except Exception:
        raise NativeBalanceUnavailable("NATIVE_BALANCE_READ_UNVERIFIED",_stop(proc))
    finally:
        if parent is not None:parent.close()
        if child is not None:child.close()
        if proc is not None:_stop(proc)

class RetryAdmission:
    """One serial recovery per actually elapsed regular slot, no submit inference."""
    def __init__(self):self.used_slot=None;self.pending_slot=None
    def offer(self,result,*,slot,isolated_child_reaped,seconds_until_cutoff):
        if (type(slot) is not int or slot<0 or self.used_slot==slot or self.pending_slot is not None
                or isolated_child_reaped is not True or seconds_until_cutoff<25
                or result.get("reason")!="US_PRE_ROUTE_NATIVE_BALANCE_UNAVAILABLE"
                or result.get("current_tick_no_submit_proven") is not True or result.get("reader_reaped") is not True
                or result.get("orders")!=[] or result.get("orders_sent")!=0 or result.get("orders_ack")!=0):return False
        self.used_slot=slot;self.pending_slot=slot;return True
    def take(self,*,seconds_until_cutoff):
        if self.pending_slot is None:return False
        self.pending_slot=None
        return seconds_until_cutoff>=25
