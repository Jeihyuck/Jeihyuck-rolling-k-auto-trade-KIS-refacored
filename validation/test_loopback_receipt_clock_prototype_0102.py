"""Actual local-only physical WS receive-time boundary diagnostic.
Synthetic market date/clock projected on observed monotonic elapsed (not host
exchange time); host physical receipt UTC retained separately. No live KIS.
"""
import os,json,unittest
from datetime import datetime,timedelta,timezone
from dataclasses import dataclass,replace
from decimal import Decimal
from hashlib import sha256
from queue import Queue
from threading import Thread,Event
from time import perf_counter_ns,sleep
from unittest.mock import patch
import sqlalchemy as sa
from websockets.sync.server import serve
from test_us_prepared_protection_gate import PreparedCoverage
from test_us_prepared_lifecycle import PreparedLifecycle,hard_fixture
from test_buy_risk_native_profile_0102 import native_candidates
from test_balance_poll import witness
import test_isolated_ws_supervisor as wire
import test_us_session_runtime as us
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSOwner,WSPhase
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.isolated_ws_supervisor import IsolatedNativeSocketSupervisor
from trader.compact_core_v4.loopback_ws_transport import LoopbackKISQuoteTransport
from trader.compact_core_v4.native_ws_ingress import NativeSubscription,IngressResult
from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence

@dataclass(frozen=True)
class _PhysicalRead:
    owner: object
    transport_identity: int
    serial: int
    frame: object
    before_mono: int
    after_mono: int
    before_utc: datetime
    after_utc: datetime

@dataclass(frozen=True)
class _SealedFixtureClock:
    owner: object
    transport_identity: int
    serial: int
    pre_market: datetime
    anchor_mono: int

class _OneReadClock:
    """Validation-only one-shot exact physical read; never a public authority."""
    def __init__(self):
        self.read=None;self.clock=None
    def consume(self,owner,transport,frame,gate):
        row,clock=self.read,self.clock
        self.read=self.clock=None
        if (type(row) is not _PhysicalRead or type(clock) is not _SealedFixtureClock
                or row.owner!=owner or clock.owner!=owner or not gate.is_current(owner)
                or row.transport_identity!=id(transport) or clock.transport_identity!=id(transport)
                or row.serial!=clock.serial or row.frame is not frame or type(frame) not in (str,bytes)
                or row.before_mono<clock.anchor_mono or row.after_mono<row.before_mono
                or row.after_utc<row.before_utc or clock.pre_market.tzinfo is None or clock.pre_market.utcoffset() is None):
            return None
        # This sealed, synthetic test clock domain is established before the
        # physical read. Use its exact actual captured return monotonic value,
        # not a caller-supplied new clock or inferred archived frame time.
        observed=clock.pre_market+timedelta(microseconds=(row.after_mono-clock.anchor_mono)/1000)
        return observed if observed>=clock.pre_market else None

class NativeReceiptClock(PreparedCoverage):
    def test_actual_wire_clock_boundary(self):
        n=int(os.environ["CC_V4_SEND_BLOCK_LOAD"]);mode=os.environ["CC_V4_CLOCK_PROTOTYPE_MODE"];slot=int(os.environ.get("CC_V4_CLOCK_SLOT","0"))
        assert mode in ("legacy","captured","clock_fault","backward","mono_backward","future","expired")
        c=self.start(n);rt=c.runtime;whole_start=perf_counter_ns();capture=_OneReadClock();capture_out=[];captured_records=[]
        assert c.engine.dialect.name=="postgresql" and len(c.held)==n
        symbols=tuple(sorted(set(c.held)|set(rt._workset.entry_candidates)));assert len(symbols)==n+8
        subs=tuple(NativeSubscription(sym,"NASDAQ") for sym in symbols)
        keys=tuple(s.key("US") for s in subs);target=c.held[0];sibling=c.held[1]
        registry=IsolatedWSLeaseRegistry(c.engine,fixture_clock=lambda:1_800_000_000.)
        registry.metadata.create_all(c.engine)
        gate=ScopedWSOwner();owner=WSOwner(c.us,"wire-clock-baseline","wire-clock-generation",1)
        fingerprint=sha256(b"isolated-wire-clock-fixture").hexdigest()
        received=[];commands=Queue();server_errors=[];wire_read=[];active=Event();finish=Event()
        def handler(conn):
            try:
                for key in keys:
                    raw=json.loads(conn.recv(timeout=3));seen=(raw["body"]["input"]["tr_id"],raw["body"]["input"]["tr_key"])
                    assert key==seen and raw["header"]["approval_key"]=="V4-FIXTURE-"+"4"*32
                    received.append(seen);conn.send(wire.ack(key))
                while not finish.is_set():
                    cmd=commands.get(timeout=5)
                    if cmd is None:break
                    if "cross" in cmd:
                        assert active.wait(1) and cmd["sibling_ready"].wait(.035)
                        sleep(.012)
                        send_ns=perf_counter_ns()
                        projected=cmd["market_anchor"]+timedelta(microseconds=(send_ns-cmd["mono_anchor"])/1000)
                        src=projected.replace(microsecond=0)
                        if mode=="future":src+=timedelta(seconds=1)
                        elif mode=="expired":src-=timedelta(seconds=7)
                        frame=PreparedLifecycle.native_packet(target,src,93)
                        cmd.update(source=src,frame=frame,send_ns=send_ns,host_send=datetime.now(timezone.utc))
                    else:frame=cmd["frame"]
                    conn.send(frame);cmd["sent"].set()
            except BaseException as e:server_errors.append(repr(e))
            finally:
                try:conn.close()
                except Exception:pass
        s=None;bridge=None;threads=[]
        try:
            with serve(handler,"127.0.0.1",19453,ping_interval=None) as server:
                server_thread=Thread(target=server.serve_forever,daemon=True);server_thread.start()
                try:
                    transport=LoopbackKISQuoteTransport(port=19453,market="US",subscriptions=subs,approval="V4-FIXTURE-"+"4"*32)
                    actual_receive=transport.receive
                    def observed_receive():
                        # Same actual physical receive, captured before
                        # releasing exact transport-private reentrant lock.
                        with transport._lock:
                            start=perf_counter_ns();host_start=datetime.now(timezone.utc);active.set()
                            frame=actual_receive()
                            end=perf_counter_ns();host_end=datetime.now(timezone.utc)
                            serial=len(wire_read)
                            if frame is not None:
                                capture.read=_PhysicalRead(owner,id(transport),serial,frame,start,end,host_start,host_end)
                            else:capture.read=None
                        wire_read.append(dict(start=start,end=end,host_start=host_start,host_end=host_end,frame=frame))
                        return frame
                    transport.receive=observed_receive
                    s=IsolatedNativeSocketSupervisor(registry,gate,owner,transport,subs,max_subscriptions=len(subs),credential_fingerprint=fingerprint)
                    assert s.start(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True)
                    bridge=IsolatedNativeQuoteRuntimeBridge(s,rt,capacity_per_symbol=4)
                    original_ingest=s.pump.ingest
                    def clocked_ingest(w_owner,frame,*,received_at,now_mono):
                        if capture.clock is None:
                            capture.read=None
                            return original_ingest(w_owner,frame,received_at=received_at,now_mono=now_mono)
                        # Test seam at exact original supervisor callback; no
                        # external raw/clock/authority API is added.
                        # Falsification controls mutate a private witness copy,
                        # not the actual host read evidence, to simulate a
                        # backward UTC or monotonic provider; no user clock.
                        if mode=="backward":capture.read=replace(capture.read,after_utc=capture.read.before_utc-timedelta(microseconds=1))
                        elif mode=="mono_backward":capture.read=replace(capture.read,after_mono=capture.read.before_mono-1)
                        captured_records.append((capture.read,capture.clock))
                        witnessed=capture.consume(w_owner,transport,frame,gate)
                        capture_out.append(witnessed)
                        if witnessed is None:return IngressResult("NO_VERIFIED_TRADE")
                        return original_ingest(w_owner,frame,received_at=witnessed,now_mono=now_mono)
                    s.pump.ingest=clocked_ingest
                    for i,key in enumerate(keys[:-1]):
                        assert s.send_step(now_mono=i*.5)==key
                        # No market observation yet; ACK only.
                        for _ in range(5):
                            a=bridge.receive_step(received_at=c.now,now_mono=i*.5+.01)
                            if a.ingress_status!="NO_FRAME":break
                        assert a.ingress_status=="ACK"
                    # Real no-frame receive: final distinct subscription send
                    # waits the existing supervisor and physical socket guard.
                    active.clear();index=len(wire_read);timeout_result=[];send_result=[];errors=[]
                    def receive_empty():
                        try:timeout_result.append(bridge.receive_step(received_at=c.now,now_mono=(len(keys)-1)*.5))
                        except BaseException as e:errors.append(repr(e))
                    def send_last():
                        try:
                            t=perf_counter_ns();q=s.send_step(now_mono=(len(keys)-1)*.5)
                            send_result.append((t,perf_counter_ns(),q))
                        except BaseException as e:errors.append(repr(e))
                    t1=Thread(target=receive_empty,daemon=True);t1.start();threads.append(t1)
                    assert active.wait(1)
                    t2=Thread(target=send_last,daemon=True);t2.start();threads.append(t2)
                    t1.join(2);t2.join(2);assert not t1.is_alive() and not t2.is_alive() and not errors,errors
                    timeout_wire=wire_read[index];assert timeout_result[0].ingress_status=="NO_FRAME" and timeout_wire["frame"] is None
                    st,se,last=send_result[0];assert last==keys[-1] and st<timeout_wire["end"]<=se
                    timeout_ms=(timeout_wire["end"]-timeout_wire["start"])/1e6
                    send_wait_ms=(se-st)/1e6
                    assert 35<=timeout_ms<=500,timeout_ms
                    for _ in range(5):
                        a=bridge.receive_step(received_at=c.now,now_mono=len(keys)*.5)
                        if a.ingress_status!="NO_FRAME":break
                    assert a.ingress_status=="ACK" and tuple(received)==keys and len(received)==len(set(received))
                    freshness=dict(max_source_age=timedelta(seconds=5),max_observed_age=timedelta(seconds=5),require_two_sided=True)
                    virtual=[len(keys)*.5]
                    def recv_at(now):
                        virtual[0]+=.01;return bridge.receive_step(received_at=now,now_mono=virtual[0])
                    def frame_send(frame):
                        cmd=dict(frame=frame,sent=Event());commands.put(cmd);assert cmd["sent"].wait(2)
                    def quote_for(sym,mark=100,*,bid=None,ask=None,source_age=0,malformed=False):
                        # Ordinary control source is independently prior to the
                        # explicit synthetic market receipt clock, not future.
                        assert not malformed
                        frame=PreparedLifecycle.native_packet(sym,c.now-timedelta(seconds=max(1,source_age)),mark,bid,ask)
                        frame_send(frame)
                        q=recv_at(c.now);assert q.ingress_status=="TRADE",q
                        assert q.queued==int(sym in c.held) and q.overflow==0
                        return gate.read(c.us,sym,now=c.now,**freshness)
                    c.native_quote=quote_for
                    source_calls=[]
                    hp=c.holdings()
                    def read(scope):
                        source_calls.append(scope)
                        return witness(scope,c.account,c.now,tuple(CustodyRow(x.symbol,x.quantity,x.orderable) for x in hp.proven))
                    b=rt.refresh_pb1_balance_source(read_balance=read)
                    assert b.source_status=="BALANCE_SOURCE_VERIFIED"
                    c.protection_snaps=dict(b.snapshots);assert len(c.protection_snaps)==n and source_calls==[c.us]
                    def args_for(sym,mark):
                        _,args=hard_fixture(c.us,mark,symbol=sym,cycle="cycle-"+sym)
                        args.pop("now");args["holdings"]=hp
                        risk=dict(scope=c.us,symbol=sym,contract_sha=args["evidence"]["contract_sha"],verified_native_risk_row=True,pilot_enabled=False)
                        rr=args["evidence"]|dict(verified_high=100.,high_verified=True,trend_state="HEALTHY",trend_verified=True,
                            partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
                            atr_evidence={"valid":True,"atr14":1.,"two_completed_below_stop":False,"stop":90.})
                        return args,risk,rr
                    for sym in c.held:
                        q=quote_for(sym);assert q is not None and bridge.dispatch_one(sym)=="QUEUED"
                        cl=bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim;assert cl.item.event.symbol==sym
                        args,risk,rr=args_for(sym,100)
                        assert rt.complete_pb1_hold(cl,**args,risk_witness=risk,runner_evidence=rr,custody_snapshot_id=c.protection_snaps[sym])=="US_NATIVE_PROTECTION_HOLD_RECORDED"
                    old=gate.read(c.us,target,now=c.now,**freshness);assert old is not None and old.last==Decimal(100)
                    # Complete current prepared BUY only before any source
                    # loss; no use of old HOLD as authority after the drop.
                    cq=quote_for(c.symbol,c.quote.last,bid=c.quote.bid,ask=c.quote.ask)
                    c.inputs["quote"]=cq
                    decisions=native_candidates(c);assert len(decisions)==8
                    entry=self.claim(eight=True);assert self.reserve(entry)=="LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED"
                    permit,checks=self.arm();assert permit is not None
                    buyfake=FakeTransport("lost_ack")
                    assert rt.dispatch_buy_fake(permit,buyfake,**checks)=="FAKE_ACK_LOST"
                    assert rt.dispatch_buy_fake(permit,buyfake,**checks)=="PERMIT_INVALID_OR_SPENT" and buyfake.requests==["a"]
                    # Queue healthy sibling hard signal before the delayed
                    # physical read. It must progress while source guard held.
                    sq=quote_for(sibling,93);assert sq is not None
                    pre_market=c.now.replace(microsecond=995000);mono_anchor=perf_counter_ns()
                    sibling_ready=Event();cmd=dict(cross=True,market_anchor=pre_market,mono_anchor=mono_anchor,
                        sibling_ready=sibling_ready,sent=Event())
                    active.clear();idx=len(wire_read);cross=[];health=[]
                    if mode!="legacy":
                        # Wrong receipt-serial witness is a deterministic
                        # invalid clock association; no forged time reaches ingest.
                        capture.clock=_SealedFixtureClock(owner,id(transport),idx+int(mode=="clock_fault"),pre_market,mono_anchor)
                    commands.put(cmd)
                    def cross_receiver():
                        try:cross.append(recv_at(pre_market))
                        except BaseException as e:errors.append(repr(e))
                    def health_worker():
                        try:
                            start=perf_counter_ns();out=s.health(now=pre_market,max_source_age=timedelta(seconds=5),max_observed_age=timedelta(seconds=5))
                            health.append((start,perf_counter_ns(),out))
                        except BaseException as e:errors.append(repr(e))
                    tx=Thread(target=cross_receiver,daemon=True);tx.start();threads.append(tx)
                    assert active.wait(1)
                    hx=Thread(target=health_worker,daemon=True);hx.start();threads.append(hx)
                    dispatch_start=perf_counter_ns();assert bridge.dispatch_one(sibling)=="QUEUED"
                    cl=bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim;assert cl.item.event.symbol==sibling
                    sibling_done=perf_counter_ns();sibling_ready.set()
                    tx.join(2);hx.join(2);assert not tx.is_alive() and not hx.is_alive() and not errors,errors
                    assert cmd["sent"].is_set() and not server_errors,server_errors
                    physical=wire_read[idx];assert physical["frame"]==cmd["frame"]
                    observed=pre_market+timedelta(microseconds=(physical["end"]-mono_anchor)/1000)
                    if mode in ("legacy","captured","clock_fault","backward","mono_backward"):assert pre_market<cmd["source"]<=observed,(pre_market,cmd["source"],observed)
                    elif mode=="future":assert cmd["source"]>observed
                    else:assert observed-cmd["source"]>timedelta(seconds=5)
                    assert physical["start"]<=dispatch_start<=sibling_done<physical["end"]
                    hs,he,_=health[0];assert hs<physical["end"]<=he
                    c.now=observed
                    if mode=="captured":
                        assert capture_out==[observed] and cross[0].ingress_status=="TRADE" and cross[0].queued==1
                        first=gate.read(c.us,target,now=c.now,**freshness)
                        assert first.event.source_at==cmd["source"] and first.event.observed_at==observed and first.last==Decimal(93)
                        assert capture.consume(owner,transport,physical["frame"],gate) is None
                        assert bridge.dispatch_one(target)=="QUEUED"
                        captured_claim=bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
                        assert captured_claim.item.event==first.event
                        old_preserved=False
                    else:
                        assert cross[0].ingress_status=="NO_VERIFIED_TRADE" and cross[0].queued==0
                        assert gate.read(c.us,target,now=c.now,**freshness)==old and bridge.dispatch_one(target)=="EMPTY"
                        if mode in ("clock_fault","backward","mono_backward"):assert capture_out==[None]
                        elif mode!="legacy":assert capture_out==[observed]
                        old_preserved=True
                    # Separate physical second send. For deliberately future/
                    # expired native input, a genuinely new coherent frame is
                    # required, not an inferred timestamp correction.
                    recovery_source=cmd["source"] if mode not in ("future","expired") else observed.replace(microsecond=0)
                    second_frame=cmd["frame"] if mode not in ("future","expired") else PreparedLifecycle.native_packet(target,recovery_source,93)
                    frame_send(second_frame)
                    now2=pre_market+timedelta(microseconds=(perf_counter_ns()-mono_anchor)/1000)
                    assert now2>=recovery_source
                    positive=recv_at(now2);assert positive.ingress_status=="TRADE" and positive.queued==1
                    accepted=gate.read(c.us,target,now=now2,**freshness)
                    assert accepted.event.source_at==recovery_source and accepted.event.observed_at==now2 and accepted.last==Decimal(93)
                    c.now=now2
                    if mode=="captured":cl2=captured_claim
                    else:
                        assert bridge.dispatch_one(target)=="QUEUED"
                        cl2=bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
                    assert cl2.item.event.symbol==target
                    sellfake=FakeTransport("lost_ack");orders=[]
                    for claim,sym in ((cl,sibling),(cl2,target)):
                        args,risk,rr=args_for(sym,93)
                        assert rt.complete_pb1_hold(claim,**args,risk_witness=risk,runner_evidence=rr,custody_snapshot_id=c.protection_snaps[sym])=="US_HARD_STOP_REQUIRES_ORDER"
                        ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+sym,"SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
                        aid="sell-"+sym
                        assert rt.reserve_hard_stop(claim,**args,identity=ident,attempt_id=aid,client_order_key=aid,writer_term=1,
                            custody_snapshot_id=c.protection_snaps[sym],verified_fresh_custody=True).status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED"
                        sp=rt.arm_sell(identity=ident,symbol=sym,attempt_id=aid,writer_term=1,custody_snapshot_id=c.protection_snaps[sym],verified_fresh_quote=True)
                        assert sp is not None and rt.dispatch_sell_fake(sp,sellfake,verified_fresh_quote=True)=="FAKE_ACK_LOST"
                        assert rt.dispatch_sell_fake(sp,sellfake,verified_fresh_quote=True)=="PERMIT_INVALID_OR_SPENT"
                        orders.append((ident,sym,aid))
                    assert sellfake.requests==[x[2] for x in orders]
                    extra_status=None
                    if mode=="captured":
                        # Identical bytes are a second physical observation, not
                        # a reused stamp or a second transport authority.
                        assert bridge.dispatch_one(target)=="QUEUED"
                        repeat=bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim;assert repeat.item.event.symbol==target
                        args,risk,rr=args_for(target,93)
                        ident=orders[-1][0]
                        result=rt.reserve_hard_stop(repeat,**args,identity=ident,attempt_id="extra-target",client_order_key="extra-target",writer_term=1,
                            custody_snapshot_id=c.protection_snaps[target],verified_fresh_custody=True)
                        extra_status=result.status
                        assert extra_status!="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED"
                        with c.engine.connect() as db:
                            assert db.execute(sa.select(sa.func.count()).select_from(c.g.reservations).where(c.g.reservations.c.symbol==target)).scalar_one()==1
                    buyid=c.inputs["identity"];assert us.ack(rt,buyid,c.symbol,"a","a","92","BUY")=="BUY_ACK_BOUND_NO_DISPATCH"
                    for q in (1,2):
                        d=rt.receipts.receive(identity=buyid,symbol=c.symbol,attempt_id="a",observation=us.receipt(buyid,"a","92","BUY",2,q,str(c.inputs["limit_price"])),authoritative_fill=True)
                        assert rt.receipts.drain(d)==rt.receipts.drain(d)=="APPLIED"
                    for j,(ident,sym,aid) in enumerate(orders,93):
                        broker=str(j);assert us.ack(rt,ident,sym,aid,aid,broker,"SELL")=="ACK_BOUND_NO_DISPATCH"
                        for q in (4,10):
                            d=rt.receipts.receive(identity=ident,symbol=sym,attempt_id=aid,observation=us.receipt(ident,aid,broker,"SELL",10,q,"93"),authoritative_fill=True)
                            assert rt.receipts.drain(d)==rt.receipts.drain(d)=="APPLIED"
                    with c.engine.connect() as db:
                        assert sorted(db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all())==[
                            ("BUY",2,c.inputs["limit_price"]*2),("SELL",10,Decimal(930)),("SELL",10,Decimal(930))]
                        assert db.execute(sa.select(sa.func.count()).select_from(evidence)).scalar_one()==6
                        assert db.execute(sa.select(sa.func.count()).select_from(c.g.receipts).where(c.g.receipts.c.state=="APPLIED")).scalar_one()==6
                        assert db.execute(sa.select(c.g.custody.c.holding,c.g.custody.c.orderable).where(c.g.custody.c.market=="US",
                            c.g.custody.c.symbol.in_((target,sibling)))).all()==[(0,0),(0,0)]
                    finish.set();commands.put(None)
                    assert s.stop() and not registry.is_current(owner,credential_fingerprint=fingerprint)
                    if mode=="captured":
                        # Exact old physical read object reinserted only as a
                        # hostile test specimen after verified local retirement.
                        capture.read,capture.clock=captured_records[0]
                        assert capture.consume(owner,transport,physical["frame"],gate) is None
                    print("LOOPBACK_RECEIPT_CLOCK_PROTOTYPE "+json.dumps(dict(n=n,mode=mode,slot=slot,candidates=8,subscriptions=len(received),
                        whole_ms=(perf_counter_ns()-whole_start)/1e6,
                        physical_timeout_ms=timeout_ms,subscription_send_wait_ms=send_wait_ms,
                        pre_market=pre_market.isoformat(),native_exchange=cmd["source"].isoformat(),projected_physical_receipt=observed.isoformat(),
                        host_physical_receipt=physical["host_end"].isoformat(),host_send=cmd["host_send"].isoformat(),
                        crossing_read_ms=(physical["end"]-physical["start"])/1e6,health_wait_ms=(he-hs)/1e6,
                        sibling_claim_ms=(sibling_done-dispatch_start)/1e6,sibling_before_physical_return=True,
                        first_status=cross[0].ingress_status,old_quote_preserved=old_preserved,identical_second_physical_send=second_frame==cmd["frame"],
                        captured_clock=bool(capture_out and capture_out[0]),extra_status=extra_status,
                        second_status=positive.ingress_status,existing_buy_fake=1,sell_fake=2,receipts=6,duplicate=0,native_source_calls=1,
                        synthetic_market_clock=True,verified_local_stop=True,retired_witness_denied=(mode=="captured"),auth=False,validation_only=True)),flush=True)
                finally:
                    finish.set();commands.put(None)
                    for th in threads:th.join(2)
                    if s is not None:s.stop()
                    server.shutdown();server_thread.join(3)
        finally:registry.metadata.drop_all(c.engine)
