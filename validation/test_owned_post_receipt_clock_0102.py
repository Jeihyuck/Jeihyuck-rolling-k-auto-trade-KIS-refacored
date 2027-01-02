"""Validation-only: exact current #841 owned receiver consumes transport-private
post-physical-return clock evidence in one continuous synthetic market domain.
No native KIS auth, real order, production provider, or product code edits.
"""
import os,json,unittest,time,math
from collections import Counter
from dataclasses import dataclass,replace
from datetime import datetime,timedelta,timezone
from decimal import Decimal
from hashlib import sha256
from queue import Queue
from threading import Event,Thread,Lock,current_thread,get_ident
from websockets.sync.server import serve
import sqlalchemy as sa
import test_us_prepared_lifecycle as lifecycle
import test_isolated_ws_supervisor as wire
from test_owned_us_session_driver import OwnedDriverTest
from test_us_prepared_protection_gate import PreparedCoverage
from test_balance_poll import witness
from test_us_session_runtime import ack,receipt
from tests.compact_core_v4.test_us_hard_stop_protection import fixture as hard_fixture
from tests.compact_core_v4.test_us_entry_advisory import build,PREP,THRESHOLDS
from trader.compact_core_v4.decision_events import Lane,ClockSource
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSPhase
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
from trader.compact_core_v4.loopback_ws_transport import LoopbackKISQuoteTransport
from trader.compact_core_v4.native_ws_ingress import NativeSubscription,IngressResult
from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.settlement.schema import applications,evidence

def mono():return time.perf_counter_ns()
def actual_utc():return datetime.now(timezone.utc)
def elapsed(t):return (mono()-t)/1e6
def canonical(x):return json.dumps(x,sort_keys=True,separators=(",",":"),default=str)

@dataclass(frozen=True)
class MarketDomain:
    # One synthetic market clock for all existing runtime call sites. The
    # host receipt UTC remains actual and is not relabelled market history.
    anchor_market: datetime
    anchor_mono: int
    anchor_host: datetime
    def at(self,stamp):
        if type(stamp) is not int or stamp<self.anchor_mono:raise ValueError("monotonic sample unproven")
        return self.anchor_market+timedelta(microseconds=(stamp-self.anchor_mono)//1000)
    def now(self):return self.at(mono())

class ClockLifecycle(lifecycle.PreparedLifecycle):
    @property
    def now(self):
        domain=getattr(self,"_domain",None)
        return self._fixed_now if domain is None else domain.now()
    @now.setter
    def now(self,value):
        if getattr(self,"_domain",None) is not None:raise ValueError("no synthetic clock re-anchor")
        self._fixed_now=value
    def seal(self):
        assert getattr(self,"_domain",None) is None and self.now.utcoffset() is not None
        self._domain=MarketDomain(self.now,mono(),actual_utc())
        return self._domain

@dataclass(frozen=True)
class PhysicalRead:
    domain: object
    owner: object
    generation: str
    transport: object
    serial: int
    thread_id: int
    frame: object
    physical_start: int
    physical_return: int
    host_start: datetime
    host_return: datetime

class ReadSlot:
    """Private one-read fixture boundary; no data/clock cache or consumer API."""
    def __init__(self,supervisor,domain,*,legacy):
        self.s=supervisor;self.transport=supervisor.transport;self.domain=domain
        self.legacy=legacy;self.serial=0;self.slot=None;self.mode=None;self.cross=None
        self.records=[];self.reads=[];self.no_frames=0;self.empty_slot=0
        self.old_fault=None;self.old_fault_event=Event();self.cross_faults=[]
        self.arm_lock=Lock();self.arm_cross=None;self.next_override=None
        self.original_receive=self.transport.receive
        self.original_ingest=self.s.ingress.ingest
        assert type(self.transport) is LoopbackKISQuoteTransport
        self.transport.receive=self.receive
        self.s.ingress.ingest=self.ingest
    def schedule_cross(self,cmd):
        with self.arm_lock:
            assert self.arm_cross is None
            self.arm_cross=cmd
    def override_once(self,record):
        with self.arm_lock:
            assert self.next_override is None
            self.next_override=record
    def invalidate(self):self.slot=None;self.cross=None
    @staticmethod
    def trade_frame(frame):
        # EXACT native plaintext trade prefix as original parser; JSON
        # ACK/rejection/heartbeat/contention remain the original control path.
        return ((type(frame) is str and frame.startswith("0|HDFSCNT0|")) or
                (type(frame) is bytes and frame.startswith(b"0|HDFSCNT0|")))
    def receive(self):
        # Actual driver receiver only, under original supervisor guard. No
        # manual receive or alternate physical call in the test.
        assert current_thread().name=="cc-v4-receiver"
        with self.transport._lock:
            self.invalidate();self.serial+=1;serial=self.serial
            with self.arm_lock:
                cross,self.arm_cross=self.arm_cross,None
            self.cross=cross
            if cross is not None:
                # Controlled pause BEFORE exact physical receive while
                # original supervisor/transport guards remain held. This
                # models pre-read scheduling delay, not an invented receipt.
                cross["guard_entered"]=mono();cross["entered"].set()
                cross["sibling_release"].set()
                assert cross["sibling_fake"].wait(2),"healthy sibling did not progress while receive guard held"
                boundary=self.domain.now().replace(microsecond=0)+timedelta(seconds=1)
                delay=(boundary-self.domain.now()).total_seconds()-.018
                if delay>0:time.sleep(delay)
                cross["boundary"]=boundary
            start=mono();host_start=actual_utc()
            if cross is not None:cross["physical_ready"].set()
            try:frame=self.original_receive()
            except BaseException:
                self.invalidate();raise
            end=mono();host_end=actual_utc()
            if frame is None:
                self.no_frames+=1;self.invalidate();self.empty_slot+=int(self.slot is None)
                if cross is not None:cross["timeout"]=True;cross["finished"].set()
            else:
                self.slot=PhysicalRead(self.domain,self.s.owner,self.s.owner.generation,self.transport,serial,get_ident(),frame,start,end,host_start,host_end)
            self.reads.append((serial,frame is not None,start,end,current_thread().name))
            return frame
    def verify(self,record,owner,frame,preclock):
        if (type(record) is not PhysicalRead or owner is not self.s.owner or record.owner is not owner
                or record.domain is not self.domain or record.generation!=owner.generation
                or record.transport is not self.transport or record.serial!=self.serial
                or record.thread_id!=get_ident() or record.frame is not frame or type(frame) not in (str,bytes)
                or not self.s.gate.is_current(owner)
                or type(record.physical_start) is not int or type(record.physical_return) is not int
                or record.physical_start<self.domain.anchor_mono or record.physical_return<record.physical_start
                or not isinstance(record.host_start,datetime) or not isinstance(record.host_return,datetime)
                or record.host_start.utcoffset()!=timedelta(0) or record.host_return.utcoffset()!=timedelta(0)
                or record.host_return<record.host_start
                or not isinstance(preclock,datetime) or preclock.utcoffset() is None):
            return None
        observed=self.domain.at(record.physical_return)
        # Current runtime is the SAME sealed fixture domain; no later market
        # clock substitute, no native exchange timestamp modification.
        return observed if preclock<=observed<=self.domain.now() else None
    def ingest(self,owner,frame,*,received_at):
        raw,self.slot=self.slot,None
        cross,self.cross=self.cross,None
        assert current_thread().name=="cc-v4-receiver"
        is_trade=self.trade_frame(frame)
        trial=raw
        fault=None
        if is_trade and cross is not None and not self.legacy:
            fault=cross["fault"]
            if fault=="missing":trial=None
            elif fault=="serial":trial=replace(raw,serial=raw.serial-1)
            elif fault=="raw":trial=replace(raw,frame=frame.encode() if type(frame) is str else frame.decode())
            elif fault=="owner":trial=replace(raw,owner=replace(owner,generation="wrong-owner"),generation="wrong-owner")
            elif fault=="domain":trial=replace(raw,domain=MarketDomain(self.domain.anchor_market,self.domain.anchor_mono,self.domain.anchor_host))
            elif fault=="utc_back":trial=replace(raw,host_return=raw.host_start-timedelta(microseconds=1))
            elif fault=="mono_back":trial=replace(raw,physical_return=raw.physical_start-1)
        if is_trade:
            with self.arm_lock:
                override,self.next_override=self.next_override,None
            if override is not None:
                trial=override;fault="retired_capture"
        witnessed=None
        if is_trade and not self.legacy:
            witnessed=self.verify(trial,owner,frame,received_at)
            result=(IngressResult("NO_VERIFIED_TRADE") if witnessed is None else
                self.original_ingest(owner,frame,received_at=witnessed))
        else:
            # Original control / legacy wire path unchanged; pump still owns
            # all monotonic ACK/retry/fault state around this callback.
            result=self.original_ingest(owner,frame,received_at=received_at)
        record=dict(serial=self.serial,physical=raw,preclock=received_at,observed=witnessed,status=result.status,
            quotes=result.quotes,trade=is_trade,fault=fault,frame=frame,owner=owner)
        self.records.append(record)
        if fault=="retired_capture":
            self.old_fault=record;self.old_fault_event.set()
        if cross is not None:
            cross["record"]=record;cross["finished"].set()
        return result
    def stop(self):
        self.invalidate()
        # Physical owner has already been stopped and exact worker joined.
        assert not self.s.gate.is_current(self.s.owner)

class OwnedClockFixture(OwnedDriverTest):
    def until(self,condition,seconds=10):
        deadline=time.monotonic()+seconds
        while time.monotonic()<deadline:
            if condition():return
            time.sleep(.01)
        self.fail("owned clock progress timeout")
    def source_refresh(self):
        c=self.c;rt=c.runtime
        result=rt.refresh_pb1_balance_source(read_balance=lambda scope:witness(scope,c.account,c.now,
            tuple(CustodyRow(x.symbol,x.quantity,x.orderable) for x in self.hp.proven)))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
        self.snaps=dict(result.snapshots);self.assertEqual(set(c.held),set(self.snaps))
    def evaluate(self,claim):
        c=self.c;event=claim.item.event;symbol=event.symbol
        self.assertEqual(ClockSource.NATIVE_EXCHANGE,event.clock_source)
        self.assertTrue(event.source_at<=event.observed_at<=c.now)
        a,risk,runner=self.witnesses[symbol]
        if claim.item.quote.bid>=Decimal(94):
            status=c.runtime.complete_pb1_hold(claim,**a,risk_witness=risk,runner_evidence=runner,custody_snapshot_id=self.snaps[symbol])
        else:
            if symbol==self.sibling_symbol and not self.sibling_release.is_set():
                self.sibling_claimed.set()
                self.assertTrue(self.sibling_release.wait(3),"crossing sibling release timeout")
            i=self.symbols.index(symbol);status="SELL_ATTEMPT"
            ident=self.reserve_send(claim,f"stop-{i:02d}",str(200+i),bind=True,fill=True)
            if ident is not None and symbol==self.sibling_symbol:
                self.sibling_done_mono=mono();self.sibling_fake_event.set()
        with self.lock:self.results.append((symbol,status))
    def start_driver(self,coordinator,*,generation,legacy):
        c=self.c
        status=coordinator.step(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True,now_mono=time.monotonic())
        self.assertEqual("STARTED" if generation==1 else "RECONNECTED",status)
        s=coordinator.supervisor;self.assertEqual(generation,s.owner.term)
        capture=ReadSlot(s,c._domain,legacy=legacy)
        recovery=self.make_recovery(blocked=False,owner=f"owned-clock-{generation}")
        driver=IsolatedUSSessionDriver(coordinator=coordinator,bridge=coordinator.bridge,recovery=recovery,
            evaluate=self.evaluate,urgent_inputs=self.urgent_inputs,term=1,interval=.01,protection_workers=2)
        self._drivers.append(driver)
        self.assertTrue(driver.start())
        self.until(lambda:len(s.pump._acked)==len(self.subscriptions),seconds=25)
        self.assertTrue(s.gate.is_current(s.owner))
        self.assertEqual(set(q.key("US") for q in self.subscriptions),set(s.pump._acked))
        return driver,capture
    def read_quote(self,symbol,*,fresh=5):
        c=self.c
        return self.gate.read(c.us,symbol,now=c.now,max_source_age=timedelta(seconds=fresh),
            max_observed_age=timedelta(seconds=fresh),require_two_sided=True)
    def send(self,queue,frame):
        cmd=dict(frame=frame,sent=Event());queue.put(cmd);self.assertTrue(cmd["sent"].wait(3));return cmd
    def quote(self,queue,capture,symbol,mark,bid=None,ask=None):
        c=self.c;source=(c.now-timedelta(seconds=1)).replace(microsecond=0);frame=c.native_packet(symbol,source,mark,bid,ask)
        before=len(capture.records);self.send(queue,frame)
        self.until(lambda:any(r["frame"]==frame for r in capture.records[before:]))
        record=next(r for r in capture.records[before:] if r["frame"]==frame)
        self.assertEqual("TRADE",record["status"])
        q=self.read_quote(symbol);self.assertIsNotNone(q);self.assertEqual(Decimal(str(mark)),q.last)
        return q
    def candidate_inputs(self,queue,capture):
        c=self.c;selected=c.snapshot.selection;seen={}
        for symbol in sorted(c.runtime._workset.entry_candidates):
            item,template,_,_=build(c.us,38,symbol=symbol)
            q=self.quote(queue,capture,symbol,template.last,template.bid,template.ask)
            row=next(x for x in selected.pool.rows if x.symbol==symbol)
            p=c.policy|dict(candidate=c.policy["candidate"]|dict(symbol=symbol,atr_pct=row.value,atr_status=row.status,rank_final30=selected.final_symbols.index(symbol)+1))
            timing=evaluate_us_entry_advisory(item,quote=q,now=c.now,style="ENTRY_PULLBACK",prep=PREP,thresholds=THRESHOLDS,
                verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
            result,_,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=symbol,style="ENTRY_PULLBACK",now=c.now,final_qty=2,**p)
            self.assertEqual(("READY","US_NATIVE_POLICY_ADVISORY_ALLOWED"),(timing["state"],result));self.assertIsNotNone(admission)
            seen[symbol]=q
        self.assertEqual(8,len(seen));c.inputs["quote"]=seen[c.symbol]
        return seen
    def test_owned_physical_clock(self):
        n=int(os.environ["OWNED_CLOCK_LOAD"]);mode=os.environ["OWNED_CLOCK_MODE"];slot=int(os.environ.get("OWNED_CLOCK_SLOT","0"))
        self.assertIn(mode,("legacy","captured","missing","serial","raw","owner","domain","utc_back","mono_back","future","expired"))
        start=mono();c=ClockLifecycle("test_full_lifecycle_5");c.setUp();self.addCleanup(c.tearDown);c.prepare(n);domain=c.seal()
        self.c=c;self.engine=c.engine;rt=c.runtime;self.assertIs(rt._gate.clock,rt._protection_gate.clock)
        self.hp=c.holdings();self.symbols=c.held;self.fake=FakeTransport("lost_ack")
        self.results=[];self.digests=[];self.signal_ms=[];self.lock=Lock();self.starts={}
        self.sibling_symbol=c.held[1];target=c.held[0]
        self.sibling_claimed=Event();self.sibling_release=Event();self.sibling_fake_event=Event()
        self.witnesses={};self.snaps={}
        for symbol in c.held:
            _,a=hard_fixture(c.us,100,symbol=symbol,cycle="cycle-"+symbol,qty=10,orderable=10)
            a.pop("now");a["holdings"]=self.hp
            risk=dict(scope=c.us,symbol=symbol,contract_sha=a["evidence"]["contract_sha"],verified_native_risk_row=True,pilot_enabled=False)
            runner=a["evidence"]|dict(verified_high=100.,high_verified=True,trend_state="HEALTHY",trend_verified=True,
                partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",atr_evidence={"valid":True,"atr14":1.,"two_completed_below_stop":False,"stop":90.})
            self.witnesses[symbol]=(a,risk,runner)
        symbols=tuple(sorted(set(c.held)|set(rt._workset.entry_candidates)));self.assertEqual(n+8,len(symbols))
        self.subscriptions=tuple(NativeSubscription(s,"NASDAQ") for s in symbols)
        keys=tuple(s.key("US") for s in self.subscriptions)
        self.registry=IsolatedWSLeaseRegistry(c.engine,fixture_clock=lambda:1_800_000_000.)
        self.registry.metadata.create_all(c.engine);self.addCleanup(lambda:self.registry.metadata.drop_all(c.engine))
        self.gate=ScopedWSOwner();queues=(Queue(),Queue());server_errors=[];acks=[[],[]]
        conn_lock=Lock();connections=[]
        def server_handler(conn):
            with conn_lock:
                index=len(connections);connections.append(index)
            try:
                assert index in (0,1)
                for key in keys:
                    raw=json.loads(conn.recv(timeout=5));seen=(raw["body"]["input"]["tr_id"],raw["body"]["input"]["tr_key"])
                    assert seen==key and raw["header"]["approval_key"]=="V4-FIXTURE-"+"4"*32
                    acks[index].append(seen);conn.send(wire.ack(key))
                while True:
                    cmd=queues[index].get(timeout=40)
                    if cmd is None:break
                    if "physical_ready" in cmd:
                        assert cmd["physical_ready"].wait(5)
                        delay=(cmd["boundary"]-domain.now()).total_seconds()
                        if delay>0:time.sleep(delay)
                        src=cmd["boundary"]
                        if cmd["fault"]=="future":src+=timedelta(seconds=2)
                        elif cmd["fault"]=="expired":src-=timedelta(seconds=8)
                        cmd["source"]=src;cmd["frame"]=c.native_packet(target,src,93)
                        cmd["host_send"]=actual_utc();cmd["send_mono"]=mono()
                    conn.send(cmd["frame"]);cmd["sent"].set()
            except BaseException as exc:server_errors.append(repr(exc))
            finally:
                try:conn.close()
                except Exception:pass
        drivers=[];self._drivers=drivers;coord=None
        with serve(server_handler,"127.0.0.1",19453,ping_interval=None) as server:
            server_thread=Thread(target=server.serve_forever,daemon=True);server_thread.start()
            try:
                coord=IsolatedWSReconnectCoordinator(registry=self.registry,gate=self.gate,runtime=rt,subscriptions=self.subscriptions,
                    transport_factory=lambda:LoopbackKISQuoteTransport(port=19453,market="US",subscriptions=self.subscriptions,approval="V4-FIXTURE-"+"4"*32),
                    owner_id="owned-loopback-clock",credential_fingerprint=sha256(b"owned-loopback-clock-fixture").hexdigest(),
                    max_subscriptions=len(keys),capacity_per_symbol=4)
                driver,cap=self.start_driver(coord,generation=1,legacy=mode=="legacy");self.driver=driver
                old_owner=coord.supervisor.owner;self.assertEqual(tuple(acks[0]),keys)
                self.source_refresh()
                # Only actual owner receiver/dispatcher/claim and existing
                # evaluator handles these source frames. No direct quote offer.
                for symbol in c.held:self.quote(queues[0],cap,symbol,100)
                self.until(lambda:all(any(s==x and status=="US_NATIVE_PROTECTION_HOLD_RECORDED" for s,status in self.results) for x in c.held))
                old=self.read_quote(target,fresh=60);self.assertIsNotNone(old);self.assertEqual(Decimal(100),old.last)
                self.candidate_inputs(queues[0],cap)
                entry=PreparedCoverage.claim(self,eight=True)
                self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",PreparedCoverage.reserve(self,entry))
                permit,checks=PreparedCoverage.arm(self);self.assertIsNotNone(permit)
                buyfake=FakeTransport("lost_ack")
                self.assertEqual("FAKE_ACK_LOST",rt.dispatch_buy_fake(permit,buyfake,**checks))
                self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_buy_fake(permit,buyfake,**checks));self.assertEqual(["a"],buyfake.requests)
                # Healthy sibling claim admitted before the target physical
                # read; release inside the actual existing supervisor guard.
                self.starts[self.sibling_symbol]=time.monotonic()
                self.quote(queues[0],cap,self.sibling_symbol,93)
                self.assertTrue(self.sibling_claimed.wait(3))
                self.starts[target]=time.monotonic()
                cross=dict(fault=mode,entered=Event(),physical_ready=Event(),sent=Event(),finished=Event(),
                    sibling_release=self.sibling_release,sibling_fake=self.sibling_fake_event)
                cap.schedule_cross(cross);queues[0].put(cross)
                self.assertTrue(cross["entered"].wait(3));self.assertTrue(cross["sent"].wait(5))
                self.assertTrue(cross["finished"].wait(3));self.assertFalse(cross.get("timeout",False))
                first=cross["record"];raw=first["physical"];self.assertIs(type(raw),PhysicalRead)
                self.assertIs(raw.frame,first["frame"]);self.assertEqual(raw.serial,first["serial"])
                self.assertTrue(raw.host_start<=cross["host_send"]<=raw.host_return)
                self.assertTrue(raw.physical_start<=cross["send_mono"]<=raw.physical_return)
                self.assertTrue(first["preclock"]<cross["boundary"]<=domain.at(raw.physical_return))
                self.assertTrue(self.sibling_fake_event.is_set())
                self.assertTrue(cross["guard_entered"]<=self.sibling_done_mono<=raw.physical_start)
                clean=mode=="captured";target_attempt=f"stop-{self.symbols.index(target):02d}"
                if clean:
                    self.assertEqual("TRADE",first["status"]);self.assertEqual(domain.at(raw.physical_return),first["observed"])
                    q=first["quotes"][0];self.assertEqual((cross["source"],first["observed"]),(q.event.source_at,q.event.observed_at))
                    self.until(lambda:target_attempt in self.fake.requests)
                else:
                    self.assertEqual("NO_VERIFIED_TRADE",first["status"]);self.assertEqual(old,self.read_quote(target,fresh=60))
                    self.assertNotIn(target_attempt,self.fake.requests)
                    self.assertEqual(mode in ("future","expired"),first["observed"] is not None)
                # Actual second physical frame, no restamp or replay of old
                # capture. Future/expired use new coherent native frame.
                second_frame=cross["frame"] if mode not in ("future","expired") else c.native_packet(target,(c.now-timedelta(seconds=1)).replace(microsecond=0),93)
                if mode in ("future","expired"):
                    # For future mode the earlier rejected future clock must
                    # not become a new accepted watermark; current coherent
                    # frame deliberately has current native time.
                    pass
                before=len(cap.records);self.send(queues[0],second_frame)
                self.until(lambda:any(r["frame"]==second_frame for r in cap.records[before:]))
                second=next(r for r in cap.records[before:] if r["frame"]==second_frame)
                self.assertEqual("TRADE",second["status"]);self.assertNotEqual(raw.serial,second["physical"].serial)
                self.until(lambda:target_attempt in self.fake.requests)
                self.assertEqual(2,len(self.fake.requests));self.assertEqual(2,len(set(self.fake.requests)))
                ident=c.inputs["identity"];self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",ack(rt,ident,c.symbol,"a","a","92","BUY"))
                buy_ds=tuple(rt.receipts.receive(identity=ident,symbol=c.symbol,attempt_id="a",
                    observation=receipt(ident,"a","92","BUY",2,q,str(c.inputs["limit_price"])),authoritative_fill=True) for q in (1,2))
                def settled():
                    with c.engine.connect() as db:return db.execute(sa.select(sa.func.count()).select_from(c.g.receipts).where(c.g.receipts.c.state=="APPLIED")).scalar_one()==6
                self.until(settled,seconds=15)
                self.assertEqual(4,len(self.digests));self.assertEqual(3,c.count(applications));self.assertEqual(6,c.count(evidence))
                with c.engine.connect() as db:
                    agg={r["client_order_key"]:(r["applied_qty"],r["applied_notional"]) for r in db.execute(sa.select(applications)).mappings()}
                    self.assertEqual((2,c.inputs["limit_price"]*2),agg["a"]);self.assertEqual((10,Decimal(930)),agg[target_attempt])
                    self.assertEqual((10,Decimal(930)),agg[f"stop-{self.symbols.index(self.sibling_symbol):02d}"])
                    self.assertTrue(db.execute(sa.select(c.buy.cash.c.uncertain).where(c.buy.cash.c.market=="US")).scalar_one())
                # Exact native heartbeat control still reaches original
                # ingress without a trade timestamp substitution.
                heartbeat=json.dumps(dict(header=dict(tr_id="PINGPONG")))
                before=len(cap.records);self.send(queues[0],heartbeat)
                self.until(lambda:any(r["frame"]==heartbeat for r in cap.records[before:]))
                hr=next(r for r in cap.records[before:] if r["frame"]==heartbeat)
                self.assertEqual(("HEARTBEAT",None),(hr["status"],hr["observed"]))
                self.until(lambda:cap.no_frames>0)
                before_stop=elapsed(start);self.assertEqual("STOPPED",driver.stop(timeout=10).status);cap.stop();queues[0].put(None)
                self.assertEqual(cap.no_frames,cap.empty_slot)
                self.assertFalse(self.gate.is_current(old_owner))
                # Actual new owner generation via exact coordinator, new
                # physical socket, new autonomous driver. No new order
                # authority or old scoped proof reuse.
                driver2,newcap=self.start_driver(coord,generation=2,legacy=False);
                new_owner=coord.supervisor.owner;self.assertNotEqual(old_owner.generation,new_owner.generation)
                self.assertEqual(tuple(acks[1]),keys)
                # Deliberately offer old immutable capture in a fresh
                # physical new-generation trade callback; actual raw current
                # receipt remains independently captured, old witness denied.
                newcap.override_once(raw)
                frame=c.native_packet(c.symbol,(c.now-timedelta(seconds=1)).replace(microsecond=0),c.quote.last,c.quote.bid,c.quote.ask)
                self.send(queues[1],frame);self.assertTrue(newcap.old_fault_event.wait(3))
                self.assertEqual(("NO_VERIFIED_TRADE",None),(newcap.old_fault["status"],newcap.old_fault["observed"]))
                self.assertIsNone(self.read_quote(c.symbol))
                self.quote(queues[1],newcap,c.symbol,c.quote.last,c.quote.bid,c.quote.ask)
                self.assertEqual(new_owner.generation,self.read_quote(c.symbol).event.generation)
                self.assertEqual("STOPPED",driver2.stop(timeout=10).status);newcap.stop();queues[1].put(None)
                self.assertEqual(2,len(self.fake.requests));self.assertEqual(["a"],buyfake.requests)
                before_econ=c.count(evidence)
                for d in (*buy_ds,*self.digests):self.assertEqual("APPLIED",rt.receipts.drain(d))
                self.assertEqual(before_econ,c.count(evidence))
                self.assertTrue(all(x[-1]=="cc-v4-receiver" for x in cap.reads+newcap.reads))
                print("OWNED_POST_RECEIPT_CLOCK "+json.dumps(dict(n=n,mode=mode,slot=slot,subscriptions=len(keys),candidate_ready=8,
                    first_status=first["status"],second_status=second["status"],first_captured=first["observed"] is not None,
                    same_frame_second=second_frame==cross["frame"],old_preserved=not clean,raw_serial=raw.serial,second_serial=second["physical"].serial,
                    native_source= cross["source"].isoformat(),pre_market=first["preclock"].isoformat(),post_market=domain.at(raw.physical_return).isoformat(),
                    actual_host_before=raw.host_start.isoformat(),actual_host_after=raw.host_return.isoformat(),physical_ms=(raw.physical_return-raw.physical_start)/1e6,
                    receiver_guard_ms=(raw.physical_return-cross["guard_entered"])/1e6,sibling_completed_in_guard_before_physical_read=True,
                    sibling_guard_elapsed_ms=(self.sibling_done_mono-cross["guard_entered"])/1e6,
                    signal_submit_ms=self.signal_ms,buy_fake=1,sell_fake=2,receipts=6,duplicate=0,old_generation_denied=True,
                    heartbeat=True,empty_reads=cap.no_frames,new_owner_term=new_owner.term,verified_local_stop=True,
                    whole_ms=elapsed(start),first_owner_wall_ms=before_stop,validation_only=True,auth=False)),flush=True)
            finally:
                self.sibling_release.set();cleanup_errors=[]
                for d in reversed(drivers):
                    try:
                        status=d.stop(timeout=10).status
                        if status not in ("STOPPED","NOT_STARTED"):cleanup_errors.append(status)
                    except BaseException as exc:cleanup_errors.append(repr(exc))
                if coord is not None and coord.supervisor is not None and coord.supervisor._claimed and coord._driver_token is None:
                    try:
                        if not coord.supervisor.stop():cleanup_errors.append("unproven physical closure")
                    except BaseException as exc:cleanup_errors.append(repr(exc))
                for q in queues:q.put(None)
                server.shutdown();server_thread.join(3)
                if cleanup_errors:raise RuntimeError("owned clock cleanup unproven "+repr(cleanup_errors))
        self.assertFalse(server_errors,server_errors)
