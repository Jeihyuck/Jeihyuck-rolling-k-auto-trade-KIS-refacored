"""Actual original isolated owner/source boundary and mixed-version diagnostic.
No product authority, live broker I/O/order or operating DB. Physical fixture
close and exact old registry retire are genuine; local old worker retains state.
"""
from contextlib import ExitStack
from dataclasses import replace
from datetime import datetime,timedelta,timezone
from decimal import Decimal
from hashlib import sha256
from threading import Event,Lock,local
from types import SimpleNamespace
from time import monotonic
from unittest.mock import patch
from zoneinfo import ZoneInfo
import json,os,re,unittest
import sqlalchemy as sa
import test_reservation_gateway as base
import test_owned_kr_session_driver as k
import test_owned_us_session_driver as wire
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.decision_payload import encode
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.durable_ws_owner import IsolatedWSLeaseRegistry
from trader.compact_core_v4.isolated_kr_session_driver import IsolatedKRSessionDriver
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.owned_native_minute_entry import IsolatedOwnedNativeMinuteEntry,NativeMinuteBatch,NativeMinuteRecord
from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSPhase
from trader.compact_core_v4.ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
from trader.compact_core_v4.balance_custody_evidence import account_source_digest
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.settlement.schema import applications,evidence
from trader import kis_wrapper as kw
from trader.kr import kis_shared_http_budget as shared
from trader.account_state import get_account_key

MODE=os.environ["KR_OWNER_SOURCE_CASE"];NAMES=tuple(f"00593{i}" for i in range(8));TARGET=NAMES[0]
ACCOUNT="practice:00000000:01"
def canonical(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False)

class ActualOwnerSourceBaseline(unittest.TestCase):
    def setUp(self):
        self.assertEqual("1",os.environ["CC_V4_ISOLATED_PG"])
        self.load=int(os.environ["CC_V4_MINUTE_LOAD"]);self.assertIn(self.load,(5,10,15))
        self.assertIn(MODE,("normal","stop_pending","startup","minute_inflight","balance_inflight","stale_protection_claim"))
        self.paused=Event();self.release=Event();self.target_enter=Event();self.target_seen=Event();self.peer_release=Event()
        self.addCleanup(self.release.set);self.addCleanup(self.target_enter.set);self.addCleanup(self.target_seen.set);self.addCleanup(self.peer_release.set)
        self.lock=Lock();self.tls=local();self.http=[];self.batches=[];self.callbacks=[];self.balance_reads=[];self.errors=[]
        self.source=None;self.cadence=None;self.newer=None;self.new_rt=None;self.stopped=None
        h=k.OwnedKRDriver("test_owned_kr_native_protection_parallel_buy_and_blocked_recovery");self.h=h
        h.setUp();self.addCleanup(h.doCleanups)
        orig_scope=base.Scope
        def scope_ctor(market,account,day,epoch):
            self.assertEqual(("KR","practice:fake:01",datetime(2026,12,24).date(),"epoch"),(market,account,day,epoch))
            return orig_scope(market,ACCOUNT,day,epoch)
        orig_init=IsolatedDurableDecisionInbox.initialize
        def init(inbox,scope,lane,*,capacity,term):
            if lane is Lane.ENTRY and scope.market=="KR":capacity=64
            return orig_init(inbox,scope,lane,capacity=capacity,term=term)
        orig_wire=wire.OwnedDriverTest.wire_start
        def setup_wire(w,rt,subs,**kwarg):
            rt._workset=replace(rt._workset,observation_candidates=frozenset(NAMES),entry_candidates=frozenset(NAMES))
            return orig_wire(w,rt,[*subs,*(NativeSubscription(s) for s in NAMES[1:])],**kwarg)
        with patch.object(base,"Scope",scope_ctor),patch.object(IsolatedDurableDecisionInbox,"initialize",init),patch.object(wire.OwnedDriverTest,"wire_start",setup_wire):
            h.prepare(self.load)
        self.scope=h.scope;self.assertEqual(ACCOUNT,self.scope.account)
        self.rt=h.rt;self.old=h.w.s;self.old_gate=h.w.gate;self.old_bridge=h.w.bridge;self.old_coordinator=h.w.coordinator
        # Exact original test-only synthetic no-economics prior claim removed
        # before source worker activation (same original held #851 fixture).
        with h.engine.begin() as c:
            self.assertEqual(1,c.execute(self.rt._inbox.events.delete().where(self.rt._inbox.events.c.identity==h.t.claim.identity,
                self.rt._inbox.events.c.state=="CLAIMED")).rowcount)
        self.assertEqual([],self.entry_rows())
        self.registry=IsolatedWSLeaseRegistry(h.engine,fixture_clock=lambda:1_800_000_000.)
        self.assertIsNot(self.registry,h.w.registry);self.assertTrue(self.durable(self.old))
        self.open=self.rt._entry.window.market_open
        self.set_now(self.open+timedelta(minutes=38,seconds=2))
        self.source_start_mono=100.
        self.old_token=self.poll()["verified_token"];self.assertTrue(self.old_token)
        self.old_custody=self.custody()
        self.api=object.__new__(kw.KisAPI);a=self.api
        a.env="practice";a.CANO="00000000";a.ACNT_PRDT_CD="01"
        self.assertEqual(ACCOUNT,get_account_key(env="practice",kis=a));self.assertEqual(ACCOUNT,get_account_key(env="practice"))
        a._safe_attempts=1;a._safe_max_seconds=18.;a._safe_backoff_base=1.2;a._safe_backoff_cap=8.
        a._limiter=SimpleNamespace(wait=lambda *x,**k:None);a._headers=lambda tr:{"tr_id":tr}
        a._rate_limit_safe_enabled=lambda:False;a._wait_for_http_gap=lambda *x,**k:None;a._wait_before_data_request=lambda *x,**k:None
        a.session=SimpleNamespace(request=self.fake_get)
        gate=SimpleNamespace(acquire=lambda **k:0.0,set_global_cooldown=lambda *a,**k:None)
        stack=ExitStack();self.addCleanup(stack.close)
        stack.enter_context(patch.dict(os.environ,{"KIS_DATA_RETRY_MAX":"1","PB1_KIS_RATE_LIMIT_SAFE":"0","STRATEGY_MODE":"",
            "DIAG_KIS_CALLS_ENABLED":"1","FORCE_HTTP":"1","KR_PB1_OBSERVER_ONLY":"0","KR_KIS_NATIVE_HTTP_AUDIT":"1"},clear=False))
        for key,fn in (("get_kis_gate",lambda:gate),("_breaker_check",lambda *a,**k:(False,None)),
            ("_breaker_record_temp_failure",lambda *a,**k:None),("_breaker_record_success",lambda *a,**k:None),
            ("kis_http_allowed",lambda *a,**k:True)):stack.enter_context(patch.object(kw,key,fn))
        stack.enter_context(patch.object(shared,"enabled",lambda *a,**k:False))
        template=h.create_driver(h.evaluate,blocked=False)
        if MODE in ("normal","stop_pending","startup","minute_inflight"):
            self.source=IsolatedOwnedNativeMinuteEntry(runtime=self.rt,read_minutes=self.read_minutes,evaluate_entry=self.evaluate_entry,
                workers=2,interval=5,clock=lambda:self.source_start_mono)
        if MODE=="balance_inflight":
            self.cadence=IsolatedOwnedNativeBalanceCadence(runtime=self.rt,read_balance=self.read_balance,
                interval=5,initial_delay=0,clock=lambda:self.source_start_mono)
        self.driver=IsolatedKRSessionDriver(coordinator=self.old_coordinator,bridge=self.old_bridge,recovery=template._recovery,
            evaluate=h.evaluate,urgent_inputs=template._urgent_inputs,term=1,interval=.05,
            minute_entry=self.source,balance_cadence=self.cadence)
        self.addCleanup(lambda:self.driver.stop(timeout=10));h.driver=self.driver;h.w.driver=self.driver
    def set_now(self,now):
        self.assertGreaterEqual(now,self.h.t.now);self.h.t.now=now;self.h.w.now=now
    def durable(self,s):return self.registry.is_current(s.owner,credential_fingerprint=s.credential_fingerprint)
    def poll(self):
        g=self.h.g;t=g.balance_poll_state
        with self.h.engine.connect() as c:return dict(c.execute(sa.select(t).where(t.c.market=="KR",t.c.account==self.h.account)).mappings().one())
    def custody(self):
        g=self.h.g
        with self.h.engine.connect() as c:return {r["symbol"]:dict(r) for r in c.execute(sa.select(g.custody).where(
            g.custody.c.market=="KR",g.custody.c.account==self.h.account,g.custody.c.symbol.in_(self.h.symbols))).mappings()}
    def entry_rows(self):
        e=self.rt._inbox.events;k0=self.rt._inbox.key(self.scope,Lane.ENTRY)
        with self.h.engine.connect() as c:return [dict(r) for r in c.execute(sa.select(e).where(e.c.lane_key==k0).order_by(e.c.id)).mappings()]
    def roots(self):
        h=self.h
        return tuple(h.count(t) for t in (h.g.actions,h.g.attempts,h.g.reservations,h.buy.reserved,h.g.dispatch_journal,h.g.ack_bindings,h.g.receipts,applications,evidence))
    def row(self,i):
        p=40 if i<30 else 20+i%8
        return dict(stck_bsop_date=self.scope.trading_date.strftime("%Y%m%d"),
            stck_cntg_hour=(self.open+timedelta(minutes=i)).astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"),
            stck_prpr=str(p),cntg_vol=str(100 if i<30 else 180),stck_oprc=str(p),stck_hgpr=str(p+.1),stck_lwpr=str(p-1))
    def fake_get(self,method,url,**kwarg):
        ctx=self.tls.ctx;symbol=ctx["symbol"];idx=ctx["indices"]
        self.assertEqual("GET",method);self.assertTrue(url.endswith("/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice"))
        self.assertEqual("FHKST03010200",kwarg["headers"]["tr_id"])
        self.assertEqual(dict(fid_cond_mrkt_div_code="J",fid_input_iscd=symbol,fid_input_hour_1=ctx["hour"],
            fid_pw_data_incu_yn="Y",fid_etc_cls_code=""),kwarg["params"])
        raw=canonical(dict(rt_cd="0",output2=[self.row(i) for i in idx])).encode()
        began=monotonic()
        if symbol==TARGET and idx[0]==0:
            self.paused.set();self.assertTrue(self.release.wait(15))
        observed=self.h.t.now;ended=monotonic();host=datetime.now(timezone.utc)
        ctx["raw"]=raw;ctx["clock"]=observed;ctx["host"]=host;ctx["before"]=began;ctx["after"]=ended
        return SimpleNamespace(status_code=200,text=raw.decode(),content=raw,headers={},json=lambda:json.loads(raw),raise_for_status=lambda:None)
    def fetch(self,symbol,indices):
        indices=tuple(indices)
        ctx=dict(symbol=symbol,indices=indices,hour=self.h.t.now.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S"))
        self.tls.ctx=ctx;rows=self.api.get_intraday_candles_today(symbol,start_hhmm=ctx["hour"],attempts=1)
        raw=json.loads(ctx["raw"])["output2"]
        self.assertEqual(len(indices),len(rows));self.assertEqual(len(raw),len(rows))
        ids={r["_kis_http_observation_id"] for r in rows};self.assertEqual(1,len(ids));rid=ids.pop();self.assertRegex(rid,"[0-9a-f]{32}")
        self.assertLessEqual(ctx["before"],ctx["after"])
        output=[]
        for i,r,p in zip(indices,raw,rows):
            self.assertEqual((r["stck_bsop_date"],r["stck_cntg_hour"],float(r["stck_prpr"]),float(r["cntg_vol"])),
                (p["date"],p["time"],p["close"],p["volume"]))
            for nk,pk in (("stck_oprc","open"),("stck_hgpr","high"),("stck_lwpr","low")):self.assertEqual(float(r[nk]),p[pk])
            stamp=datetime.strptime(p["date"]+p["time"],"%Y%m%d%H%M%S").replace(tzinfo=ZoneInfo("Asia/Seoul"))
            self.assertEqual(self.open+timedelta(minutes=i),stamp);self.assertLessEqual(stamp+timedelta(minutes=1),ctx["clock"])
            output.append(NativeMinuteRecord(canonical(dict(p,timestamp=stamp.isoformat())),i,ctx["clock"],True))
        with self.lock:self.http.append(dict(symbol=symbol,id=rid,raw_sha=sha256(ctx["raw"]).hexdigest(),
            host_received=ctx["host"].isoformat(),market_observed=ctx["clock"].isoformat(),
            duration_ms=(ctx["after"]-ctx["before"])*1000,local=self.old_gate.is_current(self.old.owner),durable=self.durable(self.old)))
        return tuple(output)
    def read_minutes(self,scope,symbol,after):
        self.assertEqual(self.scope,scope);self.assertIsNone(after)
        if symbol!=TARGET:self.assertTrue(self.peer_release.wait(15))
        else:self.target_enter.set()
        before=(self.old_gate.is_current(self.old.owner),self.durable(self.old))
        try:
            rows=self.fetch(symbol,range(30))+self.fetch(symbol,range(30,38))
            after_owner=(self.old_gate.is_current(self.old.owner),self.durable(self.old))
            with self.lock:self.batches.append(dict(symbol=symbol,before=before,after=after_owner,rows=len(rows)))
            return NativeMinuteBatch(scope,symbol,"KIS_FHKST03010200","fixture-old-source-"+self.old.owner.generation,
                 after,rows,True,True)
        except BaseException as exc:self.errors.append(repr(exc));raise
    def evaluate_entry(self,claim):
        # Observe real held driver callback, never authorize/reserve/order.
        self.callbacks.append(dict(symbol=claim.item.event.symbol,identity=claim.identity,digest=encode(claim.item)[1],
            local=self.old_gate.is_current(self.old.owner),durable=self.durable(self.old),
            owner_term=self.old.owner.term,actual_order=0))
        self.target_seen.set();self.peer_release.set()
    def read_balance(self,scope):
        self.assertEqual(self.scope,scope)
        before=(self.old_gate.is_current(self.old.owner),self.durable(self.old))
        self.paused.set();self.assertTrue(self.release.wait(15))
        rows=tuple(k.CustodyRow(s,10,10) for s in self.h.symbols)
        result=k.balance_fixture.witness(scope,self.h.account,self.h.t.now,rows)
        record=dict(before=before,after=(self.old_gate.is_current(self.old.owner),self.durable(self.old)),
            observed=result.observed_at.isoformat(),rows_sha=result.rows_sha256,rows=len(rows))
        self.balance_reads.append(record);return result
    def healthy_holds(self):
        h=self.h;h.wave=1
        for s in h.symbols:h.push(s,100)
        h.until(lambda:len([r for r in h.results if r[0]==1 and r[3].status=="KR_NATIVE_PROTECTION_NOT_TRIGGERED"])==self.load,seconds=15)
        self.assertEqual([],h.fake.requests)
    def independent_runtime(self):
        h=self.h
        return IsolatedKRSessionRuntime(gateway=h.g,cash_gate=h.buy,protection_window=self.rt._protection.window,
            entry_window=self.rt._entry.window,workset=self.rt._workset,clock=lambda:h.t.now,writer_term=1)
    def independent_owner(self,rt,*,expected):
        h=self.h;reg=IsolatedWSLeaseRegistry(h.engine,fixture_clock=lambda:1_800_000_000.);gate=ScopedWSOwner()
        sock=FixtureNativeSocket();fingerprint=self.old.credential_fingerprint
        subs=tuple(NativeSubscription(s) for s in h.symbols+NAMES)
        co=IsolatedWSReconnectCoordinator(registry=reg,gate=gate,runtime=rt,subscriptions=subs,transport_factory=lambda:sock,
            owner_id="independent-legacy-manager-new",credential_fingerprint=fingerprint,max_subscriptions=len(subs),capacity_per_symbol=4)
        got=co.step(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True,now_mono=0.)
        self.assertEqual(expected,got)
        if got=="OWNER_ACTIVE":
            self.assertEqual((False,0),(sock.opened,sock.open_calls));return None
        self.assertEqual(2,co.supervisor.owner.term);self.assertEqual((True,1),(sock.opened,sock.open_calls))
        self.assertTrue(self.durable(co.supervisor))
        for i,sub in enumerate(subs):
            key=co.supervisor.send_step(now_mono=float(i));self.assertEqual(sub.key("KR"),key)
            sock.incoming.append(wire.wire.ack(key))
            self.assertEqual("ACK",co.bridge.receive_step(received_at=h.t.now,now_mono=i+.1).ingress_status)
        self.addCleanup(co.supervisor.stop)
        return SimpleNamespace(co=co,bridge=co.bridge,s=co.supervisor,gate=gate,socket=sock,t=len(subs)+1)
    def close_and_retire_old(self):
        # Existing older management API: actual separate physical fixture
        # closure succeeds; exact independent registry retirement. Old
        # supervisor local stop/quarantine/join was NOT invoked.
        self.assertTrue(self.durable(self.old))
        self.assertTrue(self.old.transport.close());self.assertTrue(self.old.transport.closed)
        self.assertTrue(self.registry.retire(self.old.owner,verified_disconnect=True,credential_fingerprint=self.old.credential_fingerprint))
        self.assertFalse(self.durable(self.old));self.assertTrue(self.old._running)
        self.assertTrue(self.old_gate.is_current(self.old.owner))
        self.assertEqual("NO_FRAME",self.old.receive_step(received_at=self.h.t.now,now_mono=self.h.w.t+.1).status)
        self.new_rt=self.independent_runtime();self.newer=self.independent_owner(self.new_rt,expected="RECONNECTED")
        self.assertFalse(self.durable(self.old));self.assertTrue(self.durable(self.newer.s))
        self.assertTrue(self.old_gate.is_current(self.old.owner));self.assertTrue(self.newer.gate.is_current(self.newer.s.owner))
    def new_quote_claim(self,s,*,manual_claim=True):
        h=self.h;w=self.newer;w.socket.incoming.append(k.packet(self.scope,s,h.t.now-timedelta(seconds=1),94));w.t+=.1
        self.assertEqual(1,w.bridge.receive_step(received_at=h.t.now,now_mono=w.t).queued)
        self.assertEqual("QUEUED",w.bridge.dispatch_one(s))
        if manual_claim:
            c=w.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim;self.assertIsNotNone(c);return c
    def new_healthy_sell(self,s):
        h=self.h;rt=self.new_rt
        fresh=k.balance_fixture.witness(self.scope,h.account,h.t.now,tuple(k.CustodyRow(sym,10,10) for sym in h.symbols))
        rr=rt.refresh_pb1_balance_source(read_balance=lambda scope:fresh)
        self.assertEqual("BALANCE_SOURCE_VERIFIED",rr.source_status);self.assertNotEqual(self.old_token,rr.source_token)
        self.assertEqual(set(h.symbols),set(dict(rr.snapshots)))
        claim=self.new_quote_claim(s);attempt="new-owner-protect-"+s
        args=h.witnesses[s]|dict(native_mark=94.,native_tick_id="independent-new-owner-round",attempt_id=attempt,
            client_order_key="client-"+attempt,custody_snapshot_id=dict(rr.snapshots)[s])
        start=monotonic();out=rt.reserve_pb1_protection(claim,**args)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10),(out.status,out.qty))
        permit=rt.arm_sell(identity=out.identity,symbol=s,attempt_id=attempt,writer_term=1,
            custody_snapshot_id=dict(rr.snapshots)[s],verified_fresh_quote=True);self.assertIsNotNone(permit)
        fake=FakeTransport("lost_ack");self.assertEqual("FAKE_ACK_LOST",rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
        boundary_ms=(monotonic()-start)*1000;self.assertEqual([attempt],fake.requests)
        from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
        with h.engine.connect() as c:
            j=c.execute(sa.select(h.g.dispatch_journal).where(h.g.dispatch_journal.c.attempt_id==attempt)).mappings().one()
        broker="0000000631";client="client-"+attempt
        self.assertEqual("ACK_BOUND_NO_DISPATCH",rt.receipts.bind_sell_ack(identity=out.identity,symbol=s,attempt_id=attempt,client_key=client,
            receipt=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],h.t.now+timedelta(milliseconds=500),{"rt_cd":"0","output":{"ODNO":broker}})))
        for qty,amount in ((4,376),(10,940)):
            b=h.native_book(s,broker,10,qty,amount,94,submit_time=datetime.fromisoformat(j["kr_native_intent"]["submitted_at"]))
            d=rt.receipts.receive_sell(identity=out.identity,symbol=s,attempt_id=attempt,client_key=client,broker_order_no=broker,book=b)
            self.assertEqual("APPLIED",rt.receipts.drain_sell(d));self.assertEqual("APPLIED",rt.receipts.drain_sell(d))
        with h.engine.connect() as c:
            self.assertEqual([("SELL",10,Decimal(940))],c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all())
            self.assertEqual(0,c.execute(sa.select(h.g.custody.c.holding).where(h.g.custody.c.market=="KR",h.g.custody.c.account==h.account,h.g.custody.c.symbol==s)).scalar_one())
        self.assertEqual(2,h.count(evidence));return boundary_ms
    def test_actual_old_owner_source_boundaries(self):
        h=self.h;self.assertEqual((0,)*9,self.roots());new_sibling=h.symbols[0];stale_advisory=None
        if MODE=="startup":
            self.close_and_retire_old()
        if MODE=="stale_protection_claim":
            self.close_and_retire_old()
            # Exact old bridge lower API (not a running old driver) attempts
            # new owner's first durable native advisory before actual new claim.
            self.new_quote_claim(new_sibling,manual_claim=False)
            stale_advisory=self.old_bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status
            self.assertEqual("STALE_NATIVE_CLAIM_RETIRED",stale_advisory)
            self.assertEqual((0,)*9,self.roots())
            e=self.rt._inbox.events
            with h.engine.connect() as c:
                row=c.execute(sa.select(e).where(e.c.symbol==new_sibling,e.c.state=="DONE")).mappings().one()
                self.assertEqual("DONE",row["state"])
            self.assertFalse(self.old.stop());self.assertTrue(self.durable(self.newer.s));new_sibling=h.symbols[1]
        else:
            self.assertTrue(self.driver.start());self.assertTrue(self.paused.wait(15))
            if MODE!="startup":self.healthy_holds()
            if MODE=="stop_pending":
                stopped=self.driver.stop(timeout=.05);self.assertEqual("STOP_PENDING",stopped.status)
                self.assertTrue(any(name.startswith("minute:") for name in stopped.pending))
                self.assertTrue(self.durable(self.old))
                self.assertIsNone(self.independent_owner(self.independent_runtime(),expected="OWNER_ACTIVE"))
            elif MODE in ("minute_inflight","balance_inflight"):
                self.close_and_retire_old()
            self.release.set()
            if MODE=="stop_pending":
                self.peer_release.set()
                self.h.until(lambda:not any(s["active"] for s in self.source.health().values()),seconds=15)
                self.assertEqual([],self.entry_rows());self.assertEqual([],self.callbacks)
                self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
            elif MODE=="balance_inflight":
                self.h.until(lambda:self.cadence.health()["status"]=="BALANCE_SOURCE_VERIFIED",seconds=15)
                self.assertEqual(1,len(self.balance_reads));p=self.poll()
                self.assertNotEqual(self.old_token,p["verified_token"]);self.assertEqual(0,p["failures"])
                self.assertEqual((True,False),self.balance_reads[0]["after"])
                self.assertEqual(account_source_digest(self.scope,1,p["verified_token"],self.balance_reads[0]["observed"],self.balance_reads[0]["rows_sha"]),p["verified_source_digest"])
                after=self.custody()
                for s in h.symbols:
                    self.assertEqual((self.old_custody[s]["revision"]+1,10,10,False,p["verified_token"]),
                        (after[s]["revision"],after[s]["holding"],after[s]["orderable"],after[s]["uncertain"],after[s]["account_source_proof"]["source_token"]))
                self.assertTrue(all(self.cadence.snapshot_hint(s) for s in h.symbols));self.assertEqual([],self.entry_rows())
                self.assertEqual("STOP_UNPROVEN",self.driver.stop(timeout=10).status)
            else:
                self.assertTrue(self.target_seen.wait(15));self.h.until(lambda:all(s["offered"]==1 and not s["active"] for s in self.source.health().values()),seconds=20)
                rows=self.entry_rows();self.assertEqual(8,len(rows));self.assertEqual(1,len(self.callbacks))
                self.assertEqual((TARGET,"CLAIMED"),(rows[0]["symbol"],rows[0]["state"]))
                self.assertEqual(7,sum(r["state"]=="PENDING" for r in rows))
                self.assertEqual(MODE=="normal",self.callbacks[0]["durable"]);self.assertTrue(self.callbacks[0]["local"])
                self.assertEqual("STOPPED" if MODE=="normal" else "STOP_UNPROVEN",self.driver.stop(timeout=10).status)
            self.assertEqual((0,)*9,self.roots())
        self.assertEqual([],self.errors)
        if self.newer is None:
            self.assertFalse(self.durable(self.old));self.new_rt=self.independent_runtime()
            self.newer=self.independent_owner(self.new_rt,expected="RECONNECTED")
        self.assertTrue(self.durable(self.newer.s));self.assertFalse(self.durable(self.old))
        self.assertFalse(self.old_gate.is_current(self.old.owner))
        now_rows=self.entry_rows();before_source=self.poll()["verified_token"]
        self.set_now(h.t.now+timedelta(seconds=1))
        sibling_ms=self.new_healthy_sell(new_sibling)
        self.assertEqual(now_rows,self.entry_rows());self.assertTrue(self.durable(self.newer.s))
        self.assertTrue(self.newer.s.stop());self.assertFalse(self.durable(self.newer.s))
        self.assertEqual([],h.fake.requests)
        with self.lock:
            self.assertEqual(len(self.http),len({x["id"] for x in self.http}))
        print("KR_OWNER_SOURCE_BASELINE "+canonical(dict(case=MODE,holds=self.load,candidates=len(NAMES),
            old_local_and_durable_callbacks=self.callbacks,source_batches=self.batches,actual_fake_native_http=self.http,
            old_balance_reads=self.balance_reads,old_balance_token_changed=before_source!=self.old_token,
            old_stop=self.driver._state,old_physical_closed=self.old.transport.closed,new_owner_term=2,
            stale_new_advisory_retired=stale_advisory,original_entry_states=[r["state"] for r in now_rows],
            target_order=0,healthy_new_sell_fake=1,healthy_new_sell_gross=940,healthy_new_reserve_to_fake_ms=sibling_ms,
            source_auth=False,actual_orders=0,production=False)))
