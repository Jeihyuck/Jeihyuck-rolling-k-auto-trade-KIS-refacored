"""Isolated actual #851 source worker, coherent full native request overlaps."""
from dataclasses import replace
from datetime import datetime,timedelta
from decimal import Decimal
from pathlib import Path
from threading import Event,Lock
from time import monotonic,sleep
from unittest.mock import patch
import json,os
import sqlalchemy as sa
import test_owned_native_minute_entry as f
import test_reservation_gateway as base
import test_owned_us_session_driver as wire
from trader.compact_core_v4.decision_events import Scope,Lane
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.decision_payload import encode
from trader.compact_core_v4.native_minute_overlap_diagnostic import _FixtureCaptureCatalog
from trader.settlement.schema import applications,evidence

ACCOUNT="practice:00000000:01";NAMES=tuple(f"00593{i}" for i in range(8))
TARGET=NAMES[0]
MODE=os.environ["KR_OVERLAP_MODE"]
FIXED=MODE=="fixed"
class ActualOverlap(f.OwnedNativeMinuteCandidate):
    def setUp(self):
        super().setUp()
        self.phase="initial";self.stepclock=0;self.reads=[];self.read_lock=Lock();self.native_deltas=[]
        self.enter_overlap=Event();self.release_overlap=Event()
        self.addCleanup(self.release_overlap.set)
        # Fresh isolated numerical local account BEFORE any writer/position/claim
        # creation, matching actual synthetic DA configured account. No relabel
        # of the original fixture's old scope or existing economics.
        orig_scope=base.Scope
        def scope_ctor(market,account,day,epoch):
            self.assertEqual(("KR","practice:fake:01",datetime(2026,12,24).date(),"epoch"),(market,account,day,epoch))
            return orig_scope(market,ACCOUNT,day,epoch)
        orig_init=IsolatedDurableDecisionInbox.initialize
        def init(inbox,scope,lane,*,capacity,term):
            if lane is Lane.ENTRY and scope.market=="KR":capacity=64
            return orig_init(inbox,scope,lane,capacity=capacity,term=term)
        orig_wire=wire.OwnedDriverTest.wire_start
        def setup_wire(w,rt,subs,**kw):
            rt._workset=replace(rt._workset,observation_candidates=frozenset(NAMES),entry_candidates=frozenset(NAMES))
            return orig_wire(w,rt,[*subs,*(NativeSubscription(s) for s in NAMES[1:])],**kw)
        self.raw=Path(os.environ["KR_OVERLAP_CAPTURE"]).read_text()
        self.capture=json.loads(self.raw)
        source_cls=self.Source
        def fresh_source(**kwargs):
            source=source_cls(**kwargs)
            self.catalog=_FixtureCaptureCatalog(self.raw,kwargs["runtime"]._scope)
            if FIXED:source._enable_overlap_fixture(self.catalog)
            return source
        self.Source=fresh_source
        original_evaluate=f.kr.OwnedKRDriver.evaluate
        def checked_evaluate(h,claim):
            event=claim.item.event;delta=(event.observed_at-event.source_at).total_seconds()
            self.native_deltas.append(delta)
            try:return original_evaluate(h,claim)
            except BaseException as exc:
                print("KR_OVERLAP_NATIVE_CALLBACK_ERROR "+json.dumps(dict(symbol=event.symbol,delta=delta,error=type(exc).__name__,message=str(exc)[:200]),sort_keys=True),flush=True)
                raise
        try:
            with patch.object(base,"Scope",scope_ctor),patch.object(IsolatedDurableDecisionInbox,"initialize",init),patch.object(wire.OwnedDriverTest,"wire_start",setup_wire),patch.object(f.kr.OwnedKRDriver,"evaluate",checked_evaluate):
                self.setup_market("KR")
        finally:self.Source=source_cls
        self.assertEqual(ACCOUNT,self.scope.account)
        self.assertEqual(frozenset(NAMES),self.rt._workset.entry_candidates)
        self.assertEqual(self.catalog.symbols,frozenset(NAMES))
        self.original_by_symbol={s:self.catalog.records(s,"initial-a",self.Record)+self.catalog.records(s,"initial-b",self.Record) for s in NAMES}
        self.original=self.original_by_symbol[TARGET]
        self.set_time("initial",0)
    def evaluate_entry(self,claim):
        # No new BUY policy/order authority or forced retirement. Keep the
        # original actual first durable CLAIMED source advisory unresolved.
        self.callback_calls.append(claim)
        self.assertIn(claim.item.event.symbol,NAMES)
    def batch_for(self,symbol,after,rows,**updates):
        return self.Batch(**(dict(scope=self.scope,symbol=symbol,source_id=self.catalog._source,
            generation=self.catalog._generation,after_start=after,rows=tuple(rows),original_pages_complete=True,verified_native_scope=True)|updates))
    def read(self,scope,symbol,after):
        self.assertEqual(scope,self.scope);self.assertIn(symbol,NAMES)
        phase=self.phase
        with self.read_lock:self.reads.append((phase,symbol,after))
        if phase=="initial":rows=self.original_by_symbol[symbol]
        elif phase=="original-replay":rows=self.original_by_symbol[symbol][-1:]
        elif phase=="evicted-replay":rows=self.original_by_symbol[symbol][30:31]
        else:rows=self.catalog.records(symbol,"overlap" if phase=="overlap-replay" else phase,self.Record)
        if phase=="correction" and symbol==TARGET:
            # Actual full captured page has known old minute30 correction;
            # an omitted member cannot erase that independently known evidence.
            rows=tuple(r for r in rows if json.loads(r.raw_json)["time"]!="093000")
        if phase=="overlap" and symbol==TARGET:
            self.enter_overlap.set()
            self.assertTrue(self.release_overlap.wait(20))
        return self.batch_for(symbol,after,rows)
    def set_time(self,phase,clock):
        label={"initial":"initial-b","original-replay":"overlap","overlap-replay":"overlap","evicted-replay":"evicted"}.get(phase,phase)
        now=max(datetime.fromisoformat(self.capture["captures"][s][label]["original_observed_at"]) for s in NAMES)
        if phase=="overlap-replay":now=max(now,self.h.t.now)
        self.assertGreaterEqual(now,self.h.t.now)
        self.h.t.now=now;self.h.w.now=now;self.phase=phase;self.clock[0]=clock
    def lane_rows(self):
        table=self.rt._inbox.events
        with self.rt._gateway.engine.connect() as db:
            return tuple(db.execute(sa.select(table).where(table.c.lane_key==self.rt._inbox.key(self.scope,Lane.ENTRY)).order_by(table.c.id)).mappings())
    def health(self):return self.source.health()
    def state(self,s):
        st=self.source._states[s]
        return (st.window.snapshot(),st.last,tuple(st.pending),dict(st.validated),self.source._overlap_fixture_health(s))
    def advance(self,phase,expected_calls,names=NAMES):
        self.stepclock+=6;self.set_time(phase,self.stepclock)
        self.until(lambda:all(self.health()[s]["calls"]==expected_calls and not self.health()[s]["active"] for s in names),seconds=20)
    def original_prior(self,rows):
        for r in rows:self.assertTrue(self.source._valid_entry(r["symbol"],r["identity"],r["digest"]))
    def restart_probe(self,initial):
        # Original exact #851 reconstruction is separately unchanged and
        # read-only: create private new source, no owner/flush/callback.
        def fresh():
            return self.Source(runtime=self.rt,read_minutes=self.read,evaluate_entry=self.evaluate_entry,clock=lambda:self.clock[0],interval=5)
        base_source=fresh();st=base_source._states[TARGET];batch=self.batch_for(TARGET,None,self.original_by_symbol[TARGET])
        status,bars=base_source._make_bars(st,TARGET,batch,self.h.t.now)
        self.assertEqual("NATIVE_MINUTE_VALIDATED",status)
        self.assertEqual("MINUTE_WINDOW_UPDATED",base_source._apply(st,TARGET,batch,bars))
        row=next(r for r in initial if r["symbol"]==TARGET)
        self.assertTrue(base_source._valid_entry(TARGET,row["identity"],row["digest"]))
        if FIXED:
            replacement=fresh();replacement._enable_overlap_fixture(self.catalog)
            st=replacement._states[TARGET]
            status,stage=replacement._make_bars(st,TARGET,batch,self.h.t.now)
            self.assertEqual("NATIVE_MINUTE_VALIDATED",status)
            self.assertEqual(("MINUTE_REBUILD_REQUIRED",None,True),replacement._stage_overlap(st,TARGET,batch,stage))
            self.assertIsNone(st.window);self.assertEqual((),st.overlap_index)
            self.assertFalse(replacement._valid_entry(TARGET,row["identity"],row["digest"]))
            # A new actual source observation cannot be passed as old history
            # and its selected subset cannot fabricate original full membership.
            new=self.catalog.records(TARGET,"overlap",self.Record)[-1]
            bad=self.batch_for(TARGET,None,self.original_by_symbol[TARGET][:-1]+(new,))
            status,stage=replacement._make_bars(st,TARGET,bad,datetime.fromisoformat(self.capture["captures"][TARGET]["overlap"]["original_observed_at"]))
            self.assertEqual("MINUTE_SOURCE_UNVERIFIED",status)
            self.assertIsNone(stage)
        self.assertEqual(initial,self.lane_rows())
    def sibling(self):
        h=self.h;h.wave=1
        # Independent current runtime fixture clock only, before NEW wire
        # protective quotes. Native wire HHMMSS has whole-second precision;
        # leave every original minute capture timestamp/record untouched.
        before=h.t.now;h.t.now=before+timedelta(microseconds=(-before.microsecond)%1_000_000);h.w.now=h.t.now
        self.assertEqual(0,h.t.now.microsecond);self.assertLess(h.t.now-before,timedelta(seconds=1))
        for s in h.symbols:h.push(s,100)
        self.until(lambda:len([r for r in h.results if r[0]==1 and r[3].status=="KR_NATIVE_PROTECTION_NOT_TRIGGERED"])==self.load,seconds=20)
        h.wave=2;s=h.symbols[0];start=monotonic();h.push(s,94)
        self.until(lambda:len(h.fake.requests)==1 and any(r[0]==2 and r[1]==s and r[3].qty==10 for r in h.results),seconds=20)
        boundary=(monotonic()-start)*1000
        selected=next(r[3] for r in h.results if r[0]==2 and r[1]==s and r[3].qty==10)
        seller=h.ack(selected.identity,s,selected.attempt_id,"0000000411")
        digests=[]
        for qty,amount in ((4,376),(10,940)):
            book=h.native_book(s,"0000000411",10,qty,amount,94)
            d=self.rt.receipts.receive_sell(identity=selected.identity,symbol=s,attempt_id=selected.attempt_id,
                client_key=seller,broker_order_no="0000000411",book=book)
            digests.append(d)
            def settled():
                with h.engine.connect() as db:
                    return db.execute(sa.select(h.g.reservations.c.filled).where(h.g.reservations.c.attempt_id==selected.attempt_id)).scalar_one()==qty
            self.until(settled,seconds=15)
        self.assertEqual(2,len(set(digests)))
        self.assertEqual([1.0]*(self.load+1),self.native_deltas)
        self.assertEqual([],h.buy_fake.requests);self.assertEqual(0,h.count(h.buy.reserved))
        with h.engine.connect() as db:
            self.assertEqual([("SELL",10,Decimal(940))],db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all())
            self.assertEqual(0,db.execute(sa.select(h.g.custody.c.holding).where(h.g.custody.c.market=="KR",h.g.custody.c.symbol==s)).scalar_one())
            self.assertTrue(db.execute(sa.select(h.buy.cash.c.uncertain).where(h.buy.cash.c.market=="KR")).scalar_one())
        return boundary,digests
    def check_diagnostics(self):
        st=self.source._states[TARGET];before=self.state(TARGET);prior=self.lane_rows()
        page=self.catalog.records(TARGET,"correction",self.Record)
        now=datetime.fromisoformat(self.capture["captures"][TARGET]["correction"]["original_observed_at"])
        after=st.last.start
        mutated=json.loads(page[0].raw_json);mutated["price"]=1
        bads=[(replace(page[0],raw_json=json.dumps(mutated,sort_keys=True,separators=(",",":"))),),
              (replace(page[0],sequence=page[0].sequence+1),),
              (replace(page[0],original_observed_at=page[0].original_observed_at+timedelta(milliseconds=1)),),
              page+page[:1]]
        for rows in bads:
            status,stage=self.source._make_bars(st,TARGET,self.batch_for(TARGET,after,rows),now+timedelta(seconds=1))
            self.assertEqual("MINUTE_SOURCE_UNVERIFIED",status);self.assertIsNone(stage)
        # Actual coherent newer page incomplete (no caller-selected subset).
        peer=NAMES[1];ps=self.source._states[peer];p=self.catalog.records(peer,"correction",self.Record)
        status,stage=self.source._make_bars(ps,peer,self.batch_for(peer,ps.last.start,p[:-1]),now+timedelta(seconds=1))
        self.assertEqual("MINUTE_SOURCE_UNVERIFIED",status);self.assertIsNone(stage)
        for updates in (dict(scope=replace(self.scope,epoch="foreign")),dict(generation="foreign-generation"),dict(original_pages_complete=False)):
            status,stage=self.source._make_bars(st,TARGET,self.batch_for(TARGET,after,page,**updates),now)
            self.assertEqual("MINUTE_REBUILD_REQUIRED" if "generation" in updates else "MINUTE_SOURCE_UNVERIFIED",status);self.assertIsNone(stage)
        # Actual correction at evicted minute30 after several coherent rows:
        # no partial batch state mutation even if prior page members were valid.
        status,stage=self.source._make_bars(st,TARGET,self.batch_for(TARGET,after,page),now)
        self.assertEqual("MINUTE_REBUILD_REQUIRED",status);self.assertIsNone(stage)
        hidden=tuple(r for r in page if json.loads(r.raw_json)["time"]!="093000")
        self.assertEqual(29,len(hidden))
        self.assertEqual(("MINUTE_REBUILD_REQUIRED",None),self.source._make_bars(st,TARGET,self.batch_for(TARGET,after,hidden),now))
        self.assertEqual(before,self.state(TARGET));self.assertEqual(prior,self.lane_rows())
        # Explicit cap original-source batch too large, fresh source with old
        # actual history records repeated cannot silently pass bounded startup.
        fresh=self.Source(runtime=self.rt,read_minutes=self.read,evaluate_entry=self.evaluate_entry,clock=lambda:self.clock[0],interval=5)
        fresh._enable_overlap_fixture(self.catalog)
        batch=self.batch_for(TARGET,None,(self.original_by_symbol[TARGET][0],)*391)
        self.assertEqual(("MINUTE_SOURCE_UNVERIFIED",None),fresh._make_bars(fresh._states[TARGET],TARGET,batch,now))
    def test_actual_overlap(self):
        self.assertIn(MODE,("old","fixed"))
        start=monotonic();timings={};self.assertTrue(self.driver.start())
        self.until(lambda:all(self.health()[s]["completed_count"]==38 and self.health()[s]["offered"]==1 and not self.health()[s]["active"] for s in NAMES),seconds=25)
        self.until(lambda:len(self.callback_calls)==1)
        initial=self.lane_rows();self.assertEqual(8,len(initial))
        self.assertCountEqual(["CLAIMED"]+["PENDING"]*7,[r["state"] for r in initial])
        self.original_prior(initial)
        timings["initial_ms"]=(monotonic()-start)*1000
        self.restart_probe(initial)
        phase_start=monotonic();self.advance("original-replay",2)
        timings["exact_replay_ms"]=(monotonic()-phase_start)*1000
        self.assertTrue(all(self.health()[s]["status"]=="MINUTE_NO_NEW_COMPLETION" for s in NAMES))
        self.assertEqual(initial,self.lane_rows())
        phase_start=monotonic();self.stepclock+=6;self.set_time("overlap",self.stepclock)
        self.assertTrue(self.enter_overlap.wait(15))
        try:
            boundary,digests=self.sibling()
            self.assertTrue(self.health()[TARGET]["active"])
        finally:self.release_overlap.set()
        self.until(lambda:all(self.health()[s]["calls"]==3 and not self.health()[s]["active"] for s in NAMES),seconds=20)
        timings["overlap_with_actual_sibling_ms"]=(monotonic()-phase_start)*1000
        self.assertEqual(initial,self.lane_rows())
        self.assertEqual(1,len(self.callback_calls))
        if not FIXED:
            self.assertTrue(all(self.health()[s]["status"]=="MINUTE_REBUILD_REQUIRED" and self.health()[s]["rebuild_required"] for s in NAMES))
            self.assertTrue(all(not self.source._valid_entry(r["symbol"],r["identity"],r["digest"]) for r in initial))
            for phase in ("next","evicted","correction","later","stop"):
                self.stepclock+=6;self.set_time(phase,self.stepclock);sleep(.15)
                self.assertTrue(all(self.health()[s]["calls"]==3 for s in NAMES))
            self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
            self.assertEqual(initial,self.lane_rows())
            print("KR_COHERENT_OVERLAP_RESULT "+json.dumps(dict(arm=MODE,holds=self.load,active_candidates=8,initial_rows=8,
                exact_replay=True,overlap_blocked=8,forward_progress=0,final_rows=8,sibling_ms=boundary,fake_sell=1,
                native_sell_qty=10,native_sell_gross=940,source_auth=False,target_orders=0,phase_ms=timings,whole_ms=(monotonic()-start)*1000,native_exact_one_second=len(self.native_deltas)),sort_keys=True))
        else:
            self.assertTrue(all(self.health()[s]["status"]=="MINUTE_NO_NEW_COMPLETION" and not self.health()[s]["rebuild_required"] for s in NAMES))
            self.original_prior(initial)
            for s in NAMES:
                state=self.source._overlap_fixture_health(s)
                self.assertEqual((38,30,1),(len(state["index"]),state["coherent"],state["exact"]))
                self.assertEqual(self.original_by_symbol[s][-1].original_observed_at,self.source._states[s].last.event.observed_at)
            before={s:self.state(s) for s in NAMES};self.advance("overlap-replay",4)
            for s in NAMES:
                after=self.state(s);self.assertEqual(before[s][:4],after[:4])
                self.assertEqual(before[s][4]["high"],after[4]["high"])
                self.assertEqual(before[s][4]["index"],after[4]["index"])
                self.assertEqual(31,after[4]["exact"])
            self.assertEqual(initial,self.lane_rows())
            forward_start=monotonic();self.advance("next",5);self.assertTrue(all(self.health()[s]["completed_count"]==39 for s in NAMES))
            self.advance("evicted",6);self.assertTrue(all(self.health()[s]["completed_count"]==40 for s in NAMES))
            for s in NAMES:
                st=self.source._states[s];w=st.window.snapshot()
                old_start=st.window._open+timedelta(minutes=30)
                self.assertNotIn(old_start,{b.start for b in (*w.opening_bars,*w.recent_bars)})
                self.assertIn(old_start,dict(st.overlap_index));self.assertEqual(40,len(st.overlap_index))
            self.assertEqual(24,len(self.lane_rows()))
            before={s:self.state(s) for s in NAMES}
            self.advance("evicted-replay",7)
            for s in NAMES:
                after=self.state(s);self.assertEqual(before[s][:4],after[:4])
                self.assertEqual(before[s][4]["high"],after[4]["high"])
                self.assertEqual(before[s][4]["index"],after[4]["index"])
                self.assertEqual(32,after[4]["exact"])
            self.check_diagnostics()
            target_before=self.state(TARGET);prior=self.lane_rows()
            self.advance("correction",8)
            self.assertTrue(self.health()[TARGET]["rebuild_required"])
            self.assertEqual(target_before,self.state(TARGET))
            self.assertTrue(all(self.health()[s]["completed_count"]==41 for s in NAMES[1:]))
            self.assertEqual(31,len(self.lane_rows()))
            self.assertTrue(all(not self.source._valid_entry(r["symbol"],r["identity"],r["digest"]) for r in prior if r["symbol"]==TARGET))
            self.advance("later",9,NAMES[1:]);self.assertEqual(8,self.health()[TARGET]["calls"])
            self.assertEqual(target_before,self.state(TARGET));self.assertEqual(38,len(self.lane_rows()))
            self.assertTrue(all(self.health()[s]["completed_count"]==42 for s in NAMES[1:]))
            timings["forward_sources_only_ms"]=(monotonic()-forward_start)*1000
            self.assertEqual(1,len(self.callback_calls));self.assertEqual([],self.h.buy_fake.requests)
            # Stop while genuine next full native page has been fully staged,
            # before local publication. No partial state or wake for that symbol.
            peer=NAMES[1];prior=self.state(peer);entered=Event();release=Event();self.addCleanup(release.set)
            orig=self.source._stage_overlap
            def pause(st,symbol,batch,stage):
                result=orig(st,symbol,batch,stage)
                if symbol==peer:
                    self.assertEqual("MINUTE_WINDOW_UPDATED",result[0]);entered.set();self.assertTrue(release.wait(20))
                return result
            with patch.object(self.source,"_stage_overlap",side_effect=pause):
                self.stepclock+=6;self.set_time("stop",self.stepclock)
                self.assertTrue(entered.wait(15))
                try:self.assertEqual("STOP_PENDING",self.driver.stop(timeout=.05).status)
                finally:release.set()
                self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
            self.assertEqual(prior,self.state(peer))
            self.assertEqual("MINUTE_OWNER_FENCED",self.health()[peer]["status"])
            self.assertEqual(1,len(self.callback_calls))
            self.assertEqual(1,len(self.h.fake.requests))
            print("KR_COHERENT_OVERLAP_RESULT "+json.dumps(dict(arm=MODE,holds=self.load,active_candidates=8,initial_rows=8,
                exact_replay=True,overlap_blocked=0,coherent_progress=8,evicted_overlap=8,forward_progress=7,
                actual_correction_sticky=True,actual_full_capture_omitted_correction_sticky=True,no_partial_source_update=True,restart_denied=True,
                source_fault_controls=True,stop_stage_no_publish=True,pre_stop_rows=38,sibling_ms=boundary,
                fake_sell=1,native_sell_qty=10,native_sell_gross=940,source_auth=False,target_orders=0,phase_ms=timings,whole_ms=(monotonic()-start)*1000,native_exact_one_second=len(self.native_deltas)),sort_keys=True))
        for d in digests:self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        self.assertEqual(1,self.h.count(applications));self.assertEqual(2,self.h.count(evidence))
        self.assertEqual(1,self.h.count(self.h.g.dispatch_journal));self.assertEqual(0,self.h.count(self.h.buy.reserved))
