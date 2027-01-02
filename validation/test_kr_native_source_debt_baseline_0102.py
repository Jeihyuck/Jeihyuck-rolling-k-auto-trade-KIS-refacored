"""Baseline exact held #851 in-flight callback after actual source correction."""
from dataclasses import replace
from datetime import datetime,timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from threading import Event
from time import monotonic
from unittest.mock import patch
import json,os,re
import sqlalchemy as sa
import test_owned_native_minute_entry as f
import test_reservation_gateway as base
import test_owned_us_session_driver as wire
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.decision_payload import encode
from trader.settlement.schema import applications,evidence

ACCOUNT="practice:00000000:01";NAMES=tuple(f"00593{i}" for i in range(8));TARGET=NAMES[0]
BOUNDARY=os.environ["KR_SOURCE_DEBT_BOUNDARY"]

class ActualSourceDebtBaseline(f.OwnedNativeMinuteCandidate):
    def setUp(self):
        super().setUp()
        self.enter=Event();self.go=Event();self.stage=Event();self.release_stage=Event();self.finished=Event()
        for e in (self.go,self.release_stage,self.enter):self.addCleanup(e.set)
        self.phase="initial";self.buy_result=None;self.permit=None;self.dispatch_result=None;self.entry_error=None
        self.raw=json.loads(Path(os.environ["KR_SOURCE_DEBT_CAPTURE"]).read_text())
        self.assertEqual("EXACT_ORIGINAL_DA_FAKE_KR_SOURCE_DEBT_BASELINE_V1",self.raw["kind"])
        self.assertEqual("CONTINUOUS_SYNTHETIC_KST_ANCHORED_MONOTONIC",self.raw["session_clock"])
        self.assertIs(self.raw["actual_broker_auth"],False);self.assertEqual(0,self.raw["orders"])
        self.assertEqual((17,17),(self.raw["native_gets"],self.raw["distinct_ids"]))
        self.assertEqual(list(NAMES),self.raw["symbols"])
        self.assertEqual((ACCOUNT,"epoch","20261224"),(self.raw["account"],self.raw["epoch"],self.raw["day"]))
        # Fresh numerical synthetic account created before original fixture DB seed.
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
        with patch.object(base,"Scope",scope_ctor),patch.object(IsolatedDurableDecisionInbox,"initialize",init),patch.object(wire.OwnedDriverTest,"wire_start",setup_wire):
            self.setup_market("KR")
        self.assertEqual(ACCOUNT,self.scope.account)
        self.assertEqual(frozenset(NAMES),self.rt._workset.entry_candidates)
        self.source_gen=self.raw["generation"];self.source_id=self.raw["source"]
        captures=self.raw["captures"]
        self.initial={s:self.records(s,"initial-a",0)+self.records(s,"initial-b",30) for s in NAMES}
        self.original=self.initial[TARGET]
        self.corrected=self.records(TARGET,"correction",38)
        self.assertEqual(1,len(self.corrected));self.assertEqual(38,len(self.original))
        a=json.loads(self.original[-1].raw_json);b=json.loads(self.corrected[0].raw_json)
        self.assertEqual(a["timestamp"],b["timestamp"]);self.assertEqual((25.0,24.0),(a["close"],b["close"]))
        self.assertNotEqual(a["_kis_http_observation_id"],b["_kis_http_observation_id"])
        self.interval=(captures[TARGET]["correction"]["actual_monotonic_ns"]-captures[TARGET]["initial-b"]["actual_monotonic_ns"])/1e9
        self.assertGreaterEqual(self.interval,6)
        self.initial_at=max(x[-1].original_observed_at for x in self.initial.values())
        self.correction_at=self.corrected[0].original_observed_at
        self.before_at=self.correction_at.replace(microsecond=0)
        if self.before_at==self.correction_at:self.before_at-=timedelta(seconds=1)
        self.after_at=self.correction_at+timedelta(microseconds=(-self.correction_at.microsecond)%1_000_000)
        self.assertGreater(self.before_at,self.initial_at)
        self.assertTrue(self.before_at<self.correction_at<=self.after_at and (self.after_at-self.before_at).total_seconds()==1)
        self.set_now(self.initial_at)
    def set_now(self,now):
        self.assertGreaterEqual(now,self.h.t.now)
        self.h.t.now=now;self.h.w.now=now
    def records(self,symbol,label,seq):
        cap=self.raw["captures"][symbol][label];self.assertEqual(symbol,cap["code"])
        self.assertEqual("FHKST03010200",cap["tr_id"])
        self.assertEqual("/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice",cap["endpoint"])
        self.assertEqual(sha256(cap["raw_body"].encode()).hexdigest(),cap["raw_sha256"])
        ids={r["_kis_http_observation_id"] for r in cap["canonical_rows"]}
        self.assertEqual({cap["id"]},ids);self.assertRegex(cap["id"],"[0-9a-f]{32}")
        native=json.loads(cap["raw_body"])["output2"]
        self.assertEqual(len(native),len(cap["original_parser_rows"]))
        self.assertEqual(len(native),len(cap["canonical_rows"]))
        rows=[]
        for n,p,c in zip(native,cap["original_parser_rows"],cap["canonical_rows"]):
            self.assertEqual(p,{k:v for k,v in c.items() if k!="timestamp"})
            self.assertEqual((n["stck_bsop_date"],n["stck_cntg_hour"],float(n["stck_prpr"]),float(n["cntg_vol"])),
                (p["date"],p["time"],p["close"],p["volume"]))
            self.assertLessEqual(datetime.fromisoformat(c["timestamp"])+timedelta(minutes=1),datetime.fromisoformat(cap["market_boundary_at"]))
            rows.append(self.Record(json.dumps(c,sort_keys=True,separators=(",",":")),seq+len(rows),datetime.fromisoformat(cap["original_observed_at"]),True))
        return tuple(rows)
    def batch_for(self,symbol,after,rows):
        return self.Batch(self.scope,symbol,self.source_id,self.source_gen,after,tuple(rows),True,True)
    def read(self,scope,symbol,after):
        self.assertEqual(scope,self.scope);self.assertIn(symbol,NAMES)
        if self.phase=="initial":
            # Let the actual target be the first durable ENTRY claim despite
            # two independent minute workers. Other 7 get their genuine source
            # immediately after this original callback entered.
            if symbol!=TARGET:self.assertTrue(self.enter.wait(10))
            return self.batch_for(symbol,after,self.initial[symbol])
        self.assertEqual("correction",self.phase)
        return self.batch_for(symbol,after,self.corrected if symbol==TARGET else self.initial[symbol][-1:])
    def evaluate_entry(self,claim):
        self.callback_calls.append(claim)
        if claim.item.event.symbol!=TARGET:
            # Actual later peer advisory remains unresolved, no forced finish.
            return
        self.target_claim=claim;self.enter.set()
        try:
            self.assertTrue(self.go.wait(20))
            h=self.h
            self.buy_result=self.rt.reserve_verified_entry(claim,**(h.buy_args|{"gate":h.w.gate}))
            self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.buy_result.status)
            if BOUNDARY=="arm":
                self.stage.set();self.assertTrue(self.release_stage.wait(20))
            self.permit=self.rt.arm_buy(**h.buy_arm);self.assertIsNotNone(self.permit)
            if BOUNDARY=="final":
                self.stage.set();self.assertTrue(self.release_stage.wait(20))
            self.dispatch_result=self.rt.dispatch_buy_fake(self.permit,h.buy_fake,
                verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
            self.assertEqual("FAKE_ACK_LOST",self.dispatch_result)
        except BaseException as exc:
            self.entry_error=repr(exc);raise
        finally:self.finished.set()
    def live_entry_rows(self):
        t=self.rt._inbox.events;k=self.rt._inbox.key(self.scope,Lane.ENTRY)
        with self.rt._gateway.engine.connect() as db:
            return tuple(db.execute(sa.select(t).where(t.c.lane_key==k).order_by(t.c.id)).mappings())
    def target_state(self):
        g=self.h.g;b=self.h.buy
        with g.engine.connect() as db:
            r=db.execute(sa.select(b.reserved).where(b.reserved.c.attempt_id=="a")).mappings().one_or_none()
            t=db.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id=="a")).mappings().one_or_none()
            j=db.execute(sa.select(g.dispatch_journal).where(g.dispatch_journal.c.attempt_id=="a")).mappings().one_or_none()
            return dict(reserved=None if r is None else (r["qty"],r["filled_qty"],r["terminal"]),
                attempt=None if t is None else (t["attempt_state"],t["cumulative_filled_qty"]),
                journal=None if j is None else j["status"])
    def fresh_candidate_quote(self):
        h=self.h;self.quote_wall=monotonic();h.push(TARGET,25,bid=24,ask=25,vwap=19)
        def current():
            q=h.w.gate.read(self.scope,TARGET,now=h.t.now,max_source_age=timedelta(seconds=3),
                max_observed_age=timedelta(seconds=3),require_two_sided=True)
            return q if q is not None and q.event.observed_at==h.t.now else None
        self.until(lambda:current() is not None)
        q=current();self.assertIsNotNone(q);self.assertEqual(q.event.observed_at,h.t.now)
        return q
    def healthy_hold(self):
        h=self.h;h.wave=1
        for s in h.symbols:h.push(s,100)
        self.until(lambda:len([r for r in h.results if r[0]==1 and r[3].status=="KR_NATIVE_PROTECTION_NOT_TRIGGERED"])==self.load,seconds=15)
    def hard_sibling(self):
        h=self.h;h.wave=2;s=h.symbols[0];start=monotonic();h.push(s,94)
        self.until(lambda:len(h.fake.requests)==1 and any(r[0]==2 and r[1]==s and r[3].qty==10 for r in h.results),seconds=15)
        boundary=(monotonic()-start)*1000
        selected=next(r[3] for r in h.results if r[0]==2 and r[1]==s and r[3].qty==10)
        return s,selected,boundary
    def settle_sibling(self,s,selected):
        h=self.h;client=h.ack(selected.identity,s,selected.attempt_id,"0000000411");digests=[]
        for qty,amount in ((4,376),(10,940)):
            book=h.native_book(s,"0000000411",10,qty,amount,94)
            d=self.rt.receipts.receive_sell(identity=selected.identity,symbol=s,attempt_id=selected.attempt_id,
                client_key=client,broker_order_no="0000000411",book=book);digests.append(d)
            def settled():
                with h.engine.connect() as db:return db.execute(sa.select(h.g.reservations.c.filled).where(h.g.reservations.c.attempt_id==selected.attempt_id)).scalar_one()==qty
            self.until(settled,seconds=15)
        self.assertEqual(2,len(set(digests)))
        with h.engine.connect() as db:
            self.assertEqual([("SELL",10,Decimal(940))],db.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all())
            self.assertEqual(0,db.execute(sa.select(h.g.custody.c.holding).where(h.g.custody.c.market=="KR",h.g.custody.c.symbol==s)).scalar_one())
            self.assertTrue(db.execute(sa.select(h.buy.cash.c.uncertain).where(h.buy.cash.c.market=="KR")).scalar_one())
        return digests
    def test_source_correction_during_actual_entry_callback(self):
        self.assertIn(BOUNDARY,("reserve","arm","final"))
        self.assertTrue(self.driver.start());self.assertTrue(self.enter.wait(10))
        self.until(lambda:all(self.source.health()[s]["offered"]==1 and not self.source.health()[s]["active"] for s in NAMES),seconds=20)
        claim=self.target_claim;self.assertEqual(TARGET,claim.item.event.symbol)
        self.assertEqual(self.original[-1].original_observed_at,claim.item.event.observed_at)
        self.assertTrue(self.source._valid_entry(TARGET,claim.identity,encode(claim.item)[1]))
        self.assertEqual(8,len(self.live_entry_rows()))
        self.set_now(self.before_at);self.healthy_hold();q=self.fresh_candidate_quote()
        if BOUNDARY!="reserve":
            self.go.set();self.assertTrue(self.stage.wait(15),self.entry_error)
        expected_before={"reserve":dict(reserved=None,attempt=None,journal=None),
            "arm":dict(reserved=(2,0,False),attempt=("CREATED",None),journal=None),
            "final":dict(reserved=(2,0,False),attempt=("UNRESOLVED",None),journal="POSSIBLE_SEND")}[BOUNDARY]
        before=self.target_state()
        # No economic fills at any adverse target boundary, exact phase
        # check (new attempt may retain original cumulative NULL or zero).
        self.assertEqual(expected_before["reserved"],before["reserved"])
        self.assertEqual(expected_before["journal"],before["journal"])
        if expected_before["attempt"] is None:self.assertIsNone(before["attempt"])
        else:self.assertEqual(expected_before["attempt"][0],before["attempt"][0]);self.assertIn(before["attempt"][1],(None,0))
        self.assertEqual([],self.h.buy_fake.requests)
        self.set_now(self.after_at);self.phase="correction";self.clock[0]=6.
        self.until(lambda:self.source.health()[TARGET]["rebuild_required"] and not self.source.health()[TARGET]["active"],seconds=15)
        self.assertEqual("MINUTE_REBUILD_REQUIRED",self.source.health()[TARGET]["status"])
        self.assertFalse(self.source._valid_entry(TARGET,claim.identity,encode(claim.item)[1]))
        self.assertFalse(self.finished.is_set())
        self.assertEqual(before,self.target_state())
        self.until(lambda:all(self.source.health()[s]["calls"]==2 and self.source.health()[s]["status"]=="MINUTE_NO_NEW_COMPLETION" for s in NAMES[1:]))
        if BOUNDARY=="reserve":q=self.fresh_candidate_quote()
        else:
            self.assertLessEqual(self.h.t.now,min(q.event.source_at,q.event.observed_at)+timedelta(seconds=3))
        s,selected,sibling_ms=self.hard_sibling() # actual fake native sibling progresses, no cash-uncertain fill yet
        self.assertFalse(self.finished.is_set())
        self.assertFalse(self.source._valid_entry(TARGET,claim.identity,encode(claim.item)[1]))
        self.go.set();self.release_stage.set()
        self.assertTrue(self.finished.wait(15),self.entry_error);self.assertIsNone(self.entry_error)
        self.assertEqual("FAKE_ACK_LOST",self.dispatch_result)
        quote_wall_age=monotonic()-self.quote_wall
        self.assertLessEqual(quote_wall_age,2.0,"actual callback must stay within original 3s native quote budget including 1s source age")
        self.assertEqual(["a"],self.h.buy_fake.requests)
        target=self.target_state();self.assertEqual((2,0,False),target["reserved"]);self.assertEqual(("UNRESOLVED",None),target["attempt"])
        self.assertEqual("FAKE_ACK_LOST",target["journal"])
        # Adverse old-source fake only, no ACK or fabricated target fill.
        digests=self.settle_sibling(s,selected)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        for d in digests:self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        self.assertEqual(1,self.h.count(applications));self.assertEqual(2,self.h.count(evidence))
        self.assertEqual(2,self.h.count(self.h.g.dispatch_journal));self.assertEqual(1,self.h.count(self.h.buy.reserved))
        self.assertEqual(target,self.target_state())
        print("KR_SOURCE_DEBT_BASELINE "+json.dumps(dict(holds=self.load,boundary=BOUNDARY,active_candidates=8,actual_correction=True,
            actual_source_interval_sec=self.interval,local_source_blocked_before_resume=True,fake_target_buy=1,
            no_target_ack_or_fill=True,target_state_before=before,target_state_after=target,healthy_hold=self.load,
            sibling_fake_sell=1,sibling_gross=940,receipts=2,replay=True,sibling_ms=sibling_ms,
            prior_quote_deadline_unchanged=True,quote_wall_age_ms=quote_wall_age*1000,virtual_worker_cadence=True,source_auth=False),sort_keys=True))
