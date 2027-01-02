"""Validation-only one active owned ENTRY callback waits for exact selected source ticket."""
from contextlib import ExitStack
from dataclasses import replace
from datetime import datetime,timedelta
from decimal import Decimal
from threading import Event
from time import monotonic
from unittest.mock import patch
import os
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.decision_payload import encode
from trader.compact_core_v4.native_minute_continuation_diagnostic import _ActiveReadingContinuation
from trader.compact_core_v4.native_ws_ingress import NativeWSIngress,NativeSubscription
from trader.compact_core_v4.ws_owner import ScopedWSOwner,WSOwner,WSPhase
from trader.settlement.schema import applications,evidence
from test_kr_session_runtime import KRRuntimeBuy
from test_kr_durable_source_debt_0102 import DurableSourceDebt,NAMES,TARGET,canonical

MODE=os.environ["KR_ACTIVE_CONTINUATION_MODE"]
def unique_make_ws(self):
    # Exact original native fixture, except only fresh PB1 newA binding is
    # moved to target BEFORE source/runtime activation. Other synthetic aliases
    # remain original A, not deleted or reinterpreted as target owner history.
    from tests.compact_core_v4.test_native_ws_ingress import ack
    from tests.compact_core_v4.test_kr_ws_volume import DailyFixture
    self.make(symbol="005930")
    with self.engine.begin() as c:
        self.assertCountEqual([("PB1","life1"),("KR_INFINITE","life2"),("TQQQ_INFINITE","life4"),("PB1","newA")],
            c.execute(sa.select(self.g.binding.c.owner,self.g.binding.c.lifecycle).where(self.g.binding.c.market=="KR",
                self.g.binding.c.account==self.account,self.g.binding.c.symbol=="A")).all())
        self.assertEqual(0,c.execute(sa.select(sa.func.count()).select_from(self.g.actions)).scalar_one())
        self.assertEqual(1,c.execute(self.g.custody.update().where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="A").values(symbol="005930")).rowcount)
        self.assertEqual(1,c.execute(self.g.binding.update().where(self.g.binding.c.market=="KR",self.g.binding.c.account==self.account,
            self.g.binding.c.epoch==self.scope.epoch,self.g.binding.c.owner=="PB1",self.g.binding.c.lifecycle=="newA",
            self.g.binding.c.symbol=="A").values(symbol="005930")).rowcount)
        self.assertCountEqual([("PB1","life1"),("KR_INFINITE","life2"),("TQQQ_INFINITE","life4")],
            c.execute(sa.select(self.g.binding.c.owner,self.g.binding.c.lifecycle).where(self.g.binding.c.market=="KR",
                self.g.binding.c.account==self.account,self.g.binding.c.symbol=="A")).all())
        self.assertEqual([("PB1","newA")],c.execute(sa.select(self.g.binding.c.owner,self.g.binding.c.lifecycle).where(
            self.g.binding.c.market=="KR",self.g.binding.c.account==self.account,self.g.binding.c.symbol=="005930")).all())
    self.ws_gate=ScopedWSOwner()
    self.ws_owner=WSOwner(self.scope,"fixture","ws1",1)
    self.assertTrue(self.ws_gate.acquire(self.ws_owner,phase=WSPhase.TRADE_AM,
              subscriber_enabled=True,native_network_allowed=True,verified_owner=True))
    self.ws_ingress=NativeWSIngress(self.ws_gate,self.ws_owner,[NativeSubscription("005930")])
    self.ws_ingress.record_sent(self.ws_owner,"H0STCNT0","005930")
    self.ws_ingress.ingest(self.ws_owner,ack("H0STCNT0","005930"),received_at=self.now)
    self.daily=DailyFixture([dict(date=self.scope.trading_date-timedelta(days=i),volume=10000+i) for i in range(1,51)])
    self.ws_trade()

class ActiveReadingObservation(DurableSourceDebt):
    def setUp(self):
        with patch.object(KRRuntimeBuy,"make_ws",unique_make_ws):super().setUp()
        self.cont=_ActiveReadingContinuation(self.debt);self.veto=Event();self.first=None;self.second=None
        self.ready=False;self.wait_ms=None;self.notice_cutoff=None;self.entry_calls=0
        self.orphan=None;self.journal_orphan=None;self.initial_claim=None
    def read(self,scope,symbol,after):
        if self.phase=="paused" and symbol==TARGET and MODE=="correction":
            ticket=self.debt.ticket(symbol);self.assertIsNotNone(ticket);self.actual_tickets[symbol]=ticket
            rows=self.fetch(symbol,[37],ticket,corrected=True)
            return self.Batch(self.scope,symbol,self.catalog._source,self.catalog._generation,after,rows,True,True)
        return super().read(scope,symbol,after)
    def evaluate_entry(self,claim):
        self.callback_calls.append(claim)
        if claim.item.event.symbol!=TARGET:return
        self.entry_calls+=1;self.target_claim=claim;self.enter.set()
        try:
            self.assertTrue(self.go.wait(15));h=self.h
            with self.cont.invocation(self.driver,claim) as slot:
                self.first=self.rt.reserve_verified_entry(claim,**(h.buy_args|{"gate":h.w.gate}))
                self.assertEqual("KR_NATIVE_SOURCE_DEBT_UNPROVEN",self.first.status)
                self.assertIsNotNone(slot.notice);self.assertIs(slot.notice.claim,claim)
                self.notice_cutoff=slot.notice.cutoff
                self.veto.set();start=monotonic()
                self.ready=self.cont.wait_once(slot,self.first);self.wait_ms=(monotonic()-start)*1000
                self.resume_status=slot.result
                if not self.ready:return
                self.assertFalse(self.cont.wait_once(slot,self.first))
                # Same active trusted callback, actual fresh native quote and
                # original evaluator; no source.evaluate/driver re-entry.
                fresh=self.strict_new_quote()
                args=h.buy_args|{"gate":h.w.gate}
                if MODE=="policy_changed":args=args|{"policy_witness":"fixture-distinct-current-policy"}
                orig=self.rt._buy._reserve_kr_native_advisory;seen=[]
                def exact_native(*a,**kw):
                    seen.append(kw["quote"]);return orig(*a,**kw)
                with patch.object(self.rt._buy,"_reserve_kr_native_advisory",side_effect=exact_native):
                    self.second=self.rt.reserve_verified_entry(claim,**args)
                self.assertEqual([fresh],seen)
                if MODE in ("anchor","policy_changed","journal_orphan"):
                    self.assertEqual("KR_NATIVE_SOURCE_DEBT_UNPROVEN",self.second.status);return
                self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.second.status)
                with h.engine.connect() as c:
                    proof=c.execute(sa.select(self.rt._buy.outcomes.c.native_kr_buy_proof).where(self.rt._buy.outcomes.c.attempt_id=="a")).scalar_one()
                    self.assertLessEqual(datetime.fromisoformat(proof["quote_deadline"]),self.notice_cutoff)
                self.permit=self.rt.arm_buy(**h.buy_arm);self.assertIsNotNone(self.permit)
                self.dispatch_result=self.rt.dispatch_buy_fake(self.permit,h.buy_fake,
                    verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
                self.assertEqual("FAKE_ACK_LOST",self.dispatch_result)
        except BaseException as exc:self.entry_error=repr(exc);raise
        finally:self.finished.set()
    def strict_new_quote(self):
        h=self.h;gate=h.w.gate
        def read():return gate.read(self.scope,TARGET,now=h.t.now,max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3),require_two_sided=True)
        prior=read();self.assertIsNotNone(prior);h.push(TARGET,25,bid=24,ask=25,vwap=19)
        def newer():
            q=read();return q if q is not None and q.event.sequence>prior.event.sequence and q.event.observed_at==h.t.now else None
        self.until(lambda:newer() is not None,seconds=1)
        q=newer();self.assertIsNotNone(q);return q
    def assert_original_claim(self):
        rows=self.live_entry_rows();r=[r for r in rows if r["symbol"]==TARGET][0];claim=self.target_claim
        self.assertEqual((claim.identity,claim.token,claim.term,encode(claim.item)[1],"CLAIMED"),(r["identity"],r["token"],r["term"],r["digest"],r["state"]))
        self.assertEqual(7,sum(r["symbol"]!=TARGET and r["state"]=="PENDING" for r in rows))
        self.assertEqual(dict(reserved=None,attempt=None,journal=None),self.target_state())
    def exact_unique_target(self):
        h=self.h;g=h.g
        with h.engine.connect() as c:
            rows=c.execute(sa.select(g.binding.c.epoch,g.binding.c.owner,g.binding.c.lifecycle).where(g.binding.c.market=="KR",
                g.binding.c.account==h.account,g.binding.c.symbol==TARGET)).all()
            self.assertEqual([(self.scope.epoch,"PB1",h.buy_ident.lifecycle_id)],rows)
            self.assertEqual(0,c.execute(sa.select(sa.func.count()).select_from(g.actions).where(g.actions.c.market=="KR",
                g.actions.c.account_id==h.account,g.actions.c.lifecycle_id==h.buy_ident.lifecycle_id)).scalar_one())
    def insert_actual_orphan(self):
        h=self.h;g=h.g
        other=replace(h.buy_ident,action="SELL:HARD_STOP_FULL_EXIT")
        with h.engine.begin() as c:
            w=g._locked(c,g.writer,dict(market="KR",account=h.account),"term")
            self.assertEqual(1,w["term"])
            result=g.claims.acquire(other,attempt_id="same-target-orphan",requested_qty=1,client_order_key="orphan-key",
                fresh_validation=False,allow_partial_retry=False,_conn=c)
            self.assertTrue(result.acquired)
        self.orphan=other
    def insert_exact_native_journal_orphan(self):
        # Deliberate disposable orphan possible-send record, not actual send,
        # outer attempt/action differ from proposed current but inner original
        # freeze binds exact physical target/lifecycle/source event.
        from trader.compact_core_v4.kr_ack_evidence import freeze_buy_intent
        h=self.h;g=h.g;claim=self.target_claim;ident=replace(h.buy_ident,action="BUY_ENTRY:OTHER")
        attempt="foreign-outer-orphan";client="foreign-client-orphan"
        proof=h.buy_args["kr_order_witness"].freeze(identity=ident,symbol=TARGET,attempt_id=attempt,client_key=client,
            requested_qty=1,price_micros=25_000_000,evidence="1"*64,event_id=claim.identity,event_digest=encode(claim.item)[1],
            cash_snapshot_id="cash",custody_snapshot_id="snap",quote_deadline=self.h.t.now+timedelta(seconds=2))
        intent=freeze_buy_intent(proof,identity=ident,symbol=TARGET,attempt_id=attempt,client_key=client,requested_qty=1,submitted_at=self.h.t.now)
        with h.engine.begin() as c:
            self.assertEqual(1,g._locked(c,g.writer,dict(market="KR",account=h.account),"term")["term"])
            c.execute(g.dispatch_journal.insert().values(attempt_id=attempt,token_digest="2"*64,action_key=ident.action_key,
                writer_term=1,snapshot_id="snap",status="POSSIBLE_SEND",kr_native_intent=intent))
        self.journal_orphan=(attempt,intent)
    def settle_positive(self,s,selected):
        h=self.h;buy=self.settle_buy();client=h.ack(selected.identity,s,selected.attempt_id,"0000000411");sell=[]
        for qty,amount in ((4,376),(10,940)):
            d=self.rt.receipts.receive_sell(identity=selected.identity,symbol=s,attempt_id=selected.attempt_id,client_key=client,
                broker_order_no="0000000411",book=h.native_book(s,"0000000411",10,qty,amount,94,submit_time=self.submit_clock(selected.attempt_id)));sell.append(d)
            def settled():
                with h.engine.connect() as c:return c.execute(sa.select(h.g.reservations.c.filled).where(h.g.reservations.c.attempt_id==selected.attempt_id)).scalar_one()==qty
            self.until(settled,seconds=15)
        with h.engine.connect() as c:self.assertCountEqual([("SELL",10,Decimal(940)),("BUY",2,Decimal(49))],
            c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all())
        return buy,sell
    def test_active_same_callback(self):
        self.assertIn(MODE,("coherent","correction","unknown","timeout","anchor","policy_changed","journal_orphan"))
        self.exact_unique_target();self.assertTrue(self.driver.start());self.assertTrue(self.enter.wait(15))
        self.until(lambda:all(self.source.health()[s]["offered"]==1 and not self.source.health()[s]["active"] for s in NAMES),seconds=20)
        claim=self.target_claim;witness=self.debt.snapshot_claim(claim);self.assertIsNotNone(witness)
        self.set_now(self.open+timedelta(minutes=38,seconds=13));self.healthy_hold();self.fresh_candidate_quote()
        if MODE=="unknown":
            def lost(ticket):
                if ticket.symbol==TARGET:raise RuntimeError("fixture lost source completion response")
            self.debt._fixture_after_complete_commit=lost
        self.advance("paused",6.,after_seconds=15,anchor_seconds=13.05);self.assertTrue(self.source_pause.wait(15))
        try:
            self.assertEqual("READING",self.marker()["state"]);self.fresh_candidate_quote();self.go.set()
            self.assertTrue(self.veto.wait(15),self.entry_error);self.assertIsNone(self.entry_error)
            self.assertFalse(self.finished.is_set());self.assert_original_claim()
            # Healthy protection independent of active entry wait and paused fake source.
            s,selected,sibling_ms=self.hard_sibling()
            if MODE=="anchor":self.insert_actual_orphan()
            if MODE=="journal_orphan":self.insert_exact_native_journal_orphan()
            if MODE=="timeout":
                self.assertTrue(self.finished.wait(15),self.entry_error);self.assertFalse(self.ready)
                self.assertEqual("WAIT_EXPIRED",self.resume_status);self.assert_original_claim()
            self.assertEqual("READING",self.marker()["state"])
        finally:self.source_release.set()
        self.assertTrue(self.finished.wait(15),self.entry_error);self.assertIsNone(self.entry_error)
        expected={"correction":"BLOCKED","unknown":"UNPROVEN"}.get(MODE,"CURRENT")
        self.until(lambda:self.marker()["state"]==expected and not self.source.health()[TARGET]["active"],seconds=15)
        self.until(lambda:all(self.marker(s)["state"]=="CURRENT" and self.source.health()[s]["calls"]==2 and not self.source.health()[s]["active"] for s in NAMES[1:]),seconds=15)
        self.assertEqual(1,self.entry_calls)
        self.assertEqual(MODE in ("coherent","anchor","policy_changed","journal_orphan"),self.ready)
        positive=MODE=="coherent"
        if positive:
            self.assertEqual(["a"],self.h.buy_fake.requests)
            self.assertEqual(dict(reserved=(2,0,False),attempt=("UNRESOLVED",None),journal="FAKE_ACK_LOST"),self.target_state())
            self.until(lambda:any(r["symbol"]!=TARGET and r["state"]=="CLAIMED" for r in self.live_entry_rows()),seconds=15)
            # Later exact correction, original historical ACK/fills remain valid.
            self.advance("correction",12.,after_seconds=22,anchor_seconds=20.05)
            self.until(lambda:self.marker()["state"]=="BLOCKED" and not self.source.health()[TARGET]["active"],seconds=15)
            buy,sell=self.settle_positive(s,selected)
        else:
            self.assertEqual([],self.h.buy_fake.requests);self.assert_original_claim()
            if self.orphan is not None:
                with self.h.engine.connect() as c:self.assertEqual("CREATED",c.execute(sa.select(self.h.g.attempts.c.attempt_state).where(self.h.g.attempts.c.attempt_id=="same-target-orphan")).scalar_one())
            if self.journal_orphan is not None:
                with self.h.engine.connect() as c:
                    row=c.execute(sa.select(self.h.g.dispatch_journal).where(self.h.g.dispatch_journal.c.attempt_id==self.journal_orphan[0])).mappings().one()
                    self.assertEqual(("POSSIBLE_SEND",self.journal_orphan[1]),(row["status"],row["kr_native_intent"]))
            buy=();sell=self.settle_sibling(s,selected)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        for d in buy:self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d))
        for d in sell:self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        self.assertEqual(2 if positive else 1,self.h.count(applications));self.assertEqual(4 if positive else 2,self.h.count(evidence))
        self.assertEqual(1,len(self.h.fake.requests));self.assertEqual(1,self.entry_calls)
        print("KR_ACTIVE_CALLBACK_CONTINUATION "+canonical(dict(mode=MODE,holds=self.load,unique_fixture_binding=True,
            first=self.first.status,ready=self.ready,resume_status=self.resume_status,wait_ms=self.wait_ms,callback_invocations=self.entry_calls,
            second=None if self.second is None else self.second.status,source_state=self.marker()["state"],target_fake=1 if positive else 0,
            target_gross=49 if positive else None,sibling_fake=1,sibling_gross=940,sibling_ms=sibling_ms,source_http=len(self.http_calls),
            original_quote_cap_unchanged=positive,orphan_retained=MODE in ("anchor","journal_orphan"),production_continuation=False,actual_orders=0,source_auth=False)))
