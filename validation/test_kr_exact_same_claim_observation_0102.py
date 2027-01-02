"""Exact actual selected source-marker transient veto and same-claim viability.
Validation only: manual fixture call to original owned source.evaluate, no driver
replay/requeue or production authorization.  No real KIS/auth/orders.
"""
from datetime import timedelta
from decimal import Decimal
import os,json
from time import monotonic
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.decision_payload import encode
from trader.settlement.schema import applications,evidence
from test_kr_durable_source_debt_0102 import DurableSourceDebt,NAMES,TARGET,canonical

MODE=os.environ["KR_SOURCE_DEBT_CONTINUATION_MODE"]
class SameClaimObservation(DurableSourceDebt):
    def setUp(self):
        super().setUp()
        self.manual=False;self.continued=None;self.second_result=None
    def read(self,scope,symbol,after):
        if self.phase=="paused" and symbol==TARGET and MODE=="correction":
            self.assertEqual(scope,self.scope)
            ticket=self.debt.ticket(symbol);self.assertIsNotNone(ticket)
            start=monotonic();self.actual_tickets[symbol]=ticket
            rows=self.fetch(symbol,[37],ticket,corrected=True)
            self.normal_source_times.append((self.phase,symbol,(monotonic()-start)*1000))
            return self.Batch(self.scope,symbol,self.catalog._source,self.catalog._generation,after,rows,True,True)
        return super().read(scope,symbol,after)
    def evaluate_entry(self,claim):
        if not self.manual or claim.item.event.symbol!=TARGET:
            return super().evaluate_entry(claim)
        self.assertIs(claim,self.target_claim)
        self.callback_calls.append(claim)
        self.assertIsNone(self.second_result)
        h=self.h
        self.second_result=self.rt.reserve_verified_entry(claim,**(h.buy_args|{"gate":h.w.gate}))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.second_result.status)
        self.permit=self.rt.arm_buy(**h.buy_arm);self.assertIsNotNone(self.permit)
        self.dispatch_result=self.rt.dispatch_buy_fake(self.permit,h.buy_fake,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        self.assertEqual("FAKE_ACK_LOST",self.dispatch_result)
        self.continued=claim
    def exact_pristine_claim(self,claim):
        rows=self.live_entry_rows();self.assertEqual(8,len(rows))
        target=[r for r in rows if r["symbol"]==TARGET];self.assertEqual(1,len(target));row=target[0]
        self.assertEqual((claim.identity,claim.token,claim.term,encode(claim.item)[1],"CLAIMED"),
            (row["identity"],row["token"],row["term"],row["digest"],row["state"]))
        self.assertTrue(all(r["state"]=="PENDING" and r["term"] is None and r["token"] is None for r in rows if r["symbol"]!=TARGET))
        self.assertEqual(dict(reserved=None,attempt=None,journal=None),self.target_state())
        h=self.h;g=h.g;a=g.actions;t=g.attempts
        with h.engine.connect() as c:
            def count(tab,*pred):
                return c.execute(sa.select(sa.func.count()).select_from(tab).where(*pred)).scalar_one()
            physical=lambda tab:(tab.c.market=="KR",tab.c.account==h.account,tab.c.symbol==TARGET)
            binding=c.execute(sa.select(g.binding).where(*physical(g.binding))).mappings().all()
            # Exact original synthetic seed: ReservationGatewayContract A
            # life1/life2/life4 + BuyCashGate newA; native make_ws remaps
            # all four A bindings to 005930. Do NOT label unique authority.
            aliases=sorted((r["epoch"],r["owner"],r["lifecycle"]) for r in binding)
            self.assertCountEqual([(self.scope.epoch,"PB1","life1"),(self.scope.epoch,"KR_INFINITE","life2"),
                (self.scope.epoch,"TQQQ_INFINITE","life4"),(self.scope.epoch,"PB1","newA")],aliases)
            self.assertEqual("newA",h.buy_ident.lifecycle_id)
            keys=c.execute(sa.select(a.c.action_key).where(a.c.market=="KR",a.c.account_id==h.account,
                sa.or_(*(sa.and_(a.c.trading_epoch_id==epoch,a.c.strategy_owner==owner,a.c.lifecycle_id==life)
                    for epoch,owner,life in aliases)))).all()
            self.assertEqual([],keys)
            self.assertEqual(0,count(t,t.c.attempt_id=="a"));self.assertEqual(0,count(g.dispatch_journal,g.dispatch_journal.c.attempt_id=="a"))
            self.assertEqual(0,count(g.dispatch_journal,g.dispatch_journal.c.action_key==h.buy_ident.action_key))
            for tab in (g.reservations,h.buy.reserved,g.ack_bindings,g.receipts,g.local_no_send):
                self.assertEqual(0,count(tab,*physical(tab)),tab.name)
            self.assertEqual(0,count(g.cancel_proofs,g.cancel_proofs.c.attempt_id=="a"))
            self.assertEqual(0,count(self.rt._buy.outcomes,self.rt._buy.outcomes.c.identity==claim.identity))
            self.assertEqual(0,count(applications));self.assertEqual(0,count(evidence))
            custody=c.execute(sa.select(g.custody).where(*physical(g.custody))).mappings().one()
            self.assertEqual((0,0,False),(custody["holding"],custody["orderable"],custody["uncertain"]))
            cash=c.execute(sa.select(h.buy.cash).where(h.buy.cash.c.market=="KR",h.buy.cash.c.account==h.account)).mappings().one()
            self.assertFalse(cash["uncertain"])
            return dict(token=row["token"],term=row["term"],digest=row["digest"],action=0,attempt=0,reserve=0,ack=0,journal=0,receipt=0,
                outcomes=0,applications=0,evidence=0,custody=[custody["holding"],custody["orderable"],custody["uncertain"]],
                cash=[cash["snapshot_id"],cash["spendable_micros"],cash["revision"],cash["uncertain"]],peer_pending=7,
                binding_aliases=aliases,unique_physical_binding=False)
    def settle_positive(self,s,selected):
        h=self.h;ds=self.settle_buy()
        client=h.ack(selected.identity,s,selected.attempt_id,"0000000411");sell=[]
        for qty,amount in ((4,376),(10,940)):
            d=self.rt.receipts.receive_sell(identity=selected.identity,symbol=s,attempt_id=selected.attempt_id,client_key=client,
                broker_order_no="0000000411",book=h.native_book(s,"0000000411",10,qty,amount,94,submit_time=self.submit_clock(selected.attempt_id)));sell.append(d)
            def settled():
                with h.engine.connect() as c:return c.execute(sa.select(h.g.reservations.c.filled).where(h.g.reservations.c.attempt_id==selected.attempt_id)).scalar_one()==qty
            self.until(settled,seconds=15)
        with h.engine.connect() as c:
            self.assertCountEqual([("SELL",10,Decimal(940)),("BUY",2,Decimal(49))],
                c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all())
        return ds,sell
    def test_exact_same_claim_manual_observation(self):
        self.assertIn(MODE,("coherent","correction","unknown"))
        self.assertTrue(self.driver.start());self.assertTrue(self.enter.wait(15))
        self.until(lambda:all(self.source.health()[s]["offered"]==1 and not self.source.health()[s]["active"] for s in NAMES),seconds=20)
        claim=self.target_claim;self.assertEqual(TARGET,claim.item.event.symbol)
        self.assertEqual(16,len(self.http_calls));witness=self.debt.snapshot_claim(claim);self.assertIsNotNone(witness)
        self.assertEqual("CURRENT",self.marker()["state"])
        self.assertEqual(claim.item.event.source_id,self.catalog._source)
        self.set_now(self.open+timedelta(minutes=38,seconds=13));self.healthy_hold();self.fresh_candidate_quote()
        if MODE=="unknown":
            def lost(ticket):
                if ticket.symbol==TARGET:raise RuntimeError("fixture source completion result unknown after commit")
            self.debt._fixture_after_complete_commit=lost
        # Actual original owned fake source pauses only after durable READING
        # and actual GET entered; original callback vetoes fresh native entry.
        self.advance("paused",6.,after_seconds=15,anchor_seconds=13.05)
        self.assertTrue(self.source_pause.wait(15))
        try:
            self.assertEqual("READING",self.marker()["state"]);self.assertTrue(self.source._valid_entry(TARGET,claim.identity,encode(claim.item)[1]))
            self.fresh_candidate_quote();self.go.set();self.assertTrue(self.finished.wait(15),self.entry_error)
            self.assertIsNone(self.entry_error);self.assertEqual("KR_NATIVE_SOURCE_DEBT_UNPROVEN",self.buy_result.status)
            denied_at=monotonic()
            first=self.exact_pristine_claim(claim)
            self.assertEqual([],self.h.buy_fake.requests)
            # Existing healthy native protection progresses before fake GET returns.
            s,selected,sibling_ms=self.hard_sibling()
            self.assertEqual("READING",self.marker()["state"])
        finally:self.source_release.set()
        expected={"coherent":"CURRENT","correction":"BLOCKED","unknown":"UNPROVEN"}[MODE]
        self.until(lambda:self.marker()["state"]==expected and not self.source.health()[TARGET]["active"],seconds=15)
        self.until(lambda:all(self.marker(s)["state"]=="CURRENT" and self.source.health()[s]["calls"]==2 and not self.source.health()[s]["active"] for s in NAMES[1:]),seconds=15)
        restored_at=monotonic()
        if MODE=="coherent":self.assertEqual(witness,self.debt.snapshot_claim(claim))
        else:self.assertIsNone(self.debt.snapshot_claim(claim))
        second=self.exact_pristine_claim(claim);self.assertEqual(first,second)
        # Original real driver wake after callback/current source is not a
        # retry proof. Actual original pending_head sees retained CLAIMED.
        self.assertEqual("ENTRY_ACTIVE_CLAIM_REVIEW_REQUIRED",self.source.pending_head(self.driver))
        self.driver._wake_lane(Lane.ENTRY)
        self.until(lambda:self.driver._entry_wait_status=="ENTRY_ACTIVE_CLAIM_REVIEW_REQUIRED" and not self.driver._wake[Lane.ENTRY].is_set(),seconds=15)
        self.assertEqual([claim],self.callback_calls);self.exact_pristine_claim(claim)
        self.assertEqual([],self.h.buy_fake.requests)
        self.manual=True
        self.fresh_candidate_quote();self.assertEqual([],self.h.buy_fake.requests)
        before_manual=monotonic()
        result=self.source.evaluate(self.driver,claim)  # explicit isolated manual observation, not automatic driver authorization
        manual_ms=(monotonic()-before_manual)*1000
        self.manual=False
        if MODE=="coherent":
            self.assertEqual("ENTRY_CALLBACK_RETURNED_NOT_ORDER_PROOF",result)
            self.assertIs(self.continued,claim);self.assertEqual(["a"],self.h.buy_fake.requests)
            self.assertEqual(dict(reserved=(2,0,False),attempt=("UNRESOLVED",None),journal="FAKE_ACK_LOST"),self.target_state())
            rows=self.live_entry_rows();target=[r for r in rows if r["symbol"]==TARGET][0]
            self.assertEqual((claim.identity,"DONE",None,None),(target["identity"],target["state"],target["token"],target["term"]))
            self.assertEqual(witness,self.debt.snapshot_claim(claim))
            # Exact existing DONE not generic finish; original next peer now
            # eligible, its fixture callback does no strategy/order operation.
            self.driver._wake_lane(Lane.ENTRY)
            self.until(lambda:any(r["symbol"]!=TARGET and r["state"]=="CLAIMED" for r in self.live_entry_rows()),seconds=15)
            self.assertEqual(1,sum(r["symbol"]!=TARGET and r["state"]=="CLAIMED" for r in self.live_entry_rows()))
            self.until(lambda:any(c.item.event.symbol!=TARGET for c in self.callback_calls),seconds=15)
            # Later actual correction is sticky for target, no replay through
            # source.evaluate; existing historical ACK and native fill remain.
            self.advance("correction",12.,after_seconds=22,anchor_seconds=20.05)
            self.until(lambda:self.marker()["state"]=="BLOCKED" and not self.source.health()[TARGET]["active"],seconds=15)
            prior=list(self.callback_calls);self.assertEqual("ENTRY_NATIVE_SOURCE_UNPROVEN",self.source.evaluate(self.driver,claim))
            self.assertEqual(prior,self.callback_calls)
            buy,sell=self.settle_positive(s,selected);next_peer=True
        else:
            self.assertEqual("ENTRY_NATIVE_SOURCE_UNPROVEN",result);self.assertIsNone(self.continued)
            self.assertEqual([claim],self.callback_calls);self.assertEqual([],self.h.buy_fake.requests)
            self.exact_pristine_claim(claim)
            buy=();sell=self.settle_sibling(s,selected);next_peer=False
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        for d in sell:self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        for d in buy:self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d))
        self.assertEqual(2 if MODE=="coherent" else 1,self.h.count(applications))
        self.assertEqual(4 if MODE=="coherent" else 2,self.h.count(evidence))
        self.assertEqual(1,len(self.h.fake.requests))
        print("KR_SAME_CLAIM_OBSERVATION "+canonical(dict(mode=MODE,holds=self.load,peer_pending=7,initial_veto=self.buy_result.status,
            retained_claim_before_after=True,exact_no_economic_anchors=True,synthetic_binding_alias_count=4,unique_physical_binding=False,ordinary_driver_head="ENTRY_ACTIVE_CLAIM_REVIEW_REQUIRED",automatic_retry=0,
            manual_result=result,manual_ms=manual_ms,coherent_source_restored=(MODE=="coherent"),state_before_manual=expected,
            wake_next_peer=next_peer,sibling_fake=1,sibling_gross=940,sibling_ms=sibling_ms,
            target_fake=1 if MODE=="coherent" else 0,target_gross=49 if MODE=="coherent" else None,
            marker_restore_ms=(restored_at-denied_at)*1000,source_http=len(self.http_calls),historical_ack_after_correction=(MODE=="coherent"),
            current_source_auth=False,actual_orders=0,production_continuation=False)))
