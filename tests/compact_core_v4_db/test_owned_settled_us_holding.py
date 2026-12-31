"""Owned US terminal native BUY → original balance → protection, isolated PG."""
from datetime import timedelta
from decimal import Decimal
from time import monotonic
from unittest.mock import patch
import unittest
import os
import sqlalchemy as sa
import test_owned_native_balance_cadence as native
import test_owned_us_session_driver as us
import test_owned_terminal_cash as terminal_cash
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery
from trader.compact_core_v4.recovery_cadence import IsolatedRecoveryCadence
from test_balance_poll import witness

BASELINE=os.getenv("CC_V4_US_HOLDING_BASELINE")=="1"

class OwnedSettledUSHolding(native.NativeBalanceCadence):
    def native_buy(self):
        from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
        from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
        from trader.compact_core_v4.buy_cash_gate import _micros
        if self.n==0:
            # The native PREP coverage fixture independently proves an
            # original empty account before its first genuine BUY.
            from trader.compact_core_v4.balance_poll import IsolatedBalancePoll
            def empty_original(h):
                c=h.c
                result=IsolatedBalancePoll(c.g,lambda:c.now).poll(scope=c.us,writer_term=1,
                    read_balance=lambda scope:witness(scope,c.account,c.now,()))
                self.assertEqual("BALANCE_SOURCE_VERIFIED",result.status)
                h.snaps={}
            with patch.object(us.OwnedDriverTest,"refresh",empty_original):
                self.prepare("US",block_balance=False,seed_debt=False)
        else:self.prepare("US",block_balance=False,seed_debt=False)
        h=self.h;c=h.c;candidate=c.symbol
        self.advance(1)
        if self.n==0:
            self.until(lambda:self.source_status()=="BALANCE_NO_ORDINARY_HOLDINGS")
            self.assertEqual([],self.calls)
        else:self.verified(1);self.hold_wave(self.healthy)
        h.socket.incoming.append(c.native_packet(candidate,c.now-timedelta(seconds=1),c.quote.last,c.quote.bid,c.quote.ask))
        quote=lambda:h.gate.read(c.us,candidate,now=c.now,max_source_age=timedelta(seconds=5),
            max_observed_age=timedelta(seconds=5),require_two_sided=True)
        self.until(lambda:quote() is not None);c.inputs["quote"]=quote()
        self.assertEqual(("QUEUED",),self.rt.offer_bars(((c.item.bar,c.item.window),)))
        claim=self.rt.claim_next(Lane.ENTRY,term=1).claim
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",c.reserve(self.rt,claim,c.policy))
        _,_,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=candidate,style=c.inputs["style"],
            now=c.now,final_qty=2,**c.policy)
        with c.engine.connect() as db:
            rows=db.execute(sa.select(c.g.custody.c.symbol,c.g.custody.c.snapshot_id,c.g.custody.c.revision,
                c.g.custody.c.holding,c.g.custody.c.orderable).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account)).all()
            rev=db.execute(sa.select(c.buy.cash.c.revision).where(c.buy.cash.c.market=="US")).scalar_one()
        risk=BuyRiskPreIOProof(admission,rev,c.holdings(),tuple(sorted(tuple(r) for r in rows)),2,
            _micros(c.inputs["limit_price"],"USD"),True,"fixture-risk",timedelta(seconds=15))
        ident=c.inputs["identity"];checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,
            verified_fresh_cash=True,risk_proof=risk)
        permit=self.rt.arm_buy(identity=ident,symbol=candidate,attempt_id="a",writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id="cash",prep_policy=c.policy,entry_style=c.inputs["style"],**checks)
        self.assertIsNotNone(permit)
        transport=us.FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(permit,transport,**checks))
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",us.ack(self.rt,ident,candidate,"a","a","92","BUY"))
        for index,qty in enumerate((1,2),2):
            before=self.cadence.health()["receipt_notice"]
            digest=self.rt.receipts.receive(identity=ident,symbol=candidate,attempt_id="a",
                observation=us.receipt(ident,"a","92","BUY",2,qty,str(c.inputs["limit_price"])),authoritative_fill=True)
            def settled():
                with self.engine.connect() as db:return db.execute(sa.select(c.buy.reserved.c.filled_qty)
                    .where(c.buy.reserved.c.attempt_id=="a")).scalar_one()==qty
            self.until(settled);self.until(lambda:self.cadence.health()["receipt_notice"]>before)
            with self.lock:self.provider_rows[candidate]=(qty,qty)
            if self.n==0:
                self.advance(10)
                self.until(lambda:self.cadence.health()["next_due_monotonic"]>self.clock[0])
                self.assertEqual([],self.calls)
            else:self.advance(5);self.verified(index)
            # US requires separate exact terminal cash/custody/roster activation.
            # The account source cannot silently admit a partial or full BUY.
            self.assertNotIn(candidate,self.rt._workset.pb1_holdings)
            self.assertIsNone(self.cadence.snapshot_hint(candidate))
        self.assertEqual("APPLIED",self.rt.receipts.drain(digest))
        self.assertEqual(["a"],transport.requests);self.assertEqual([],h.fake.requests)
        self.assertEqual(1,c.count(self.g.dispatch_journal))
        print("OWNED_NATIVE_BALANCE_BUY_ADMISSION",dict(market="US",load=self.n,partial_admission=False,
            full_admission_unproven=False,original_GETs=len(self.calls),duplicates=0),flush=True)

        return digest

    def members(self):
        inbox=self.rt._inbox;key=inbox.key(self.scope,Lane.PB1_PROTECTION)
        with self.engine.connect() as db:
            rows=db.execute(sa.select(inbox.symbols.c.symbol).where(inbox.symbols.c.lane_key==key)).scalars().all()
            lane=db.execute(sa.select(inbox.lanes.c.capacity,inbox.lanes.c.symbol_capacity).where(inbox.lanes.c.key==key)).one()
        return set(rows),tuple(lane)

    def terminal(self):
        c=self.h.c;proof,source=terminal_cash.NativeUSTerminalCash.source(self,c)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",
            self.rt.refresh_native_buy_cash(identity=c.inputs["identity"],symbol=c.symbol,attempt_id="a",client_key="a",proof=proof,source=source))
        self.assertEqual("CASH_REFRESH_ALREADY_APPLIED",
            self.rt.refresh_native_buy_cash(identity=c.inputs["identity"],symbol=c.symbol,attempt_id="a",client_key="a",proof=proof,source=source))
        with self.engine.connect() as db:
            marker=db.execute(sa.select(c.buy.native_us_terminal_cash)).mappings().one()
        return dict(marker)

    def step_balance(self):
        n=len(self.calls)+1
        self.advance(10);self.verified(n)
        return n

    def witness_new(self):
        h=self.h;c=h.c;hp=c.holdings(True)
        for s,(a,risk,runner) in h.witnesses.items():a["holdings"]=hp
        _,a=us.hard_fixture(c.us,100,qty=2,orderable=2,symbol=c.symbol,cycle="newAMGN")
        a.pop("now");a["holdings"]=hp
        a["position"]["entry_price"]=float(c.inputs["limit_price"])
        a["evidence"]["verified_entry_price"]=float(c.inputs["limit_price"])
        risk=dict(scope=c.us,symbol=c.symbol,contract_sha=a["evidence"]["contract_sha"],verified_native_risk_row=True,pilot_enabled=False)
        runner=a["evidence"]|dict(verified_high=max(100.,float(c.inputs["limit_price"])),high_verified=True,trend_state="HEALTHY",
            trend_verified=True,partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
            atr_evidence={"valid":True,"atr14":1.,"two_completed_below_stop":False,"stop":90.})
        h.witnesses[c.symbol]=(a,risk,runner);h.hp=hp

    def restart_owned(self,capacity=None):
        h=self.h;c=h.c;old=self.driver;old_cadence=self.cadence
        self.assertEqual("STOPPED",old.stop(timeout=10).status)
        self.assertEqual("BALANCE_SESSION_FENCED",old_cadence.step(old))
        # Reconstruct from the original old startup workset; durable lane
        # already has the new member. No synthetic manual holding admission.
        c.runtime=c.open(c.holdings(),c.expected);self.rt=c.runtime
        self.assertNotIn(c.symbol,self.rt._workset.pb1_holdings)
        h.wire_start(self.rt,[NativeSubscription(s,"NASDAQ") for s in c.held+(c.symbol,)],term=2,cap=4)
        self.bridge,self.coordinator=h.bridge,h.coordinator
        def get(scope):
            with self.lock:self.calls.append(self.source_clock());rows=tuple(CustodyRow(s,*q) for s,q in self.provider_rows.items())
            return witness(scope,self.account,self.source_clock(),rows)
        self.cadence=IsolatedOwnedNativeBalanceCadence(runtime=self.rt,read_balance=get,interval=10,initial_delay=1,clock=lambda:self.clock[0],initial_pb1_capacity_per_symbol=capacity)
        recovery=IsolatedRecoveryCadence(receipt_runtime=self.rt.receipts,
            boundary_worker=IsolatedBoundaryRecovery(self.g,read_balance=lambda **kw:None,read_original=lambda **kw:None,now=self.source_clock),
            owner_generation="owned-us-admission-restart",phase="AM_START",current_interval=.05,audit_interval=.2,boundary_interval=60)
        def evaluate(claim):
            sym=claim.item.event.symbol
            hint=self.cadence.snapshot_hint(sym)
            if hint is not None:h.snaps[sym]=hint
            return h.evaluate(claim)
        self.driver=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,recovery=recovery,evaluate=evaluate,
            urgent_inputs=h.urgent_inputs,term=1,interval=.05,protection_workers=2,balance_cadence=self.cadence)
        h.driver=self.driver
        self.assertTrue(self.driver.start())
        self.until(lambda:self.cadence.health()["next_due_monotonic"] is not None)

    def test_owned_terminal_cash_to_new_held_route_and_restart(self):
        digest=self.native_buy();h=self.h;c=h.c;s=c.symbol;original=set(c.held)
        before=self.members();self.assertEqual((original,(4*self.n,4)),before)
        mark=self.terminal()
        frozen=self.rt.frozen_prep;entries=self.rt._workset.entry_candidates
        self.assertNotIn(s,self.rt._workset.pb1_holdings)
        self.witness_new()
        start=monotonic();self.step_balance()
        if BASELINE:
            self.assertNotIn(s,self.rt._workset.pb1_holdings)
            self.assertEqual(before,self.members());self.assertIsNone(self.cadence.snapshot_hint(s))
            self.assertEqual(1,c.count(self.g.dispatch_journal))
            print("US_OWNED_HOLDING_BASELINE",dict(load=self.n,terminal_native_cash=True,original_GETs=len(self.calls),
                fresh_account_but_unadmitted=True,duplicates=0),flush=True)
            return
        self.until(lambda:s in self.rt._workset.pb1_holdings and self.cadence.snapshot_hint(s) is not None)
        elapsed=(monotonic()-start)*1000
        self.assertEqual((original|{s},(4*(self.n+1),4)),self.members())
        self.assertEqual(c.holdings(True).proven,self.rt.verified_workset.holding_proof.proven)
        self.assertEqual(self.rt._workset,self.rt.verified_workset.prep_result.workset)
        self.assertIs(frozen,self.rt.frozen_prep);self.assertEqual(entries,self.rt._workset.entry_candidates)
        self.assertEqual(1,c.count(self.g.dispatch_journal))
        self.hold_wave((s,c.held[0]))
        self.step_balance()
        self.assertEqual((original|{s},(4*(self.n+1),4)),self.members())
        self.restart_owned();self.step_balance()
        self.until(lambda:s in self.rt._workset.pb1_holdings and self.cadence.snapshot_hint(s) is not None)
        self.assertEqual((original|{s},(4*(self.n+1),4)),self.members())
        self.hold_wave((s,c.held[0]))
        self.assertEqual("APPLIED",self.rt.receipts.drain(digest));self.assertEqual(1,c.count(self.g.dispatch_journal))
        # Exact owned native quote and existing PB1 hard-stop gateway, no
        # synthetic authorization. Use separate fixture fake broker.
        fake=us.FakeTransport("lost_ack");result=[]
        def reserve(claim,attempt,broker,*,bind,fill):
            if claim.item.event.symbol!=s:return None
            ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","newAMGN","SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
            snap=self.cadence.snapshot_hint(s)
            args=h.witnesses[s][0]
            reserved=self.rt.reserve_hard_stop(claim,**args,identity=ident,attempt_id="new-held-stop",client_order_key="new-held-stop",
                writer_term=1,custody_snapshot_id=snap,verified_fresh_custody=True)
            if reserved.status!="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED":return None
            permit=self.rt.arm_sell(identity=ident,symbol=s,attempt_id="new-held-stop",writer_term=1,custody_snapshot_id=snap,verified_fresh_quote=True)
            if permit is None:return None
            if self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True)!="FAKE_ACK_LOST":return None
            self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(permit,fake,verified_fresh_quote=True))
            result.append(ident);return ident
        # The restarted driver's callback is h.evaluate, whose low-quote
        # ordinary fixture indexes held symbols. Provide exact native
        # callback for this newly admitted lifecycle only.
        ordinary=self.driver._evaluate
        def evaluate(claim):
            if claim.item.event.symbol==s and claim.item.quote.bid<Decimal(94):
                return reserve(claim,"new-held-stop","93",bind=False,fill=False)
            return ordinary(claim)
        self.driver._evaluate=evaluate
        h.push(s,93);self.until(lambda:len(result)==1)
        self.assertEqual(["new-held-stop"],fake.requests)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.rt,result[0],s,"new-held-stop","new-held-stop","93","SELL"))
        for qty in (1,2):
            sd=self.rt.receipts.receive(identity=result[0],symbol=s,attempt_id="new-held-stop",
                observation=us.receipt(result[0],"new-held-stop","93","SELL",2,qty,"93.00"),authoritative_fill=True)
            self.until(lambda:self.rt.receipts.drain(sd)=="APPLIED")
        self.assertEqual("APPLIED",self.rt.receipts.drain(sd));self.assertEqual(2,c.count(self.g.dispatch_journal))
        self.assertEqual(["new-held-stop"],fake.requests)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("US_OWNED_NEW_HOLDING",dict(load=self.n,native_buy=1,partial_unadmitted=True,native_terminal=True,postcash_get=True,
            new_member=1,prior_members=self.n,capacity_once=True,owned_restart=True,native_hold=True,new_fake_sell=1,
            partial_full_sell=True,duplicates=0,admission_ms=elapsed),flush=True)

    def test_native_cash_marker_negatives_do_not_admit(self):
        if BASELINE:self.skipTest("candidate negative cases")
        self.native_buy();c=self.h.c;s=c.symbol;before=self.members();m=c.buy.native_us_terminal_cash
        mark=self.terminal()
        before_gets=len(self.calls)
        for forged in ((lambda:True,lambda:True),(self.cadence,self.driver)):
            denied=self.rt.refresh_pb1_balance_source(read_balance=lambda scope:self.fail("unowned source read"),_owned_admission=forged)
            self.assertEqual("BALANCE_SESSION_FENCED",denied.source_status)
        self.assertEqual("BALANCE_SESSION_FENCED",self.cadence.step(self.driver))
        self.assertEqual(before_gets,len(self.calls));self.assertEqual(before,self.members())
        with self.engine.connect() as db:
            receipts=db.execute(sa.select(self.g.receipts.c.digest).where(self.g.receipts.c.attempt_id=="a",
                self.g.receipts.c.digest!=mark["receipt_digest"])).scalars().all()
        self.assertEqual(1,len(receipts))
        for changes in ({"receipt_digest":receipts[0]},{"account":"foreign"},{"proof_digest":"f"*64},{"writer_term":2},{"source_digest":"e"*64}):
            with self.engine.begin() as db:db.execute(m.update().values(**changes))
            self.step_balance()
            self.assertNotIn(s,self.rt._workset.pb1_holdings);self.assertEqual(before,self.members())
            self.assertIsNone(self.cadence.snapshot_hint(s));self.assertEqual(1,c.count(self.g.dispatch_journal))
            with self.engine.begin() as db:db.execute(m.update().values(**mark))
        # Coherent new marker body+digest still cannot replace the exact
        # original atomic journal, even after an independent owner restart.
        from trader.compact_core_v4.settlement_inbox import _digest
        body=dict(mark["proof_body"]);body["proof"]=dict(body["proof"],source_digest="e"*64)
        with self.engine.begin() as db:db.execute(m.update().values(proof_body=body,proof_digest=_digest(body),source_digest="e"*64))
        self.restart_owned();self.step_balance()
        self.assertNotIn(s,self.rt._workset.pb1_holdings);self.assertEqual(before,self.members())
        self.assertIsNone(self.cadence.snapshot_hint(s));self.assertEqual(1,c.count(self.g.dispatch_journal))
        with self.engine.begin() as db:db.execute(m.update().values(**mark))
        # Legacy assertion/exact journal alone cannot be reclassified.
        with self.engine.begin() as db:db.execute(m.delete())
        self.step_balance()
        self.assertNotIn(s,self.rt._workset.pb1_holdings);self.assertEqual(before,self.members())
        self.assertIsNone(self.cadence.snapshot_hint(s));self.assertEqual(1,c.count(self.g.dispatch_journal))
        with self.engine.begin() as db:db.execute(m.insert().values(**mark))
        self.witness_new();self.step_balance()
        self.until(lambda:s in self.rt._workset.pb1_holdings)
        self.assertEqual((set(c.held)|{s},(4*(self.n+1),4)),self.members())
        self.assertEqual(1,c.count(self.g.dispatch_journal))
        print("US_OWNED_HOLDING_NEGATIVES",dict(load=self.n,partial_wrong_scope_digest_term_source_body_restart_and_legacy=7,
            denied=7,restored_admitted=1,duplicates=0),flush=True)

    def test_actual_owner_revoked_after_lane_mutation_rolls_back(self):
        if BASELINE:self.skipTest("candidate only")
        self.native_buy();c=self.h.c;s=c.symbol;before=self.members();self.terminal();self.witness_new()
        from threading import Event
        import trader.compact_core_v4.us_new_holding_admission as admission
        entered=Event();release=Event();calls=[]
        original=admission.current_native_holding
        def late(*args,**kwargs):
            calls.append(1)
            if len(calls)==2:
                # The lane INSERT/UPDATE is in flight, not committed.
                entered.set();self.assertTrue(release.wait(10))
            return original(*args,**kwargs)
        with patch.object(admission,"current_native_holding",side_effect=late):
            try:
                self.advance(10);self.assertTrue(entered.wait(10))
                self.assertEqual("STOP_PENDING",self.driver.stop(timeout=0).status)
                self.assertEqual(before,self.members())
                self.assertNotIn(s,self.rt._workset.pb1_holdings)
            finally:release.set()
            self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.assertEqual(before,self.members());self.assertNotIn(s,self.rt._workset.pb1_holdings)
        self.assertIsNone(self.cadence.snapshot_hint(s));self.assertEqual(1,c.count(self.g.dispatch_journal))
        self.restart_owned();self.step_balance()
        self.until(lambda:s in self.rt._workset.pb1_holdings)
        self.assertEqual((set(c.held)|{s},(4*(self.n+1),4)),self.members())
        print("US_OWNED_HOLDING_REVOKED",dict(load=self.n,revoked_after_lane_mutation=True,
            rollback=True,new_owner_admission=True,duplicates=0),flush=True)

    def test_contended_writer_no_lane_wait_or_partial_activation(self):
        if BASELINE:self.skipTest("candidate only")
        self.native_buy();c=self.h.c;s=c.symbol;before=self.members();self.terminal();self.witness_new()
        import trader.compact_core_v4.us_new_holding_admission as admission
        original=admission._admit;codes=[];timings=[];lane_free=[];writer_free=[];attempted=[];statuses=[]
        key=self.rt._inbox.key(self.scope,Lane.PB1_PROTECTION)
        busy="US_PB1_ROSTER_RETRYABLE_LOCK_BUSY"
        def error(ctx):
            code=getattr(ctx.original_exception,"pgcode",None)
            if code is not None:codes.append((code,ctx.statement or ""))
        def unchanged():
            self.assertNotIn(s,self.rt._workset.pb1_holdings);self.assertEqual(before,self.members())
            self.assertIsNone(self.cadence.snapshot_hint(s))
            self.assertEqual(1,c.count(self.g.dispatch_journal))
        def contend_writer(*args,**kwargs):
            attempted.append("writer")
            with self.engine.begin() as blocker:
                self.g._locked(blocker,self.g.writer,dict(market="US",account=c.account),"term")
                started=monotonic();status=original(*args,**kwargs);timings.append(monotonic()-started)
                statuses.append(status)
                with self.engine.begin() as probe:
                    row=probe.execute(sa.select(self.rt._inbox.lanes.c.capacity).where(
                        self.rt._inbox.lanes.c.key==key).with_for_update(nowait=True)).scalar_one()
                    lane_free.append(row==before[1][0])
                return status
        def contend_lane(*args,**kwargs):
            attempted.append("lane")
            with self.engine.begin() as blocker:
                blocker.execute(sa.select(self.rt._inbox.lanes).where(
                    self.rt._inbox.lanes.c.key==key).with_for_update()).one()
                started=monotonic();status=original(*args,**kwargs);timings.append(monotonic()-started)
                statuses.append(status)
                with self.engine.begin() as probe:
                    row=probe.execute(sa.select(self.g.writer.c.term).where(
                        self.g.writer.c.market=="US",self.g.writer.c.account==c.account).with_for_update(nowait=True)).scalar_one()
                    writer_free.append(row==self.rt._writer_term)
                return status
        sa.event.listen(self.engine,"handle_error",error)
        try:
            n=len(self.calls)
            with patch.object(admission,"_admit",side_effect=contend_writer):
                self.step_balance()
            self.assertEqual(["writer"],attempted);self.assertEqual([True],lane_free)
            self.assertEqual([busy],statuses)
            self.assertTrue(any(code=="55P03" and "cc_v4_iso_writer" in sql for code,sql in codes))
            self.assertEqual(n+1,len(self.calls));unchanged()
            self.hold_wave((c.held[0],))
            with patch.object(admission,"_admit",side_effect=contend_lane):
                self.step_balance()
            self.assertEqual(["writer","lane"],attempted);self.assertEqual([True],writer_free)
            self.assertEqual([busy,busy],statuses)
            self.assertTrue(any(code=="55P03" and "cc_v4_iso_decision_lane" in sql for code,sql in codes))
            self.assertEqual(n+2,len(self.calls));unchanged()
            self.hold_wave((c.held[0],))
            # Natural protection workers may still hold the lane. A future
            # original account cadence, not a same-proof retry, is required.
            # Bound the virtual horizon/GET count and require the only allowed
            # intervening status to be exact 55P03 contention.
            fresh_tries=0
            for _ in range(3):
                self.step_balance();fresh_tries+=1
                actual=dict(self.cadence.health()["new_holding_admissions"])[s]
                if actual=="US_NEW_HOLDING_PROTECTION_ADMITTED":break
                self.assertEqual(busy,actual);unchanged()
            self.assertEqual("US_NEW_HOLDING_PROTECTION_ADMITTED",actual)
            self.assertEqual(n+2+fresh_tries,len(self.calls))
        finally:sa.event.remove(self.engine,"handle_error",error)
        self.assertTrue(all(t<1. for t in timings))
        self.until(lambda:s in self.rt._workset.pb1_holdings)
        self.assertEqual((set(c.held)|{s},(4*(self.n+1),4)),self.members())
        self.assertIsNotNone(self.cadence.snapshot_hint(s))
        self.assertEqual(1,c.count(self.g.dispatch_journal))
        print("US_OWNED_HOLDING_BUSY_WRITER",dict(load=self.n,sqlstate55P03=True,lane_available=True,
            elapsed_ms=timings[0]*1000,healthy_sibling=True,retry_admitted=True,duplicates=0,
            two_stage_writer_lane=True,writer_available=True,fresh_cadences=fresh_tries,
            lane_elapsed_ms=timings[1]*1000,exact_busy_statuses=statuses),flush=True)

    def test_first_owned_holding_needs_explicit_lane_quota(self):
        if BASELINE:self.skipTest("candidate only")
        self.n=0;self.native_buy();c=self.h.c;s=c.symbol;self.terminal();self.witness_new()
        inbox=self.rt._inbox;key=inbox.key(self.scope,Lane.PB1_PROTECTION)
        self.advance(10)
        self.until(lambda:dict(self.cadence.health()["new_holding_admissions"]).get(s)=="US_NEW_HOLDING_LANE_CAPACITY_UNPROVEN")
        self.assertEqual([],self.calls);self.assertNotIn(s,self.rt._workset.pb1_holdings)
        with self.engine.connect() as db:self.assertIsNone(db.execute(sa.select(inbox.lanes.c.key).where(inbox.lanes.c.key==key)).scalar_one_or_none())
        self.restart_owned(capacity=4);self.step_balance()
        self.until(lambda:s in self.rt._workset.pb1_holdings and self.cadence.snapshot_hint(s) is not None)
        self.assertEqual(({s},(4,4)),self.members());self.assertEqual(1,len(self.calls))
        self.hold_wave((s,));self.assertEqual(1,c.count(self.g.dispatch_journal))
        print("US_OWNED_HOLDING_FIRST",dict(load=0,without_config_gets=0,no_lane=True,
            explicit_quota=4,new_member=1,owned_gets=1,native_hold=True,duplicates=0),flush=True)

    def test_superseded_original_and_precommit_expiry_roll_back(self):
        if BASELINE:self.skipTest("candidate only")
        self.native_buy();c=self.h.c;s=c.symbol;before=self.members();self.terminal();self.witness_new()
        import trader.compact_core_v4.us_new_holding_admission as admission
        from trader.compact_core_v4.balance_poll import IsolatedBalancePoll
        original=admission._admit;superseded=[]
        def newer(*args,**kwargs):
            # Another complete original account GET wins before the lane
            # transaction; old custody source token may not be reused.
            rows=tuple(CustodyRow(k,*v) for k,v in self.provider_rows.items())
            new=IsolatedBalancePoll(self.g,self.source_clock).poll(scope=self.scope,writer_term=1,
                read_balance=lambda scope:witness(scope,self.account,self.source_clock(),rows))
            self.assertEqual("BALANCE_SOURCE_VERIFIED",new.status);superseded.append(new.source_token)
            return original(*args,**kwargs)
        with patch.object(admission,"_admit",side_effect=newer):
            self.step_balance()
        self.assertEqual(1,len(superseded));self.assertNotIn(s,self.rt._workset.pb1_holdings)
        self.assertEqual(before,self.members());self.assertIsNone(self.cadence.snapshot_hint(s))
        fresh=admission.NativeAdmissionContext.fresh;local=admission.NativeAdmissionContext._local_current
        wall=admission.monotonic;checks=[];offset=[0.]
        def expire(ctx,observed):
            checks.append(1)
            if len(checks)==2:
                # Actual lane mutation is uncommitted. Delay the final
                # local ownership check AFTER its arbitrary clock sample,
                # conservatively advance monotonic elapsed and source age.
                local_calls=[]
                def blocked_local(current):
                    local_calls.append(1)
                    if len(local_calls)==2:self.advance(31);offset[0]=31.
                    return local(current)
                with patch.object(admission.NativeAdmissionContext,"_local_current",blocked_local),patch.object(
                        admission,"monotonic",lambda:wall()+offset[0]):
                    return fresh(ctx,observed)
            return fresh(ctx,observed)
        with patch.object(admission.NativeAdmissionContext,"fresh",expire):
            self.advance(10)
            self.until(lambda:self.source_status()=="BALANCE_SOURCE_VERIFIED_BUT_EXPIRED")
        self.assertEqual(2,len(checks));self.assertNotIn(s,self.rt._workset.pb1_holdings)
        self.assertEqual(before,self.members());self.assertIsNone(self.cadence.snapshot_hint(s))
        self.step_balance();self.until(lambda:s in self.rt._workset.pb1_holdings)
        self.assertEqual((set(c.held)|{s},(4*(self.n+1),4)),self.members());self.assertEqual(1,c.count(self.g.dispatch_journal))
        print("US_OWNED_HOLDING_SOURCE_NEGATIVES",dict(load=self.n,superseded=1,precommit_expiry=1,rollback=True,
            fresh_retry_admitted=1,duplicates=0),flush=True)

# Avoid repeating inherited cadence tests in this dedicated suite.
for _name in dir(native.NativeBalanceCadence):
    if _name.startswith("test_"):setattr(OwnedSettledUSHolding,_name,None)
