"""Exact owned intraday full hard stop, explicit zero and historical tombstone."""
from dataclasses import replace
from decimal import Decimal
from datetime import timedelta
from copy import deepcopy
from unittest.mock import patch
from threading import Event,current_thread
import sqlalchemy as sa

from test_owned_intraday_sell_cash_baseline import IntradaySellCashBaseline
from test_owned_native_balance_cadence import us
from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
from trader.compact_core_v4.us_owned_zero_custody import OwnedUSZeroBalance,_digest
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.recovery_sources import OriginalBook,OriginalOrder,balance_rows_digest,order_rows_digest
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.buy_cash_gate import _micros


class ComposedZeroTombstone(IntradaySellCashBaseline):
    def configured_zero(self,*,both=False):
        init=IsolatedOwnedNativeBalanceCadence.__init__;self.zero_book_calls=0;self.book_clock=[0.];self.zero_mode="valid";self.mixed_rows=None;self.mixed_cash_calls=0
        self.book_entered=Event();self.book_release=Event();self.addCleanup(self.book_release.set)
        def configured(obj,**kw):
            normal_clock=kw["clock"];ordinary=kw["read_balance"]
            def clock():
                owner=getattr(obj,"_owner",None)
                return self.book_clock[0] if owner is not None and owner._threads.get("native_sell_cash_book") is current_thread() else normal_clock()
            def book(scope):
                self.zero_book_calls+=1;symbol=self.h.symbols[0]
                e=self.mixed_rows or (OriginalOrder(symbol,"NASD","200","SELL",10,10,0,0,Decimal("930.00")),)
                b=OriginalBook("US",self.account,self.scope.trading_date,self.source_clock(),"kis_authenticated_order_book",True,
                    "zero-independent-native-book",2,True,True,True,True,True,e,order_rows_digest(e))
                if self.zero_mode=="incomplete":return replace(b,complete=False)
                if self.zero_mode=="blocked":
                    self.book_entered.set()
                    if not self.book_release.wait(20):raise RuntimeError("fixture blocked book timeout")
                return b
            def cash_account(scope):
                from trader.compact_core_v4.owned_intraday_sell_cash import OwnedIntradaySellCashAccount
                from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
                from hashlib import sha256
                self.mixed_cash_calls+=1;a=ordinary(scope);amount=Decimal("1800.13")
                digest=sha256((a.rows_sha256+"|USD|"+str(amount)).encode()).hexdigest()
                return OwnedIntradaySellCashAccount(a,FinalBrokerSnapshot(scope,a.observed_at,digest,True,True,"USD",amount,
                    tuple(FinalBrokerHolding(r.symbol,r.holding,r.orderable) for r in a.rows)))
            init(obj,**dict(kw,clock=clock),zero_source_enabled=True,read_sell_book=book,read_sell_cash=cash_account if both else None)
        with patch.object(IsolatedOwnedNativeBalanceCadence,"__init__",configured):
            self.prepare("US",block_balance=False,seed_debt=False)
        self.until(lambda:self.cadence.health()["sell_book_due_monotonic"] is not None)

    def book_due(self,status,advance=5):
        self.book_clock[0]+=advance
        self.until(lambda:self.cadence.health()["sell_book_status"]==status
            and self.cadence.health()["sell_book_due_monotonic"]>self.book_clock[0])

    def full_zero(self):
        h=self.h;symbol=h.symbols[0]
        self.advance(1);self.verified(1);self.hold_wave(self.healthy)
        self.book_due("NO_ELIGIBLE_TERMINAL_SELL",1)
        self.send(symbol,True);self.receipt(symbol,4);self.receipt(symbol,10)
        with self.lock:self.provider_rows[symbol]=(0,0)
        return symbol

    def test_current_owned_explicit_zero_composed(self):
        self.configured_zero();h=self.h;c=h.c;frozen=self.rt.verified_workset;symbol=self.full_zero()
        def omitted(a):
            rows=tuple(r for r in a.rows if r.symbol!=symbol)
            return replace(a,rows=rows,rows_sha256=balance_rows_digest(rows))
        def wave(n,callback=None):
            self.source_override=callback;self.advance(10)
            self.until(lambda:len(self.calls)==n and self.source_status()=="BALANCE_SOURCE_VERIFIED"
                and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
            self.assertIsNone(self.cadence.snapshot_hint(symbol))
        self.zero_mode="incomplete";self.book_due("SELL_BOOK_SOURCE_UNPROVEN");wave(2)
        self.assertEqual((0,0,True),self.position_state(symbol))
        self.zero_mode="valid";self.book_due("SELL_BOOK_READY",10);wave(3,omitted)
        self.assertEqual((0,0,True),self.position_state(symbol))
        reg=self.coordinator.registry;sup=self.bridge._supervisor;key=reg.key(sup.owner.scope)
        q=sa.select(reg.owners).where(reg.owners.c.key==key)
        self.book_due("SELL_BOOK_READY",10)
        with self.engine.begin() as lock:
            original=dict(lock.execute(q.with_for_update()).mappings().one())
            wave(4);self.assertEqual((0,0,True),self.position_state(symbol))
            self.assertIsNotNone(self.cadence.snapshot_hint(h.symbols[1]))
        self.book_due("SELL_BOOK_READY",10)
        with self.engine.begin() as db:
            db.execute(reg.owners.update().where(reg.owners.c.key==key).values(token="foreign-synthetic-token"))
        try:
            wave(5);self.assertEqual((0,0,True),self.position_state(symbol))
        finally:
            with self.engine.begin() as db:db.execute(reg.owners.update().where(reg.owners.c.key==key).values(token=original["token"]))
        self.book_due("SELL_BOOK_READY",10)
        cf=self.coordinator.fingerprint;cred=sa.select(reg.credentials).where(reg.credentials.c.fingerprint==cf)
        with self.engine.begin() as db:
            original_cred=db.execute(cred).mappings().one()["token"]
            db.execute(reg.credentials.update().where(reg.credentials.c.fingerprint==cf).values(token="foreign-credential-synthetic"))
        try:
            wave(6);self.assertEqual((0,0,True),self.position_state(symbol))
        finally:
            with self.engine.begin() as db:db.execute(reg.credentials.update().where(reg.credentials.c.fingerprint==cf).values(token=original_cred))
        self.book_due("SELL_BOOK_READY",10);wave(7);self.assertEqual((0,0,False),self.position_state(symbol))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.cadence.health()["zero_custody_status"])
        self.assertTrue(self.cash_state()[0]["uncertain"]);self.assertEqual(0,self.cash_state()[1])
        self.assertEqual(0,self.cadence.health()["sell_cash_source_callbacks"])
        self.book_due("NO_ELIGIBLE_TERMINAL_SELL",10);wave(8)
        self.assertEqual(6,self.zero_book_calls)
        self.book_due("NO_ELIGIBLE_TERMINAL_SELL",10);wave(9,omitted)
        from trader.compact_core_v4.us_owned_zero_custody import verify_closed_member
        with self.engine.begin() as db:
            self.g._locked(db,self.g.writer,dict(market="US",account=self.account),"term")
            p=self.g.balance_poll_state
            source=db.execute(sa.select(p).where(p.c.market=="US",p.c.account==self.account)).mappings().one()
            from trader.compact_core_v4.recovery_sources import CustodyRow
            native=tuple(CustodyRow(*r) for r in source["verified_roster"]["rows"])
            before=next(p for p in frozen.holding_proof.proven if p.symbol==symbol)
            self.assertFalse(verify_closed_member(db,self.rt,before,source,native))
        self.book_due("NO_ELIGIBLE_TERMINAL_SELL",10);wave(10);self.assertEqual(6,self.zero_book_calls)
        current=verify_holdings(scope=c.us,
            broker_rows=tuple(BrokerHolding(c.us,s,0 if s==symbol else 10,0 if s==symbol else 10) for s in h.symbols),
            ledger_rows=tuple(OwnershipWitness(c.us,s,"US_STANDARD","cycle-"+s,10) for s in h.symbols if s!=symbol),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.assertTrue(current.account_proven);self.assertFalse(current.blocked)
        self.assertNotIn(symbol,current.pb1_symbols);self.assertIn(symbol,self.rt.verified_workset.holding_proof.pb1_symbols)
        h.hp=current
        for held,(a,risk,runner) in h.witnesses.items():
            if held!=symbol:a["holdings"]=current
        c.policy=c.policy|dict(holdings=current,snapshot_at=c.now,projected_risk=c.policy["projected_risk"]|{"snapshot_at":c.now.isoformat()})
        self.hold_wave(tuple(s for s in self.healthy if s!=symbol))
        h.socket.incoming.append(c.native_packet(c.symbol,c.now-timedelta(seconds=1),c.quote.last,c.quote.bid,c.quote.ask))
        quote=lambda:h.gate.read(c.us,c.symbol,now=c.now,max_source_age=timedelta(seconds=5),
            max_observed_age=timedelta(seconds=5),require_two_sided=True)
        self.until(lambda:quote() is not None);c.inputs["quote"]=quote()
        self.assertEqual(("QUEUED",),self.rt.offer_bars(((c.item.bar,c.item.window),)))
        claim=self.rt.claim_next(Lane.ENTRY,term=1).claim;self.assertIsNotNone(claim)
        self.assertEqual("CASH_UNPROVEN",c.reserve(self.rt,claim,c.policy));self.assertEqual(0,c.count(c.buy.reserved))
        proof=self.original_cash_source(symbol,10,"200",Decimal("93.00"))
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_sell_cash(proof))
        self.assertEqual("SELL_CASH_ALREADY_APPLIED",self.rt.refresh_sell_cash(proof))
        fresh,j=self.cash_state();self.assertEqual((False,1,1429750000),(fresh["uncertain"],j,fresh["spendable_micros"]))
        c.inputs["cash_snapshot_id"]=fresh["snapshot_id"]
        g=self.g
        physical=dict(market="US",account=self.account,symbol=symbol)
        where=g._where(g.custody,physical)
        with self.engine.begin() as db:
            g._locked(db,g.writer,dict(market="US",account=self.account),"term")
            check=lambda:self.rt._prepared_protection.current(db,current,1)
            self.assertIsNotNone(check())
            row=db.execute(sa.select(g.custody).where(where)).mappings().one()
            source=dict(row["account_source_proof"]);marker=dict(source["closed_member"])
            self.assertEqual(10,marker["initial_qty"]);self.assertEqual(row["revision"],marker["revision"])
            def denied(fn):
                with db.begin_nested() as sp:
                    fn();self.assertIsNone(check());sp.rollback()
                self.assertIsNotNone(check())
            for change in (dict(initial_qty=9),dict(cycle="new-cycle"),dict(book=dict(marker["book"],complete=False)),
                    dict(book=dict(marker["book"],observed_at=(self.source_clock()-timedelta(seconds=60)).isoformat())),
                    dict(terminal_attempt="different-terminal-attempt"),dict(terminal_broker="wrong-broker"),
                    dict(terminal_notional="931.00")):
                bad=dict(marker,**change);data=dict(source,closed_member=bad,closed_member_digest=_digest(bad))
                denied(lambda:db.execute(g.custody.update().where(where).values(account_source_proof=data)))
            for field,value in (("symbol","WRONG"),("owner","TQQQ_INFINITE"),("term",2),("epoch","other"),("lifecycle","other-cycle")):
                bad=dict(source,**{field:value})
                denied(lambda:db.execute(g.custody.update().where(where).values(account_source_proof=bad)))
            receipt=db.execute(sa.select(g.receipts).where(g.receipts.c.attempt_id=="cad-stop-"+symbol)).mappings().first()
            bad=deepcopy(receipt["body"]);bad["symbol"]="WRONG"
            denied(lambda:db.execute(g.receipts.update().where(g.receipts.c.digest==receipt["digest"]).values(body=bad)))
            denied(lambda:db.execute(g.custody.update().where(where).values(uncertain=True)))
            denied(lambda:db.execute(g.attempts.update().where(g.attempts.c.attempt_id=="cad-stop-"+symbol).values(authoritative=False)))
            denied(lambda:db.execute(g.ack_bindings.insert().values(attempt_id="orphan-zero",market="US",account=self.account,
                symbol=symbol,side="SELL",trade_date=self.scope.trading_date,exchange="NASD",broker_order_no="other-zero",
                client_key="orphan-zero",proof_digest="f"*64)))
            self.assertEqual(0,c.count(c.buy.reserved))
            from trader.compact_core_v4._zero_old_gate import IsolatedPreparedUSProtectionGate as OldGate
            from time import perf_counter
            from statistics import mean,median
            from math import ceil
            old_gate=OldGate(self.rt);samples=[[],[]]
            for index in range(11):
                for new in ((False,True) if index%2==0 else (True,False)):
                    begin=perf_counter()
                    if new:self.assertIsNotNone(check())
                    else:self.assertIsNone(old_gate.current(db,current,1))
                    if index:samples[int(new)].append((perf_counter()-begin)*1000)
            stats=lambda xs:dict(mean=mean(xs),p50=median(xs),p95=sorted(xs)[ceil(.95*len(xs))-1],max=max(xs))
            print("V4_CLOSED_TOMBSTONE_GATE_COST",dict(load=self.n,old_denial=stats(samples[0]),new_exact=stats(samples[1]),
                pairs=10,different_proof_depth=True),flush=True)
        self.assertEqual(frozen,self.rt.verified_workset)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",c.reserve(self.rt,claim,c.policy))
        _,_,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=c.symbol,style=c.inputs["style"],now=c.now,final_qty=2,**c.policy)
        with c.engine.connect() as db:
            rows=db.execute(sa.select(c.g.custody.c.symbol,c.g.custody.c.snapshot_id,c.g.custody.c.revision,
                c.g.custody.c.holding,c.g.custody.c.orderable).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account)).all()
        risk=BuyRiskPreIOProof(admission,fresh["revision"],current,tuple(sorted(tuple(r) for r in rows)),2,
            _micros(c.inputs["limit_price"],"USD"),True,"fixture-risk",timedelta(seconds=15))
        ident=c.inputs["identity"];checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk)
        permit=self.rt.arm_buy(identity=ident,symbol=c.symbol,attempt_id="a",writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id=fresh["snapshot_id"],prep_policy=c.policy,entry_style=c.inputs["style"],**checks)
        self.assertIsNotNone(permit)
        transport=us.FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(permit,transport,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_buy_fake(permit,transport,**checks))
        self.assertEqual(["a"],transport.requests);self.assertEqual(1,len(h.fake.requests))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_COMPOSED_ZERO_TOMBSTONE",dict(load=self.n,full_native_receipt=True,missing_zero_denied=True,
            incomplete_book_denied=True,zero_proven=True,old_membership_unchanged=True,periodic_GETs=len(self.calls),
            original_book_reads=self.zero_book_calls,registry_contention_and_mismatch_denied=True,credential_mismatch_denied=True,ordinary_next_read=True,later_missing_denied=True,manual_cash_once=True,negative_cases=16,buy_fake_once=True,duplicate=0),flush=True)


    def test_zero_book_blocked_keeps_protection_receipts(self):
        self.configured_zero();symbol=self.full_zero();self.zero_mode="blocked";self.book_clock[0]+=5
        self.assertTrue(self.book_entered.wait(10))
        self.advance(5);self.until(lambda:len(self.calls)==2 and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
        self.assertEqual((0,0,True),self.position_state(symbol))
        h=self.h;c=h.c
        hp=verify_holdings(scope=c.us,broker_rows=tuple(BrokerHolding(c.us,s,0 if s==symbol else 10,0 if s==symbol else 10) for s in h.symbols),
            ledger_rows=tuple(OwnershipWitness(c.us,s,"US_STANDARD","cycle-"+s,10) for s in h.symbols if s!=symbol),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        h.hp=hp
        for held,(a,risk,runner) in h.witnesses.items():
            if held!=symbol:a["holdings"]=hp
        sibling=h.symbols[1];self.hold_wave((sibling,))
        # Original fixture hard-codes broker number 200 for every hard
        # stop. Initial terminal zero already owns it. Use distinct actual
        # synthetic original broker identity for this independent SELL.
        with self.engine.connect() as db:
            self.assertEqual("200",db.execute(sa.select(self.g.ack_bindings.c.broker_order_no).where(
                self.g.ack_bindings.c.attempt_id=="cad-stop-"+symbol)).scalar_one())
        reserve=h.reserve_send
        def distinct(claim,attempt,broker,**inputs):
            self.assertEqual("200",broker)
            return reserve(claim,attempt,"201" if claim.item.event.symbol==sibling else broker,**inputs)
        h.reserve_send=distinct
        self.send(sibling,True);ident,attempt=self.sells[sibling]
        with self.engine.connect() as db:
            self.assertEqual("201",db.execute(sa.select(self.g.ack_bindings.c.broker_order_no).where(
                self.g.ack_bindings.c.attempt_id==attempt)).scalar_one())
        notice=self.cadence.health()["receipt_notice"]
        digest=self.rt.receipts.receive(identity=ident,symbol=sibling,attempt_id=attempt,
            observation=us.receipt(ident,attempt,"201","SELL",10,4,"93.00"),authoritative_fill=True)
        self.until(lambda:self.cadence.health()["receipt_notice"]>notice)
        self.assertEqual("APPLIED",self.rt.receipts.drain(digest))
        with self.engine.connect() as db:
            self.assertEqual(4,db.execute(sa.select(self.g.reservations.c.filled).where(
                self.g.reservations.c.attempt_id==attempt)).scalar_one())
        self.assertFalse(self.book_release.is_set())
        with self.lock:self.provider_rows[sibling]=(6,0)
        self.advance(31)
        self.until(lambda:len(self.calls)==3 and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
        self.hold_wave((h.symbols[2],))
        self.book_release.set()
        self.until(lambda:self.cadence.health()["sell_book_status"]=="SELL_BOOK_OWNER_OR_RECEIPT_FENCED")
        self.assertEqual((0,0,True),self.position_state(symbol))
        self.assertTrue(self.cash_state()[0]["uncertain"]);self.assertEqual(0,self.cash_state()[1])
        self.assertEqual(0,self.cadence.health()["sell_cash_source_callbacks"])
        self.assertEqual(2,len(set(h.fake.requests)));self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_COMPOSED_ZERO_BOOK_BLOCKED",dict(load=self.n,blocked_zero_book_virtual31s=True,ordinary_GETs=3,
            valid_sibling_HOLD=True,sibling_hard_stop=True,actual_partial_receipt=4,late_book_discarded=True,
            target_zero_unverified=True,additional_cash_calls=0,duplicate=0),flush=True)

    def test_zero_stop_after_actual_update_composed(self):
        self.configured_zero();h=self.h;symbol=self.full_zero();self.book_due("SELL_BOOK_READY")
        entered=Event();release=Event()
        def hook(conn,cursor,statement,params,context,many):
            if statement.lstrip().lower().startswith("update") and self.g.custody.name.lower() in statement.lower() and "closed_member" in str(params):
                entered.set()
                if not release.wait(10):raise RuntimeError("fixture release timeout")
        sa.event.listen(self.engine,"after_cursor_execute",hook)
        try:
            self.advance(5);self.assertTrue(entered.wait(10))
            self.assertEqual("STOP_PENDING",self.driver.stop(timeout=.1).status)
        finally:
            release.set();sa.event.remove(self.engine,"after_cursor_execute",hook)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.assertEqual((0,0,True),self.position_state(symbol))
        cash,j=self.cash_state();self.assertTrue(cash["uncertain"]);self.assertEqual(0,j)
        self.assertEqual(1,len(h.fake.requests));self.assertEqual(0,h.c.count(h.c.buy.reserved))
        print("V4_COMPOSED_ZERO_STOP_AFTER_UPDATE",dict(load=self.n,actual_update=True,stop_pending=True,zero_unverified=True,
            cash_unverified=True,buy0=True,duplicate=0),flush=True)

    def test_ready_exact_terminal_and_external_pair_denied(self):
        from trader.compact_core_v4.us_owned_zero_custody import OwnedUSZeroBalance
        self.configured_zero();symbol=self.full_zero();self.book_due("SELL_BOOK_READY")
        with self.cadence._guard:
            ready=self.cadence._sell_book_ready
            self.cadence._sell_book_ready=replace(ready,candidate=replace(ready.candidate,attempt="mutated-ready-attempt"))
        self.advance(5)
        self.until(lambda:len(self.calls)==2 and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
        self.assertEqual((0,0,True),self.position_state(symbol))
        self.book_due("SELL_BOOK_READY",10)
        with self.cadence._guard:
            ready=self.cadence._sell_book_ready
            self.cadence._sell_book_ready=None
        # Even an actual captured source object cannot be resubmitted as
        # an external zero bundle: no current owned ready handoff.
        def forged(account):
            return OwnedUSZeroBalance(account,ready.book,ready,self.source_clock(),self.source_clock())
        self.source_override=forged;self.advance(10)
        self.until(lambda:len(self.calls)==3 and self.source_status()=="BALANCE_SOURCE_UNVERIFIED")
        self.assertEqual((0,0,True),self.position_state(symbol))
        self.source_override=None;self.book_due("SELL_BOOK_READY",10);self.advance(10)
        self.until(lambda:len(self.calls)==4 and self.cadence.health()["zero_custody_status"]=="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY")
        self.assertEqual((0,0,False),self.position_state(symbol))
        self.assertTrue(self.cash_state()[0]["uncertain"]);self.assertEqual(0,self.cash_state()[1])
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_ZERO_READY_EXACT_BIND_AND_EXTERNAL_PAIR",dict(load=self.n,changed_ready_attempt_denied=True,external_internal_bundle_denied=True,
            fresh_zero_once=True,manual_cash_still_required=True,duplicate=0),flush=True)

    def test_both_modes_manual_full_zero_cash_boundary(self):
        import os
        from hashlib import sha256
        from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
        from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
        from trader.compact_core_v4.us_sell_cash_refresh import USSellCashProof
        from test_balance_poll import witness
        old=os.getenv("CC_V4_OLD_MIXED_ZERO_CASH")=="1"
        damaged=os.getenv("CC_V4_CORRUPT_ZERO_STATE")=="1"
        self.configured_zero(both=True);h=self.h;c=h.c;zero=self.full_zero();sibling=h.symbols[1]
        frozen=self.rt.verified_workset
        self.book_due("SELL_BOOK_READY");self.advance(5)
        self.until(lambda:len(self.calls)==2 and self.cadence.health()["zero_custody_status"]=="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY")
        self.assertEqual((0,0,False),self.position_state(zero))
        self.assertEqual(0,self.mixed_cash_calls);self.assertTrue(self.cash_state()[0]["uncertain"])
        def holdings(remaining):
            hp=verify_holdings(scope=c.us,
                broker_rows=tuple(BrokerHolding(c.us,s,0 if s==zero else remaining if s==sibling else 10,
                    0 if s==zero else remaining if s==sibling else 10) for s in h.symbols),
                ledger_rows=tuple(OwnershipWitness(c.us,s,"US_STANDARD","cycle-"+s,remaining if s==sibling else 10)
                    for s in h.symbols if s!=zero),broker_snapshot_complete=True,ledger_scope_verified=True)
            self.assertFalse(hp.blocked);h.hp=hp
            for held,(a,risk,runner) in h.witnesses.items():
                if held!=zero:
                    a["holdings"]=hp
                    if held==sibling:a["position"].update(qty=remaining,orderable_qty=remaining)
            c.policy=c.policy|dict(holdings=hp,snapshot_at=c.now,
                projected_risk=c.policy["projected_risk"]|{"snapshot_at":c.now.isoformat()})
            return hp
        holdings(10);self.hold_wave((sibling,))
        ident=self.native_soft_sell(sibling)
        self.receipt_partial_sell(ident,sibling,2);self.receipt_partial_sell(ident,sibling,5)
        with self.lock:self.provider_rows[sibling]=(5,5)
        if damaged:
            with self.engine.begin() as db:
                zero_action=db.execute(sa.select(self.g.reservations.c.action_key).where(self.g.reservations.c.attempt_id=="cad-stop-"+zero)).scalar_one()
                old_state=db.execute(sa.select(self.g.actions.c.action_state).where(self.g.actions.c.action_key==zero_action)).scalar_one()
                self.assertEqual("SATISFIED",old_state)
                db.execute(self.g.actions.update().where(self.g.actions.c.action_key==zero_action).values(action_state="ABANDONED"))
        self.mixed_rows=(OriginalOrder(zero,"NASD","200","SELL",10,10,0,0,Decimal("930.00")),
            OriginalOrder(sibling,"NASD","299","SELL",5,5,0,0,Decimal("480.00")))
        self.book_due("SELL_BOOK_READY" if old else "NO_ELIGIBLE_TERMINAL_SELL",10);self.advance(10)
        self.until(lambda:len(self.calls)==3 and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
        self.assertEqual((5,5,False),self.position_state(sibling))
        if damaged:
            with self.engine.begin() as db:
                self.assertEqual("ABANDONED",db.execute(sa.select(self.g.actions.c.action_state).where(self.g.actions.c.action_key==zero_action)).scalar_one())
                db.execute(self.g.actions.update().where(self.g.actions.c.action_key==zero_action).values(action_state=old_state))
        if old:
            cash,j=self.cash_state();self.assertEqual((False,1,1800130000),(cash["uncertain"],j,cash["spendable_micros"]))
            self.assertEqual(1,self.mixed_cash_calls)
            self.assertEqual(0,c.count(c.buy.reserved))
            self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
            print("V4_PRIOR_MIXED_ZERO_AUTO_CASH",dict(load=self.n,auto_full_zero_indirectly_cleared=True,damaged_zero_claim=damaged,alternate_account_calls=1,buy0=True),flush=True)
            return
        self.assertEqual(0,self.mixed_cash_calls);self.assertEqual(1,self.zero_book_calls)
        cash,j=self.cash_state();self.assertTrue(cash["uncertain"]);self.assertEqual(0,j)
        hp=holdings(5);self.hold_wave(tuple(s for s in h.symbols if s!=zero))
        h.socket.incoming.append(c.native_packet(c.symbol,c.now-timedelta(seconds=1),c.quote.last,c.quote.bid,c.quote.ask))
        quote=lambda:h.gate.read(c.us,c.symbol,now=c.now,max_source_age=timedelta(seconds=5),
            max_observed_age=timedelta(seconds=5),require_two_sided=True)
        self.until(lambda:quote() is not None);c.inputs["quote"]=quote()
        self.assertEqual(("QUEUED",),self.rt.offer_bars(((c.item.bar,c.item.window),)))
        claim=self.rt.claim_next(Lane.ENTRY,term=1).claim;self.assertIsNotNone(claim)
        self.assertEqual("CASH_UNPROVEN",c.reserve(self.rt,claim,c.policy));self.assertEqual(0,c.count(c.buy.reserved))
        from trader.compact_core_v4.recovery_sources import CustodyRow
        now=self.source_clock();balance=witness(self.scope,self.account,now,tuple(CustodyRow(s,*q) for s,q in self.provider_rows.items()))
        book=OriginalBook("US",self.account,self.scope.trading_date,now,"kis_authenticated_order_book",True,
            "mixed-manual-current-day",2,True,True,True,True,True,self.mixed_rows,order_rows_digest(self.mixed_rows))
        amount=Decimal("1800.13")
        broker=FinalBrokerSnapshot(self.scope,now,sha256((balance.rows_sha256+"|USD|"+str(amount)).encode()).hexdigest(),True,True,
            "USD",amount,tuple(FinalBrokerHolding(r.symbol,r.holding,r.orderable) for r in balance.rows))
        self.assertTrue(book.verified(market="US",account_scope=self.account,query_date=self.scope.trading_date,started=now,ended=now))
        self.assertTrue(balance.verified(market="US",account_scope=self.account,epoch=self.scope.epoch,trade_date=self.scope.trading_date,started=now,ended=now))
        orders=FinalOrderSnapshot(self.scope,now,book.rows_sha256,True,
            tuple(FinalOrder(r.symbol,r.exchange,r.order_no,r.side,r.requested,r.filled,r.cancelled,r.open_qty,r.notional) for r in book.rows))
        proof=USSellCashProof(self.scope,cash["snapshot_id"],"mixed-exact-manual-cash",cash["revision"],1,orders,broker)
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_sell_cash(proof))
        self.assertEqual("SELL_CASH_ALREADY_APPLIED",self.rt.refresh_sell_cash(proof))
        fresh,j=self.cash_state();self.assertEqual((False,1,1800130000),(fresh["uncertain"],j,fresh["spendable_micros"]))
        c.inputs["cash_snapshot_id"]=fresh["snapshot_id"]
        self.assertEqual(frozen,self.rt.verified_workset)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",c.reserve(self.rt,claim,c.policy))
        _,_,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=c.symbol,style=c.inputs["style"],now=c.now,final_qty=2,**c.policy)
        with c.engine.connect() as db:
            rows=db.execute(sa.select(c.g.custody.c.symbol,c.g.custody.c.snapshot_id,c.g.custody.c.revision,
                c.g.custody.c.holding,c.g.custody.c.orderable).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account)).all()
        risk=BuyRiskPreIOProof(admission,fresh["revision"],hp,tuple(sorted(tuple(r) for r in rows)),2,
            _micros(c.inputs["limit_price"],"USD"),True,"fixture-risk",timedelta(seconds=15))
        checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk)
        permit=self.rt.arm_buy(identity=c.inputs["identity"],symbol=c.symbol,attempt_id="a",writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id=fresh["snapshot_id"],prep_policy=c.policy,entry_style=c.inputs["style"],**checks)
        self.assertIsNotNone(permit);transport=us.FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(permit,transport,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_buy_fake(permit,transport,**checks))
        self.assertEqual(["a"],transport.requests);self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_MIXED_ZERO_MANUAL_BOUNDARY",dict(load=self.n,zero_and_partial_terminal=True,damaged_zero_claim=damaged,alternate_cash_calls=0,
            original_book_calls=1,ordinary_GETs=3,pre_manual_BUY0=True,manual_full_book_cash_once=True,native_BUY_once=True,duplicate=0),flush=True)

    def test_both_modes_damaged_zero_claim_still_manual(self):
        import os
        with patch.dict(os.environ,{"CC_V4_CORRUPT_ZERO_STATE":"1"}):
            self.test_both_modes_manual_full_zero_cash_boundary()
