"""Actual terminal partial SELL → independent owned native cash source."""
from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
from datetime import timedelta
from unittest.mock import patch
from threading import Event
import sqlalchemy as sa
from test_owned_intraday_sell_cash_baseline import IntradaySellCashBaseline
from test_owned_native_balance_cadence import us
from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
from trader.compact_core_v4.owned_intraday_sell_cash import OwnedIntradaySellCashSource
from trader.compact_core_v4.recovery_sources import OriginalBook,OriginalOrder,order_rows_digest
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.buy_cash_gate import _micros


class IntradaySellCashWorkerCandidate(IntradaySellCashBaseline):

    def configured(self):
        from threading import current_thread
        from trader.compact_core_v4.owned_intraday_sell_cash import OwnedIntradaySellCashAccount
        init=IsolatedOwnedNativeBalanceCadence.__init__;self.sell_cash_book_calls=0;self.sell_cash_account_calls=0
        self.mode="valid";self.book_clock=[0.];self.source_entered=Event();self.source_release=Event()
        self.addCleanup(self.source_release.set)
        def configured(obj,**kw):
            actual_balance=kw["read_balance"];regular_clock=kw["clock"]
            def clock():
                owner=getattr(obj,"_owner",None)
                return self.book_clock[0] if owner is not None and owner._threads.get("native_sell_cash_book") is current_thread() else regular_clock()
            def book(scope):
                self.sell_cash_book_calls+=1
                stamp=self.source_clock()
                rows=(OriginalOrder(self.h.symbols[0],"NASD","299","SELL",5,5,0,0,Decimal("480.00")),)
                result=OriginalBook("US",self.account,self.scope.trading_date,stamp,"kis_authenticated_order_book",True,
                    "owned-intraday-sell-book",2,True,True,True,True,True,rows,order_rows_digest(rows))
                if self.mode=="unavailable":raise RuntimeError("native book unavailable")
                if self.mode=="blocked":
                    self.source_entered.set()
                    if not self.source_release.wait(20):raise RuntimeError("fixture blocked source timeout")
                return result
            def account(scope):
                self.sell_cash_account_calls+=1
                if self.mode=="account_blocked":
                    self.source_entered.set()
                    if not self.source_release.wait(20):raise RuntimeError("fixture blocked account timeout")
                balance=actual_balance(scope)
                spendable=Decimal("979.25")
                digest=sha256((balance.rows_sha256+"|USD|"+str(spendable)).encode()).hexdigest()
                broker=FinalBrokerSnapshot(scope,balance.observed_at,digest,True,True,"USD",spendable,
                    tuple(FinalBrokerHolding(r.symbol,r.holding,r.orderable) for r in balance.rows))
                if self.mode=="bad_cash":broker=replace(broker,source_digest="c"*64)
                return OwnedIntradaySellCashAccount(balance,broker)
            init(obj,**dict(kw,clock=clock),read_sell_book=book,read_sell_cash=account)
        with patch.object(IsolatedOwnedNativeBalanceCadence,"__init__",configured):
            self.prepare("US",block_balance=False,seed_debt=False)
        self.until(lambda:self.cadence.health()["sell_book_due_monotonic"] is not None)

    def book_due(self,status,advance=5):
        self.book_clock[0]+=advance
        self.until(lambda:self.cadence.health()["sell_book_status"]==status
            and self.cadence.health()["sell_book_due_monotonic"]>self.book_clock[0])

    def full_partial(self):
        h=self.h;symbol=h.symbols[0]
        self.advance(1);self.verified(1);self.hold_wave(self.healthy)
        self.book_due("NO_ELIGIBLE_TERMINAL_SELL",1)
        identity=self.native_soft_sell(symbol)
        self.receipt_partial_sell(identity,symbol,2)
        with self.lock:self.provider_rows[symbol]=(8,0)
        self.advance(5)
        self.until(lambda:len(self.calls)==2 and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
        self.book_due("NO_ELIGIBLE_TERMINAL_SELL")
        self.assertEqual(0,self.sell_cash_book_calls);self.assertTrue(self.cash_state()[0]["uncertain"])
        self.receipt_partial_sell(identity,symbol,5)
        with self.lock:self.provider_rows[symbol]=(5,5)
        return symbol

    def test_actual_owned_sell_cash(self):
        self.configured();h=self.h;c=h.c;original=self.rt.verified_workset
        symbol=self.full_partial();self.mode="bad_cash";self.book_due("SELL_BOOK_READY");self.advance(5)
        self.until(lambda:len(self.calls)==3 and self.cadence.health()["sell_cash_status"]=="SELL_CASH_ORIGINAL_SOURCE_UNPROVEN"
            and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
        self.assertEqual(1,self.sell_cash_book_calls);self.assertEqual(1,self.sell_cash_account_calls)
        self.assertEqual((5,5,False),self.position_state(symbol))
        cash,j=self.cash_state();self.assertTrue(cash["uncertain"]);self.assertEqual(0,j)
        self.assertEqual(0,c.count(c.buy.reserved));self.assertEqual(1,len(h.fake.requests))
        self.mode="valid";self.book_due("SELL_BOOK_READY",10);self.advance(10)
        self.until(lambda:len(self.calls)==4 and self.cadence.health()["sell_cash_status"]=="SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY")
        fresh,j=self.cash_state();self.assertEqual((False,1,979250000),(fresh["uncertain"],j,fresh["spendable_micros"]))
        self.assertEqual(2,self.sell_cash_book_calls);self.assertEqual(2,self.sell_cash_account_calls)
        self.book_due("NO_ELIGIBLE_TERMINAL_SELL",10)
        self.advance(10);self.until(lambda:len(self.calls)==5 and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
        self.assertEqual(2,self.sell_cash_book_calls);self.assertEqual((fresh,j),self.cash_state())
        self.assertEqual(5,self.cadence.health()["native_callbacks"])
        hp=self.update_holdings(symbol);self.hold_wave(self.healthy)
        h.socket.incoming.append(c.native_packet(c.symbol,c.now-timedelta(seconds=1),c.quote.last,c.quote.bid,c.quote.ask))
        quote=lambda:h.gate.read(c.us,c.symbol,now=c.now,max_source_age=timedelta(seconds=5),
            max_observed_age=timedelta(seconds=5),require_two_sided=True)
        self.until(lambda:quote() is not None);c.inputs["quote"]=quote();c.inputs["cash_snapshot_id"]=fresh["snapshot_id"]
        self.assertEqual(("QUEUED",),self.rt.offer_bars(((c.item.bar,c.item.window),)))
        claim=self.rt.claim_next(Lane.ENTRY,term=1).claim;self.assertIsNotNone(claim)
        self.assertEqual(original,self.rt.verified_workset)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",c.reserve(self.rt,claim,c.policy))
        _,_,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=c.symbol,style=c.inputs["style"],
            now=c.now,final_qty=2,**c.policy)
        with c.engine.connect() as db:
            rows=db.execute(sa.select(c.g.custody.c.symbol,c.g.custody.c.snapshot_id,c.g.custody.c.revision,
                c.g.custody.c.holding,c.g.custody.c.orderable).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account)).all()
        risk=BuyRiskPreIOProof(admission,fresh["revision"],hp,tuple(sorted(tuple(r) for r in rows)),2,
            _micros(c.inputs["limit_price"],"USD"),True,"fixture-risk",timedelta(seconds=15))
        ident=c.inputs["identity"];checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk)
        permit=self.rt.arm_buy(identity=ident,symbol=c.symbol,attempt_id="a",writer_term=1,
            custody_snapshot_id="snap",cash_snapshot_id=fresh["snapshot_id"],prep_policy=c.policy,entry_style=c.inputs["style"],**checks)
        self.assertIsNotNone(permit)
        transport=us.FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(permit,transport,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_buy_fake(permit,transport,**checks))
        self.assertEqual(["a"],transport.requests)
        self.assertEqual(1,len(h.fake.requests))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)

        print("V4_OWNED_INTRADAY_SELL_CASH",dict(load=self.n,partial_no_book=True,wrong_original_cash_denied=True,
            fresh_native_custody=True,automatic_cash_once=True,original_book_calls=2,account_GETs=5,ordinary_next_poll=True,
            old_membership_unchanged=True,confirmed_native_buy_once=True,duplicate=0),flush=True)


    def test_source_failure_and_stop_rollback(self):
        self.configured();h=self.h;c=h.c;symbol=self.full_partial();self.mode="unavailable"
        self.book_due("SELL_BOOK_SOURCE_UNPROVEN");self.advance(5)
        self.until(lambda:len(self.calls)==3 and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
        self.assertEqual(1,self.sell_cash_book_calls);self.assertEqual(0,self.sell_cash_account_calls)
        self.assertTrue(self.cash_state()[0]["uncertain"])
        self.mode="valid";self.book_due("SELL_BOOK_READY",10)
        entered=Event();release=Event()
        def hook(conn,cursor,statement,params,context,many):
            if statement.lstrip().lower().startswith("update") and c.buy.cash.name.lower() in statement.lower() and "owned-sell-cash-" in str(params):
                entered.set()
                if not release.wait(10):raise RuntimeError("fixture release timeout")
        sa.event.listen(self.engine,"after_cursor_execute",hook)
        try:
            self.advance(10);self.assertTrue(entered.wait(10))
            self.assertEqual("STOP_PENDING",self.driver.stop(timeout=.1).status)
        finally:
            release.set();sa.event.remove(self.engine,"after_cursor_execute",hook)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        cash,j=self.cash_state();self.assertTrue(cash["uncertain"]);self.assertEqual(0,j)
        self.assertEqual(0,c.count(c.buy.reserved));self.assertEqual(1,len(h.fake.requests))
        self.assertEqual(2,self.sell_cash_book_calls);self.assertEqual(1,self.sell_cash_account_calls);self.assertEqual(4,len(self.calls))
        print("V4_OWNED_SELL_CASH_STOP",dict(load=self.n,failed_book_ordinary_GET_continued=True,actual_update=True,
            stop_pending=True,cash_uncertain=True,journal0=True,BUY0=True,duplicates=0),flush=True)

    def test_contradictory_terminal_cash_history(self):
        import os
        from copy import deepcopy
        from trader.compact_core_v4.owned_intraday_sell_cash import _candidate
        from trader.compact_core_v4.settlement_inbox import _digest
        self.configured();h=self.h;c=h.c;symbol=self.full_partial();g=self.g
        old=False
        attempt="sell-partial";rr=g.receipts
        with self.engine.begin() as db:
            original=dict(db.execute(sa.select(rr).where(rr.c.attempt_id==attempt,
                rr.c.body["observation"]["cumulative_qty"].as_integer()==5)).mappings().one())
            body=deepcopy(original["body"]);body["observation"]["account_scope"]="foreign-original-observation-scope"
            digest=_digest(body);aid=db.execute(sa.select(g.attempts.c.action_key).where(g.attempts.c.attempt_id==attempt)).scalar_one()
            self.assertIsNotNone(_candidate(db,self.rt))
            def probe(fn):
                with db.begin_nested() as sp:
                    fn()
                    if old:self.assertIsNotNone(_candidate(db,self.rt))
                    else:self.assertIsNone(_candidate(db,self.rt))
                    sp.rollback()
                self.assertIsNotNone(_candidate(db,self.rt))
            probe(lambda:db.execute(g.actions.update().where(g.actions.c.action_key==aid).values(claim_conflicts=1)))
            probe(lambda:db.execute(g.actions.update().where(g.actions.c.action_key==aid).values(filled_qty_before_attempt=1)))
            known=dict(db.execute(sa.select(g.attempts).where(g.attempts.c.attempt_id==attempt)).mappings().one())
            probe(lambda:db.execute(g.attempts.insert().values(**dict(known,attempt_id="orphan-extra-attempt",
                attempt_no=2,client_order_key="orphan-extra-client"))))
            probe(lambda:db.execute(g.local_no_send.insert().values(attempt_id=attempt,market="US",account=self.account,
                symbol=symbol,epoch=self.scope.epoch,lifecycle="cycle-"+symbol,action_key=aid,client_key=attempt,
                trade_date=self.scope.trading_date,writer_term=1,requested=5,reason="contradictory",
                broker_submit=False,order_http_attempted=False)))
            db.execute(rr.update().where(rr.c.digest==original["digest"]).values(body=body,digest=digest))
        self.book_due("NO_ELIGIBLE_TERMINAL_SELL")
        self.advance(5);self.until(lambda:len(self.calls)==3 and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
        if old:
            self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.cadence.health()["sell_cash_status"])
            self.assertFalse(self.cash_state()[0]["uncertain"]);self.assertEqual(1,self.cash_state()[1])
            self.assertEqual(1,self.sell_cash_book_calls)
        else:
            self.assertEqual("NO_ELIGIBLE_TERMINAL_SELL",self.cadence.health()["sell_cash_status"])
            self.assertTrue(self.cash_state()[0]["uncertain"]);self.assertEqual(0,self.cash_state()[1])
            self.assertEqual(0,self.sell_cash_book_calls)
            with self.engine.begin() as db:
                self.assertIsNotNone(db.execute(sa.select(rr.c.digest).where(rr.c.digest==digest)).scalar_one_or_none())
                db.execute(rr.update().where(rr.c.digest==digest).values(body=original["body"],digest=original["digest"]))
            self.book_due("SELL_BOOK_READY",10);self.advance(10)
            self.until(lambda:len(self.calls)==4 and self.cadence.health()["sell_cash_status"]=="SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY")
            self.assertEqual(1,self.sell_cash_book_calls);self.assertFalse(self.cash_state()[0]["uncertain"]);self.assertEqual(1,self.cash_state()[1])
        self.assertEqual(0,c.count(c.buy.reserved));self.assertEqual(1,len(h.fake.requests))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_SELL_CASH_CONTRADICTORY_HISTORY",dict(load=self.n,old=old,local_faults=4,foreign_receipt_old_cash_commit=old,
            foreign_receipt_fixed_no_source=not old,restored_fresh_cash_once=not old,additional_BUY=0,duplicate=0),flush=True)


    def test_blocked_original_book_keeps_custody_protection_and_receipts(self):
        self.configured();symbol=self.full_partial();self.mode="blocked";self.book_clock[0]+=5
        self.assertTrue(self.source_entered.wait(10))
        self.advance(5)
        self.until(lambda:len(self.calls)==3 and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
        self.assertEqual(0,self.sell_cash_account_calls)
        self.assertEqual((5,5,False),self.position_state(symbol))
        self.update_holdings(symbol);sibling=self.h.symbols[1]
        self.hold_wave((sibling,))
        self.send(sibling,True)
        notice=self.cadence.health()["receipt_notice"];self.receipt(sibling,4)
        self.until(lambda:self.cadence.health()["receipt_notice"]>notice)
        self.assertFalse(self.source_release.is_set())
        with self.lock:self.provider_rows[sibling]=(6,0)
        self.advance(31)
        self.until(lambda:len(self.calls)==4 and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
        self.hold_wave((self.h.symbols[2],))
        self.assertEqual(0,self.sell_cash_account_calls)
        self.source_release.set()
        self.until(lambda:self.cadence.health()["sell_book_status"]=="SELL_BOOK_OWNER_OR_RECEIPT_FENCED")
        self.assertTrue(self.cash_state()[0]["uncertain"]);self.assertEqual(0,self.cash_state()[1])
        self.assertEqual(2,len(set(self.h.fake.requests)))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_SELL_BOOK_INDEPENDENT_PROTECTION_RECEIPT",dict(load=self.n,blocked_book_virtual31s=True,
            ordinary_account_GETs=4,canonical_sibling_hold=True,actual_sibling_sell=True,partial_receipt=4,
            late_original_discarded=True,alternate_account_GETs=0,cash_uncertain=True,duplicates=0),flush=True)

    def test_physical_account_overlap_and_original_book_expiry(self):
        from trader.compact_core_v4.balance_poll import IsolatedBalancePoll
        self.configured();symbol=self.full_partial();self.mode="account_blocked";self.book_due("SELL_BOOK_READY");self.advance(5)
        self.assertTrue(self.source_entered.wait(10))
        poll=IsolatedBalancePoll(self.g,self.source_clock);calls=[]
        def competitor(scope):calls.append(scope);raise AssertionError("physical overlap")
        def denied():
            r=poll.poll(scope=self.scope,writer_term=1,read_balance=competitor)
            self.assertEqual("BALANCE_READ_ACTIVE",r.status)
        denied();self.assertEqual(2,len(self.calls));self.advance(31);denied();self.assertEqual([],calls)
        self.source_release.set()
        self.until(lambda:len(self.calls)==3 and self.cadence.health()["sell_cash_status"]=="SELL_CASH_ORIGINAL_SOURCE_UNPROVEN"
            and self.cadence.health()["status"]=="BALANCE_SOURCE_UNVERIFIED")
        self.assertIsNone(self.cadence.health()["original_observed_at"])
        self.assertTrue(self.cash_state()[0]["uncertain"]);self.assertEqual(0,self.cash_state()[1])
        self.mode="valid";self.book_due("SELL_BOOK_READY",10);self.advance(10)
        self.until(lambda:len(self.calls)==4 and self.cadence.health()["sell_cash_status"]=="SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY")
        self.assertFalse(self.cash_state()[0]["uncertain"]);self.assertEqual(1,self.cash_state()[1])
        self.assertEqual(2,self.sell_cash_book_calls);self.assertEqual([],calls)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_SELL_CASH_PHYSICAL_EXPIRY",dict(load=self.n,competing_GETs=0,blocked_account_virtual31s=True,
            account_lease_expired_unverified=True,fresh_cash_once=True,account_GETs=4,duplicate=0),flush=True)

    def test_old_book_expiry_with_fresh_account_inside_lease(self):
        self.configured();self.full_partial();self.mode="account_blocked";self.book_due("SELL_BOOK_READY")
        # Original book ages 29s before actual account callback starts;
        # actual physical account lease lasts only 2 virtual seconds.
        self.advance(29);self.assertTrue(self.source_entered.wait(10))
        self.advance(2);self.source_release.set()
        self.until(lambda:len(self.calls)==3 and self.cadence.health()["sell_cash_status"]=="SELL_CASH_ORIGINAL_SOURCE_UNPROVEN"
            and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
        self.assertEqual("BALANCE_SOURCE_VERIFIED",self.cadence.health()["status"])
        self.assertTrue(self.cash_state()[0]["uncertain"]);self.assertEqual(0,self.cash_state()[1])
        self.mode="valid";self.book_due("SELL_BOOK_READY",10);self.advance(10)
        self.until(lambda:len(self.calls)==4 and self.cadence.health()["sell_cash_status"]=="SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY")
        self.assertFalse(self.cash_state()[0]["uncertain"]);self.assertEqual(1,self.cash_state()[1])
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_SELL_CASH_OLD_BOOK_FRESH_ACCOUNT",dict(load=self.n,book_age_virtual31s=True,account_lease_virtual2s=True,
            fresh_account_verified=True,expired_book_denied=True,fresh_cash_once=True,duplicate=0),flush=True)

    def test_dedicated_native_terminal_sell_never_ordinary_cash_trigger(self):
        from test_owned_tqqq_health import OwnedTQQQHealth
        from test_tqqq_protection_hold_runtime import TQQQProtectionHold
        from test_balance_poll import witness
        from trader.compact_core_v4.recovery_sources import CustodyRow
        from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
        # Actual dedicated native owner and TP1 20/29, not a fake
        # ordinary row or generic owner string substitution.
        t=TQQQProtectionHold("test_gap_hold_releases_exact_claim_next_quote_sells_once")
        t.setUp();self.addCleanup(t.doCleanups);self.addCleanup(t.tearDown);t.init()
        harness=OwnedTQQQHealth("test_owned_gap_hold_evidence_restart_tamper_then_true_sell")
        self.addCleanup(harness.doCleanups)
        clocks=[0.];regular=[];alternate=[];box=[]
        def ordinary(scope):
            regular.append(scope)
            return witness(scope,t.account,t.now,(CustodyRow("A",10,10),CustodyRow("TQQQ",9,9)))
        def unexpected(scope):alternate.append(scope);raise AssertionError("dedicated ordinary trigger")
        init=IsolatedUSSessionDriver.__init__
        def attach(obj,**kw):
            cadence=IsolatedOwnedNativeBalanceCadence(runtime=t.runtime,read_balance=ordinary,read_sell_book=unexpected,read_sell_cash=unexpected,
                clock=lambda:clocks[0],interval=10,initial_delay=1)
            box.append(cadence);init(obj,**kw,balance_cadence=cadence)
        def evaluate(claim):
            out=t.reserve(claim,str(claim.item.quote.last),attempt="tp1")
            self.assertEqual(20,out.qty);t.dispatch(out);return out
        with patch.object(IsolatedUSSessionDriver,"__init__",attach):
            w,release,claims,outcomes=harness.launch(t,evaluate)
        harness.push(w,t,"53.245")
        harness.wait_status(w,"EXACT_SELL_RESERVATION_LINK")
        self.assertEqual(1,len(outcomes));out=outcomes[0]
        client="TQQQ_INF_V3:tqqq-life:2026-12-23:TP1_DEFENSE";broker="000555"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(t.runtime,out.identity,"TQQQ","tp1",client,broker,"SELL"))
        t.fill(out,client,broker,10,"53.24");t.fill(out,client,broker,20,"53.24")
        with t.engine.connect() as db:
            cash=db.execute(sa.select(t.buy.cash).where(t.buy.cash.c.market=="US",t.buy.cash.c.account==t.account)).mappings().one()
            reserve=db.execute(sa.select(t.g.reservations).where(t.g.reservations.c.attempt_id=="tp1")).mappings().one()
        self.assertTrue(cash["uncertain"]);self.assertTrue(reserve["terminal"]);self.assertEqual(20,reserve["filled"])
        from trader.compact_core_v4.owned_intraday_sell_cash import discover
        self.assertEqual((None,"NO_ELIGIBLE_TERMINAL_SELL"),discover(t.runtime))
        cadence=box[0];w.until(lambda:cadence.health()["next_due_monotonic"] is not None)
        clocks[0]=1.;t.now+=timedelta(seconds=1)
        w.until(lambda:len(regular)==1 and cadence.health()["sell_book_status"]=="NO_ELIGIBLE_TERMINAL_SELL")
        self.assertEqual([],alternate);self.assertEqual(0,cadence.health()["sell_cash_source_callbacks"])
        with t.engine.connect() as db:
            cash_after=db.execute(sa.select(t.buy.cash).where(t.buy.cash.c.market=="US",t.buy.cash.c.account==t.account)).mappings().one()
            cash_journals=db.execute(sa.select(sa.func.count()).select_from(t.buy.sell_cash_refreshes)).scalar_one()
        self.assertTrue(cash_after["uncertain"]);self.assertEqual(0,cash_journals)
        with t.engine.connect() as db:
            cash_after=db.execute(sa.select(t.buy.cash).where(t.buy.cash.c.market=="US",t.buy.cash.c.account==t.account)).mappings().one()
            cash_journals=db.execute(sa.select(sa.func.count()).select_from(t.buy.sell_cash_refreshes)).scalar_one()
        self.assertTrue(cash_after["uncertain"]);self.assertEqual(0,cash_journals)
        release.set();self.assertEqual("STOPPED",w.driver.stop(timeout=10).status)
        self.assertEqual(1,t.count(t.g.dispatch_journal))
        print("V4_DEDICATED_SELL_CASH_NOT_ORDINARY",dict(native_TQQQ_TP1=20,terminal=True,remaining=9,ordinary_GETs=1,
            dedicated_trigger_GETs=0,cash_remains_uncertain=True,duplicate=0),flush=True)

    def test_durable_credential_mismatch_rolls_back_cash(self):
        self.configured();symbol=self.full_partial()
        reg=self.coordinator.registry;cf=self.coordinator.fingerprint
        key=reg.credentials.c.fingerprint==cf
        with self.engine.begin() as db:
            original=db.execute(sa.select(reg.credentials.c.token).where(key)).scalar_one()
            db.execute(reg.credentials.update().where(key).values(token="foreign-credential-synthetic"))
        try:
            self.book_due("SELL_BOOK_DURABLE_OWNER_UNPROVEN")
            self.assertEqual(0,self.sell_cash_book_calls)
        finally:
            with self.engine.begin() as db:db.execute(reg.credentials.update().where(key).values(token=original))
        self.book_due("SELL_BOOK_READY",10)
        changed=Event()
        def hook(conn,cursor,statement,params,context,many):
            if statement.lstrip().lower().startswith("update") and self.h.c.buy.cash.name.lower() in statement.lower() and "owned-sell-cash-" in str(params):
                with self.engine.begin() as db:db.execute(reg.credentials.update().where(key).values(token="foreign-credential-synthetic"))
                changed.set()
        sa.event.listen(self.engine,"after_cursor_execute",hook)
        try:
            self.advance(5)
            self.until(lambda:len(self.calls)==3 and self.cadence.health()["sell_cash_status"]=="SELL_CASH_ORIGINAL_EVIDENCE_UNPROVEN")
            self.assertTrue(changed.is_set());self.assertEqual((5,5,False),self.position_state(symbol))
            cash,j=self.cash_state();self.assertTrue(cash["uncertain"]);self.assertEqual(0,j)
        finally:
            sa.event.remove(self.engine,"after_cursor_execute",hook)
            with self.engine.begin() as db:db.execute(reg.credentials.update().where(key).values(token=original))
        self.book_due("SELL_BOOK_READY",10);self.advance(10)
        self.until(lambda:len(self.calls)==4 and self.cadence.health()["sell_cash_status"]=="SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY")
        self.assertEqual(1,self.cash_state()[1]);self.assertFalse(self.cash_state()[0]["uncertain"])
        self.assertEqual(2,self.sell_cash_book_calls)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_SELL_CASH_CREDENTIAL_ROLLBACK",dict(load=self.n,revoked_owner_book_calls0=True,actual_after_update_mismatch=True,
            cash_rollback=True,corrected_fresh_once=True,original_book_calls=2,account_GETs=4,duplicate=0),flush=True)

    def test_slow_book_discovery_never_holds_physical_balance(self):
        from trader.compact_core_v4 import owned_intraday_sell_cash as module
        self.configured();symbol=self.full_partial()
        actual=module.discover;entered=Event();release=Event()
        def delayed(rt):
            entered.set()
            if not release.wait(10):raise RuntimeError("fixture delayed prefilter")
            return actual(rt)
        try:
            with patch.object(module,"discover",delayed):
                self.book_clock[0]+=5;self.assertTrue(entered.wait(10))
                self.advance(5)
                self.until(lambda:len(self.calls)==3 and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
                self.assertEqual(0,self.sell_cash_book_calls)
                self.update_holdings(symbol);self.hold_wave((self.h.symbols[1],))
                release.set()
                self.until(lambda:self.cadence.health()["sell_book_status"]=="SELL_BOOK_READY")
        finally:release.set()
        self.advance(10)
        self.until(lambda:len(self.calls)==4 and self.cadence.health()["sell_cash_status"]=="SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY")
        self.assertFalse(self.cash_state()[0]["uncertain"]);self.assertEqual(1,self.cash_state()[1])
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_SELL_BOOK_SLOW_DB_PREFILTER",dict(load=self.n,book_discovery_blocked=True,ordinary_balance_GET=True,
            sibling_canonical_hold=True,fresh_cash_once=True,duplicate=0),flush=True)

    def test_timed_same_input_owned_cash(self):
        from time import perf_counter
        total=perf_counter();self.configured();symbol=self.full_partial()
        begin=perf_counter();self.book_due("SELL_BOOK_READY");self.advance(5)
        self.until(lambda:len(self.calls)==3 and self.cadence.health()["sell_cash_status"]=="SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY")
        finished=perf_counter();cash,j=self.cash_state()
        self.assertEqual((False,1,979250000),(cash["uncertain"],j,cash["spendable_micros"]))
        self.assertEqual((5,5,False),self.position_state(symbol));self.assertEqual(3,len(self.calls))
        self.assertEqual(1,self.sell_cash_book_calls);self.assertEqual(1,self.sell_cash_account_calls)
        self.assertEqual(1,len(self.h.fake.requests))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_SELL_CASH_MATCHED_TIMING",dict(load=self.n,arm="owned",cash_ms=(finished-begin)*1000,total_ms=(finished-total)*1000,
            account_GETs=3,quantity=5,cash_micros=979250000,journal=1,manual_fixture_source=False,duplicate=0),flush=True)
