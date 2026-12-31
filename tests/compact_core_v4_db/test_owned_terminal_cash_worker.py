"""Actual owned native terminal cash lane, independently blocked sources."""
from datetime import datetime,timedelta
from dataclasses import replace
from decimal import Decimal
from threading import Event,Lock,current_thread
from unittest.mock import patch
import unittest
import os
import sqlalchemy as sa
import test_owned_native_balance_cadence as native
from test_owned_native_balance_cadence import us
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.kr_buy_cash_source import KRBuyFeeWitness
from trader.compact_core_v4.us_buy_cash_source import USBuyFeeWitness
from trader.compact_core_v4.recovery_sources import OriginalBook,OriginalOrder,order_rows_digest
from trader.compact_core_v4.owned_terminal_buy_cash import IsolatedOwnedTerminalBuyCashCadence,OriginalTerminalBookFee


class OwnedTerminalCashWorker(native.NativeBalanceCadence):
    def setUp(self):
        super().setUp()
        self.cash_clock=[0.]
        self.book_entered=Event();self.book_release=Event();self.cash_entered=Event();self.cash_release=Event()
        self.addCleanup(self.book_release.set);self.addCleanup(self.cash_release.set)
        self.book_failed=False;self.full_book=None;self.source_reads=0;self.account_reads=0;self.late_expiry=False;self.late_stop=False;self.historical_stop=False;self.late_lock=False;self.last_book_stamp=None;self.late_us_stop=False;self.late_us_fee_lock=False

    def prepare(self,market,**kw):
        name="IsolatedKRSessionDriver" if market=="KR" else "IsolatedUSSessionDriver"
        real=getattr(native,name)
        def make(**d):
            self.cash_worker=IsolatedOwnedTerminalBuyCashCadence(runtime=d["bridge"]._runtime,
                read_book_fee=self.original_book_fee,read_cash_account=self.original_cash_account,
                interval=10,initial_delay=1,clock=lambda:self.cash_clock[0])
            return real(**d,terminal_cash_cadence=self.cash_worker)
        with patch.object(native,name,side_effect=make):
            super().prepare(market,**kw)
        self.addCleanup(lambda:self.driver.stop(timeout=10));self.addCleanup(self.book_release.set);self.addCleanup(self.cash_release.set)

    def original_book_fee(self,scope,candidate):
        self.assertEqual(self.scope,scope);self.assertEqual("a",candidate.attempt_id)
        self.source_reads+=1
        if self.book_failed:
            self.book_entered.set();self.assertTrue(self.book_release.wait(30))
        stamp=self.source_clock();self.last_book_stamp=stamp
        if self.market=="KR":
            self.assertIsNotNone(self.full_book)
            book=self.full_book
            fee=KRBuyFeeWitness(self.account,self.scope.epoch,candidate.broker_order_no,
                self.scope.trading_date,Decimal(1),"f"*64,True)
        else:
            rows=(OriginalOrder(candidate.symbol,candidate.exchange,candidate.broker_order_no,"BUY",
                candidate.qty,candidate.qty,0,0,candidate.debit),)
            book=OriginalBook("US",self.account,self.scope.trading_date,stamp,"kis_authenticated_order_book",
                True,"cash-worker-original-orders",2,True,True,True,True,True,rows,order_rows_digest(rows))
            fee=USBuyFeeWitness(self.account,self.scope.epoch,self.scope.trading_date,candidate.exchange,
                candidate.broker_order_no,Decimal("0.25"),stamp-timedelta(seconds=19.8) if self.late_us_fee_lock else stamp,"kis_authenticated_order_fee","f"*64,True)
        return OriginalTerminalBookFee(scope,stamp,book if self.book_failed else replace(book,complete=False),fee)

    def original_cash_account(self,scope,candidate):
        self.assertEqual(self.scope,scope);self.account_reads+=1
        self.cash_entered.set();self.assertTrue(self.cash_release.wait(30))
        stamp=self.source_clock()
        with self.lock:rows=tuple(FinalBrokerHolding(s,*q) for s,q in self.provider_rows.items())
        spendable=Decimal(49) if self.market=="KR" else Decimal(500)-candidate.debit-Decimal("0.25")
        return FinalBrokerSnapshot(scope,stamp,"b"*64,True,True,"KRW" if self.market=="KR" else "USD",spendable,rows)

    def partial_no_source(self):
        self.cash_clock[0]+=10
        self.until(lambda:self.cash_worker.health()["status"]=="NO_TERMINAL_BUY"
            and self.cash_worker.health()["next_due_monotonic"]>self.cash_clock[0])
        self.assertEqual((0,0),(self.source_reads,self.account_reads))

    def finish_owned(self):
        buy=self.h.buy if self.market=="KR" else self.h.c.buy
        def state():
            with self.engine.connect() as db:
                row=db.execute(sa.select(buy.reserved).where(buy.reserved.c.attempt_id=="a")).mappings().one()
                n=db.execute(sa.select(sa.func.count()).select_from(buy.cash_refreshes)).scalar_one()
                return (row["filled_qty"],row["terminal"],n)
        self.assertEqual((2,False,0),state())
        self.cash_clock[0]+=15
        self.until(lambda:self.cash_worker.health()["status"]=="TERMINAL_BOOK_FEE_UNPROVEN")
        self.assertEqual((1,0),(self.source_reads,self.account_reads))
        self.assertEqual((2,False,0),state())
        self.book_failed=True;self.cash_clock[0]+=10
        self.assertTrue(self.book_entered.wait(10))
        self.assertEqual("TERMINAL_CASH_OWNER_FENCED",self.cash_worker.step(self.driver))
        self.assertEqual((2,0),(self.source_reads,self.account_reads))
        # Original-book callback is physically separate; healthy native
        # protection is still continuously evaluated while it is blocked.
        self.hold_wave(self.healthy[:1]);self.assertEqual((2,False,0),state())
        self.book_release.set();self.assertTrue(self.cash_entered.wait(10))
        before=len(self.calls);self.advance(10)
        self.until(lambda:self.cadence.health()["status"]=="BALANCE_READ_ACTIVE")
        self.assertEqual(before,len(self.calls));self.assertEqual((2,False,0),state())
        self.hold_wave(self.healthy[:1])
        if self.late_us_stop or self.late_us_fee_lock:
            from time import sleep,monotonic
            self.assertEqual("US",self.market)
            predecessor=os.getenv("CC_V4_US_LATE_OWNER_PREDECESSOR")=="1"
            updated=Event();captured=Event();clock_return=Event();count=[]
            self.addCleanup(clock_return.set);old_gate=self.rt._gate
            def after_final_cash(conn,cursor,statement,parameters,ctx,many):
                if (statement.lstrip().startswith("UPDATE "+buy.cash.name+" SET ")
                        and "snapshot_id=" in statement and "spendable_micros=" in statement):
                    if self.late_us_fee_lock:
                        now=self.last_book_stamp+timedelta(seconds=10.1)
                        self.assertGreaterEqual(now,self.h.c.now)
                        self.h.c.now=self.h.now=now
                    updated.set()
            def second_post_sql_clock():
                stamp=old_gate.clock()
                if updated.is_set() and current_thread().name=="cc-v4-native_terminal_cash":
                    count.append(1)
                    if len(count)==2:
                        captured.set();self.assertTrue(clock_return.wait(10))
                return stamp
            sa.event.listen(self.engine,"after_cursor_execute",after_final_cash)
            try:
                with patch.object(self.rt,"_gate",replace(old_gate,clock=second_post_sql_clock)):
                    self.cash_release.set();self.assertTrue(captured.wait(10))
                    if self.late_us_stop:
                        stopped=self.driver.stop(timeout=.05)
                        self.assertEqual("STOP_PENDING",stopped.status);self.assertIn("native_terminal_cash",stopped.pending)
                        clock_return.set()
                    else:
                        with self.driver._coordinator._lock:
                            begin=monotonic();sleep(.22);clock_return.set();sleep(.02);held=monotonic()-begin
                        self.assertGreaterEqual(held,.2)
                    status=("CASH_COMMITTED_OWNER_FENCED_AFTER_RETURN" if self.late_us_stop else "CASH_REFRESHED") if predecessor else "OWNED_TERMINAL_CASH_SOURCE_FENCED"
                    self.until(lambda:self.cash_worker.health()["status"]==status)
            finally:
                clock_return.set();sa.event.remove(self.engine,"after_cursor_execute",after_final_cash)
            self.assertGreaterEqual(len(count),2)
            if predecessor:
                self.assertEqual((2,True,1),state());self.assertEqual(1,self.cash_worker.health()["terminal_cash_commits"])
                self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
                print("OWNED_US_FINAL_CLOCK_PREDECESSOR",dict(load=self.n,owner_stop=self.late_us_stop,
                    individual_fee_ttl=self.late_us_fee_lock,stale_commit=1),flush=True)
                return False
            self.assertEqual((2,False,0),state());self.assertEqual(0,self.cash_worker.health()["terminal_cash_commits"])
            if self.late_us_stop:
                self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
                print("OWNED_US_FINAL_NATIVE_CLOCK_STOP",dict(load=self.n,post_sql_owner_stopped=True,stale_commit=0),flush=True)
                return False
            self.cash_clock[0]+=10;self.until(lambda:self.cash_worker.health()["status"]=="CASH_REFRESHED")
            self.assertEqual((2,True,1),state());self.assertEqual((3,2),(self.source_reads,self.account_reads))
            print("OWNED_US_INDIVIDUAL_FEE_FINAL_LOCK_EXPIRY",dict(load=self.n,remaining_fee_ms=100,
                actual_lock_held_ms=held*1000,stale_commit=0,fresh_terminal_once=True),flush=True)
            if self.h.c.now.microsecond:
                self.h.c.now=self.h.now=self.h.c.now.replace(microsecond=0)+timedelta(seconds=1)
            return True
        if self.late_lock:
            from time import sleep,monotonic
            self.assertEqual("KR",self.market)
            updated=Event();captured=Event();clock_return=Event();raw_clock=self.driver._source_clock
            self.addCleanup(clock_return.set)
            def final_cash(conn,cursor,statement,parameters,ctx,many):
                if (statement.lstrip().startswith("UPDATE "+buy.cash.name+" SET ")
                        and "snapshot_id=" in statement and "spendable_micros=" in statement):
                    # Original source still valid at the final clock read;
                    # a real local coordinator lock wait consumes its last .1s.
                    self.h.t.now=self.last_book_stamp+timedelta(seconds=29.9);updated.set()
            def capture_clock():
                stamp=raw_clock()
                if updated.is_set() and current_thread().name=="cc-v4-native_terminal_cash":
                    captured.set();self.assertTrue(clock_return.wait(10))
                return stamp
            sa.event.listen(self.engine,"after_cursor_execute",final_cash)
            try:
                with patch.object(self.driver,"_source_clock",side_effect=capture_clock):
                    self.cash_release.set();self.assertTrue(captured.wait(10))
                    with self.driver._coordinator._lock:
                        begin=monotonic();clock_return.set();sleep(.22);held=monotonic()-begin
                    self.until(lambda:self.cash_worker.health()["status"]=="OWNED_TERMINAL_CASH_SOURCE_FENCED")
            finally:
                clock_return.set();sa.event.remove(self.engine,"after_cursor_execute",final_cash)
            self.assertGreaterEqual(held,.2)
            self.assertEqual((2,False,0),state());self.assertEqual(0,self.cash_worker.health()["terminal_cash_commits"])
            self.cash_clock[0]+=10
            self.until(lambda:self.cash_worker.health()["status"]=="CASH_REFRESHED")
            self.assertEqual((2,True,1),state());self.assertEqual((3,2),(self.source_reads,self.account_reads))
            print("OWNED_KR_CASH_FINAL_OWNER_LOCK_EXPIRY",dict(load=self.n,remaining_source_ms=100,
                actual_lock_held_ms=held*1000,stale_commit=0,fresh_terminal_once=True),flush=True)
            # This targeted subsecond time is for the cash TTL test only.
            # Advance (never rewind) to the next whole exchange second before
            # generating a new native packet; KRX fixture source clock only
            # has second precision, and its original 1s assertion stays exact.
            if self.h.t.now.microsecond:
                self.h.t.now=self.h.t.now.replace(microsecond=0)+timedelta(seconds=1)
            return True
        if self.late_stop:
            self.assertEqual("KR",self.market)
            updated=Event();clock_entered=Event();clock_release=Event();raw_clock=self.driver._source_clock
            self.addCleanup(clock_release.set)
            def after_final_cash(conn,cursor,statement,parameters,ctx,many):
                if (statement.lstrip().startswith("UPDATE "+buy.cash.name+" SET ")
                        and "snapshot_id=" in statement and "spendable_micros=" in statement):
                    updated.set()
            def late_clock():
                stamp=raw_clock()
                if updated.is_set() and current_thread().name=="cc-v4-native_terminal_cash":
                    clock_entered.set();self.assertTrue(clock_release.wait(10))
                return stamp
            sa.event.listen(self.engine,"after_cursor_execute",after_final_cash)
            try:
                with patch.object(self.driver,"_source_clock",side_effect=late_clock):
                    self.cash_release.set();self.assertTrue(clock_entered.wait(10))
                    stopped=self.driver.stop(timeout=.05)
                    self.assertEqual("STOP_PENDING",stopped.status)
                    self.assertIn("native_terminal_cash",stopped.pending)
                    clock_release.set()
                    self.until(lambda:self.cash_worker.health()["status"]=="OWNED_TERMINAL_CASH_SOURCE_FENCED")
            finally:
                clock_release.set();sa.event.remove(self.engine,"after_cursor_execute",after_final_cash)
            self.assertEqual((2,False,0),state());self.assertEqual(0,self.cash_worker.health()["terminal_cash_commits"])
            self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
            print("OWNED_KR_CASH_LATE_CLOCK_STOP",dict(load=self.n,post_sql_owner_stopped=True,stale_commit=0),flush=True)
            return False
        if self.historical_stop:
            self.assertEqual("KR",self.market)
            method=self.rt.refresh_buy_cash;notice=self.cadence.health()["receipt_notice"]
            def committed_then_stop(**kw):
                out=method(**kw)
                if out=="CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY":self.driver._stop.set()
                return out
            with patch.object(self.rt,"refresh_buy_cash",side_effect=committed_then_stop):
                self.cash_release.set()
                self.until(lambda:self.cash_worker.health()["status"]=="CASH_COMMITTED_OWNER_FENCED_AFTER_RETURN")
            self.assertEqual((2,True,1),state());self.assertEqual(1,self.cash_worker.health()["terminal_cash_commits"])
            self.assertEqual(notice,self.cadence.health()["receipt_notice"])
            self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
            print("OWNED_KR_CASH_HISTORICAL_COMMIT",dict(load=self.n,terminal_commit=1,post_commit_owner_fenced=True,
                new_holding_authority=False),flush=True)
            return False
        if self.late_expiry:
            self.assertEqual("KR",self.market)
            seen=[];tick=self.h.t.now
            def after_final_cash(conn,cursor,statement,parameters,ctx,many):
                if (statement.lstrip().startswith("UPDATE "+buy.cash.name+" SET ")
                        and "snapshot_id=" in statement and "spendable_micros=" in statement):
                    self.h.t.now=tick+timedelta(seconds=31);seen.append(True)
            sa.event.listen(self.engine,"after_cursor_execute",after_final_cash)
            try:
                self.cash_release.set()
                self.until(lambda:self.cash_worker.health()["status"]=="OWNED_TERMINAL_CASH_SOURCE_FENCED")
            finally:
                sa.event.remove(self.engine,"after_cursor_execute",after_final_cash)
            self.assertEqual([True],seen)
            self.assertEqual((2,False,0),state());self.assertEqual(0,self.cash_worker.health()["terminal_cash_commits"])
            self.cash_clock[0]+=10
            self.until(lambda:self.cash_worker.health()["status"]=="CASH_REFRESHED")
            self.assertEqual((3,2),(self.source_reads,self.account_reads))
            print("OWNED_KR_CASH_LATE_UPDATE_ROLLBACK",dict(load=self.n,clock_advance=31,stale_commit=0,
                original_gets=2,fresh_terminal_once=True),flush=True)
        else:
            self.cash_release.set()
            self.until(lambda:self.cash_worker.health()["status"]=="CASH_REFRESHED")
            self.assertEqual((2,1),(self.source_reads,self.account_reads))
        self.assertEqual((2,True,1),state())
        self.assertEqual(1,self.cash_worker.health()["terminal_cash_commits"])
        if self.market=="US":
            with self.engine.connect() as db:
                self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(buy.native_us_terminal_cash)).scalar_one())
        return True

    def stopped_no_source(self):
        before=(self.source_reads,self.account_reads)
        self.cash_clock[0]+=60
        self.assertEqual("TERMINAL_CASH_OWNER_FENCED",self.cash_worker.step(self.driver))
        self.assertEqual(before,(self.source_reads,self.account_reads))

    def test_kr_owned_terminal_cash_source_full_then_admit(self):
        self.prepare("KR",block_balance=False,seed_debt=False)
        h=self.h;candidate=h.candidate
        # The reused BUY fixture seeds a separate synthetic binding for other tests;
        # remove it before this newly traded scenario just as #803 fixture does.
        with self.engine.begin() as db:
            db.execute(self.g.binding.delete().where(self.g.binding.c.market=="KR",self.g.binding.c.symbol==candidate,
                self.g.binding.c.lifecycle!="newA"))
        self.advance(1);self.verified(1)
        h.push(candidate,25,bid=24,ask=25,vwap=19)
        self.until(lambda:h.w.gate.read(self.scope,candidate,now=h.t.now,
            max_source_age=timedelta(seconds=3),max_observed_age=timedelta(seconds=3),require_two_sided=True) is not None)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.rt.reserve_verified_entry(h.t.claim,
            **(h.buy_args|{"gate":h.w.gate})).status)
        permit=self.rt.arm_buy(**h.buy_arm);self.assertIsNotNone(permit)
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(permit,h.buy_fake,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        client=h.ack(h.buy_ident,candidate,"a","0000000412",buy=True)
        with self.engine.connect() as db:
            submitted=datetime.fromisoformat(db.execute(sa.select(self.g.dispatch_journal.c.kr_native_intent)
                .where(self.g.dispatch_journal.c.attempt_id=="a")).scalar_one()["submitted_at"])
        for index,(qty,amount,avg) in enumerate(((1,24,24),(2,49,24)),2):
            before=self.cadence.health()["receipt_notice"]
            book=h.native_book(candidate,"0000000412",2,qty,amount,avg,buy=True,limit_price=25,submit_time=submitted)
            digest=self.rt.receipts.receive_buy(identity=h.buy_ident,symbol=candidate,attempt_id="a",
                client_key=client,broker_order_no="0000000412",book=book)
            def settled():
                with self.engine.connect() as db:return db.execute(sa.select(h.buy.reserved.c.filled_qty)
                    .where(h.buy.reserved.c.attempt_id=="a")).scalar_one()==qty
            self.until(settled);self.until(lambda:self.cadence.health()["receipt_notice"]>before)
            with self.lock:self.provider_rows[candidate]=(qty,qty)
            self.advance(5);self.verified(index)
            # A fully executed BUY is not yet terminal cash; neither partial
            # nor full fill alone may become a custody/admission proof.
            self.assertNotIn(candidate,self.rt._workset.pb1_holdings)
            self.assertIsNone(self.cadence.snapshot_hint(candidate))
            if qty==1:self.partial_no_source()
        self.full_book=book
        if not self.finish_owned():
            self.assertNotIn(candidate,self.rt._workset.pb1_holdings)
            self.assertEqual(["a"],h.buy_fake.requests);self.assertEqual(1,h.count(self.g.dispatch_journal))
            self.stopped_no_source();return
        self.advance(10);self.until(lambda:candidate in self.rt._workset.pb1_holdings)
        self.assertIsNotNone(self.cadence.snapshot_hint(candidate))
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(digest))
        self.assertEqual(["a"],h.buy_fake.requests);self.assertEqual([],h.fake.requests)
        self.assertEqual(1,h.count(self.g.dispatch_journal))
        self.hold_wave(self.healthy[:1]);self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.stopped_no_source()
        print("OWNED_TERMINAL_CASH_WORKER",dict(market="KR",load=self.n,partial_callbacks=0,failed_book_cash=0,book_block_protection=True,physical_overlap=0,terminal_once=True,new_holding=True,duplicate=0),flush=True)

    def test_us_owned_terminal_cash_source_full_before_roster(self):
        from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
        from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
        from trader.compact_core_v4.buy_cash_gate import _micros
        self.prepare("US",block_balance=False,seed_debt=False)
        h=self.h;c=h.c;candidate=c.symbol
        self.advance(1);self.verified(1);self.hold_wave(self.healthy)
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
            self.advance(5);self.verified(index)
            # US requires separate exact terminal cash/custody/roster activation.
            # The account source cannot silently admit a partial or full BUY.
            self.assertNotIn(candidate,self.rt._workset.pb1_holdings)
            self.assertIsNone(self.cadence.snapshot_hint(candidate))
            if qty==1:self.partial_no_source()
        if not self.finish_owned():
            self.assertNotIn(candidate,self.rt._workset.pb1_holdings)
            self.assertEqual(["a"],transport.requests);self.assertEqual(1,c.count(self.g.dispatch_journal))
            self.stopped_no_source();return
        self.assertNotIn(candidate,self.rt._workset.pb1_holdings) # separate exact native roster admission candidate
        self.assertEqual("APPLIED",self.rt.receipts.drain(digest))
        self.assertEqual(["a"],transport.requests);self.assertEqual([],h.fake.requests)
        self.assertEqual(1,c.count(self.g.dispatch_journal))
        self.hold_wave(self.healthy[:1]);self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.stopped_no_source()
        print("OWNED_TERMINAL_CASH_WORKER",dict(market="US",load=self.n,partial_callbacks=0,failed_book_cash=0,book_block_protection=True,physical_overlap=0,terminal_once=True,new_holding=False,duplicate=0),flush=True)

    def test_kr_owned_source_expiry_after_final_cash_write_rolls_back(self):
        self.late_expiry=True
        self.test_kr_owned_terminal_cash_source_full_then_admit()

    def test_kr_post_sql_clock_owner_stop_rolls_back(self):
        self.late_stop=True
        self.test_kr_owned_terminal_cash_source_full_then_admit()

    def test_kr_historical_committed_result_after_owner_stop(self):
        self.historical_stop=True
        self.test_kr_owned_terminal_cash_source_full_then_admit()

    def test_kr_final_owner_snapshot_lock_consumes_original_source_ttl(self):
        self.late_lock=True
        self.test_kr_owned_terminal_cash_source_full_then_admit()

    def test_us_post_sql_second_clock_stop_rolls_back(self):
        self.late_us_stop=True
        self.test_us_owned_terminal_cash_source_full_before_roster()

    def test_us_individual_fee_expiry_during_final_owner_lock_rolls_back(self):
        self.late_us_fee_lock=True
        self.test_us_owned_terminal_cash_source_full_before_roster()

# Keep native fixture helpers without duplicate inherited tests.
for _name in dir(native.NativeBalanceCadence):
    if _name.startswith("test_"):setattr(OwnedTerminalCashWorker,_name,None)
