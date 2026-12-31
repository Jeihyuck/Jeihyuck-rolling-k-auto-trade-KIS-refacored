"""Actual owned native account renewal, blocked physical source and receipts."""
from datetime import datetime,timedelta
from dataclasses import replace
from time import sleep
from decimal import Decimal
from threading import Event,Lock
import os
import unittest
import sqlalchemy as sa

import test_owned_kr_session_driver as kr
import test_owned_us_session_driver as us
import test_balance_poll as balance
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery
from trader.compact_core_v4.recovery_cadence import IsolatedRecoveryCadence
from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
from trader.compact_core_v4.recovery_sources import CustodyRow
from trader.compact_core_v4.isolated_kr_session_driver import IsolatedKRSessionDriver
from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
from trader.compact_core_v4.decision_events import Lane


class NativeBalanceCadence(unittest.TestCase):
    def setUp(self):
        if os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("actual native PG cadence")
        if not (os.getenv("GITHUB_ACTIONS")=="true" and os.getenv("V4_DISPOSABLE_CI_SCHEMA")=="1"
                and os.getenv("DRY_RUN")=="1" and os.getenv("KIS_ENV")=="practice"
                and os.getenv("LIVE_TRADING_ENABLED")=="0" and os.getenv("ALLOW_REAL_ORDER")=="0"):
            self.skipTest("explicit disposable isolated CI database required")
        self.n=int(os.getenv("CC_V4_BALANCE_CADENCE_LOAD","5"))
        # Same disposable reset contract as the validation-only union.
        # Multiple exact native helpers reuse synthetic attempt IDs.
        # No reset on a local/shared database or a configured external URL.
        engine=sa.create_engine("postgresql+psycopg2://postgres:postgres@127.0.0.1:5432/cc_v4_isolated")
        try:
            url=engine.url
            self.assertEqual(("postgresql","127.0.0.1",5432,"cc_v4_isolated","postgres"),
                (url.get_backend_name(),url.host,url.port,url.database,url.username))
            with engine.begin() as db:
                self.assertEqual(("cc_v4_isolated","postgres",5432),tuple(db.exec_driver_sql(
                    "SELECT current_database(),current_user,inet_server_port()").one()))
                db.exec_driver_sql("DROP SCHEMA public CASCADE");db.exec_driver_sql("CREATE SCHEMA public")
        finally:engine.dispose()

    def prepare(self,market,*,block_balance,seed_debt=True):
        self.market=market;self.block_balance=block_balance;self.clock=[0.];self.provider_rows={}
        self.calls=[];self.lock=Lock();self.sells={};self.sell_attempted=set();self.source_override=None
        self.entered=Event();self.release=Event()
        if market=="KR":
            h=kr.OwnedKRDriver("test_owned_kr_native_protection_parallel_buy_and_blocked_recovery")
            h.setUp();self.addCleanup(h.doCleanups);h.prepare(self.n);h.wave=0
            if seed_debt:
                old=[h.evaluate(h.manual_native(s,94)) for s in h.symbols[:2]]
                h.ack(old[0].identity,h.symbols[0],old[0].attempt_id,"0000000401")
            self.rt,self.scope,self.account,self.g,self.engine=h.rt,h.scope,h.account,h.g,h.engine
            self.bridge,self.coordinator=h.w.bridge,h.w.coordinator
            def urgent(symbol):
                p=h.witnesses.get(symbol)
                if p is None:return None
                return dict(holdings=p["holdings"],position=p["position"],native_tick_id=f"cadence-{h.wave}",
                    native_price_field="bid",max_quote_age=p["max_quote_age"],verified_quote_owner=True,
                    verified_native_policy=True,order_type="MARKET")
            self.source_clock=lambda:h.t.now;driver_cls=IsolatedKRSessionDriver
        else:
            h=us.OwnedDriverTest("test_owned_native_workers_with_blocked_stage4")
            self.addCleanup(h.doCleanups);h.prepare(self.n,include_candidate=not seed_debt,preserve_now=not seed_debt);c=h.c
            if seed_debt:
                h.seed_old(h.symbols[0],"old-a","101",bind=True);h.seed_old(h.symbols[1],"old-b","102",bind=False);h.refresh()
            self.rt,self.scope,self.account,self.g,self.engine=c.runtime,c.us,c.account,c.g,c.engine
            self.bridge,self.coordinator=h.bridge,h.coordinator
            self.source_clock=lambda:c.now;driver_cls=IsolatedUSSessionDriver;urgent=h.urgent_inputs
        self.h=h;self.healthy=h.symbols[2:] if seed_debt else h.symbols
        self.provider_rows={s:(10,10) for s in h.symbols}
        def native_rows():
            with self.lock:return tuple(CustodyRow(s,*q) for s,q in self.provider_rows.items())
        def periodic(scope):
            with self.lock:self.calls.append(self.source_clock());override=self.source_override
            value=balance.witness(scope,self.account,self.source_clock(),native_rows())
            return override(value) if override is not None else value
        def boundary_balance(**kw):
            if block_balance:
                self.entered.set();self.assertTrue(self.release.wait(30))
            return balance.witness(self.scope,self.account,self.source_clock(),native_rows())
        def originals(**kw):
            if not block_balance:
                self.entered.set();self.assertTrue(self.release.wait(30))
            return None
        self.cadence=IsolatedOwnedNativeBalanceCadence(runtime=self.rt,read_balance=periodic,interval=10,
            initial_delay=1,clock=lambda:self.clock[0])
        worker=IsolatedBoundaryRecovery(self.g,read_balance=boundary_balance,read_original=originals,now=self.source_clock)
        recovery=IsolatedRecoveryCadence(receipt_runtime=self.rt.receipts,boundary_worker=worker,
            owner_generation="native-balance-cadence-test",phase="AM_START",current_interval=.05,audit_interval=.2,boundary_interval=60)
        def evaluate(c):
            symbol=c.item.event.symbol
            hint=self.cadence.snapshot_hint(symbol)
            if hint is not None:h.snaps[symbol]=hint
            if market=="KR":
                out=h.evaluate(c)
                if c.item.quote.bid<97:
                    with self.lock:
                        self.sell_attempted.add(symbol)
                        if out.identity is not None:self.sells[symbol]=(out.identity,out.attempt_id)
                return out
            if c.item.quote.bid>=Decimal(94):
                return h.evaluate(c)
            attempt="cad-stop-"+symbol
            ident=h.reserve_send(c,attempt,"200",bind=True,fill=False)
            with self.lock:
                self.sell_attempted.add(symbol)
                if ident is not None:self.sells[symbol]=(ident,attempt)
        self.driver=driver_cls(coordinator=self.coordinator,bridge=self.bridge,recovery=recovery,evaluate=evaluate,
            urgent_inputs=urgent,term=1,interval=.05,protection_workers=2,balance_cadence=self.cadence)
        h.driver=self.driver
        if market=="KR":h.w.driver=self.driver
        self.addCleanup(lambda:self.driver.stop(timeout=10));self.addCleanup(self.release.set)
        self.assertTrue(self.driver.start())
        if seed_debt:self.assertTrue(self.entered.wait(5))
        self.until(lambda:self.cadence.health()["next_due_monotonic"] is not None)

    def advance(self,s):
        h=self.h
        if self.market=="KR":h.t.now+=timedelta(seconds=s);h.wave+=1
        else:h.c.now=h.now=h.c.now+timedelta(seconds=s)
        self.clock[0]+=s

    def until(self,fn,seconds=10):self.h.until(fn,seconds=seconds)

    def source_status(self):return self.cadence.health()["status"]

    def verified(self,n):
        self.until(lambda:len(self.calls)==n and self.source_status()=="BALANCE_SOURCE_VERIFIED"
            and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat()
            and all(self.cadence.snapshot_hint(s) is not None for s in self.healthy))

    def hold_wave(self,symbols):
        before={s:self.driver.health()["protection"].get(s,{}).get("count",0) for s in symbols}
        for s in symbols:self.h.push(s,100)
        expected="CANONICAL_KR_PB1_THRESHOLD_HOLD_RECORDED" if self.market=="KR" else "CANONICAL_HOLD_RECORDED"
        self.until(lambda:all(self.driver.health()["protection"].get(s,{}).get("last_status")==expected
            and self.driver.health()["protection"].get(s,{}).get("count",0)>before[s] for s in symbols))

    def send(self,symbol,expected):
        self.h.push(symbol,94 if self.market=="KR" else 93)
        self.until(lambda:symbol in self.sell_attempted)
        if expected:self.until(lambda:symbol in self.sells)
        self.assertEqual(expected,symbol in self.sells)

    def receipt(self,symbol,qty):
        ident,attempt=self.sells[symbol];h=self.h
        if self.market=="KR":
            if qty==4:self.client=h.ack(ident,symbol,attempt,"0000000411")
            with self.engine.connect() as db:
                intent=db.execute(sa.select(self.g.dispatch_journal.c.kr_native_intent).where(
                    self.g.dispatch_journal.c.attempt_id==attempt)).scalar_one()
            book=h.native_book(symbol,"0000000411",10,qty,qty*94,94,
                submit_time=datetime.fromisoformat(intent["submitted_at"]))
            self.rt.receipts.receive_sell(identity=ident,symbol=symbol,attempt_id=attempt,
                client_key=self.client,broker_order_no="0000000411",book=book)
        else:
            self.rt.receipts.receive(identity=ident,symbol=symbol,attempt_id=attempt,
                observation=us.receipt(ident,attempt,"200","SELL",10,qty,"93.00"),authoritative_fill=True)
        def settled():
            with self.engine.connect() as db:return db.execute(sa.select(self.g.reservations.c.filled).where(
                self.g.reservations.c.attempt_id==attempt)).scalar_one()==qty
        self.until(settled,seconds=15)

    def original_blocked_renewal(self,market):
        self.prepare(market,block_balance=False)
        self.advance(1);self.verified(1);self.hold_wave(self.healthy)
        original=self.cadence.health()["original_observed_at"]
        first={s:self.cadence.snapshot_hint(s) for s in self.healthy}
        # One new current account read after virtual31s, not 3 missed slots.
        self.advance(31);self.verified(2)
        self.assertNotEqual(original,self.cadence.health()["original_observed_at"])
        self.assertTrue(all(first[s]!=self.cadence.snapshot_hint(s) for s in self.healthy))
        self.hold_wave(self.healthy[:1]);target=self.healthy[1];self.send(target,True)
        self.assertEqual(3,len(self.h.fake.requests))
        self.assertTrue(self.driver.health()["lanes"]["boundary"]["active"])
        # Actual partial/full receipts invalidate this symbol's old
        # candidate hint on next native read, not healthy siblings.
        before=self.cadence.health()["receipt_notice"]
        self.receipt(target,4)
        self.until(lambda:self.cadence.health()["receipt_notice"]>before)
        with self.lock:self.provider_rows[target]=(6,0)
        self.advance(5)
        self.until(lambda:len(self.calls)==3 and self.source_status()=="BALANCE_SOURCE_VERIFIED"
            and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
        self.assertIsNone(self.cadence.snapshot_hint(target));self.assertIsNotNone(self.cadence.snapshot_hint(self.healthy[0]))
        before=self.cadence.health()["receipt_notice"];self.receipt(target,10)
        self.until(lambda:self.cadence.health()["receipt_notice"]>before)
        with self.lock:self.provider_rows[target]=(0,0)
        self.advance(5)
        self.until(lambda:len(self.calls)==4 and self.source_status()=="BALANCE_SOURCE_VERIFIED"
            and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
        self.assertIsNone(self.cadence.snapshot_hint(target));self.assertIsNotNone(self.cadence.snapshot_hint(self.healthy[0]))
        self.assertEqual(3,len(set(self.h.fake.requests)))
        self.release.set();self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.advance(30)
        self.assertEqual("BALANCE_SESSION_FENCED",self.cadence.step(self.driver));self.assertEqual(4,len(self.calls))
        print("OWNED_NATIVE_BALANCE_RENEWAL",dict(market=market,load=self.n,virtual_gap=31,
            periodic_GETs=len(self.calls),partial_full=True,healthy_protection=True,old_unresolved=2,
            new_fake_sells=1,duplicates=0,after_stop_GETs=0),flush=True)

    def balance_blocked_recovery(self,market):
        self.prepare(market,block_balance=True)
        self.advance(1);self.until(lambda:self.source_status()=="BALANCE_READ_ACTIVE")
        self.assertEqual([],self.calls)
        self.advance(31)
        self.until(lambda:self.source_status()=="BALANCE_READ_ACTIVE"
            and self.cadence.health()["next_due_monotonic"]>self.clock[0])
        target=self.healthy[1];self.send(target,False)
        self.assertEqual(2,len(self.h.fake.requests));self.assertEqual([],self.calls)
        self.release.set()
        self.until(lambda:not self.driver.health()["lanes"]["boundary"]["active"])
        self.advance(5);self.verified(1)
        # Cadence owns freshness, not unrelated advisory lifecycle. KR can
        # re-evaluate the same symbol. US has a separately reproduced old
        # urgent CLAIMED pre-reservation stale-custody gap; keep that symbol
        # explicitly fenced here and verify another fresh-sourced symbol.
        urgent_gap=False
        if market=="US":
            e=self.rt._inbox.events
            with self.engine.connect() as db:
                old=db.execute(sa.select(e).where(e.c.symbol==target,e.c.state=="CLAIMED")).mappings().one()
                self.assertIs(type(old["urgent_hard"]),bool);self.assertIsNotNone(old["token"])
                urgent_gap=old["urgent_hard"]
                self.assertIsNone(db.execute(sa.select(self.g.reservations.c.attempt_id)
                    .where(self.g.reservations.c.symbol==target)).scalar_one_or_none())
            target=self.healthy[0]
        with self.lock:self.sell_attempted.discard(target)
        self.send(target,True)
        self.assertEqual(3,len(self.h.fake.requests));self.assertEqual(1,len(self.calls))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_NATIVE_BALANCE_TRUE_UNAVAILABLE",dict(market=market,load=self.n,blocked_expired_GETs=0,
            stale_fake_orders=0,recovered_GETs=1,recovered_fake_sells=1,duplicates=0,
            US_same_symbol_urgent_gap=urgent_gap),flush=True)

    def failed_source_backoff(self,market):
        self.prepare(market,block_balance=False)
        self.advance(1);self.verified(1);original=self.source_clock()
        with self.lock:self.source_override=lambda value:replace(value,observed_at=original)
        self.advance(10)
        self.until(lambda:len(self.calls)==2 and self.source_status()=="BALANCE_SOURCE_UNVERIFIED"
            and self.cadence.health()["next_due_monotonic"]==self.clock[0]+5)
        self.assertTrue(all(self.cadence.snapshot_hint(s) is None for s in self.healthy))
        self.assertIsNone(self.cadence.health()["original_observed_at"])
        self.advance(4);sleep(.15);self.assertEqual(2,len(self.calls))
        with self.lock:self.source_override=lambda value:replace(value,complete=False)
        self.advance(1)
        self.until(lambda:len(self.calls)==3 and self.source_status()=="BALANCE_SOURCE_UNVERIFIED"
            and self.cadence.health()["next_due_monotonic"]==self.clock[0]+10)
        self.advance(9);sleep(.15);self.assertEqual(3,len(self.calls))
        with self.lock:self.source_override=None
        self.advance(1);self.verified(4)
        self.assertEqual(2,len(self.h.fake.requests))
        self.release.set();self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_NATIVE_BALANCE_CADENCE_BACKOFF",dict(market=market,load=self.n,stale_source_rejected=True,
            incomplete_pages_rejected=True,backoff_seconds=[5,10],intermediate_GETs=0,recovered=True),flush=True)

    def test_kr_native_failed_source_backoff(self):self.failed_source_backoff("KR")
    def test_us_native_failed_source_backoff(self):self.failed_source_backoff("US")
    def test_never_started_or_failed_competitor_cannot_invoke_balance(self):
        self.prepare("KR",block_balance=False)
        unexpected=[];clock=[0.]
        def source(scope):
            unexpected.append(scope)
            return balance.witness(scope,self.account,self.source_clock(),())
        other=IsolatedOwnedNativeBalanceCadence(runtime=self.rt,read_balance=source,initial_delay=0,clock=lambda:clock[0])
        competitor=IsolatedKRSessionDriver(coordinator=self.coordinator,bridge=self.bridge,recovery=self.driver._recovery,
            evaluate=lambda c:None,urgent_inputs=lambda s:None,term=1,balance_cadence=other)
        self.assertEqual("BALANCE_SESSION_FENCED",other.step(competitor));clock[0]+=31
        self.assertEqual("BALANCE_SESSION_FENCED",other.step(competitor))
        self.assertFalse(competitor.start())
        self.assertEqual("BALANCE_SESSION_FENCED",other.step(competitor))
        self.assertEqual([],unexpected);self.assertEqual([],self.calls)
        self.assertEqual(0,other.health()["native_callbacks"])
        self.assertFalse(other.health()["hint_scope_current"])
        self.release.set();self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)

    def test_actual_stop_during_source_discards_returned_hint(self):
        self.prepare("KR",block_balance=False);self.release.set()
        self.until(lambda:not self.driver.health()["lanes"]["boundary"]["active"])
        entered=Event();returned=Event();self.addCleanup(returned.set)
        def hold(value):
            entered.set();self.assertTrue(returned.wait(10));return value
        with self.lock:self.source_override=hold
        self.advance(1);self.assertTrue(entered.wait(5))
        stopped=self.driver.stop(timeout=.05)
        self.assertEqual("STOP_PENDING",stopped.status);self.assertIn("native_balance",stopped.pending)
        self.assertEqual("BALANCE_SESSION_FENCED",self.cadence.step(self.driver));self.assertEqual(1,len(self.calls))
        returned.set();self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.assertEqual("BALANCE_OWNER_FENCED_AFTER_RETURN",self.source_status())
        self.assertIsNone(self.cadence.snapshot_hint(self.healthy[0]))
        self.assertFalse(self.cadence.health()["hint_scope_current"])

    def test_actual_stop_during_post_source_result_discards_hint(self):
        self.prepare("US",block_balance=False);self.release.set()
        self.until(lambda:not self.driver.health()["lanes"]["boundary"]["active"])
        entered=Event();returned=Event();self.addCleanup(returned.set)
        original=self.rt.refresh_pb1_balance_source
        def hold(**kw):
            result=original(**kw)
            self.assertEqual("BALANCE_SOURCE_VERIFIED",result.source_status)
            entered.set();self.assertTrue(returned.wait(10));return result
        from unittest.mock import patch
        with patch.object(self.rt,"refresh_pb1_balance_source",side_effect=hold):
            self.advance(1);self.assertTrue(entered.wait(5))
            self.assertEqual("STOP_PENDING",self.driver.stop(timeout=.05).status)
            returned.set();self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.assertEqual("BALANCE_OWNER_FENCED_AFTER_RETURN",self.source_status())
        self.assertIsNone(self.cadence.snapshot_hint(self.healthy[0]))
        self.assertFalse(self.cadence.health()["hint_scope_current"])

    def test_kr_original_book_blocked_renewal(self):self.original_blocked_renewal("KR")
    def test_us_original_book_blocked_renewal(self):self.original_blocked_renewal("US")
    def test_kr_balance_blocked_recovery(self):self.balance_blocked_recovery("KR")
    def test_us_balance_blocked_recovery(self):self.balance_blocked_recovery("US")

    def test_kr_native_buy_partial_and_full_account_admission(self):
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
        from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
        from trader.compact_core_v4.kr_buy_cash_source import KRBuyCashSource,KRBuyFeeWitness,kr_buy_cash_source_digest
        from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
        h.t.now+=timedelta(seconds=1);self.clock[0]+=1
        with self.engine.connect() as db:
            cash=db.execute(sa.select(h.buy.cash).where(h.buy.cash.c.market=="KR",h.buy.cash.c.account==self.account)).mappings().one()
        with self.lock:native=tuple(FinalBrokerHolding(s,*q) for s,q in self.provider_rows.items())
        broker=FinalBrokerSnapshot(self.scope,h.t.now,"b"*64,True,True,"KRW",Decimal(49),native)
        source=KRBuyCashSource(broker,book,KRBuyFeeWitness(self.account,self.scope.epoch,"0000000412",
            self.scope.trading_date,Decimal(1),"f"*64,True))
        proof=TerminalBuyCashProof("cash","cash-new",cash["revision"],1,"0000000412","KRX","KRW",
            Decimal(49),Decimal(1),Decimal(49),kr_buy_cash_source_digest(source),True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.rt.refresh_buy_cash(
            identity=h.buy_ident,symbol=candidate,attempt_id="a",client_key=client,proof=proof,source=source))
        self.advance(9);self.verified(4)
        self.assertIn(candidate,self.rt._workset.pb1_holdings)
        self.assertIsNotNone(self.cadence.snapshot_hint(candidate))
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(digest))
        self.assertEqual(["a"],h.buy_fake.requests);self.assertEqual([],h.fake.requests)
        self.assertEqual(1,h.count(self.g.dispatch_journal))
        self.hold_wave(self.healthy[:1]);self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_NATIVE_BALANCE_BUY_ADMISSION",dict(market="KR",load=self.n,partial_admission=False,
            full_admission=True,original_GETs=len(self.calls),duplicates=0,healthy_protection=True),flush=True)

    def test_us_native_buy_partial_and_full_no_unproved_admission(self):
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
        self.assertEqual("APPLIED",self.rt.receipts.drain(digest))
        self.assertEqual(["a"],transport.requests);self.assertEqual([],h.fake.requests)
        self.assertEqual(1,c.count(self.g.dispatch_journal))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_NATIVE_BALANCE_BUY_ADMISSION",dict(market="US",load=self.n,partial_admission=False,
            full_admission_unproven=False,original_GETs=len(self.calls),duplicates=0),flush=True)
