"""Actual native dedicated TQQQ BUY and owned terminal cash scheduling."""
from datetime import timedelta,date
from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
from threading import Event,Lock
from time import monotonic,sleep
from unittest.mock import patch
import unittest
import os
import sqlalchemy as sa

import test_tqqq_native_buy_runtime as native
import test_owned_tqqq_health as native_health
import test_us_session_runtime as us
import test_us_prepared_lifecycle as prepared
import test_isolated_ws_supervisor as wire
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Lane,ClockSource,DecisionWorkset
from trader.compact_core_v4.holding_ownership import verify_holdings,BrokerHolding,OwnershipWitness
from trader.compact_core_v4.us_prepared_session import IsolatedPreparedUSSessionRuntime
from trader.compact_core_v4.durable_us_prep import IsolatedUSPrepJournal
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket
from trader.compact_core_v4.ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
from trader.compact_core_v4.ws_owner import WSPhase
from trader.compact_core_v4.owned_terminal_buy_cash import IsolatedOwnedTerminalBuyCashCadence,OriginalTerminalBookFee,_discover
from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
from trader.compact_core_v4.recovery_sources import OriginalBook,OriginalOrder,CustodyRow,order_rows_digest
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.us_buy_cash_source import USBuyFeeWitness
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery
from trader.compact_core_v4.recovery_cadence import IsolatedRecoveryCadence
from trader.compact_core_v4.tqqq_custody_activation import TQQQBalanceWitness,balance_digest
from test_balance_poll import witness

BASELINE=os.getenv("CC_V4_OWNED_TQQQ_CASH_BASELINE")=="1"

class OwnedTQQQCash(native.TQQQRuntime):
    def setUp(self):
        if os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("actual isolated PG")
        super().setUp();self.load=int(os.getenv("CC_V4_TQQQ_CASH_LOAD","5"))
        self.cash_clock=[0.];self.balance_clock=[0.];self.lock=Lock()
        self.book_entered=Event();self.book_release=Event();self.cash_entered=Event();self.cash_release=Event()
        self.book_reads=0;self.cash_reads=0;self.ordinary_reads=0;self.balance_reads=0
        self.physical=0;self.max_physical=0;self.bad_book=False;self.block_book=False;self.block_cash=False
        self.hold_results=[];self.provider={}

    def tearDown(self):
        self.book_release.set();self.cash_release.set()
        if hasattr(self,"driver"):self.driver.stop(timeout=10)
        if hasattr(self,"prep_journal"):self.prep_journal.metadata.drop_all(self.engine)
        super().tearDown()

    def until(self,fn,seconds=10):
        deadline=monotonic()+seconds
        while monotonic()<deadline:
            if fn():return
            sleep(.01)
        self.fail("owned TQQQ source progress timeout: "+str(self.driver.health() if hasattr(self,"driver") else ""))

    def state(self):
        with self.engine.connect() as db:
            r=db.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="tq")).mappings().one()
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="US")).mappings().one()
            marker=db.execute(sa.select(sa.func.count()).select_from(self.buy.native_us_terminal_cash)).scalar_one()
            j=db.execute(sa.select(sa.func.count()).select_from(self.buy.cash_refreshes)).scalar_one()
            cycle=dict(db.execute(sa.select(self.buy.tqqq_cycle_state)).mappings().one())
            return dict(filled=r["filled_qty"],terminal=r["terminal"],revision=cash["revision"],
                snapshot=cash["snapshot_id"],spendable=cash["spendable_micros"],marker=marker,journal=j,cycle=cycle)

    def prepare_partial(self,held):
        self.held=held;self.init(held=held,available="1000" if held else "250")
        self.extra=tuple("S%02d"%i for i in range(max(0,self.load-2)))
        self.symbols=("A",)+self.extra
        # Isolated fixture roster for the same account; no source-derived
        # custody or economics created by the candidate.
        if self.extra:
            with self.engine.begin() as db:
                for s in self.extra:
                    db.execute(self.g.custody.insert().values(market="US",account=self.account,symbol=s,
                        snapshot_id="snap",holding=10,orderable=10,uncertain=False))
                    db.execute(self.g.binding.insert().values(market="US",account=self.account,epoch=self.us.epoch,
                        owner="US_STANDARD",lifecycle="owner-"+s,symbol=s))
                    db.execute(self.runtime._inbox.symbols.insert().values(
                        lane_key=self.runtime._inbox.key(self.us,Lane.PB1_PROTECTION),symbol=s))
                db.execute(self.runtime._inbox.lanes.update().where(self.runtime._inbox.lanes.c.key==
                    self.runtime._inbox.key(self.us,Lane.PB1_PROTECTION)).values(capacity=4*len(self.symbols)))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(native_health.OwnedTQQQHealth.native_claim(self,self,"53")).status)
        arm=self.arm_inputs()
        if not held:arm["identity"]=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,
            "TQQQ_INFINITE",self.newid,"TQQQ_INFINITE_BUY",self.us.trading_date,action_instance=self.us.trading_date.isoformat())
        self.ident=arm["identity"];self.qty=4 if held else 3
        self.client="TQQQ_INF_V3:"+self.ident.lifecycle_id+":2026-12-23:BUY"
        self.broker="000123" if held else "000124";self.partial=2 if held else 1;self.original_qty=29 if held else 0
        self.cost=Decimal("211.8" if held else "158.7");self.spendable=Decimal("788.15" if held else "91.25")
        p=self.runtime.arm_buy(**arm);self.assertIsNotNone(p);self.fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_buy_fake(p,self.fake,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,self.ident,"TQQQ","tq",self.client,self.broker,"BUY"))
        d=self.runtime.receipts.receive(identity=self.ident,symbol="TQQQ",attempt_id="tq",
            observation=us.receipt(self.ident,self.client,self.broker,"BUY",self.qty,self.partial,"52.9" if held else "52.8"),authoritative_fill=True)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d));self.digests=[d]
        self.assertEqual((self.partial,False,False),(self.state()["filled"],self.state()["terminal"],self.state()["cycle"]["custody_proven"]))
        self.provider={s:(10,10) for s in self.symbols};self.provider["TQQQ"]=(self.original_qty+self.partial,)*2
        self.assertTrue(self.s.stop())
        self.prep_journal=IsolatedUSPrepJournal(self.engine);self.prep_journal.metadata.create_all(self.engine)
        self.launch_owned(first=True)

    def launch_owned(self,first=False):
        # Retain independently supplied original startup holding proof. The
        # new TQQQ fill has no verified average-price/custody witness yet.
        rows=tuple((s,"US_STANDARD","cycle" if s=="A" else "owner-"+s,10) for s in self.symbols)
        if self.held:rows+=(("TQQQ","TQQQ_INFINITE","tqqq-life",29),)
        hp=verify_holdings(scope=self.us,broker_rows=tuple(BrokerHolding(self.us,s,q,q) for s,_,_,q in rows),
            ledger_rows=tuple(OwnershipWitness(self.us,s,o,c,q) for s,o,c,q in rows)+(OwnershipWitness(self.us,"A","US_STANDARD","newA",10),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.runtime=IsolatedPreparedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=us.plan(self.us),
            holdings=hp,prep_journal=self.prep_journal,commitments=None,clock=lambda:self.now,writer_term=1,
            infinite_entry_candidates=frozenset({"TQQQ"}) if not self.held else frozenset())
        self.hp=hp;self.healthy=self.extra[0];self.socket=FixtureNativeSocket()
        self.assertTrue(any(s=="A" for s,_ in hp.blocked));self.assertNotIn("A",hp.pb1_symbols)
        subs=tuple(NativeSubscription(s,"NASDAQ") for s in self.symbols+("TQQQ",))
        self.coordinator=IsolatedWSReconnectCoordinator(registry=self.registry,gate=self.gate,runtime=self.runtime,
            subscriptions=subs,transport_factory=lambda:self.socket,owner_id="owned-dedicated-cash-fixture",
            credential_fingerprint=sha256(b"fixture-bridge").hexdigest(),max_subscriptions=len(subs),capacity_per_symbol=4)
        status=self.coordinator.step(phase=WSPhase.TRADE_AM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True,now_mono=0.)
        self.assertEqual("RECONNECTED",status)
        self.s,self.bridge=self.coordinator.supervisor,self.coordinator.bridge
        self.balance_cadence=IsolatedOwnedNativeBalanceCadence(runtime=self.runtime,read_balance=self.ordinary_balance,
            interval=10,initial_delay=1,clock=lambda:self.balance_clock[0])
        self.ordinary=IsolatedOwnedTerminalBuyCashCadence(runtime=self.runtime,
            read_book_fee=self.ordinary_unexpected,read_cash_account=self.ordinary_unexpected,
            interval=10,initial_delay=1,clock=lambda:self.cash_clock[0])
        self.dedicated=None;extra={}
        if not BASELINE:
            self.dedicated=IsolatedOwnedTerminalBuyCashCadence(runtime=self.runtime,
                read_book_fee=self.original_book_fee,read_cash_account=self.original_cash_account,
                interval=10,initial_delay=1,clock=lambda:self.cash_clock[0],dedicated_tqqq=True)
            extra["tqqq_terminal_cash_cadence"]=self.dedicated
        recovery=IsolatedRecoveryCadence(receipt_runtime=self.runtime.receipts,
            boundary_worker=IsolatedBoundaryRecovery(self.g,read_balance=lambda **kw:None,read_original=lambda **kw:None,
                now=lambda:self.now),owner_generation="owned-dedicated-cash",phase="AM_START",current_interval=.05,audit_interval=.2,boundary_interval=60)
        self.driver=IsolatedUSSessionDriver(coordinator=self.coordinator,bridge=self.bridge,recovery=recovery,
            evaluate=self.evaluate,urgent_inputs=lambda symbol:None,term=1,interval=.05,protection_workers=2,
            balance_cadence=self.balance_cadence,terminal_cash_cadence=self.ordinary,**extra)
        self.assertTrue(self.driver.start())
        for i in range(len(subs)):
            self.until(lambda:len(self.socket.submitted)>i)
            self.socket.incoming.append(wire.ack(self.socket.submitted[i]))
        self.until(lambda:self.driver.health()["subscription_ready"])
        self.until(lambda:self.ordinary.health()["next_due_monotonic"] is not None)
        if self.dedicated is not None:self.until(lambda:self.dedicated.health()["next_due_monotonic"] is not None)

    def ordinary_unexpected(self,*args):
        self.ordinary_reads+=1
        self.fail("ordinary source must not consume a dedicated TQQQ BUY")

    def enter_physical(self):
        with self.lock:
            self.physical+=1;self.max_physical=max(self.max_physical,self.physical)
    def leave_physical(self):
        with self.lock:self.physical-=1

    def ordinary_balance(self,scope):
        self.enter_physical()
        try:
            self.balance_reads+=1
            with self.lock:rows=tuple(CustodyRow(s,*q) for s,q in self.provider.items())
            return witness(scope,self.account,self.now,rows)
        finally:self.leave_physical()

    def original_book_fee(self,scope,c):
        self.assertEqual((self.us,"TQQQ","tq",self.broker,self.ident),(scope,c.symbol,c.attempt_id,c.broker_order_no,c.identity))
        self.book_reads+=1
        if self.block_book:
            self.book_entered.set();self.assertTrue(self.book_release.wait(30))
        stamp=self.now
        broker=self.broker.lstrip("0") if self.bad_book else self.broker
        rows=(OriginalOrder("TQQQ","NASD",broker,"BUY",self.qty,self.qty,0,0,self.cost),)
        book=OriginalBook("US",self.account,self.us.trading_date,stamp,"kis_authenticated_order_book",True,
            "owned-tqqq-terminal-original",2,True,True,True,True,True,rows,order_rows_digest(rows))
        fee=USBuyFeeWitness(self.account,self.us.epoch,self.us.trading_date,"NASD",broker,Decimal(".05"),stamp,
            "kis_authenticated_order_fee","f"*64,True)
        return OriginalTerminalBookFee(scope,stamp,book,fee)

    def original_cash_account(self,scope,c):
        self.assertEqual((self.us,"TQQQ","tq"),(scope,c.symbol,c.attempt_id))
        self.enter_physical();self.cash_reads+=1
        try:
            if self.block_cash:
                self.cash_entered.set();self.assertTrue(self.cash_release.wait(30))
            with self.lock:rows=tuple(FinalBrokerHolding(s,*q) for s,q in self.provider.items())
            return FinalBrokerSnapshot(scope,self.now,"b"*64,True,True,"USD",self.spendable,rows)
        finally:self.leave_physical()

    def evaluate(self,claim):
        s=claim.item.event.symbol
        self.assertEqual(ClockSource.NATIVE_EXCHANGE,claim.item.event.clock_source)
        if s=="TQQQ":return None # no dedicated custody authorization from cash
        # The generic hard-stop fixture embeds a 12/24 advisory timestamp;
        # this dedicated lifecycle is 12/23. Construct the same original
        # contract/evidence without its unrelated future synthetic event.
        from trader.us.entry_exit_contract import build_us_entry_exit_contract
        with patch.dict("os.environ",{"US_SWING_EXIT_MODE":"V3_ACTIVE_PRACTICE","US_SWING_V3_DEPLOY_APPROVED":"1",
                "KIS_ENV":"practice","US_HARD_STOP_PCT":"0.06"}):
            contract=build_us_entry_exit_contract(dict(symbol=s,strategy_owner="US_STANDARD",position_action="NEW_POSITION_BUY"))
        cycle="cycle" if s=="A" else "owner-"+s
        position=dict(symbol=s,strategy_owner="US_STANDARD",position_cycle_id=cycle,position_lifecycle_id="life",
            portfolio_epoch_id="portfolio",trading_epoch_id=self.us.epoch,qty=10,orderable_qty=10,entry_price=100.,entry_exit_contract=contract)
        evidence=dict(scope=self.us,symbol=s,position_cycle_id=cycle,position_lifecycle_id="life",portfolio_epoch_id="portfolio",
            contract_sha=contract["sha256"],verified_original_snapshot=True,verified_no_stop_revision=True,
            verified_entry_price=100.,verified_quote_owner=True,native_price_field="bid")
        a=dict(holdings=self.hp,position=position,evidence=evidence,max_quote_age=timedelta(seconds=5),native_price_field="bid")
        risk=dict(scope=self.us,symbol=s,contract_sha=a["evidence"]["contract_sha"],verified_native_risk_row=True,pilot_enabled=False)
        runner=a["evidence"]|dict(verified_high=100.,high_verified=True,trend_state="HEALTHY",trend_verified=True,
            partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
            atr_evidence={"valid":True,"atr14":1.,"two_completed_below_stop":False,"stop":90.})
        status=self.runtime.complete_pb1_hold(claim,**a,risk_witness=risk,runner_evidence=runner,
            custody_snapshot_id=self.balance_cadence.snapshot_hint(s))
        self.hold_results.append((s,status));return status

    def hold_wave(self):
        before=len(self.hold_results)
        self.socket.incoming.append(prepared.PreparedLifecycle.native_packet(self.healthy,self.now-timedelta(seconds=1),100))
        self.until(lambda:len(self.hold_results)>before and self.hold_results[-1]==(self.healthy,"US_NATIVE_PROTECTION_HOLD_RECORDED")
            and self.driver.health()["protection"].get(self.healthy,{}).get("last_status")=="CANONICAL_HOLD_RECORDED")

    def advance(self,seconds,*,cash=True,balance=True):
        self.now+=timedelta(seconds=seconds)
        if cash:self.cash_clock[0]+=seconds
        if balance:self.balance_clock[0]+=seconds

    def partial_no_source(self):
        self.advance(1)
        self.until(lambda:self.ordinary.health()["status"]=="NO_TERMINAL_BUY")
        if self.dedicated is not None:self.until(lambda:self.dedicated.health()["status"]=="NO_TERMINAL_BUY")
        self.until(lambda:self.balance_cadence.snapshot_hint(self.healthy) is not None)
        self.assertIsNone(self.balance_cadence.snapshot_hint("A"))
        self.assertEqual((0,0,0),(self.book_reads,self.cash_reads,self.ordinary_reads))
        self.hold_wave()

    def full_receipt(self):
        r=self.runtime.receipts
        d=r.receive(identity=self.ident,symbol="TQQQ",attempt_id="tq",
            observation=us.receipt(self.ident,self.client,self.broker,"BUY",self.qty,self.qty,"52.95" if self.held else "52.9"),authoritative_fill=True)
        self.digests.append(d)
        self.until(lambda:self.state()["filled"]==self.qty)
        with self.lock:self.provider["TQQQ"]=(self.original_qty+self.qty,)*2
        state=self.state();self.assertFalse(state["terminal"]);self.assertFalse(state["cycle"]["custody_proven"]);return state

    def baseline(self,held):
        self.prepare_partial(held);self.partial_no_source();before=self.full_receipt()
        self.advance(10);self.until(lambda:self.ordinary.health()["status"]=="NO_TERMINAL_BUY"
            and self.ordinary.health()["next_due_monotonic"]>self.cash_clock[0])
        self.assertEqual((),_discover(self.runtime));self.assertEqual(before,self.state())
        self.assertEqual((0,0,0),(self.ordinary_reads,self.book_reads,self.cash_reads))
        self.assertEqual(["tq"],self.fake.requests);self.assertEqual(1,self.count(self.g.dispatch_journal))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_TQQQ_CASH_PREDECESSOR",dict(load=self.load,initial=not held,partial_full=True,
            full_native_cash_reserved=True,owned_book=0,owned_account=0,custody_unproved=True,duplicates=0),flush=True)
    def test_existing_cycle_terminal_source_gap(self):
        if not BASELINE:self.skipTest("predecessor only")
        self.baseline(True)
    def test_initial_cycle_terminal_source_gap(self):
        if not BASELINE:self.skipTest("predecessor only")
        self.baseline(False)

for _n in dir(native.TQQQRuntime):
    if _n.startswith("test_"):setattr(OwnedTQQQCash,_n,None)
