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
FAULT_BASELINE=os.getenv("CC_V4_OWNED_TQQQ_LINK_FAULT_BASELINE")=="1"

class OwnedTQQQCash(native.TQQQRuntime):
    def setUp(self):
        if os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("actual isolated PG")
        super().setUp();self.load=int(os.getenv("CC_V4_TQQQ_CASH_LOAD","5"))
        self.cash_clock=[0.];self.balance_clock=[0.];self.lock=Lock()
        self.book_entered=Event();self.book_release=Event();self.cash_entered=Event();self.cash_release=Event()
        self.balance_entered=Event();self.balance_release=Event();self.block_balance=False
        self.book_reads=0;self.cash_reads=0;self.ordinary_reads=0;self.balance_reads=0
        self.physical=0;self.max_physical=0;self.bad_book=False;self.block_book=False;self.block_cash=False
        self.hold_results=[];self.provider={}

    def tearDown(self):
        self.book_release.set();self.cash_release.set();self.balance_release.set()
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
            if self.block_balance:
                self.balance_entered.set();self.assertTrue(self.balance_release.wait(30))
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

    def advance_cash_due(self):
        from math import ceil
        due=self.dedicated.health()["next_due_monotonic"]
        self.assertIsNotNone(due)
        self.advance(max(1,ceil(due-self.cash_clock[0])),balance=False)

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

    def verify_terminal_owned(self,before):
        self.until(lambda:self.dedicated.health()["status"]=="CASH_REFRESHED")
        result=self.state()
        self.assertEqual((self.qty,True,1,1),(result["filled"],result["terminal"],result["marker"],result["journal"]))
        self.assertEqual(before["cycle"],result["cycle"]);self.assertFalse(result["cycle"]["custody_proven"])
        with self.engine.connect() as db:
            marker=db.execute(sa.select(self.buy.native_us_terminal_cash)).mappings().one()
            journal=db.execute(sa.select(self.buy.cash_refreshes)).mappings().one()
            custody=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
            self.assertTrue(custody["uncertain"])
        from trader.compact_core_v4.settlement_inbox import _digest
        self.assertEqual(("US_NATIVE_TQQQ_TERMINAL_BUY_CASH_V1",self.broker,self.digests[-1],journal["proof_digest"]),
            (marker["proof_body"]["native_us_terminal"],marker["proof_body"]["proof"]["broker_order_no"],
                marker["receipt_digest"],_digest(marker["proof_body"])))
        self.assertEqual(0,self.count(self.buy.slot_claims));self.assertEqual(["tq"],self.fake.requests)
        self.assertEqual(1,self.count(self.g.dispatch_journal));self.assertEqual(1,self.dedicated.health()["terminal_cash_commits"])
        self.assertEqual(0,self.ordinary_reads);self.assertLessEqual(self.max_physical,1)
        return result

    def independent_custody(self):
        with self.engine.connect() as db:
            row=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
        q=self.original_qty+self.qty;average=Decimal("53.87" if self.held else "52.9")
        balance=TQQQBalanceWitness(self.us,self.ident.lifecycle_id,row["snapshot_id"],"dedicated-original-custody",
            row["revision"],q,q,average,"",True)
        self.assertNotEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_tqqq_custody(witness=balance,writer_term=1))
        balance=replace(balance,source_digest=balance_digest(balance))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_tqqq_custody(witness=balance,writer_term=1))
        self.assertTrue(self.state()["cycle"]["custody_proven"])
        return balance

    def restart_owned_cash(self):
        old=self.dedicated;before=(self.book_reads,self.cash_reads,self.dedicated.health()["terminal_cash_commits"])
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.assertEqual("TERMINAL_CASH_OWNER_FENCED",old.step(self.driver))
        self.launch_owned();self.advance(1)
        self.until(lambda:self.dedicated.health()["status"]=="NO_TERMINAL_BUY")
        self.assertEqual((before[0],before[1],0),(self.book_reads,self.cash_reads,self.dedicated.health()["terminal_cash_commits"]))
        for d in self.digests:self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        self.assertEqual(["tq"],self.fake.requests);self.assertEqual(1,self.count(self.g.dispatch_journal))

    def next_unit(self,cash_state,balance):
        prior=self.state()["cycle"];old=prior["state"];last_term=self.s.owner.term
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        from trader.compact_core_v4.decision_events import Scope
        from trader.us.infinite.models import InfiniteState,Status,PositionSnapshot
        from trader.us.infinite.config import InfiniteConfig
        from trader.compact_core_v4.tqqq_native_buy import TQQQBuyWitness,witness_digest
        self.us=Scope("US",self.us.account,date(2026,12,24),self.us.epoch);self.now=us.at(10,15,1,day=self.us.trading_date)
        self.work=DecisionWorkset(self.us,frozenset(self.symbols),frozenset({"TQQQ"}),frozenset({"B"}),frozenset({"B"}))
        self.runtime=self.reopen();self.runtime._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        for lane in (Lane.ENTRY,Lane.INFINITE_PROTECTION):self.runtime._inbox.initialize(self.us,lane,capacity=4,term=1)
        state=InfiniteState(cycle_id="tqqq-life",cycle_start_date=date(2026,12,1),status=Status.ACTIVE,
            core_filled_notional=float(old["core_filled_notional"]),reserve_filled_notional=float(old["reserve_filled_notional"]),
            last_buy_date=date.fromisoformat(old["last_buy_date"]),anchor_price=old["anchor_price"],metadata=old["metadata"])
        self.w=TQQQBuyWitness(self.us,InfiniteConfig(),state,PositionSnapshot(33,33,53.87,52,"NASDAQ"),self.w.overlay,False,False,
            Decimal(0),Decimal(0),self.spendable,cash_state["snapshot"],balance.new_snapshot_id,self.now,"",True)
        self.w=replace(self.w,native_source_digest=witness_digest(self.w));self.h=verify_holdings(scope=self.us,
            broker_rows=(BrokerHolding(self.us,"TQQQ",33,33),),ledger_rows=(OwnershipWitness(self.us,"TQQQ","TQQQ_INFINITE","tqqq-life",33),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.wire_start(self.runtime,[NativeSubscription("TQQQ","NASDAQ")],term=last_term+1)
        claim=native_health.OwnedTQQQHealth.native_claim(self,self,"52");good=self.w
        self.w=replace(good,state=replace(good.state,metadata={**good.state.metadata,"last_buy_fill_price":60}))
        self.w=replace(self.w,native_source_digest=witness_digest(self.w))
        self.assertEqual("TQQQ_PREVIOUS_NATIVE_BUY_SETTLEMENT_REQUIRED",self.reserve(claim,"tq2").status)
        self.w=good;self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim,"tq2").status)
        with self.engine.connect() as db:r=db.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="tq2")).mappings().one()
        self.assertEqual(prior["state_digest"],r["native_tqqq_buy_proof"]["data"]["prior_state_digest"])
        arm=self.arm_inputs("tq2")|dict(cash_snapshot_id=cash_state["snapshot"],custody_snapshot_id=balance.new_snapshot_id)
        permit=self.runtime.arm_buy(**arm);self.assertIsNotNone(permit);fake=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.runtime.dispatch_buy_fake(permit,fake,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_buy_fake(permit,fake,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertEqual(["tq2"],fake.requests)
        client="TQQQ_INF_V3:tqqq-life:2026-12-24:BUY";broker="000125";ident=arm["identity"]
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,ident,"TQQQ","tq2",client,broker,"BUY"))
        d=self.runtime.receipts.receive(identity=ident,symbol="TQQQ",attempt_id="tq2",
            observation=us.receipt(ident,client,broker,"BUY",4,4,"51.9"),authoritative_fill=True)
        self.assertEqual("APPLIED",self.runtime.receipts.drain(d));self.assertEqual("APPLIED",self.runtime.receipts.drain(d))
        with self.engine.connect() as db:row=db.execute(sa.select(self.buy.tqqq_cycle_state)).mappings().one()
        self.assertEqual(("tq2",37,1985400000),(row["attempt_id"],row["holding"],row["core_micros"]))
        self.assertEqual(2,self.count(self.g.dispatch_journal))

    def owned_lifecycle(self,held):
        self.prepare_partial(held);self.partial_no_source();before=self.full_receipt()
        self.assertEqual((),_discover(self.runtime));self.assertEqual(1,len(_discover(self.runtime,dedicated_tqqq=True)))
        # Actual ordinary account callback owns the shared physical source.
        # The dedicated cash worker must not even acquire its book yet.
        self.block_balance=True;self.advance(10,cash=False);self.assertTrue(self.balance_entered.wait(10))
        self.advance(10,balance=False)
        self.until(lambda:self.dedicated.health()["status"]=="BALANCE_READ_ACTIVE")
        self.assertEqual((0,0),(self.book_reads,self.cash_reads));self.assertEqual(before,self.state())
        self.block_balance=False;self.balance_release.set()
        self.until(lambda:self.balance_cadence.health()["original_observed_at"]==self.now.isoformat())
        self.bad_book=True;self.advance_cash_due()
        self.until(lambda:self.dedicated.health()["status"]=="TERMINAL_BOOK_FEE_UNPROVEN")
        self.assertEqual((1,0),(self.book_reads,self.cash_reads));self.assertEqual(before,self.state())
        self.bad_book=False;self.block_book=True;self.advance_cash_due()
        self.assertTrue(self.book_entered.wait(10))
        self.assertEqual("TERMINAL_CASH_OWNER_FENCED",self.dedicated.step(self.driver))
        prior_reads=self.balance_reads;self.advance(10,cash=False)
        self.until(lambda:self.balance_reads>prior_reads and self.balance_cadence.health()["original_observed_at"]==self.now.isoformat()
            and self.balance_cadence.snapshot_hint(self.healthy) is not None)
        self.hold_wave();self.assertEqual(before,self.state());self.assertEqual((2,0),(self.book_reads,self.cash_reads))
        self.block_cash=True;self.book_release.set();self.assertTrue(self.cash_entered.wait(10))
        reads=self.balance_reads;self.advance(10,cash=False)
        self.until(lambda:self.balance_cadence.health()["status"]=="BALANCE_READ_ACTIVE")
        self.assertEqual(reads,self.balance_reads);self.hold_wave();self.assertEqual(before,self.state())
        started=monotonic();self.cash_release.set();done=self.verify_terminal_owned(before);ms=(monotonic()-started)*1000
        self.assertEqual((2,1),(self.book_reads,self.cash_reads));self.restart_owned_cash()
        self.assertFalse(self.state()["cycle"]["custody_proven"])
        balance=self.independent_custody()
        if held:self.next_unit(done,balance)
        else:self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_TQQQ_NATIVE_CASH",dict(load=self.load,initial=not held,native_partial_full=True,
            raw_alias_denied=True,book_block_protection=True,ordinary_blocked_source_get0=True,physical_overlap=max(0,self.max_physical-1),
            terminal_once=True,custody_unchanged_until_original=True,restart=True,next_unit=held,duplicates=0,
            final_cash_ms=ms),flush=True)

    def test_owned_existing_cycle_cash_then_next_native_unit(self):
        if BASELINE:self.skipTest("candidate only")
        self.owned_lifecycle(True)

    def test_owned_initial_cycle_cash_no_inferred_custody(self):
        if BASELINE:self.skipTest("candidate only")
        self.owned_lifecycle(False)

    def late_source(self,stop):
        self.prepare_partial(True);self.partial_no_source();before=self.full_receipt()
        self.block_cash=True;self.advance(10,balance=False)
        self.assertTrue(self.cash_entered.wait(10))
        updated=Event();captured=Event();release=Event();raw=self.driver._source_clock
        from threading import current_thread
        def updated_cash(conn,cursor,statement,parameters,ctx,many):
            if (statement.lstrip().startswith("UPDATE "+self.buy.cash.name+" SET ") and "snapshot_id=" in statement
                    and "spendable_micros=" in statement):
                if not stop:self.now+=timedelta(seconds=29.9)
                updated.set()
        def late_clock():
            stamp=raw()
            if updated.is_set() and current_thread().name=="cc-v4-native_tqqq_terminal_cash" and not captured.is_set():
                captured.set();self.assertTrue(release.wait(10))
            return stamp
        sa.event.listen(self.engine,"after_cursor_execute",updated_cash)
        try:
            with patch.object(self.driver,"_source_clock",side_effect=late_clock):
                self.cash_release.set();self.assertTrue(captured.wait(10))
                if stop:
                    self.assertEqual("STOP_PENDING",self.driver.stop(timeout=0).status);release.set()
                else:
                    with self.driver._coordinator._lock:
                        started=monotonic();release.set();sleep(.22);held=monotonic()-started
                    self.assertGreaterEqual(held,.2)
                self.until(lambda:self.dedicated.health()["status"]=="OWNED_TERMINAL_CASH_SOURCE_FENCED")
        finally:release.set();sa.event.remove(self.engine,"after_cursor_execute",updated_cash)
        self.assertEqual(before,self.state());self.assertEqual(0,self.dedicated.health()["terminal_cash_commits"])
        if stop:
            self.assertEqual("STOPPED",self.driver.stop(timeout=10).status);self.launch_owned()
        self.block_cash=False
        # Return to whole native quote seconds if needed, never reset source age.
        if self.now.microsecond:self.now=self.now.replace(microsecond=0)+timedelta(seconds=1)
        self.advance(10,balance=False);self.verify_terminal_owned(before)
        self.assertEqual((2,2),(self.book_reads,self.cash_reads))
        print("OWNED_TQQQ_NATIVE_CASH_LATE",dict(load=self.load,owner_revoked=stop,late_ttl=not stop,
            rollback=True,fresh_retry_terminal_once=True,duplicates=0),flush=True)

    def test_owned_dedicated_late_owner_revocation_rolls_back(self):
        if BASELINE:self.skipTest("candidate only")
        self.late_source(True)

    def test_owned_dedicated_post_clock_wait_expiry_rolls_back(self):
        if BASELINE:self.skipTest("candidate only")
        self.late_source(False)

    def test_owned_dedicated_discovery_db_fault_truthful(self):
        if BASELINE:self.skipTest("dedicated candidate only")
        self.prepare_partial(True);self.partial_no_source();before=self.full_receipt()
        from threading import current_thread
        hits=[];codes=[]
        names=(self.g.dispatch_journal.name,self.runtime._buy.outcomes.name,self.buy.reserved.name)
        def fault(conn,cursor,statement,parameters,ctx,many):
            if current_thread().name=="cc-v4-native_tqqq_terminal_cash" and not hits and all(n in statement for n in names):
                hits.append(1)
                # Real deterministic PG failure on the exact read-only
                # linked possible-send proof, not a mocked success/error flag.
                return "SELECT 1/0",()
            return statement,parameters
        def report(ctx):
            code=getattr(ctx.original_exception,"pgcode",None)
            if code:codes.append(code)
        sa.event.listen(self.engine,"before_cursor_execute",fault,retval=True)
        sa.event.listen(self.engine,"handle_error",report)
        try:
            self.advance_cash_due()
            expected="NO_TERMINAL_BUY" if FAULT_BASELINE else "TERMINAL_CASH_SOURCE_UNPROVEN"
            self.until(lambda:hits==[1] and "22012" in codes and self.dedicated.health()["status"]==expected)
        finally:
            sa.event.remove(self.engine,"handle_error",report);sa.event.remove(self.engine,"before_cursor_execute",fault)
        self.assertEqual(before,self.state());self.assertEqual((0,0),(self.book_reads,self.cash_reads))
        self.advance_cash_due();self.verify_terminal_owned(before)
        print("OWNED_TQQQ_LINK_DB_FAULT",dict(load=self.load,old_false_empty=FAULT_BASELINE,actual_sqlstate22012=True,
            source_reads_on_error=0,fresh_terminal_once=True,duplicates=0),flush=True)

for _n in dir(native.TQQQRuntime):
    if _n.startswith("test_"):setattr(OwnedTQQQCash,_n,None)
