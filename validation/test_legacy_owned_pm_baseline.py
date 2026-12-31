"""Actual #859 owned phase handoff with #822/legacy observer prototype.
Synthetic NYSE source and full original account, no real KIS or orders.
"""
from datetime import timedelta
from dataclasses import replace
from decimal import Decimal
from threading import Event,current_thread
from time import monotonic,sleep
import json,os
from unittest.mock import patch
import sqlalchemy as sa

import test_owned_us_session_driver as owned
import test_us_prepared_lifecycle as lifecycle
from test_owned_phase_handoff_baseline import OwnedPhaseHandoffCandidate,at,plan
from test_balance_poll import witness
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket
from trader.compact_core_v4.owned_us_phase_handoff import IsolatedUSPhaseHandoff
from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
from trader.compact_core_v4.owned_native_minute_entry import IsolatedOwnedNativeMinuteEntry
from trader.compact_core_v4.owned_legacy_v2_observer import IsolatedOwnedLegacyV2Observer,LegacyOriginalHistoryBooks
from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
from trader.compact_core_v4.recovery_sources import CustodyRow,OriginalOrder,OriginalBook,order_rows_digest
from trader.compact_core_v4.us_legacy_v2_observation import LegacyV2Order,LegacyV2History,LegacyV2Lifecycle
from trader.us.entry_exit_contract import build_us_entry_exit_contract
from trader.compact_core_v4.decision_events import ClockSource

class LegacyPhaseFixture(owned.OwnedDriverTest):
    def wire_start(self,rt,subs,**kwargs):
        return super().wire_start(rt,tuple(subs)+(NativeSubscription("DHR","NYSE"),NativeSubscription("TMO","NYSE")),**kwargs)

    def packet(self,symbol,mark):
        f=super().packet(symbol,mark)
        return f.replace("DNAS"+symbol,"DNYS"+symbol,1) if symbol in ("DHR","TMO") else f

    def native_rows(self):
        return tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in self.hp.proven)+(
            CustodyRow("DHR",4,4),CustodyRow("TMO",6,6))

    def refresh(self):
        c=self.c;res=c.runtime.refresh_pb1_balance_source(read_balance=lambda scope:witness(scope,c.account,c.now,self.native_rows()))
        self.assertEqual("BALANCE_SOURCE_VERIFIED",res.source_status);self.snaps=dict(res.snapshots)

class LegacyOwnedPMBaseline(OwnedPhaseHandoffCandidate):
    def setUp(self):
        original=lifecycle.PreparedLifecycle.holdings
        def holdings(f,*a,**kw):
            h=original(f,*a,**kw)
            broker=tuple(BrokerHolding(f.us,p.symbol,p.quantity,p.orderable) for p in h.proven)
            owners=tuple(OwnershipWitness(f.us,p.symbol,p.owner,p.cycle_id,p.quantity) for p in h.proven)
            return verify_holdings(scope=f.us,broker_rows=broker+(BrokerHolding(f.us,"DHR",4,4),BrokerHolding(f.us,"TMO",6,6)),
                ledger_rows=owners+(OwnershipWitness(f.us,"TMO","US_STANDARD",None,6),),
                broker_snapshot_complete=True,ledger_scope_verified=True)
        with patch.object(owned,"OwnedDriverTest",LegacyPhaseFixture),patch.object(lifecycle.PreparedLifecycle,"holdings",holdings):
            super().setUp()
        self.assertEqual(frozenset({"DHR","TMO"}),self.c.runtime.verified_workset.holding_proof.legacy_unbound_symbols)
        self.legacy_clock=[0.];self.history_calls=[];self.account_calls=[];self.last_balance=None
        self.legacy_block=Event();self.legacy_release=Event();self.addCleanup(self.legacy_release.set)
        self.block_history=False

    def account(self,scope):
        c=self.c;self.assertEqual(c.us,scope)
        self.account_calls.append((c.now,current_thread().name))
        self.last_balance=witness(scope,c.account,c.now,self.h.native_rows())
        return self.last_balance

    def original_history_books(self,scope,symbol):
        c=self.c;self.assertEqual(c.us,scope)
        old=c.us.trading_date-timedelta(days=5);reduction=c.us.trading_date-timedelta(days=1)
        qty,sold,number={"DHR":(8,4,"101"),"TMO":(9,3,"102")}[symbol]
        with patch.dict("os.environ",{"US_SWING_EXIT_MODE":"LEGACY_V2","US_HARD_STOP_PCT":"0.06",
                "US_DEFAULT_ENTRY_BOOK":"SWING_BOOK","US_DEFAULT_ENTRY_HORIZON":"SWING_CARRY"}):
            contract=build_us_entry_exit_contract(dict(symbol=symbol,strategy_owner="US_STANDARD"))
        life="original-legacy-lifecycle-"+symbol
        buy=OriginalOrder(symbol,"NYSE",number,"BUY",qty,qty,0,0,Decimal(qty*100))
        sell=OriginalOrder(symbol,"NYSE",str(int(number)+100),"SELL",sold,sold,0,0,Decimal(sold*110))
        orders=(LegacyV2Order(scope,old,buy,"US_STANDARD","ENTRY:US_STANDARD:"+symbol,contract["sha256"],"FILLED"),
            LegacyV2Order(scope,reduction,sell,"US_STANDARD",life,contract["sha256"],"FILLED"))
        hist=LegacyV2History(scope,symbol,"NYSE",life,old,c.now,json.dumps(contract),Decimal(100),orders,True,True,
            LegacyV2Lifecycle("practice",scope.account,scope.epoch,"US_STANDARD",life,old,True),"")
        hist=replace(hist,digest=hist.evidence_digest())
        # Fresh synthetic original query at callback time, not re-dating an
        # earlier captured result. Exact dated all-pages book source remains.
        books=tuple(OriginalBook("US",c.account,day,c.now,"kis_authenticated_order_book",True,
            "fixture-original-"+day.isoformat(),1,True,True,True,True,True,rows,order_rows_digest(rows))
            for day,rows in ((old,(buy,)),(reduction,(sell,)),(scope.trading_date,())))
        return LegacyOriginalHistoryBooks(hist,books)

    def history(self,scope,symbol):
        self.history_calls.append((symbol,self.c.now,current_thread().name))
        result=self.original_history_books(scope,symbol)
        if self.block_history and symbol=="DHR":
            self.legacy_block.set();self.assertTrue(self.legacy_release.wait(25))
        return result

    def launch_am_legacy(self):
        h=self.h;c=self.c
        c.now=at(12,55,day=self.scope.trading_date)
        self.source=IsolatedOwnedNativeMinuteEntry(runtime=c.runtime,read_minutes=self.read,
            evaluate_entry=self.evaluate_entry,clock=lambda:self.mono[0],interval=5)
        recovery=h.make_recovery(blocked=False,owner="legacy-phase-am",block_balance=False)
        self.addCleanup(h.boundary_release.set)
        self.balance=IsolatedOwnedNativeBalanceCadence(runtime=c.runtime,read_balance=self.account,
            initial_delay=5,clock=lambda:self.legacy_clock[0],initial_pb1_capacity_per_symbol=4)
        self.history_source=self.history
        self.observer=IsolatedOwnedLegacyV2Observer(runtime=c.runtime,balance_cadence=self.balance,
            read_history_books=self.history_source,interval=5)
        def evaluate(claim):
            symbol=claim.item.event.symbol;hint=self.balance.snapshot_hint(symbol)
            if hint is not None:h.snaps[symbol]=hint
            return h.evaluate(claim)
        self.driver=IsolatedUSSessionDriver(coordinator=h.coordinator,bridge=h.bridge,recovery=recovery,
            evaluate=evaluate,urgent_inputs=h.urgent_inputs,term=1,interval=.05,minute_entry=self.source,
            balance_cadence=self.balance,legacy_observer=self.observer)
        h.driver=self.driver
        self.assertTrue(self.driver.start())
        h.until(lambda:self.balance.health()["next_due_monotonic"] is not None)
        self.legacy_clock[0]=5
        h.until(lambda:self.balance.health()["status"]=="BALANCE_SOURCE_VERIFIED")
        for symbol in h.symbols:h.push(symbol,100)
        h.push("DHR",93);h.push("TMO",101)
        h.until(lambda:all(self.driver.health()["protection"].get(s,{}).get("last_status")=="CANONICAL_HOLD_RECORDED" for s in h.symbols),
            seconds=30)
        return self.observer

    def create_handoff(self):
        h=self.h;c=self.c;self.new_sockets=[];self.roster_reads=0
        def read(scope):
            self.roster_reads+=1;return self.account(scope)
        def factory():
            socket=FixtureNativeSocket();self.new_sockets.append(socket);return socket
        def evaluate(rt,claim):
            symbol=claim.item.event.symbol
            hint=self.driver._balance_cadence.snapshot_hint(symbol)
            if hint is not None:h.snaps[symbol]=hint
            return h.evaluate(claim)
        target=plan(c.us,"afternoon",cutoff=at(15,40,day=c.us.trading_date))
        return IsolatedUSPhaseHandoff(old=self.driver,target=target,prep_journal=c.journal,commitments=c.expected,
            subscriptions=h.coordinator.subscriptions,read_balance=read,transport_factory=factory,read_minutes=self.read,
            evaluate_entry=lambda rt,claim:self.evaluate_entry(claim),evaluate=evaluate,urgent_inputs=lambda rt,s:h.urgent_inputs(s),
            read_boundary_balance=lambda **kw:witness(c.us,c.account,c.now,h.native_rows()),read_original=lambda **kw:None)

    def pm_native_without_observer(self,handoff):
        h=self.h;c=self.c
        self.advance_handoff(handoff)
        self.assertEqual(frozenset({"DHR","TMO"}),c.runtime.verified_workset.holding_proof.legacy_unbound_symbols)
        self.assertIsNone(self.driver._legacy_observer);self.assertIsNone(self.driver.health()["legacy_v2_observer"])
        h.until(lambda:self.driver._balance_cadence.health()["next_due_monotonic"] is not None)
        self.legacy_clock[0]=5
        h.until(lambda:self.driver._balance_cadence.health()["status"]=="BALANCE_SOURCE_VERIFIED")
        self.assertEqual(2,self.roster_reads) # handoff original roster + owned PM cadence, no observer GET
        before=len(self.history_calls);h.results=[]
        for s in h.symbols:h.push(s,100)
        h.push("DHR",93);h.push("TMO",101)
        def quote(s):
            return h.gate.read(c.us,s,now=c.now,max_source_age=timedelta(seconds=5),max_observed_age=timedelta(seconds=5),require_two_sided=False)
        h.until(lambda:quote("DHR") is not None and quote("TMO") is not None)
        h.until(lambda:all(self.driver.health()["protection"].get(s,{}).get("last_status")=="CANONICAL_HOLD_RECORDED" for s in h.symbols),seconds=30)
        sleep(.2);self.assertEqual(before,len(self.history_calls))
        auto=0;manual=[]
        for symbol in ("DHR","TMO"):
            q=quote(symbol);self.assertEqual(ClockSource.NATIVE_EXCHANGE,q.event.clock_source)
            self.assertEqual(1,(q.event.observed_at-q.event.source_at).total_seconds())
            evidence=self.original_history_books(c.us,symbol)
            out=c.runtime.observe_legacy_pb1_hard_stop(symbol=symbol,history=evidence.history,books=evidence.books,
                balance=self.last_balance,gate=h.gate,owner=h.s.owner,native_price_field="bid",max_quote_age=timedelta(seconds=5))
            self.assertEqual("HARD_STOP_OBSERVED",out.status)
            self.assertFalse(out.full_protection_assessed or out.order_authorized);manual.append(out.hard_stop_touched)
        self.assertEqual([True,False],manual)
        self.assertEqual(0,c.count(c.g.reservations));self.assertEqual(0,c.count(c.buy.reserved))
        self.assertEqual([],self.transport.requests);self.assertEqual([],h.fake.requests)
        with c.engine.connect() as db:
            e=c.runtime._inbox.events
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(e).where(e.c.symbol.in_(("DHR","TMO")))).scalar_one())
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        return dict(load=self.load,pm_native_quotes=2,pm_automatic=auto,pm_manual=2,pm_touched=1,new_generation=2,
            pm_source_reads=2,canonical_holds=len(h.symbols),legacy_events=0,buy=0,orders=0)

    def test_am_owned_legacy_lost_from_actual_pm_successor(self):
        observer=self.launch_am_legacy();h=self.h
        h.until(lambda:all(observer.health()["observations"].get(s,{}).get("status")=="HARD_STOP_OBSERVED" for s in ("DHR","TMO")),seconds=20)
        self.assertEqual((True,False),tuple(observer.health()["observations"][s]["hard_stop_touched"] for s in ("DHR","TMO")))
        self.assertEqual(2,len(self.history_calls));self.assertEqual(1,len(self.account_calls))
        old=self.driver;self.switch_clock();self.legacy_clock[0]=0
        handoff=self.create_handoff();result=self.pm_native_without_observer(handoff)
        self.assertEqual("LEGACY_OWNER_FENCED",observer.step(old))
        print("OWNED_LEGACY_PM_BASELINE",dict(am_automatic=2,**result),flush=True)

    def test_old_legacy_callback_pending_prevents_new_pm_owner_until_return(self):
        self.block_history=True;observer=self.launch_am_legacy();h=self.h
        self.assertTrue(self.legacy_block.wait(15));self.assertEqual("DHR",observer.health()["active_symbol"])
        old=self.driver;self.switch_clock();self.legacy_clock[0]=0
        handoff=self.create_handoff()
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            status=handoff.step(timeout=.05)
        self.assertEqual("PM_OLD_STOP_PENDING",status)
        self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets)));self.assertIsNone(handoff.successor)
        self.assertTrue(h.gate.is_current(self.old_owner));self.assertEqual("STOP_PENDING",old._state)
        self.legacy_release.set()
        result=self.pm_native_without_observer(handoff)
        self.assertEqual("LEGACY_SOURCE_SUPERSEDED",observer.health()["observations"]["DHR"]["status"])
        self.assertIsNone(observer.health()["observations"]["DHR"]["hard_stop_touched"])
        print("OWNED_LEGACY_PM_PENDING_BASELINE",dict(old_stop_pending=True,new_reads_before_return=0,new_socket_before_return=0,old_result_discarded=True,**result),flush=True)
