"""Owned native US AM→PM legal window gap: actual test-only predecessor."""
from datetime import date,datetime,timedelta
from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
from time import monotonic,sleep
import json
import os
import unittest
from unittest.mock import patch
import sqlalchemy as sa

import test_owned_us_session_driver as owned
import test_us_prepared_lifecycle as lifecycle
import test_isolated_ws_supervisor as wire
from test_us_session_gate import at,plan
from test_kr_session_gate import at as kat,window as kwindow
from tests.compact_core_v4.test_us_entry_advisory import build
from trader.compact_core_v4.decision_events import Scope,Lane,ClockSource
from trader.compact_core_v4.us_prepared_session import IsolatedPreparedUSSessionRuntime
from trader.compact_core_v4.owned_native_minute_entry import IsolatedOwnedNativeMinuteEntry,NativeMinuteBatch,NativeMinuteRecord
from trader.compact_core_v4.isolated_us_session_driver import IsolatedUSSessionDriver
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket
from trader.compact_core_v4.ws_reconnect_coordinator import IsolatedWSReconnectCoordinator
from trader.compact_core_v4.ws_owner import WSPhase
from trader.compact_core_v4.us_entry_policy import evaluate_us_frozen_entry_policy
from trader.compact_core_v4.us_entry_advisory import evaluate_us_entry_advisory
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.buy_cash_gate import _micros
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.execution_state import SemanticActionIdentity

class OwnedPhaseHandoffBaseline(unittest.TestCase):
    def setUp(self):
        if os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("actual isolated PG only")
        self.load=0 if getattr(self,"FORCE_ZERO",False) else int(os.getenv("CC_V4_PM_LOAD","5"));self.mono=[0.]
        self.provide=False;self.callbacks=[];self.reads=[];self.transport=FakeTransport("lost_ack")
        self.h=owned.OwnedDriverTest("test_owned_native_workers_with_blocked_stage4")
        self.addCleanup(self.h.doCleanups)
        orig=lifecycle.PreparedLifecycle.setUp
        def normal(c):
            orig(c);c.scope=replace(c.scope,trading_date=date(2026,12,23))
        def open_am(c,holdings,expected):
            return self.runtime(c,holdings,expected,"am")
        original_hard=owned.hard_fixture
        def scoped_witness(scope,*args,**kw):
            # Existing helper hard-codes the early-close date for its discarded
            # quote. Re-use its native policy contract/position, but bind the
            # independent witness to the actual normal-day test scope.
            _,proof=original_hard(replace(scope,trading_date=date(2026,12,24)),*args,**kw)
            proof["evidence"]=proof["evidence"]|dict(scope=scope)
            proof["now"]=at(10,0,day=scope.trading_date)
            return None,proof
        existing_refresh=owned.OwnedDriverTest.refresh
        def scoped_refresh(h):
            if h.symbols:return existing_refresh(h)
            from test_balance_poll import witness
            res=h.c.runtime.poll_balance_source(read_balance=lambda scope:witness(scope,h.c.account,h.c.now,()))
            self.assertEqual("BALANCE_SOURCE_VERIFIED",res.status);h.snaps={}
        with patch.object(lifecycle.PreparedLifecycle,"setUp",normal),patch.object(lifecycle.PreparedLifecycle,"open",open_am),patch.object(owned,"hard_fixture",scoped_witness),patch.object(owned.OwnedDriverTest,"refresh",scoped_refresh):
            self.h.prepare(self.load,include_candidate=True,preserve_now=True)
        c=self.c=self.h.c
        self.scope=c.us;self.symbol=c.symbol
        self.pm_item,self.pm_quote,self.pm_now,rows=build(self.scope,222,symbol=self.symbol)
        self.assertEqual(at(13,12,day=self.scope.trading_date),self.pm_now)
        self.records=tuple(NativeMinuteRecord(json.dumps(row,sort_keys=True),i,
            datetime.fromisoformat(row["time_et"])+timedelta(minutes=1),True) for i,row in enumerate(rows))
        self.assertEqual(222,len(self.records))
        self.assertTrue(self.pm_item.window.opening_complete);self.assertFalse(self.pm_item.window.coverage_has_gap)
        self.frozen=c.runtime.frozen_prep;self.work=c.runtime._workset
        self.addCleanup(lambda:self.driver.stop(timeout=10) if hasattr(self,"driver") else None)

    def runtime(self,c,holdings,expected,phase):
        d=c.us.trading_date
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            return IsolatedPreparedUSSessionRuntime(gateway=c.g,cash_gate=c.buy,
                window=plan(c.us,phase,cutoff=at(15,40,day=d) if phase=="afternoon" else None),
                protection_window=plan(c.us,"protection_day",cutoff=at(9,30,day=d)),
                holdings=holdings,prep_journal=c.journal,commitments=expected,clock=lambda:c.now,writer_term=1)

    def read(self,scope,symbol,after):
        self.assertEqual(self.scope,scope)
        if symbol==self.symbol:
            self.reads.append((self.c.runtime._gate.window.owner,self.provide,after))
            rows=self.records if self.provide and after is None else ()
        else:rows=()
        return NativeMinuteBatch(scope,symbol,"KIS_OVERSEAS_1M","fixture-PM-original-"+symbol,after,rows,True,True)

    def launch(self,phase):
        h=self.h;c=self.c
        self.source=IsolatedOwnedNativeMinuteEntry(runtime=c.runtime,read_minutes=self.read,
            evaluate_entry=self.evaluate_entry,clock=lambda:self.mono[0],interval=5)
        recovery=h.make_recovery(blocked=getattr(self,"block_old",False),owner="phase-"+phase,
            block_balance=not getattr(self,"block_old",False))
        self.addCleanup(h.boundary_release.set)
        optional={}
        if getattr(self,"optional_cadences",False):
            from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
            from trader.compact_core_v4.owned_terminal_buy_cash import IsolatedOwnedTerminalBuyCashCadence
            from test_balance_poll import witness
            from trader.compact_core_v4.recovery_sources import CustodyRow
            self.optional_clock=[0.];self.terminal_clock=[0.]
            def bal(scope):return witness(scope,c.account,c.now,tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in h.hp.proven))
            def no_terminal(*args):self.fail("no terminal source in empty phase quota control")
            self.no_terminal=no_terminal
            optional=dict(balance_cadence=IsolatedOwnedNativeBalanceCadence(runtime=c.runtime,read_balance=bal,
                initial_delay=5,clock=lambda:self.optional_clock[0],initial_pb1_capacity_per_symbol=4),
                terminal_cash_cadence=IsolatedOwnedTerminalBuyCashCadence(runtime=c.runtime,read_book_fee=no_terminal,
                    read_cash_account=no_terminal,initial_delay=5,clock=lambda:self.terminal_clock[0]),
                tqqq_terminal_cash_cadence=IsolatedOwnedTerminalBuyCashCadence(runtime=c.runtime,read_book_fee=no_terminal,
                    read_cash_account=no_terminal,initial_delay=5,clock=lambda:self.terminal_clock[0],dedicated_tqqq=True))
        self.driver=IsolatedUSSessionDriver(coordinator=h.coordinator,bridge=h.bridge,recovery=recovery,
            evaluate=h.evaluate,urgent_inputs=h.urgent_inputs,term=1,interval=.05,minute_entry=self.source,**optional)
        h.driver=self.driver;self.assertTrue(self.driver.start())
        if phase=="afternoon":
            for i in range(len(h.symbols)+1):
                h.until(lambda:len(h.socket.submitted)>i)
                h.socket.incoming.append(wire.ack(h.socket.submitted[i]))
            h.until(lambda:self.driver.health()["subscription_ready"])

    def switch_clock(self):
        self.c.now=self.pm_now
        h=self.h
        old=h.coordinator
        self.old_rt=self.c.runtime;self.old_owner=h.s.owner
        self.assertEqual("DRIVER_ACTIVE_REUSED",old.step(phase=WSPhase.TRADE_PM,
            subscriber_enabled=True,native_network_allowed=True,verified_owner=True,now_mono=monotonic()))
        self.assertEqual("am",self.old_rt._gate.window.owner)
        self.assertFalse(self.old_rt._gate.allows(self.scope,entry=True))
        self.assertTrue(self.old_rt._protection_gate.allows(self.scope,entry=False))
        self.assertTrue(plan(self.scope,"afternoon",cutoff=at(15,40,day=self.scope.trading_date)).allows(self.scope,Lane.ENTRY,self.pm_now))

    def wave(self,symbols=None):
        h=self.h;c=self.c
        healthy=tuple(symbols or h.symbols)
        h.refresh();h.results=[]
        for symbol in healthy:h.push(symbol,100)
        h.until(lambda:len(h.results)==len(healthy),seconds=30)
        h.until(lambda:all(self.driver.health()["protection"].get(s,{}).get("last_status")=="CANONICAL_HOLD_RECORDED"
            and self.driver.health()["protection"].get(s,{}).get("last",0)>=h.starts[s] for s in healthy),seconds=30)
        last={s:self.driver.health()["protection"][s]["last"] for s in healthy}
        self.assertTrue(all(last[s]>=h.starts[s] for s in healthy));return last

    def quote(self):
        c=self.c;h=self.h
        h.socket.incoming.append(c.native_packet(self.symbol,c.now-timedelta(seconds=1),
            self.pm_quote.last,self.pm_quote.bid,self.pm_quote.ask))
        q=lambda:h.gate.read(c.us,self.symbol,now=c.now,max_source_age=timedelta(seconds=5),
            max_observed_age=timedelta(seconds=5),require_two_sided=True)
        h.until(lambda:q() is not None);c.inputs["quote"]=q();c.inputs["limit_price"]=self.pm_quote.ask
        c.policy=c.policy|dict(snapshot_at=c.now,projected_risk=c.policy["projected_risk"]|dict(snapshot_at=c.now.isoformat()))
        ans=evaluate_us_entry_advisory(self.pm_item,quote=c.inputs["quote"],now=c.now,style=c.inputs["style"],
            prep=c.inputs["prep"],thresholds=c.inputs["thresholds"],verified_quote_owner=True,max_quote_age=timedelta(seconds=15))
        self.assertEqual("READY",ans["state"],str(ans))

    def evaluate_entry(self,claim):
        c=self.c;self.callbacks.append(claim)
        self.assertEqual("am" if getattr(self,"am_buy",False) else "afternoon",c.runtime._gate.window.owner)
        self.assertIs(claim.item.event.clock_source,ClockSource.NATIVE_EXCHANGE)
        self.assertEqual(self.records[-1].original_observed_at,claim.item.event.observed_at)
        self.assertEqual(30,len(claim.item.window.opening_bars))
        self.assertEqual(15,len(claim.item.window.recent_bars))
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",c.reserve(c.runtime,claim,c.policy))
        _,_,admission=evaluate_us_frozen_entry_policy(scope=c.us,symbol=c.symbol,style=c.inputs["style"],
            now=c.now,final_qty=2,**c.policy)
        with c.engine.connect() as db:
            rows=db.execute(sa.select(c.g.custody.c.symbol,c.g.custody.c.snapshot_id,c.g.custody.c.revision,
                c.g.custody.c.holding,c.g.custody.c.orderable).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account)).all()
            rev=db.execute(sa.select(c.buy.cash.c.revision).where(c.buy.cash.c.market=="US")).scalar_one()
        risk=BuyRiskPreIOProof(admission,rev,c.holdings(),tuple(sorted(tuple(r) for r in rows)),2,
            _micros(c.inputs["limit_price"],"USD"),True,"fixture-risk",timedelta(seconds=15))
        checks=dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True,risk_proof=risk)
        permit=c.runtime.arm_buy(identity=c.inputs["identity"],symbol=c.symbol,attempt_id="a",writer_term=1,
            custody_snapshot_id=c.inputs["custody_snapshot_id"],cash_snapshot_id=c.inputs["cash_snapshot_id"],prep_policy=c.policy,entry_style=c.inputs["style"],**checks)
        self.assertIsNotNone(permit)
        self.assertEqual("FAKE_ACK_LOST",c.runtime.dispatch_buy_fake(permit,self.transport,**checks))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",c.runtime.dispatch_buy_fake(permit,self.transport,**checks))

    def manual_pm(self):
        h=self.h;c=self.c
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        self.provide=False
        c.runtime=self.runtime(c,h.hp,c.expected,"afternoon");c.inbox=c.runtime._inbox
        self.assertEqual(self.frozen,c.runtime.frozen_prep);self.assertEqual(self.work,c.runtime._workset)
        h.socket=FixtureNativeSocket()
        subs=tuple(NativeSubscription(s,"NASDAQ") for s in h.symbols+(self.symbol,))
        h.coordinator=IsolatedWSReconnectCoordinator(registry=h.registry,gate=h.gate,runtime=c.runtime,
            subscriptions=subs,transport_factory=lambda:h.socket,owner_id="owned-driver-fixture",
            credential_fingerprint=sha256(b"fixture-driver").hexdigest(),max_subscriptions=len(subs),capacity_per_symbol=4)
        self.assertEqual("RECONNECTED",h.coordinator.step(phase=WSPhase.TRADE_PM,subscriber_enabled=True,
            native_network_allowed=True,verified_owner=True,now_mono=0.))
        h.s,h.bridge=h.coordinator.supervisor,h.coordinator.bridge
        self.assertEqual(self.old_owner.term+1,h.s.owner.term);self.assertNotEqual(self.old_owner.generation,h.s.owner.generation)
        self.assertFalse(h.gate.is_current(self.old_owner))
        self.launch("afternoon")

    def test_am_reuse_has_no_legal_pm_entry_until_explicit_new_owner(self):
        h=self.h;c=self.c;c.now=at(12,55,day=self.scope.trading_date)
        self.launch("am");self.wave()
        h.until(lambda:self.source.health()[self.symbol]["calls"]>=1)
        self.switch_clock();self.quote();self.provide=True;self.mono[0]+=10
        h.until(lambda:self.source.health()[self.symbol]["completed_count"]==222 and not self.source.health()[self.symbol]["active"])
        old=self.source.health()[self.symbol]
        self.assertEqual((0,1,221),(old["offered"],old["filtered"],old["history_only"]))
        self.assertEqual([],self.callbacks);self.assertEqual([],self.transport.requests)
        self.assertEqual(0,c.count(c.buy.reserved))
        before=self.wave()
        self.manual_pm();after=self.wave();self.quote()
        self.provide=True;self.mono[0]+=10
        h.until(lambda:self.transport.requests==["a"],seconds=30)
        self.assertEqual(1,len(self.callbacks));self.assertEqual(1,c.count(c.buy.reserved))
        self.assertEqual(1,c.count(c.g.dispatch_journal))
        self.assertEqual((222,221,1),(self.source.health()[self.symbol]["completed_count"],
            self.source.health()[self.symbol]["history_only"],self.source.health()[self.symbol]["offered"]))
        self.mono[0]+=10;h.until(lambda:self.source.health()[self.symbol]["calls"]>=2)
        self.assertEqual(["a"],self.transport.requests);self.assertEqual([],h.fake.requests)
        gap=max((after[s]-before[s])*1000 for s in h.symbols);self.assertGreater(gap,0)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_PHASE_ENTRY_PREDECESSOR",dict(load=self.load,original_completed=222,opening=30,recent=15,
            am_socket_reused=True,am_filtered=1,old_fake_buys=0,pm_fresh_generation=True,pm_fake_buys=1,
            same_frozen_prep=True,duplicate=0,healthy_protection=len(h.symbols),handoff_max_actual_gap_ms=gap),flush=True)

    def test_early_close_and_explicit_kr_pm_disabled_contract(self):
        early=replace(self.scope,trading_date=date(2026,12,24))
        with self.assertRaises(ValueError):plan(early,"afternoon",cutoff=at(15,40,day=early.trading_date))
        k=Scope("KR","fixture",date(2026,12,24),"epoch")
        w=kwindow(k,"afternoon",enabled=False)
        self.assertTrue(w.allows(k,Lane.PB1_PROTECTION,kat(13,5,day=k.trading_date)))
        self.assertFalse(w.allows(k,Lane.ENTRY,kat(13,5,day=k.trading_date)))
        print("OWNED_PHASE_NEGATIVE_POLICY",dict(early_close_pm_denied=True,kr_pm_entry_disabled=True,kr_protection_preserved=True),flush=True)

    def test_unknown_and_armed_old_sell_permits_do_not_cross_generation(self):
        h=self.h;c=self.c;rt=c.runtime
        c.now=at(12,18,day=self.scope.trading_date);h.now=c.now;h.refresh()
        unknown,armed=h.symbols[:2]
        h.seed_old(unknown,"unknown-am","901",bind=False)
        h.refresh()
        self.assertEqual(1,h.receive(h.packet(armed,93)).queued)
        self.assertEqual("QUEUED",h.bridge.dispatch_one(armed))
        claim=h.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        self.assertIsNotNone(claim);self.assertEqual(armed,claim.item.event.symbol)
        a,_,_=h.witnesses[armed]
        ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","cycle-"+armed,
            "SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        outcome=rt.reserve_hard_stop(claim,**a,identity=ident,attempt_id="armed-am",client_order_key="armed-am",
            writer_term=1,custody_snapshot_id=h.snaps[armed],verified_fresh_custody=True)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",outcome.status)
        permit=rt.arm_sell(identity=ident,symbol=armed,attempt_id="armed-am",writer_term=1,
            custody_snapshot_id=h.snaps[armed],verified_fresh_quote=True);self.assertIsNotNone(permit)
        j=c.g.dispatch_journal
        def journal():
            with c.engine.connect() as db:return {r["attempt_id"]:dict(r) for r in db.execute(sa.select(j)).mappings()}
        old=journal();self.assertIn("unknown-am",old);self.assertEqual(["unknown-am"],h.fake.requests)
        self.assertIn(old["unknown-am"]["status"],("POSSIBLE_SEND","FAKE_ACK_LOST"))
        self.launch("am");self.wave(h.symbols[2:])
        self.switch_clock();self.manual_pm();self.wave(h.symbols[2:])
        fresh=FakeTransport("lost_ack")
        for owner_rt in (rt,c.runtime):
            result=owner_rt.dispatch_sell_fake(permit,fresh,verified_fresh_quote=True)
            self.assertNotIn(result,("FAKE_ACK_OBSERVED","FAKE_ACK_LOST"))
        self.assertEqual([],fresh.requests);self.assertEqual(["unknown-am"],h.fake.requests)
        after=journal();self.assertEqual(old["unknown-am"],after["unknown-am"])
        self.assertEqual([],self.transport.requests)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_PHASE_OLD_PERMIT_FENCE",dict(load=self.load,old_possible_send_retained=True,
            old_armed_permit_denied=True,fake_after_transition=0,healthy_protection=self.load-2,duplicate=0),flush=True)

class OwnedPhaseHandoffCandidate(OwnedPhaseHandoffBaseline):
    def create_handoff(self):
        from trader.compact_core_v4.owned_us_phase_handoff import IsolatedUSPhaseHandoff
        from trader.compact_core_v4.recovery_sources import CustodyRow
        from test_balance_poll import witness
        h=self.h;c=self.c;self.new_sockets=[];self.roster_reads=0
        def read(scope):
            self.roster_reads+=1
            return witness(scope,c.account,c.now,tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in h.hp.proven))
        def factory():
            socket=FixtureNativeSocket(close_proven=getattr(self,"new_close_proven",True));self.new_sockets.append(socket);return socket
        def boundary(**kw):
            return witness(c.us,c.account,c.now,tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in h.hp.proven))
        target=plan(c.us,"afternoon",cutoff=at(15,40,day=c.us.trading_date))
        return IsolatedUSPhaseHandoff(old=self.driver,target=target,prep_journal=c.journal,commitments=c.expected,
            subscriptions=h.coordinator.subscriptions,read_balance=read,transport_factory=factory,read_minutes=self.read,
            evaluate_entry=lambda rt,claim:self.evaluate_entry(claim),
            evaluate=lambda rt,claim:h.evaluate(claim),urgent_inputs=lambda rt,s:h.urgent_inputs(s),
            read_boundary_balance=boundary,read_original=lambda **kw:None,
            terminal_book=getattr(self,"no_terminal",None),terminal_cash=getattr(self,"no_terminal",None),
            tqqq_book=getattr(self,"no_terminal",None),tqqq_cash=getattr(self,"no_terminal",None))

    def advance_handoff(self,handoff,*,expected_reads=1,expected_sockets=1,term_increment=1):
        h=self.h;c=self.c;sent=0;last_socket=None;deadline=monotonic()+40;status=None
        self.provide=False
        while monotonic()<deadline:
            with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
                status=handoff.step(timeout=1.)
            if handoff.runtime is not None:
                c.runtime=handoff.runtime;c.inbox=c.runtime._inbox
            if handoff.coordinator is not None and handoff.coordinator.supervisor is not None:
                self.assertFalse(h.gate.is_current(self.old_owner))
            if self.new_sockets:
                socket=self.new_sockets[-1]
                if socket is not last_socket:sent=0;last_socket=socket
                while sent<len(socket.submitted):
                    self.assertIsNone(handoff.successor)
                    socket.incoming.append(wire.ack(socket.submitted[sent]));sent+=1
            if status=="PM_OWNED_STARTED":break
            self.assertNotIn(status,("PM_HANDOFF_UNPROVEN","PM_SESSION_OR_PREP_FENCED","PM_NEW_OWNER_UNPROVEN"))
            sleep(.02)
        self.assertEqual("PM_OWNED_STARTED",status)
        self.assertGreaterEqual(sent,len(h.symbols)+1)
        self.driver=handoff.successor;h.driver=self.driver;h.coordinator=handoff.coordinator
        h.s,h.bridge=h.coordinator.supervisor,h.coordinator.bridge;h.socket=self.new_sockets[-1]
        self.source=self.driver._minute_entry
        self.assertEqual(self.old_owner.term+term_increment,h.s.owner.term);self.assertNotEqual(self.old_owner.generation,h.s.owner.generation)
        self.assertFalse(h.gate.is_current(self.old_owner));self.assertTrue(self.driver.health()["subscription_ready"])
        self.assertEqual(expected_reads,self.roster_reads);self.assertEqual(expected_sockets,len(self.new_sockets))
        self.assertEqual(self.frozen,c.runtime.frozen_prep)
        self.assertIsNot(self.old_rt,c.runtime)

    def manual_pm(self):
        handoff=self.create_handoff();self.advance_handoff(handoff)
        self.assertEqual(self.work,self.c.runtime._workset)
        print("OWNED_PHASE_AUTO_HANDOFF",dict(load=self.load,physical_new=1,account_source_reads=1,
            old_closed=True,new_acks_before_start=True,new_cadence=True),flush=True)

    def test_pending_old_boundary_keeps_protection_and_latest_native_holdings(self):
        from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
        h=self.h;c=self.c;rt=c.runtime
        c.now=at(12,18,day=self.scope.trading_date);h.now=c.now;h.refresh()
        bound,unknown,sold=h.symbols[:3]
        h.seed_old(bound,"a-old-phase-bound","900",bind=True)
        h.seed_old(unknown,"b-old-phase-unknown","901",bind=False)
        h.refresh();self.block_old=True;self.launch("am")
        self.assertTrue(h.boundary_entered.wait(10));self.assertTrue(h.boundary_balance_returned.is_set())
        self.switch_clock();handoff=self.create_handoff();old=self.driver
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            self.assertEqual("PM_OLD_BOUNDARY_DRAIN_PENDING",handoff.step(timeout=.02))
        self.assertTrue(old._recovery.stop_requested);self.assertFalse(old._stop.is_set())
        self.assertEqual("ACTIVE_THREADS",old._state);self.assertIsNone(handoff.successor)
        self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets)))
        healthy=h.symbols[3:];self.wave(healthy)
        # Genuine new native hard stop while the old Stage4 source is blocked.
        # Current receipts independently apply full terminal quantity before
        # successor construction. Fresh original account pages omit this sold
        # lot; no stale AM roster is pre-frozen into PM.
        h.push(sold,93)
        def zero():
            with c.engine.connect() as db:return db.execute(sa.select(c.g.custody.c.holding).where(
                c.g.custody.c.market=="US",c.g.custody.c.account==c.account,c.g.custody.c.symbol==sold)).scalar_one()==0
        h.until(zero,seconds=30)
        self.assertEqual(["a-old-phase-bound","b-old-phase-unknown","stop-02"],h.fake.requests)
        rows=tuple(s for s in h.symbols if s!=sold)
        h.hp=verify_holdings(scope=c.us,broker_rows=tuple(BrokerHolding(c.us,s,10,10) for s in rows),
            ledger_rows=tuple(OwnershipWitness(c.us,s,"US_STANDARD","cycle-"+s,10) for s in rows),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            self.assertEqual("PM_OLD_BOUNDARY_DRAIN_PENDING",handoff.step(timeout=.02))
        self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets)))
        h.boundary_release.set()
        self.advance_handoff(handoff)
        self.assertNotIn(sold,c.runtime._workset.pb1_holdings)
        self.assertEqual(frozenset(rows),c.runtime._workset.pb1_holdings)
        self.assertEqual(self.work.entry_candidates,c.runtime._workset.entry_candidates)
        self.wave(healthy)
        self.assertEqual([],self.transport.requests)
        self.assertEqual(["a-old-phase-bound","b-old-phase-unknown","stop-02"],h.fake.requests)
        with c.engine.connect() as db:
            old=db.execute(sa.select(c.g.dispatch_journal.c.status).where(c.g.dispatch_journal.c.attempt_id=="b-old-phase-unknown")).scalar_one()
        self.assertIn(old,("POSSIBLE_SEND","FAKE_ACK_LOST"))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_PHASE_PENDING_DRAIN",dict(load=self.load,old_protection_active=True,old_boundary_sealed=True,
            pending_new_reads0=True,pending_new_sockets0=True,actual_old_sell_full=True,
            current_holdings=len(rows),no_stale_sold=True,old_unknown_retained=True,
            new_entry_fake0=True,duplicate=0),flush=True)


    def test_unacked_new_source_expiry_preserves_exact_unclosed_socket(self):
        h=self.h;c=self.c;c.now=at(12,55,day=self.scope.trading_date)
        self.launch("am");self.wave();self.switch_clock();self.new_close_proven=False
        handoff=self.create_handoff()
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            status=handoff.step(timeout=2.)
        self.assertEqual("PM_NEW_ACK_PENDING",status);self.assertIsNone(handoff.successor)
        self.assertEqual((1,1),(self.roster_reads,len(self.new_sockets)))
        first=self.new_sockets[0];first_owner=handoff.coordinator.supervisor.owner
        c.now+=timedelta(seconds=31)
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            self.assertEqual("PM_NEW_STOP_PENDING",handoff.step(timeout=.02))
            self.assertEqual("PM_NEW_STOP_PENDING",handoff.step(timeout=.02))
        self.assertFalse(first.closed);self.assertFalse(h.gate.is_current(first_owner))
        self.assertEqual((1,1),(self.roster_reads,len(self.new_sockets)));self.assertIsNone(handoff.successor)
        self.assertEqual([],self.transport.requests)
        first.close_proven=True;self.new_close_proven=True
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            self.assertEqual("PM_NEW_SOURCE_RETRY",handoff.step(timeout=.02))
        self.assertTrue(first.closed)
        self.advance_handoff(handoff,expected_reads=2,expected_sockets=2,term_increment=2)
        self.wave();self.assertEqual([],self.transport.requests)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_PHASE_NEW_CLOSE_FENCE",dict(load=self.load,ack_expired_no_start=True,
            unclosed_exact_socket_retained=True,second_socket_before_close=0,fresh_after_verified_close=True,
            new_generation=h.s.owner.term,duplicates=0),flush=True)

    def unadmitted_buy(self,full,prior_closed=False):
        from test_us_session_runtime import ack,receipt
        from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
        h=self.h;c=self.c;prior=self.close_prior_amgn() if prior_closed else None;old=c.runtime
        if prior_closed:self.optional_cadences=True
        original_pm=self.records
        _,q,am_now,rows=build(self.scope,38,symbol=self.symbol)
        self.records=tuple(NativeMinuteRecord(json.dumps(row,sort_keys=True),i,
            datetime.fromisoformat(row["time_et"])+timedelta(minutes=1),True) for i,row in enumerate(rows))
        c.now=am_now;self.am_buy=True;self.launch("am");self.wave()
        h.socket.incoming.append(c.native_packet(self.symbol,c.now-timedelta(seconds=1),q.last,q.bid,q.ask))
        read=lambda:h.gate.read(c.us,self.symbol,now=c.now,max_source_age=timedelta(seconds=5),
            max_observed_age=timedelta(seconds=5),require_two_sided=True)
        h.until(lambda:read() is not None);c.inputs["quote"]=read();c.inputs["limit_price"]=q.ask
        self.provide=True;self.mono[0]+=10;h.until(lambda:self.transport.requests==["a"])
        ident=c.inputs["identity"]
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",ack(old,ident,self.symbol,"a","a","000123","BUY"))
        qty=2 if full else 1
        d=old.receipts.receive(identity=ident,symbol=self.symbol,attempt_id="a",
            observation=receipt(ident,"a","000123","BUY",2,qty,str(q.last)),authoritative_fill=True)
        def actual():
            with c.engine.connect() as db:return db.execute(sa.select(c.g.custody.c.holding).where(
                c.g.custody.c.market=="US",c.g.custody.c.account==c.account,c.g.custody.c.symbol==self.symbol)).scalar_one()==qty
        h.until(actual)
        self.assertNotIn(self.symbol,old._workset.pb1_holdings)
        r=c.buy.reserved
        with c.engine.connect() as db:
            before=dict(db.execute(sa.select(r).where(r.c.attempt_id=="a")).mappings().one())
        self.assertFalse(before["terminal"]);self.assertEqual(qty,before["filled_qty"])
        physical=tuple((s,"cycle-"+s,10) for s in h.symbols)+((self.symbol,"newAMGN",qty),)
        h.hp=verify_holdings(scope=c.us,broker_rows=tuple(BrokerHolding(c.us,s,n,n) for s,_,n in physical),
            ledger_rows=tuple(OwnershipWitness(c.us,s,"US_STANDARD",cy,n) for s,cy,n in physical),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        if prior is not None:
            # Stale cached membership fault from the real prior closed native
            # cycle, while current BUY belongs to a different lifecycle.
            verified=old._verified_workset;work=replace(old._workset,pb1_holdings=old._workset.pb1_holdings|{self.symbol})
            stale=replace(verified.holding_proof,proven=verified.holding_proof.proven+(prior,))
            old._verified_workset=replace(verified,holding_proof=stale,prep_result=replace(verified.prep_result,workset=work))
            old._workset=work
        self.provide=False;self.am_buy=False;self.records=original_pm;self.switch_clock()
        handoff=self.create_handoff();self.advance_handoff(handoff)
        self.assertNotIn(self.symbol,c.runtime._workset.pb1_holdings)
        self.assertFalse(any(x==self.symbol for x,_ in c.runtime.verified_workset.holding_proof.blocked))
        h.until(lambda:self.driver.health()["protection_status"].get(self.symbol)=="UNADMITTED_DURABLE_HOLDING")
        self.assertEqual(frozenset(h.symbols),c.runtime._workset.pb1_holdings)
        self.wave()
        with c.engine.connect() as db:
            after=dict(db.execute(sa.select(r).where(r.c.attempt_id=="a")).mappings().one())
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(c.buy.cash_refreshes)).scalar_one())
        self.assertEqual(before,after);self.assertEqual(["a"],self.transport.requests)
        self.assertEqual("APPLIED",c.runtime.receipts.drain(d))
        if prior_closed:self.complete_and_admit(full,q)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_PHASE_UNADMITTED_BUY",dict(load=self.load,full_without_cash=full,actual_native_qty=qty,prior_closed_cycle=prior_closed,
            pm_new_holding_not_admitted=True,terminal_cash_unproved=True,healthy=len(h.symbols),duplicate=0),flush=True)

    def complete_and_admit(self,full,q):
        from test_us_session_runtime import receipt
        from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
        from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
        from trader.compact_core_v4.recovery_sources import OriginalBook,OriginalOrder,order_rows_digest
        from trader.compact_core_v4.us_buy_cash_source import USBuyCashSource,USBuyFeeWitness,us_buy_cash_source_digest
        from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
        h=self.h;c=self.c;rt=c.runtime;symbol=self.symbol;ident=c.inputs["identity"]
        c.now+=timedelta(seconds=1)
        if not full:
            d=rt.receipts.receive(identity=ident,symbol=symbol,attempt_id="a",
                observation=receipt(ident,"a","000123","BUY",2,2,str(q.last)),authoritative_fill=True)
            def complete():
                with c.engine.connect() as db:return db.execute(sa.select(c.buy.reserved.c.filled_qty).where(c.buy.reserved.c.attempt_id=="a")).scalar_one()==2
            h.until(complete);self.assertEqual("APPLIED",rt.receipts.drain(d))
        physical=tuple((s,"cycle-"+s,10) for s in h.symbols)+((symbol,"newAMGN",2),)
        h.hp=verify_holdings(scope=c.us,broker_rows=tuple(BrokerHolding(c.us,s,n,n) for s,_,n in physical),
            ledger_rows=tuple(OwnershipWitness(c.us,s,"US_STANDARD",cy,n) for s,cy,n in physical),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.assertNotIn(symbol,rt._workset.pb1_holdings)
        # First current owned balance pass before terminal cash must not admit.
        cadence=self.driver._balance_cadence
        def advance():
            due=cadence.health()["next_due_monotonic"];self.assertIsNotNone(due)
            self.optional_clock[0]=max(self.optional_clock[0]+1,due)
            h.until(lambda:cadence.health()["next_due_monotonic"]>self.optional_clock[0])
        advance();self.assertNotIn(symbol,rt._workset.pb1_holdings);self.assertIsNone(cadence.snapshot_hint(symbol))
        with c.engine.connect() as db:
            cash=db.execute(sa.select(c.buy.cash).where(c.buy.cash.c.market=="US")).mappings().one()
        cost=Decimal(str(q.last))*2;fee=Decimal(".25")
        spendable=Decimal(cash["spendable_micros"])/1_000_000-cost-fee
        rows=(OriginalOrder(symbol,"NASD","000091","SELL",2,2,0,0,Decimal(186)),
            OriginalOrder(symbol,"NASD","000123","BUY",2,2,0,0,cost))
        book=OriginalBook("US",c.account,c.us.trading_date,c.now,"kis_authenticated_order_book",True,
            "pm-terminal-native-book",2,True,True,True,True,True,rows,order_rows_digest(rows))
        broker=FinalBrokerSnapshot(c.us,c.now,"b"*64,True,True,"USD",spendable,
            tuple(FinalBrokerHolding(s,n,n) for s,_,n in physical))
        fw=USBuyFeeWitness(c.account,c.us.epoch,c.us.trading_date,"NASD","000123",fee,c.now,
            "kis_authenticated_order_fee","f"*64,True)
        source=USBuyCashSource(broker,book,fw)
        proof=TerminalBuyCashProof(cash["snapshot_id"],"pm-native-terminal-cash",cash["revision"],1,
            "000123","NASD","USD",cost,fee,spendable,us_buy_cash_source_digest(source),True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",rt.refresh_native_buy_cash(
            identity=ident,symbol=symbol,attempt_id="a",client_key="a",proof=proof,source=source))
        self.assertNotIn(symbol,rt._workset.pb1_holdings)
        c.now+=timedelta(seconds=1);advance()
        h.until(lambda:symbol in rt._workset.pb1_holdings and cadence.snapshot_hint(symbol) is not None)
        member=next(x for x in rt.verified_workset.holding_proof.proven if x.symbol==symbol)
        self.assertEqual(("newAMGN","US_STANDARD",2),(member.cycle_id,member.owner,member.quantity))
        ib=rt._inbox;key=ib.key(c.us,Lane.PB1_PROTECTION)
        with c.engine.connect() as db:
            roster=db.execute(sa.select(ib.symbols.c.symbol).where(ib.symbols.c.lane_key==key)).scalars().all()
            quota=db.execute(sa.select(ib.lanes.c.capacity,ib.lanes.c.symbol_capacity).where(ib.lanes.c.key==key)).one()
        self.assertEqual(set(h.symbols)|{symbol},set(roster));self.assertEqual((4*(self.load+1),4),tuple(quota))
        _,args=owned.hard_fixture(replace(c.us,trading_date=date(2026,12,24)),100,qty=2,orderable=2,symbol=symbol,cycle="newAMGN")
        args.pop("now");args["holdings"]=h.hp
        args["position"]["entry_price"]=float(q.last);args["evidence"]=args["evidence"]|dict(scope=c.us,verified_entry_price=float(q.last))
        risk=dict(scope=c.us,symbol=symbol,contract_sha=args["evidence"]["contract_sha"],verified_native_risk_row=True,pilot_enabled=False)
        runner=args["evidence"]|dict(verified_high=max(100.,float(q.last)),high_verified=True,trend_state="HEALTHY",trend_verified=True,
            partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",
            atr_evidence={"valid":True,"atr14":1.,"two_completed_below_stop":False,"stop":90.})
        h.witnesses[symbol]=(args,risk,runner);h.snaps[symbol]=cadence.snapshot_hint(symbol)
        h.results=[];h.push(symbol,100)
        h.until(lambda:any(s==symbol for s,_ in h.results),seconds=30)
        status=next(v for s,v in h.results if s==symbol)
        if status!="US_NATIVE_PROTECTION_HOLD_RECORDED":
            from trader.compact_core_v4.us_pb1_hold_completion import _hold_guard_statement
            from trader.compact_core_v4.us_runner_stage_ledger import read_runner_stages
            ev=rt._inbox.events
            with c.engine.begin() as db:
                row=db.execute(sa.select(ev).where(ev.c.symbol==symbol,ev.c.state=="CLAIMED").order_by(ev.c.id.desc())).mappings().first()
                guard=None;st=None
                if row is not None:
                    g=db.execute(_hold_guard_statement(rt),dict(hold_market="US",hold_account=c.account,
                        hold_symbol=symbol,hold_epoch=c.us.epoch,hold_cycle="newAMGN",hold_event_identity=row["identity"])).mappings().one_or_none()
                    if g is not None:guard={k:g[k] for k in g if k.startswith("hold_") or k in ("holding","orderable","uncertain")}
                    if g is not None:guard["snapshot_matches"]=g["snapshot_id"]==h.snaps[symbol]
                    st=read_runner_stages(db,c.g,scope=c.us,symbol=symbol,cycle="newAMGN",
                        native_lifecycle=args["position"]["position_lifecycle_id"],portfolio_epoch=args["position"]["portfolio_epoch_id"],
                        contract_sha=args["evidence"]["contract_sha"],outcomes=rt._sell.outcomes,events=ev)
            print("OWNED_PHASE_HOLD_DIAGNOSTIC",dict(load=self.load,full=full,status=status,guard=guard,
                stage=None if st is None else (st.partial,st.final)),flush=True)
        self.assertEqual("US_NATIVE_PROTECTION_HOLD_RECORDED",status)
        h.until(lambda:self.driver.health()["protection"].get(symbol,{}).get("last_status")=="CANONICAL_HOLD_RECORDED",seconds=30)
        self.assertEqual(["a"],self.transport.requests);self.assertEqual([],h.fake.requests)
        c.now+=timedelta(seconds=1);advance()
        with c.engine.connect() as db:
            self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(ib.symbols).where(
                ib.symbols.c.lane_key==key,ib.symbols.c.symbol==symbol)).scalar_one())
            self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(c.buy.native_us_terminal_cash)).scalar_one())
        print("OWNED_PHASE_PENDING_NATIVE_ADMITTED",dict(load=self.load,prior_closed_cycle=True,full=full,
            partial_full_before_cash_unadmitted=True,terminal_original_cash=True,fresh_owned_admission=True,
            exact_new_cycle=True,quota_once=4*(self.load+1),native_hold=True,duplicates=0),flush=True)

    def close_prior_amgn(self):
        from test_us_session_runtime import ack,receipt
        from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
        from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
        from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
        from trader.compact_core_v4.us_sell_cash_refresh import USSellCashProof
        from trader.settlement.schema import applications
        h=self.h;c=self.c;s=self.symbol
        self.assertTrue(h.s.stop());old_symbols=h.symbols
        with c.engine.begin() as db:
            db.execute(c.g.custody.update().where(c.g.custody.c.market=="US",c.g.custody.c.symbol==s).values(holding=2,orderable=2))
            db.execute(c.g.binding.delete().where(c.g.binding.c.market=="US",c.g.binding.c.symbol==s))
            db.execute(c.g.binding.insert().values(market="US",account=c.account,epoch=c.us.epoch,owner="US_STANDARD",lifecycle="oldAMGN",symbol=s))
            lane=c.runtime._inbox.key(c.us,Lane.PB1_PROTECTION)
            db.execute(c.runtime._inbox.symbols.insert().values(lane_key=lane,symbol=s))
            db.execute(c.runtime._inbox.lanes.update().where(c.runtime._inbox.lanes.c.key==lane).values(capacity=4*(self.load+1)))
        physical=tuple((x,"cycle-"+x,10) for x in old_symbols)+((s,"oldAMGN",2),)
        oldhp=verify_holdings(scope=c.us,broker_rows=tuple(BrokerHolding(c.us,x,n,n) for x,_,n in physical),
            ledger_rows=tuple(OwnershipWitness(c.us,x,"US_STANDARD",cy,n) for x,cy,n in physical),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        prior=next(p for p in oldhp.proven if p.symbol==s)
        c.runtime=self.runtime(c,oldhp,c.expected,"am");c.inbox=c.runtime._inbox
        h.hp=oldhp;h.wire_start(c.runtime,[NativeSubscription(x,"NASDAQ") for x in old_symbols+(s,)],term=2)
        h.now=c.now;h.refresh()
        _,args=owned.hard_fixture(replace(c.us,trading_date=date(2026,12,24)),93,qty=2,orderable=2,symbol=s,cycle="oldAMGN")
        args.pop("now");args["holdings"]=oldhp;args["evidence"]=args["evidence"]|dict(scope=c.us)
        self.assertEqual(1,h.receive(h.packet(s,93)).queued)
        self.assertEqual("QUEUED",h.bridge.dispatch_one(s))
        claim=h.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim;self.assertIsNotNone(claim)
        self.assertEqual(s,claim.item.event.symbol)
        ident=SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD","oldAMGN","SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)
        rt=c.runtime
        out=rt.reserve_hard_stop(claim,**args,identity=ident,attempt_id="old-amgn-close",client_order_key="old-amgn-close",
            writer_term=1,custody_snapshot_id=h.snaps[s],verified_fresh_custody=True)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        permit=rt.arm_sell(identity=ident,symbol=s,attempt_id="old-amgn-close",writer_term=1,
            custody_snapshot_id=h.snaps[s],verified_fresh_quote=True);self.assertIsNotNone(permit)
        oldfake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",rt.dispatch_sell_fake(permit,oldfake,verified_fresh_quote=True))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",ack(rt,ident,s,"old-amgn-close","old-amgn-close","000091","SELL"))
        for qty in (1,2):
            d=rt.receipts.receive(identity=ident,symbol=s,attempt_id="old-amgn-close",
                observation=receipt(ident,"old-amgn-close","000091","SELL",2,qty,"93.00"),authoritative_fill=True)
            self.assertEqual("APPLIED",rt.receipts.drain(d))
        with c.engine.connect() as db:
            row=db.execute(sa.select(c.g.custody).where(c.g.custody.c.market=="US",c.g.custody.c.symbol==s)).mappings().one()
            self.assertEqual(0,row["holding"])
            cash=db.execute(sa.select(c.buy.cash).where(c.buy.cash.c.market=="US")).mappings().one()
            app=db.execute(sa.select(applications)).mappings().one()
            self.assertEqual((2,Decimal(186)),(app["applied_qty"],app["applied_notional"]))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",rt.refresh_custody(symbol=s,
            expected_revision=row["revision"],previous_snapshot_id=row["snapshot_id"],new_snapshot_id="closed-old-amgn",
            broker_holding=0,broker_orderable=0,verified_fresh_custody=True))
        broker=FinalBrokerSnapshot(c.us,c.now,"c"*64,True,True,"USD",Decimal(686),
            tuple(FinalBrokerHolding(x,10,10) for x in old_symbols))
        orders=FinalOrderSnapshot(c.us,c.now,"d"*64,True,(FinalOrder(s,"NASD","000091","SELL",2,2,0,0,Decimal(186)),))
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",rt.refresh_sell_cash(
            USSellCashProof(c.us,cash["snapshot_id"],"after-old-amgn-close",cash["revision"],1,orders,broker)))
        self.assertEqual(["old-amgn-close"],oldfake.requests)
        # Isolated fixture reconstructs newly active ownership after actual
        # prior full close. No production ledger deletion or migration.
        with c.engine.begin() as db:
            db.execute(c.g.binding.delete().where(c.g.binding.c.market=="US",c.g.binding.c.symbol==s,c.g.binding.c.lifecycle=="oldAMGN"))
            db.execute(c.g.binding.insert().values(market="US",account=c.account,epoch=c.us.epoch,owner="US_STANDARD",lifecycle="newAMGN",symbol=s))
            lane=rt._inbox.key(c.us,Lane.PB1_PROTECTION)
            db.execute(rt._inbox.symbols.delete().where(rt._inbox.symbols.c.lane_key==lane,rt._inbox.symbols.c.symbol==s))
            db.execute(rt._inbox.lanes.update().where(rt._inbox.lanes.c.key==lane).values(capacity=4*self.load))
        self.assertTrue(h.s.stop());h.hp=c.holdings()
        c.runtime=self.runtime(c,h.hp,c.expected,"am");c.inbox=c.runtime._inbox
        h.wire_start(c.runtime,[NativeSubscription(x,"NASDAQ") for x in old_symbols+(s,)],term=3)
        c.inputs["cash_snapshot_id"]="after-old-amgn-close";c.inputs["custody_snapshot_id"]="closed-old-amgn"
        h.refresh()
        return prior

    def test_same_symbol_closed_old_cycle_then_partial_new_unadmitted(self):self.unadmitted_buy(False,True)
    def test_same_symbol_closed_old_cycle_then_full_new_unadmitted(self):self.unadmitted_buy(True,True)

    def test_partial_am_buy_not_admitted_by_pm_reopen(self):self.unadmitted_buy(False)
    def test_full_am_buy_without_cash_not_admitted_by_pm_reopen(self):self.unadmitted_buy(True)

    def test_competing_generation_between_precheck_and_coordinator_read(self):
        from trader.compact_core_v4.ws_owner import WSOwner
        from trader.compact_core_v4.isolated_ws_supervisor import IsolatedNativeSocketSupervisor
        h=self.h;c=self.c;c.now=at(12,55,day=self.scope.trading_date)
        self.launch("am");self.wave();self.switch_clock();handoff=self.create_handoff()
        original=h.registry.reconnect_admission;foreign=[]
        def race(*args,**kw):
            result=original(*args,**kw)
            if not foreign and result[0]=="RECONNECT_ELIGIBLE":
                owner=WSOwner(c.us,"competing-pm","competitor-after-precheck",result[1]+1)
                socket=FixtureNativeSocket()
                supervisor=IsolatedNativeSocketSupervisor(h.registry,h.gate,owner,socket,h.coordinator.subscriptions,
                    max_subscriptions=h.coordinator.max_subscriptions,credential_fingerprint=h.coordinator.fingerprint)
                self.assertTrue(supervisor.start(phase=WSPhase.TRADE_PM,subscriber_enabled=True,native_network_allowed=True,verified_owner=True))
                self.assertTrue(supervisor.stop());foreign.append(socket)
            return result
        with patch.object(h.registry,"reconnect_admission",side_effect=race),patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            status=handoff.step(timeout=2.)
        self.assertEqual(1,len(foreign));self.assertEqual(1,foreign[0].open_calls);self.assertTrue(foreign[0].closed)
        predecessor=os.getenv("CC_V4_PHASE_TERM_BASELINE")=="1"
        if predecessor:
            self.assertEqual("PM_NEW_OWNER_UNPROVEN",status)
            self.assertEqual(1,len(self.new_sockets));self.assertEqual(1,self.new_sockets[0].open_calls)
            self.assertTrue(self.new_sockets[0].closed)
        else:
            self.assertEqual("PM_INTERVENING_OWNER_FENCED",status)
            self.assertEqual([],self.new_sockets)
        self.assertIsNone(handoff.successor);self.assertEqual([],self.transport.requests)
        print("OWNED_PHASE_INTERVENING_TERM",dict(load=self.load,old_stale_open=predecessor,
            competing_open_close=True,phase_socket_opens=len(self.new_sockets),new_fake=0),flush=True)

    def test_final_prep_restore_consumes_source_ttl_before_start(self):
        h=self.h;c=self.c;c.now=at(12,55,day=self.scope.trading_date)
        self.launch("am");self.wave();self.switch_clock();handoff=self.create_handoff()
        original=c.journal.restore;hit=[]
        def late(**kw):
            result=original(**kw)
            if handoff.successor is not None and handoff.successor._state=="NEW" and not hit:
                hit.append(handoff.successor);c.now+=timedelta(seconds=31)
            return result
        with patch.object(c.journal,"restore",side_effect=late):
            self.advance_handoff(handoff,expected_reads=2,expected_sockets=2,term_increment=2)
        self.assertEqual(1,len(hit));self.assertEqual("NEW",hit[0]._state);self.assertTrue(self.new_sockets[0].closed)
        self.assertEqual([],self.transport.requests);self.wave()
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_PHASE_FINAL_PREP_TTL",dict(load=self.load,late_prep_source_expired=True,
            stale_driver_never_started=True,fresh_native_retry=True,duplicate=0),flush=True)

class OwnedPhaseZeroQuota(OwnedPhaseHandoffCandidate):
    FORCE_ZERO=True
    def test_zero_holder_preserves_explicit_quota_and_dedicated_workers(self):
        self.optional_cadences=True
        c=self.c;h=self.h;c.now=at(12,55,day=self.scope.trading_date)
        self.launch("am");old=self.driver
        self.switch_clock();handoff=self.create_handoff();self.advance_handoff(handoff)
        self.assertEqual(frozenset(),c.runtime._workset.pb1_holdings)
        self.assertEqual(4,self.driver._balance_cadence._initial_pb1_capacity_per_symbol)
        self.assertIsNot(old._balance_cadence,self.driver._balance_cadence)
        self.assertIsNot(old._terminal_cash_cadence,self.driver._terminal_cash_cadence)
        self.assertIsNot(old._tqqq_terminal_cash_cadence,self.driver._tqqq_terminal_cash_cadence)
        self.assertTrue(self.driver._tqqq_terminal_cash_cadence._dedicated_tqqq)
        self.assertIn("native_tqqq_terminal_cash",self.driver.health()["lanes"])
        self.assertIn("native_balance",self.driver.health()["lanes"])
        self.assertIn("native_terminal_cash",self.driver.health()["lanes"])
        key=c.runtime._inbox.key(c.us,Lane.PB1_PROTECTION)
        with c.engine.connect() as db:self.assertIsNone(db.execute(sa.select(c.runtime._inbox.lanes.c.key).where(
            c.runtime._inbox.lanes.c.key==key)).scalar_one_or_none())
        self.assertEqual([],self.transport.requests)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("OWNED_PHASE_ZERO_QUOTA",dict(load=0,initial_quota=4,empty_lane_preserved=True,new_balance_worker=True,
            new_ordinary_terminal_worker=True,new_tqqq_terminal_worker=True,duplicates=0),flush=True)

for _n in dir(OwnedPhaseHandoffCandidate):
    if _n.startswith("test_"):setattr(OwnedPhaseZeroQuota,_n,None)
