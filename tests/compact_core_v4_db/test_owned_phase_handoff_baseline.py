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
        self.load=int(os.getenv("CC_V4_PM_LOAD","5"));self.mono=[0.]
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
        with patch.object(lifecycle.PreparedLifecycle,"setUp",normal),patch.object(lifecycle.PreparedLifecycle,"open",open_am),patch.object(owned,"hard_fixture",scoped_witness):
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
        recovery=h.make_recovery(blocked=False,owner="phase-"+phase)
        self.driver=IsolatedUSSessionDriver(coordinator=h.coordinator,bridge=h.bridge,recovery=recovery,
            evaluate=h.evaluate,urgent_inputs=h.urgent_inputs,term=1,interval=.05,minute_entry=self.source)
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
        h.until(lambda:all(self.driver.health()["protection"].get(s,{}).get("last_status")=="CANONICAL_HOLD_RECORDED" for s in healthy),seconds=30)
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
        self.assertEqual("afternoon",c.runtime._gate.window.owner)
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
            custody_snapshot_id="snap",cash_snapshot_id="cash",prep_policy=c.policy,entry_style=c.inputs["style"],**checks)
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
