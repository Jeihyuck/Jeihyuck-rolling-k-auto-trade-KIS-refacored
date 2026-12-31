"""Actual #859 phase candidate preserving isolated read-only legacy observer."""
from datetime import timedelta
from time import monotonic
from unittest.mock import patch
import sqlalchemy as sa
from test_legacy_owned_pm_baseline import LegacyOwnedPMBaseline
from test_balance_poll import witness
from test_owned_phase_handoff_baseline import plan,at
from trader.compact_core_v4.owned_us_phase_handoff import IsolatedUSPhaseHandoff
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket

class LegacyOwnedPMCandidate(LegacyOwnedPMBaseline):
    def create_handoff(self,legacy_mode='same'):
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
        legacy_source=(self.history_source if legacy_mode=='same' else None if legacy_mode=='missing' else lambda scope,symbol:self.original_history_books(scope,symbol))
        target=plan(c.us,"afternoon",cutoff=at(15,40,day=c.us.trading_date))
        return IsolatedUSPhaseHandoff(old=self.driver,target=target,prep_journal=c.journal,commitments=c.expected,
            subscriptions=h.coordinator.subscriptions,read_balance=read,transport_factory=factory,read_minutes=self.read,
            evaluate_entry=lambda rt,claim:self.evaluate_entry(claim),evaluate=evaluate,urgent_inputs=lambda rt,s:h.urgent_inputs(s),
            read_boundary_balance=lambda **kw:witness(c.us,c.account,c.now,h.native_rows()),read_original=lambda **kw:None,legacy_history_books=legacy_source)


    def pm_native_with_observer(self,handoff,old_observer,old_balance,old_last):
        h=self.h;c=self.c
        self.advance_handoff(handoff)
        self.assertEqual(frozenset({"DHR","TMO"}),c.runtime.verified_workset.holding_proof.legacy_unbound_symbols)
        new=self.driver._legacy_observer
        self.assertIsNotNone(new);self.assertIsNot(new,old_observer);self.assertIsNot(new._balance,old_balance)
        self.assertIs(new._balance,self.driver._balance_cadence);self.assertIs(new._read,self.history_source)
        self.assertIs(new._rt,c.runtime);self.assertIsNot(new._rt,old_observer._rt)
        self.assertEqual(0,new.health()["history_callbacks"])
        self.assertFalse(any(v["status"]=="HARD_STOP_OBSERVED" for v in new.health()["observations"].values()))
        self.assertIsNone(new._balance._legacy_observation_source(new,self.driver))
        self.assertEqual("LEGACY_OWNER_FENCED",old_observer.step(self.driver))
        h.until(lambda:self.driver._balance_cadence.health()["next_due_monotonic"] is not None)
        self.legacy_clock[0]=5
        h.until(lambda:self.driver._balance_cadence.health()["status"]=="BALANCE_SOURCE_VERIFIED")
        self.assertEqual(2,self.roster_reads)
        before=len(self.history_calls);h.results=[]
        for s in h.symbols:h.push(s,100)
        h.push("DHR",93);h.push("TMO",101)
        h.until(lambda:all(new.health()["observations"].get(s,{}).get("status")=="HARD_STOP_OBSERVED" for s in ("DHR","TMO")),seconds=20)
        h.until(lambda:all(self.driver.health()["protection"].get(s,{}).get("last_status")=="CANONICAL_HOLD_RECORDED" for s in h.symbols),seconds=30)
        observed=new.health()
        self.assertEqual((True,False),tuple(observed["observations"][s]["hard_stop_touched"] for s in ("DHR","TMO")))
        self.assertEqual(2,observed["history_callbacks"]);self.assertEqual(before+2,len(self.history_calls))
        self.assertEqual(2,self.roster_reads)
        self.assertFalse(observed["full_protection_assessed"] or observed["order_authorized"])
        self.assertEqual(0,c.count(c.g.reservations));self.assertEqual(0,c.count(c.buy.reserved))
        self.assertEqual([],self.transport.requests);self.assertEqual([],h.fake.requests)
        with c.engine.connect() as db:
            e=c.runtime._inbox.events
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(e).where(e.c.symbol.in_(("DHR","TMO")))).scalar_one())
        gap=max((self.driver.health()["protection"][s]["last"]-old_last[s])*1000 for s in h.symbols)
        self.assertGreater(gap,0)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        return dict(load=self.load,pm_automatic=2,pm_touched=1,new_generation=2,pm_source_reads=2,extra_observer_GETs=0,
            fresh_observer=True,old_cache_not_carried=True,canonical_holds=len(h.symbols),legacy_events=0,buy=0,orders=0,
            max_actual_canonical_handoff_gap_ms=gap)

    def test_am_owned_legacy_preserved_in_actual_pm_successor(self):
        observer=self.launch_am_legacy();h=self.h
        h.until(lambda:all(observer.health()["observations"].get(s,{}).get("status")=="HARD_STOP_OBSERVED" for s in ("DHR","TMO")),seconds=20)
        self.assertEqual(2,len(self.history_calls));self.assertEqual(1,len(self.account_calls))
        old_balance=self.balance;old=self.driver
        old_last={s:old.health()["protection"][s]["last"] for s in h.symbols}
        self.switch_clock();self.legacy_clock[0]=0
        handoff=self.create_handoff();result=self.pm_native_with_observer(handoff,observer,old_balance,old_last)
        self.assertEqual("LEGACY_OWNER_FENCED",observer.step(old))
        print("OWNED_LEGACY_PM_CANDIDATE",dict(am_automatic=2,**result),flush=True)

    def test_pending_old_legacy_retained_and_fresh_pm_observer(self):
        self.block_history=True;observer=self.launch_am_legacy();h=self.h
        self.assertTrue(self.legacy_block.wait(15));self.assertEqual("DHR",observer.health()["active_symbol"])
        old=self.driver;old_balance=self.balance;old_last={s:old.health()["protection"][s]["last"] for s in h.symbols}
        self.switch_clock();self.legacy_clock[0]=0
        handoff=self.create_handoff()
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            status=handoff.step(timeout=.05)
        self.assertEqual("PM_OLD_STOP_PENDING",status)
        self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets)));self.assertIsNone(handoff.successor)
        self.assertTrue(h.gate.is_current(self.old_owner));self.assertEqual("STOP_PENDING",old._state)
        self.legacy_release.set()
        result=self.pm_native_with_observer(handoff,observer,old_balance,old_last)
        self.assertEqual("LEGACY_SOURCE_SUPERSEDED",observer.health()["observations"]["DHR"]["status"])
        self.assertIsNone(observer.health()["observations"]["DHR"]["hard_stop_touched"])
        print("OWNED_LEGACY_PM_PENDING_CANDIDATE",dict(old_stop_pending=True,new_reads_before_return=0,new_socket_before_return=0,old_result_discarded=True,**result),flush=True)

    def test_missing_or_substituted_legacy_source_cannot_start_handoff(self):
        observer=self.launch_am_legacy();h=self.h;old=self.driver
        h.until(lambda:all(observer.health()["observations"].get(s,{}).get("status")=="HARD_STOP_OBSERVED" for s in ("DHR","TMO")),seconds=20)
        self.switch_clock();self.legacy_clock[0]=0
        for mode in ("missing","wrong"):
            with self.assertRaises(ValueError):self.create_handoff(mode)
            self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets)))
            self.assertTrue(h.gate.is_current(self.old_owner));self.assertEqual("ACTIVE_THREADS",old._state)
        self.assertEqual(0,self.c.count(self.c.g.reservations));self.assertEqual(0,self.c.count(self.c.buy.reserved))
        self.assertEqual("STOPPED",old.stop(timeout=10).status)
        print("OWNED_LEGACY_PM_EXACT_SOURCE",dict(load=self.load,missing_denied=True,substituted_denied=True,
            new_reads=0,new_sockets=0,orders=0),flush=True)
