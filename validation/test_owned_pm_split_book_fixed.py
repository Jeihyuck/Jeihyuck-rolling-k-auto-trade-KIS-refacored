"""Exact phase patch: original book only sealed, no cached AM source transfer."""
from datetime import timedelta
from dataclasses import replace
from threading import Event
from time import monotonic,sleep
from unittest.mock import patch
import sqlalchemy as sa
from test_owned_pm_split_sell_book_baseline import PMBookBaseline
from test_owned_phase_handoff_baseline import plan,at
from test_balance_poll import witness
from test_us_session_runtime import receipt
from trader.compact_core_v4.owned_us_phase_handoff import IsolatedUSPhaseHandoff
from trader.compact_core_v4.isolated_ws_supervisor import FixtureNativeSocket
from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence


class PMBookFixed(PMBookBaseline):
    def create_handoff(self,mode="same"):
        h=self.h;c=self.c;self.new_sockets=[];self.roster_reads=0
        def read(scope):self.roster_reads+=1;return self.account(scope)
        def factory():
            socket=FixtureNativeSocket();self.new_sockets.append(socket);return socket
        def evaluate(rt,claim):
            symbol=claim.item.event.symbol;hint=self.driver._balance_cadence.snapshot_hint(symbol)
            if hint is not None:h.snaps[symbol]=hint
            return h.evaluate(claim)
        book=self.book_source if mode!="missing_book" else None
        if mode=="wrong_book":book=lambda scope:self.book_source(scope)
        cash=self.driver._balance_cadence._sell_cash_source
        if mode=="missing_cash":cash=None
        if mode=="wrong_cash":cash=lambda scope:self.cash_source(scope)
        target=plan(c.us,"afternoon",cutoff=at(15,40,day=c.us.trading_date))
        return IsolatedUSPhaseHandoff(old=self.driver,target=target,prep_journal=c.journal,commitments=c.expected,
            subscriptions=h.coordinator.subscriptions,read_balance=read,transport_factory=factory,read_minutes=self.read,
            evaluate_entry=lambda rt,claim:self.evaluate_entry(claim),evaluate=evaluate,urgent_inputs=lambda rt,s:h.urgent_inputs(s),
            read_boundary_balance=lambda **kw:witness(c.us,c.account,c.now,h.native_rows()),read_original=lambda **kw:None,
            legacy_history_books=self.history_source,sell_book=book,sell_cash_account=cash)

    def _drain_pending(self,handoff):
        deadline=monotonic()+5
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            while True:
                status=handoff.step(timeout=.05)
                if status=="PM_OLD_SELL_BOOK_DRAIN_PENDING":break
                self.assertIn(status,("PM_OLD_LEGACY_DRAIN_PENDING","PM_OLD_BOUNDARY_DRAIN_PENDING","PM_OLD_STOP_BUSY"))
                self.assertLess(monotonic(),deadline);sleep(.02)
        return status

    def _fresh_owner(self,handoff,old):
        self.legacy_clock[0]=0;self.advance_handoff(handoff)
        self.assertEqual("STOPPED",old._state)
        self.assertFalse(self.h.gate.is_current(self.old_owner))
        new=self.driver._balance_cadence
        self.assertIsNot(new,old._balance_cadence)
        self.assertIs(new._sell_book_source,self.book_source)
        self.assertTrue(new._zero_source_enabled and new.sell_book_enabled)
        self.assertEqual(0,new.health()["sell_book_source_callbacks"])
        self.assertEqual(0,new.health()["sell_cash_source_callbacks"])
        self.assertFalse(new.health()["sell_book_phase_sealed"])
        self.assertIsNone(new._sell_book_ready)
        self.assertFalse(new._sell_account_active)
        self.assertEqual("SELL_BOOK_SESSION_FENCED",old._balance_cadence.step_sell_book(self.driver))
        return new

    def test_book_drain_preserves_old_native_protection_receipt(self):
        self.block_book=True;old=self.launch_book();h=self.h;c=self.c;rt=c.runtime
        first,held,healthy=h.symbols[:3]
        def qty(symbol):
            with c.engine.connect() as db:
                return db.execute(sa.select(c.g.custody.c.holding).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account,
                    c.g.custody.c.symbol==symbol)).scalar_one()
        previous_notice=self.balance.health()["receipt_notice"]
        c.now+=timedelta(seconds=2);h.push(first,93)
        h.until(lambda:qty(first)==0,seconds=10)
        h.until(lambda:self.balance.health()["receipt_notice"]>previous_notice,seconds=10)
        h.hp=replace(h.hp,proven=tuple(p for p in h.hp.proven if p.symbol!=first))
        for symbol,(a,risk,runner) in h.witnesses.items():
            if symbol!=first:a["holdings"]=h.hp
        self.book_clock[0]=5;self.assertTrue(self.book_entered.wait(10))
        self.legacy_clock[0]=10
        h.until(lambda:self.balance.health()["original_observed_at"]==c.now.isoformat(),seconds=10)
        original=h.reserve_send;identities={}
        def delayed(claim,attempt,broker,*,bind,fill):
            is_delayed=claim.item.event.symbol==held
            ident=original(claim,attempt,broker,bind=bind,fill=False if is_delayed else fill)
            if is_delayed and ident is not None:identities["held"]=(ident,attempt,broker)
            return ident
        h.reserve_send=delayed
        c.now+=timedelta(seconds=2);h.push(held,93);h.until(lambda:"held" in identities,seconds=10)
        ident,attempt,broker=identities["held"]
        self.assertEqual(2,len(h.fake.requests));self.assertEqual(10,qty(held))
        self.switch_clock();self.legacy_clock[0]=20
        handoff=self.create_handoff()
        self.assertEqual("PM_OLD_SELL_BOOK_DRAIN_PENDING",self._drain_pending(handoff))
        self.assertTrue(old._balance_cadence.health()["sell_book_phase_sealed"])
        self.assertTrue(old._balance_cadence.health()["sell_book_phase_step_active"])
        self.assertFalse(old._stop.is_set());self.assertEqual("ACTIVE_THREADS",old._state)
        h.until(lambda:self.balance.health()["original_observed_at"]==c.now.isoformat(),seconds=10)
        before=old.health()["protection"][healthy]["sequence"];arrival=monotonic();h.push(healthy,100)
        dg=rt.receipts.receive(identity=ident,symbol=held,attempt_id=attempt,
            observation=receipt(ident,attempt,broker,"SELL",10,10,"93.00"),authoritative_fill=True)
        self.assertTrue(dg)
        h.until(lambda:old.health()["protection"][healthy]["sequence"]>before
            and old.health()["protection"][healthy]["last_status"]=="CANONICAL_HOLD_RECORDED",seconds=10)
        hold_ms=(monotonic()-arrival)*1000
        h.until(lambda:qty(held)==0,seconds=10);receipt_ms=(monotonic()-arrival)*1000
        self.assertEqual("APPLIED",rt.receipts.drain(dg))
        h.hp=replace(h.hp,proven=tuple(p for p in h.hp.proven if p.symbol!=held))
        self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets)));self.assertIsNone(handoff.successor)
        self.assertTrue(h.gate.is_current(self.old_owner));self.assertFalse(self.book_release.is_set())
        self.assertEqual(1,len(self.book_calls));self.assertEqual(2,len(h.fake.requests))
        self.assertEqual("PM_OLD_SELL_BOOK_DRAIN_PENDING",self._drain_pending(handoff))
        self.book_release.set()
        h.until(lambda:not old._balance_cadence.health()["sell_book_phase_step_active"],seconds=10)
        self.assertEqual("SELL_BOOK_PHASE_SUPERSEDED",old._balance_cadence.health()["sell_book_status"])
        self.assertIsNone(old._balance_cadence._sell_book_ready)
        new=self._fresh_owner(handoff,old)
        self.assertNotIn(first,c.runtime._workset.pb1_holdings);self.assertNotIn(held,c.runtime._workset.pb1_holdings)
        self.assertEqual(len(h.symbols)-2,len(c.runtime._workset.pb1_holdings))
        with c.engine.connect() as db:
            cash=db.execute(sa.select(c.buy.cash.c.uncertain).where(c.buy.cash.c.market=="US",c.buy.cash.c.account==c.account)).scalar_one()
            self.assertTrue(cash)
        self.assertEqual(0,c.count(c.buy.reserved));self.assertEqual(1,len(self.book_calls))
        self.assertEqual(2,len(h.fake.requests));self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_PM_BOOK_PRESTOP_FIXED",dict(load=self.load,old_book_physically_blocked=True,old_native_owner_current=True,
            canonical_progress=1,receipt_applied=1,hold_ms=hold_ms,receipt_ms=receipt_ms,old_book_result_discarded=True,
            old_callback_count=1,new_owner_before_release=0,new_generation=2,fresh_config=True,old_zero_cash_remains_unverified=True,buy0=True,duplicate=0),flush=True)

    def test_exact_callbacks_and_fresh_successor_config(self):
        # Both modes enabled; no terminal source should run in this empty
        # lawful handoff control. Exact callback identity required.
        init=IsolatedOwnedNativeBalanceCadence.__init__
        def cash_source(scope):self.fail("no terminal SELL source in config-only control")
        self.cash_source=cash_source
        def both(obj,**kw):
            init(obj,**dict(kw,read_sell_cash=self.cash_source))
        with patch.object(IsolatedOwnedNativeBalanceCadence,"__init__",both):
            old=self.launch_book()
        h=self.h;self.switch_clock()
        for mode in ("missing_book","wrong_book","missing_cash","wrong_cash"):
            with self.assertRaises(ValueError):self.create_handoff(mode)
            self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets)))
            self.assertEqual("ACTIVE_THREADS",old._state);self.assertFalse(old._stop.is_set())
        handoff=self.create_handoff();new=self._fresh_owner(handoff,old)
        self.assertIs(new._sell_cash_source,self.cash_source)
        self.assertEqual([],self.book_calls);self.assertEqual([],h.fake.requests)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_PM_BOOK_CONFIG_FIXED",dict(load=self.load,missing_or_wrong4_denied=True,new_generation=2,
            fresh_book_cash_callbacks_exact=True,zero_source_config_preserved=True,old_cache_not_carried=True,orders=0),flush=True)

    def test_seal_before_physical_original_book_admission(self):
        from trader.compact_core_v4 import us_owned_zero_custody as module
        reached=Event();release=Event();self.addCleanup(release.set)
        original=module.discover_zero
        def pause(rt):
            result=original(rt)
            if result is not None and rt._gate.window.owner=="am" and not reached.is_set():
                reached.set();self.assertTrue(release.wait(20))
            return result
        old=self.launch_book();h=self.h;c=self.c;first=h.symbols[0]
        c.now+=timedelta(seconds=2);h.push(first,93)
        def qty():
            with c.engine.connect() as db:return db.execute(sa.select(c.g.custody.c.holding).where(
                c.g.custody.c.market=="US",c.g.custody.c.account==c.account,c.g.custody.c.symbol==first)).scalar_one()
        h.until(lambda:qty()==0)
        h.hp=replace(h.hp,proven=tuple(p for p in h.hp.proven if p.symbol!=first))
        with patch.object(module,"discover_zero",pause):
            self.book_clock[0]=5;self.assertTrue(reached.wait(10))
            self.assertEqual([],self.book_calls)
            self.switch_clock();handoff=self.create_handoff()
            self.assertEqual("PM_OLD_SELL_BOOK_DRAIN_PENDING",self._drain_pending(handoff))
            self.assertFalse(old._stop.is_set());self.assertTrue(old._balance_cadence.health()["sell_book_phase_sealed"])
            self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets)))
            release.set();h.until(lambda:not old._balance_cadence.health()["sell_book_phase_step_active"])
            self.assertEqual([],self.book_calls);self.assertIsNone(old._balance_cadence._sell_book_ready)
            self._fresh_owner(handoff,old)
        self.assertEqual(1,len(h.fake.requests));self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_PM_BOOK_PRE_ADMISSION_SEAL",dict(load=self.load,old_book_callbacks0=True,old_owner_retired=True,
            new_generation=2,duplicate=0),flush=True)
