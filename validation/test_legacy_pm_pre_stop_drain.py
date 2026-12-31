"""Actual native quote and delayed original receipt while legacy history blocks PM."""
from datetime import timedelta
from dataclasses import replace
import os
from time import monotonic,sleep
from threading import Event
from unittest.mock import patch
import sqlalchemy as sa
from test_legacy_owned_pm_candidate import LegacyOwnedPMCandidate
from test_us_session_runtime import receipt
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.decision_events import ClockSource

class LegacyPMDrainAvailability(LegacyOwnedPMCandidate):
    def test_native_old_protection_and_current_receipt_during_history_block(self):
        candidate=os.getenv("CC_V4_LEGACY_PM_DRAIN_FIXED")=="1"
        self.block_history=True
        observer=self.launch_am_legacy(); h=self.h; c=self.c
        self.assertTrue(self.legacy_block.wait(15))
        self.assertEqual("DHR",observer.health()["active_symbol"])
        held,healthy=h.symbols[:2]
        old=self.driver; rt=c.runtime
        # In AM, actual native quote and gateway authorize one exact fixture
        # SELL; retain its real attempt/ACK identity, with receipt delayed.
        original=h.reserve_send
        identities={}
        def delayed(claim,attempt,broker,*,bind,fill):
            is_delayed=claim.item.event.symbol==held
            ident=original(claim,attempt,broker,bind=bind,fill=False if is_delayed else fill)
            if is_delayed and ident is not None:
                identities["held"]=(ident,attempt,broker)
            return ident
        h.reserve_send=delayed
        c.now+=timedelta(seconds=2); h.push(held,93)
        h.until(lambda:"held" in identities,seconds=10)
        ident,attempt,broker=identities["held"]
        self.assertEqual([attempt],h.fake.requests)
        self.assertFalse(self.legacy_release.is_set())
        self.switch_clock(); self.legacy_clock[0]=20
        # Existing old full-day window remains protection eligible.
        self.assertTrue(rt._protection_gate.allows(self.scope,entry=False))
        self.assertFalse(rt._gate.allows(self.scope,entry=True))
        handoff=self.create_handoff()
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            status=handoff.step(timeout=.05)
        if candidate:
            self.assertEqual("PM_OLD_LEGACY_DRAIN_PENDING",status)
            self.assertTrue(observer.health()["phase_sealed"])
            self.assertTrue(observer.health()["phase_step_active"])
            self.assertFalse(old._stop.is_set()); self.assertEqual("ACTIVE_THREADS",old._state)
            h.until(lambda:self.last_balance is not None and self.last_balance.observed_at==c.now,seconds=5)
            h.until(lambda:self.balance.health()["status"]=="BALANCE_SOURCE_VERIFIED" and self.balance.health()["original_observed_at"]==c.now.isoformat(),seconds=5)
        else:
            self.assertEqual("PM_OLD_STOP_PENDING",status)
            h.until(lambda:not old._threads["receiver"].is_alive() and not old._threads["current_receipts"].is_alive(),seconds=5)
            self.assertTrue(old._stop.is_set()); self.assertEqual("STOP_PENDING",old._state)
        self.assertTrue(h.gate.is_current(self.old_owner))
        self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets))); self.assertIsNone(handoff.successor)
        # Exact old ACK receipt enters the durable receipt lane; receiver
        # also has a fresh canonical quote, but cannot advance after stop.
        before=old.health()["protection"][healthy]["sequence"]
        now=c.now
        arrival=monotonic()
        h.push(healthy,100)
        digest=rt.receipts.receive(identity=ident,symbol=held,attempt_id=attempt,
            observation=receipt(ident,attempt,broker,"SELL",10,10,"93.00"),authoritative_fill=True)
        self.assertTrue(digest)
        def qty():
            with c.engine.connect() as db:
                return db.execute(sa.select(c.g.custody.c.holding).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account,c.g.custody.c.symbol==held)).scalar_one()
        if not candidate:
            self.assertEqual(10,qty())
            sleep(.3)
            self.assertEqual(10,qty())
            self.assertEqual(before,old.health()["protection"][healthy]["sequence"])
            self.assertEqual([attempt],h.fake.requests)
            self.assertEqual(1,observer.health()["history_callbacks"])
            self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets)))
            self.assertFalse(self.legacy_release.is_set())
            print("LEGACY_PM_PRESTOP_BASELINE",dict(load=self.load,full_day_eligible=True,
                new_owner=0,legacy_callback_physically_blocked=True,canonical_progress=0,receipt_applied=0,
                old_exact_ack=1,additional_order=0,wait_ms=300),flush=True)
            self.legacy_release.set()
            self.assertEqual("STOPPED",old.stop(timeout=10).status)
            self.assertEqual("LEGACY_SOURCE_SUPERSEDED",observer.health()["observations"]["DHR"]["status"])
            return
        h.until(lambda:old.health()["protection"][healthy]["sequence"]>before
            and old.health()["protection"][healthy]["last_status"]=="CANONICAL_HOLD_RECORDED",seconds=10)
        hold_ms=(monotonic()-arrival)*1000
        h.until(lambda:qty()==0,seconds=10)
        receipt_ms=(monotonic()-arrival)*1000
        self.assertEqual([attempt],h.fake.requests)
        self.assertEqual(1,observer.health()["history_callbacks"])
        self.assertFalse(self.legacy_release.is_set())
        self.assertTrue(h.gate.is_current(self.old_owner))
        # New canonical hard stop with fresh, exact native balance proof after
        # old receipt. Update the fake original account, never local DB truth.
        h.until(lambda:self.balance.health()["receipt_notice"]>=1,seconds=5)
        h.hp=replace(h.hp,proven=tuple(p for p in h.hp.proven if p.symbol!=held))
        c.now+=timedelta(seconds=2);self.legacy_clock[0]=25
        h.until(lambda:self.last_balance.observed_at==c.now,seconds=5)
        h.until(lambda:self.balance.health()["status"]=="BALANCE_SOURCE_VERIFIED" and self.balance.health()["original_observed_at"]==c.now.isoformat(),seconds=5)
        sold=h.symbols[2]
        h.push(sold,93); sent=monotonic()
        def sold_qty():
            with c.engine.connect() as db:
                return db.execute(sa.select(c.g.custody.c.holding).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account,c.g.custody.c.symbol==sold)).scalar_one()
        h.until(lambda:sold_qty()==0,seconds=10)
        sell_receipt_ms=(monotonic()-sent)*1000
        sold_attempt="stop-%02d"%h.symbols.index(sold)
        self.assertEqual([attempt,sold_attempt],h.fake.requests)
        h.hp=replace(h.hp,proven=tuple(p for p in h.hp.proven if p.symbol!=sold))
        self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets)));self.assertIsNone(handoff.successor)
        self.assertEqual(1,observer.health()["history_callbacks"])
        self.assertFalse(self.legacy_release.is_set())
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            self.assertEqual("PM_OLD_LEGACY_DRAIN_PENDING",handoff.step(timeout=.05))
        self.assertTrue(h.gate.is_current(self.old_owner));self.assertFalse(old._stop.is_set())
        self.assertEqual([],self.transport.requests)
        self.legacy_release.set()
        h.until(lambda:not observer.health()["phase_step_active"],seconds=5)
        self.assertEqual("LEGACY_SOURCE_SUPERSEDED",observer.health()["observations"]["DHR"]["status"])
        self.assertIsNone(observer.health()["observations"]["DHR"]["hard_stop_touched"])
        # The sealed old owner cannot admit TMO or another DHR while live.
        sleep(.2);self.assertEqual(1,observer.health()["history_callbacks"])
        self.legacy_clock[0]=0
        self.advance_handoff(handoff)
        self.assertEqual("STOPPED",old._state)
        self.assertFalse(h.gate.is_current(self.old_owner))
        self.assertNotIn(held,c.runtime._workset.pb1_holdings);self.assertNotIn(sold,c.runtime._workset.pb1_holdings)
        self.assertEqual(len(h.symbols)-2,len(c.runtime._workset.pb1_holdings))
        self.assertEqual([attempt,sold_attempt],h.fake.requests);self.assertEqual([],self.transport.requests)
        new=self.driver._legacy_observer
        self.assertIsNot(new,observer);self.assertIs(new._read,self.history_source)
        self.assertFalse(new.health()["phase_sealed"])
        self.assertEqual("LEGACY_OWNER_FENCED",observer.step(self.driver))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("LEGACY_PM_PRESTOP_FIXED",dict(load=self.load,full_day_eligible=True,new_owner_before_release=0,
            old_legacy_result_discarded=True,old_history_callbacks=1,old_hard_stop=1,
            old_exact_ack_receipt=1,old_canonical_progress=1,old_receipt_applied=1,
            new_generation=2,old_retired=True,pm_remaining_holdings=len(c.runtime._workset.pb1_holdings),
            additional_buy=0,duplicate=0,hold_ms=hold_ms,receipt_ms=receipt_ms,sell_receipt_ms=sell_receipt_ms),flush=True)

    def test_seal_during_pre_admission_quote_prevents_history_callback(self):
        from trader.compact_core_v4.owned_legacy_v2_observer import IsolatedOwnedLegacyV2Observer
        reached=Event();release=Event();self.addCleanup(release.set)
        original=IsolatedOwnedLegacyV2Observer._quote
        def pause(obs,owner,symbol,now):
            q=original(obs,owner,symbol,now)
            if owner._rt._gate.window.owner=="am" and symbol=="DHR" and q is not None and not reached.is_set():
                reached.set();self.assertTrue(release.wait(15))
            return q
        with patch.object(IsolatedOwnedLegacyV2Observer,"_quote",pause):
            observer=self.launch_am_legacy();h=self.h;old=self.driver
            self.assertTrue(reached.wait(10));self.assertTrue(observer.health()["phase_step_active"])
            self.assertEqual(0,observer.health()["history_callbacks"])
            self.assertEqual([],self.history_calls)
            self.switch_clock();self.legacy_clock[0]=0
            handoff=self.create_handoff()
            with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
                status=handoff.step(timeout=.05)
            self.assertEqual("PM_OLD_LEGACY_DRAIN_PENDING",status)
            self.assertFalse(old._stop.is_set());self.assertTrue(observer.health()["phase_sealed"])
            self.assertTrue(h.gate.is_current(self.old_owner));self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets)))
            release.set()
            h.until(lambda:not observer.health()["phase_step_active"])
            sleep(.1)
            self.assertEqual(0,observer.health()["history_callbacks"]);self.assertEqual([],self.history_calls)
            self.advance_handoff(handoff)
            self.assertFalse(h.gate.is_current(self.old_owner));self.assertEqual("STOPPED",old._state)
            self.assertIsNot(observer,self.driver._legacy_observer)
            self.assertEqual([],h.fake.requests);self.assertEqual([],self.transport.requests)
            self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("LEGACY_PM_SEAL_PRE_ADMISSION",dict(load=self.load,old_admitted_callbacks=0,old_actual_callbacks=0,
            old_owner_retired=True,new_generation=2,orders=0),flush=True)
