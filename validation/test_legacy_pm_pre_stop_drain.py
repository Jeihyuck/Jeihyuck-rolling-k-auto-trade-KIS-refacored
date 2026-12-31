"""Actual native quote and delayed original receipt while legacy history blocks PM."""
from datetime import timedelta
from time import monotonic,sleep
from unittest.mock import patch
import sqlalchemy as sa
from test_legacy_owned_pm_candidate import LegacyOwnedPMCandidate
from test_us_session_runtime import receipt
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.decision_events import ClockSource

class LegacyPMDrainAvailability(LegacyOwnedPMCandidate):
    def test_native_old_protection_and_current_receipt_during_history_block(self):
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
        self.switch_clock(); self.legacy_clock[0]=10
        # Existing old full-day window remains protection eligible.
        self.assertTrue(rt._protection_gate.allows(self.scope,entry=False))
        self.assertFalse(rt._gate.allows(self.scope,entry=True))
        handoff=self.create_handoff()
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            status=handoff.step(timeout=.05)
        self.assertEqual("PM_OLD_STOP_PENDING",status)
        h.until(lambda:not old._threads["receiver"].is_alive() and not old._threads["current_receipts"].is_alive(),seconds=5)
        self.assertTrue(h.gate.is_current(self.old_owner))
        self.assertTrue(old._stop.is_set()); self.assertEqual("STOP_PENDING",old._state)
        self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets))); self.assertIsNone(handoff.successor)
        # Exact old ACK receipt enters the durable receipt lane; receiver
        # also has a fresh canonical quote, but cannot advance after stop.
        before=old.health()["protection"][healthy]["sequence"]
        now=c.now
        h.push(healthy,100)
        digest=rt.receipts.receive(identity=ident,symbol=held,attempt_id=attempt,
            observation=receipt(ident,attempt,broker,"SELL",10,10,"93.00"),authoritative_fill=True)
        self.assertTrue(digest)
        def qty():
            with c.engine.connect() as db:
                return db.execute(sa.select(c.g.custody.c.holding).where(c.g.custody.c.market=="US",c.g.custody.c.account==c.account,c.g.custody.c.symbol==held)).scalar_one()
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
        # Cleanup old physical callback before normal stop; no forced cancellation.
        self.legacy_release.set()
        self.assertEqual("STOPPED",old.stop(timeout=10).status)
        self.assertEqual("LEGACY_SOURCE_SUPERSEDED",observer.health()["observations"]["DHR"]["status"])
