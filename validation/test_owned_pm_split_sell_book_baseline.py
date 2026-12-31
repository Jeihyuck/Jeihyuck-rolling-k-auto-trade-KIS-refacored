"""Exact held PM handoff with new independent SELL book lane baseline."""
from datetime import timedelta
from decimal import Decimal
from dataclasses import replace
from threading import Event,current_thread
from time import sleep,monotonic
from unittest.mock import patch
import sqlalchemy as sa
from test_legacy_owned_pm_candidate import LegacyOwnedPMCandidate
from test_us_session_runtime import receipt
from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
from trader.compact_core_v4.recovery_sources import OriginalBook,OriginalOrder,order_rows_digest


class PMBookBaseline(LegacyOwnedPMCandidate):
    def launch_book(self):
        init=IsolatedOwnedNativeBalanceCadence.__init__;self.book_clock=[0.];self.book_calls=[]
        self.book_entered=Event();self.book_release=Event();self.addCleanup(self.book_release.set)
        def read_book(scope):
            h=self.h;c=self.c;target=h.symbols[0]
            self.book_calls.append((scope,c.now,current_thread().name))
            e=(OriginalOrder(target,"NASD","200","SELL",10,10,0,0,Decimal("930.00")),)
            book=OriginalBook("US",c.account,c.us.trading_date,c.now,"kis_authenticated_order_book",True,
                "pm-old-original-zero",1,True,True,True,True,True,e,order_rows_digest(e))
            if getattr(self,"block_book",False):
                self.book_entered.set();self.assertTrue(self.book_release.wait(25))
            return book
        self.book_source=read_book
        def configured(obj,**kw):
            clock=kw["clock"]
            def owned_clock():
                owner=getattr(obj,"_owner",None)
                return self.book_clock[0] if owner is not None and owner._threads.get("native_sell_cash_book") is current_thread() else clock()
            init(obj,**dict(kw,clock=owned_clock),zero_source_enabled=True,read_sell_book=self.book_source)
        with patch.object(IsolatedOwnedNativeBalanceCadence,"__init__",configured):
            self.launch_am_legacy()
        self.h.until(lambda:self.balance.health()["sell_book_due_monotonic"] is not None)
        self.h.until(lambda:all(self.observer.health()["observations"].get(s,{}).get("status")=="HARD_STOP_OBSERVED"
            for s in ("DHR","TMO")),seconds=20)
        return self.driver

    def test_old_phase_stops_live_protection_while_book_physically_blocked(self):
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
        self.book_clock[0]=5
        self.assertTrue(self.book_entered.wait(10))
        # The new book source is independent and old native custody can
        # still refresh before the legal phase transition.
        self.legacy_clock[0]=10
        h.until(lambda:self.balance.health()["original_observed_at"]==c.now.isoformat(),seconds=10)
        original=h.reserve_send;identities={}
        def delayed(claim,attempt,broker,*,bind,fill):
            is_delayed=claim.item.event.symbol==held
            ident=original(claim,attempt,broker,bind=bind,fill=False if is_delayed else fill)
            if is_delayed and ident is not None:identities["held"]=(ident,attempt,broker)
            return ident
        h.reserve_send=delayed
        c.now+=timedelta(seconds=2);h.push(held,93)
        h.until(lambda:"held" in identities,seconds=10)
        ident,attempt,broker=identities["held"]
        self.assertEqual(2,len(h.fake.requests));self.assertEqual(10,qty(held));self.assertFalse(self.book_release.is_set())
        self.switch_clock();self.legacy_clock[0]=20
        handoff=self.create_handoff()
        deadline=monotonic()+5
        with patch("trader.compact_core_v4.us_atr_daily_source.us_calendar_load_error",return_value=None):
            while True:
                status=handoff.step(timeout=.05)
                if status=="PM_OLD_STOP_PENDING":break
                self.assertIn(status,("PM_OLD_LEGACY_DRAIN_PENDING","PM_OLD_BOUNDARY_DRAIN_PENDING","PM_OLD_STOP_BUSY"))
                self.assertLess(monotonic(),deadline);sleep(.02)
        self.assertEqual("PM_OLD_STOP_PENDING",status)
        self.assertTrue(old._stop.is_set());h.until(lambda:not old._threads["receiver"].is_alive() and not old._threads["current_receipts"].is_alive(),seconds=5)
        self.assertTrue(h.gate.is_current(self.old_owner));self.assertEqual((0,0),(self.roster_reads,len(self.new_sockets)))
        self.assertIsNone(handoff.successor);self.assertEqual(1,len(self.book_calls))
        before=old.health()["protection"][healthy]["sequence"];h.push(healthy,100)
        dg=rt.receipts.receive(identity=ident,symbol=held,attempt_id=attempt,
            observation=receipt(ident,attempt,broker,"SELL",10,10,"93.00"),authoritative_fill=True)
        self.assertTrue(dg);sleep(.3)
        self.assertEqual(before,old.health()["protection"][healthy]["sequence"]);self.assertEqual(10,qty(held))
        self.assertEqual(2,len(h.fake.requests));self.assertFalse(self.book_release.is_set())
        self.book_release.set();self.assertEqual("STOPPED",old.stop(timeout=10).status)
        print("V4_PM_BOOK_PRESTOP_BASELINE",dict(load=self.load,book_physically_blocked=True,old_native_owner_still_current=True,
            canonical_progress=0,receipt_applied=0,new_owner=0,old_pending=True,duplicates=0),flush=True)

    def test_old_pm_successor_loses_new_book_source_config(self):
        self.block_book=False;old=self.launch_book();h=self.h
        self.assertTrue(old._balance_cadence.sell_book_enabled)
        self.assertEqual([],self.book_calls)
        self.switch_clock();self.legacy_clock[0]=0
        handoff=self.create_handoff();self.advance_handoff(handoff)
        self.assertEqual("STOPPED",old._state)
        self.assertFalse(self.driver._balance_cadence.sell_book_enabled)
        self.assertFalse(self.driver._balance_cadence._zero_source_enabled)
        self.assertEqual([],self.book_calls)
        self.assertEqual([],h.fake.requests)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_PM_BOOK_CONFIG_BASELINE",dict(load=self.load,old_book_configured=True,pm_book_configured=False,
            pm_zero_source_configured=False,new_generation=2,orders=0),flush=True)
