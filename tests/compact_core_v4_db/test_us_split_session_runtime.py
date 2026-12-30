"""One isolated account writer, independently clocked US entry/protection."""
from datetime import date,timedelta
from decimal import Decimal
from dataclasses import replace
import unittest
from trader.compact_core_v4.decision_events import Scope,Lane,DecisionEvent,EventKind
from trader.compact_core_v4.completed_bars import CompletedBar,IncrementalBarWindow
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from test_us_session_gate import at,plan
from test_us_protection_day import protection_window
import test_us_protection_day as protection_test
import test_us_session_runtime as us

class SplitUSRuntime(unittest.TestCase):
    setUp=protection_test.ProtectionDayRuntime.setUp
    tearDown=protection_test.ProtectionDayRuntime.tearDown
    start=protection_test.ProtectionDayRuntime.start
    reopen=protection_test.ProtectionDayRuntime.reopen
    put_hard=protection_test.ProtectionDayRuntime.put_hard
    count=protection_test.ProtectionDayRuntime.count

    def protection(self):
        # AM owner capped; full-day protection remains independent at 12:40
        # and after replacement by the PM entry owner at 13:01. Same writer.
        day=self.us.trading_date
        entry=(plan(self.us,"afternoon",cutoff=at(15,40,day=day))
               if self.now>=at(13,0,day=day) else plan(self.us,cap=at(12,20,day=day)))
        return IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,
            window=entry,
            protection_window=protection_window(self.us),workset=self.work,
            clock=lambda:self.now,writer_term=1)

    # Existing end-to-end replay uses PB1 hard-stop lost ACK and TQQQ TP,
    # then native cumulative receipts / restart / duplicate fencing. Only
    # the runtime setup is different: AM entry owner exists simultaneously.
    test_both_protective_strategies_during_entry_gap = protection_test.ProtectionDayRuntime.test_pb1_and_tqqq_protection_survive_am_pm_gap_and_restart

    def test_entry_window_keeps_normal_buy_and_blocks_gap_independent_of_quotes(self):
        day=date(2026,12,28);self.start(day);self.runtime=self.protection()
        def offer(now,seq):
            self.now=now
            event=DecisionEvent(self.us,"B",EventKind.MINUTE_COMPLETED,"bars","g",seq,now,now)
            b=CompletedBar(event,now-timedelta(minutes=1),Decimal(100),Decimal(101),Decimal(99),Decimal(100),10)
            w=IncrementalBarWindow(self.us,"B","bars","g",session_open=b.start);w.add(b)
            return self.runtime.offer_bars(((b,w.snapshot()),))
        self.assertEqual(("QUEUED",),offer(at(10,0,day=day),1))
        self.assertTrue(self.runtime._gate.allows_buy(self.us,infinite=True))
        self.assertEqual("CLAIMED",self.runtime.claim_next(Lane.ENTRY,term=1).status)
        self.assertEqual((),offer(at(12,40,day=day),2))
        self.assertFalse(self.runtime._gate.allows_buy(self.us,infinite=True))
        self.assertEqual("SESSION_FENCED",self.runtime.claim_next(Lane.ENTRY,term=1).status)
        self.assertTrue(self.runtime._protection_gate.allows(self.us,entry=False))
        self.assertFalse(self.runtime._protection_gate.allows_buy(self.us,infinite=True))
        # Dedicated TQQQ quote is admitted to the independent protection lane
        # but cannot promote a BUY beyond the original entry owner cap.
        e=DecisionEvent(self.us,"TQQQ",EventKind.QUOTE,"ws","g",1,self.now,self.now)
        quote=QuoteSnapshot(e,Decimal("53.245"),Decimal("53.24"),Decimal("53.25"))
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(quote))
        tq=self.runtime.claim_next(Lane.INFINITE_PROTECTION,term=1).claim
        denied=self.runtime.reserve_tqqq_buy(tq,attempt_id="forbidden-buy",writer_term=1,
            witness=None,holdings=None,fee_buffer=Decimal(".1"),max_quote_age=timedelta(seconds=5),
            max_cash_age=timedelta(seconds=10),native_price_field="last",verified_quote_owner=True)
        self.assertEqual("TQQQ_NATIVE_BUY_RUNTIME_FENCED",denied.status)
        self.assertEqual(0,self.count(self.buy.reserved))
        self.assertIs(self.runtime._buy_fence._session,self.runtime._gate)
        self.assertIs(self.runtime._sell_fence._session,self.runtime._protection_gate)

    def test_mismatched_scope_or_non_protection_owner_rejected(self):
        day=date(2026,12,28);self.start(day)
        other=replace(self.us,account="other")
        for invalid in (protection_window(other),plan(self.us)):
            with self.assertRaises(ValueError):
                IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,
                    window=plan(self.us),protection_window=invalid,workset=self.work,
                    clock=lambda:self.now,writer_term=1)

if __name__=="__main__":unittest.main()
