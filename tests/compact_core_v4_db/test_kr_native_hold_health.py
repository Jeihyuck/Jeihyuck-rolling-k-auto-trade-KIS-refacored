"""Historical KR native PB1 threshold-HOLD health only, no order authority."""
from dataclasses import replace
from datetime import timedelta
from time import perf_counter_ns
import os
import unittest
import sqlalchemy as sa

import test_owned_kr_session_driver as fixture
from trader.compact_core_v4.decision_events import ClockSource
from trader.compact_core_v4.isolated_kr_session_driver import exact_kr_completion
from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate

BASELINE=os.getenv("CC_V4_KR_HOLD_HEALTH_BASELINE")=="1"
UNVERIFIED="KR_NO_ORDER_HEALTH_UNVERIFIED:KR_NATIVE_PROTECTION_NOT_TRIGGERED"
CANONICAL="CANONICAL_KR_PB1_THRESHOLD_HOLD_RECORDED"


class KRHoldHealth(unittest.TestCase):
    def setUp(self):
        if os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("native isolated PG only")
        h=fixture.OwnedKRDriver("test_owned_kr_native_protection_parallel_buy_and_blocked_recovery")
        h.setUp();self.addCleanup(h.doCleanups);h.prepare(5);self.h=h

    def hold(self,mark=100,**updates):
        h=self.h;s=h.symbols[0];h.t.now+=timedelta(seconds=1);h.wave+=1
        c=h.manual_native(s,mark)
        old=h.witnesses[s];h.witnesses[s]=old|updates
        try:
            start=perf_counter_ns();out=h.evaluate(c);elapsed=(perf_counter_ns()-start)/1e6
        finally:h.witnesses[s]=old
        self.assertEqual(ClockSource.NATIVE_EXCHANGE,c.item.event.clock_source)
        self.assertEqual(1,(c.item.event.observed_at-c.item.event.source_at).total_seconds())
        return c,out,elapsed

    def test_actual_native_hold_same_input_and_historical_restart(self):
        h=self.h;expected=UNVERIFIED if BASELINE else CANONICAL
        rows=[]
        for i in range(21):
            c,out,elapsed=self.hold()
            self.assertEqual("KR_NATIVE_PROTECTION_NOT_TRIGGERED",out.status)
            self.assertEqual("NO_ORDER",h.event_row(c)["state"])
            self.assertEqual(expected,exact_kr_completion(h.rt,c,1))
            if i:rows.append(elapsed)
        self.assertEqual([],h.fake.requests);self.assertEqual(0,h.count(h.g.dispatch_journal))
        old=h.rt;h.w.wire_end();h.engine.dispose()
        g=IsolatedReservationGateway(h.engine);cash=IsolatedBuyCashGate(g)
        rt=IsolatedKRSessionRuntime(gateway=g,cash_gate=cash,protection_window=old._protection.window,
            entry_window=old._entry.window,workset=old._workset,clock=lambda:h.t.now,writer_term=1)
        self.assertEqual(expected,exact_kr_completion(rt,c,1))
        self.assertEqual(0,h.count(g.dispatch_journal))
        print("KR_NATIVE_HOLD_HEALTH_TIMING",dict(baseline=BASELINE,status=expected,elapsed=rows,
            restart=True,duplicate=0),flush=True)

    def test_unproven_never_promoted(self):
        if BASELINE:self.skipTest("candidate only")
        h=self.h;s=h.symbols[0]
        # Soft confirmation pending is not a fully verified HOLD.
        c,out,_=self.hold(96.5)
        self.assertEqual("KR_NATIVE_PROTECTION_NOT_TRIGGERED",out.status)
        self.assertEqual(UNVERIFIED,exact_kr_completion(h.rt,c,1))
        # Original current custody generation is still required even when
        # price and caller holding witness are valid.
        e=h.g.balance_poll_state
        with h.engine.begin() as db:
            db.execute(e.update().where(e.c.market=="KR",e.c.account==h.account).values(failures=1))
        c,out,_=self.hold()
        self.assertEqual("KR_NATIVE_PROTECTION_NOT_TRIGGERED",out.status)
        self.assertEqual(UNVERIFIED,exact_kr_completion(h.rt,c,1))
        with h.engine.begin() as db:
            db.execute(e.update().where(e.c.market=="KR",e.c.account==h.account).values(failures=0))
        c,out,_=self.hold()
        self.assertEqual(CANONICAL,exact_kr_completion(h.rt,c,1))
        from trader.compact_core_v4.kr_pb1_native_proposal import kr_proof_digest
        table=h.rt._inbox.events
        row=h.event_row(c);body=row["coverage_proof"]
        for delta in (dict(orderable=0),dict(stop_reason="PAPER_SOFT_WAIT_SECOND_TICK"),
                      dict(stage="TP2"),dict(source_digest="f"*64),dict(native_mark="99")):
            bad=body|delta
            try:
                with h.engine.begin() as db:db.execute(table.update().where(table.c.identity==c.identity)
                    .values(coverage_proof=bad,coverage_digest=kr_proof_digest(bad)))
                self.assertEqual(UNVERIFIED,exact_kr_completion(h.rt,c,1))
            finally:
                with h.engine.begin() as db:db.execute(table.update().where(table.c.identity==c.identity)
                    .values(coverage_proof=body,coverage_digest=row["coverage_digest"]))
        self.assertEqual(CANONICAL,exact_kr_completion(h.rt,c,1))
        # Later actual hard stop still reserves and dispatches once.
        c,out,_=self.hold(94)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        self.assertEqual("EXACT_SELL_RESERVATION_LINK",exact_kr_completion(h.rt,c,1))
        self.assertEqual(1,len(h.fake.requests));self.assertEqual(1,h.count(h.g.dispatch_journal))
