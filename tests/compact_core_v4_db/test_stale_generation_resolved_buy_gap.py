"""Actual settled native BUY history blocks the proposed reconnect cleanup.

This is a branch-only diagnostic, not an acceptance test or a new authority.
"""
from datetime import timedelta
import os
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.recovery_sources import CustodyRow
from test_balance_poll import witness
import test_owned_terminal_cash as terminal


class ResolvedBuyHistoryGap(terminal.NativeUSTerminalCash):
    def test_existing_native_terminal_buy_remains_fenced(self):
        terminal.NativeUSTerminalCash.test_exact_native_terminal_cash_no_synthetic_or_stale_release(self)
        c=self.h.c;h=self.h;symbol=c.symbol
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        c.restart(c.holdings(True),c.expected)
        rt=c.runtime;self.rt=rt
        hp=c.holdings(True)
        # Re-read original complete account rows through the actual current
        # source, never reuse the old balance timestamp or synthesize custody.
        def refresh():
            value=rt.refresh_pb1_balance_source(read_balance=lambda scope:witness(
                scope,c.account,c.now,tuple(CustodyRow(p.symbol,p.quantity,p.orderable) for p in hp.proven)))
            self.assertEqual("BALANCE_SOURCE_VERIFIED",value.source_status)
            self.assertIn(symbol,dict(value.snapshots))
            return dict(value.snapshots)
        c.now+=timedelta(seconds=1);h.now=c.now
        snaps=refresh()
        marker=c.buy.native_us_terminal_cash
        with c.engine.connect() as db:
            m=db.execute(sa.select(marker).where(marker.c.attempt_id=="a")).mappings().one()
            self.assertEqual(1,c.count(c.buy.cash_refreshes))
        roster=dict(identity=c.inputs["identity"],symbol=symbol,attempt_id="a",client_key="a",
            receipt_digest=m["receipt_digest"],custody_snapshot_id=snaps[symbol],
            capacity_per_symbol=4,term=1)
        self.assertEqual("US_PB1_ROSTER_ACTIVATED_NO_ORDER_AUTHORITY",rt.activate_settled_pb1_holding(**roster))
        subs=[NativeSubscription(s,"NASDAQ") for s in c.held+(symbol,)]
        h.wire_start(rt,subs,term=2,cap=4)
        events=rt._inbox.events
        for _ in range(4):
            self.assertEqual(1,h.receive(h.packet(symbol,100)).queued)
            self.assertEqual("QUEUED",h.bridge.dispatch_one(symbol))
        self.assertTrue(h.s.stop())
        c.now+=timedelta(seconds=1);h.now=c.now
        h.wire_start(rt,subs,term=3,cap=4)
        # Establish current original full custody and an exact native quote.
        snaps=refresh()
        self.assertEqual(1,h.receive(h.packet(symbol,100)).queued)
        status=h.bridge.dispatch_one(symbol)
        self.assertEqual("SYMBOL_BACKPRESSURE",status)
        claim=h.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("STALE_NATIVE_CLAIM_UNCERTAIN",claim.status)
        # Siblings still receive independent work, and original BUY economics
        # remain exact. This fails availability for the affected same symbol.
        sibling=c.held[0]
        self.assertEqual(1,h.receive(h.packet(sibling,100)).queued)
        self.assertEqual("QUEUED",h.bridge.dispatch_one(sibling))
        other=h.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual(("CLAIMED",sibling),(other.status,other.claim.item.event.symbol))
        with c.engine.connect() as db:
            rows=db.execute(sa.select(events.c.state,events.c.no_order_reason).where(
                events.c.symbol==symbol,events.c.state.in_(("CLAIMED","PENDING")))).all()
            self.assertCountEqual([("CLAIMED",None)]+[("PENDING",None)]*3,rows)
            terminal_row=db.execute(sa.select(c.buy.reserved).where(c.buy.reserved.c.attempt_id=="a")).mappings().one()
            self.assertEqual((True,2),(terminal_row["terminal"],terminal_row["filled_qty"]))
            self.assertEqual(1,c.count(c.g.dispatch_journal))
            self.assertEqual(1,c.count(c.buy.native_us_terminal_cash))
            self.assertEqual(0,c.count(c.g.reservations))
        h.wire_end()
        print("NATIVE_RESOLVED_BUY_STALE_GENERATION_GAP",dict(load=self.n,
            native_terminal_buy=1,current_full_custody=True,current_generation=True,
            same_symbol_backpressure=True,old_claim_retained=True,healthy_sibling=True,
            original_fake_buy=1,new_sells=0,duplicates=0),flush=True)


for _name in dir(terminal.NativeUSTerminalCash):
    if _name.startswith("test_"):setattr(ResolvedBuyHistoryGap,_name,None)
