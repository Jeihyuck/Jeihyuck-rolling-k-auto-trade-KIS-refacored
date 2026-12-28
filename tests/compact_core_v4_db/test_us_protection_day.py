"""Independent US protection-only session, no live scheduler or broker."""
from datetime import date, timedelta
from decimal import Decimal
from unittest.mock import patch
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Scope, Lane, DecisionEvent, EventKind
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.us_session_gate import USSessionWindow
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.execution_state import SemanticActionIdentity
from trader.us.infinite.config import InfiniteConfig
from trader.us.infinite.models import InfiniteState, PositionSnapshot, Status
from trader.us import market_calendar
import test_us_session_runtime as us
from test_us_session_gate import at, plan


def protection_window(scope, cap=None):
    day=scope.trading_date
    with patch.object(market_calendar,"us_calendar_load_error",return_value=None):
        return USSessionWindow(scope,"protection_day",at(9,30,day=day),cap or at(16,0,day=day))


class ProtectionDayWindow(unittest.TestCase):
    def test_regular_and_early_close_only_protection(self):
        for day in (date(2026,12,28),date(2026,7,1),date(2026,12,24)):
            scope=Scope("US","fixture",day,"epoch")
            w=protection_window(scope)
            for h,m in ((9,30),(12,20),(12,40),(12,59)):
                self.assertTrue(w.allows(scope,Lane.PB1_PROTECTION,at(h,m,day=day)))
                self.assertTrue(w.allows(scope,Lane.INFINITE_PROTECTION,at(h,m,day=day)))
                self.assertFalse(w.allows(scope,Lane.ENTRY,at(h,m,day=day)))
            self.assertFalse(w.allows(scope,Lane.PB1_PROTECTION,at(9,29,59,day=day)))
            early=day==date(2026,12,24)
            self.assertEqual(not early,w.allows(scope,Lane.PB1_PROTECTION,at(13,0,day=day)))
            self.assertFalse(w.allows(scope,Lane.PB1_PROTECTION,w.market_close-timedelta(seconds=15)))
            self.assertFalse(w.allows(scope,Lane.PB1_PROTECTION,w.market_close))
            self.assertFalse(w.allows(Scope("US","other",day,"epoch"),Lane.PB1_PROTECTION,at(12,40,day=day)))
            self.assertFalse(protection_window(scope,cap=at(12,45,day=day)).allows(scope,Lane.PB1_PROTECTION,at(12,46,day=day)))
            with patch.object(market_calendar,"us_calendar_load_error",return_value=None):
                with self.assertRaises(ValueError):
                    USSessionWindow(scope,"protection_day",at(12,20,day=day),at(16,0,day=day))
        with self.assertRaises(ValueError):protection_window(Scope("US","fixture",date(2026,12,25),"epoch"))


class ProtectionDayRuntime(unittest.TestCase):
    setUp=us.MandatoryProtectionRuntime.setUp
    tearDown=us.MandatoryProtectionRuntime.tearDown
    start=us.MandatoryProtectionRuntime.start
    reopen=us.MandatoryProtectionRuntime.reopen
    put_hard=us.MandatoryProtectionRuntime.put_hard
    count=us.MandatoryProtectionRuntime.count

    def protection(self):
        return IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,
            window=protection_window(self.us),workset=self.work,clock=lambda:self.now,writer_term=1)

    def test_pb1_and_tqqq_protection_survive_am_pm_gap_and_restart(self):
        day=date(2026,12,28);self.start(day)
        # Reproduce AM owner ending at 12:20 while PM begins at 13:00.
        self.now=at(12,40,day=day)
        am=plan(self.us,cap=at(12,20,day=day))
        pm=plan(self.us,"afternoon",cutoff=at(15,40,day=day))
        self.assertFalse(am.allows(self.us,Lane.PB1_PROTECTION,self.now))
        self.assertFalse(pm.allows(self.us,Lane.PB1_PROTECTION,self.now))
        self.runtime=self.protection()
        self.assertEqual("SESSION_FENCED",self.runtime.claim_next(Lane.ENTRY,term=1).status)
        from trader.compact_core_v4.completed_bars import CompletedBar,IncrementalBarWindow
        b_event=DecisionEvent(self.us,"B",EventKind.MINUTE_COMPLETED,"bars","g",1,self.now,self.now)
        b=CompletedBar(b_event,self.now-timedelta(minutes=1),Decimal(100),Decimal(101),Decimal(99),Decimal(100),10)
        w=IncrementalBarWindow(self.us,"B","bars","g",session_open=b.start);w.add(b)
        self.assertEqual((),self.runtime.offer_bars(((b,w.snapshot()),)))
        from dataclasses import replace
        from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
        sample=replace(self.us,trading_date=date(2026,12,24))
        item,args=us.hard_fixture(sample,93,symbol="A")
        event=replace(item.event,scope=self.us,source_at=self.now,observed_at=self.now)
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(replace(item.quote,event=event)))
        claim=self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).claim
        args.pop("now")
        args["evidence"]=args["evidence"]|{"scope":self.us}
        args["holdings"]=verify_holdings(scope=self.us,broker_rows=(BrokerHolding(self.us,"A",10,10),),
            ledger_rows=(OwnershipWitness(self.us,"A","US_STANDARD","cycle",10),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        hard=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"US_STANDARD","cycle","SELL:HARD_STOP_FULL_EXIT",day)
        r=dict(identity=hard,attempt_id="hard",client_order_key="hard-key",writer_term=1,
               custody_snapshot_id="snap",verified_fresh_custody=True)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.runtime.reserve_hard_stop(claim,**args,**r).status)
        fake=FakeTransport("lost_ack")
        p=self.runtime.arm_sell(identity=r["identity"],symbol="A",attempt_id="hard",writer_term=1,
                                custody_snapshot_id="snap",verified_fresh_quote=True)
        self.assertIsNotNone(p)
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.now=at(13,1,day=day)
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g)
        self.runtime=self.protection()
        event=DecisionEvent(self.us,"TQQQ",EventKind.QUOTE,"ws","g",1,self.now,self.now)
        q=QuoteSnapshot(event,Decimal("53.245"),Decimal("53.24"),Decimal("53.25"))
        self.assertEqual(("QUEUED",),self.runtime.offer_quote(q))
        tq=self.runtime.claim_next(Lane.INFINITE_PROTECTION,term=1).claim
        native=dict(config=InfiniteConfig(),state=InfiniteState(cycle_id="tqqq-life",status=Status.ACTIVE,anchor_price=59.355,
            core_filled_notional=1470.045,cycle_age_trading_days=29,metadata={"units_used":6,"strategy_owner":"TQQQ_INFINITE","sleeve_id":"TQQQ_INFINITE"}),
            position=PositionSnapshot(qty=29,orderable_qty=29,average_price=50.691,price=53.245),authoritative_position=True,
            pending_buy=False,pending_sell=False,daily_filled_buy_notional=0.0,overlay={"market_state":"RISK_OFF","tqqq_context_quality":"ok"},
            trading_sessions=frozenset({day}),entry_allowed=False,buy_multiplier=1.0,
            regime_reserve_permission=False,effective_regime_name="RISK_OFF",native_price_field="last")
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"TQQQ_INFINITE","tqqq-life","TAKE_PROFIT_TQQQ_INFINITE",day)
        got=self.runtime.reserve_tqqq_tp(tq,native=native,verified_quote_owner=True,max_quote_age=timedelta(seconds=5),
            identity=ident,attempt_id="tq",client_order_key="tq-key",writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",got.status)
        p2=self.runtime.arm_sell(identity=ident,symbol="TQQQ",attempt_id="tq",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
        self.assertIsNotNone(p2)
        self.assertEqual("FAKE_ACK_LOST",self.runtime.dispatch_sell_fake(p2,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.runtime.dispatch_sell_fake(p2,fake,verified_fresh_quote=True))
        self.assertEqual(["hard","tq"],fake.requests)
        self.assertEqual(0,self.count(self.buy.reserved))
        for a,sym,qty,price in ((r["identity"],"A",10,"93"),(ident,"TQQQ",20,"53.24")):
            aid,client=("hard","hard-key") if sym=="A" else ("tq","tq-key")
            self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,a,sym,aid,client,sym+"-broker","SELL"))
            digest=self.runtime.receipts.receive(identity=a,symbol=sym,attempt_id=aid,
                observation=us.receipt(a,client,sym+"-broker","SELL",qty,qty,price),authoritative_fill=True)
            self.assertEqual("APPLIED",self.runtime.receipts.drain(digest))
            self.assertEqual("APPLIED",self.runtime.receipts.drain(digest))
        with self.engine.connect() as c:
            rows=c.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.holding).where(
                self.g.custody.c.market=="US",self.g.custody.c.symbol.in_(("A","TQQQ")))).all()
            self.assertEqual({"A":0,"TQQQ":9},dict(rows))
        self.now=at(16,0,day=day)
        self.assertEqual("SESSION_FENCED",self.runtime.claim_next(Lane.PB1_PROTECTION,term=1).status)
        self.assertEqual("SESSION_FENCED",self.runtime.claim_next(Lane.INFINITE_PROTECTION,term=1).status)
