"""Protection-only native TQQQ quote must not strand the durable lane."""
from datetime import date,timedelta
from decimal import Decimal
from unittest.mock import patch
from dataclasses import replace
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.holding_ownership import verify_holdings,BrokerHolding,OwnershipWitness
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.us_session_runtime import IsolatedUSSessionRuntime
from trader.compact_core_v4.us_session_gate import USSessionWindow
from trader.us.infinite.config import InfiniteConfig
from trader.us.infinite.models import InfiniteState,PositionSnapshot,Status
from trader.us import market_calendar
import test_tqqq_native_exit_runtime as original
import test_us_session_runtime as us
import test_native_quote_runtime_bridge as source
import test_isolated_ws_supervisor as wire

class TQQQProtectionHold(source.BridgeFixture,unittest.TestCase):
    setUp=original.NativeTQQQExit.setUp
    tearDown=original.NativeTQQQExit.tearDown
    count=original.NativeTQQQExit.count
    start=original.NativeTQQQExit.start
    dispatch=original.NativeTQQQExit.dispatch
    fill=original.NativeTQQQExit.fill

    def reopen(self,owner="am"):
        day=self.us.trading_date
        with patch.object(market_calendar,"us_calendar_load_error",return_value=None):
            protection=USSessionWindow(self.us,"protection_day",us.at(9,30,day=day),us.at(16,0,day=day))
        entry=us.plan(self.us,owner,cap=us.at(12,20,day=day),cutoff=us.at(12,19,day=day))
        return IsolatedUSSessionRuntime(gateway=self.g,cash_gate=self.buy,window=entry,
             protection_window=protection,workset=self.work,clock=lambda:self.now,writer_term=1)

    def init(self,gap=True):
        self.start(day=date(2026,12,23))
        self.now=us.at(12,40,1,day=self.us.trading_date) if gap else us.at(10,15,1,day=self.us.trading_date)
        self.wire_start(self.runtime,[NativeSubscription("TQQQ","NASDAQ")])
        self.state=InfiniteState(cycle_id="tqqq-life",status=Status.ACTIVE,anchor_price=59.355,
            core_filled_notional=1470.045,cycle_age_trading_days=29,metadata={"units_used":6,
            "strategy_owner":"TQQQ_INFINITE","sleeve_id":"TQQQ_INFINITE"})

    def quote(self,price,claim_it=True):
        p=Decimal(price)
        # Native US source time and Korean receipt time match the fixture clock.
        local=self.now-timedelta(seconds=1)
        from zoneinfo import ZoneInfo
        frame=wire.trade(("HDFSCNT0","DNASTQQQ")).replace("101500",local.strftime("%H%M%S")).replace(
            "231500",local.astimezone(ZoneInfo("Asia/Seoul")).strftime("%H%M%S")).replace(
            "203.5",str(p)).replace("203.4",str(p-Decimal(".005"))).replace("203.6",str(p+Decimal(".005")))
        self.assertEqual(1,self.receive(frame).queued)
        self.assertEqual("QUEUED",self.bridge.dispatch_one("TQQQ"))
        if claim_it:
            c=self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1)
            self.assertEqual("CLAIMED",c.status)
            return c.claim

    def reserve(self,claim,price,attempt="hold",qty=29,snapshot="snap",**changes):
        native=dict(config=InfiniteConfig(),state=self.state,position=PositionSnapshot(qty,qty,50.691,float(price)),
            authoritative_position=True,pending_buy=False,pending_sell=False,daily_filled_buy_notional=0.0,
            overlay={"market_state":"RISK_OFF","tqqq_context_quality":"ok"},trading_sessions=frozenset({self.us.trading_date}),
            entry_allowed=False,buy_multiplier=1.,regime_reserve_permission=False,effective_regime_name="RISK_OFF",native_price_field="last")
        native.update(changes)
        holdings=verify_holdings(scope=self.us,broker_rows=(BrokerHolding(self.us,"TQQQ",qty,qty),),
            ledger_rows=(OwnershipWitness(self.us,"TQQQ","TQQQ_INFINITE","tqqq-life",qty),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        return self.runtime.reserve_tqqq_native_tp(claim,native=native,holdings=holdings,verified_quote_owner=True,max_quote_age=timedelta(seconds=5),
            attempt_id=attempt,writer_term=1,custody_snapshot_id=snapshot,verified_fresh_custody=True)

    def event(self,claim):
        e=self.runtime._inbox.events
        with self.engine.connect() as c:return c.execute(sa.select(e).where(e.c.identity==claim.identity)).mappings().one()

    def test_gap_hold_releases_exact_claim_next_quote_sells_once(self):
        self.init();held=self.quote("50.70")
        self.assertEqual("TQQQ_NATIVE_PROTECTION_HOLD_RECORDED",self.reserve(held,"50.70").status)
        self.assertEqual("NO_ORDER",self.event(held)["state"])
        self.assertEqual(0,self.count(self.g.reservations))
        self.assertNotEqual("TQQQ_NATIVE_PROTECTION_HOLD_RECORDED",self.reserve(held,"50.70").status)
        # Restart leaves the exact NO_ORDER row terminal and does not
        # invent an order or replay the retired claim.
        self.assertTrue(self.s.stop())
        self.runtime=self.reopen()
        self.now+=timedelta(seconds=1)
        self.wire_start(self.runtime,[NativeSubscription("TQQQ","NASDAQ")],term=2)
        self.assertEqual("NO_ORDER",self.event(held)["state"])
        nxt=self.quote("53.245")
        out=self.reserve(nxt,"53.245",attempt="sell")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",20),(out.status,out.qty))
        self.dispatch(out)
        self.assertEqual(1,self.count(self.g.reservations))

    def test_normal_tqqq_buy_window_never_consumes_non_sell_quote(self):
        self.init(gap=False);held=self.quote("50.70")
        self.assertEqual("TQQQ_PROTECTION_NOT_TRIGGERED",self.reserve(held,"50.70").status)
        self.assertEqual("CLAIMED",self.event(held)["state"])
        self.assertEqual(0,self.count(self.g.reservations))

    def test_pending_order_or_stale_custody_never_retired(self):
        self.init();held=self.quote("50.70")
        self.assertEqual("TQQQ_PROTECTION_NOT_TRIGGERED",self.reserve(held,"50.70",pending_buy=True).status)
        self.assertEqual("CLAIMED",self.event(held)["state"])
        with self.engine.begin() as c:
            c.execute(self.g.custody.update().where(self.g.custody.c.symbol=="TQQQ").values(snapshot_id="different"))
        self.assertNotEqual("TQQQ_NATIVE_PROTECTION_HOLD_RECORDED",self.reserve(held,"50.70").status)
        self.assertEqual("CLAIMED",self.event(held)["state"])
        self.assertEqual(0,self.count(self.g.reservations))

    def test_wrong_token_cannot_retire_and_expired_generation_stays_claimed(self):
        self.init();held=self.quote("50.70")
        self.assertNotEqual("TQQQ_NATIVE_PROTECTION_HOLD_RECORDED",
            self.reserve(replace(held, token="wrong"),"50.70").status)
        self.assertEqual("CLAIMED",self.event(held)["state"])
        self.assertTrue(self.s.stop())
        self.assertNotEqual("TQQQ_NATIVE_PROTECTION_HOLD_RECORDED",self.reserve(held,"50.70").status)
        self.assertEqual("CLAIMED",self.event(held)["state"])

    def test_wrong_writer_and_actual_pending_reservation_stay_claimed(self):
        self.init();held=self.quote("50.70")
        with self.engine.begin() as db:
            db.execute(self.g.writer.update().where(self.g.writer.c.market=="US").values(term=2))
        self.assertNotEqual("TQQQ_NATIVE_PROTECTION_HOLD_RECORDED",self.reserve(held,"50.70").status)
        self.assertEqual("CLAIMED",self.event(held)["state"])
        with self.engine.begin() as db:
            db.execute(self.g.writer.update().where(self.g.writer.c.market=="US").values(term=1))
            # Actual durable unsettled reservation must trump contradictory
            # caller pending flags, even with a matching broker snapshot.
            db.execute(self.buy.reserved.insert().values(attempt_id="existing",market="US",account=self.account,
                symbol="TQQQ",epoch=self.us.epoch,action_key="x"*64,client_key="existing",writer_term=1,
                qty=1,price_micros=50_000_000,fee_micros=1,reserved_micros=50_000_001,currency="USD",terminal=False))
        self.assertNotEqual("TQQQ_NATIVE_PROTECTION_HOLD_RECORDED",self.reserve(held,"50.70").status)
        self.assertEqual("CLAIMED",self.event(held)["state"])
        self.assertEqual(1,self.count(self.buy.reserved))
        self.assertEqual(0,self.count(self.g.reservations))

    def _first_tp_filled(self):
        self.init()
        first=self.reserve(self.quote("53.245"),"53.245",attempt="tp1")
        self.assertEqual(20,first.qty);self.dispatch(first)
        client="TQQQ_INF_V3:tqqq-life:2026-12-23:TP1_DEFENSE";broker="000555"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",us.ack(self.runtime,first.identity,"TQQQ","tp1",client,broker,"SELL"))
        self.fill(first,client,broker,20,"53.24")
        with self.engine.connect() as db:
            row=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="TQQQ")).mappings().one()
        self.assertEqual(9,row["holding"])
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.runtime.refresh_custody(symbol="TQQQ",
            expected_revision=row["revision"],previous_snapshot_id="snap",new_snapshot_id="snap2",broker_holding=9,broker_orderable=9,verified_fresh_custody=True))
        self.now+=timedelta(seconds=1)
        return self.quote("52.89")

    def test_verified_first_tp_does_not_clear_original_pending_marker(self):
        held=self._first_tp_filled()
        self.state=replace(self.state,metadata={**self.state.metadata,"profit_stage":"TP1_DEFENSE_FILLED","pending_profit_stage":"TP2_SUBMITTED"})
        self.assertNotEqual("TQQQ_NATIVE_PROTECTION_HOLD_RECORDED",self.reserve(held,"52.89",qty=9,snapshot="snap2").status)
        self.assertEqual("CLAIMED",self.event(held)["state"])

    def test_orphan_active_tqqq_claim_is_not_proof_of_no_pending_order(self):
        self.init();held=self.quote("50.70")
        from trader.execution_state import SemanticActionIdentity
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"TQQQ_INFINITE",
            "tqqq-life","BUY:TQQQ_UNIT",self.us.trading_date)
        self.assertTrue(self.g.claims.acquire(ident,attempt_id="orphan",requested_qty=1,
            client_order_key="orphan",fresh_validation=True).acquired)
        self.assertEqual(0,self.count(self.buy.reserved))
        self.assertNotEqual("TQQQ_NATIVE_PROTECTION_HOLD_RECORDED",self.reserve(held,"50.70").status)
        self.assertEqual("CLAIMED",self.event(held)["state"])

    def test_verified_first_tp_no_pending_still_retires_hold(self):
        held=self._first_tp_filled()
        self.state=replace(self.state,metadata={**self.state.metadata,"profit_stage":"TP1_DEFENSE_FILLED"})
        self.assertEqual("TQQQ_NATIVE_PROTECTION_HOLD_RECORDED",self.reserve(held,"52.89",qty=9,snapshot="snap2").status)
        self.assertEqual("NO_ORDER",self.event(held)["state"])

if __name__=="__main__":unittest.main()
