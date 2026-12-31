"""Native active-window BUY and SELL must both prove exact no-action."""
from datetime import date,timedelta
from dataclasses import replace
from decimal import Decimal
from unittest.mock import patch
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.tqqq_native_buy import TQQQBuyWitness,witness_digest,propose_tqqq_native_buy
from trader.compact_core_v4.holding_ownership import verify_holdings,BrokerHolding,OwnershipWitness
from trader.compact_core_v4.decision_events import Lane
from trader.us.infinite.models import PositionSnapshot
from trader.us.infinite.config import InfiniteConfig
from trader.us.infinite.risk_adapter import effective_regime
from trader.execution_state import SemanticActionIdentity
import test_tqqq_protection_hold_runtime as fixture
import test_native_quote_runtime_bridge as source
from trader.compact_core_v4.native_ws_ingress import NativeSubscription

class JointHold(source.BridgeFixture,unittest.TestCase):
    setUp=fixture.TQQQProtectionHold.setUp
    tearDown=fixture.TQQQProtectionHold.tearDown
    start=fixture.TQQQProtectionHold.start
    reopen=fixture.TQQQProtectionHold.reopen
    init=fixture.TQQQProtectionHold.init
    quote=fixture.TQQQProtectionHold.quote
    event=fixture.TQQQProtectionHold.event
    count=fixture.TQQQProtectionHold.count
    dispatch=fixture.TQQQProtectionHold.dispatch

    def prepare(self,price="50.70"):
        self.init(gap=False)
        p=patch("trader.compact_core_v4.tqqq_native_buy.us_calendar_load_error",return_value=None);p.start();self.addCleanup(p.stop)
        self.state=replace(self.state,last_buy_date=date(2026,12,18),metadata={**self.state.metadata,
            "last_buy_fill_price":50.691,"long_trend":"BULL"})
        self.overlay=dict(market_state="NORMAL",market_regime="NORMAL",entry_can_proceed=True,exit_can_proceed=True,
            allow_new_buy=True,allow_add_to_existing=True,opening_buy_blocked=False,tqqq_context_quality="ok",
            qqq_completed_close=450,qqq_ma50=440,qqq_ma200=420,qqq_ma200_slope=.01,qqq_20d_return=.02,
            qqq_drawdown_252=-.05,qqq_realized_vol_20d=.2,qqq_trend_efficiency_20d=.6)
        self.h=verify_holdings(scope=self.us,broker_rows=(BrokerHolding(self.us,"TQQQ",29,29),),
            ledger_rows=(OwnershipWitness(self.us,"TQQQ","TQQQ_INFINITE","tqqq-life",29),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        return self.quote(price)

    def witness(self,price,**changes):
        w=TQQQBuyWitness(self.us,InfiniteConfig(),self.state,PositionSnapshot(29,29,50.691,float(price)),
           self.overlay,False,False,Decimal(0),Decimal(0),Decimal(100),"cash","snap",self.now,"",True)
        w=replace(w,**changes)
        return replace(w,native_source_digest=witness_digest(w))

    def native(self,price):
        regime,mult,reserve,entry,_=effective_regime(dict(self.overlay))
        return dict(config=InfiniteConfig(),state=self.state,position=PositionSnapshot(29,29,50.691,float(price)),
            authoritative_position=True,pending_buy=False,pending_sell=False,daily_filled_buy_notional=0.,
            overlay=self.overlay,trading_sessions=None,entry_allowed=entry,buy_multiplier=mult,
            regime_reserve_permission=reserve,effective_regime_name=regime,native_price_field="last")

    def joint(self,c,price,w=None,attempt="hold",native=None):
        return self.runtime.reserve_tqqq_native_tp(c,native=native or self.native(price),holdings=self.h,
            verified_quote_owner=True,max_quote_age=timedelta(seconds=5),attempt_id=attempt,writer_term=1,
            custody_snapshot_id="snap",verified_fresh_custody=True,buy_witness=w,max_cash_age=timedelta(seconds=20))

    def test_joint_wait_releases_claim_and_later_native_tp14_once_after_restart(self):
        c=self.prepare();w=self.witness("50.70")
        self.assertEqual("TQQQ_PROTECTION_NOT_TRIGGERED",self.joint(c,"50.70").status)
        self.assertEqual("CLAIMED",self.event(c)["state"])
        self.assertEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.joint(c,"50.70",w).status)
        self.assertEqual("NO_ORDER",self.event(c)["state"])
        self.assertEqual("US_TQQQ_NATIVE_PRICE_WAIT_BOTH",self.event(c)["no_order_reason"])
        self.assertEqual((0,0),(self.count(self.g.reservations),self.count(self.buy.reserved)))
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.joint(c,"50.70",w).status)
        self.assertTrue(self.s.stop());self.runtime=self.reopen()
        self.now+=timedelta(seconds=1);self.wire_start(self.runtime,[NativeSubscription("TQQQ","NASDAQ")],term=2)
        nxt=self.quote("54.25");out=self.joint(nxt,"54.25",self.witness("54.25"),attempt="tp1")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",14),(out.status,out.qty))
        self.dispatch(out)
        self.assertEqual(1,self.count(self.g.reservations));self.assertEqual(0,self.count(self.buy.reserved))

    def test_wrong_witness_scope_state_digest_cash_time_and_token_fail_closed(self):
        c=self.prepare();w=self.witness("50.70")
        for bad in (replace(w,native_source_digest="0"*64),
            self.witness("50.70",state=replace(self.state,cycle_age_trading_days=28)),
            self.witness("50.70",custody_snapshot_id="different"),
            self.witness("50.70",observed_at=self.now-timedelta(seconds=21)),
            self.witness("50.70",daily_filled=Decimal(1)),
            self.witness("50.70",pending_sell=True),
            self.witness("50.70",orderable_cash=Decimal(99))):
            self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.joint(c,"50.70",bad).status)
            self.assertEqual("CLAIMED",self.event(c)["state"])
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.joint(replace(c,token="wrong"),"50.70",w).status)
        self.assertEqual("CLAIMED",self.event(c)["state"])
        self.assertEqual((0,0),(self.count(self.g.reservations),self.count(self.buy.reserved)))

    def test_actual_buy_signal_never_consumed_as_no_order(self):
        c=self.prepare(price="50.00");w=self.witness("50.00")
        proposal=propose_tqqq_native_buy(c.item,scope=self.us,now=self.now,holdings=self.h,witness=w,
            fee_buffer=Decimal(0),max_quote_age=timedelta(seconds=5),max_cash_age=timedelta(seconds=20),
            native_price_field="last",verified_quote_owner=True)
        self.assertEqual("BUY",proposal.native_action)
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.joint(c,"50.00",w).status)
        self.assertEqual("CLAIMED",self.event(c)["state"])

    def test_actual_cash_uncertainty_or_orphan_order_fences_joint_hold(self):
        c=self.prepare();w=self.witness("50.70")
        with self.engine.begin() as db:db.execute(self.buy.cash.update().where(self.buy.cash.c.market=="US").values(uncertain=True))
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.joint(c,"50.70",w).status)
        with self.engine.begin() as db:db.execute(self.buy.cash.update().where(self.buy.cash.c.market=="US").values(uncertain=False))
        ident=SemanticActionIdentity("practice",self.account,"US",self.us.epoch,"TQQQ_INFINITE","tqqq-life","BUY:TQQQ_UNIT",self.us.trading_date)
        self.assertTrue(self.g.claims.acquire(ident,attempt_id="orphan",requested_qty=1,fresh_validation=True).acquired)
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.joint(c,"50.70",w).status)
        self.assertEqual("CLAIMED",self.event(c)["state"])
        self.assertEqual(0,self.count(self.buy.reserved))

    def test_unresolved_receipt_and_materialized_state_conflict(self):
        c=self.prepare();w=self.witness("50.70")
        with self.engine.begin() as db:
            db.execute(self.g.receipts.insert().values(digest="a"*64,market="US",account=self.account,
                symbol="TQQQ",attempt_id="unresolved",body={},state="CONFLICT"))
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.joint(c,"50.70",w).status)
        self.assertEqual("CLAIMED",self.event(c)["state"])
        with self.engine.begin() as db:
            db.execute(self.g.receipts.delete().where(self.g.receipts.c.digest=="a"*64))
            db.execute(self.buy.tqqq_cycle_state.insert().values(market="US",account=self.account,
                epoch=self.us.epoch,cycle=self.state.cycle_id,attempt_id="mismatch",filled_qty=29,
                filled_cost_micros=1470045000,core_micros=1470045000,reserve_micros=0,holding=29,
                fill_complete=True,custody_proven=True,state={"cycle_age_trading_days":28},
                state_digest="a"*64,reservation_proof_digest="b"*64))
        self.assertNotEqual("TQQQ_NATIVE_JOINT_HOLD_RECORDED",self.joint(c,"50.70",w).status)
        self.assertEqual("CLAIMED",self.event(c)["state"])

if __name__=="__main__":unittest.main()
