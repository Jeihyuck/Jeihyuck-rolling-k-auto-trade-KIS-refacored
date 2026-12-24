from dataclasses import replace
from datetime import date, datetime, timezone
from decimal import Decimal
import unittest

from trader.us.infinite.config import InfiniteConfig
from trader.us.infinite.models import Action, InfiniteState, PositionSnapshot, Status
from trader.us.infinite.strategy import evaluate
from trader.compact_core_v4.decision_events import DecisionEvent, DecisionWorkset, EventKind, Scope
from trader.compact_core_v4.decision_inputs import bind_quote
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.tqqq_protection import evaluate_tqqq_protection


class NativeTQQQProtectionContract(unittest.TestCase):
    def setUp(self):
        self.day=date(2026,12,23)
        self.scope=Scope("US","fake",self.day,"epoch")
        at=datetime(2026,12,23,15,tzinfo=timezone.utc)
        e=DecisionEvent(self.scope,"TQQQ",EventKind.QUOTE,"fake-ws","g1",1,at,at)
        self.quote=QuoteSnapshot(e,Decimal("53.245"),Decimal("53.24"),Decimal("53.25"))
        self.work=DecisionWorkset(self.scope,frozenset({"TMO"}),frozenset({"TQQQ"}),frozenset())
        self.item=bind_quote(self.quote,self.work)[0]
        self.config=InfiniteConfig()
        self.state=InfiniteState(cycle_id="synthetic",status=Status.ACTIVE,anchor_price=59.355,core_filled_notional=1470.045,cycle_age_trading_days=29,
                                 metadata={"units_used":6,"strategy_owner":"TQQQ_INFINITE","sleeve_id":"TQQQ_INFINITE"})
        self.position=PositionSnapshot(qty=29,orderable_qty=29,average_price=50.691,price=53.245)
        self.overlay={"market_state":"RISK_OFF","tqqq_context_quality":"ok","qqq_completed_close":100,"qqq_ma50":99,"qqq_ma200":98,"qqq_ma200_slope":.1,"qqq_20d_return":.02,"qqq_drawdown_252":-.05,"qqq_realized_vol_20d":.2,"qqq_trend_efficiency_20d":.5}

    def args(self, **changes):
        return dict(config=self.config,state=self.state,position=self.position,pending_buy=False,pending_sell=False,daily_filled_buy_notional=0.0,overlay=self.overlay,trading_sessions=frozenset({self.day}),entry_allowed=False,buy_multiplier=1.0,regime_reserve_permission=False,effective_regime_name="RISK_OFF")|changes

    def check(self, item=None, **changes):
        args=self.args(**changes)
        a=evaluate_tqqq_protection(item or self.item,scope=self.scope,authoritative_position=True,native_price_field="last",**args)
        b=evaluate(trading_date=self.day,**args)
        self.assertEqual((b.action,b.reason,b.qty),(a.native_action,a.native_reason,a.native_qty))
        self.assertEqual(b.qty if b.action is Action.SELL else 0,a.advisory_sell_qty)
        return a

    def test_same_input_original_shaped_profit_29_to_20(self):
        a=self.check()
        self.assertEqual(Action.SELL,a.native_action)
        self.assertEqual("TAKE_PROFIT_TP1_DEFENSE",a.native_reason)
        self.assertEqual(20,a.advisory_sell_qty)

    def test_pending_and_missing_sellable_preserved(self):
        for p in (True,False):
            r=self.check(pending_sell=p,position=replace(self.position,orderable_qty=None if not p else 29))
            self.assertEqual(0,r.advisory_sell_qty)

    def test_lower_price_does_not_turn_buy_into_protection_sell(self):
        quote=replace(self.quote,last=Decimal("48"),bid=Decimal("47.99"),ask=Decimal("48.01"))
        r=self.check(bind_quote(quote,self.work)[0],position=replace(self.position,price=48),entry_allowed=True)
        self.assertEqual(0,r.advisory_sell_qty)

    def test_missing_bid_ask_reported_without_inventing(self):
        q=replace(self.quote,bid=None,ask=None)
        r=self.check(bind_quote(q,self.work)[0])
        self.assertFalse(r.two_sided_observed)
        # Advisory native decision may be SELL, never executable order authority.
        self.assertEqual(20,r.advisory_sell_qty)

    def test_unproven_context_and_mismatched_native_price_rejected(self):
        for scope,authority,price in ((replace(self.scope,account="other"),True,53.245),(self.scope,False,53.245),(self.scope,True,55.0)):
            with self.subTest(scope=scope,authority=authority,price=price),self.assertRaises(ValueError):
                evaluate_tqqq_protection(self.item,scope=scope,authoritative_position=authority,native_price_field="last",**self.args(position=replace(self.position,price=price)))

    def test_state_and_overlay_unchanged(self):
        before=dict(self.state.metadata); overlay=dict(self.overlay)
        self.check()
        self.assertEqual(before,self.state.metadata)
        self.assertEqual(overlay,self.overlay)

if __name__ == "__main__":
    unittest.main()
