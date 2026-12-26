from copy import deepcopy
from dataclasses import replace
from datetime import date,datetime,timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
import unittest
from unittest.mock import patch
from trader.us.infinite.config import InfiniteConfig
from trader.us.infinite.models import InfiniteState,PositionSnapshot,Status,Action
from trader.us.infinite.risk_adapter import effective_regime
from trader.us.infinite.strategy import evaluate
from trader.compact_core_v4.decision_events import Scope,DecisionEvent,DecisionWorkset,EventKind
from trader.compact_core_v4.decision_inputs import bind_quote
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.holding_ownership import verify_holdings,BrokerHolding,OwnershipWitness
from trader.compact_core_v4.tqqq_native_buy import TQQQBuyWitness,TQQQCompletedCycleWitness,witness_digest,propose_tqqq_native_buy


class NativeTQQQBuy(unittest.TestCase):
    def setUp(self):
        # Built-in 2026 exchange calendar is a fixture; production still
        # fails closed if the configured YAML calendar cannot load.
        calendar=patch('trader.compact_core_v4.tqqq_native_buy.us_calendar_load_error',return_value=None)
        calendar.start();self.addCleanup(calendar.stop)
        self.day=date(2026,12,23);self.scope=Scope("US","isolated",self.day,"epoch")
        self.now=datetime(2026,12,23,10,15,1,tzinfo=ZoneInfo("America/New_York"))
        self.newid="11111111-1111-4111-8111-111111111111"
        self.overlay=dict(market_state="NORMAL",market_regime="NORMAL",entry_can_proceed=True,exit_can_proceed=True,
            allow_new_buy=True,allow_add_to_existing=True,opening_buy_blocked=False,tqqq_context_quality="ok",
            qqq_completed_close=450,qqq_ma50=440,qqq_ma200=420,qqq_ma200_slope=.01,qqq_20d_return=.02,
            qqq_drawdown_252=-.05,qqq_realized_vol_20d=.2,qqq_trend_efficiency_20d=.6)

    def context(self,*,held=False,state=None,overlay=None,price="53",cash="1000",daily="0",pending=False,config=None):
        p=PositionSnapshot(29 if held else 0,29 if held else 0,54.0 if held else 0.0,float(price),"NASDAQ")
        st=state or (InfiniteState(cycle_id="native-cycle",cycle_start_date=date(2026,12,1),
            status=Status.ACTIVE,core_filled_notional=1566.0,last_buy_date=date(2026,12,18),anchor_price=54,
            metadata={"last_buy_fill_price":54,"long_trend":"BULL"}) if held else InfiniteState())
        w=TQQQBuyWitness(self.scope,config or InfiniteConfig(),st,p,deepcopy(self.overlay if overlay is None else overlay),
            pending,False,Decimal(daily),Decimal("0"),Decimal(cash),"cash","custody",self.now,"",True)
        w=replace(w,native_source_digest=witness_digest(w))
        ev=DecisionEvent(self.scope,"TQQQ",EventKind.QUOTE,"US_WS_COLLECTOR","fixture",1,self.now-timedelta(seconds=1),self.now)
        q=QuoteSnapshot(ev,Decimal(price),Decimal(price)-Decimal(".01"),Decimal(price)+Decimal(".01"))
        item=bind_quote(q,DecisionWorkset(self.scope,frozenset(),frozenset({"TQQQ"}) if held else frozenset(),frozenset(),
            infinite_entry_candidates=frozenset() if held else frozenset({"TQQQ"})))[0]
        h=verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,"TQQQ",29,29),) if held else (),
            ledger_rows=(OwnershipWitness(self.scope,"TQQQ","TQQQ_INFINITE",st.cycle_id,29),) if held else (),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        return item,w,h

    def propose(self,item,w,h,**changes):
        return propose_tqqq_native_buy(item,scope=self.scope,now=self.now,witness=w,holdings=h,
            **(dict(fee_buffer=Decimal(".10"),max_quote_age=timedelta(seconds=5),max_cash_age=timedelta(seconds=20),
                native_price_field="last",verified_quote_owner=True,new_cycle_id=self.newid if not w.state.cycle_id else None)|changes))

    def native(self,w):
        o=deepcopy(w.overlay);regime,mult,reserve,entry,_=effective_regime(o)
        return evaluate(config=w.config,state=w.state,position=w.position,trading_date=self.day,pending_buy=w.pending_buy,
            pending_sell=w.pending_sell,daily_filled_buy_notional=float(w.daily_filled),overlay=o,entry_allowed=entry,
            buy_multiplier=mult,regime_reserve_permission=reserve,effective_regime_name=regime)

    def test_routine_and_first_and_fast_dip_native_exact(self):
        for held,o,reason,qty in ((False,self.overlay,"first_buy",3),(True,self.overlay,"average_buy",3),
            (True,self.overlay|dict(market_state="RISK_OFF",market_regime="DEFENSIVE"),"FAST_DIP_ADD_BUY",4)):
            with self.subTest(reason=reason):
                item,w,h=self.context(held=held,overlay=o)
                d=self.native(w);self.assertEqual((Action.BUY,reason,qty),(d.action,d.reason,d.qty))
                result=self.propose(item,w,h)
                self.assertEqual("TQQQ_NATIVE_BUY_PROPOSED_NOT_AUTHORIZED",result.status)
                p=result.proof
                self.assertEqual((qty,53_000_000,reason),(p.qty,p.price_micros,p.reason))
                self.assertEqual(("TQQQ_INFINITE_BUY",self.day.isoformat()),(p.identity.action,p.identity.action_instance))
                self.assertEqual(w.state.cycle_id if held else self.newid,p.identity.lifecycle_id)
                self.assertEqual(p.payload(),p.payload())

    def test_defensive_micro_and_conflict_first_buy_exact_native_cap(self):
        for o,st,reason in ((self.overlay|dict(market_state="DEFENSE_CAUTION",market_regime="DEFENSIVE"),InfiniteState(),"DEFENSIVE_MICRO_FIRST_BUY"),
          (self.overlay|dict(market_state="STRONG_RISK_ON",market_regime="DEFENSIVE"),
           InfiniteState(metadata={"conflict_first_buy_confirmed_dates":["2026-12-22","2026-12-23"]}),"CONFLICT_STRONG_RISK_ON_FIRST_BUY")):
            with self.subTest(reason=reason):
                item,w,h=self.context(overlay=o,state=st)
                d=self.native(w);self.assertEqual((Action.BUY,reason,2),(d.action,d.reason,d.qty))
                result=self.propose(item,w,h);p=result.proof
                self.assertEqual((reason,2),(p.reason,p.qty))
                self.assertLessEqual(p.qty*p.price_micros,125_000_000)
                self.assertEqual(Status.READY,p.cycle_after.status)
                self.assertEqual(self.newid,p.cycle_after.cycle_id)
                self.assertTrue(p.cycle_after.metadata.get("defensive_micro_first_buy_reserved_cycle") or p.cycle_after.metadata.get("conflict_first_buy_reserved_cycle"))

    def test_no_policy_override_for_pending_order_stale_cash_or_opening(self):
        item,w,h=self.context(held=True,pending=True)
        self.assertEqual("TQQQ_NATIVE_BLOCK",self.propose(item,w,h).status)
        item,w,h=self.context(cash="10")
        self.assertEqual("TQQQ_NATIVE_CAPITAL_OR_CASH_BLOCK",self.propose(item,w,h).status)
        item,w,h=self.context(overlay=self.overlay|dict(opening_buy_blocked=True))
        self.assertEqual("OPENING_OR_CLOSE_BUY_FENCED",self.propose(item,w,h).status)
        item,w,h=self.context(overlay=self.overlay|dict(entry_can_proceed=False))
        self.assertEqual("SESSION_SAFE_DEGRADED",self.propose(item,w,h).status)
        item,w,h=self.context()
        self.assertEqual("TQQQ_NATIVE_QUOTE_OR_CASH_STALE",self.propose(item,w,h,max_quote_age=timedelta(microseconds=1)).status)
        self.assertEqual("TQQQ_NATIVE_BUY_EVIDENCE_UNPROVEN",self.propose(item,replace(w,orderable_cash=Decimal("9999")),h).status)

    def test_missing_native_calendar_fails_closed(self):
        item,w,h=self.context()
        with patch("trader.compact_core_v4.tqqq_native_buy.us_calendar_load_error",return_value="FIXTURE_CONFIG_MISSING"):
            self.assertEqual("TQQQ_NATIVE_CALENDAR_UNPROVEN",self.propose(item,w,h).status)

    def test_risk_off_new_cycle_and_complete_are_not_silently_reopened(self):
        item,w,h=self.context(overlay=self.overlay|dict(market_state="DEFENSE_RISK_OFF",market_regime="DEFENSIVE"))
        self.assertEqual("TQQQ_NATIVE_BLOCK",self.propose(item,w,h).status)
        st=InfiniteState(cycle_id="old",cycle_start_date=date(2026,12,1),cycle_complete_date=date(2026,12,22),
                         status=Status.COMPLETE,core_filled_notional=1000)
        item,w,h=self.context(state=st)
        result=self.propose(item,w,h)
        self.assertIsNone(result.proof)
        self.assertIn(result.status,("TQQQ_COMPLETED_CYCLE_PROOF_REQUIRED","TQQQ_NATIVE_WAIT","TQQQ_NATIVE_BLOCK"))


    def test_later_completed_cycle_reuses_native_decision_and_resets_cost(self):
        exit_day=date(2026,12,22)
        st=InfiniteState(cycle_id="old",cycle_start_date=date(2026,12,1),cycle_complete_date=exit_day,
            last_exit_date=exit_day,status=Status.COMPLETE,core_filled_notional=1000,anchor_price=54,
            last_buy_date=date(2026,12,18),metadata={"profit_stage":"CAPITAL_RECOVERY_FILLED"})
        item,w,h=self.context(state=st);d=self.native(w)
        self.assertEqual(Action.BUY,d.action)
        close=TQQQCompletedCycleWitness(self.scope,"old",exit_day,"a"*64)
        p=self.propose(item,w,h,new_cycle_id=self.newid,completed_cycle=close).proof
        self.assertIsNotNone(p)
        self.assertEqual((d.qty,d.reason),(p.qty,p.reason))
        self.assertEqual((self.newid,Status.READY,0,0),(p.identity.lifecycle_id,p.cycle_after.status,p.core_before_micros,p.reserve_before_micros))
        self.assertEqual(0,p.cycle_after.total_filled_notional)
        self.assertIsNone(p.cycle_after.anchor_price)
        self.assertEqual(close,p.completed_cycle)
        for bad in (replace(close,cycle="foreign"),replace(close,exit_day=self.day),replace(close,close_digest="bad")):
            self.assertIsNone(self.propose(item,w,h,new_cycle_id=self.newid,completed_cycle=bad).proof)
        same=replace(st,last_exit_date=self.day,cycle_complete_date=self.day)
        item,w,h=self.context(state=same)
        self.assertEqual("TQQQ_NATIVE_BLOCK",self.propose(item,w,h,new_cycle_id=self.newid,
            completed_cycle=replace(close,exit_day=self.day)).status)


    def test_defensive_micro_all_in_original_router_cap(self):
        item,w,h=self.context(overlay=self.overlay|dict(market_state="DEFENSE_CAUTION",market_regime="DEFENSIVE"))
        d=self.native(w);self.assertEqual(("DEFENSIVE_MICRO_FIRST_BUY",2),(d.reason,d.qty))
        self.assertIsNotNone(self.propose(item,w,h).proof)
        self.assertEqual("TQQQ_DEFENSIVE_MICRO_BUDGET_EXCEEDED",self.propose(item,w,h,fee_buffer=Decimal("20")).status)
        # Native strategy still proposes 106 USD, but the configured broker
        # reserve factor makes the all-in gross 127.20 USD, above the cap.
        w2=replace(w,broker_cash_buffer=Decimal("1.20"))
        self.assertEqual("TQQQ_NATIVE_BUY_EVIDENCE_UNPROVEN",self.propose(item,w2,h).status)
        w2=replace(w2,native_source_digest=witness_digest(w2))
        self.assertEqual("TQQQ_DEFENSIVE_MICRO_BUDGET_EXCEEDED",self.propose(item,w2,h).status)
        from trader.compact_core_v4.tqqq_native_buy import defensive_micro_budget_valid
        proof=self.propose(item,w,h).proof.payload()["data"]
        self.assertTrue(defensive_micro_budget_valid(proof))
        for invalid in (dict(broker_cash_buffer="NaN"),dict(broker_cash_buffer=".99"),dict(fee_micros=20_000_000)):
            self.assertFalse(defensive_micro_budget_valid(proof|invalid))
