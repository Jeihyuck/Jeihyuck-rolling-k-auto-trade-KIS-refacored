"""Actual native pure TP policies composed with isolated V4 components.

No real order or production database; original-shaped inputs are synthetic.
This checks existing product functions together, not a cloned policy or broker.
"""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import patch
import os
import unittest

import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract, calculate_next_tp_stage
from trader.us.infinite.config import InfiniteConfig
from trader.us.infinite.models import InfiniteState, PositionSnapshot, Status, Action
from trader.us.infinite.strategy import evaluate
from trader.compact_core_v4.decision_events import Scope, EventKind, DecisionEvent, DecisionWorkset, route_event
from trader.compact_core_v4.decision_inputs import bind_quote,bind_completed_bar
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.decision_reservation_handoff import IsolatedDecisionReservationHandoff
from trader.compact_core_v4.completed_bars import CompletedBar,IncrementalBarWindow
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.shared_quotes import QuoteSnapshot, SharedQuoteStore
from trader.compact_core_v4.tqqq_protection import evaluate_tqqq_protection
from trader.compact_core_v4.kr_tp_protection import evaluate_kr_tp_protection
from trader.compact_core_v4.preio_fence import IsolatedPreIOFence, FakeTransport
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.compact_core_v4.custody_refresh import IsolatedCustodyRefresh
from trader.compact_core_v4.close_review import inspect_close
from trader.settlement.core import SettlementObservation
from trader.settlement.schema import metadata as settlement_md, applications
import test_reservation_gateway as fixturemod


class IntegratedProtectionReplay(unittest.TestCase):
    setUp=fixturemod.ReservationGatewayContract.setUp
    identity=fixturemod.ReservationGatewayContract.identity
    reserve=fixturemod.ReservationGatewayContract.reserve
    count=fixturemod.ReservationGatewayContract.count
    def tearDown(self):
        settlement_md.drop_all(self.engine)
        if hasattr(self,"inbox"):self.inbox.metadata.drop_all(self.engine)
        fixturemod.ReservationGatewayContract.tearDown(self)

    def seed(self,scope,symbol,owner,life,holding):
        settlement_md.drop_all(self.engine);settlement_md.create_all(self.engine)
        with self.engine.begin() as c:
            c.execute(self.g.custody.insert().values(market=scope.market,account=self.account,symbol=symbol,snapshot_id="native-fixture",holding=holding,orderable=holding,uncertain=False))
            c.execute(self.g.binding.insert().values(market=scope.market,account=self.account,epoch=scope.epoch,owner=owner,lifecycle=life,symbol=symbol))

    def lane(self,scope,symbol,owner,last,bid,ask):
        at=datetime(2026,12,24,1 if scope.market=="KR" else 15,tzinfo=timezone.utc)
        e=DecisionEvent(scope,symbol,EventKind.QUOTE,"synthetic-ws","g1",1,at,at)
        quote=QuoteSnapshot(e,Decimal(last),Decimal(bid),Decimal(ask))
        work=DecisionWorkset(scope,frozenset({symbol}) if owner=="PB1" else frozenset(),frozenset({symbol}) if owner!="PB1" else frozenset(),frozenset({"candidate"}),frozenset({"candidate"}))
        store=SharedQuoteStore();store.activate(scope,"synthetic-ws","g1",1);self.assertTrue(store.publish(quote))
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.handoff=IsolatedDecisionReservationHandoff(self.inbox,self.g)
        self.inbox.metadata.drop_all(self.engine);self.inbox.metadata.create_all(self.engine)
        for lane in Lane:self.inbox.initialize(scope,lane,term=1,capacity=4)
        # A durable entry job is claimed but held open. Protection can proceed
        # independently, and exact advisory evidence survives owner restart.
        entry=DecisionEvent(scope,"candidate",EventKind.MINUTE_COMPLETED,"synthetic-bars","g1",1,at,at)
        start=at-timedelta(minutes=1)
        b=CompletedBar(entry,start,Decimal(100),Decimal(101),Decimal(99),Decimal(100),10)
        w=IncrementalBarWindow(scope,"candidate","synthetic-bars","g1",session_open=start);w.add(b)
        self.assertEqual("QUEUED",self.inbox.offer(bind_completed_bar(b,w.snapshot(),work)[0]))
        self.assertIsNotNone(self.inbox.claim_next(scope,Lane.ENTRY,term=1))
        self.assertEqual("QUEUED",self.inbox.offer(bind_quote(quote,work)[0]))
        lane=Lane.PB1_PROTECTION if owner=="PB1" else Lane.INFINITE_PROTECTION
        old=self.inbox.claim_next(scope,lane,term=1);self.assertIsNotNone(old)
        self.engine.dispose()
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.handoff=IsolatedDecisionReservationHandoff(self.inbox,self.g)
        self.assertTrue(self.inbox.takeover(scope,lane,prior_term=1,new_term=2,isolated_owner_stopped=True))
        self.assertFalse(self.inbox.finish(old))
        claim=self.inbox.claim_next(scope,lane,term=2)
        self.assertEqual(old.item,claim.item)
        self.assertIsNone(self.inbox.claim_next(scope,Lane.ENTRY,term=1))
        return claim

    def execute_isolated(self,scope,symbol,owner,life,action,holding,qty,price,claim):
        identity=SemanticActionIdentity("practice",self.account,scope.market,scope.epoch,owner,life,action,scope.trading_date)
        attempt="integration";key="integration-key";exchange="KRX" if scope.market=="KR" else "NASD"
        kwargs=dict(identity=identity,attempt_id=attempt,client_order_key=key,qty=qty,writer_term=1,custody_snapshot_id="native-fixture",verified_fresh_custody=True)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.handoff.reserve_then_complete(claim,**kwargs).status)
        # Restart after reservation commits but before dispatch. The advisory
        # cannot be lost or create a second reservation; final I/O is separate.
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine)
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.handoff=IsolatedDecisionReservationHandoff(self.inbox,self.g)
        self.assertEqual("ALREADY_LINKED_NO_DISPATCH",self.handoff.reserve_then_complete(claim,**kwargs).status)
        self.assertIsNone(self.inbox.claim_next(scope,claim.lane,term=claim.term))
        fence=IsolatedPreIOFence(self.g);permit=fence.arm(scope=scope,identity=identity,symbol=symbol,attempt_id=attempt,writer_term=1,custody_snapshot_id="native-fixture",verified_fresh_quote=True)
        self.assertIsNotNone(permit);fake=FakeTransport();self.assertEqual("FAKE_ACK_OBSERVED",fence.dispatch_fake(permit,fake,verified_fresh_quote=True));self.assertEqual([attempt],fake.requests)
        inbox=IsolatedSettlementInbox(self.g)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",inbox.bind_ack(identity=identity,symbol=symbol,attempt_id=attempt,client_key=key,broker_order_no="synthetic-broker-order",exchange=exchange,proof_digest="fake-ack-proof",authoritative_ack=True))
        for total in (4,qty):
            obs=SettlementObservation("practice",scope.market,self.account,scope.epoch,owner,life,key,scope.trading_date,exchange,"synthetic-broker-order","SELL",qty,total,"KIS_ORDER_CUMULATIVE_ACTUAL",f"fake-fill-{total}","KRW" if scope.market=="KR" else "USD",Decimal(price))
            digest=inbox.receive(identity=identity,symbol=symbol,attempt_id=attempt,observation=obs,authoritative_fill=True)
            self.assertEqual("APPLIED",inbox.drain(digest));self.assertEqual("APPLIED",inbox.drain(digest))
        with self.engine.connect() as c:
            r=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market==scope.market,self.g.custody.c.symbol==symbol)).mappings().one()
            a=c.execute(sa.select(applications)).mappings().one()
        self.assertEqual(holding-qty,r["holding"]);self.assertEqual(qty,a["applied_qty"]);self.assertEqual(Decimal(price)*qty,a["applied_notional"])
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",IsolatedCustodyRefresh(self.g).refresh(scope=scope,symbol=symbol,writer_term=1,expected_revision=2,previous_snapshot_id="native-fixture",new_snapshot_id="fresh",broker_holding=holding-qty,broker_orderable=holding-qty,verified_fresh_custody=True))
        close=inspect_close(self.g,scope=scope,expected_holdings=frozenset({"A","B",symbol}),day_exit_symbols=frozenset())
        self.assertEqual("ISOLATED_REVIEW_CLEAR",close.state)
        self.assertEqual([attempt],fake.requests)

    def test_kr_native_tp_event_to_partial_and_close_review(self):
        s=self.scope;self.seed(s,"005930","PB1","kr-life",100)
        claim=self.lane(s,"005930","PB1","109","108","110")
        with patch.dict(os.environ,{"KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE","KIS_ENV":"practice"}):
            contract=build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=s.account,trading_epoch_id=s.epoch,position_cycle_id="kr-life",runner_version="US_V2",code="005930")
        d=evaluate_kr_tp_protection(claim.item,scope=s,position_cycle_id="kr-life",contract=contract,stage_states={},authoritative_position=True,holding_qty=100,orderable_qty=100,verified_entry_price=100,native_decision_price=108,native_price_field="bid",unresolved_sell=False)
        self.assertEqual(d,calculate_next_tp_stage(contract=contract,stage_states={},holding_qty=100,orderable_qty=100,verified_entry_price=100,executable_price=108))
        self.assertEqual(25,d.target_qty);self.assertFalse(d.order_authorized)
        self.execute_isolated(s,"005930","PB1","kr-life","SELL:TP1",100,d.target_qty,"108",claim)

    def test_us_native_tqqq_event_to_partial_and_close_review(self):
        s=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        self.seed(s,"TQQQ","TQQQ_INFINITE","tqqq-life",29)
        claim=self.lane(s,"TQQQ","TQQQ_INFINITE","53.245","53.24","53.25")
        args=dict(config=InfiniteConfig(),state=InfiniteState(cycle_id="tqqq-life",status=Status.ACTIVE,anchor_price=59.355,core_filled_notional=1470.045,cycle_age_trading_days=29,metadata={"units_used":6,"strategy_owner":"TQQQ_INFINITE","sleeve_id":"TQQQ_INFINITE"}),position=PositionSnapshot(qty=29,orderable_qty=29,average_price=50.691,price=53.245),pending_buy=False,pending_sell=False,daily_filled_buy_notional=0.0,overlay={"market_state":"RISK_OFF","tqqq_context_quality":"ok"},trading_sessions=frozenset({s.trading_date}),entry_allowed=False,buy_multiplier=1.0,regime_reserve_permission=False,effective_regime_name="RISK_OFF")
        d=evaluate_tqqq_protection(claim.item,scope=s,authoritative_position=True,native_price_field="last",**args)
        native=evaluate(trading_date=s.trading_date,**args)
        self.assertEqual((native.action,native.qty,native.reason),(d.native_action,d.advisory_sell_qty,d.native_reason))
        self.assertEqual(Action.SELL,d.native_action);self.assertEqual(20,d.advisory_sell_qty)
        self.execute_isolated(s,"TQQQ","TQQQ_INFINITE","tqqq-life","TAKE_PROFIT_TQQQ_INFINITE",29,d.advisory_sell_qty,"53.24",claim)

if __name__ == "__main__":unittest.main()
