"""Synthetic full initial BUY -> native protective SELL -> review, no transport.

Entry authorization and original broker snapshots are fixture evidence; not
live entry-strategy eligibility or real broker events. Both markets share
the product storage and pre-I/O fence, while native exits keep their policies.
"""
import os
import unittest
from datetime import datetime,timedelta,timezone
from decimal import Decimal
from unittest.mock import patch
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Scope,Lane,EventKind,DecisionEvent,DecisionWorkset
from trader.compact_core_v4.completed_bars import CompletedBar,IncrementalBarWindow
from trader.compact_core_v4.decision_inputs import bind_completed_bar,bind_quote
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.buy_decision_handoff import IsolatedBuyDecisionHandoff
from trader.compact_core_v4.decision_reservation_handoff import IsolatedDecisionReservationHandoff
from trader.compact_core_v4.buy_preio_fence import IsolatedBuyPreIOFence
from trader.compact_core_v4.preio_fence import IsolatedPreIOFence,FakeTransport
from trader.compact_core_v4.buy_settlement_inbox import IsolatedBuySettlementInbox
from trader.compact_core_v4.buy_cash_refresh import IsolatedBuyCashRefresh,TerminalBuyCashProof
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.compact_core_v4.custody_refresh import IsolatedCustodyRefresh
from trader.compact_core_v4.close_review import inspect_close
from trader.compact_core_v4.kr_tp_protection import evaluate_kr_tp_protection
from trader.compact_core_v4.kr_stop_protection import evaluate_kr_stop_protection
from trader.kr.paper_stop36_policy import evaluate_kr_pb1_paper_stop36
from trader.compact_core_v4.us_runner_protection import evaluate_us_runner_protection
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract,calculate_next_tp_stage
from trader.us.entry_exit_contract import build_us_entry_exit_contract
from trader.us.pb1.swing_runner_exit_v3 import evaluate_v3_runner
from trader.settlement.core import SettlementObservation
from trader.settlement.schema import metadata as settlement_md,applications
import test_buy_cash_gate as fixture
from trader.compact_core_v4.us_session_gate import IsolatedUSSessionGate
from trader.compact_core_v4.native_quote_generation_fence import NativeQuoteGenerationFence
from trader.compact_core_v4.us_runner_native_proposal import propose_us_runner,runner_client_key
from trader.compact_core_v4.us_runner_stage_ledger import read_runner_stages
from tests.compact_core_v4.test_us_runner_native_proposal import runner_inputs
from test_us_session_gate import plan


class IntegratedBuySellClose(unittest.TestCase):
    setUp=fixture.BuyCashGateTest.setUp
    count=fixture.BuyCashGateTest.count
    def tearDown(self):
        settlement_md.drop_all(self.engine)
        if hasattr(self,"inbox"):self.inbox.metadata.drop_all(self.engine)
        fixture.BuyCashGateTest.tearDown(self)
    def setup_market(self,market):
        self.s=Scope(market,self.scope.account,self.scope.trading_date,self.scope.epoch)
        self.symbol="005930" if market=="KR" else "TMO"
        self.owner="PB1" if market=="KR" else "US_STANDARD"
        self.currency="KRW" if market=="KR" else "USD"
        self.exchange="KRX" if market=="KR" else "NASD"
        self.qty=12 if market=="KR" else 10
        self.at=datetime(2026,12,24,0 if market=="KR" else 14,30,tzinfo=timezone.utc)
        self.now=self.at
        self.ident=SemanticActionIdentity("practice",self.account,market,self.s.epoch,self.owner,"cycle","BUY_ENTRY:ENTRY" if market=="KR" else "ENTRY",self.s.trading_date)
        settlement_md.drop_all(self.engine);settlement_md.create_all(self.engine)
        with self.engine.begin() as c:
            c.execute(self.g.custody.insert().values(market=market,account=self.account,symbol=self.symbol,snapshot_id="initial",holding=0,orderable=0))
            c.execute(self.g.binding.insert().values(market=market,account=self.account,epoch=self.s.epoch,owner=self.owner,lifecycle="cycle",symbol=self.symbol))
            c.execute(self.buy.cash.update().where(self.buy.cash.c.market==market).values(spendable_micros=2000_000_000))
        self.connect_lanes()
        self.inbox.metadata.drop_all(self.engine);self.inbox.metadata.create_all(self.engine)
        for lane in Lane:self.inbox.initialize(self.s,lane,capacity=4,term=1)
    def connect_lanes(self):
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.buy_handoff=IsolatedBuyDecisionHandoff(self.inbox,self.buy)
        if self.s.market=="US":
            self.us_gate=IsolatedUSSessionGate(plan(self.s),lambda:self.now)
            self.us_native=NativeQuoteGenerationFence(self.s)
            self.sell_handoff=IsolatedDecisionReservationHandoff(self.inbox,self.g,
                us_session_gate=self.us_gate,native_quote_fence=self.us_native)
        else:self.sell_handoff=IsolatedDecisionReservationHandoff(self.inbox,self.g)
    def restart(self):
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine);self.buy=IsolatedBuyCashGate(self.g);self.connect_lanes()
    def close(self,expected=None,day=frozenset()):
        return inspect_close(self.g,scope=self.s,expected_holdings=expected or frozenset({self.symbol}),day_exit_symbols=day,buy_gate=self.buy)
    def receipt(self,identity,attempt,client,broker,side,requested,total,price):
        obs=SettlementObservation("practice",self.s.market,self.account,self.s.epoch,self.owner,"cycle",client,self.s.trading_date,self.exchange,broker,side,requested,total,"KIS_ORDER_CUMULATIVE_ACTUAL",f"{side}-{total}",self.currency,Decimal(price))
        inbox=IsolatedBuySettlementInbox(self.buy) if side=="BUY" else IsolatedSettlementInbox(self.g)
        return inbox,inbox.receive(identity=identity,symbol=self.symbol,attempt_id=attempt,observation=obs,authoritative_fill=True)
    def entry(self):
        work=DecisionWorkset(self.s,frozenset(),frozenset(),frozenset({self.symbol}),frozenset({self.symbol}))
        w=IncrementalBarWindow(self.s,self.symbol,"bars","g",session_open=self.at)
        for n in range(30):
            start=self.at+timedelta(minutes=n);end=start+timedelta(minutes=1)
            e=DecisionEvent(self.s,self.symbol,EventKind.MINUTE_COMPLETED,"bars","g",n,end,end)
            bar=CompletedBar(e,start,Decimal(100),Decimal(101),Decimal(99),Decimal(100),20);w.add(bar)
        self.assertEqual("QUEUED",self.inbox.offer(bind_completed_bar(bar,w.snapshot(),work)[0]))
        old=self.inbox.claim_next(self.s,Lane.ENTRY,term=1);self.assertIsNotNone(old)
        kw=dict(identity=self.ident,attempt_id="buy",client_order_key="buy-client",qty=self.qty,limit_price=Decimal(100),fee_buffer=Decimal(1),currency=self.currency,writer_term=1,cash_snapshot_id="cash",custody_snapshot_id="initial",verified_fresh_cash=True,verified_entry_authorized=True)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.buy_handoff.reserve_then_complete(old,**kw).status)
        r=self.close()
        self.assertIn("UNRESOLVED_BUY_CASH_RESERVATION",r.symbols[0].reasons)
        self.assertNotIn("NATIVE_CLAIM_WITHOUT_RESERVATION",r.symbols[0].reasons)
        self.restart();self.assertEqual("ALREADY_LINKED_NO_DISPATCH",self.buy_handoff.reserve_then_complete(old,**kw).status)
        fence=IsolatedBuyPreIOFence(self.buy);p=fence.arm(scope=self.s,identity=self.ident,symbol=self.symbol,attempt_id="buy",writer_term=1,custody_snapshot_id="initial",cash_snapshot_id="cash",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",fence.dispatch_fake(p,fake,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.restart()
        inbox=IsolatedBuySettlementInbox(self.buy)
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",inbox.bind_ack(identity=self.ident,symbol=self.symbol,attempt_id="buy",client_key="buy-client",broker_order_no="buy-broker",exchange=self.exchange,proof_digest="verified-buy-ack",authoritative_ack=True))
        inbox,d=self.receipt(self.ident,"buy","buy-client","buy-broker","BUY",self.qty,4,"100")
        self.assertEqual("APPLIED",inbox.drain(d))
        self.restart();self.assertEqual("APPLIED",IsolatedBuySettlementInbox(self.buy).drain(d))
        inbox,d=self.receipt(self.ident,"buy","buy-client","buy-broker","BUY",self.qty,self.qty,"100")
        self.assertEqual("APPLIED",inbox.drain(d))
        self.assertIn("BUY_CASH_SNAPSHOT_UNVERIFIED",self.close().global_reasons)
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",IsolatedCustodyRefresh(self.g).refresh(scope=self.s,symbol=self.symbol,writer_term=1,expected_revision=2,previous_snapshot_id="initial",new_snapshot_id="postbuy-holding",broker_holding=self.qty,broker_orderable=self.qty,verified_fresh_custody=True))
        self.assertIn("UNRESOLVED_BUY_CASH_RESERVATION",self.close().symbols[0].reasons)
        proof=TerminalBuyCashProof("cash","postbuy-cash",2,1,"buy-broker",self.exchange,self.currency,Decimal(self.qty*100),Decimal(1),Decimal(2000-self.qty*100-1),"verified-postbuy-cash",True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",IsolatedBuyCashRefresh(self.buy).refresh(identity=self.ident,symbol=self.symbol,attempt_id="buy",proof=proof))
        self.assertEqual("ISOLATED_REVIEW_CLEAR",self.close().state)
        self.assertEqual(["buy"],fake.requests)
    def protection(self):
        mark=108 if self.s.market=="KR" else 114
        at=self.at+timedelta(hours=1);self.now=at
        e=DecisionEvent(self.s,self.symbol,EventKind.QUOTE,"ws","g",1,at,at)
        q=QuoteSnapshot(e,Decimal(mark),Decimal(mark),Decimal(mark+1))
        work=DecisionWorkset(self.s,frozenset({self.symbol}),frozenset(),frozenset())
        self.assertEqual("QUEUED",self.inbox.offer(bind_quote(q,work)[0]))
        claim=self.inbox.claim_next(self.s,Lane.PB1_PROTECTION,term=1)
        if self.s.market=="KR":
            with patch.dict(os.environ,{"KR_SWING_US_PROFIT_MODE":"ACTIVE_PRACTICE","KIS_ENV":"practice"}):
                contract=build_new_swing_parity_contract(strategy_owner="PB1",exit_policy_family="SWING_STAGED_EXIT",trade_horizon="SWING",position_action="NEW_POSITION_BUY",account_id=self.s.account,trading_epoch_id=self.s.epoch,position_cycle_id="cycle",runner_version="US_V2",code=self.symbol)
            d=evaluate_kr_tp_protection(claim.item,scope=self.s,position_cycle_id="cycle",contract=contract,stage_states={},authoritative_position=True,holding_qty=self.qty,orderable_qty=self.qty,verified_entry_price=100,native_decision_price=mark,native_price_field="bid",unresolved_sell=False)
            self.assertEqual(d,calculate_next_tp_stage(contract=contract,stage_states={},holding_qty=self.qty,orderable_qty=self.qty,verified_entry_price=100,executable_price=mark))
            qty=d.target_qty;action="SELL:TP1"
        else:
            with patch.dict(os.environ,{"US_SWING_EXIT_MODE":"V3_ACTIVE_PRACTICE","US_SWING_V3_DEPLOY_APPROVED":"1","KIS_ENV":"practice"}):
                contract=build_us_entry_exit_contract(dict(symbol=self.symbol,strategy_owner=self.owner,position_action="NEW_POSITION_BUY"))
            position=dict(symbol=self.symbol,strategy_owner=self.owner,position_cycle_id="cycle",position_lifecycle_id="life",portfolio_epoch_id="portfolio",trading_epoch_id=self.s.epoch,qty=self.qty,orderable_qty=self.qty,entry_price=100.0,entry_exit_contract=contract)
            ev=dict(scope=self.s,symbol=self.symbol,position_cycle_id="cycle",position_lifecycle_id="life",portfolio_epoch_id="portfolio",contract_sha=contract["sha256"],verified_original_snapshot=True,verified_high=120.0,high_verified=True,trend_state="HEALTHY",trend_verified=True,atr_evidence={"valid":True,"atr14":2.0},partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED")
            proof=verify_holdings(scope=self.s,broker_rows=(BrokerHolding(self.s,self.symbol,self.qty,self.qty),),ledger_rows=(OwnershipWitness(self.s,self.symbol,self.owner,"cycle",self.qty),),broker_snapshot_complete=True,ledger_scope_verified=True)
            d=evaluate_us_runner_protection(claim.item,holdings=proof,position=position,evidence=ev,native_mark=mark,native_price_field="bid")
            self.assertEqual(d,evaluate_v3_runner(entry_price=100.0,verified_high=120.0,current_price=mark,holding_qty=self.qty,orderable_qty=self.qty,trend_state="HEALTHY",trend_verified=True,high_verified=True,atr_evidence=ev["atr_evidence"],partial_stage_status="NOT_TRIGGERED",final_stage_status="NOT_TRIGGERED",policy=contract["management"]["runner_exit"]))
            qty=d["qty"];action="SELL:PROFIT_DEFENSE_PARTIAL"
            _,native=runner_inputs(self.s,mark=mark,high=120,qty=self.qty,orderable=self.qty,symbol=self.symbol,cycle="cycle")
            native["now"]=at;native["holdings"]=proof
            with self.engine.connect() as db:
                native["stage"]=read_runner_stages(db,self.g,scope=self.s,symbol=self.symbol,cycle="cycle",
                    native_lifecycle="life",portfolio_epoch="portfolio",contract_sha=native["stage"].contract_sha,
                    outcomes=self.sell_handoff.outcomes,events=self.inbox.events)
            proposed=propose_us_runner(claim.item,**native)
            self.assertEqual(("US_RUNNER_PROPOSED",qty),(proposed.status,proposed.proof.qty))
        self.assertEqual(3 if self.s.market=="KR" else 5,qty)
        ident=SemanticActionIdentity("practice",self.account,self.s.market,self.s.epoch,self.owner,"cycle",action,self.s.trading_date)
        client="sell-client";extra={}
        if self.s.market=="US":ident=proposed.proof.identity;client=runner_client_key(ident);extra={"_us_runner_proof":proposed.proof}
        args=dict(identity=ident,attempt_id="sell",client_order_key=client,qty=qty,writer_term=1,custody_snapshot_id="postbuy-holding",verified_fresh_custody=True)|extra
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.sell_handoff.reserve_then_complete(claim,**args).status)
        self.restart();self.assertEqual("ALREADY_LINKED_NO_DISPATCH",self.sell_handoff.reserve_then_complete(claim,**args).status)
        fence=IsolatedPreIOFence(self.g,us_session_gate=self.us_gate,native_quote_fence=self.us_native,
            native_outcomes=self.sell_handoff.outcomes,native_events=self.inbox.events) if self.s.market=="US" else IsolatedPreIOFence(self.g)
        p=fence.arm(scope=self.s,identity=ident,symbol=self.symbol,attempt_id="sell",writer_term=1,custody_snapshot_id="postbuy-holding",verified_fresh_quote=True)
        fake=FakeTransport();self.assertEqual("FAKE_ACK_OBSERVED",fence.dispatch_fake(p,fake,verified_fresh_quote=True))
        inbox=IsolatedSettlementInbox(self.g)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",inbox.bind_ack(identity=ident,symbol=self.symbol,attempt_id="sell",client_key=client,broker_order_no="sell-broker",exchange=self.exchange,proof_digest="verified-sell-ack",authoritative_ack=True))
        for total in (1,qty):
            inbox,d=self.receipt(ident,"sell",client,"sell-broker","SELL",qty,total,str(mark))
            self.assertEqual("APPLIED",inbox.drain(d));self.assertEqual("APPLIED",inbox.drain(d))
        remain=self.qty-qty
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",IsolatedCustodyRefresh(self.g).refresh(scope=self.s,symbol=self.symbol,writer_term=1,expected_revision=5,previous_snapshot_id="postbuy-holding",new_snapshot_id="postsell-holding",broker_holding=remain,broker_orderable=remain,verified_fresh_custody=True))
        self.assertEqual("ISOLATED_REVIEW_CLEAR",self.close().state)
        self.assertIn("DAY_EXIT_REMAINDER",self.close(day=frozenset({self.symbol})).symbols[0].reasons)
        with self.engine.connect() as c:
            rows=c.execute(sa.select(applications.c.side,applications.c.applied_qty,applications.c.applied_notional)).all()
        self.assertCountEqual([("BUY",self.qty,Decimal(100*self.qty)),("SELL",qty,Decimal(mark*qty))],rows)
        self.assertEqual(["sell"],fake.requests)
        self.final_sell(remain)
    def final_sell(self,remain):
        mark=94 if self.s.market=="KR" else 114
        at=self.at+timedelta(hours=2);self.now=at
        event=DecisionEvent(self.s,self.symbol,EventKind.QUOTE,"ws","g",2,at,at)
        work=DecisionWorkset(self.s,frozenset({self.symbol}),frozenset(),frozenset())
        q=QuoteSnapshot(event,Decimal(mark),Decimal(mark),Decimal(mark+1))
        self.assertEqual("QUEUED",self.inbox.offer(bind_quote(q,work)[0]))
        claim=self.inbox.claim_next(self.s,Lane.PB1_PROTECTION,term=1)
        holdings=verify_holdings(scope=self.s,broker_rows=(BrokerHolding(self.s,self.symbol,remain,remain),),ledger_rows=(OwnershipWitness(self.s,self.symbol,self.owner,"cycle",remain),),broker_snapshot_complete=True,ledger_scope_verified=True)
        if self.s.market=="KR":
            p=dict(env="practice",strategy="pb1_pullback_close",exit_policy_family="SWING_STAGED_EXIT",code=self.symbol,position_cycle_id="cycle",portfolio_epoch_id="portfolio",trading_epoch_id=self.s.epoch,avg_buy_price=100.0,stop_price_at_entry=92.0,orderable_qty=remain,qty=remain,position_meta={},entry_exit_plan_json={"exit_policy_family":"SWING_STAGED_EXIT","risk_plan":{"risk_R":8.0,"initial_stop":92.0}})
            d=evaluate_kr_stop_protection(claim.item,holdings=holdings,position=p,native_mark=mark,native_price_field="bid",native_tick_id="native-tick")
            self.assertEqual(d.native,evaluate_kr_pb1_paper_stop36(p,mark=mark,env="practice",strategy_owner="pb1_pullback_close",tick_id="native-tick"))
            qty=d.advisory_sell_qty;action="SELL:FINAL_STOP"
        else:
            with patch.dict(os.environ,{"US_SWING_EXIT_MODE":"V3_ACTIVE_PRACTICE","US_SWING_V3_DEPLOY_APPROVED":"1","KIS_ENV":"practice"}):
                contract=build_us_entry_exit_contract(dict(symbol=self.symbol,strategy_owner=self.owner,position_action="NEW_POSITION_BUY"))
            p=dict(symbol=self.symbol,strategy_owner=self.owner,position_cycle_id="cycle",position_lifecycle_id="life",portfolio_epoch_id="portfolio",trading_epoch_id=self.s.epoch,qty=remain,orderable_qty=remain,entry_price=100.0,entry_exit_contract=contract)
            ev=dict(scope=self.s,symbol=self.symbol,position_cycle_id="cycle",position_lifecycle_id="life",portfolio_epoch_id="portfolio",contract_sha=contract["sha256"],verified_original_snapshot=True,verified_high=120.0,high_verified=True,trend_state="EXIT",trend_verified=True,atr_evidence={"valid":True,"atr14":2.0},partial_stage_status="DONE",final_stage_status="NOT_TRIGGERED")
            d=evaluate_us_runner_protection(claim.item,holdings=holdings,position=p,evidence=ev,native_mark=mark,native_price_field="bid")
            self.assertEqual(d,evaluate_v3_runner(entry_price=100.0,verified_high=120.0,current_price=mark,holding_qty=remain,orderable_qty=remain,trend_state="EXIT",trend_verified=True,high_verified=True,atr_evidence=ev["atr_evidence"],partial_stage_status="DONE",final_stage_status="NOT_TRIGGERED",policy=contract["management"]["runner_exit"]))
            qty=d["qty"];action="SELL:RUNNER_FINAL"
            _,native=runner_inputs(self.s,mark=mark,high=120,trend="EXIT",qty=remain,orderable=remain,symbol=self.symbol,cycle="cycle")
            native["now"]=at;native["holdings"]=holdings
            with self.engine.connect() as db:
                native["stage"]=read_runner_stages(db,self.g,scope=self.s,symbol=self.symbol,cycle="cycle",
                    native_lifecycle="life",portfolio_epoch="portfolio",contract_sha=native["stage"].contract_sha,
                    outcomes=self.sell_handoff.outcomes,events=self.inbox.events)
            self.assertEqual("DONE",native["stage"].partial)
            proposed=propose_us_runner(claim.item,**native)
            self.assertEqual(("US_RUNNER_PROPOSED",qty),(proposed.status,proposed.proof.qty))
        self.assertEqual(remain,qty)
        ident=SemanticActionIdentity("practice",self.account,self.s.market,self.s.epoch,self.owner,"cycle",action,self.s.trading_date)
        client="final-client";extra={}
        if self.s.market=="US":ident=proposed.proof.identity;client=runner_client_key(ident);extra={"_us_runner_proof":proposed.proof}
        args=dict(identity=ident,attempt_id="final",client_order_key=client,qty=qty,writer_term=1,custody_snapshot_id="postsell-holding",verified_fresh_custody=True)|extra
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.sell_handoff.reserve_then_complete(claim,**args).status)
        fence=IsolatedPreIOFence(self.g,us_session_gate=self.us_gate,native_quote_fence=self.us_native,
            native_outcomes=self.sell_handoff.outcomes,native_events=self.inbox.events) if self.s.market=="US" else IsolatedPreIOFence(self.g)
        permit=fence.arm(scope=self.s,identity=ident,symbol=self.symbol,attempt_id="final",writer_term=1,custody_snapshot_id="postsell-holding",verified_fresh_quote=True)
        fake=FakeTransport();self.assertEqual("FAKE_ACK_OBSERVED",fence.dispatch_fake(permit,fake,verified_fresh_quote=True))
        inbox=IsolatedSettlementInbox(self.g)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",inbox.bind_ack(identity=ident,symbol=self.symbol,attempt_id="final",client_key=client,broker_order_no="final-broker",exchange=self.exchange,proof_digest="verified-final-ack",authoritative_ack=True))
        inbox,d=self.receipt(ident,"final",client,"final-broker","SELL",qty,qty,str(mark))
        self.assertEqual("APPLIED",inbox.drain(d))
        self.restart();self.assertEqual("APPLIED",IsolatedSettlementInbox(self.g).drain(d))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",IsolatedCustodyRefresh(self.g).refresh(scope=self.s,symbol=self.symbol,writer_term=1,expected_revision=7,previous_snapshot_id="postsell-holding",new_snapshot_id="final-holding",broker_holding=0,broker_orderable=0,verified_fresh_custody=True))
        self.assertEqual("ISOLATED_REVIEW_CLEAR",self.close(day=frozenset({self.symbol})).state)
        with self.engine.connect() as c:
            holding=c.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.market==self.s.market,self.g.custody.c.symbol==self.symbol)).scalar_one()
            sells=c.execute(sa.select(sa.func.sum(applications.c.applied_qty)).where(applications.c.side=="SELL")).scalar_one()
        self.assertEqual((0,self.qty),(holding,sells));self.assertEqual(["final"],fake.requests)
    def test_kr_buy_restart_native_tp_and_close(self):
        self.setup_market("KR");self.entry();self.protection()
    def test_us_buy_restart_native_runner_and_close(self):
        self.setup_market("US");self.entry();self.protection()
    def test_combined_review_never_clears_unproven_terminal_and_fixed_reads(self):
        self.setup_market("KR");self.entry()
        stmts=[]
        def capture(c,cursor,s,p,ctx,m):stmts.append(s.strip().upper())
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:self.assertEqual("ISOLATED_REVIEW_CLEAR",self.close().state)
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        self.assertEqual(7,sum(s.startswith("SELECT") for s in stmts))
        self.assertFalse(any(s.startswith(("INSERT","UPDATE","DELETE")) for s in stmts))
        with self.engine.begin() as c:c.execute(self.buy.cash_refreshes.delete())
        self.assertIn("BUY_TERMINAL_CASH_PROOF_MISSING",self.close().symbols[0].reasons)
        with self.assertRaises(ValueError):inspect_close(self.g,scope=self.s,expected_holdings=frozenset({self.symbol}),day_exit_symbols=frozenset())
