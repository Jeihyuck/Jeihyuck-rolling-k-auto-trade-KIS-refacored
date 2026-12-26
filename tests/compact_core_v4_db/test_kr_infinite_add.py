"""KODEX native existing-cycle ADD cash reserve; no fake send yet."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import unittest
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from trader.kr.infinite.config import InfiniteConfig
from trader.kr.infinite.models import BrokerPosition,State,Status
from trader.kr.infinite.strategy import evaluate
from trader.compact_core_v4.kr_infinite_protection import KRInfiniteCycleWitness,cycle_witness_digest
from trader.compact_core_v4.kr_infinite_add import KRInfiniteCashWitness,cash_witness_digest,strict_trading_gap
from trader.compact_core_v4.buy_preio_fence import IsolatedBuyPreIOFence
from trader.compact_core_v4.decision_events import Lane
from test_kr_session_gate import at,quote
import test_kr_session_runtime as fixture


class KRInfiniteAdd(unittest.TestCase):
    setUp=fixture.KRRuntimeProtection.setUp
    tearDown=fixture.KRRuntimeProtection.tearDown
    connect=fixture.KRRuntimeProtection.connect
    restart=fixture.KRRuntimeProtection.restart
    count=fixture.KRRuntimeProtection.count

    def witnesses(self,price=52000,gap=6):
        s=State(cycle_id="c3",cycle_start_date=self.scope.trading_date-timedelta(days=10),
            allocated_capital_krw=29_701_693,unit_krw=Decimal("742542.325"),core_filled_notional=3_574_360,
            units_used=5,core_units_used=5,status=Status.ACTIVE,last_buy_date=self.scope.trading_date-timedelta(days=gap),
            last_buy_price=53000)
        w=KRInfiniteCycleWitness(self.scope,s,BrokerPosition(66,66,3_574_360/66,price),"portfolio",
            "KIS_NATIVE_CYCLE_RECONCILED","",False,False,True)
        w=replace(w,source_digest=cycle_witness_digest(w))
        c=KRInfiniteCashWitness(self.scope,"122630","cash","psbl_order","ord_psbl_cash","1000000",
            Decimal(1000000),Decimal(price),self.now,"",True)
        c=replace(c,source_digest=cash_witness_digest(c))
        return w,c

    def quote_claim(self,price,seq):
        self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,"122630",self.now,price,seq)))
        o=self.rt.claim_next_infinite(term=1)
        self.assertEqual("CLAIMED",o.status)
        return o.claim

    def reserve(self,claim,w,c,attempt="add",**kw):
        return self.rt.reserve_infinite_add(claim,**(dict(attempt_id=attempt,client_order_key="client-"+attempt,
            writer_term=1,cash_snapshot_id="cash",custody_snapshot_id="snap",fee_buffer=Decimal(100),
            verified_fresh_cash=True,holdings=self.hp,witness=w,cash_witness=c,config=InfiniteConfig(),
            market_state="KR_NORMAL",native_price_field="last",max_quote_age=timedelta(seconds=10),
            max_cash_age=timedelta(seconds=30),verified_quote_owner=True)|kw))

    def fund(self):
        with self.engine.begin() as db:db.execute(self.buy.cash.update().where(
            self.buy.cash.c.market=="KR").values(spendable_micros=1_000_000_000000))

    def test_native_fourteen_share_add_reserves_shared_cash_never_arms_yet(self):
        self.now=at(10);self.fund();w,c=self.witnesses()
        native=evaluate(config=InfiniteConfig(),state=w.state,position=w.position,trade_date=self.scope.trading_date,
            market_state="KR_NORMAL",trading_days_since_last_buy=strict_trading_gap(w.state.last_buy_date,self.scope.trading_date),
            orderable_cash=float(c.orderable_cash),allow_entry=True)
        claim=self.quote_claim(52000,1)
        out=self.reserve(claim,w,c)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        self.assertEqual(14,native.qty)
        with self.engine.connect() as db:
            row=db.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="add")).mappings().one()
            proof=row["native_infinite_buy_proof"]["data"]
            self.assertEqual((14,728_100_000000,6),(row["qty"],row["reserved_micros"],proof["unit_no"]))
            self.assertEqual(self.scope.trading_date,row["infinite_trade_date"])
            self.assertTrue(row["native_kr_order_required"])
            self.assertEqual(66,db.execute(sa.select(self.g.custody.c.holding).where(
                self.g.custody.c.market=="KR",self.g.custody.c.symbol=="122630")).scalar_one())
        self.restart()
        self.assertEqual("ALREADY_LINKED_NO_DISPATCH",self.reserve(claim,w,c).status)
        self.now+=timedelta(seconds=1)
        claim2=self.quote_claim(52000,2)
        self.assertEqual("KR_INF_ADD_DAILY_UNIT_RESERVED",self.reserve(claim2,w,c,"another").status)
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"KR_INFINITE","c3","BUY:KR_INFINITE:UNIT:6",self.scope.trading_date)
        self.assertIsNone(IsolatedBuyPreIOFence(self.buy).arm(scope=self.scope,identity=ident,symbol="122630",attempt_id="add",
            writer_term=1,custody_snapshot_id="snap",cash_snapshot_id="cash",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        pb=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"PB1","new","BUY_ENTRY:ENTRY",self.scope.trading_date)
        self.assertEqual("INSUFFICIENT_UNRESERVED_CASH",self.buy.reserve_initial_buy(scope=self.scope,identity=pb,symbol="000660",
            attempt_id="pb",client_order_key="pb",qty=10,limit_price=Decimal(30000),fee_buffer=Decimal(0),
            currency="KRW",writer_term=1,cash_snapshot_id="cash",custody_snapshot_id="snap",
            verified_fresh_cash=True,verified_entry_authorized=True).status)
        self.assertEqual(1,self.count(self.buy.reserved));self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_native_add_lost_ack_recovery_never_resends(self):
        from trader.compact_core_v4.preio_fence import FakeTransport
        from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
        from trader.settlement.core import SettlementConflict,SettlementObservation
        self.now=at(10);self.fund();w,c=self.witnesses()
        claim=self.quote_claim(52000,1)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim,w,c).status)
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"KR_INFINITE","c3","BUY:KR_INFINITE:UNIT:6",self.scope.trading_date)
        arm=dict(identity=ident,symbol="122630",attempt_id="add",writer_term=1,cash_snapshot_id="cash",
            custody_snapshot_id="snap",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        self.assertIsNone(self.rt.arm_buy(**arm))
        self.assertIsNone(IsolatedBuyPreIOFence(self.buy).arm(scope=self.scope,**arm))
        self.restart()
        p=self.rt.arm_infinite_add(**arm);self.assertIsNotNone(p)
        t=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(p,t,verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        self.restart()
        self.assertIsNone(self.rt.arm_infinite_add(**arm))
        with self.engine.connect() as db:
            j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="add")).mappings().one()
        self.assertEqual((6,66,52_000_000000,14),(j["kr_native_intent"]["unit_no"],j["kr_native_intent"]["prior_holding"],
            j["kr_native_intent"]["price_micros"],j["kr_native_intent"]["requested_qty"]))
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":"987"}})
        args=dict(identity=ident,symbol="122630",attempt_id="add",client_key="client-add")
        for bad in (replace(ack,intent=ack.intent|{"unit_no":7}),replace(ack,intent=ack.intent|{"prior_holding":132}),
                    replace(ack,dispatch_token_digest="a"*64)):
            with self.assertRaises(SettlementConflict):self.rt.receipts.bind_buy_ack(**args,receipt=bad)
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_buy_ack(**args,receipt=ack))
        self.assertEqual("BUY_ACK_ALREADY_BOUND",self.rt.receipts.bind_buy_ack(**args,receipt=ack))
        obs=SettlementObservation("practice","KR",self.account,self.scope.epoch,"KR_INFINITE","c3","client-add",
            self.scope.trading_date,"KRX","0000000987","BUY",14,14,"KIS_ORDER_CUMULATIVE_ACTUAL","raw","KRW",Decimal(52000))
        with self.assertRaises(SettlementConflict):self.rt.receipts.buy.receive(identity=ident,symbol="122630",
            attempt_id="add",observation=obs,authoritative_fill=True)
        self.assertEqual(["add"],t.requests);self.assertEqual(0,self.count(self.g.receipts))

    def test_add_custody_or_final_quote_changed_even_under_same_snapshot(self):
        from trader.compact_core_v4.preio_fence import FakeTransport
        self.now=at(10);self.fund();w,c=self.witnesses()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.quote_claim(52000,1),w,c).status)
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"KR_INFINITE","c3","BUY:KR_INFINITE:UNIT:6",self.scope.trading_date)
        arm=dict(identity=ident,symbol="122630",attempt_id="add",writer_term=1,cash_snapshot_id="cash",
            custody_snapshot_id="snap",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        with self.engine.begin() as db:db.execute(self.g.custody.update().where(
            self.g.custody.c.market=="KR",self.g.custody.c.symbol=="122630").values(holding=67))
        self.assertIsNone(self.rt.arm_infinite_add(**arm))
        with self.engine.begin() as db:db.execute(self.g.custody.update().where(
            self.g.custody.c.market=="KR",self.g.custody.c.symbol=="122630").values(holding=66))
        p=self.rt.arm_infinite_add(**arm);self.assertIsNotNone(p)
        self.now+=timedelta(seconds=11)
        t=FakeTransport()
        self.assertEqual("FINAL_PREIO_FENCED",self.rt.dispatch_buy_fake(p,t,verified_fresh_quote=True,
            verified_entry_authorized=True,verified_fresh_cash=True))
        self.assertEqual([],t.requests);self.assertIsNone(self.rt.arm_infinite_add(**arm))

    def test_native_pg_decimal_state_and_etf_tick_are_exact(self):
        self.now=at(10);self.fund();w,c=self.witnesses(price=52001)
        w=replace(w,state=replace(w.state,core_filled_notional=3574360.0,
            reserve_filled_notional=Decimal(0),last_buy_price=Decimal(53000)))
        w=replace(w,source_digest=cycle_witness_digest(w))
        c=replace(c,order_price=Decimal(52005));c=replace(c,source_digest=cash_witness_digest(c))
        out=self.reserve(self.quote_claim(52001,1),w,c)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        with self.engine.connect() as db:
            row=db.execute(sa.select(self.buy.reserved)).mappings().one()
        self.assertEqual((14,52_005_000000,728_170_000000),(row["qty"],row["price_micros"],row["reserved_micros"]))

    def test_native_cash_proof_cadence_and_entry_window(self):
        self.now=at(10);self.fund();w,c=self.witnesses()
        claim=self.quote_claim(52000,1)
        for bad in (replace(c,source="balance"),replace(c,raw_value="900000"),
                    replace(c,order_price=Decimal(52005)),replace(c,observed_at=self.now-timedelta(seconds=50))):
            bad=replace(bad,source_digest=cash_witness_digest(bad))
            r=self.reserve(claim,w,bad,"bad")
            self.assertIn(r.status,("KR_INF_ADD_NATIVE_CASH_UNPROVEN","KR_INF_ADD_NATIVE_CASH_PRICE_MISMATCH"))
        w_same=replace(w,state=replace(w.state,last_buy_date=self.scope.trading_date));w_same=replace(w_same,source_digest=cycle_witness_digest(w_same))
        self.assertEqual("KR_INF_ADD_NATIVE_WAIT",self.reserve(claim,w_same,c,"same-day").status)
        self.now=at(12,57)
        self.assertEqual("KR_INF_ADD_SESSION_FENCED",self.reserve(claim,w,c,"gap").status)
        self.assertEqual(0,self.count(self.buy.reserved))

    def test_tick_roundup_never_exceeds_frozen_unit_budget(self):
        self.now=at(10);self.fund();w,c=self.witnesses(price=52001)
        w=replace(w,state=replace(w.state,unit_krw=Decimal("728014.25")))
        w=replace(w,source_digest=cycle_witness_digest(w))
        c=replace(c,order_price=Decimal(52005));c=replace(c,source_digest=cash_witness_digest(c))
        out=self.reserve(self.quote_claim(52001,1),w,c)
        self.assertEqual("KR_INF_ADD_NATIVE_CAPITAL_LIMIT",out.status)
        self.assertEqual(0,self.count(self.buy.reserved))
