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

    def test_native_add_partial_and_final_update_unit_once_atomically(self):
        from trader.compact_core_v4.preio_fence import FakeTransport
        from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
        from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
        from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
        from trader.settlement.schema import applications,evidence
        self.now=at(10);self.fund();w,c=self.witnesses()
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(self.quote_claim(52000,1),w,c).status)
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"KR_INFINITE","c3","BUY:KR_INFINITE:UNIT:6",self.scope.trading_date)
        arm=dict(identity=ident,symbol="122630",attempt_id="add",writer_term=1,cash_snapshot_id="cash",
            custody_snapshot_id="snap",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        t=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(self.rt.arm_infinite_add(**arm),t,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        with self.engine.connect() as db:j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="add")).mappings().one()
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":"987"}})
        args=dict(identity=ident,symbol="122630",attempt_id="add",client_key="client-add")
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_buy_ack(**args,receipt=ack))
        row=dict(pdno="122630",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="02",
            ord_qty="14",tot_ccld_qty="5",tot_ccld_amt="260000",avg_prvs="52000",odno="0000000987",
            ord_tmd=self.now.strftime("%H%M%S"),market="J",ord_dvsn_cd="00",ord_unpr="52000",
            rmn_qty="9",cncl_cfrm_qty="0",rjct_qty="0")
        def book(**changes):
            raw=row|changes
            return NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
                True,True,"fixture",1,(raw,),raw_rows_digest((raw,)))
        def receive(b):return self.rt.receipts.receive_buy(**args,broker_order_no="0000000987",book=b)
        def state():
            with self.engine.connect() as db:
                return db.execute(sa.select(self.buy.kr_infinite_units)).mappings().one_or_none()
        for b in (book(pdno="005930"),book(ord_unpr="52005"),book(rmn_qty="0"),book(ord_dvsn_cd="01")):
            from trader.settlement.core import SettlementConflict
            with self.assertRaises(SettlementConflict):receive(b)
        partial=receive(book())
        self.assertIsNone(state())
        # An injected DB failure rolls back the shared native claim, exact
        # economics, strategy unit, physical custody and cash together.
        def fail(conn,cursor,statement,parameters,context,many):
            if statement.startswith("INSERT INTO cc_v4_iso_kr_infinite_units"):raise RuntimeError("unit-write-failed")
        sa.event.listen(self.engine,"before_cursor_execute",fail)
        try:
            with self.assertRaisesRegex(RuntimeError,"unit-write-failed"):self.rt.receipts.drain_buy(partial)
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
        self.assertIsNone(state());self.assertEqual(0,self.count(applications))
        self.restart()
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(partial))
        self.assertEqual(partial,receive(replace(book(),query_id="later-complete-query")))
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(partial))
        first=state();self.assertEqual((6,5,260_000_000000,False),(first["state"]["units_used"],first["filled_qty"],
            first["filled_cost_micros"],first["terminal"]))
        self.assertEqual("3834360",first["state"]["core_filled_notional"])
        final=book(tot_ccld_qty="14",tot_ccld_amt="727999",avg_prvs="51999",rmn_qty="0")
        d=receive(final)
        self.now=at(15,31);self.restart()
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d))
        self.assertEqual(d,receive(final));self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d))
        f=state();self.assertEqual((6,14,727_999_000000,True),(f["state"]["units_used"],f["filled_qty"],f["filled_cost_micros"],f["terminal"]))
        self.assertEqual("4302359",f["state"]["core_filled_notional"])
        self.assertAlmostEqual(51999.88888888889,f["state"]["last_buy_price"])
        self.assertTrue(f["state"]["metadata"]["fill_balance_pending"])
        with self.engine.connect() as db:
            h=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="122630")).mappings().one()
            a=db.execute(sa.select(applications)).mappings().one()
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR")).mappings().one()
        self.assertEqual((80,True),(h["holding"],h["uncertain"]))
        self.assertEqual((14,Decimal(727999)),(a["applied_qty"],a["applied_notional"]))
        self.assertTrue(cash["uncertain"]);self.assertEqual(["add"],t.requests)
        # Full paid quantity does not imply a broker spendable balance.
        from trader.compact_core_v4.kr_buy_cash_source import KRBuyCashSource,KRBuyFeeWitness,kr_buy_cash_source_digest
        from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
        from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
        broker=FinalBrokerSnapshot(self.scope,self.now,"b"*64,True,True,"KRW",Decimal(271901),
            (FinalBrokerHolding("122630",80,80),FinalBrokerHolding("005930",10,10),FinalBrokerHolding("086280",10,10)))
        source=KRBuyCashSource(broker,final,KRBuyFeeWitness(self.account,self.scope.epoch,
            "0000000987",self.scope.trading_date,Decimal(100),"f"*64,True))
        proof=TerminalBuyCashProof("cash","cash-new",cash["revision"],1,"0000000987","KRX","KRW",
            Decimal(727999),Decimal(100),Decimal(271901),kr_buy_cash_source_digest(source),True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.rt.refresh_buy_cash(**args,proof=proof,source=source))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_custody(symbol="122630",expected_revision=h["revision"],
            previous_snapshot_id="snap",new_snapshot_id="custody-new",broker_holding=80,broker_orderable=80,verified_fresh_custody=True))
        self.assertEqual(2,self.count(evidence))
        # On the next eligible trading date, derive the canonical state from
        # exact terminal unit, broker cash release and fresh custody only.
        from datetime import date
        from trader.compact_core_v4.kr_infinite_unit_state import read_ready_prior_unit
        from trader.compact_core_v4.decision_events import Scope,DecisionWorkset
        from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
        from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
        from test_kr_session_gate import window
        self.scope=Scope("KR",self.scope.account,date(2026,12,29),self.scope.epoch)
        self.now=at(10,day=self.scope.trading_date)
        self.work=DecisionWorkset(self.scope,self.work.pb1_holdings,self.work.infinite_holdings,
            self.work.observation_candidates,self.work.entry_candidates)
        self.rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,protection_window=window(self.scope,"protection_day"),
            entry_window=window(self.scope),workset=self.work,clock=lambda:self.now,writer_term=1)
        self.rt._inbox.initialize(self.scope,Lane.INFINITE_PROTECTION,capacity=4,term=1)
        with self.engine.begin() as db:prior=read_ready_prior_unit(db,self.buy,scope=self.scope,cycle="c3")
        self.assertIsNotNone(prior);self.assertEqual(6,prior["state"].units_used)
        self.assertFalse(prior["state"].metadata.get("fill_balance_pending",False))
        self.hp=verify_holdings(scope=self.scope,
            broker_rows=(BrokerHolding(self.scope,"122630",80,80),BrokerHolding(self.scope,"005930",10,10),
                         BrokerHolding(self.scope,"086280",10,10)),
            ledger_rows=(OwnershipWitness(self.scope,"122630","KR_INFINITE","c3",80),
                         OwnershipWitness(self.scope,"005930","PB1","c1",10),OwnershipWitness(self.scope,"086280","PB1","c2",10)),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        ws=KRInfiniteCycleWitness(self.scope,prior["state"],BrokerPosition(80,80,4302359/80,51500),"portfolio",
            "KIS_NATIVE_CYCLE_RECONCILED","",False,False,True)
        ws=replace(ws,source_digest=cycle_witness_digest(ws))
        cs=KRInfiniteCashWitness(self.scope,"122630","cash-new","psbl_order","ord_psbl_cash","271901",
            Decimal(271901),Decimal(51500),self.now,"",True)
        cs=replace(cs,source_digest=cash_witness_digest(cs))
        claim=self.quote_claim(51500,1)
        altered=replace(ws,state=replace(ws.state,core_filled_notional=Decimal(4302358)))
        altered=replace(altered,source_digest=cycle_witness_digest(altered))
        options=dict(cash_snapshot_id="cash-new",custody_snapshot_id="custody-new")
        self.assertEqual("KR_INF_ADD_PRIOR_UNIT_PROOF_REQUIRED",self.reserve(claim,altered,cs,"bad-unit",**options).status)
        out=self.reserve(claim,ws,cs,"unit7",**options)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        with self.engine.connect() as db:
            v=db.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="unit7")).mappings().one()
        self.assertEqual((7,5),(v["native_infinite_buy_proof"]["data"]["unit_no"],v["qty"]))
        ident7=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"KR_INFINITE","c3","BUY:KR_INFINITE:UNIT:7",self.scope.trading_date)
        arm7=dict(identity=ident7,symbol="122630",attempt_id="unit7",writer_term=1,cash_snapshot_id="cash-new",
            custody_snapshot_id="custody-new",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        with self.engine.begin() as db:
            db.execute(applications.update().values(applied_notional=727998))
        self.assertIsNone(self.rt.arm_infinite_add(**arm7))
        with self.engine.begin() as db:
            db.execute(applications.update().values(applied_notional=727999))
        p7=self.rt.arm_infinite_add(**arm7);self.assertIsNotNone(p7)
        fake7=FakeTransport();self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_buy_fake(p7,fake7,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        with self.engine.connect() as db:j7=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="unit7")).mappings().one()
        ack7=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j7["kr_native_intent"],j7["token_digest"],
            self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":"988"}})
        args7=dict(identity=ident7,symbol="122630",attempt_id="unit7",client_key="client-unit7")
        self.rt.receipts.bind_buy_ack(**args7,receipt=ack7)
        raw7=dict(pdno="122630",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="02",
            ord_qty="5",tot_ccld_qty="5",tot_ccld_amt="257500",avg_prvs="51500",odno="0000000988",
            ord_tmd=self.now.strftime("%H%M%S"),market="J",ord_dvsn_cd="00",ord_unpr="51500",
            rmn_qty="0",cncl_cfrm_qty="0",rjct_qty="0")
        b7=NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
            True,True,"fixture7",1,(raw7,),raw_rows_digest((raw7,)))
        d7=self.rt.receipts.receive_buy(**args7,broker_order_no="0000000988",book=b7)
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d7))
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d7))
        f7=state();self.assertEqual((7,"4559859"),(f7["state"]["units_used"],f7["state"]["core_filled_notional"]))
        self.assertEqual(["unit7"],fake7.requests)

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

    def test_new_cycle_unit_one_exact_equity_zero_holding_and_opening_delay(self):
        from dataclasses import replace
        from trader.compact_core_v4.kr_infinite_add import KRInfiniteNewCycleWitness,new_cycle_digest
        from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
        from trader.compact_core_v4.decision_events import DecisionWorkset
        from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
        from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
        from test_kr_session_gate import window
        from trader.compact_core_v4.preio_fence import FakeTransport
        from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
        from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
        from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
        self.fund();cycle="KRINF-"+self.scope.trading_date.strftime("%Y%m%d")+"-abcdef01"
        with self.engine.begin() as db:
            db.execute(self.g.custody.update().where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="122630").values(holding=0,orderable=0))
            db.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,
                owner="KR_INFINITE",lifecycle=cycle,symbol="122630"))
        self.work=DecisionWorkset(self.scope,self.work.pb1_holdings,frozenset(),self.work.observation_candidates,
            self.work.entry_candidates,frozenset({"122630"}))
        self.rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,protection_window=window(self.scope,"protection_day"),
            entry_window=window(self.scope),workset=self.work,clock=lambda:self.now,writer_term=1)
        self.hp=verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,"122630",0,0),
            BrokerHolding(self.scope,"005930",10,10),BrokerHolding(self.scope,"086280",10,10)),
            ledger_rows=(OwnershipWitness(self.scope,"005930","PB1","c1",10),OwnershipWitness(self.scope,"086280","PB1","c2",10)),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        def proofs():
            s=State(cycle_id=cycle,cycle_start_date=self.scope.trading_date,allocated_capital_krw=30_000_000,
                unit_krw=750_000,status=Status.READY)
            w=KRInfiniteCycleWitness(self.scope,s,BrokerPosition(0,0,0,50000),"portfolio","KIS_NATIVE_CYCLE_RECONCILED","",False,False,True)
            w=replace(w,source_digest=cycle_witness_digest(w))
            c=KRInfiniteCashWitness(self.scope,"122630","cash","psbl_order","ord_psbl_cash","1000000",
                Decimal(1000000),Decimal(50000),self.now,"",True)
            c=replace(c,source_digest=cash_witness_digest(c))
            b=FinalBrokerSnapshot(self.scope,self.now,"b"*64,True,True,"KRW",Decimal(1000000),
                (FinalBrokerHolding("005930",10,10),FinalBrokerHolding("086280",10,10)))
            nw=KRInfiniteNewCycleWitness(self.scope,cycle,"portfolio",b,Decimal(100_000_000),"tot_evlu_amt",
                "100000000","KIS_ORIGINAL_BALANCE",True,True,"",True)
            return w,c,replace(nw,source_digest=new_cycle_digest(nw))
        self.now=at(9,5);w,c,nw=proofs()
        claim=self.quote_claim(50000,1)
        self.assertEqual("KR_INF_ADD_NATIVE_WAIT",self.reserve(claim,w,c,"early",new_cycle=nw).status)
        self.assertTrue(self.rt._inbox.finish_kr_protection_no_order(claim,"KR_INF_OPENING_WAIT"))
        self.now=at(9,11);w,c,nw=proofs();claim=self.quote_claim(50000,2)
        bad=replace(nw,raw_equity="150000000");bad=replace(bad,source_digest=new_cycle_digest(bad))
        self.assertEqual("KR_INF_NEW_CYCLE_UNPROVEN",self.reserve(claim,w,c,"bad-equity",new_cycle=bad).status)
        # Prior native lifecycle is carried into a typed restart proposal but
        # never gets reservation/send authority before the writer consumes it.
        from trader.compact_core_v4.kr_infinite_restart_policy import KRCompletedCycleWitness,propose_kr_restart
        from trader.compact_core_v4.kr_infinite_add import propose_kr_infinite_add
        old_day=self.scope.trading_date-timedelta(days=4)
        old=State(cycle_id="old-closed",cycle_start_date=old_day-timedelta(days=10),cycle_complete_date=old_day,
            last_exit_date=old_day,status=Status.COMPLETE,units_used=5,core_units_used=5,core_filled_notional=3574360)
        prior=KRCompletedCycleWitness(self.scope,old.cycle_id,old_day,"portfolio","a"*64)
        reset=propose_kr_restart(scope=self.scope,previous=old,state_proof=prior,next_cycle=cycle,
            equity=nw.equity,config=InfiniteConfig(),market_state="KR_NORMAL",regime_quality="OK",
            holding=0,orderable=0,pending_buy=False,pending_sell=False,allow_entry=True)
        restart_w=replace(w,state=reset);restart_w=replace(restart_w,source_digest=cycle_witness_digest(restart_w))
        restart_nw=replace(nw,completed_cycle=prior,previous_state=old)
        restart_nw=replace(restart_nw,source_digest=new_cycle_digest(restart_nw))
        proposal=propose_kr_infinite_add(claim.item,holdings=self.hp,witness=restart_w,cash_witness=c,
            config=InfiniteConfig(),market_state="KR_NORMAL",native_price_field="last",now=self.now,
            max_quote_age=timedelta(seconds=10),max_cash_age=timedelta(seconds=30),verified_quote_owner=True,
            cash_snapshot_id="cash",custody_snapshot_id="snap",fee_buffer=Decimal(100),new_cycle=restart_nw,
            session_open=at(9))
        self.assertEqual("KR_INF_ADD_NATIVE_PROPOSED",proposal.status)
        self.assertEqual((15,old_day.isoformat(),old.cycle_id),(proposal.proof.qty,
            proposal.proof.native_state["last_exit_date"],proposal.proof.payload()["data"]["completed_cycle"]["cycle"]))
        self.assertEqual("KR_INF_NEW_CYCLE_PREDECESSOR_REQUIRED",self.reserve(claim,restart_w,c,"restart",new_cycle=restart_nw).status)
        self.assertEqual(0,self.count(self.buy.reserved))
        self.assertEqual("KR_INF_NEW_CYCLE_UNPROVEN",self.reserve(claim,w,c,"stale-reset",new_cycle=restart_nw).status)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(claim,w,c,"initial",new_cycle=nw).status)
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"KR_INFINITE",cycle,"BUY:KR_INFINITE:UNIT:1",self.scope.trading_date)
        arm=dict(identity=ident,symbol="122630",attempt_id="initial",writer_term=1,cash_snapshot_id="cash",
            custody_snapshot_id="snap",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        p=self.rt.arm_infinite_add(**arm);self.assertIsNotNone(p)
        t=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_buy_fake(p,t,verified_fresh_quote=True,
            verified_entry_authorized=True,verified_fresh_cash=True))
        with self.engine.connect() as db:j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="initial")).mappings().one()
        self.assertEqual((15,1,0),(j["kr_native_intent"]["requested_qty"],j["kr_native_intent"]["unit_no"],j["kr_native_intent"]["prior_holding"]))
        receipt=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":"999"}})
        args=dict(identity=ident,symbol="122630",attempt_id="initial",client_key="client-initial")
        self.rt.receipts.bind_buy_ack(**args,receipt=receipt)
        raw=dict(pdno="122630",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="02",
            ord_qty="15",tot_ccld_qty="15",tot_ccld_amt="750000",avg_prvs="50000",odno="0000000999",
            ord_tmd=self.now.strftime("%H%M%S"),market="J",ord_dvsn_cd="00",ord_unpr="50000",
            rmn_qty="0",cncl_cfrm_qty="0",rjct_qty="0")
        b=NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
            True,True,"native",1,(raw,),raw_rows_digest((raw,)))
        d=self.rt.receipts.receive_buy(**args,broker_order_no="0000000999",book=b)
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d))
        with self.engine.connect() as db:
            state=db.execute(sa.select(self.buy.kr_infinite_units)).mappings().one()
        self.assertEqual((1,"ACTIVE","750000"),(state["state"]["units_used"],state["state"]["status"],state["state"]["core_filled_notional"]))
        self.assertEqual(["initial"],t.requests)
