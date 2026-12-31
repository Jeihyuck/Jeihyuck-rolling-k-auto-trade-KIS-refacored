"""KODEX native same-day settled BUY permits only exact daily WAIT retirement."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.kr_infinite_protection import KRInfiniteCycleWitness,cycle_witness_digest
from trader.compact_core_v4.kr_infinite_add import KRInfiniteCashWitness,cash_witness_digest
from trader.compact_core_v4.kr_infinite_unit_state import _decode_state,read_ready_prior_unit
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
from trader.compact_core_v4.kr_buy_cash_source import KRBuyCashSource,KRBuyFeeWitness,kr_buy_cash_source_digest
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
from trader.compact_core_v4.native_ws_ingress import NativeSubscription
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.execution_state import SemanticActionIdentity
from trader.kr.infinite.models import BrokerPosition
from trader.settlement.schema import applications
from test_kr_session_gate import at
import test_kr_infinite_add as add_fixture
import test_kr_infinite_protection as sell_fixture
import test_native_quote_runtime_bridge as wire_fixture


class KRSameDayDailyBuyLimit(unittest.TestCase):
    wire_start=wire_fixture.BridgeFixture.wire_start
    wire_end=wire_fixture.BridgeFixture.wire_end
    receive=wire_fixture.BridgeFixture.receive
    connect=add_fixture.KRInfiniteAdd.connect
    restart=add_fixture.KRInfiniteAdd.restart
    fund=add_fixture.KRInfiniteAdd.fund
    witnesses=add_fixture.KRInfiniteAdd.witnesses
    reserve=add_fixture.KRInfiniteAdd.reserve
    count=add_fixture.KRInfiniteAdd.count
    decide=sell_fixture.KRInfiniteProtection.decide

    def setUp(self):
        add_fixture.KRInfiniteAdd.setUp(self);self.now=at(10,0,1);self.fund()
        self.wire_start(self.rt,[NativeSubscription("122630")])
    def tearDown(self):
        self.wire_end();add_fixture.KRInfiniteAdd.tearDown(self)
    def claim(self,price):
        raw=wire_fixture.kr_trade("122630",str(price)).replace("^100000^","^"+self.now.strftime("%H%M%S")+"^",1)
        self.assertEqual(1,self.receive(raw).queued);self.assertEqual("QUEUED",self.bridge.dispatch_one("122630"))
        r=self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1)
        self.assertEqual("CLAIMED",r.status);return r.claim
    def reconnect_runtime(self):
        self.restart();self.bridge=IsolatedNativeQuoteRuntimeBridge(self.s,self.rt,capacity_per_symbol=4)
    def event_state(self,a):
        with self.engine.connect() as db:return db.execute(sa.select(self.rt._inbox.events.c.state,self.rt._inbox.events.c.no_order_reason)
            .where(self.rt._inbox.events.c.identity==a.identity)).one()

    def begin_order(self):
        w,c=self.witnesses(52000);a=self.claim(52000)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve(a,w,c,"add").status)
        self.identity=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"KR_INFINITE","c3",
            "BUY:KR_INFINITE:UNIT:6",self.scope.trading_date)
        self.arm=dict(identity=self.identity,symbol="122630",attempt_id="add",writer_term=1,cash_snapshot_id="cash",
            custody_snapshot_id="snap",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        self.transport=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(self.rt.arm_infinite_add(**self.arm),self.transport,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        with self.engine.connect() as db:j=db.execute(sa.select(self.g.dispatch_journal).where(
            self.g.dispatch_journal.c.attempt_id=="add")).mappings().one()
        self.bound=dict(identity=self.identity,symbol="122630",attempt_id="add",client_key="client-add")
        self.raw=dict(pdno="122630",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="02",
            ord_qty="14",tot_ccld_qty="5",tot_ccld_amt="260000",avg_prvs="52000",odno="0000000987",
            ord_tmd=self.now.strftime("%H%M%S"),market="J",ord_dvsn_cd="00",ord_unpr="52000",
            rmn_qty="9",cncl_cfrm_qty="0",rjct_qty="0")
        self.now+=timedelta(seconds=1)
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now,{"rt_cd":"0","output":{"ODNO":"987"}})
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_buy_ack(**self.bound,receipt=ack))

    def book(self,**changes):
        raw=self.raw|changes
        return NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
            True,True,"fixture",1,(raw,),raw_rows_digest((raw,)))
    def apply(self,book):
        receipt=self.rt.receipts.receive_buy(**self.bound,broker_order_no="0000000987",book=book)
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(receipt));return receipt
    def unit(self):
        with self.engine.connect() as db:return db.execute(sa.select(self.buy.kr_infinite_units)).mappings().one()
    def finish_order(self):
        self.begin_order();part=self.apply(self.book())
        self.assertEqual((5,False),(self.unit()["filled_qty"],self.unit()["terminal"]))
        self.now+=timedelta(seconds=1)
        self.final=self.book(tot_ccld_qty="14",tot_ccld_amt="727999",avg_prvs="51999",rmn_qty="0")
        d=self.apply(self.final);self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d))
        self.assertEqual((14,727999000000,True),(self.unit()["filled_qty"],self.unit()["filled_cost_micros"],self.unit()["terminal"]))
        with self.engine.connect() as db:
            h=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="122630")).mappings().one()
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR")).mappings().one()
        self.assertEqual((80,True),(h["holding"],h["uncertain"]));self.assertTrue(cash["uncertain"])
        self.now+=timedelta(seconds=1)
        broker=FinalBrokerSnapshot(self.scope,self.now,"b"*64,True,True,"KRW",Decimal(271901),
            (FinalBrokerHolding("122630",80,80),FinalBrokerHolding("005930",10,10),FinalBrokerHolding("086280",10,10)))
        source=KRBuyCashSource(broker,self.final,KRBuyFeeWitness(self.account,self.scope.epoch,
            "0000000987",self.scope.trading_date,Decimal(100),"f"*64,True))
        proof=TerminalBuyCashProof("cash","cash-new",cash["revision"],1,"0000000987","KRX","KRW",
            Decimal(727999),Decimal(100),Decimal(271901),kr_buy_cash_source_digest(source),True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.rt.refresh_buy_cash(**self.bound,proof=proof,source=source))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_custody(symbol="122630",
            expected_revision=h["revision"],previous_snapshot_id="snap",new_snapshot_id="custody-new",
            broker_holding=80,broker_orderable=80,verified_fresh_custody=True))
        self.assertEqual(["add"],self.transport.requests)
        self.assertIsNone(self.rt.arm_infinite_add(**self.arm))

    def current_witness(self,price=51500,*,qty=80,cash_id="cash-new",cash_amount=271901):
        s=_decode_state(self.unit()["state"]);meta=dict(s.metadata)
        meta.pop("fill_balance_pending",None);meta.pop("fill_balance_pending_attempts",None)
        s=replace(s,metadata=meta)
        self.hp=verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,"122630",qty,qty),
            BrokerHolding(self.scope,"005930",10,10),BrokerHolding(self.scope,"086280",10,10)),
            ledger_rows=(OwnershipWitness(self.scope,"122630","KR_INFINITE","c3",qty),
            OwnershipWitness(self.scope,"005930","PB1","c1",10),OwnershipWitness(self.scope,"086280","PB1","c2",10)),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        w=KRInfiniteCycleWitness(self.scope,s,BrokerPosition(qty,qty,float(s.filled_notional)/qty,price),"portfolio",
            "KIS_NATIVE_CYCLE_RECONCILED","",False,False,True)
        w=replace(w,source_digest=cycle_witness_digest(w))
        c=KRInfiniteCashWitness(self.scope,"122630",cash_id,"psbl_order","ord_psbl_cash",str(cash_amount),
            Decimal(cash_amount),Decimal(price),self.now,"",True)
        return w,replace(c,source_digest=cash_witness_digest(c))
    def wait(self,a,w,c,attempt="wait",**changes):
        return self.reserve(a,w,c,attempt,**(dict(cash_snapshot_id="cash-new",custody_snapshot_id="custody-new")|changes))

    def test_native_same_day_terminal_wait_then_next_tp_after_reopen(self):
        self.finish_order();self.reconnect_runtime()
        self.now+=timedelta(seconds=1);w,c=self.current_witness()
        from datetime import date
        from trader.compact_core_v4.decision_events import Scope
        from trader.compact_core_v4.kr_infinite_unit_state import read_same_day_terminal_unit_for_wait
        tomorrow=Scope("KR",self.scope.account,date(2026,12,29),self.scope.epoch)
        with self.engine.begin() as db:
            self.assertIsNone(read_ready_prior_unit(db,self.buy,scope=self.scope,cycle="c3"))
            same=read_same_day_terminal_unit_for_wait(db,self.buy,scope=self.scope,cycle="c3",cash_snapshot_id="cash-new")
            self.assertEqual({"state","portfolio_epoch","holding","orderable"},set(same))
            self.assertEqual(w.state,same["state"])
            self.assertIsNone(read_same_day_terminal_unit_for_wait(db,self.buy,scope=tomorrow,cycle="c3",cash_snapshot_id="cash-new"))
            prior=read_ready_prior_unit(db,self.buy,scope=tomorrow,cycle="c3")
            self.assertEqual(64,len(prior["proof_digest"]))
        a=self.claim(51500)
        self.assertEqual("KR_INF_NATIVE_ADD_EVALUATION_REQUIRED",self.decide(a,w,"no-sell",snap="custody-new").status)
        self.assertEqual("KR_INF_NATIVE_DAILY_BUY_LIMIT_BOTH",self.wait(a,w,c).status)
        self.assertEqual(("NO_ORDER","KR_INF_NATIVE_DAILY_BUY_LIMIT_BOTH"),self.event_state(a))
        self.assertEqual(1,self.count(self.buy.reserved));self.assertEqual(1,self.count(self.g.dispatch_journal))
        self.reconnect_runtime();self.now+=timedelta(seconds=1)
        w,c=self.current_witness(58000);b=self.claim(58000)
        out=self.decide(b,w,"profit",snap="custody-new")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",40),(out.status,out.qty))
        arm=dict(identity=out.identity,symbol="122630",attempt_id="profit",writer_term=1,
            custody_snapshot_id="custody-new",verified_fresh_quote=True)
        f=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(self.rt.arm_infinite_sell(**arm),f,verified_fresh_quote=True))
        self.reconnect_runtime();self.assertIsNone(self.rt.arm_infinite_sell(**arm))
        self.assertEqual(["profit"],f.requests);self.assertEqual(["add"],self.transport.requests)

    def test_partial_buy_and_unverified_terminal_cash_stay_claimed(self):
        self.begin_order();self.apply(self.book());self.now+=timedelta(seconds=1)
        w,c=self.current_witness(51500,qty=71,cash_id="cash",cash_amount=1000000)
        a=self.claim(51500)
        # Caller cannot clear outstanding partial receipt/custody itself.
        self.assertEqual("KR_INF_ADD_NATIVE_WAIT",self.wait(a,w,c,"partial",cash_snapshot_id="cash",
            custody_snapshot_id="snap").status)
        self.assertEqual(("CLAIMED",None),self.event_state(a));self.assertEqual(1,self.count(self.g.dispatch_journal))
        self.apply(self.book(tot_ccld_qty="14",tot_ccld_amt="727999",avg_prvs="51999",rmn_qty="0"))
        w,c=self.current_witness(51500,qty=80,cash_id="cash",cash_amount=1000000)
        self.assertEqual("KR_INF_ADD_NATIVE_WAIT",self.wait(a,w,c,"unreleased",cash_snapshot_id="cash",
            custody_snapshot_id="snap").status)
        self.assertEqual(("CLAIMED",None),self.event_state(a));self.assertEqual(1,self.count(self.buy.reserved))

    def test_terminal_economic_and_cash_journal_conflicts_never_retire(self):
        self.finish_order();self.now+=timedelta(seconds=1);w,c=self.current_witness();a=self.claim(51500)
        with self.engine.begin() as db:db.execute(applications.update().values(applied_notional=727998))
        self.assertEqual("KR_INF_ADD_NATIVE_WAIT",self.wait(a,w,c,"bad-amount").status)
        self.assertEqual(("CLAIMED",None),self.event_state(a))
        with self.engine.begin() as db:
            db.execute(applications.update().values(applied_notional=727999))
            old=db.execute(sa.select(self.buy.cash_refreshes.c.proof_digest)).scalar_one()
            db.execute(self.buy.cash_refreshes.update().values(proof_digest="f"*63+"!"))
        self.assertEqual("KR_INF_ADD_NATIVE_WAIT",self.wait(a,w,c,"bad-cash").status)
        self.assertEqual(("CLAIMED",None),self.event_state(a))
        with self.engine.begin() as db:
            db.execute(self.buy.cash_refreshes.update().values(proof_digest=old))
            db.execute(self.g.attempts.update().where(self.g.attempts.c.attempt_id=="add").values(authoritative=False))
        self.assertEqual("KR_INF_ADD_NATIVE_WAIT",self.wait(a,w,c,"unverified-ack").status)
        self.assertEqual(("CLAIMED",None),self.event_state(a))
        with self.engine.begin() as db:db.execute(self.g.attempts.update().where(
            self.g.attempts.c.attempt_id=="add").values(authoritative=True))
        self.assertEqual("KR_INF_ADD_NATIVE_WAIT",self.wait(a,w,c,"stale-custody",custody_snapshot_id="old-snap").status)
        self.assertEqual(("CLAIMED",None),self.event_state(a))
        self.assertEqual("KR_INF_NATIVE_DAILY_BUY_LIMIT_BOTH",self.wait(a,w,c,"corrected").status)
        self.assertEqual(1,self.count(self.g.dispatch_journal))

    def test_wrong_cycle_unverified_state_stale_and_generation_fenced(self):
        self.finish_order();self.now+=timedelta(seconds=1);w,c=self.current_witness();a=self.claim(51500)
        bad=replace(w,state=replace(w.state,core_filled_notional=w.state.core_filled_notional+Decimal(1)))
        bad=replace(bad,source_digest=cycle_witness_digest(bad))
        self.assertEqual("KR_INF_ADD_NATIVE_WAIT",self.wait(a,bad,c,"wrong-state").status)
        self.assertEqual(("CLAIMED",None),self.event_state(a))
        bad=replace(w,state=replace(w.state,cycle_id="other"))
        bad=replace(bad,source_digest=cycle_witness_digest(bad))
        self.assertEqual("KR_INF_ADD_NATIVE_CYCLE_UNPROVEN",self.wait(a,bad,c,"wrong-cycle").status)
        from trader.compact_core_v4.decision_events import Scope
        foreign=replace(w,scope=Scope("KR","different-account",self.scope.trading_date,self.scope.epoch))
        foreign=replace(foreign,source_digest=cycle_witness_digest(foreign))
        self.assertEqual("KR_INF_ADD_NATIVE_PROOF_UNPROVEN",self.wait(a,foreign,c,"foreign").status)
        self.now+=timedelta(seconds=11)
        self.assertEqual("KR_INF_ADD_QUOTE_UNPROVEN",self.wait(a,w,c,"stale").status)
        self.assertEqual(("CLAIMED",None),self.event_state(a))
        self.assertEqual(1,self.count(self.g.dispatch_journal))

    def test_generation_loss_during_same_day_retirement_rolls_back(self):
        self.finish_order();self.now+=timedelta(seconds=1);w,c=self.current_witness();a=self.claim(51500)
        def after_update(conn,cursor,statement,params,context,executemany):
            if statement.lstrip().upper().startswith("UPDATE") and self.rt._inbox.events.name in statement:
                self.s.gate.quarantine(self.s.owner)
        sa.event.listen(self.engine,"after_cursor_execute",after_update)
        try:self.assertEqual("KR_INF_ADD_NATIVE_WAIT",self.wait(a,w,c,"stale").status)
        finally:sa.event.remove(self.engine,"after_cursor_execute",after_update)
        self.assertEqual(("CLAIMED",None),self.event_state(a))
        self.assertEqual(1,self.count(self.g.dispatch_journal));self.assertEqual(1,self.count(self.buy.reserved))

    def test_concurrent_same_day_wait_retires_once(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier
        self.finish_order();self.now+=timedelta(seconds=1);w,c=self.current_witness();a=self.claim(51500)
        barrier=Barrier(2)
        def run(i):
            barrier.wait(timeout=5);return self.wait(a,w,c,"callback-"+str(i)).status
        with ThreadPoolExecutor(max_workers=2) as pool:results=list(pool.map(run,(1,2)))
        self.assertCountEqual(["KR_INF_NATIVE_DAILY_BUY_LIMIT_BOTH","KR_INF_ADD_NATIVE_WAIT"],results)
        self.assertEqual(("NO_ORDER","KR_INF_NATIVE_DAILY_BUY_LIMIT_BOTH"),self.event_state(a))
        self.assertEqual(1,self.count(self.g.dispatch_journal))
