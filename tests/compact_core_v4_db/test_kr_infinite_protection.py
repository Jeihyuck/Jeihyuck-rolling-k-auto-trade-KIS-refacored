"""Independent 122630 owner native strategy, initial exit and exact ACK."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
import unittest
import sqlalchemy as sa

from trader.kr.infinite.config import InfiniteConfig
from trader.kr.infinite.models import BrokerPosition,State,Status
from trader.kr.infinite.strategy import evaluate
from trader.compact_core_v4.kr_infinite_protection import KRInfiniteCycleWitness,cycle_witness_digest,ACTION
from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.preio_fence import FakeTransport,IsolatedPreIOFence
from trader.settlement.core import SettlementConflict,SettlementObservation
from test_kr_session_gate import at,quote
import test_kr_session_runtime as fixture


class KRInfiniteProtection(unittest.TestCase):
    setUp=fixture.KRRuntimeProtection.setUp
    tearDown=fixture.KRRuntimeProtection.tearDown
    count=fixture.KRRuntimeProtection.count
    connect=fixture.KRRuntimeProtection.connect
    restart=fixture.KRRuntimeProtection.restart
    position=fixture.KRRuntimeProtection.position
    contract=fixture.KRRuntimeProtection.contract
    claim=fixture.KRRuntimeProtection.claim
    reserve=fixture.KRRuntimeProtection.reserve
    arm=fixture.KRRuntimeProtection.arm

    def input(self,price=58000,**changes):
        state=State(cycle_id="c3",cycle_start_date=self.scope.trading_date-timedelta(days=10),
            allocated_capital_krw=29_701_693,unit_krw=742542,core_filled_notional=3_574_360,
            units_used=5,core_units_used=5,status=Status.ACTIVE)
        position=BrokerPosition(66,66,3_574_360/66,price)
        w=KRInfiniteCycleWitness(self.scope,state,position,"portfolio","KIS_NATIVE_CYCLE_RECONCILED","",
            False,False,True)
        w=replace(w,**changes);return replace(w,source_digest=cycle_witness_digest(w))

    def offer(self,price,seq):
        self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,"122630",self.now,price,seq)))
        self.assertEqual("KR_INFINITE_OWNER_ROUTE_REQUIRED",self.rt.claim_next(Lane.INFINITE_PROTECTION,term=1).status)
        c=self.rt.claim_next_infinite(term=1)
        self.assertEqual("CLAIMED",c.status);return c.claim

    def decide(self,claim,witness,attempt,regime="KR_NORMAL",snap="snap"):
        return self.rt.reserve_infinite_protection(claim,attempt_id=attempt,client_order_key="client-"+attempt,
            writer_term=1,custody_snapshot_id=snap,verified_fresh_custody=True,holdings=self.hp,witness=witness,
            config=InfiniteConfig(),market_state=regime,native_price_field="bid",max_quote_age=timedelta(seconds=10),
            verified_quote_owner=True)

    def test_normal_tp1_same_native_qty_and_regime_flip_never_duplicates(self):
        self.now=at(12,57);w=self.input()
        from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
        # Actual physical 66, not 132 from a PB1 custody mirror.
        self.hp=verify_holdings(scope=self.scope,
            broker_rows=(BrokerHolding(self.scope,"122630",66,66),BrokerHolding(self.scope,"005930",10,10)),
            ledger_rows=(OwnershipWitness(self.scope,"122630","KR_INFINITE","c3",66),
                OwnershipWitness(self.scope,"122630","PB1","mirror-c3",66,"c3",True),
                OwnershipWitness(self.scope,"005930","PB1","c1",10)),broker_snapshot_complete=True,ledger_scope_verified=True)
        native=evaluate(config=InfiniteConfig(),state=w.state,position=w.position,trade_date=self.scope.trading_date,
            market_state="KR_NORMAL",allow_entry=False)
        out=self.decide(self.offer(58000,1),w,"inf")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",native.qty,33,ACTION),
            (out.status,out.qty,out.qty,out.identity.action))
        arm=dict(identity=out.identity,symbol="122630",attempt_id="inf",writer_term=1,
            custody_snapshot_id="snap",verified_fresh_quote=True)
        self.assertIsNone(self.rt.arm_sell(**arm))
        self.assertIsNone(IsolatedPreIOFence(self.g).arm(scope=self.scope,**arm))
        self.restart();permit=self.rt.arm_infinite_sell(**arm);self.assertIsNotNone(permit)
        t=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(permit,t,verified_fresh_quote=True))
        self.restart();self.assertIsNone(self.rt.arm_infinite_sell(**arm))
        self.now+=timedelta(seconds=1)
        out2=self.decide(self.offer(58000,2),w,"regime-flip","KR_DEFENSE_RISK_OFF")
        self.assertEqual("KR_NATIVE_UNRESOLVED_SELL",out2.status)
        # Independent normal-stock hard stop is not blocked by KODEX ambiguity.
        stop=self.reserve(self.claim("005930",94),"pb1",contract=None,verified_stage_state=False)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10),(stop.status,stop.qty))
        with self.engine.connect() as c:
            j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="inf")).mappings().one()
        self.assertEqual("KR_INFINITE",j["kr_native_intent"]["strategy_owner"])
        self.assertEqual(33,j["kr_native_intent"]["requested_qty"])
        receipt=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now,{"rt_cd":"0","output":{"ODNO":"505"}})
        bound=dict(identity=out.identity,symbol="122630",attempt_id="inf",client_key="client-inf")
        with self.assertRaises(SettlementConflict):self.rt.receipts.bind_sell_ack(**bound,
            receipt=replace(receipt,intent=receipt.intent|{"strategy_owner":"PB1"}))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(**bound,receipt=receipt))
        self.assertEqual("ACK_ALREADY_BOUND",self.rt.receipts.bind_sell_ack(**bound,receipt=receipt))
        obs=SettlementObservation("practice","KR",self.account,self.scope.epoch,"KR_INFINITE","c3",
            "client-inf",self.scope.trading_date,"KRX","0000000505","SELL",33,33,
            "KIS_ORDER_CUMULATIVE_ACTUAL","raw","KRW",execution_price=Decimal(58000))
        with self.assertRaises(SettlementConflict):self.rt.receipts.sell.receive(identity=out.identity,
            symbol="122630",attempt_id="inf",observation=obs,authoritative_fill=True)
        self.assertEqual(["inf"],t.requests);self.assertEqual(0,self.count(self.g.receipts))

    def test_kodex_original_partial_then_final_after_close_restart(self):
        from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
        from trader.settlement.schema import applications,evidence
        self.now=at(12,57);w=self.input()
        out=self.decide(self.offer(58000,1),w,"inf")
        self.assertEqual(33,out.qty)
        arm=dict(identity=out.identity,symbol="122630",attempt_id="inf",writer_term=1,
            custody_snapshot_id="snap",verified_fresh_quote=True)
        t=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(self.rt.arm_infinite_sell(**arm),t,verified_fresh_quote=True))
        with self.engine.connect() as c:
            j=c.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="inf")).mappings().one()
        receipt=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":"505"}})
        bound=dict(identity=out.identity,symbol="122630",attempt_id="inf",client_key="client-inf")
        self.rt.receipts.bind_sell_ack(**bound,receipt=receipt)
        raw=dict(pdno="122630",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="01",
            ord_dvsn_cd="01",ord_qty="33",tot_ccld_qty="12",tot_ccld_amt="696000",avg_prvs="58000",
            odno="0000000505",ord_tmd="125700",market="J",rmn_qty="21",cncl_cfrm_qty="0",rjct_qty="0")
        def book(**kw):
            r=raw|kw
            return NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
                True,True,"native-fixture",1,(r,),raw_rows_digest((r,)))
        def receive(b):return self.rt.receipts.receive_sell(**bound,broker_order_no="0000000505",book=b)
        for bad in (book(pdno="005930"),book(sll_buy_dvsn_cd="02"),book(ord_dvsn_cd="00"),
                    book(ord_tmd="125702"),book(rmn_qty="0"),replace(book(),complete=False)):
            with self.assertRaises(SettlementConflict):receive(bad)
        self.assertEqual(0,self.count(self.g.receipts))
        d=receive(book())
        with self.engine.begin() as c:
            marker=c.execute(sa.select(self.g.receipts.c.native_kr_book_proof).where(self.g.receipts.c.digest==d)).scalar_one()
            c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==d).values(native_kr_book_proof=marker|{"digest":"bad"}))
        with self.assertRaises(SettlementConflict):self.rt.receipts.drain_sell(d)
        with self.engine.begin() as c:
            c.execute(self.g.receipts.update().where(self.g.receipts.c.digest==d).values(native_kr_book_proof=marker))
        self.now=at(15,31);self.restart()
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        from trader.compact_core_v4.kr_infinite_exit_ledger import read_kr_infinite_first_exit
        def ledger():
            with self.engine.connect() as c:return read_kr_infinite_first_exit(c,self.g,scope=self.scope,
                cycle="c3",outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events)
        self.assertEqual("KR_INF_INITIAL_EXIT_UNRESOLVED",ledger().status)
        self.assertEqual(d,receive(replace(book(),query_id="new-query")))
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        final=book(tot_ccld_qty="33",tot_ccld_amt="1913999",rmn_qty="0")
        f=receive(final);self.assertEqual("APPLIED",self.rt.receipts.drain_sell(f))
        self.restart();self.assertEqual("APPLIED",self.rt.receipts.drain_sell(f))
        with self.engine.connect() as c:
            h=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="122630")).mappings().one()
            a=c.execute(sa.select(applications)).mappings().one()
            r=c.execute(sa.select(self.g.reservations).where(self.g.reservations.c.attempt_id=="inf")).mappings().one()
        self.assertEqual((33,33,True),(h["holding"],h["orderable"],h["uncertain"]))
        self.assertEqual((33,True),(r["filled"],r["terminal"]))
        self.assertEqual((33,Decimal(1913999)),(a["applied_qty"],a["applied_notional"]))
        self.assertEqual(2,self.count(evidence));self.assertEqual(["inf"],t.requests)
        l=ledger();self.assertEqual(("KR_INF_INITIAL_EXIT_VERIFIED","TAKE_PROFIT_TP1",33,Decimal(1913999),33),
            (l.status,l.native_reason,l.qty,l.amount,l.residual))
        # Corrupt terminal economics cannot become a TP2 stage witness.
        with self.engine.begin() as db:db.execute(applications.update().values(applied_notional=1914000))
        self.assertNotEqual("KR_INF_INITIAL_EXIT_VERIFIED",ledger().status)

    def first_defense_fill(self):
        from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
        from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
        self.now=at(12,57);w=self.input()
        out=self.decide(self.offer(58000,1),w,"first","KR_DEFENSE_RISK_OFF")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",56),(out.status,out.qty))
        def execute(out,number,snap,price):
            arm=dict(identity=out.identity,symbol="122630",attempt_id=out.attempt_id,writer_term=1,
                custody_snapshot_id=snap,verified_fresh_quote=True)
            t=FakeTransport()
            self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(self.rt.arm_infinite_sell(**arm),t,verified_fresh_quote=True))
            with self.engine.connect() as c:j=c.execute(sa.select(self.g.dispatch_journal).where(
                self.g.dispatch_journal.c.attempt_id==out.attempt_id)).mappings().one()
            odno=str(number).zfill(10)
            ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
                self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":odno}})
            bound=dict(identity=out.identity,symbol="122630",attempt_id=out.attempt_id,client_key="client-"+out.attempt_id)
            self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(**bound,receipt=ack))
            raw=dict(pdno="122630",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="01",
                ord_dvsn_cd="01",ord_qty=str(out.qty),tot_ccld_qty=str(out.qty),tot_ccld_amt=str(out.qty*price),
                avg_prvs=str(price),odno=odno,ord_tmd=self.now.strftime("%H%M%S"),market="J",rmn_qty="0",
                cncl_cfrm_qty="0",rjct_qty="0")
            b=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
                True,True,"native",1,(raw,),raw_rows_digest((raw,)))
            d=self.rt.receipts.receive_sell(**bound,broker_order_no=odno,book=b)
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
            self.assertEqual(["first" if number==501 else "final"],t.requests)
            return d
        execute(out,501,"snap",58000)
        with self.engine.connect() as db:
            h=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="122630")).mappings().one()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_custody(symbol="122630",
            expected_revision=h["revision"],previous_snapshot_id="snap",new_snapshot_id="after-first",
            broker_holding=10,broker_orderable=10,verified_fresh_custody=True))
        self.hp=verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,"122630",10,10),),
            ledger_rows=(OwnershipWitness(self.scope,"122630","KR_INFINITE","c3",10),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        self.restart()
        # Native accounting persists this actual variant label.
        next_state=replace(w.state,metadata={"profit_stage":"TP1_DEFENSE_FILLED"})
        next_witness=self.input(state=next_state,position=replace(w.position,qty=10,orderable_qty=10))
        return next_witness,execute

    def test_exact_defense_first_exit_unlocks_existing_tp2_not_10pct_fallback(self):
        from trader.compact_core_v4.kr_infinite_protection import FINAL_ACTION
        from trader.settlement.schema import applications
        w,execute=self.first_defense_fill()
        old=evaluate(config=InfiniteConfig(),state=w.state,position=w.position,trade_date=self.scope.trading_date,
            market_state="KR_DEFENSE_RISK_OFF",allow_entry=False)
        from trader.kr.infinite.models import Action
        self.assertEqual(Action.WAIT,old.action) # actual existing label mismatch
        canonical=evaluate(config=InfiniteConfig(),state=replace(w.state,metadata={"profit_stage":"TP1_FILLED"}),
            position=w.position,trade_date=self.scope.trading_date,market_state="KR_DEFENSE_RISK_OFF",allow_entry=False)
        self.assertEqual(("TAKE_PROFIT_TP2",10),(canonical.reason,canonical.qty))
        self.now+=timedelta(seconds=1)
        out=self.decide(self.offer(58000,2),w,"final","KR_DEFENSE_RISK_OFF",snap="after-first")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",10,FINAL_ACTION),(out.status,out.qty,out.identity.action))
        from trader.compact_core_v4.kr_infinite_exit_ledger import read_kr_infinite_terminal_exit
        def terminal():
            with self.engine.connect() as db:return read_kr_infinite_terminal_exit(db,self.g,scope=self.scope,
                cycle="c3",outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events)
        self.assertEqual("KR_INF_TERMINAL_EXIT_UNPROVEN",terminal().status)
        # A changed first original receipt cannot arm the final order.
        with self.engine.begin() as db:db.execute(applications.update().values(applied_notional=1))
        arm=dict(identity=out.identity,symbol="122630",attempt_id="final",writer_term=1,
            custody_snapshot_id="after-first",verified_fresh_quote=True)
        self.assertIsNone(self.rt.arm_infinite_sell(**arm))
        with self.engine.begin() as db:db.execute(applications.update().values(applied_notional=56*58000))
        execute(out,502,"after-first",58000)
        with self.engine.connect() as db:
            q=db.execute(sa.select(self.g.custody.c.holding).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="122630")).scalar_one()
        self.assertEqual(0,q);self.assertEqual(2,self.count(self.g.dispatch_journal))
        done=terminal()
        self.assertEqual(("KR_INF_TERMINAL_EXIT_VERIFIED","TAKE_PROFIT_TP2",10,Decimal(580000),0),
            (done.status,done.native_reason,done.qty,done.amount,done.residual))
        self.assertEqual(done,terminal())
        with self.engine.begin() as db:db.execute(applications.update().where(applications.c.client_order_key=="client-final").values(applied_notional=580001))
        self.assertEqual("KR_INF_TERMINAL_EXIT_UNPROVEN",terminal().status)

    def test_exact_first_exit_changed_after_arm_never_dispatches(self):
        from trader.settlement.schema import applications
        w,_=self.first_defense_fill()
        self.now+=timedelta(seconds=1)
        out=self.decide(self.offer(58000,2),w,"final","KR_DEFENSE_RISK_OFF",snap="after-first")
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        arm=dict(identity=out.identity,symbol="122630",attempt_id="final",writer_term=1,
            custody_snapshot_id="after-first",verified_fresh_quote=True)
        p=self.rt.arm_infinite_sell(**arm);self.assertIsNotNone(p)
        with self.engine.begin() as db:db.execute(applications.update().values(applied_qty=55))
        t=FakeTransport();self.assertEqual("FINAL_PREIO_FENCED",self.rt.dispatch_sell_fake(p,t,verified_fresh_quote=True))
        self.assertEqual([],t.requests);self.assertIsNone(self.rt.arm_infinite_sell(**arm))

    def test_all_regime_native_qty_parity_and_capital_recovery(self):
        from trader.kr.regime import STATE_ORDER
        from trader.compact_core_v4.kr_infinite_protection import propose_kr_infinite_first_exit
        self.now=at(12,57);w=self.input()
        c=self.offer(58000,1)
        for regime in STATE_ORDER:
            native=evaluate(config=InfiniteConfig(),state=w.state,position=w.position,trade_date=self.scope.trading_date,
                market_state=regime,allow_entry=False)
            out=propose_kr_infinite_first_exit(c.item,holdings=self.hp,witness=w,config=InfiniteConfig(),
                market_state=regime,native_price_field="bid",now=self.now,max_quote_age=timedelta(seconds=10),verified_quote_owner=True)
            self.assertEqual((native.qty,native.reason,ACTION),(out.proof.qty,out.proof.reason,out.proof.identity.action))
        recovery=self.input(state=replace(w.state,cycle_age_trading_days=30))
        out=propose_kr_infinite_first_exit(c.item,holdings=self.hp,witness=recovery,config=InfiniteConfig(),
                market_state="KR_NORMAL",native_price_field="bid",now=self.now,max_quote_age=timedelta(seconds=10),verified_quote_owner=True)
        self.assertEqual((66,"TAKE_PROFIT_CAPITAL_RECOVERY"),(out.proof.qty,out.proof.reason))
        self.assertEqual(0,self.count(self.g.reservations))

    def test_source_scope_owner_unknown_stage_and_negative_price_never_submit(self):
        self.now=at(12,57)
        w=self.input()
        cases=(replace(w,source_digest="bad"),self.input(source="PB1_MIRROR"),
               self.input(state=replace(w.state,metadata={"profit_stage":"TP1_FILLED"})),
               self.input(pending_buy=True),self.input(position=replace(w.position,qty=132)))
        for n,bad in enumerate(cases,1):
            self.now+=timedelta(seconds=1)
            r=self.decide(self.offer(58000,n),bad,"bad"+str(n))
            self.assertIn(r.status,("KR_INF_NATIVE_PROOF_UNPROVEN","KR_INF_NATIVE_CYCLE_UNPROVEN","KR_INF_NATIVE_ORDER_PENDING","KR_INF_INITIAL_EXIT_EVIDENCE_UNPROVEN"))
        r=self.decide(self.offer(53000,6),self.input(price=53000),"no-buy")
        self.assertEqual("KR_INF_NATIVE_PROTECTION_NOT_TRIGGERED",r.status)
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_capital_recovery_terminal_proof_requires_exact_original_full_fill(self,after_arm_tamper=False):
        from trader.compact_core_v4.kr_infinite_exit_ledger import read_kr_infinite_terminal_exit
        from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
        self.now=at(12,57);w=self.input();w=self.input(state=replace(w.state,cycle_age_trading_days=30))
        out=self.decide(self.offer(58000,1),w,"capital","KR_NORMAL")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",66),(out.status,out.qty))
        def terminal():
            with self.engine.connect() as db:return read_kr_infinite_terminal_exit(db,self.g,scope=self.scope,
                cycle="c3",outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events)
        self.assertEqual("KR_INF_TERMINAL_EXIT_UNPROVEN",terminal().status)
        arm=dict(identity=out.identity,symbol="122630",attempt_id="capital",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(self.rt.arm_infinite_sell(**arm),fake,verified_fresh_quote=True))
        with self.engine.connect() as db:j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="capital")).mappings().one()
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":"601"}})
        bound=dict(identity=out.identity,symbol="122630",attempt_id="capital",client_key="client-capital")
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(**bound,receipt=ack))
        def fill(q):
            raw=dict(pdno="122630",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="01",
                ord_dvsn_cd="01",ord_qty="66",tot_ccld_qty=str(q),tot_ccld_amt=str(q*58000),avg_prvs="58000",odno="0000000601",
                ord_tmd=self.now.strftime("%H%M%S"),market="J",rmn_qty=str(66-q),cncl_cfrm_qty="0",rjct_qty="0")
            book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",True,True,"native",1,(raw,),raw_rows_digest((raw,)))
            d=self.rt.receipts.receive_sell(**bound,broker_order_no="0000000601",book=book)
            self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        fill(20);self.assertEqual("KR_INF_TERMINAL_EXIT_UNPROVEN",terminal().status)
        fill(66);done=terminal()
        self.assertEqual(("KR_INF_TERMINAL_EXIT_VERIFIED","TAKE_PROFIT_CAPITAL_RECOVERY",66,Decimal(3828000),0),
            (done.status,done.native_reason,done.qty,done.amount,done.residual))
        self.assertEqual(["capital"],fake.requests)
        from trader.compact_core_v4.us_sell_cash_refresh import KRSellCashProof
        from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
        from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
        with self.engine.connect() as db:
            c=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="122630")).mappings().one()
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR")).mappings().one()
        original=FinalOrderSnapshot(self.scope,self.now,"b"*64,True,(FinalOrder("122630","KRX","0000000601","SELL",66,66,0,0,Decimal(3828000)),))
        broker=FinalBrokerSnapshot(self.scope,self.now,"a"*64,True,True,"KRW",Decimal(3827950),
            (FinalBrokerHolding("005930",10,10),FinalBrokerHolding("086280",10,10)))
        proof=KRSellCashProof(self.scope,cash["snapshot_id"],"sell-cash",cash["revision"],1,original,broker)
        self.assertEqual("KR_INF_CLOSE_CASH_OR_CUSTODY_UNPROVEN",self.rt.complete_infinite_cycle(cycle="c3",proof=proof))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_custody(symbol="122630",expected_revision=c["revision"],
            previous_snapshot_id=c["snapshot_id"],new_snapshot_id="zero",broker_holding=0,broker_orderable=0,verified_fresh_custody=True))
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_sell_cash(proof))
        self.assertEqual("KR_INF_CYCLE_COMPLETE_NO_ORDER_AUTHORITY",self.rt.complete_infinite_cycle(cycle="c3",proof=proof))
        self.assertEqual("KR_INF_CYCLE_CLOSE_ALREADY_PROVEN",self.rt.complete_infinite_cycle(cycle="c3",proof=proof))
        self.assertEqual(1,self.count(self.buy.kr_infinite_cycle_close))
        from trader.compact_core_v4.kr_infinite_cycle_close import verified_kr_completed_cycle
        next_scope=replace(self.scope,trading_date=self.scope.trading_date+timedelta(days=4))
        args=dict(scope=next_scope,cycle="c3",exit_day=self.scope.trading_date,portfolio_epoch="portfolio",
            cash_snapshot_id="sell-cash",custody_snapshot_id="zero",outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events)
        def prior(**changes):
            with self.engine.begin() as db:
                return verified_kr_completed_cycle(db,self.buy,**{**args,**changes})
        with self.engine.connect() as db:
            digest=db.execute(sa.select(self.buy.kr_infinite_cycle_close.c.close_digest)).scalar_one()
        self.assertEqual(digest,prior())
        for changes in (dict(scope=self.scope),dict(portfolio_epoch="foreign"),
                        dict(cash_snapshot_id="stale"),dict(custody_snapshot_id="stale"),
                        dict(scope=replace(next_scope,epoch="foreign")),dict(cycle="foreign")):
            self.assertIsNone(prior(**changes))
        with self.engine.begin() as db:
            db.execute(self.buy.kr_infinite_cycle_close.update().values(exit_digest="f"*64))
            self.assertIsNone(verified_kr_completed_cycle(db,self.buy,**args))
            db.execute(self.buy.kr_infinite_cycle_close.update().values(exit_digest=done.digest))
            self.assertEqual(digest,verified_kr_completed_cycle(db,self.buy,**args))
            db.execute(self.buy.sell_cash_refreshes.update().values(proof_digest="e"*64))
            self.assertIsNone(verified_kr_completed_cycle(db,self.buy,**args))
        self.assertEqual(["capital"],fake.requests)
        # Restore exact historical journal then start a later native cycle.
        from trader.compact_core_v4.kr_infinite_restart_policy import KRCompletedCycleWitness,propose_kr_restart
        from trader.compact_core_v4.kr_infinite_add import KRInfiniteCashWitness,KRInfiniteNewCycleWitness,cash_witness_digest,new_cycle_digest
        from trader.compact_core_v4.decision_events import DecisionWorkset
        from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
        from test_kr_session_gate import window
        from trader.compact_core_v4.kr_session_runtime import IsolatedKRSessionRuntime
        with self.engine.begin() as db:
            pd=db.execute(sa.select(self.buy.kr_infinite_cycle_close.c.cash_proof_digest)).scalar_one()
            db.execute(self.buy.sell_cash_refreshes.update().values(proof_digest=pd))
        old_day=self.scope.trading_date;self.scope=next_scope;self.now=at(10,day=self.scope.trading_date)
        cycle="KRINF-"+self.scope.trading_date.strftime("%Y%m%d")+"-abcdef01"
        with self.engine.begin() as db:
            db.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,
                owner="KR_INFINITE",lifecycle=cycle,symbol="122630"))
        self.work=DecisionWorkset(self.scope,self.work.pb1_holdings,frozenset(),self.work.observation_candidates,
            self.work.entry_candidates,frozenset({"122630"}))
        self.rt=IsolatedKRSessionRuntime(gateway=self.g,cash_gate=self.buy,protection_window=window(self.scope,"protection_day"),
            entry_window=window(self.scope),workset=self.work,clock=lambda:self.now,writer_term=1)
        self.rt._inbox.initialize(self.scope,Lane.INFINITE_PROTECTION,capacity=4,term=1)
        hp=verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,"122630",0,0),
            BrokerHolding(self.scope,"005930",10,10),BrokerHolding(self.scope,"086280",10,10)),
            ledger_rows=(OwnershipWitness(self.scope,"005930","PB1","c1",10),OwnershipWitness(self.scope,"086280","PB1","c2",10)),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        previous=replace(w.state,status=Status.COMPLETE,last_exit_date=old_day,cycle_complete_date=old_day)
        prior=KRCompletedCycleWitness(self.scope,"c3",old_day,"portfolio",digest)
        next_state=propose_kr_restart(scope=self.scope,previous=previous,state_proof=prior,next_cycle=cycle,
            equity=Decimal(100000000),config=InfiniteConfig(),market_state="KR_NORMAL",regime_quality="OK",
            holding=0,orderable=0,pending_buy=False,pending_sell=False,allow_entry=True)
        nw=KRInfiniteCycleWitness(self.scope,next_state,BrokerPosition(0,0,0,50000),"portfolio",
            "KIS_NATIVE_CYCLE_RECONCILED","",False,False,True);nw=replace(nw,source_digest=cycle_witness_digest(nw))
        cash_w=KRInfiniteCashWitness(self.scope,"122630","sell-cash","psbl_order","ord_psbl_cash","3827950",
            Decimal(3827950),Decimal(50000),self.now,"",True);cash_w=replace(cash_w,source_digest=cash_witness_digest(cash_w))
        broker=replace(broker,scope=self.scope,observed_at=self.now)
        startup=KRInfiniteNewCycleWitness(self.scope,cycle,"portfolio",broker,Decimal(100000000),"tot_evlu_amt",
            "100000000","KIS_ORIGINAL_BALANCE",True,True,"",True,prior,previous)
        startup=replace(startup,source_digest=new_cycle_digest(startup))
        claim=self.offer(50000,1)
        kwargs=dict(client_order_key="client-successor",writer_term=1,cash_snapshot_id="sell-cash",custody_snapshot_id="zero",
            fee_buffer=Decimal(100),verified_fresh_cash=True,holdings=hp,witness=nw,cash_witness=cash_w,config=InfiniteConfig(),
            market_state="KR_NORMAL",native_price_field="last",max_quote_age=timedelta(seconds=10),
            max_cash_age=timedelta(seconds=30),verified_quote_owner=True)
        tamper=replace(startup,completed_cycle=replace(prior,close_digest="b"*64))
        tamper=replace(tamper,source_digest=new_cycle_digest(tamper))
        self.assertEqual("KR_INF_NEW_CYCLE_PREDECESSOR_REQUIRED",self.rt.reserve_infinite_add(claim,attempt_id="wrong",new_cycle=tamper,**kwargs).status)
        self.assertEqual(0,self.count(self.buy.kr_infinite_cycle_successor))
        result=self.rt.reserve_infinite_add(claim,attempt_id="successor",new_cycle=startup,**kwargs)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",result.status)
        self.assertEqual(1,self.count(self.buy.kr_infinite_cycle_successor))
        with self.engine.connect() as db:
            link=db.execute(sa.select(self.buy.kr_infinite_cycle_successor)).mappings().one()
            self.assertEqual(("c3",cycle,"successor",digest),tuple(link[k] for k in ("previous_cycle","next_cycle","attempt_id","close_digest")))
        from trader.execution_state import SemanticActionIdentity
        ident=SemanticActionIdentity(
            "practice",self.account,"KR",self.scope.epoch,"KR_INFINITE",cycle,"BUY:KR_INFINITE:UNIT:1",self.scope.trading_date)
        arm=dict(identity=ident,symbol="122630",attempt_id="successor",writer_term=1,cash_snapshot_id="sell-cash",
            custody_snapshot_id="zero",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        with self.engine.begin() as db:
            db.execute(self.buy.kr_infinite_cycle_successor.update().values(close_digest="x"*64))
        self.assertIsNone(self.rt.arm_infinite_add(**arm))
        with self.engine.begin() as db:
            db.execute(self.buy.kr_infinite_cycle_successor.update().values(close_digest=digest))
        permit=self.rt.arm_infinite_add(**arm);self.assertIsNotNone(permit)
        t=FakeTransport("lost_ack")
        if after_arm_tamper:
            with self.engine.begin() as db:
                db.execute(self.buy.kr_infinite_cycle_successor.update().values(close_digest="x"*64))
            self.assertEqual("FINAL_PREIO_FENCED",self.rt.dispatch_buy_fake(permit,t,verified_fresh_quote=True,
                verified_entry_authorized=True,verified_fresh_cash=True))
            self.assertEqual([],t.requests)
            with self.engine.begin() as db:
                db.execute(self.buy.kr_infinite_cycle_successor.update().values(close_digest=digest))
            self.restart()
            self.assertIsNone(self.rt.arm_infinite_add(**arm))
            self.assertEqual([],t.requests)
            return
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(permit,t,verified_fresh_quote=True,
            verified_entry_authorized=True,verified_fresh_cash=True))
        self.restart()
        self.assertIsNone(self.rt.arm_infinite_add(**arm))
        with self.engine.connect() as db:
            j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="successor")).mappings().one()
        from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":"602"}})
        bound=dict(identity=ident,symbol="122630",attempt_id="successor",client_key="client-successor")
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_buy_ack(**bound,receipt=ack))
        def original(q):
            raw=dict(pdno="122630",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="02",
                ord_qty="15",tot_ccld_qty=str(q),tot_ccld_amt=str(q*50000),avg_prvs="50000",odno="0000000602",
                ord_tmd=self.now.strftime("%H%M%S"),market="J",ord_dvsn_cd="00",ord_unpr="50000",
                rmn_qty=str(15-q),cncl_cfrm_qty="0",rjct_qty="0")
            return NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
                True,True,"native",1,(raw,),raw_rows_digest((raw,)))
        partial=self.rt.receipts.receive_buy(**bound,broker_order_no="0000000602",book=original(5))
        with self.engine.begin() as db:
            db.execute(self.buy.kr_infinite_cycle_successor.update().values(close_digest="x"*64))
        with self.assertRaises(SettlementConflict):self.rt.receipts.drain_buy(partial)
        self.assertEqual(0,self.count(self.buy.kr_infinite_units))
        with self.engine.begin() as db:
            db.execute(self.buy.kr_infinite_cycle_successor.update().values(close_digest=digest))
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(partial))
        self.restart()
        final_book=original(15)
        final=self.rt.receipts.receive_buy(**bound,broker_order_no="0000000602",book=final_book)
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(final))
        self.assertEqual("APPLIED",self.rt.receipts.drain_buy(final))
        with self.engine.connect() as db:
            unit=db.execute(sa.select(self.buy.kr_infinite_units)).mappings().one()
            self.assertEqual((1,15,750000_000000,True),tuple(unit[k] for k in ("unit_no","filled_qty","filled_cost_micros","terminal")))
            self.assertEqual(old_day.isoformat(),unit["state"]["last_exit_date"])
        from trader.compact_core_v4.kr_buy_cash_source import KRBuyCashSource,KRBuyFeeWitness,kr_buy_cash_source_digest
        from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof
        from trader.compact_core_v4.kr_infinite_unit_state import read_ready_prior_unit
        with self.engine.connect() as db:
            c=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="122630")).mappings().one()
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR")).mappings().one()
        self.now+=timedelta(seconds=2)
        new_broker=FinalBrokerSnapshot(self.scope,self.now,"c"*64,True,True,"KRW",Decimal(3077850),
            (FinalBrokerHolding("122630",15,15),FinalBrokerHolding("005930",10,10),FinalBrokerHolding("086280",10,10)))
        source=KRBuyCashSource(new_broker,final_book,KRBuyFeeWitness(self.account,self.scope.epoch,
            "0000000602",self.scope.trading_date,Decimal(100),"f"*64,True))
        cash_proof=TerminalBuyCashProof("sell-cash","successor-cash",cash["revision"],1,"0000000602","KRX","KRW",
            Decimal(750000),Decimal(100),Decimal(3077850),kr_buy_cash_source_digest(source),True,True)
        with self.engine.begin() as db:
            db.execute(self.buy.kr_infinite_cycle_successor.update().values(close_digest="x"*64))
        self.assertEqual("KR_INF_NATIVE_UNIT_ACCOUNTING_UNPROVEN",self.rt.refresh_buy_cash(**bound,proof=cash_proof,source=source))
        with self.engine.begin() as db:
            db.execute(self.buy.kr_infinite_cycle_successor.update().values(close_digest=digest))
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.rt.refresh_buy_cash(**bound,proof=cash_proof,source=source))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_custody(symbol="122630",expected_revision=c["revision"],
            previous_snapshot_id="zero",new_snapshot_id="successor-custody",broker_holding=15,broker_orderable=15,verified_fresh_custody=True))
        following=replace(self.scope,trading_date=self.scope.trading_date+timedelta(days=1))
        stages=(self.rt._sell.outcomes,self.rt._inbox.events)
        with self.engine.begin() as db:
            prior_unit=read_ready_prior_unit(db,self.buy,scope=following,cycle=cycle,kr_stage_tables=stages)
            self.assertEqual((1,15),(prior_unit["prior_unit"],prior_unit["holding"]))
            db.execute(self.buy.kr_infinite_cycle_successor.update().values(close_digest="x"*64))
            self.assertIsNone(read_ready_prior_unit(db,self.buy,scope=following,cycle=cycle,kr_stage_tables=stages))
        self.assertEqual(["successor"],t.requests)
        self.assertEqual(["capital"],fake.requests)

    def test_successor_final_send_rejects_changed_predecessor_after_arm(self):
        self.test_capital_recovery_terminal_proof_requires_exact_original_full_fill(after_arm_tamper=True)
