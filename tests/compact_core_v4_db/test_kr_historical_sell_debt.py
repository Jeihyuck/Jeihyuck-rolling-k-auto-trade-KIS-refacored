"""Actual native KR prior/current SELL close, isolated exact local evidence."""
from dataclasses import replace
from datetime import date,timedelta
from decimal import Decimal
import unittest
import sqlalchemy as sa

import test_kr_receipt_runtime as receipt_fixture
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.close_review import FinalBrokerSnapshot,FinalBrokerHolding
from trader.compact_core_v4.close_order_review import FinalOrderSnapshot,FinalOrder
from trader.compact_core_v4.us_sell_cash_refresh import KRSellCashProof
from trader.settlement.schema import applications,evidence
from test_kr_session_gate import at

class KRHistoricalDebt(unittest.TestCase):
    setUp=receipt_fixture.KRReceiptRuntimeTest.setUp
    tearDown=receipt_fixture.KRReceiptRuntimeTest.tearDown
    count=receipt_fixture.KRReceiptRuntimeTest.count
    connect=receipt_fixture.KRReceiptRuntimeTest.connect
    restart=receipt_fixture.KRReceiptRuntimeTest.restart
    position=receipt_fixture.KRReceiptRuntimeTest.position
    contract=receipt_fixture.KRReceiptRuntimeTest.contract
    claim=receipt_fixture.KRReceiptRuntimeTest.claim
    reserve=receipt_fixture.KRReceiptRuntimeTest.reserve
    arm=receipt_fixture.KRReceiptRuntimeTest.arm
    pending=receipt_fixture.KRReceiptRuntimeTest.pending
    book=receipt_fixture.KRReceiptRuntimeTest.book
    bind=receipt_fixture.KRReceiptRuntimeTest.bind
    receive=receipt_fixture.KRReceiptRuntimeTest.receive

    def close_current(self,*,first=False):
        self.now=at(15,31,day=self.scope.trading_date)
        self.restart()
        with self.engine.connect() as db:
            h=db.execute(sa.select(self.g.custody).where(self.g.custody.c.symbol==self.symbol)).mappings().one()
            cash=db.execute(sa.select(self.buy.cash).where(self.buy.cash.c.market=="KR")).mappings().one()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_custody(symbol=self.symbol,
            expected_revision=h["revision"],previous_snapshot_id=h["snapshot_id"],new_snapshot_id="final-"+self.symbol,
            broker_holding=8,broker_orderable=8,verified_fresh_custody=True))
        qty=10 if first else 8
        amount=Decimal(217)
        broker=FinalBrokerSnapshot(self.scope,self.now,("a" if first else "d")*64,True,True,"KRW",Decimal(316 if first else 532),
            (FinalBrokerHolding("005930",8,8),FinalBrokerHolding("086280",qty,qty),FinalBrokerHolding("122630",66,66)))
        orders=FinalOrderSnapshot(self.scope,self.now,("b" if first else "e")*64,True,(
            FinalOrder(self.symbol,"KRX",self.odno,"SELL",2,2,0,0,amount),))
        proof=KRSellCashProof(self.scope,cash["snapshot_id"],"cash-"+self.symbol,cash["revision"],1,orders,broker)
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_sell_cash(proof))
        return broker,orders

    def setup_two_days(self):
        # First actual native SELL with retained original ACK, partial/full
        # exact native book, cash and custody closure.
        self.pending();self.assertEqual("ACK_BOUND_NO_DISPATCH",self.bind())
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(self.receive()))
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(self.receive(
            self.book(tot_ccld_qty="2",tot_ccld_amt="217",avg_prvs="109",rmn_qty="0"))))
        self.close_current(first=True)
        self.prior_date=self.scope.trading_date
        # Next authorized local trading date, retained old lifecycle. New
        # independent ordinary holding's actual native SELL is not blocked
        # by the previous symbol's historical economic evidence.
        self.scope=replace(self.scope,trading_date=date(2026,12,28))
        self.work=replace(self.work,scope=self.scope)
        self.now=at(13,1,day=self.scope.trading_date)
        self.rt=self.connect("afternoon")
        self.rt._inbox.initialize_pb1_symbols(self.work,capacity_per_symbol=4,term=1)
        for lane in (Lane.ENTRY,Lane.INFINITE_PROTECTION):self.rt._inbox.initialize(self.scope,lane,capacity=4,term=1)
        self.hp=verify_holdings(scope=self.scope,
            broker_rows=tuple(BrokerHolding(self.scope,s,q,q) for s,q in (("005930",8),("086280",10),("122630",66))),
            ledger_rows=tuple(OwnershipWitness(self.scope,s,o,l,q) for s,o,l,q in (
                ("005930","PB1","c1",8),("086280","PB1","c2",10),("122630","KR_INFINITE","c3",66))),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        # Current protection exactly native; no dependency on prior review.
        self.symbol="086280";self.odno="0000000456"
        cl=self.claim(self.symbol,108);out=self.reserve(cl,"current-tp")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2),(out.status,out.qty))
        self.ident=out.identity
        from trader.compact_core_v4.preio_fence import FakeTransport
        from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
        from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest
        self.t2=FakeTransport()
        permit=self.arm(out,self.symbol);self.assertIsNotNone(permit)
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,self.t2,verified_fresh_quote=True))
        with self.engine.connect() as db:
            j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="current-tp")).mappings().one()
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":self.odno}})
        bound=dict(identity=out.identity,symbol=self.symbol,attempt_id="current-tp",client_key="client-current-tp")
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_sell_ack(**bound,receipt=ack))
        raw=dict(pdno=self.symbol,sll_buy_dvsn_cd="01",ord_dvsn_cd="01",ord_qty="2",tot_ccld_qty="2",tot_ccld_amt="217",
            avg_prvs="109",odno=self.odno,ord_dt=self.scope.trading_date.strftime("%Y%m%d"),ord_tmd="130100",
            market="J",rmn_qty="0",cncl_cfrm_qty="0",rjct_qty="0")
        book=NativeKRSellBook(self.account,self.scope.epoch,self.scope.trading_date,"kis_authenticated_order_book",
            True,True,"current-native-page",1,(raw,),raw_rows_digest((raw,)))
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(self.rt.receipts.receive_sell(
            **bound,broker_order_no=self.odno,book=book)))
        self.broker,self.orders=self.close_current()
        self.assertEqual(["current-tp"],self.t2.requests)

    def check(self):
        return self.rt.review_close(expected_holdings=frozenset({"005930","086280","122630"}),
            day_exit_symbols=frozenset(),broker_snapshot=self.broker,original_orders=self.orders)

    def prior_app(self,db):
        return dict(db.execute(sa.select(applications).where(applications.c.broker_trade_date==self.prior_date)).mappings().one())

    def test_current_complete_prior_price_missing_and_native_recovery_review(self):
        self.setup_two_days()
        clear=self.check()
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",clear.state,clear)
        self.assertEqual((),clear.prior_sell_debt)
        self.assertTrue(clear.current_order_comparison_clear)
        with self.engine.begin() as db:
            orig=self.prior_app(db)
            db.execute(applications.update().where(applications.c.settlement_key==orig["settlement_key"]).values(
                priced_qty=1,price_status="PRICE_PENDING",settlement_status="PRICE_PENDING"))
        sql=[]
        def capture(c,cursor,stmt,p,ctx,m):sql.append(stmt.strip().upper())
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:report=self.check()
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        self.assertEqual("REVIEW_REQUIRED",report.state,report)
        self.assertTrue(report.current_order_comparison_clear)
        self.assertEqual((("PRIOR_SELL_PRICE_UNPROVEN",1),),report.prior_sell_debt)
        self.assertIn("PRIOR_SELL_SETTLEMENT_DEBT_UNRESOLVED",report.global_reasons)
        self.assertFalse(any(x.startswith(("UPDATE","INSERT","DELETE")) for x in sql))
        self.assertEqual(10,sum(x.startswith(("SELECT","WITH")) for x in sql))
        # Restoring the test-only original state, not repair by review.
        with self.engine.begin() as db:db.execute(applications.update().where(
            applications.c.settlement_key==orig["settlement_key"]).values(**orig))
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR", self.check().state)

    def test_conflicting_earlier_evidence_and_missing_original_ack_separate_from_current(self):
        self.setup_two_days()
        with self.engine.begin() as db:
            orig=self.prior_app(db)
            ev=dict(db.execute(sa.select(evidence).where(evidence.c.settlement_key==orig["settlement_key"],
                evidence.c.evidence_id!=orig["last_evidence_id"])).mappings().one())
            db.execute(evidence.update().where(evidence.c.evidence_id==ev["evidence_id"]).values(confirmed_cumulative_qty=3))
        report=self.check()
        self.assertEqual((("PRIOR_SELL_EVIDENCE_CONFLICT",1),),report.prior_sell_debt)
        self.assertTrue(report.current_order_comparison_clear)
        with self.engine.begin() as db:
            db.execute(evidence.update().where(evidence.c.evidence_id==ev["evidence_id"]).values(**ev))
            db.execute(applications.update().where(applications.c.settlement_key==orig["settlement_key"]).values(last_evidence_id="missing"))
        self.assertEqual((("PRIOR_SELL_ORIGINAL_EVIDENCE_UNPROVEN",1),),self.check().prior_sell_debt)
        with self.engine.begin() as db:
            db.execute(applications.update().where(applications.c.settlement_key==orig["settlement_key"]).values(**orig))
            rr=self.g.receipts
            receipt=dict(db.execute(sa.select(rr).where(rr.c.attempt_id=="tp",rr.c.body["observation"]["cumulative_qty"].as_integer()==2)).mappings().one())
            saved=receipt["native_kr_book_proof"]
            bad=dict(saved,data=dict(saved["data"],query_id=""))
            db.execute(rr.update().where(rr.c.digest==receipt["digest"]).values(native_kr_book_proof=bad))
        self.assertEqual((("PRIOR_SELL_ACK_OR_TERMINAL_LINK_UNPROVEN",1),),self.check().prior_sell_debt)
        with self.engine.begin() as db:
            db.execute(rr.update().where(rr.c.digest==receipt["digest"]).values(native_kr_book_proof=saved))
            db.execute(self.g.ack_bindings.delete().where(self.g.ack_bindings.c.attempt_id=="tp"))
        report=self.check()
        self.assertEqual((("PRIOR_SELL_ACK_OR_TERMINAL_LINK_UNPROVEN",1),),report.prior_sell_debt)
        self.assertTrue(report.current_order_comparison_clear)
        with self.engine.begin() as db:db.execute(applications.delete().where(applications.c.settlement_key==orig["settlement_key"]))
        report=self.check()
        self.assertIn(("PRIOR_SELL_RESERVATION_WITHOUT_ECONOMIC_APPLICATION",1),report.prior_sell_debt)
        self.assertIn(("PRIOR_SELL_ORPHAN_OR_FOREIGN_APPLICATION_EVIDENCE",2),report.prior_sell_debt)

    def test_prior_retained_native_proof_full_shape_digest_and_duplicate(self):
        from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest,verify_native_kr_book_proof
        self.setup_two_days()
        rr=self.g.receipts
        with self.engine.begin() as db:
            row=dict(db.execute(sa.select(rr).where(rr.c.attempt_id=="tp",
                rr.c.body["observation"]["cumulative_qty"].as_integer()==2)).mappings().one())
        saved=row["native_kr_book_proof"];body=row["body"]
        self.assertTrue(verify_native_kr_book_proof(saved,body=body))
        zero_pages=dict(saved["data"],pages=0)
        for bad in (dict(saved,data=zero_pages),
                    dict(data=zero_pages,digest=raw_rows_digest(zero_pages)),
                    dict(saved,digest="e"*64)):
            self.assertFalse(verify_native_kr_book_proof(bad,body=body))
            with self.engine.begin() as db:
                db.execute(rr.update().where(rr.c.digest==row["digest"]).values(native_kr_book_proof=bad))
            report=self.check()
            self.assertEqual("REVIEW_REQUIRED",report.state)
            self.assertTrue(report.current_order_comparison_clear)
            self.assertEqual((("PRIOR_SELL_NATIVE_RECEIPT_PROOF_UNPROVEN",1),),report.prior_sell_debt)
        with self.engine.begin() as db:
            db.execute(rr.update().where(rr.c.digest==row["digest"]).values(native_kr_book_proof=saved,
                body=dict(body,identity=dict(body["identity"],action="SELL:WRONG"))))
        self.assertEqual((("PRIOR_SELL_NATIVE_RECEIPT_PROOF_UNPROVEN",1),),self.check().prior_sell_debt)
        with self.engine.begin() as db:
            db.execute(rr.update().where(rr.c.digest==row["digest"]).values(body=body))
            db.execute(rr.insert().values(**(row|dict(digest="f"*64))))
        self.assertEqual((("PRIOR_SELL_NATIVE_RECEIPT_PROOF_UNPROVEN",1),),self.check().prior_sell_debt)
        with self.engine.begin() as db:db.execute(rr.delete().where(rr.c.digest=="f"*64))
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",self.check().state)

    def test_prior_scope_and_owner_partition_not_today_order_count(self):
        self.setup_two_days()
        with self.engine.begin() as db:
            orig=self.prior_app(db);last=dict(db.execute(sa.select(evidence).where(
                evidence.c.evidence_id==orig["last_evidence_id"])).mappings().one())
            # Exact positive historical rows of another account/live/US are
            # not debt of this KR practice account.
            for i,changes in enumerate((dict(account_scope="other"),dict(env="live"),dict(market="US"))):
                db.execute(applications.insert().values(**(orig|dict(settlement_key=f"foreign-app-{i}",price_status="PRICE_PENDING")|changes)))
                db.execute(evidence.insert().values(**(last|dict(settlement_key=f"foreign-app-{i}",evidence_id=f"foreign-ev-{i}")|changes)))
            db.execute(applications.update().where(applications.c.settlement_key==orig["settlement_key"]).values(strategy_owner="OTHER"))
        report=self.check()
        self.assertEqual((("PRIOR_SELL_OWNER_OR_SCOPE_UNPROVEN",1),("PRIOR_SELL_RESERVATION_WITHOUT_ECONOMIC_APPLICATION",1)),report.prior_sell_debt)
        self.assertTrue(report.current_order_comparison_clear)
        # The exact current broker book is still checked independently.
        bad=replace(self.orders,orders=())
        self.orders=bad
        self.assertFalse(self.check().current_order_comparison_clear)


    def test_forty_prior_price_records_stay_separate_from_current_market(self):
        self.setup_two_days()
        with self.engine.begin() as db:
            original=self.prior_app(db)
            for i in range(40):
                db.execute(applications.insert().values(**(original|dict(settlement_key=f"historical-{i}",
                    client_order_key=f"historical-{i}",position_cycle_id=f"historical-cycle-{i}",price_status="PRICE_PENDING",
                    priced_qty=0,applied_notional=0,settlement_status="PRICE_PENDING",last_evidence_id=None))))
        report=self.check()
        self.assertEqual((("PRIOR_SELL_PRICE_UNPROVEN",40),),report.prior_sell_debt)
        self.assertEqual("REVIEW_REQUIRED",report.state)
        self.assertTrue(report.current_order_comparison_clear)
        self.assertEqual(["current-tp"],self.t2.requests)
        self.assertEqual((),report.symbols)
