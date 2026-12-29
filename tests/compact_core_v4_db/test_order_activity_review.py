"""Original ACK/partial/final evidence via the actual fake runtime."""
import unittest
from dataclasses import replace
import sqlalchemy as sa
from trader.compact_core_v4.order_activity_review import inspect_attempt_activity
import test_kr_receipt_runtime as fixture


class AttemptActivityReview(unittest.TestCase):
    setUp = fixture.KRReceiptRuntimeTest.setUp
    tearDown = fixture.KRReceiptRuntimeTest.tearDown
    connect = fixture.KRReceiptRuntimeTest.connect
    restart = fixture.KRReceiptRuntimeTest.restart
    count = fixture.KRReceiptRuntimeTest.count
    position = fixture.KRReceiptRuntimeTest.position
    contract = fixture.KRReceiptRuntimeTest.contract
    claim = fixture.KRReceiptRuntimeTest.claim
    reserve = fixture.KRReceiptRuntimeTest.reserve
    arm = fixture.KRReceiptRuntimeTest.arm
    pending = fixture.KRReceiptRuntimeTest.pending
    book = fixture.KRReceiptRuntimeTest.book
    bind = fixture.KRReceiptRuntimeTest.bind
    receive = fixture.KRReceiptRuntimeTest.receive

    def report(self, ids=("tp",)):
        return self.rt.review_attempt_activity(attempt_ids=ids)

    def test_sell_ack_partial_and_final_replay_without_buy(self):
        self.pending()
        self.assertEqual("REVIEW_REQUIRED", self.report().state)
        self.assertEqual("ACK_BOUND_NO_DISPATCH", self.bind())
        r = self.report()
        self.assertEqual(("CONFIRMED_ORDER_ACTIVITY", 1, 0, 0),
                         (r.state, r.sell.acknowledged, r.sell.filled_qty, r.buy.acknowledged))
        d = self.receive()
        self.assertEqual("APPLIED", self.rt.receipts.drain_sell(d))
        self.assertEqual((1, 1), (self.report().sell.filled_orders, self.report().sell.filled_qty))
        self.restart()
        self.assertEqual("APPLIED", self.rt.receipts.drain_sell(d))
        self.assertEqual(1, self.report().sell.filled_qty)
        final = self.book(tot_ccld_qty="2", tot_ccld_amt="217", avg_prvs="109", rmn_qty="0")
        self.assertEqual("APPLIED", self.rt.receipts.drain_sell(self.receive(final)))
        self.assertEqual((1, 2), (self.report().sell.filled_orders, self.report().sell.filled_qty))

    def test_report_detects_claim_reservation_quantity_conflicts_including_zero(self):
        self.pending()
        self.bind()
        d=self.receive()
        self.assertEqual("APPLIED",self.rt.receipts.drain_sell(d))
        self.assertEqual(1,self.report().sell.filled_qty)
        r,t=self.g.reservations,self.g.attempts
        # Simulate inconsistent persisted replicas, without touching either
        # broker-origin row or the actual applied economic ledger.
        cases=((0,1,True),(1,0,True),(0,3,True),(2,3,True),
               (0,None,False),(1,1,False))
        for reserved,claim,authoritative in cases:
            with self.subTest(reserved=reserved,claim=claim,authoritative=authoritative):
                with self.engine.begin() as db:
                    db.execute(r.update().where(r.c.attempt_id=="tp").values(filled=reserved))
                    db.execute(t.update().where(t.c.attempt_id=="tp").values(
                        cumulative_filled_qty=claim,authoritative=authoritative))
                self.restart()
                statements=[]
                def track(c,cu,s,p,ctx,m):statements.append(s)
                sa.event.listen(self.engine,"before_cursor_execute",track)
                try: report=self.report()
                finally:sa.event.remove(self.engine,"before_cursor_execute",track)
                self.assertEqual(("REVIEW_REQUIRED",1,1,0,0),
                    (report.state,report.unknown,report.sell.acknowledged,
                     report.sell.filled_orders,report.sell.filled_qty))
                self.assertEqual(1,len(statements))
                self.assertTrue(statements[0].lstrip().upper().startswith("SELECT"))
        with self.engine.begin() as db:
            db.execute(r.update().where(r.c.attempt_id=="tp").values(filled=1))
            db.execute(t.update().where(t.c.attempt_id=="tp").values(
                cumulative_filled_qty=1,authoritative=True))
        self.assertEqual(("CONFIRMED_ORDER_ACTIVITY",1),(self.report().state,self.report().sell.filled_qty))
        self.assertEqual(["tp"],self.t.requests)

    def test_no_manifest_missing_other_scope_and_readonly(self):
        self.pending(arm=False)
        self.assertEqual("NO_MANIFEST", self.report(()).state)
        self.assertEqual("RESERVED_ONLY", self.report().state)
        self.assertEqual("REVIEW_REQUIRED", self.report(("tp", "missing")).state)
        self.assertEqual(1, self.report(("tp", "missing")).unknown)
        foreign = replace(self.scope, account="foreign")
        r = inspect_attempt_activity(self.g, self.buy, scope=foreign, attempt_ids=("tp",))
        self.assertEqual(("REVIEW_REQUIRED", 0, 1), (r.state, r.sell.reserved, r.unknown))
        with self.assertRaises(ValueError):
            self.report(("tp", "tp"))
        statements = []
        def track(conn, cursor, statement, params, ctx, many):
            statements.append(statement)
        sa.event.listen(self.engine, "before_cursor_execute", track)
        try:
            self.report()
        finally:
            sa.event.remove(self.engine, "before_cursor_execute", track)
        self.assertEqual(1, len(statements))
        self.assertTrue(statements[0].lstrip().upper().startswith("SELECT"))


class OwnerPartitionedActivity(unittest.TestCase):
    """Synthetic read-only projection of five exact attempt records.

    Economic receipt handling is separately tested by the native KR BUY and
    SELL runtime suites. The fixture intentionally never infers an owner from
    a symbol or promotes an unpriced intent to an authoritative fill.
    """
    setUp=fixture.KRReceiptRuntimeTest.setUp
    tearDown=fixture.KRReceiptRuntimeTest.tearDown
    connect=fixture.KRReceiptRuntimeTest.connect
    restart=fixture.KRReceiptRuntimeTest.restart

    def seed(self, id_, symbol, owner, lifecycle, side, stage, qty, filled):
        from trader.execution_state import SemanticActionIdentity
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,
            owner,lifecycle,stage,self.scope.trading_date)
        client="fixture-"+id_
        with self.engine.begin() as c:
            self.assertTrue(self.g.claims.acquire(ident,attempt_id=id_,requested_qty=qty,
                client_order_key=client,_conn=c).acquired)
            self.g.claims.record_observation(ident,attempt_id=id_,state="FILLED" if filled else "ACKED",
                cumulative_filled_qty=filled,authoritative=bool(filled),_conn=c)
            common=dict(attempt_id=id_,market="KR",account=self.account,symbol=symbol,
                action_key=ident.action_key,client_key=client,writer_term=1,terminal=bool(filled))
            if side=="BUY":
                c.execute(self.buy.reserved.insert().values(**common,epoch=self.scope.epoch,
                    qty=qty,price_micros=1000000,fee_micros=0,reserved_micros=qty*1000000,
                    currency="KRW",filled_qty=filled,filled_cost_micros=filled*1000000))
            else:
                c.execute(self.g.reservations.insert().values(**common,requested=qty,filled=filled))
            c.execute(self.g.ack_bindings.insert().values(attempt_id=id_,market="KR",
                account=self.account,symbol=symbol,side=side,trade_date=self.scope.trading_date,
                exchange="KRX",broker_order_no="fixture-"+id_,client_key=client,proof_digest="fixture"))
        return ident

    def test_owner_daily_manifest_after_delayed_fill_and_restart_is_readonly(self):
        pb=self.seed("pb","000660","PB1","new","BUY","BUY_ENTRY:ENTRY",38,38)
        inf=self.seed("inf","122630","KR_INFINITE","c3","BUY","BUY:KR_INFINITE:UNIT:6",13,0)
        self.seed("s1","005930","PB1","c1","SELL","SELL:TP1",4,4)
        self.seed("s2","086280","PB1","c2","SELL","SELL:STOP",9,9)
        self.seed("s3","005930","PB1","c1","SELL","SELL:TP2",1,1)
        ids=("pb","inf","s1","s2","s3")
        def read():return self.rt.review_attempt_activity(attempt_ids=ids)
        before=read()
        self.assertEqual((1,3),(before.buy.filled_orders,before.sell.filled_orders))
        by={x.owner:x for x in before.owners}
        self.assertEqual((1,3,0,1),
            (by["PB1"].buy.filled_orders,by["PB1"].sell.filled_orders,
             by["KR_INFINITE"].buy.filled_orders,by["KR_INFINITE"].buy.acknowledged))
        # Simulate the exact persisted state after an independent late receipt.
        # No claim or economics is changed by the report itself.
        with self.engine.begin() as c:
            self.g.claims.record_observation(inf,attempt_id="inf",state="FILLED",
                cumulative_filled_qty=13,authoritative=True,_conn=c)
            c.execute(self.buy.reserved.update().where(self.buy.reserved.c.attempt_id=="inf").values(
                terminal=True,filled_qty=13,filled_cost_micros=13000000))
            c.execute(self.g.custody.update().where(self.g.custody.c.market=="KR",
                self.g.custody.c.account==self.account,self.g.custody.c.symbol=="122630").values(holding=79,orderable=79))
        self.restart()
        captured=[]
        def track(conn,cursor,statement,parameters,context,many):captured.append(statement)
        sa.event.listen(self.engine,"before_cursor_execute",track)
        try:
            for _ in range(10):
                final=read(); by={x.owner:x for x in final.owners}
                self.assertEqual(("CONFIRMED_ORDER_ACTIVITY",0,2,3,51,14),
                    (final.state,final.unknown,final.buy.filled_orders,final.sell.filled_orders,
                     final.buy.filled_qty,final.sell.filled_qty))
                self.assertEqual((1,38,3,14,1,13,0),
                    (by["PB1"].buy.filled_orders,by["PB1"].buy.filled_qty,
                     by["PB1"].sell.filled_orders,by["PB1"].sell.filled_qty,
                     by["KR_INFINITE"].buy.filled_orders,by["KR_INFINITE"].buy.filled_qty,
                     by["KR_INFINITE"].sell.filled_orders))
        finally:sa.event.remove(self.engine,"before_cursor_execute",track)
        self.assertEqual(10,len(captured))
        self.assertTrue(all(s.lstrip().upper().startswith("SELECT") for s in captured))
        with self.engine.connect() as c:
            self.assertEqual(79,c.execute(sa.select(self.g.custody.c.holding).where(
                self.g.custody.c.market=="KR",self.g.custody.c.symbol=="122630")).scalar_one())
        with self.assertRaises(ValueError):self.rt.review_attempt_activity(attempt_ids=ids+("inf",))
        # A foreign or misbound owner must not be attributed to a PB1 buy.
        with self.engine.begin() as c:
            c.execute(self.g.actions.update().where(self.g.actions.c.action_key==inf.action_key).values(strategy_owner="PB1"))
        broken=read()
        self.assertEqual(("REVIEW_REQUIRED",1,1),
            (broken.state,broken.unknown,broken.buy.filled_orders))


    def test_native_thirteen_share_infinite_add_replay_is_single_custody(self):
        """Original-shaped synthetic broker proof, not the 12/28 real order."""
        from datetime import timedelta
        from decimal import Decimal
        from trader.execution_state import SemanticActionIdentity
        from trader.compact_core_v4.preio_fence import FakeTransport
        from trader.compact_core_v4.kr_ack_evidence import RetainedKRAck
        from trader.compact_core_v4.kr_buy_native_amount import NativeKRBuyBook
        from trader.compact_core_v4.kr_sell_native_amount import raw_rows_digest
        from trader.settlement.schema import applications
        from test_kr_session_gate import at
        from test_kr_infinite_add import KRInfiniteAdd as native
        self.now=at(10)
        native.fund(self)
        w,c=native.witnesses(self,price=54000)
        claim=native.quote_claim(self,54000,1)
        self.assertEqual("LINKED_CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",native.reserve(self,claim,w,c).status)
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,
            "KR_INFINITE","c3","BUY:KR_INFINITE:UNIT:6",self.scope.trading_date)
        arm=dict(identity=ident,symbol="122630",attempt_id="add",writer_term=1,cash_snapshot_id="cash",
            custody_snapshot_id="snap",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)
        fake=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_buy_fake(self.rt.arm_infinite_add(**arm),fake,
            verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True))
        with self.engine.connect() as db:
            j=db.execute(sa.select(self.g.dispatch_journal).where(self.g.dispatch_journal.c.attempt_id=="add")).mappings().one()
            self.assertEqual(13,j["kr_native_intent"]["requested_qty"])
        ack=RetainedKRAck("ORIGINAL_SUBMIT_RECEIPT",True,j["kr_native_intent"],j["token_digest"],
            self.now+timedelta(seconds=1),{"rt_cd":"0","output":{"ODNO":"987"}})
        args=dict(identity=ident,symbol="122630",attempt_id="add",client_key="client-add")
        self.assertEqual("BUY_ACK_BOUND_NO_DISPATCH",self.rt.receipts.bind_buy_ack(**args,receipt=ack))
        row=dict(pdno="122630",ord_dt=self.scope.trading_date.strftime("%Y%m%d"),sll_buy_dvsn_cd="02",
            ord_qty="13",tot_ccld_qty="5",tot_ccld_amt="270000",avg_prvs="54000",odno="0000000987",
            ord_tmd=self.now.strftime("%H%M%S"),market="J",ord_dvsn_cd="00",ord_unpr="54000",
            rmn_qty="8",cncl_cfrm_qty="0",rjct_qty="0")
        def book(**changes):
            raw=row|changes
            return NativeKRBuyBook(self.account,self.scope.epoch,self.scope.trading_date,
                "kis_authenticated_order_book",True,True,"fixture",1,(raw,),raw_rows_digest((raw,)))
        for b in (book(),book(tot_ccld_qty="13",tot_ccld_amt="702000",rmn_qty="0")):
            d=self.rt.receipts.receive_buy(**args,broker_order_no="0000000987",book=b)
            self.restart()
            self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d))
            self.assertEqual("APPLIED",self.rt.receipts.drain_buy(d))
            self.assertEqual(d,self.rt.receipts.receive_buy(**args,broker_order_no="0000000987",book=b))
        self.assertEqual(["add"],fake.requests)
        with self.engine.connect() as db:
            h=db.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",
                self.g.custody.c.symbol=="122630")).mappings().one()
            unit=db.execute(sa.select(self.buy.kr_infinite_units)).mappings().one()
            ledger=db.execute(sa.select(applications)).mappings().one()
        self.assertEqual(79,h["holding"])
        self.assertEqual((6,13,702000000000),(unit["unit_no"],unit["filled_qty"],unit["filled_cost_micros"]))
        self.assertEqual((13,Decimal(702000)),(ledger["applied_qty"],ledger["applied_notional"]))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_custody(symbol="122630",
            expected_revision=h["revision"],previous_snapshot_id="snap",new_snapshot_id="custody-79",
            broker_holding=79,broker_orderable=79,verified_fresh_custody=True))
        r=self.rt.review_attempt_activity(attempt_ids=("add",))
        by={x.owner:x for x in r.owners}
        self.assertEqual((0,1,13),(by["PB1"].buy.filled_orders,
            by["KR_INFINITE"].buy.filled_orders,by["KR_INFINITE"].buy.filled_qty))
