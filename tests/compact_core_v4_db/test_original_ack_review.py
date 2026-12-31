"""Prior-day ACK review must obtain original evidence even when balance fails."""
from dataclasses import replace
from datetime import datetime, timezone, timedelta
from decimal import Decimal
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.boundary_recovery import RecoveryTarget
from trader.compact_core_v4.recovery_budget import BoundaryRecoveryBudget
from trader.compact_core_v4.recovery_sources import OriginalBook, OriginalOrder, order_rows_digest
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.settlement.schema import metadata, applications
import test_settlement_inbox as fixture


class OriginalAckReviewTest(unittest.TestCase):
    setUp=fixture.SettlementInboxContract.setUp
    tearDown=fixture.SettlementInboxContract.tearDown
    identity=fixture.SettlementInboxContract.identity
    reserve=fixture.SettlementInboxContract.reserve
    count=fixture.SettlementInboxContract.count

    def start(self,market):
        metadata.drop_all(self.engine);metadata.create_all(self.engine)
        original=Scope(market,self.scope.account,self.scope.trading_date,self.scope.epoch)
        self.ident=self.identity(scope=original)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED", self.reserve("a",scope=original,ident=self.ident))
        self.inbox=IsolatedSettlementInbox(self.g)
        self.exchange="KRX" if market=="KR" else "NASDAQ"
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.inbox.bind_ack(identity=self.ident,symbol="A",
            attempt_id="a",client_key="key-a",broker_order_no="original-a",exchange=self.exchange,
            proof_digest="ack-proof",authoritative_ack=True))
        self.scope=replace(original,trading_date=original.trading_date+timedelta(days=1))
        self.now=datetime(2026,12,25,15,tzinfo=timezone.utc) if market=="US" else datetime(2026,12,25,5,tzinfo=timezone.utc)
        self.calls=[];self.vclock=[0.]
        self.target=RecoveryTarget(self.ident,"A","a")

    def book(self,rows):
        return OriginalBook(self.scope.market,self.account,self.ident.trade_date,self.now,
            "kis_authenticated_order_book",True,"complete-query",2,True,True,True,True,True,
            rows,order_rows_digest(rows))

    def run_review(self,book,targets=None):
        from trader.compact_core_v4.original_ack_review import review_original_acks
        def source(**kw):self.calls.append(kw);return book
        return review_original_acks(self.g,scope=self.scope,targets=targets or (self.target,),
            read_original=source,now=lambda:self.now,budget=BoundaryRecoveryBudget.start("AM_START",clock=lambda:self.vclock[0]))

    def test_us_prior_day_full_partial_cancel_open_and_absent_never_mutate(self):
        self.start("US")
        row=OriginalOrder("A",self.exchange,"original-a","SELL",10,0,0,10,Decimal(0))
        cases=[
            (replace(row,filled=10,open_qty=0,notional=Decimal(1200)),"BROKER_FULL_FILL_REVIEW"),
            (replace(row,filled=4,open_qty=0,cancelled=6,notional=Decimal(480),cancel_order_no="cancel"),"BROKER_PARTIAL_CANCEL_REVIEW"),
            (replace(row,open_qty=0,cancelled=10,cancel_order_no="cancel"),"BROKER_ZERO_CANCEL_REVIEW"),
            (row,"BROKER_OPEN_REVIEW"),
            (replace(row,filled=4,open_qty=6,notional=Decimal(480)),"BROKER_OPEN_REVIEW"),
            (replace(row,requested=11,open_qty=11),"ORIGINAL_IDENTITY_CONFLICT"),
        ]
        statements=[]
        def capture(c,cursor,stmt,p,ctx,m):statements.append(stmt.strip().upper())
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:
            for original,status in cases:
                got=self.run_review(self.book((original,)))[0]
                self.assertEqual(status,got.status)
                self.assertEqual(self.ident.trade_date,self.calls[-1]["query_date"])
            self.assertEqual("ORIGINAL_BOOK_NO_MATCH",self.run_review(self.book(()))[0].status)
            self.assertEqual("ORIGINAL_BOOK_UNPROVEN",self.run_review(replace(self.book((row,)),complete=False))[0].status)
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        self.assertFalse(any(x.startswith(("INSERT","UPDATE","DELETE")) for x in statements))
        self.assertEqual(0,self.count(applications))
        self.assertEqual(0,self.count(self.g.cancel_proofs))
        with self.engine.connect() as c:
            self.assertEqual((0,False),tuple(c.execute(sa.select(self.g.reservations.c.filled,self.g.reservations.c.terminal)).one()))

    def test_kr_shared_original_date_and_invalid_local_proof_blocks_read(self):
        self.start("KR")
        # New original-proof attempt on a different symbol for same original date.
        original=replace(self.scope,trading_date=self.ident.trade_date)
        other=self.identity(life="life3",scope=original)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("b",scope=original,ident=other,symbol="B"))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.inbox.bind_ack(identity=other,symbol="B",attempt_id="b",
            client_key="key-b",broker_order_no="original-b",exchange=self.exchange,proof_digest="ack-b",authoritative_ack=True))
        row=OriginalOrder("A",self.exchange,"original-a","SELL",10,10,0,0,Decimal(1000))
        peer=OriginalOrder("B",self.exchange,"original-b","SELL",10,0,0,10,Decimal(0))
        targets=(self.target,RecoveryTarget(other,"B","b"))
        self.assertEqual(["BROKER_FULL_FILL_REVIEW","BROKER_OPEN_REVIEW"],[x.status for x in self.run_review(self.book((row,peer)),targets)])
        self.assertEqual(1,len(self.calls))
        with self.engine.begin() as c:
            c.execute(self.g.attempts.update().where(self.g.attempts.c.attempt_id=="a").values(authoritative=False))
        self.calls.clear()
        self.assertEqual("LOCAL_ACK_SCOPE_UNPROVEN",self.run_review(self.book((row,)))[0].status)
        self.assertEqual([],self.calls)

    def test_uncertain_custody_stale_owner_does_not_block_read_but_never_grants_authority(self):
        self.start("US")
        row=OriginalOrder("A",self.exchange,"original-a","SELL",10,0,10,0,Decimal(0),"cancel")
        with self.engine.begin() as c:
            c.execute(self.g.custody.update().where(self.g.custody.c.market=="US").values(uncertain=True))
            c.execute(self.g.writer.update().where(self.g.writer.c.market=="US").values(term=2))
        got=self.run_review(self.book((row,)))[0]
        self.assertEqual("BROKER_ZERO_CANCEL_REVIEW",got.status)
        self.assertEqual(0,self.count(self.g.cancel_proofs))
        with self.engine.connect() as c:
            self.assertEqual((0,False),tuple(c.execute(sa.select(self.g.reservations.c.filled,self.g.reservations.c.terminal)).one()))
        from trader.compact_core_v4.original_ack_review import review_original_acks
        self.calls.clear()
        def late(**kw):self.calls.append(kw);self.vclock[0]=10.1;return self.book((row,))
        got=review_original_acks(self.g,scope=self.scope,targets=(self.target,),read_original=late,
            now=lambda:self.now,budget=BoundaryRecoveryBudget.start("AM_START",clock=lambda:self.vclock[0]))
        self.assertEqual("DEFERRED_BUDGET",got[0].status)
        self.assertEqual(1,len(self.calls))
        self.assertEqual(0,self.count(self.g.cancel_proofs))

    def use_numeric_ack(self):
        self.start("US")
        with self.engine.begin() as c:
            c.execute(self.g.ack_bindings.update().where(self.g.ack_bindings.c.attempt_id=="a").values(broker_order_no="0000000123"))
        return OriginalOrder("A",self.exchange,"123","SELL",10,10,0,0,Decimal(1000))

    def test_original_book_unpadded_alias_is_exact_read_only_match(self):
        row=self.use_numeric_ack()
        got=self.run_review(self.book((row,)))[0]
        self.assertEqual("BROKER_FULL_FILL_REVIEW",got.status)
        self.assertEqual((0,10,Decimal(1000)),(got.local_filled,got.native_filled,got.native_notional))
        with self.engine.connect() as c:
            self.assertEqual("0000000123",c.execute(sa.select(self.g.ack_bindings.c.broker_order_no)).scalar_one())
            self.assertEqual((0,False),tuple(c.execute(sa.select(self.g.reservations.c.filled,self.g.reservations.c.terminal)).one()))
        self.assertEqual(0,self.count(applications))
        self.assertEqual(1,len(self.calls))

    def test_duplicate_numeric_alias_in_book_is_not_complete_proof(self):
        row=self.use_numeric_ack()
        duplicate=replace(row,order_no="0000000123",symbol="B")
        self.assertEqual("ORIGINAL_BOOK_UNPROVEN",self.run_review(self.book((row,duplicate)))[0].status)

    def test_cancel_alias_and_original_collision_is_not_complete_proof(self):
        row=self.use_numeric_ack()
        cancel=replace(row,order_no="0000000123",filled=0,cancelled=10,notional=Decimal(0),cancel_order_no="123")
        self.assertEqual("ORIGINAL_BOOK_UNPROVEN",self.run_review(self.book((cancel,)))[0].status)

    def test_legacy_local_alias_collision_blocks_even_single_target(self):
        row=self.use_numeric_ack()
        with self.engine.begin() as c:
            old=dict(c.execute(sa.select(self.g.ack_bindings)).mappings().one())
            c.execute(self.g.ack_bindings.insert().values(**(old|{"attempt_id":"other","symbol":"B","broker_order_no":"123"})))
        self.assertEqual("LOCAL_ACK_IDENTITY_CONFLICT",self.run_review(self.book((row,)))[0].status)
        self.assertEqual(0,len(self.calls))

    def test_other_exchange_alias_is_not_a_match(self):
        row=self.use_numeric_ack()
        self.assertEqual("ORIGINAL_BOOK_NO_MATCH",self.run_review(self.book((replace(row,exchange="NYSE"),)))[0].status)

    def test_same_key_other_exchange_is_not_duplicate_book_identity(self):
        row=self.use_numeric_ack()
        other=replace(row,order_no="0000000123",exchange="NYSE",symbol="B")
        self.assertEqual("BROKER_FULL_FILL_REVIEW",self.run_review(self.book((row,other)))[0].status)

    def test_numeric_batch_uses_one_book_and_three_local_selects_including_recheck(self):
        row=self.use_numeric_ack()
        original=replace(self.scope,trading_date=self.ident.trade_date)
        other=self.identity(life="life3",scope=original)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("b",scope=original,ident=other,symbol="B"))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.inbox.bind_ack(identity=other,symbol="B",attempt_id="b",client_key="key-b",
            broker_order_no="0000000124",exchange=self.exchange,proof_digest="ack-b",authoritative_ack=True))
        peer=OriginalOrder("B",self.exchange,"124","SELL",10,0,0,10,Decimal(0))
        statements=[]
        def capture(c,cursor,stmt,p,ctx,m):statements.append(stmt.strip().upper())
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:
            res=self.run_review(self.book((row,peer)),(self.target,RecoveryTarget(other,"B","b")))
        finally:
            sa.event.remove(self.engine,"before_cursor_execute",capture)
        self.assertEqual(["BROKER_FULL_FILL_REVIEW","BROKER_OPEN_REVIEW"],[x.status for x in res])
        self.assertEqual(1,len(self.calls))
        self.assertTrue(all(r.local_state_rechecked for r in res))
        self.assertEqual(3,sum(s.startswith("SELECT") and "CC_V4_ISO_ACK" in s for s in statements))
        self.assertFalse(any(s.startswith(("INSERT","UPDATE","DELETE")) for s in statements))
