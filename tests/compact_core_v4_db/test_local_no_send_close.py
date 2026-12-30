"""A terminal local denial is not a missing broker ACK."""
from dataclasses import replace
from datetime import datetime, timezone, timedelta
from decimal import Decimal
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.compact_core_v4.custody_refresh import IsolatedCustodyRefresh
from trader.compact_core_v4.close_review import FinalBrokerHolding, FinalBrokerSnapshot, inspect_final_order_close
from trader.compact_core_v4.close_order_review import FinalOrder, FinalOrderSnapshot
from trader.settlement.core import SettlementObservation
import test_local_no_send as fixture


class LocalNoSendClose(unittest.TestCase):
    setUp=fixture.LocalNoSendContract.setUp
    tearDown=fixture.LocalNoSendContract.tearDown
    identity=fixture.LocalNoSendContract.identity
    reserve=fixture.LocalNoSendContract.reserve
    count=fixture.LocalNoSendContract.count
    make=fixture.LocalNoSendContract.make
    deny=fixture.LocalNoSendContract.deny
    retry=fixture.LocalNoSendContract.retry
    arm=fixture.LocalNoSendContract.arm

    def prepare(self):
        self.make()
        self.buy=IsolatedBuyCashGate(self.g)
        self.g.metadata.create_all(self.engine)
        with self.engine.begin() as c:
            c.execute(self.buy.cash.insert().values(market="KR",account=self.account,currency="KRW",epoch="epoch",
                       snapshot_id="cash",spendable_micros=100_000_000,uncertain=False))
        self.cutoff=datetime(2026,12,24,6,30,tzinfo=timezone.utc)
        self.order=FinalOrderSnapshot(self.scope,self.cutoff,"a"*64,True,())
        self.balance=FinalBrokerSnapshot(self.scope,self.cutoff,"b"*64,True,True,"KRW",
                     Decimal(100),(FinalBrokerHolding("A",10,10),FinalBrokerHolding("B",10,10),
                     FinalBrokerHolding(self.symbol,9,9)))
        self.assertEqual("LOCAL_NO_SEND_RECORDED_NO_DISPATCH",self.deny())

    def check(self,orders=None,balance=None):
        return inspect_final_order_close(self.g,scope=self.scope,expected_holdings=frozenset({"A","B",self.symbol}),
             day_exit_symbols=frozenset(),buy_gate=self.buy,broker_snapshot=balance or self.balance,
             original_orders=orders or self.order,close_cutoff=self.cutoff,reviewed_at=self.cutoff+timedelta(seconds=10))

    def reasons(self):
        return {r for s in self.check().symbols for r in s.reasons}

    def test_exact_local_denial_clear_and_one_prior_aggregate(self):
        self.prepare()
        statements=[]
        def capture(c,cursor,stmt,p,ctx,m):statements.append(stmt.strip().upper())
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:
            result=self.check();self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",result.state,result)
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        self.assertEqual(10,sum(s.startswith(("SELECT","WITH")) for s in statements))
        self.assertFalse(any(s.startswith(("UPDATE","INSERT","DELETE")) for s in statements))

    def test_prior_exact_local_denial_is_not_positive_sell_debt(self):
        self.prepare()
        self.scope=replace(self.scope,trading_date=self.scope.trading_date+timedelta(days=4))
        self.cutoff+=timedelta(days=4)
        self.balance=replace(self.balance,scope=self.scope,observed_at=self.cutoff)
        self.order=replace(self.order,scope=self.scope,observed_at=self.cutoff)
        r=self.check()
        self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",r.state,r)
        self.assertTrue(r.current_order_comparison_clear)
        self.assertEqual((),r.prior_sell_debt)
        self.assertEqual(1,self.count(self.g.local_no_send))
        self.assertEqual(0,self.count(self.g.dispatch_journal))

    def test_mismatched_proof_not_clear(self):
        self.prepare()
        for column,bad,good in (("writer_term",2,1),("lifecycle","wrong","original-cycle"),
                ("requested",8,9),("broker_submit",True,False),("order_http_attempted",True,False)):
            with self.engine.begin() as c:c.execute(self.g.local_no_send.update().values({column:bad}))
            self.assertIn("FINAL_LOCAL_NO_SEND_UNPROVEN",self.reasons())
            with self.engine.begin() as c:c.execute(self.g.local_no_send.update().values({column:good}))
        with self.engine.begin() as c:c.execute(self.g.local_no_send.delete())
        self.assertIn("FINAL_ORIGINAL_ACK_UNPROVEN",self.reasons())

    def test_unmatched_original_still_blocks(self):
        self.prepare()
        original=FinalOrder(self.symbol,"KRX","unexpected","SELL",9,0,0,9,Decimal(0))
        r=self.check(orders=replace(self.order,orders=(original,)))
        self.assertIn("FINAL_ORIGINAL_ORDER_NOT_LINKED_LOCALLY",r.symbols[0].reasons)

    def test_possible_send_journal_contradiction_blocks(self):
        self.prepare()
        with self.engine.begin() as c:c.execute(self.g.dispatch_journal.insert().values(
           attempt_id="a",token_digest="x"*64,action_key=self.ident.action_key,writer_term=1,snapshot_id="snap",status="POSSIBLE_SEND"))
        self.assertIn("FINAL_LOCAL_NO_SEND_UNPROVEN",self.reasons())

    def test_new_attempt_is_a_separate_order(self):
        self.prepare()
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.retry())
        self.assertIn("UNRESOLVED_RESERVATION",self.reasons())
        self.assertNotIn("FINAL_LOCAL_NO_SEND_UNPROVEN",self.reasons())
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.inbox.bind_ack(identity=self.ident,symbol=self.symbol,
             attempt_id="b",client_key="key-b",broker_order_no="real-fixture",exchange="KRX",proof_digest="fixture",authoritative_ack=True))
        o=SettlementObservation("practice","KR",self.account,"epoch","PB1","original-cycle","key-b",
           self.scope.trading_date,"KRX","real-fixture","SELL",9,9,"KIS_ORDER_CUMULATIVE_ACTUAL","native","KRW",Decimal(110))
        self.assertEqual("APPLIED",self.inbox.drain(self.inbox.receive(identity=self.ident,symbol=self.symbol,
                      attempt_id="b",observation=o,authoritative_fill=True)))
        with self.engine.connect() as c:
            h=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",self.g.custody.c.symbol==self.symbol)).mappings().one()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",IsolatedCustodyRefresh(self.g).refresh(
            scope=self.scope,symbol=self.symbol,writer_term=1,expected_revision=h["revision"],previous_snapshot_id=h["snapshot_id"],
            new_snapshot_id="final",broker_holding=0,broker_orderable=0,verified_fresh_custody=True))
        original=FinalOrder(self.symbol,"KRX","real-fixture","SELL",9,9,0,0,Decimal(990))
        balance=replace(self.balance,holdings=self.balance.holdings[:2])
        result=self.check(replace(self.order,orders=(original,)),balance);self.assertEqual("ISOLATED_FULL_CLOSE_COMPARISON_CLEAR",result.state,result)

    def test_late_ack_fence_remains(self):
        self.prepare()
        self.assertEqual("LOCAL_NO_SEND_ACK_CONFLICT_FENCED",self.inbox.bind_ack(identity=self.ident,symbol=self.symbol,
            attempt_id="a",client_key="key-a",broker_order_no="contradiction",exchange="KRX",proof_digest="late",authoritative_ack=True))
        self.assertIn("CUSTODY_UNVERIFIED",self.reasons())

    def test_even_applied_receipt_conflicts_with_local_no_send(self):
        self.prepare()
        with self.engine.begin() as c:c.execute(self.g.receipts.insert().values(
            digest="x"*64,market="KR",account=self.account,symbol=self.symbol,attempt_id="a",body={},state="APPLIED"))
        self.assertIn("FINAL_LOCAL_NO_SEND_UNPROVEN",self.reasons())

    def test_lifecycle_binding_must_still_match(self):
        self.prepare()
        with self.engine.begin() as c:c.execute(self.g.binding.update().where(
            self.g.binding.c.market=="KR",self.g.binding.c.lifecycle=="original-cycle").values(symbol="A"))
        self.assertIn("FINAL_LOCAL_NO_SEND_UNPROVEN",self.reasons())
