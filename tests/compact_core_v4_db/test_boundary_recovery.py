from dataclasses import replace
from datetime import datetime, timezone, timedelta
from decimal import Decimal
import unittest
import sqlalchemy as sa
import test_settlement_inbox as fixturemod

from trader.compact_core_v4.boundary_recovery import IsolatedBoundaryRecovery,RecoveryTarget
from trader.compact_core_v4.recovery_budget import BoundaryRecoveryBudget
from trader.compact_core_v4.recovery_sources import OriginalBook,OriginalOrder,OriginalBalance,CustodyRow,order_rows_digest,balance_rows_digest
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.settlement.schema import metadata


class BoundarySourcesContract(unittest.TestCase):
    setUp=fixturemod.SettlementInboxContract.setUp
    tearDown=fixturemod.SettlementInboxContract.tearDown
    identity=fixturemod.SettlementInboxContract.identity
    reserve=fixturemod.SettlementInboxContract.reserve
    count=fixturemod.SettlementInboxContract.count
    ready=fixturemod.SettlementInboxContract.ready
    observation=fixturemod.SettlementInboxContract.observation
    receive=fixturemod.SettlementInboxContract.receive
    holding=fixturemod.SettlementInboxContract.holding

    def make(self,partial=False):
        self.ready()
        if partial:self.inbox.drain(self.receive(4))
        self.target=RecoveryTarget(self.ident,"A","a")
        self.fixed=datetime(2026,12,24,5,tzinfo=timezone.utc)
        self.clock=[0.]
        self.calls=[]
        self.row=OriginalOrder("A","KRX","synthetic-order","SELL",10,4 if partial else 0,6 if partial else 10,0,
                               Decimal(440 if partial else 0),"synthetic-cancel")
        self.book=OriginalBook("KR",self.account,self.scope.trading_date,self.fixed,
                "kis_authenticated_order_book",True,"query1",2,True,True,True,True,True,
                (self.row,),order_rows_digest((self.row,)))
        rows=(CustodyRow("A",6 if partial else 10,6 if partial else 10),CustodyRow("B",10,10))
        self.balance=OriginalBalance("KR",self.account,self.scope.epoch,self.scope.trading_date,self.fixed,
                "kis_authenticated_balance",True,True,True,rows,balance_rows_digest(rows))

    def run_batch(self,*targets,balance=None,original=None):
        def read_balance(**kw):
            self.calls.append(("balance",kw));return self.balance
        def read_original(**kw):
            self.calls.append(("original",kw));return self.book
        worker=IsolatedBoundaryRecovery(self.g,read_balance=balance or read_balance,read_original=original or read_original,now=lambda:self.fixed)
        return worker.recover(scope=self.scope,targets=targets or (self.target,),
                    budget=BoundaryRecoveryBudget.start("AM_START",clock=lambda:self.clock[0]))

    def test_exact_partial_terminal_and_shared_complete_book(self):
        self.make(partial=True)
        ident=self.identity(life="life3")
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("b",ident=ident,symbol="B"))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.inbox.bind_ack(identity=ident,symbol="B",attempt_id="b",client_key="key-b",
                        broker_order_no="original-b",exchange="KRX",proof_digest="ack-b",authoritative_ack=True))
        second=OriginalOrder("B","KRX","original-b","SELL",10,0,10,0,Decimal(0),"cancel-b")
        self.book=replace(self.book,rows=(self.row,second),rows_sha256=order_rows_digest((self.row,second)))
        expected="CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED"
        self.assertEqual((expected,expected),self.run_batch(self.target,RecoveryTarget(ident,"B","b")))
        self.assertEqual(["balance","original"],[name for name,_ in self.calls])
        self.assertTrue(all(kw["deadline_monotonic"]==10 for _,kw in self.calls))
        self.assertEqual(2,self.count(self.g.cancel_proofs));self.assertEqual(6,self.holding())
        self.assertEqual(("ALREADY_TERMINAL_REVIEW_REQUIRED",),self.run_batch())
        self.assertEqual(2,len(self.calls))

    def test_no_ack_no_external_read(self):
        self.make()
        with self.engine.begin() as c:c.execute(self.g.ack_bindings.delete())
        self.assertEqual(("ORIGINAL_ACK_UNPROVEN",),self.run_batch())
        self.assertEqual([],self.calls);self.assertEqual(0,self.count(self.g.cancel_proofs))

    def test_late_balance_and_original_never_change_reservation(self):
        self.make()
        def late_balance(**kw):
            self.calls.append(("late_balance",kw));self.clock[0]=10.1;return self.balance
        self.assertEqual(("DEFERRED_BUDGET",),self.run_batch(balance=late_balance))
        self.assertEqual(["late_balance"],[name for name,_ in self.calls])
        self.clock[0]=0.;self.calls=[]
        def late_book(**kw):
            self.calls.append(("late_book",kw));self.clock[0]=10.1;return self.book
        self.assertEqual(("DEFERRED_BUDGET",),self.run_batch(original=late_book))
        self.assertEqual(["balance","late_book"],[name for name,_ in self.calls])
        self.assertEqual(0,self.count(self.g.cancel_proofs));self.assertEqual(10,self.holding())
        self.assertEqual("INSUFFICIENT_UNRESERVED_CUSTODY",self.reserve("other",ident=self.identity("KR_INFINITE","life2")))

    def test_incomplete_wrong_scope_missing_original_or_economics(self):
        self.make(partial=True);good=self.book
        for book in (replace(good,complete=False),replace(good,all_sides=False),replace(good,pages=0),
                     replace(good,account_scope="wrong"),replace(good,rows_sha256="wrong"),
                     replace(good,observed_at=self.fixed-timedelta(seconds=1)),
                     replace(good,query_date=self.scope.trading_date-timedelta(days=1)),
                     replace(good,rows=(self.row,self.row),rows_sha256=order_rows_digest((self.row,self.row)))):
            self.book=book;self.assertEqual(("ORIGINAL_BOOK_UNPROVEN",),self.run_batch())
        self.book=replace(good,rows=(),rows_sha256=order_rows_digest(()))
        self.assertEqual(("ORIGINAL_TERMINAL_ECONOMICS_UNPROVEN",),self.run_batch())
        self.book=replace(good,rows=(replace(self.row,notional=Decimal(441)),),
                rows_sha256=order_rows_digest((replace(self.row,notional=Decimal(441)),)))
        self.assertEqual(("CANCEL_PARTIAL_SETTLEMENT_UNPROVEN",),self.run_batch())
        self.assertEqual(0,self.count(self.g.cancel_proofs));self.assertEqual(6,self.holding())

    def test_late_custody_revision_after_source_read_never_releases(self):
        self.make()
        def race(**kw):
            with self.engine.begin() as c:
                c.execute(self.g.custody.update().where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="A").values(revision=1))
            return self.book
        self.assertEqual(("CANCEL_STALE_CUSTODY_WITNESS",),self.run_batch(original=race))
        self.assertEqual(0,self.count(self.g.cancel_proofs))
        self.assertEqual("INSUFFICIENT_UNRESERVED_CUSTODY",self.reserve("other",ident=self.identity("KR_INFINITE","life2")))

    def test_balance_incomplete_or_missing_holding_no_original_request(self):
        self.make();good=self.balance
        for bal in (replace(good,complete=False),replace(good,all_exchanges=False),replace(good,rows_sha256="wrong"),replace(good,authoritative=False),replace(good,account_scope="wrong")):
            self.balance=bal;self.calls=[]
            self.assertEqual(("BALANCE_SOURCE_UNPROVEN",),self.run_batch());self.assertEqual(1,len(self.calls))
        self.balance=replace(good,rows=(),rows_sha256=balance_rows_digest(()));self.calls=[]
        self.assertEqual(("BROKER_LEDGER_HOLDING_UNPROVEN",),self.run_batch());self.assertEqual(1,len(self.calls))
        self.assertEqual(0,self.count(self.g.cancel_proofs))


    def test_us_prior_day_original_date_independent_of_current_balance_date(self):
        metadata.drop_all(self.engine);metadata.create_all(self.engine)
        original=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        self.ident=self.identity(scope=original)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("a",scope=original,ident=self.ident))
        self.inbox=IsolatedSettlementInbox(self.g)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",self.inbox.bind_ack(identity=self.ident,symbol="A",attempt_id="a",
                        client_key="key-a",broker_order_no="original-us",exchange="NASDAQ",proof_digest="ack-us",authoritative_ack=True))
        self.scope=replace(original,trading_date=original.trading_date+timedelta(days=1))
        self.target=RecoveryTarget(self.ident,"A","a")
        self.fixed=datetime(2026,12,25,15,tzinfo=timezone.utc)
        self.clock=[0.];self.calls=[]
        row=OriginalOrder("A","NASDAQ","original-us","SELL",10,0,10,0,Decimal(0),"cancel-us")
        self.book=OriginalBook("US",self.account,original.trading_date,self.fixed,"kis_authenticated_order_book",
                        True,"query-us",1,True,True,True,True,True,(row,),order_rows_digest((row,)))
        self.balance=OriginalBalance("US",self.account,self.scope.epoch,self.scope.trading_date,self.fixed,
                        "kis_authenticated_balance",True,True,True,(CustodyRow("A",10,10),),balance_rows_digest((CustodyRow("A",10,10),)))
        self.assertEqual(("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",),self.run_batch())
        self.assertEqual(self.scope.trading_date,self.calls[0][1]["trade_date"])
        self.assertEqual(original.trading_date,self.calls[1][1]["query_date"])
        self.assertEqual(1,self.count(self.g.cancel_proofs))

    def test_archived_slow_preflight_never_calls_broker_adapters(self):
        self.make()
        def delay(conn,cursor,statement,parameters,context,executemany):
            if statement.lstrip().startswith("SELECT") and "cc_v4_iso_reservation" in statement:
                self.clock[0]=10.1
        sa.event.listen(self.engine,"after_cursor_execute",delay)
        try:self.assertEqual(("DEFERRED_BUDGET",),self.run_batch())
        finally:sa.event.remove(self.engine,"after_cursor_execute",delay)
        self.assertEqual([],self.calls)
        self.assertEqual(0,self.count(self.g.cancel_proofs))

    def test_other_symbol_can_reserve_during_original_read(self):
        self.make()
        def read(**kw):
            self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",
                self.reserve("b",ident=self.identity(life="life3"),symbol="B"))
            return self.book
        self.assertEqual(("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",),self.run_batch(original=read))
        self.assertEqual(2,self.count(self.g.reservations))
        self.assertEqual(1,self.count(self.g.cancel_proofs))

    def test_ack_changes_during_source_io_are_not_authorized(self):
        self.make()
        def race(**kw):
            with self.engine.begin() as c:
                c.execute(self.g.ack_bindings.update().where(self.g.ack_bindings.c.attempt_id=="a").values(proof_digest="replaced"))
            return self.book
        self.assertEqual(("CANCEL_STALE_ORIGINAL_ACK_WITNESS",),self.run_batch(original=race))
        self.assertEqual(0,self.count(self.g.cancel_proofs))

    def test_partial_projection_rejects_conflicting_application_and_missing_evidence(self):
        from trader.settlement.schema import applications,evidence
        self.make(partial=True)
        with self.engine.begin() as c:
            row=dict(c.execute(sa.select(applications)).mappings().one())
            # Same original scope but conflicting requested quantity must not
            # disappear through projection or a narrower filter.
            c.execute(applications.insert().values(**(row|{"settlement_key":"conflict","requested_qty":11})))
        self.assertEqual(("CANCEL_PARTIAL_SETTLEMENT_UNPROVEN",),self.run_batch())
        with self.engine.begin() as c:
            c.execute(applications.delete().where(applications.c.settlement_key=="conflict"))
            original=dict(c.execute(sa.select(evidence).where(evidence.c.evidence_id==row["last_evidence_id"])).mappings().one())
            c.execute(evidence.delete().where(evidence.c.evidence_id==row["last_evidence_id"]))
        self.assertEqual(("CANCEL_PARTIAL_SETTLEMENT_UNPROVEN",),self.run_batch())
        with self.engine.begin() as c:c.execute(evidence.insert().values(**original))
        self.assertEqual(("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",),self.run_batch())
        self.assertEqual(6,self.holding())
