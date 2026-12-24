from dataclasses import replace
import unittest
import sqlalchemy as sa
import test_settlement_inbox as fixturemod
from trader.compact_core_v4.cancel_recovery import IsolatedCancelRecovery,TerminalCancellationEvidence
from trader.compact_core_v4.custody_refresh import IsolatedCustodyRefresh


class CancelRecoveryContract(unittest.TestCase):
    setUp=fixturemod.SettlementInboxContract.setUp
    tearDown=fixturemod.SettlementInboxContract.tearDown
    identity=fixturemod.SettlementInboxContract.identity
    reserve=fixturemod.SettlementInboxContract.reserve
    count=fixturemod.SettlementInboxContract.count
    ready=fixturemod.SettlementInboxContract.ready
    observation=fixturemod.SettlementInboxContract.observation
    receive=fixturemod.SettlementInboxContract.receive
    holding=fixturemod.SettlementInboxContract.holding

    def proof(self,filled=0,**kw):
        data=dict(broker_order_no="synthetic-order",cancel_order_no="synthetic-cancel",client_key="key-a",trade_date=self.scope.trading_date,exchange="KRX",requested=10,filled=filled,cancelled=10-filled,open_qty=0,proof_digest="cancel-proof",authoritative=True)|kw
        return TerminalCancellationEvidence(**data)
    def cancel(self,proof):
        return IsolatedCancelRecovery(self.g).apply(identity=self.ident,symbol="A",attempt_id="a",proof=proof)
    def refresh(self,revision,holding):
        return IsolatedCustodyRefresh(self.g).refresh(scope=self.scope,symbol="A",writer_term=1,expected_revision=revision,previous_snapshot_id="snap",new_snapshot_id="next",broker_holding=holding,broker_orderable=holding,verified_fresh_custody=True)

    def test_partial_fill_and_exact_cancellation_releases_only_after_refresh(self):
        self.ready();self.inbox.drain(self.receive(4));p=self.proof(4)
        self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",self.cancel(p))
        self.assertEqual(6,self.holding());self.assertEqual("CANCEL_ALREADY_APPLIED",self.cancel(p))
        self.assertEqual("CUSTODY_UNPROVEN",self.reserve("b",ident=self.identity("KR_INFINITE","life2"),qty=6))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.refresh(2,6))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("b",ident=self.identity("KR_INFINITE","life2"),qty=6,custody_snapshot_id="next"))
        self.assertEqual(6,self.holding())

    def test_zero_fill_cancellation_does_not_change_holding(self):
        self.ready();self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",self.cancel(self.proof()))
        self.assertEqual(10,self.holding());self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.refresh(1,10))
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve("b",ident=self.identity("KR_INFINITE","life2"),custody_snapshot_id="next"))

    def test_missing_or_incomplete_proof_does_not_release(self):
        self.ready()
        for p in (self.proof(authoritative=False),self.proof(open_qty=1),self.proof(cancelled=9),self.proof(broker_order_no="wrong"),self.proof(4)):
            self.assertNotEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",self.cancel(p))
        self.assertEqual(0,self.count(self.g.cancel_proofs));self.assertEqual(10,self.holding());self.assertEqual("INSUFFICIENT_UNRESERVED_CUSTODY",self.reserve("b",ident=self.identity("KR_INFINITE","life2")))

    def test_missing_original_ack_never_releases(self):
        from trader.settlement.schema import metadata
        metadata.drop_all(self.engine);metadata.create_all(self.engine)
        self.ident=self.identity();self.reserve("a")
        self.assertEqual("CANCEL_ORIGINAL_ACK_OR_RESERVATION_UNPROVEN",self.cancel(self.proof()))
        self.assertEqual(0,self.count(self.g.cancel_proofs))

    def test_filled_quantity_without_economic_ledger_not_accepted(self):
        self.ready()
        with self.engine.begin() as c:c.execute(self.g.reservations.update().where(self.g.reservations.c.attempt_id=="a").values(filled=4))
        self.assertEqual("CANCEL_PARTIAL_SETTLEMENT_UNPROVEN",self.cancel(self.proof(4)))
        self.assertEqual(0,self.count(self.g.cancel_proofs))

    def test_pending_fill_blocks_terminal_proof(self):
        self.ready();p=self.receive(4)
        self.assertEqual("FILL_EVIDENCE_PENDING",self.cancel(self.proof()))
        self.inbox.drain(p);self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",self.cancel(self.proof(4)))

    def test_atomic_rollback_on_cancel_terminal_projection(self):
        self.ready()
        @sa.event.listens_for(self.engine,"before_cursor_execute")
        def fail(conn,cursor,statement,parameters,context,executemany):
            if statement.startswith("UPDATE cc_v4_iso_reservation"):raise RuntimeError("cancel projection failed")
        try:
            with self.assertRaises(RuntimeError):self.cancel(self.proof())
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
        self.assertEqual(0,self.count(self.g.cancel_proofs));self.assertEqual(10,self.holding());self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",self.cancel(self.proof()))

if __name__ == "__main__":
    unittest.main()
