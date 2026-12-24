import unittest
import sqlalchemy as sa

import test_settlement_inbox as fixturemod
from trader.compact_core_v4.custody_refresh import IsolatedCustodyRefresh


class CustodyRefreshContract(unittest.TestCase):
    setUp=fixturemod.SettlementInboxContract.setUp
    tearDown=fixturemod.SettlementInboxContract.tearDown
    identity=fixturemod.SettlementInboxContract.identity
    reserve=fixturemod.SettlementInboxContract.reserve
    count=fixturemod.SettlementInboxContract.count
    ready=fixturemod.SettlementInboxContract.ready
    observation=fixturemod.SettlementInboxContract.observation
    receive=fixturemod.SettlementInboxContract.receive
    holding=fixturemod.SettlementInboxContract.holding

    def refresh(self,**kw):
        return IsolatedCustodyRefresh(self.g).refresh(**(dict(scope=self.scope,symbol="A",writer_term=1,expected_revision=1,previous_snapshot_id="snap",new_snapshot_id="next",broker_holding=6,broker_orderable=6,verified_fresh_custody=True)|kw))

    def test_exact_partial_fill_refresh_retains_existing_reservation(self):
        self.ready();self.inbox.drain(self.receive(4))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.refresh())
        # 6 currently held, still 6 reserved under initial 10-share order.
        self.assertEqual("INSUFFICIENT_UNRESERVED_CUSTODY",self.reserve("b",ident=self.identity("KR_INFINITE","life2"),custody_snapshot_id="next",qty=1))
        self.assertEqual(6,self.holding());self.assertEqual(1,self.count(self.g.reservations))
        self.assertEqual("STALE_REFRESH_REVISION",self.refresh())

    def test_stale_revision_and_pending_receipt_rejected(self):
        self.ready();self.receive(4)
        self.assertEqual("FILL_EVIDENCE_PENDING",self.refresh(expected_revision=0,broker_holding=10,broker_orderable=10))
        self.assertEqual("STALE_REFRESH_REVISION",self.refresh())
        self.assertEqual(10,self.holding())

    def test_balance_mismatch_never_rewrites_position(self):
        self.ready();self.inbox.drain(self.receive(4))
        self.assertEqual("BROKER_LEDGER_HOLDING_MISMATCH",self.refresh(broker_holding=7,broker_orderable=7))
        self.assertEqual(6,self.holding())
        self.assertEqual("UNRESOLVED_CUSTODY_FENCE",self.refresh())

    def test_ack_conflict_never_cleared_by_matching_balance(self):
        self.ready();other=self.identity(life="life3")
        self.reserve("b",ident=other,symbol="B")
        self.inbox.bind_ack(identity=other,symbol="B",attempt_id="b",client_key="key-b",broker_order_no="synthetic-order",exchange="KRX",proof_digest="conflict",authoritative_ack=True)
        self.assertEqual("UNRESOLVED_CUSTODY_FENCE",self.refresh(expected_revision=0,broker_holding=10,broker_orderable=10))

    def test_unclassified_prior_fence_not_relabelled_as_fill_refresh(self):
        self.ready()
        with self.engine.begin() as c:c.execute(self.g.custody.update().where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="A").values(uncertain=True))
        self.inbox.drain(self.receive(4))
        self.assertEqual("UNRESOLVED_CUSTODY_FENCE",self.refresh())

    def test_newer_fill_invalidates_prior_refresh_revision(self):
        self.ready();self.inbox.drain(self.receive(4));self.inbox.drain(self.receive(10))
        self.assertEqual("STALE_REFRESH_REVISION",self.refresh())
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",self.refresh(expected_revision=2,broker_holding=0,broker_orderable=0))
        self.assertEqual(0,self.holding())

if __name__ == "__main__":
    unittest.main()
