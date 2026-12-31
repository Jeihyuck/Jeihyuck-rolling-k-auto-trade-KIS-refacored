import unittest
from datetime import datetime,timezone
from decimal import Decimal
from unittest.mock import patch
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane,EventKind,DecisionEvent,DecisionWorkset
from trader.compact_core_v4.decision_inputs import bind_quote
from trader.compact_core_v4.shared_quotes import QuoteSnapshot
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.decision_reservation_handoff import IsolatedDecisionReservationHandoff
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.preio_fence import IsolatedPreIOFence,FakeTransport
import test_reservation_gateway as fixturemod

class AtomicDecisionHandoffTest(unittest.TestCase):
    identity=fixturemod.ReservationGatewayContract.identity
    count=fixturemod.ReservationGatewayContract.count
    def setUp(self):
        fixturemod.ReservationGatewayContract.setUp(self)
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.handoff=IsolatedDecisionReservationHandoff(self.inbox,self.g)
        self.inbox.metadata.drop_all(self.engine);self.inbox.metadata.create_all(self.engine)
        self.inbox.initialize(self.scope,Lane.PB1_PROTECTION,capacity=4,term=1)
        at=datetime(2026,12,24,1,tzinfo=timezone.utc)
        e=DecisionEvent(self.scope,"A",EventKind.QUOTE,"fake-ws","g",1,at,at)
        q=QuoteSnapshot(e,Decimal(101),Decimal(100),Decimal(102))
        work=DecisionWorkset(self.scope,frozenset({"A"}),frozenset(),frozenset())
        self.event=bind_quote(q,work)[0]
        self.assertEqual("QUEUED",self.inbox.offer(self.event));self.claim=self.inbox.claim_next(self.scope,Lane.PB1_PROTECTION,term=1)
    def tearDown(self):
        self.inbox.metadata.drop_all(self.engine)
        fixturemod.ReservationGatewayContract.tearDown(self)
    def run_handoff(self,claim=None,**changes):
        args=dict(identity=self.identity(),attempt_id="a",client_order_key="key-a",qty=4,writer_term=1,
                  custody_snapshot_id="snap",verified_fresh_custody=True)|changes
        return self.handoff.reserve_then_complete(claim or self.claim,**args).status
    def test_after_completion_restart_never_claims_or_duplicates_reservation(self):
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.run_handoff())
        self.engine.dispose()
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.g=IsolatedReservationGateway(self.engine)
        self.handoff=IsolatedDecisionReservationHandoff(self.inbox,self.g)
        self.assertEqual("ALREADY_LINKED_NO_DISPATCH",self.run_handoff())
        self.assertIsNone(self.inbox.claim_next(self.scope,Lane.PB1_PROTECTION,term=1))
        self.assertEqual(1,self.count(self.g.reservations));self.assertEqual(1,self.count(self.g.actions))
        self.assertEqual("ADVISORY_OUTCOME_CONFLICT",self.run_handoff(qty=5))
        f=IsolatedPreIOFence(self.g);token=f.arm(scope=self.scope,identity=self.identity(),symbol="A",attempt_id="a",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
        fake=FakeTransport();self.assertEqual("FAKE_ACK_OBSERVED",f.dispatch_fake(token,fake,verified_fresh_quote=True))
        self.assertEqual(["a"],fake.requests);self.assertIsNone(f.arm(scope=self.scope,identity=self.identity(),symbol="A",attempt_id="a",writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True))
    def test_failure_after_native_claim_rolls_back_before_ack(self):
        orig=self.g.reserve_sell
        def fail(**kw):
            self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",orig(**kw).status)
            raise RuntimeError("synthetic crash boundary")
        with patch.object(self.g,"reserve_sell",side_effect=fail):
            with self.assertRaises(RuntimeError):self.run_handoff()
        self.assertEqual(0,self.count(self.g.reservations));self.assertEqual(0,self.count(self.g.actions))
        self.assertTrue(self.inbox.takeover(self.scope,Lane.PB1_PROTECTION,prior_term=1,new_term=2,isolated_owner_stopped=True))
        self.assertEqual("ADVISORY_TERM_STALE",self.run_handoff())
        claim=self.inbox.claim_next(self.scope,Lane.PB1_PROTECTION,term=2)
        self.assertEqual(self.event,claim.item)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.run_handoff(claim))
    def test_blocked_reservation_does_not_ack_advisory(self):
        self.assertEqual("INSUFFICIENT_UNRESERVED_CUSTODY",self.run_handoff(qty=11))
        self.assertEqual(0,self.count(self.handoff.outcomes));self.assertEqual(0,self.count(self.g.actions))
        self.assertTrue(self.inbox.finish(self.claim,retry=True))
        self.assertEqual(self.event,self.inbox.claim_next(self.scope,Lane.PB1_PROTECTION,term=1).item)
