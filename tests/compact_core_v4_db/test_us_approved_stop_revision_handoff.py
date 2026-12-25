from trader.compact_core_v4.preio_fence import IsolatedPreIOFence,FakeTransport
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.decision_reservation_handoff import IsolatedDecisionReservationHandoff
from tests.compact_core_v4.test_us_approved_stop_revision import approved_fixture
import test_us_hard_stop_handoff as hard_fixture

class RevisionHandoff(hard_fixture.HardStopHandoff):
    # Reuse fixture setup only, do not count inherited tests again.
    def test_hard_stop_durable_reservation_restart_and_one_fake_send(self):
        claim,_,r=self.prepare(93)
        _,args=approved_fixture(self.scope,93,symbol="A")
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.handoff.reserve_us_hard_stop(claim,**args,**r).status)
        self.engine.dispose()
        self.g=IsolatedReservationGateway(self.engine)
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.handoff=IsolatedDecisionReservationHandoff(self.inbox,self.g)
        self.assertEqual("ALREADY_LINKED_NO_DISPATCH",self.handoff.reserve_us_hard_stop(claim,**args,**r).status)
        self.assertEqual(1,self.count(self.g.reservations))
        fence=IsolatedPreIOFence(self.g)
        token=fence.arm(scope=self.scope,identity=r["identity"],symbol="A",attempt_id="hard",
                        writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
        fake=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",fence.dispatch_fake(token,fake,verified_fresh_quote=True))
        self.assertEqual(["hard"],fake.requests)

    def test_no_signal_no_reservation(self):
        claim,_,r=self.prepare(95)
        _,args=approved_fixture(self.scope,95,symbol="A")
        self.assertEqual("US_HARD_STOP_NOT_TRIGGERED",self.handoff.reserve_us_hard_stop(claim,**args,**r).status)
        self.assertEqual(0,self.count(self.g.reservations))

    def test_wrong_action_stale_mark_no_ack(self):
        claim,_,r=self.prepare(93)
        _,args=approved_fixture(self.scope,93,symbol="A")
        args["evidence"]["approved_stop_revision"]["row"]["account_id"]="old"
        self.assertEqual("US_HARD_STOP_EVIDENCE_UNPROVEN",self.handoff.reserve_us_hard_stop(claim,**args,**r).status)
        self.assertEqual(0,self.count(self.g.actions))
