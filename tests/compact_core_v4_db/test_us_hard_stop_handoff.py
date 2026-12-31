from datetime import date, timedelta
from decimal import Decimal
import unittest
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Scope,Lane,DecisionEvent,DecisionWorkset,EventKind
from trader.compact_core_v4.decision_inputs import bind_completed_bar
from trader.compact_core_v4.completed_bars import CompletedBar,IncrementalBarWindow
from trader.compact_core_v4.durable_decision_inbox import IsolatedDurableDecisionInbox
from trader.compact_core_v4.decision_reservation_handoff import IsolatedDecisionReservationHandoff
from trader.compact_core_v4.preio_fence import IsolatedPreIOFence,FakeTransport
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
import test_reservation_gateway as fixturemod
from tests.compact_core_v4.test_us_hard_stop_protection import fixture


class HardStopHandoff(unittest.TestCase):
    count=fixturemod.ReservationGatewayContract.count
    def setUp(self):
        fixturemod.ReservationGatewayContract.setUp(self)
        self.scope=Scope("US",self.scope.account,date(2026,12,24),"epoch")
        with self.engine.begin() as c:
            c.execute(self.g.binding.insert().values(market="US",account=self.account,epoch="epoch",
                      owner="US_STANDARD",lifecycle="cycle",symbol="A"))
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.handoff=IsolatedDecisionReservationHandoff(self.inbox,self.g)
        self.inbox.metadata.drop_all(self.engine);self.inbox.metadata.create_all(self.engine)
        for lane in Lane:self.inbox.initialize(self.scope,lane,term=1,capacity=4)
    def tearDown(self):
        self.inbox.metadata.drop_all(self.engine);fixturemod.ReservationGatewayContract.tearDown(self)
    def prepare(self,mark):
        item,args=fixture(self.scope,mark,symbol="A")
        self.assertEqual("QUEUED",self.inbox.offer(item))
        claim=self.inbox.claim_next(self.scope,Lane.PB1_PROTECTION,term=1)
        identity=SemanticActionIdentity("practice",self.account,"US","epoch","US_STANDARD","cycle","SELL:HARD_STOP_FULL_EXIT",self.scope.trading_date)
        reserve=dict(identity=identity,attempt_id="hard",client_order_key="hard-key",writer_term=1,
                     custody_snapshot_id="snap",verified_fresh_custody=True)
        return claim,args,reserve
    def test_hard_stop_durable_reservation_restart_and_one_fake_send(self):
        claim,args,r=self.prepare(93)
        # An unrelated entry job has not finished: the protective claim is
        # independent and completes without waiting for that lane.
        at=args["now"]; start=at-timedelta(minutes=1)
        e=DecisionEvent(self.scope,"B",EventKind.MINUTE_COMPLETED,"fake-bars","g",1,at,at)
        b=CompletedBar(e,start,Decimal(100),Decimal(101),Decimal(99),Decimal(100),10)
        w=IncrementalBarWindow(self.scope,"B","fake-bars","g",session_open=start);w.add(b)
        work=DecisionWorkset(self.scope,frozenset(),frozenset(),frozenset({"B"}),frozenset({"B"}))
        self.assertEqual("QUEUED",self.inbox.offer(bind_completed_bar(b,w.snapshot(),work)[0]))
        self.assertIsNotNone(self.inbox.claim_next(self.scope,Lane.ENTRY,term=1))
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.handoff.reserve_us_hard_stop(claim,**args,**r).status)
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine)
        self.inbox=IsolatedDurableDecisionInbox(self.engine)
        self.handoff=IsolatedDecisionReservationHandoff(self.inbox,self.g)
        self.assertEqual("ALREADY_LINKED_NO_DISPATCH",self.handoff.reserve_us_hard_stop(claim,**args,**r).status)
        self.assertEqual(1,self.count(self.g.reservations))
        self.assertIsNone(self.inbox.claim_next(self.scope,Lane.ENTRY,term=1))
        fence=IsolatedPreIOFence(self.g)
        token=fence.arm(scope=self.scope,identity=r["identity"],symbol="A",attempt_id="hard",
                        writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
        fake=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",fence.dispatch_fake(token,fake,verified_fresh_quote=True))
        self.assertEqual(["hard"],fake.requests)
    def test_no_signal_no_reservation(self):
        claim,args,r=self.prepare(97)
        self.assertEqual("US_HARD_STOP_NOT_TRIGGERED",self.handoff.reserve_us_hard_stop(claim,**args,**r).status)
        self.assertEqual(0,self.count(self.g.reservations))
    def test_wrong_action_stale_mark_no_ack(self):
        claim,args,r=self.prepare(93)
        self.assertEqual("US_HARD_STOP_ACTION_MISMATCH",self.handoff.reserve_us_hard_stop(claim,**args,**r,qty=1).status)
        self.assertEqual("US_HARD_STOP_EVIDENCE_UNPROVEN",self.handoff.reserve_us_hard_stop(claim,**(args|{"now":args["now"]+timedelta(seconds=6)}),**r).status)
        self.assertEqual(0,self.count(self.g.actions));self.assertEqual(0,self.count(self.handoff.outcomes))
