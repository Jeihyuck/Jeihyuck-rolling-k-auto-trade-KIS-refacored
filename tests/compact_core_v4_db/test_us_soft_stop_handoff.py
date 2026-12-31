from dataclasses import replace
from decimal import Decimal
import unittest
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
from trader.compact_core_v4.custody_refresh import IsolatedCustodyRefresh
from trader.compact_core_v4.preio_fence import IsolatedPreIOFence,FakeTransport
from trader.settlement.core import SettlementObservation
from trader.settlement.schema import metadata as settlement_md
from tests.compact_core_v4.test_us_hard_stop_protection import fixture
from tests.compact_core_v4.test_us_soft_stop_protection import witness
import test_us_hard_stop_handoff as base


class SoftStopHandoff(unittest.TestCase):
    count=base.HardStopHandoff.count
    def setUp(self):
        base.HardStopHandoff.setUp(self)
        settlement_md.drop_all(self.engine);settlement_md.create_all(self.engine)
    def tearDown(self):
        settlement_md.drop_all(self.engine);base.HardStopHandoff.tearDown(self)
    def prepare(self,*,partial=False,qty=10,seq=1,prior="first-key",snapshot="snap"):
        item,args=fixture(self.scope,96,orderable=qty,qty=qty,symbol="A")
        event=replace(item.event,sequence=seq);item=replace(item,event=event,quote=replace(item.quote,event=event))
        self.assertEqual("QUEUED",self.inbox.offer(item))
        claim=self.inbox.claim_next(self.scope,Lane.PB1_PROTECTION,term=1)
        ident=SemanticActionIdentity("practice",self.account,"US","epoch","US_STANDARD","cycle",
            "SELL:PERSISTENT_SOFT_STOP_FULL_EXIT" if partial else "SELL:SOFT_STOP_LOSS",self.scope.trading_date)
        r=dict(identity=ident,attempt_id="final" if partial else "first",
            client_order_key="final-key" if partial else "first-key",
            writer_term=1,custody_snapshot_id=snapshot,verified_fresh_custody=True)
        return claim,args|{"risk_witness":witness(self.scope,args,3 if partial else 2,partial,client=prior)},r
    def test_first_partial_then_native_settled_fill_and_persistent_residual(self):
        claim,args,r=self.prepare()
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.handoff.reserve_us_soft_stop(claim,**args,**r).status)
        fence=IsolatedPreIOFence(self.g);token=fence.arm(scope=self.scope,identity=r["identity"],symbol="A",attempt_id="first",
            writer_term=1,custody_snapshot_id="snap",verified_fresh_quote=True)
        self.assertEqual("FAKE_ACK_OBSERVED",fence.dispatch_fake(token,FakeTransport(),verified_fresh_quote=True))
        settle=IsolatedSettlementInbox(self.g)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",settle.bind_ack(identity=r["identity"],symbol="A",attempt_id="first",
            client_key="first-key",broker_order_no="fake-order",exchange="NASD",proof_digest="fake-ack",authoritative_ack=True))
        obs=SettlementObservation("practice","US",self.account,"epoch","US_STANDARD","cycle","first-key",
            self.scope.trading_date,"NASD","fake-order","SELL",5,5,"KIS_ORDER_CUMULATIVE_ACTUAL","fake-fill","USD",Decimal(96))
        digest=settle.receive(identity=r["identity"],symbol="A",attempt_id="first",observation=obs,authoritative_fill=True)
        self.assertEqual("APPLIED",settle.drain(digest))
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",IsolatedCustodyRefresh(self.g).refresh(scope=self.scope,symbol="A",writer_term=1,
            expected_revision=1,previous_snapshot_id="snap",new_snapshot_id="fresh",broker_holding=5,broker_orderable=5,verified_fresh_custody=True))
        claim,args,r=self.prepare(partial=True,qty=5,seq=2,snapshot="fresh")
        wrong=args["risk_witness"]["row"]["state"]["soft_stop_execution"]
        wrong["client_order_key"]="wrong"
        self.assertEqual("PRIOR_SOFT_FILL_UNPROVEN",self.handoff.reserve_us_soft_stop(claim,**args,**r).status)
        wrong["client_order_key"]="first-key"
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",self.handoff.reserve_us_soft_stop(claim,**args,**r).status)
        self.assertEqual("ALREADY_LINKED_NO_DISPATCH",self.handoff.reserve_us_soft_stop(claim,**args,**r).status)
        self.assertEqual(2,self.count(self.g.reservations))
    def test_claimed_partial_without_native_first_fill_cannot_reserve(self):
        claim,args,r=self.prepare(partial=True)
        self.assertEqual("PRIOR_SOFT_FILL_UNPROVEN",self.handoff.reserve_us_soft_stop(claim,**args,**r).status)
        self.assertEqual(0,self.count(self.g.reservations))
        # Direct callers cannot evade the prior-leg proof by changing case.
        bypass=replace(r["identity"],action="sell:persistent_soft_stop_full_exit ")
        self.assertEqual("PRIOR_SOFT_FILL_UNPROVEN",self.g.reserve_sell(scope=self.scope,
            symbol="A",qty=10,**(r|{"identity":bypass})).status)
